from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import random
import time
from dataclasses import dataclass, field
from typing import Any
import weakref

from app.core.log_archiver import redact_sensitive_text


@dataclass
class SourceRuntimePolicy:
    rate_per_sec: float = 5.0
    burst: float = 5.0
    jitter_max_sec: float = 0.0
    failure_threshold: int = 5
    cooldown_seconds: int = 300


@dataclass
class _BucketState:
    tokens: float
    last_refill: float
    _locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = field(
        default_factory=weakref.WeakKeyDictionary,
        repr=False,
    )

    def get_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[loop] = lock
        return lock


@dataclass
class _WindowRing:
    """固定 300 秒环形时间窗：记录每秒实际发送请求数、完成样本数与响应耗时累加"""

    size: int = 300
    _slots: list[list[float]] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        # 每槽格式: [epoch_sec, sent_count, completed_count, latency_sum_ms]
        self._slots = [[0.0, 0.0, 0.0, 0.0] for _ in range(self.size)]

    def _slot(self, now_sec: int) -> list[float]:
        slot = self._slots[now_sec % self.size]
        if int(slot[0]) != now_sec:
            slot[0] = float(now_sec)
            slot[1] = 0.0
            slot[2] = 0.0
            slot[3] = 0.0
        return slot

    def record_send(self, now_sec: int | None = None) -> None:
        sec = int(time.time()) if now_sec is None else int(now_sec)
        self._slot(sec)[1] += 1.0

    def record_complete(self, latency_ms: float, now_sec: int | None = None) -> None:
        sec = int(time.time()) if now_sec is None else int(now_sec)
        slot = self._slot(sec)
        slot[2] += 1.0
        slot[3] += max(0.0, float(latency_ms))

    def summarize(self, now_sec: int | None = None) -> dict[str, Any]:
        sec = int(time.time()) if now_sec is None else int(now_sec)
        sent_1m = 0
        sent_5m = 0
        completed_5m = 0
        latency_sum_5m = 0.0
        for ts_f, s_cnt, c_cnt, lat_sum in self._slots:
            ts = int(ts_f)
            if ts <= 0:
                continue
            age = sec - ts
            if 0 <= age < 300:
                sent_5m += int(s_cnt)
                completed_5m += int(c_cnt)
                latency_sum_5m += float(lat_sum)
                if age < 60:
                    sent_1m += int(s_cnt)
        avg_lat = round(latency_sum_5m / completed_5m, 1) if completed_5m > 0 else None
        return {
            "sent_1m": sent_1m,
            "sent_5m": sent_5m,
            "completed_5m": completed_5m,
            "latency_sum_5m": round(latency_sum_5m, 2),
            "actual_rps_1m": round(sent_1m / 60.0, 3),
            "actual_rpm_1m": round(float(sent_1m), 1),
            "actual_rps_5m": round(sent_5m / 300.0, 3),
            "actual_rpm_5m": round(sent_5m / 5.0, 1),
            "avg_latency_ms": avg_lat,
        }


@dataclass
class _CircuitState:
    status: str = "closed"  # closed | open | half_open
    consecutive_failures: int = 0
    opened_at: float | None = None
    last_error: str = ""
    total_requests: int = 0
    total_failures: int = 0
    cooldown_triggers: int = 0
    generation: int = 0
    half_open_probe_in_flight: bool = False
    blocked_skips: int = 0
    http_403_418_count: int = 0
    http_429_count: int = 0
    timeout_count: int = 0
    last_risk_error: str = ""
    last_risk_at: str | None = None
    channel_stats: dict[str, int] = field(default_factory=dict)


DEFAULT_POLICIES: dict[str, SourceRuntimePolicy] = {
    "tmdb": SourceRuntimePolicy(rate_per_sec=30.0, burst=35.0, jitter_max_sec=0.0, failure_threshold=10, cooldown_seconds=60),
    "douban": SourceRuntimePolicy(rate_per_sec=0.2, burst=2.0, jitter_max_sec=1.5, failure_threshold=2, cooldown_seconds=900),
    "bangumi": SourceRuntimePolicy(rate_per_sec=5.0, burst=6.0, jitter_max_sec=0.1, failure_threshold=6, cooldown_seconds=120),
    "neodb": SourceRuntimePolicy(rate_per_sec=3.0, burst=4.0, jitter_max_sec=0.15, failure_threshold=5, cooldown_seconds=180),
}


class CircuitOpenError(RuntimeError):
    def __init__(self, source: str, retry_after: int, reason: str = "") -> None:
        self.source = source
        self.retry_after = retry_after
        self.reason = reason
        super().__init__(f"数据源 {source} 处于熔断保护中（剩余 {retry_after}s）：{reason}")


class SourceRateAndCircuitManager:
    """按数据源隔离的异步令牌桶限流器 + 风控熔断保护器"""

    def __init__(self) -> None:
        self._policies: dict[str, SourceRuntimePolicy] = {k: SourceRuntimePolicy(**vars(v)) for k, v in DEFAULT_POLICIES.items()}
        now = time.monotonic()
        self._buckets: dict[str, _BucketState] = {
            k: _BucketState(tokens=v.burst, last_refill=now) for k, v in self._policies.items()
        }
        self._circuits: dict[str, _CircuitState] = {k: _CircuitState() for k in self._policies}
        self._windows: dict[str, _WindowRing] = {k: _WindowRing() for k in self._policies}
        self._policy_version: int = 1

    def update_policy(
        self,
        source: str,
        rate_per_sec: float | None = None,
        jitter_max_sec: float | None = None,
        cooldown_seconds: int | None = None,
    ) -> None:
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        changed = False
        if rate_per_sec is not None and rate_per_sec > 0:
            if policy.rate_per_sec != rate_per_sec:
                changed = True
            policy.rate_per_sec = rate_per_sec
            policy.burst = max(1.0, min(40.0, rate_per_sec * 1.5))
        if jitter_max_sec is not None and jitter_max_sec >= 0:
            if policy.jitter_max_sec != jitter_max_sec:
                changed = True
            policy.jitter_max_sec = jitter_max_sec
        if cooldown_seconds is not None and cooldown_seconds > 0:
            if policy.cooldown_seconds != cooldown_seconds:
                changed = True
            policy.cooldown_seconds = cooldown_seconds
        if changed:
            self._policy_version += 1
        self._buckets.setdefault(source, _BucketState(tokens=policy.burst, last_refill=time.monotonic()))
        self._circuits.setdefault(source, _CircuitState())
        self._windows.setdefault(source, _WindowRing())

    def check_circuit(self, source: str, *, count_skip: bool = True, claim_probe: bool = False) -> int:
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        circuit = self._circuits.setdefault(source, _CircuitState())
        if circuit.status == "open" and circuit.opened_at is not None:
            elapsed = time.monotonic() - circuit.opened_at
            if elapsed >= policy.cooldown_seconds:
                circuit.status = "half_open"
                circuit.half_open_probe_in_flight = False
            else:
                if count_skip:
                    circuit.blocked_skips += 1
                remaining = max(1, int(policy.cooldown_seconds - elapsed))
                raise CircuitOpenError(source, remaining, circuit.last_error)
        if circuit.status == "half_open":
            if circuit.half_open_probe_in_flight:
                if count_skip:
                    circuit.blocked_skips += 1
                raise CircuitOpenError(source, 5, circuit.last_error or "半开探测进行中，暂缓并发放行")
            if claim_probe:
                circuit.half_open_probe_in_flight = True
        return circuit.generation

    async def acquire(self, source: str) -> int:
        # 发送前初检：已熔断时直接快速失败，不消耗令牌也不计入已发送请求
        self.check_circuit(source, count_skip=True, claim_probe=False)
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        bucket = self._buckets.setdefault(source, _BucketState(tokens=policy.burst, last_refill=time.monotonic()))
        circuit = self._circuits.setdefault(source, _CircuitState())
        window = self._windows.setdefault(source, _WindowRing())

        wait_sec = 0.0
        async with bucket.get_lock():
            now = time.monotonic()
            elapsed = now - bucket.last_refill
            bucket.tokens = min(policy.burst, bucket.tokens + elapsed * policy.rate_per_sec)
            bucket.last_refill = now
            if bucket.tokens >= 1.0:
                bucket.tokens -= 1.0
            else:
                wait_sec = (1.0 - bucket.tokens) / policy.rate_per_sec
                bucket.tokens = 0.0
                bucket.last_refill = now + wait_sec

        if policy.jitter_max_sec > 0:
            wait_sec += random.uniform(0.0, policy.jitter_max_sec)
        if wait_sec > 0:
            await asyncio.sleep(wait_sec)

        # 等待结束后、实际发送前二次复查熔断态与代次（半开仅放行单个受控探测）
        gen = self.check_circuit(source, count_skip=True, claim_probe=True)

        circuit.total_requests += 1
        window.record_send()
        # 在实际放行请求处记录跨进程共享按源每日计数（用于多实例统一预算核算）
        try:
            from app.core.cluster_state import increment_source_daily_usage

            await increment_source_daily_usage(source, 1)
        except Exception:
            pass
        return gen

    def release_probe(self, source: str, generation: int | None = None) -> None:
        circuit = self._circuits.setdefault(source, _CircuitState())
        if circuit.status == "half_open" and (generation is None or generation == circuit.generation):
            circuit.half_open_probe_in_flight = False

    def record_channel_hit(self, source: str, channel: str) -> None:
        if not channel:
            return
        circuit = self._circuits.setdefault(source, _CircuitState())
        circuit.channel_stats[channel] = int(circuit.channel_stats.get(channel, 0)) + 1

    def record_success(
        self,
        source: str,
        *,
        generation: int | None = None,
        latency_ms: float | None = None,
        is_404: bool = False,
        channel: str | None = None,
    ) -> None:
        circuit = self._circuits.setdefault(source, _CircuitState())
        window = self._windows.setdefault(source, _WindowRing())
        if latency_ms is not None:
            window.record_complete(latency_ms)
        if channel:
            circuit.channel_stats[channel] = int(circuit.channel_stats.get(channel, 0)) + 1

        # 熔断打开后，任何迟到成功响应或旧代次响应均不得直接关闭熔断
        if circuit.status == "open":
            return
        if generation is not None and generation != circuit.generation:
            return

        if circuit.status == "half_open":
            circuit.consecutive_failures = 0
            circuit.status = "closed"
            circuit.opened_at = None
            circuit.half_open_probe_in_flight = False
            circuit.generation += 1
            if not is_404:
                circuit.last_error = ""
            return

        circuit.consecutive_failures = 0
        if not is_404:
            circuit.last_error = ""

    def record_failure(
        self,
        source: str,
        error: str,
        immediate_trip: bool = False,
        *,
        generation: int | None = None,
        status_code: int | None = None,
        is_risk_block: bool = False,
        is_timeout: bool = False,
        latency_ms: float | None = None,
    ) -> None:
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        circuit = self._circuits.setdefault(source, _CircuitState())
        window = self._windows.setdefault(source, _WindowRing())
        if latency_ms is not None:
            window.record_complete(latency_ms)

        safe_err = redact_sensitive_text(str(error or ""))[:300]
        circuit.total_failures += 1
        if is_risk_block or status_code in (403, 418):
            circuit.http_403_418_count += 1
        elif status_code == 429:
            circuit.http_429_count += 1
        if is_timeout:
            circuit.timeout_count += 1

        # 旧代次迟到失败且熔断已打开时不重复增加熔断触发计数
        if generation is not None and generation < circuit.generation and circuit.status == "open":
            return

        circuit.consecutive_failures += 1
        circuit.last_error = safe_err
        now_iso = datetime.now(timezone.utc).isoformat()
        if is_risk_block or status_code in (401, 403, 418, 429):
            circuit.last_risk_error = safe_err
            circuit.last_risk_at = now_iso

        was_half_open = circuit.status == "half_open"
        if immediate_trip or is_risk_block or was_half_open or circuit.consecutive_failures >= policy.failure_threshold:
            if circuit.status != "open":
                circuit.cooldown_triggers += 1
            circuit.status = "open"
            circuit.opened_at = time.monotonic()
            circuit.half_open_probe_in_flight = False
            circuit.generation += 1
            circuit.last_risk_error = safe_err
            circuit.last_risk_at = now_iso

    def reset_circuit(self, source: str) -> None:
        circuit = self._circuits.setdefault(source, _CircuitState())
        circuit.status = "closed"
        circuit.consecutive_failures = 0
        circuit.opened_at = None
        circuit.half_open_probe_in_flight = False
        circuit.last_error = ""
        circuit.generation += 1

    def snapshot_status(self) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        now_sec = int(time.time())
        out: dict[str, dict[str, Any]] = {}
        for source, circuit in self._circuits.items():
            policy = self._policies[source]
            window = self._windows.setdefault(source, _WindowRing())
            win_stats = window.summarize(now_sec)
            retry_after = 0
            status = circuit.status
            if status == "open" and circuit.opened_at is not None:
                rem = policy.cooldown_seconds - (now - circuit.opened_at)
                if rem <= 0:
                    status = "half_open"
                else:
                    retry_after = int(rem)
            out[source] = {
                "status": status,
                "rate_per_sec": policy.rate_per_sec,
                "jitter_max_sec": policy.jitter_max_sec,
                "cooldown_seconds": policy.cooldown_seconds,
                "consecutive_failures": circuit.consecutive_failures,
                "total_requests": circuit.total_requests,
                "total_failures": circuit.total_failures,
                "cooldown_triggers": circuit.cooldown_triggers,
                "blocked_skips": circuit.blocked_skips,
                "http_403_418_count": circuit.http_403_418_count,
                "http_429_count": circuit.http_429_count,
                "timeout_count": circuit.timeout_count,
                "last_risk_error": circuit.last_risk_error,
                "last_risk_at": circuit.last_risk_at,
                "channel_stats": dict(circuit.channel_stats),
                "retry_after_seconds": retry_after,
                "last_error": circuit.last_error,
                "policy_version": self._policy_version,
                **win_stats,
            }
        return out


rate_circuit_manager = SourceRateAndCircuitManager()

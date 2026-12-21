from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field
from typing import Any
import weakref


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
class _CircuitState:
    status: str = "closed"  # closed | open | half_open
    consecutive_failures: int = 0
    opened_at: float | None = None
    last_error: str = ""
    total_requests: int = 0
    total_failures: int = 0
    cooldown_triggers: int = 0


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

    def update_policy(
        self,
        source: str,
        rate_per_sec: float | None = None,
        jitter_max_sec: float | None = None,
        cooldown_seconds: int | None = None,
    ) -> None:
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        if rate_per_sec is not None and rate_per_sec > 0:
            policy.rate_per_sec = rate_per_sec
            policy.burst = max(1.0, min(40.0, rate_per_sec * 1.5))
        if jitter_max_sec is not None and jitter_max_sec >= 0:
            policy.jitter_max_sec = jitter_max_sec
        if cooldown_seconds is not None and cooldown_seconds > 0:
            policy.cooldown_seconds = cooldown_seconds
        self._buckets.setdefault(source, _BucketState(tokens=policy.burst, last_refill=time.monotonic()))
        self._circuits.setdefault(source, _CircuitState())

    def check_circuit(self, source: str) -> None:
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        circuit = self._circuits.setdefault(source, _CircuitState())
        if circuit.status == "open" and circuit.opened_at is not None:
            elapsed = time.monotonic() - circuit.opened_at
            if elapsed >= policy.cooldown_seconds:
                circuit.status = "half_open"
            else:
                remaining = max(1, int(policy.cooldown_seconds - elapsed))
                raise CircuitOpenError(source, remaining, circuit.last_error)

    async def acquire(self, source: str) -> None:
        self.check_circuit(source)
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        bucket = self._buckets.setdefault(source, _BucketState(tokens=policy.burst, last_refill=time.monotonic()))
        circuit = self._circuits.setdefault(source, _CircuitState())
        circuit.total_requests += 1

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
        # 在实际放行请求处记录跨进程共享按源每日计数（用于多实例统一预算核算）
        try:
            from app.core.cluster_state import increment_source_daily_usage

            await increment_source_daily_usage(source, 1)
        except Exception:
            pass

    def record_success(self, source: str) -> None:
        circuit = self._circuits.setdefault(source, _CircuitState())
        circuit.consecutive_failures = 0
        circuit.status = "closed"
        circuit.opened_at = None
        circuit.last_error = ""

    def record_failure(self, source: str, error: str, immediate_trip: bool = False) -> None:
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        circuit = self._circuits.setdefault(source, _CircuitState())
        circuit.consecutive_failures += 1
        circuit.total_failures += 1
        circuit.last_error = error[:300]
        if immediate_trip or circuit.consecutive_failures >= policy.failure_threshold:
            if circuit.status != "open":
                circuit.cooldown_triggers += 1
            circuit.status = "open"
            circuit.opened_at = time.monotonic()

    def reset_circuit(self, source: str) -> None:
        circuit = self._circuits.setdefault(source, _CircuitState())
        circuit.status = "closed"
        circuit.consecutive_failures = 0
        circuit.opened_at = None
        circuit.last_error = ""

    def snapshot_status(self) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        out: dict[str, dict[str, Any]] = {}
        for source, circuit in self._circuits.items():
            policy = self._policies[source]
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
                "retry_after_seconds": retry_after,
                "last_error": circuit.last_error,
            }
        return out


rate_circuit_manager = SourceRateAndCircuitManager()

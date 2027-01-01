from __future__ import annotations

import asyncio
from collections import OrderedDict, deque
from contextvars import ContextVar
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import logging
import math
import random
import secrets
import time
from typing import Any
import weakref

from app.core.cache import cache
from app.core.config import get_settings
from app.core.log_archiver import redact_sensitive_text, sanitize_exception_message
from app.core.usage_buffer import usage_buffer

logger = logging.getLogger("mediadb.limiter")


@dataclass
class SourceRuntimePolicy:
    rate_per_sec: float = 5.0
    burst: float = 5.0
    jitter_max_sec: float = 0.0
    failure_threshold: int = 5
    cooldown_seconds: int = 300
    half_open_probe_timeout_sec: float = 45.0


@dataclass
class AcquireLease:
    """受代次与探测令牌保护的请求放行租约：确保取消/异常路径绝不泄漏半开探测锁与发送账本"""

    source: str
    operation: str
    generation: int
    is_probe: bool = False
    probe_token: str = ""
    token_wait_ms: float = 0.0
    settled: bool = False
    is_redirect_hop: bool = False
    is_retry: bool = False
    counted_as_sent: bool = False
    request_sent: bool = False
    cancelled_before_send: bool = False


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


def _percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 1)
    idx = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(len(sorted_vals) - 1, lo + 1)
    frac = idx - lo
    val = sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac
    return round(val, 1)


@dataclass
class _WindowRing:
    """固定 300 秒环形时间窗：记录发送量与仅成功业务样本的耗时总和及分位数"""

    size: int = 300
    _slots: list[list[float]] = field(init=False, repr=False)
    _success_samples: deque[tuple[int, float]] = field(default_factory=lambda: deque(maxlen=500), repr=False)

    def __post_init__(self) -> None:
        # 每槽格式: [epoch_sec, sent_count, completed_ok_count, latency_sum_ms, error_count]
        self._slots = [[0.0, 0.0, 0.0, 0.0, 0.0] for _ in range(self.size)]

    def _slot(self, now_sec: int) -> list[float]:
        slot = self._slots[now_sec % self.size]
        if int(slot[0]) != now_sec:
            slot[0] = float(now_sec)
            slot[1] = 0.0
            slot[2] = 0.0
            slot[3] = 0.0
            slot[4] = 0.0
        return slot

    def record_send(self, now_sec: int | None = None) -> None:
        sec = int(time.time()) if now_sec is None else int(now_sec)
        self._slot(sec)[1] += 1.0

    def record_complete(self, latency_ms: float, *, ok: bool = True, now_sec: int | None = None) -> None:
        sec = int(time.time()) if now_sec is None else int(now_sec)
        slot = self._slot(sec)
        val = max(0.0, float(latency_ms))
        if ok:
            slot[2] += 1.0
            slot[3] += val
            self._success_samples.append((sec, val))
        else:
            slot[4] += 1.0

    def summarize(self, now_sec: int | None = None) -> dict[str, Any]:
        sec = int(time.time()) if now_sec is None else int(now_sec)
        sent_1m = 0
        sent_5m = 0
        completed_5m = 0
        errors_5m = 0
        latency_sum_5m = 0.0
        for ts_f, s_cnt, c_cnt, lat_sum, err_cnt in self._slots:
            ts = int(ts_f)
            if ts <= 0:
                continue
            age = sec - ts
            if 0 <= age < 300:
                sent_5m += int(s_cnt)
                completed_5m += int(c_cnt)
                latency_sum_5m += float(lat_sum)
                errors_5m += int(err_cnt)
                if age < 60:
                    sent_1m += int(s_cnt)
        # 剔除超出 300s 的成功样本用于 P50/P95 计算
        while self._success_samples and (sec - self._success_samples[0][0]) >= 300:
            self._success_samples.popleft()
        recent_lats = sorted(lat for ts, lat in self._success_samples if 0 <= (sec - ts) < 300)
        avg_lat = round(latency_sum_5m / completed_5m, 1) if completed_5m > 0 else None
        p50_lat = _percentile(recent_lats, 50.0)
        p95_lat = _percentile(recent_lats, 95.0)
        return {
            "sent_1m": sent_1m,
            "sent_5m": sent_5m,
            "completed_5m": completed_5m,
            "errors_5m": errors_5m,
            "latency_sum_5m": round(latency_sum_5m, 2),
            "actual_rps_1m": round(sent_1m / 60.0, 3),
            "actual_rpm_1m": round(float(sent_1m), 1),
            "actual_rps_5m": round(sent_5m / 300.0, 3),
            "actual_rpm_5m": round(sent_5m / 5.0, 1),
            "avg_latency_ms": avg_lat,
            "p50_latency_ms_5m": p50_lat,
            "p95_latency_ms_5m": p95_lat,
        }


@dataclass
class _CircuitState:
    status: str = "closed"  # closed | open | half_open
    consecutive_failures: int = 0
    opened_at: float | None = None
    opened_at_baseline: float | None = None
    opened_until_epoch: float = 0.0
    opened_until_mono: float = 0.0
    last_open_deadline_epoch: float = 0.0
    last_recovered_at_epoch: float = 0.0
    last_recovery_published_at_epoch: float = 0.0
    last_recovery_received_at_epoch: float = 0.0
    last_recovery_propagation_ms: float | None = None
    operation_cooldowns: dict[str, float] = field(default_factory=dict)
    op_429_ramp_until_epoch: dict[str, float] = field(default_factory=dict)
    op_generation: dict[str, int] = field(default_factory=dict)
    op_local_rejected: dict[str, int] = field(default_factory=dict)
    op_last_permit_until_epoch: dict[str, float] = field(default_factory=dict)
    op_last_reverify_reason: dict[str, str] = field(default_factory=dict)
    last_error: str = ""
    # 全生命周期分离计数
    queued_count: int = 0
    admitted_count: int = 0
    sent_count: int = 0
    completed_count: int = 0
    rejected_count: int = 0
    cancelled_before_send_count: int = 0
    cancelled_in_flight_count: int = 0
    redirect_hops_count: int = 0
    retries_count: int = 0
    # 历史兼容总计数
    total_requests: int = 0
    total_failures: int = 0
    cooldown_triggers: int = 0
    generation: int = 0
    manual_reset_generation: int = 0
    manual_reset_at_epoch: float = 0.0
    half_open_probe_in_flight: bool = False
    half_open_probe_started_at: float | None = None
    half_open_probe_token: str = ""
    blocked_skips: int = 0
    # 严格分离原始状态码与业务风控拦截
    http_403_418_count: int = 0
    risk_block_count: int = 0
    http_429_count: int = 0
    timeout_count: int = 0
    http_400_item_isolated_count: int = 0
    http_400_op_paused_count: int = 0
    error_class_counts: dict[str, int] = field(default_factory=dict)
    isolated_item_keys: dict[str, float] = field(default_factory=dict)
    op_400_distinct_targets: dict[str, dict[str, float]] = field(default_factory=dict)
    op_429_events: dict[str, deque[float]] = field(default_factory=dict)
    op_cooldown_seconds_sum: dict[str, float] = field(default_factory=dict)
    op_timeout_events: dict[str, deque[tuple[float, bool]]] = field(default_factory=dict)
    op_timeout_degraded: dict[str, bool] = field(default_factory=dict)
    op_timeout_clean_windows: dict[str, int] = field(default_factory=dict)
    op_timeout_last_clean_window_idx: dict[str, int] = field(default_factory=dict)
    op_degraded_in_flight: dict[str, int] = field(default_factory=dict)
    op_degraded_next_probe_at: dict[str, float] = field(default_factory=dict)
    op_degraded_consecutive_probe_fails: dict[str, int] = field(default_factory=dict)
    optional_budget_events: deque[float] = field(default_factory=lambda: deque(maxlen=600))
    aged_optional_events: deque[float] = field(default_factory=lambda: deque(maxlen=600))
    optional_reservations: OrderedDict[str, dict[str, Any]] = field(default_factory=OrderedDict)
    manual_optional_override_count: int = 0
    connectivity_recoveries: int = 0
    business_recoveries: int = 0
    last_blocked_operation: str = ""
    pending_business_recovery_op: str = ""
    op_consecutive_429: dict[str, int] = field(default_factory=dict)
    op_retry_after_sources: dict[str, dict[str, int]] = field(default_factory=dict)
    op_next_allowed_monotonic: dict[str, float] = field(default_factory=dict)
    last_shared_sync_epoch: float = 0.0
    last_trip_was_risk: bool = False
    recovered_from_403_at_epoch: float = 0.0
    ramp_last_search_epoch: float = 0.0
    search_ramp_deferred_count: int = 0
    last_risk_error: str = ""
    last_risk_at: str | None = None
    channel_stats: dict[str, int] = field(default_factory=dict)
    operation_stats: dict[str, dict[str, int]] = field(default_factory=dict)


DEFAULT_POLICIES: dict[str, SourceRuntimePolicy] = {
    "tmdb": SourceRuntimePolicy(rate_per_sec=30.0, burst=35.0, jitter_max_sec=0.0, failure_threshold=10, cooldown_seconds=60),
    "douban": SourceRuntimePolicy(rate_per_sec=0.2, burst=2.0, jitter_max_sec=1.5, failure_threshold=2, cooldown_seconds=900),
    "bangumi": SourceRuntimePolicy(rate_per_sec=5.0, burst=6.0, jitter_max_sec=0.1, failure_threshold=6, cooldown_seconds=120),
    "neodb": SourceRuntimePolicy(rate_per_sec=3.0, burst=4.0, jitter_max_sec=0.15, failure_threshold=5, cooldown_seconds=180),
}


class CircuitOpenError(RuntimeError):
    def __init__(
        self,
        source: str,
        retry_after: int,
        reason: str = "",
        *,
        operation: str = "",
        retry_after_at: datetime | None = None,
    ) -> None:
        self.source = source
        self.retry_after = max(1, int(retry_after))
        self.reason = redact_sensitive_text(reason or "")
        self.operation = operation
        self.retry_after_at = retry_after_at or datetime.fromtimestamp(
            time.time() + self.retry_after, tz=timezone.utc
        )
        op_tag = f"/{operation}" if operation else ""
        super().__init__(f"数据源 {source}{op_tag} 处于冷却/熔断保护中（剩余 {self.retry_after}s）：{self.reason}")


class SourceRateAndCircuitManager:
    """
    按数据源隔离的异步令牌桶限流器 + 风控熔断保护器：
    - 受代次和令牌保护的半开单探测（支持取消自动释放与超时过期自动回收）；
    - 支持 source + operation 级 Retry-After 截止时间，绝不早于上游允许时刻发送；
    - 严格区分原始 403/418 状态码、业务风控拦截、429 与保护跳过数；
    - 支持基于 Redis 的跨进程共享冷却截止时间与半开单探测协调；
    - 独立统计图片 CDN 请求与占位图过滤。
    """

    def __init__(self) -> None:
        self._policies: dict[str, SourceRuntimePolicy] = {k: SourceRuntimePolicy(**vars(v)) for k, v in DEFAULT_POLICIES.items()}
        now = time.monotonic()
        self._buckets: dict[str, _BucketState] = {
            k: _BucketState(tokens=v.burst, last_refill=now) for k, v in self._policies.items()
        }
        self._circuits: dict[str, _CircuitState] = {k: _CircuitState() for k in self._policies}
        self._windows: dict[str, _WindowRing] = {k: _WindowRing() for k in self._policies}
        self._image_host_stats: dict[str, dict[str, int]] = {}
        self._policy_version: int = 1
        self._applied_sources_revision: int = 1
        self._policy_sync_error: str = ""
        self._coordination_degraded: bool = False
        self._shared_sync_cache: dict[str, float] = {}
        self._pending_shared_tasks: set[asyncio.Task[Any]] = set()
        # 每个请求在当前协程独立结算，不能回扣另一个请求的有效响应。
        self._validation: ContextVar[tuple[str, str, int, int, bool] | None] = ContextVar("source_validation", default=None)
        self._shared_publish_ok_count: int = 0
        self._shared_publish_fail_count: int = 0
        # v1.2.15 P0-A：配置了 Redis 协调时，受风控高敏源在协调存储不可用时暂停自动放行
        self._strict_coordination_sources: set[str] = {"douban"}
        # v1.2.12 H8：403/418 恢复爬坡节流配置 (duration_sec, search_interval_sec)，只收紧不突破 0.2 req/s 总限速
        self._search_ramp_configs: dict[str, tuple[int, int]] = {"douban": (600, 120)}
        # v1.2.13 T5：单操作独立最小间隔排期（如 NeoDB 外链查询与 UUID 详情分开节拍）
        self._op_min_intervals: dict[tuple[str, str], float] = {
            ("neodb", "neodb_fetch_external"): 2.5,
        }

    def configure_operation_min_interval(self, source: str, operation: str, min_interval_seconds: float) -> None:
        key = (str(source).strip(), str(operation).strip())
        val = max(0.0, min(120.0, float(min_interval_seconds)))
        if val <= 0:
            self._op_min_intervals.pop(key, None)
        else:
            self._op_min_intervals[key] = val

    def get_operation_min_interval(self, source: str, operation: str) -> float:
        return float(self._op_min_intervals.get((str(source).strip(), str(operation).strip()), 0.0))

    def configure_search_ramp(self, source: str, *, duration_seconds: int = 600, interval_seconds: int = 120) -> None:
        dur = max(0, min(3600, int(duration_seconds)))
        itv = max(10, min(600, int(interval_seconds)))
        self._search_ramp_configs[str(source)] = (dur, itv)

    def is_search_ramp_up_active(self, source: str = "douban", *, now_epoch: float | None = None) -> tuple[bool, float]:
        circuit = self._circuits.get(source)
        if circuit is None or circuit.recovered_from_403_at_epoch <= 0:
            return False, 0.0
        dur, _ = self._search_ramp_configs.get(source, (0, 120))
        if dur <= 0:
            return False, 0.0
        ref_ep = time.time() if now_epoch is None else float(now_epoch)
        rem = (circuit.recovered_from_403_at_epoch + float(dur)) - ref_ep
        if rem <= 0:
            return False, 0.0
        return True, rem

    def get_recovery_ramp_rate_multiplier(
        self,
        source: str = "douban",
        *,
        operation: str = "",
        now_epoch: float | None = None,
    ) -> float:
        """
        v1.2.13 T4/H8 + v1.2.16 P1-1：保护/429 恢复后阶梯爬坡倍率（只收紧不放宽）：
        - 403/418 整源恢复后：前半窗口 25%，后半窗口 50%，满窗口恢复 100%；
        - NeoDB 429 操作冷却结束后 180 秒内施加 0.5x 平滑恢复爬坡，消除冷却解除瞬间二次撞限。
        """
        ref_ep = time.time() if now_epoch is None else float(now_epoch)
        mult = 1.0
        ramp_active, rem = self.is_search_ramp_up_active(source, now_epoch=ref_ep)
        if ramp_active:
            dur, _ = self._search_ramp_configs.get(source, (0, 120))
            if dur > 0:
                elapsed = max(0.0, float(dur) - float(rem))
                mult = 0.25 if elapsed < (float(dur) * 0.5) else 0.50

        circuit = self._circuits.get(source)
        if circuit is not None and circuit.op_429_ramp_until_epoch:
            op_k = (operation or "").strip()
            if op_k:
                ramp_u = float(circuit.op_429_ramp_until_epoch.get(op_k, 0.0))
                if ramp_u > ref_ep:
                    mult = min(mult, 0.50)
                elif ramp_u > 0.0:
                    circuit.op_429_ramp_until_epoch.pop(op_k, None)
            elif source == "neodb":
                expired_ops = [k for k, v in circuit.op_429_ramp_until_epoch.items() if v <= ref_ep]
                for ek in expired_ops:
                    circuit.op_429_ramp_until_epoch.pop(ek, None)
                if circuit.op_429_ramp_until_epoch:
                    mult = min(mult, 0.50)
        return mult

    def is_search_ramp_throttled(self, source: str = "douban", *, now_epoch: float | None = None) -> tuple[bool, float]:
        """无副作用检查当前是否处于恢复爬坡期的搜索间隔退避窗口内（供调度器与 Worker 派发/唤醒前共用）"""
        circuit = self._circuits.get(source)
        if circuit is None or circuit.status != "closed":
            return False, 0.0
        ref_ep = time.time() if now_epoch is None else float(now_epoch)
        ramp_active, _ = self.is_search_ramp_up_active(source, now_epoch=ref_ep)
        if not ramp_active or circuit.ramp_last_search_epoch <= 0:
            return False, 0.0
        _, ramp_itv = self._search_ramp_configs.get(source, (600, 120))
        rem_ramp = float(ramp_itv) - (ref_ep - circuit.ramp_last_search_epoch)
        if rem_ramp <= 0:
            return False, 0.0
        return True, rem_ramp

    def _schedule_shared_ramp_publish(self, source: str, recovered_at_epoch: float) -> None:
        if recovered_at_epoch <= 0 or not (get_settings().redis_url or "").strip():
            return
        dur, _ = self._search_ramp_configs.get(source, (600, 120))
        if dur <= 0:
            return
        try:
            loop = asyncio.get_running_loop()
            task = loop.create_task(self._publish_shared_ramp(source, recovered_at_epoch, dur + 15))
            self._track_shared_task(task)
        except RuntimeError:
            pass

    def _schedule_shared_recovery_publish(
        self,
        source: str,
        recovered_at_epoch: float,
        *,
        reset_gen: int = 0,
        generation: int = 0,
    ) -> None:
        """v1.2.16 P0-1：半开探测实现有效业务恢复闭合时，向 Redis 原子广播恢复时刻与代次供非发包角色同步回 closed"""
        if recovered_at_epoch <= 0 or not (get_settings().redis_url or "").strip():
            return
        try:
            loop = asyncio.get_running_loop()
            task = loop.create_task(
                self._publish_shared_recovery(
                    source,
                    recovered_at_epoch,
                    reset_gen=reset_gen,
                    generation=generation,
                )
            )
            self._track_shared_task(task)
        except RuntimeError:
            pass

    @staticmethod
    def _parse_shared_recovery_value(raw_val: Any) -> tuple[float, int, int]:
        sval = raw_val.decode("utf-8", errors="ignore") if isinstance(raw_val, (bytes, bytearray)) else str(raw_val or "")
        parts = sval.split("|")
        if not parts:
            return 0.0, 0, 0
        try:
            rec_ep = float(parts[0])
        except ValueError:
            return 0.0, 0, 0
        rgen = 0
        gen = 0
        if len(parts) > 1:
            try:
                rgen = int(parts[1])
            except ValueError:
                rgen = 0
        if len(parts) > 2:
            try:
                gen = int(parts[2])
            except ValueError:
                gen = 0
        return rec_ep, rgen, gen

    async def _publish_shared_recovery(
        self,
        source: str,
        recovered_at_epoch: float,
        *,
        reset_gen: int = 0,
        generation: int = 0,
    ) -> bool:
        client = cache._get_redis_client()
        if client is None:
            self._shared_publish_fail_count += 1
            self._coordination_degraded = True
            return False
        key = f"mediadb:recovered:src:{source}"
        payload = f"{recovered_at_epoch:.3f}|{int(reset_gen)}|{int(generation)}"
        ttl = 86400
        lua_max_rec = (
            "local cur = redis.call('GET', KEYS[1]) "
            "if cur then "
            "  local sep1 = string.find(cur, '|', 1, true) "
            "  local old_t = tonumber(sep1 and string.sub(cur, 1, sep1 - 1) or cur) or 0 "
            "  local old_g = 0 "
            "  if sep1 then "
            "    local sep2 = string.find(cur, '|', sep1 + 1, true) "
            "    old_g = tonumber(sep2 and string.sub(cur, sep1 + 1, sep2 - 1) or string.sub(cur, sep1 + 1)) or 0 "
            "  end "
            "  local new_t = tonumber(ARGV[1]) or 0 "
            "  local new_g = tonumber(ARGV[2]) or 0 "
            "  if new_g < old_g or (new_g == old_g and new_t <= old_t) then return 0 end "
            "end "
            "redis.call('SET', KEYS[1], ARGV[3], 'EX', tonumber(ARGV[4])) "
            "return 1"
        )
        for attempt in range(3):
            try:
                written = False
                if hasattr(client, "eval"):
                    try:
                        await client.eval(
                            lua_max_rec,
                            1,
                            key,
                            f"{recovered_at_epoch:.3f}",
                            str(int(reset_gen)),
                            payload,
                            str(ttl),
                        )
                        written = True
                    except TypeError:
                        written = False
                if not written:
                    raw_cur = await client.get(key)
                    if raw_cur is not None:
                        old_t, old_g, _ = self._parse_shared_recovery_value(raw_cur)
                        if int(reset_gen) < old_g or (int(reset_gen) == old_g and recovered_at_epoch <= old_t):
                            self._shared_publish_ok_count += 1
                            self._coordination_degraded = False
                            return True
                    await client.set(key, payload, ex=ttl)
                self._shared_publish_ok_count += 1
                self._coordination_degraded = False
                c_pub = self._circuits.get(source)
                if c_pub is not None:
                    c_pub.last_recovery_published_at_epoch = max(c_pub.last_recovery_published_at_epoch, recovered_at_epoch)
                return True
            except Exception:
                if attempt < 2:
                    await asyncio.sleep(0.05 * (attempt + 1))
        self._shared_publish_fail_count += 1
        self._coordination_degraded = True
        return False

    def _track_shared_task(self, task: asyncio.Task[Any]) -> None:
        self._pending_shared_tasks.add(task)
        task.add_done_callback(lambda t: self._pending_shared_tasks.discard(t))

    async def flush_pending_shared_writes(self, timeout: float = 3.0) -> bool:
        """关停前等待所有在途跨进程冷却/爬坡/重置写入落盘，返回是否全部按时完成"""
        pending = [t for t in list(self._pending_shared_tasks) if not t.done()]
        if not pending:
            return True
        done, not_done = await asyncio.wait(pending, timeout=max(0.1, float(timeout)))
        return len(not_done) == 0

    async def _publish_shared_ramp(self, source: str, recovered_at_epoch: float, ttl_sec: int) -> None:
        client = cache._get_redis_client()
        if client is None:
            self._coordination_degraded = True
            return
        key = f"mediadb:ramp:{source}"
        ttl = max(10, int(ttl_sec))
        for attempt in range(3):
            try:
                raw_old = await client.get(key)
                old_ep = 0.0
                if raw_old:
                    sval = raw_old.decode("utf-8", errors="ignore") if isinstance(raw_old, (bytes, bytearray)) else str(raw_old)
                    try:
                        old_ep = float(sval.strip())
                    except ValueError:
                        old_ep = 0.0
                if recovered_at_epoch >= old_ep:
                    await client.set(key, f"{recovered_at_epoch:.3f}", ex=ttl)
                self._shared_publish_ok_count += 1
                self._coordination_degraded = False
                return
            except Exception:
                if attempt < 2:
                    await asyncio.sleep(0.05 * (attempt + 1))
        self._shared_publish_fail_count += 1
        self._coordination_degraded = True

    def set_applied_sources_revision(self, revision: int, sync_error: str = "") -> None:
        self._applied_sources_revision = max(1, int(revision or 1))
        self._policy_sync_error = redact_sensitive_text(sync_error or "")[:240]

    def get_applied_sources_revision(self) -> tuple[int, str]:
        return self._applied_sources_revision, self._policy_sync_error

    @property
    def coordination_degraded(self) -> bool:
        return self._coordination_degraded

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

    def _expire_stale_probe(self, source: str, circuit: _CircuitState, policy: SourceRuntimePolicy) -> None:
        if (
            circuit.half_open_probe_in_flight
            and circuit.half_open_probe_started_at is not None
            and (time.monotonic() - circuit.half_open_probe_started_at) >= policy.half_open_probe_timeout_sec
        ):
            logger.warning(
                "半开探测租约超时自动回收: source=%s gen=%d timeout=%.1fs",
                source,
                circuit.generation,
                policy.half_open_probe_timeout_sec,
            )
            circuit.half_open_probe_in_flight = False
            circuit.half_open_probe_started_at = None
            circuit.half_open_probe_token = ""

    def record_operation_cooldown(
        self,
        source: str,
        operation: str,
        retry_after_at: datetime,
        *,
        reason: str = "",
        also_protect_source: bool = False,
    ) -> None:
        """记录 source + operation 级上游显式冷却截止时间（遵循 RFC 9110 Retry-After）"""
        circuit = self._circuits.setdefault(source, _CircuitState())
        utc_dt = retry_after_at.replace(tzinfo=timezone.utc) if retry_after_at.tzinfo is None else retry_after_at.astimezone(timezone.utc)
        until_epoch = utc_dt.timestamp()
        op_key = (operation or "").strip()
        if op_key:
            prev = circuit.operation_cooldowns.get(op_key, 0.0)
            now_ep = time.time()
            if until_epoch > prev:
                added_sec = max(0.0, until_epoch - max(now_ep, prev))
                circuit.op_cooldown_seconds_sum[op_key] = round(
                    float(circuit.op_cooldown_seconds_sum.get(op_key, 0.0)) + added_sec, 1
                )
                circuit.operation_cooldowns[op_key] = until_epoch
                circuit.op_generation[op_key] = int(circuit.op_generation.get(op_key, 0)) + 1
                circuit.op_last_permit_until_epoch[op_key] = until_epoch
        if also_protect_source and until_epoch > circuit.opened_until_epoch:
            now_ep_p = time.time()
            now_m_p = time.monotonic()
            circuit.opened_until_epoch = until_epoch
            circuit.opened_until_mono = max(circuit.opened_until_mono, now_m_p + max(0.0, until_epoch - now_ep_p))
            if circuit.status != "open":
                circuit.status = "open"
                circuit.opened_at = now_m_p
                circuit.cooldown_triggers += 1
                circuit.generation += 1
            if reason:
                circuit.last_error = redact_sensitive_text(reason)[:300]
        self._schedule_shared_cooldown_publish(source, circuit, op_key=op_key, until_epoch=until_epoch, reason=reason)

    def _effective_open_remaining_seconds(self, source: str, circuit: _CircuitState, *, now_m: float | None = None, now_epoch: float | None = None) -> float:
        """统一计算整源熔断剩余秒数：优先使用绝对截止时间（epoch/mono），绝不因同步重设 opened_at 而重复等待完整周期"""
        if circuit.status != "open":
            return 0.0
        nm = time.monotonic() if now_m is None else float(now_m)
        ne = time.time() if now_epoch is None else float(now_epoch)
        # 兼容单元测试直接回拨 circuit.opened_at 模拟经过时间
        manual_rewind = 0.0
        if (
            circuit.opened_at is not None
            and circuit.opened_at_baseline is not None
            and circuit.opened_at < circuit.opened_at_baseline - 0.05
        ):
            manual_rewind = circuit.opened_at_baseline - circuit.opened_at
        rem_cands: list[float] = []
        if circuit.opened_until_epoch > 0:
            rem_cands.append((circuit.opened_until_epoch - manual_rewind) - ne)
        if circuit.opened_until_mono > 0:
            rem_cands.append((circuit.opened_until_mono - manual_rewind) - nm)
        if not rem_cands and circuit.opened_at is not None:
            policy = self._policies.setdefault(source, SourceRuntimePolicy())
            rem_cands.append(float(policy.cooldown_seconds) - (nm - circuit.opened_at))
        return max(0.0, max(rem_cands)) if rem_cands else 0.0

    def get_source_cooldown_until(self, source: str, *, operation: str = "") -> datetime | None:
        """返回指定源（及可选操作）当前冷却截止 UTC 时刻；未冷却返回 None"""
        circuit = self._circuits.setdefault(source, _CircuitState())
        now_epoch = time.time()
        now_m = time.monotonic()
        candidates: list[float] = []
        if circuit.status == "open":
            rem = self._effective_open_remaining_seconds(source, circuit, now_m=now_m, now_epoch=now_epoch)
            if rem > 0:
                candidates.append(now_epoch + rem)
        op_key = (operation or "").strip()
        if op_key:
            op_until = circuit.operation_cooldowns.get(op_key, 0.0)
            if op_until > now_epoch:
                candidates.append(op_until)
            deg_until = circuit.op_degraded_next_probe_at.get(op_key, 0.0)
            if circuit.op_timeout_degraded.get(op_key) and deg_until > now_epoch:
                candidates.append(deg_until)
        if not candidates:
            return None
        return datetime.fromtimestamp(max(candidates), tz=timezone.utc)

    def is_source_blocked_or_cooling(self, source: str, *, operation: str = "") -> bool:
        return self.get_source_cooldown_until(source, operation=operation) is not None

    def is_item_isolated(self, source: str, operation: str, target_key: str) -> tuple[bool, datetime | None]:
        """检查单条 (operation, target_key) 是否因确定性 400 处于隔离期"""
        tk = (target_key or "").strip()
        op_key = (operation or "").strip()
        if not tk or not op_key:
            return False, None
        circuit = self._circuits.setdefault(source, _CircuitState())
        iso_k = f"{op_key}:{tk}"
        until_ep = circuit.isolated_item_keys.get(iso_k, 0.0)
        now_ep = time.time()
        if until_ep > now_ep:
            return True, datetime.fromtimestamp(until_ep, tz=timezone.utc)
        if iso_k in circuit.isolated_item_keys:
            circuit.isolated_item_keys.pop(iso_k, None)
        return False, None

    def clear_item_isolation(self, source: str, operation: str = "", target_key: str = "") -> None:
        """内容、绑定或请求模板变化后清除单条 400 隔离以便重新验证"""
        circuit = self._circuits.setdefault(source, _CircuitState())
        if not operation and not target_key:
            circuit.isolated_item_keys.clear()
            return
        iso_k = f"{(operation or '').strip()}:{(target_key or '').strip()}"
        circuit.isolated_item_keys.pop(iso_k, None)

    def _record_op_timeout_sample(
        self,
        circuit: _CircuitState,
        operation: str,
        *,
        is_timeout: bool,
        now_epoch: float | None = None,
    ) -> None:
        if not operation:
            return
        now_ep = float(now_epoch) if now_epoch is not None else time.time()
        dq = circuit.op_timeout_events.setdefault(operation, deque(maxlen=500))
        dq.append((now_ep, is_timeout))
        cutoff = now_ep - 900.0
        while dq and dq[0][0] < cutoff:
            dq.popleft()
        total = len(dq)
        ev_list = list(dq)

        # v1.2.14 P1-3：保留高量规则（15m >=30 样本且 >15%），并补低量连续爆发规则（连续 3 次超时 或 最近 10 次完成中至少 5 次超时）
        high_vol_trip = total >= 30 and (sum(1 for _, flag in ev_list if flag) / float(total)) > 0.15
        consec_3_trip = total >= 3 and all(flag for _, flag in ev_list[-3:])
        recent_10 = ev_list[-10:]
        burst_5_of_10_trip = len(recent_10) >= 5 and sum(1 for _, flag in recent_10 if flag) >= 5

        if is_timeout and (high_vol_trip or consec_3_trip or burst_5_of_10_trip):
            was_degraded = bool(circuit.op_timeout_degraded.get(operation))
            circuit.op_timeout_degraded[operation] = True
            circuit.op_timeout_clean_windows[operation] = 0
            circuit.op_timeout_last_clean_window_idx.pop(operation, None)
            if was_degraded:
                fails = int(circuit.op_degraded_consecutive_probe_fails.get(operation, 0)) + 1
                circuit.op_degraded_consecutive_probe_fails[operation] = fails
                backoff_sec = min(120.0, 5.0 * (2.0 ** min(5, fails - 1)))
                circuit.op_degraded_next_probe_at[operation] = max(
                    float(circuit.op_degraded_next_probe_at.get(operation, 0.0)),
                    now_ep + backoff_sec,
                )
            else:
                circuit.op_degraded_consecutive_probe_fails[operation] = 1
                circuit.op_degraded_next_probe_at[operation] = max(
                    float(circuit.op_degraded_next_probe_at.get(operation, 0.0)),
                    now_ep + 5.0,
                )
            return

        if not circuit.op_timeout_degraded.get(operation):
            return

        if is_timeout:
            circuit.op_timeout_clean_windows[operation] = 0
            circuit.op_timeout_last_clean_window_idx.pop(operation, None)
            fails = int(circuit.op_degraded_consecutive_probe_fails.get(operation, 0)) + 1
            circuit.op_degraded_consecutive_probe_fails[operation] = fails
            backoff_sec = min(120.0, 5.0 * (2.0 ** min(5, fails - 1)))
            circuit.op_degraded_next_probe_at[operation] = max(
                float(circuit.op_degraded_next_probe_at.get(operation, 0.0)),
                now_ep + backoff_sec,
            )
            return

        # 探测成功：清空单探测失败退避计数，但仍需两段独立 60 秒非空健康窗口才解除降级
        circuit.op_degraded_consecutive_probe_fails.pop(operation, None)
        circuit.op_degraded_next_probe_at.pop(operation, None)
        # 恢复要求两段独立非空健康窗口（按 60 秒时间桶隔离，空窗绝不算成功，单窗口连发两次不能提前解除）
        win_idx = int(now_ep // 60.0)
        win_start = win_idx * 60.0
        win_samples = [flag for ts, flag in ev_list if ts >= win_start]
        win_healthy = bool(win_samples) and not any(win_samples)
        if total >= 30:
            rate = sum(1 for _, flag in ev_list if flag) / float(total)
            win_healthy = win_healthy and (rate < 0.05)

        if win_healthy and circuit.op_timeout_last_clean_window_idx.get(operation, -1) != win_idx:
            circuit.op_timeout_last_clean_window_idx[operation] = win_idx
            clean_w = int(circuit.op_timeout_clean_windows.get(operation, 0)) + 1
            circuit.op_timeout_clean_windows[operation] = clean_w
            if clean_w >= 2:
                circuit.op_timeout_degraded[operation] = False
                circuit.op_timeout_clean_windows[operation] = 0
                circuit.op_timeout_last_clean_window_idx.pop(operation, None)
                circuit.op_degraded_consecutive_probe_fails.pop(operation, None)
                circuit.op_degraded_next_probe_at.pop(operation, None)

    def get_operation_timeout_degradation(self, source: str, operation: str) -> dict[str, Any]:
        circuit = self._circuits.setdefault(source, _CircuitState())
        now_ep = time.time()
        dq = circuit.op_timeout_events.get(operation)
        if dq is None:
            return {"degraded": False, "samples_15m": 0, "timeout_rate_15m": 0.0}
        cutoff = now_ep - 900.0
        while dq and dq[0][0] < cutoff:
            dq.popleft()
        total = len(dq)
        to_cnt = sum(1 for _, flag in dq if flag)
        rate = round(to_cnt / float(total), 4) if total > 0 else 0.0
        return {
            "degraded": bool(circuit.op_timeout_degraded.get(operation, False)),
            "samples_15m": total,
            "timeouts_15m": to_cnt,
            "timeout_rate_15m": rate,
        }

    def estimate_window_capacity(
        self,
        source: str,
        *,
        window_seconds: float = 300.0,
        reserved_requests: int = 0,
        avg_requests_per_task: float = 1.0,
    ) -> dict[str, Any]:
        """按数据源令牌速率与 60%/30%/10% 预算拆分计算窗口可放行容量（核心/在播 60%、一般补缺 30%、可选 10%）"""
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        raw_tokens = max(0.0, float(policy.rate_per_sec) * max(1.0, float(window_seconds)))
        avail_tokens = max(0.0, raw_tokens - max(0, int(reserved_requests)))
        eff_req_per_task = max(0.5, float(avg_requests_per_task))
        return {
            "source": source,
            "window_seconds": float(window_seconds),
            "rate_per_sec": float(policy.rate_per_sec),
            "raw_tokens": round(raw_tokens, 1),
            "available_tokens": round(avail_tokens, 1),
            "budget_core_airing_tokens": round(avail_tokens * 0.60, 1),
            "budget_normal_gap_tokens": round(avail_tokens * 0.30, 1),
            "budget_optional_tokens": round(avail_tokens * 0.10, 1),
            "estimated_tasks_capacity": max(0, int(avail_tokens / eff_req_per_task)),
        }

    def check_optional_budget(
        self,
        source: str,
        *,
        window_seconds: float = 300.0,
        optional_share: float = 0.10,
        is_aged_guaranteed: bool = False,
        consume: bool = False,
    ) -> tuple[bool, int]:
        """
        检查可选字段（如演职员/简介/评分分布）在当前窗口是否仍有可消费预算（v1.2.13 T4）：
        - 按实际发出的每个子请求逐项计费，未发送可退回（refund_optional_budget_async）；
        - 保护后的零流量与恢复爬坡期绝不算作空闲富余（防止恢复瞬间可选请求涌入二次触发 403）；
        - 超龄保底基于缺口自身等待时间且受单窗口轮转上限约束，避免所有老作品一次性升级；
        - 跨进程协调降级时保守延后。
        """
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        circuit = self._circuits.setdefault(source, _CircuitState())
        window = self._windows.setdefault(source, _WindowRing())
        win_sec = max(60.0, float(window_seconds))
        now_ep = time.time()
        cutoff = now_ep - win_sec
        while circuit.optional_budget_events and circuit.optional_budget_events[0] < cutoff:
            circuit.optional_budget_events.popleft()
        while circuit.aged_optional_events and circuit.aged_optional_events[0] < cutoff:
            circuit.aged_optional_events.popleft()

        used_optional = len(circuit.optional_budget_events)
        raw_cap = max(1.0, float(policy.rate_per_sec) * win_sec)
        base_opt_quota = max(2, int(raw_cap * max(0.05, min(0.5, optional_share))))
        aged_cap = max(3, base_opt_quota)
        rem = max(0, base_opt_quota - used_optional)

        if self._coordination_degraded or circuit.status != "closed":
            return False, 0

        win_sum = window.summarize()
        sent_5m = int(win_sum.get("sent_5m") or 0)
        ramp_active, _ = self.is_search_ramp_up_active(source, now_epoch=now_ep)
        ramp_mult = self.get_recovery_ramp_rate_multiplier(source, now_epoch=now_ep)
        recently_protected = ramp_active or (
            circuit.recovered_from_403_at_epoch > 0
            and (now_ep - circuit.recovered_from_403_at_epoch) < max(win_sec, 600.0)
        )
        post_protection_zero = recently_protected or (circuit.cooldown_triggers > 0 and sent_5m == 0)
        has_surplus = (not post_protection_zero) and (sent_5m < int(raw_cap * 0.70))
        aged_ok = bool(is_aged_guaranteed and len(circuit.aged_optional_events) < aged_cap)

        if ramp_active:
            # 恢复爬坡前半段（25% 窗口）集中跑主体核验；后半段（50% 窗口）仅给未超配额的超龄缺口留机会
            if ramp_mult < 0.5:
                allowed = False
            else:
                allowed = bool(aged_ok and used_optional < base_opt_quota)
        else:
            allowed = bool(aged_ok or used_optional < base_opt_quota or has_surplus)

        if allowed and consume:
            circuit.optional_budget_events.append(now_ep)
            if is_aged_guaranteed and (ramp_active or (used_optional >= base_opt_quota and not has_surplus)):
                circuit.aged_optional_events.append(now_ep)
            rem = max(0, base_opt_quota - len(circuit.optional_budget_events))
        return allowed, rem

    async def check_optional_budget_async(
        self,
        source: str,
        *,
        window_seconds: float = 300.0,
        optional_share: float = 0.10,
        is_aged_guaranteed: bool = False,
        consume: bool = False,
    ) -> tuple[bool, int]:
        """多进程共享可选总额度检查与扣减；Redis 写入异常时保守延后"""
        allowed, rem = self.check_optional_budget(
            source,
            window_seconds=window_seconds,
            optional_share=optional_share,
            is_aged_guaranteed=is_aged_guaranteed,
            consume=False,
        )
        if not allowed:
            return False, rem
        redis_url = (get_settings().redis_url or "").strip()
        client = cache._get_redis_client() if redis_url else None
        if client is not None and consume:
            win_sec = max(60, int(window_seconds))
            policy = self._policies.setdefault(source, SourceRuntimePolicy())
            raw_cap = max(1.0, float(policy.rate_per_sec) * float(win_sec))
            base_opt_quota = max(2, int(raw_cap * max(0.05, min(0.5, optional_share))))
            aged_cap = max(3, base_opt_quota)
            circuit = self._circuits.setdefault(source, _CircuitState())
            window = self._windows.setdefault(source, _WindowRing())
            sent_5m = int((window.summarize()).get("sent_5m") or 0)
            now_ep = time.time()
            ramp_active, _ = self.is_search_ramp_up_active(source, now_epoch=now_ep)
            recently_protected = ramp_active or (
                circuit.recovered_from_403_at_epoch > 0
                and (now_ep - circuit.recovered_from_403_at_epoch) < max(float(win_sec), 600.0)
            )
            post_protection_zero = recently_protected or (circuit.cooldown_triggers > 0 and sent_5m == 0)
            has_surplus = (not post_protection_zero) and (sent_5m < int(raw_cap * 0.70))
            max_shared = (
                base_opt_quota
                if ramp_active
                else (
                    max(base_opt_quota + aged_cap, int(raw_cap * 0.50))
                    if has_surplus
                    else (base_opt_quota + (aged_cap if is_aged_guaranteed else 0))
                )
            )
            b_idx = int(now_ep // win_sec)
            r_key = f"mediadb:opt_budget:{source}:{b_idx}"
            try:
                cur_shared = int(await client.incr(r_key))
                if cur_shared == 1:
                    await client.expire(r_key, win_sec + 15)
                if cur_shared > max_shared:
                    await client.decr(r_key)
                    return False, 0
            except Exception:
                # 多进程写入共享额度失败时保守延后
                return False, 0
        if consume:
            return self.check_optional_budget(
                source,
                window_seconds=window_seconds,
                optional_share=optional_share,
                is_aged_guaranteed=is_aged_guaranteed,
                consume=True,
            )
        return True, rem

    async def reserve_optional_budget_async(
        self,
        source: str,
        *,
        window_seconds: float = 300.0,
        optional_share: float = 0.10,
        is_aged_guaranteed: bool = False,
        manual_override: bool = False,
        now_epoch: float | None = None,
    ) -> tuple[bool, str | None, int]:
        """
        v1.2.14 P1-2 统一全量与定向子请求的可选预算预留：
        - 生成唯一预留号 reservation_id，绑定原时间桶 bucket_idx、原类别 category 与原始时间戳；
        - 人工显式例外（manual_override=True）单独记账 manual_optional_override_count，不占自动可选预算；
        - 发送前取消仅允许退款 1 次，已发超时绝不退回，跨窗口退款只退原桶绝不扣新桶。
        """
        circuit = self._circuits.setdefault(source, _CircuitState())
        win_sec = max(60, int(window_seconds))
        now_ep = float(now_epoch) if now_epoch is not None else time.time()
        b_idx = int(now_ep // win_sec)

        if manual_override:
            res_id = f"optres_{source}_{b_idx}_{secrets.token_hex(6)}"
            circuit.manual_optional_override_count += 1
            circuit.optional_reservations[res_id] = {
                "source": source,
                "bucket_idx": b_idx,
                "window_seconds": win_sec,
                "event_ts": now_ep,
                "category": "manual_override",
                "redis_billed": False,
                "sent": False,
                "refunded": False,
            }
            while len(circuit.optional_reservations) > 1024:
                circuit.optional_reservations.popitem(last=False)
            return True, res_id, 0

        allowed, rem = self.check_optional_budget(
            source,
            window_seconds=float(win_sec),
            optional_share=optional_share,
            is_aged_guaranteed=is_aged_guaranteed,
            consume=False,
        )
        if not allowed:
            return False, None, rem

        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        raw_cap = max(1.0, float(policy.rate_per_sec) * float(win_sec))
        base_opt_quota = max(2, int(raw_cap * max(0.05, min(0.5, optional_share))))
        aged_cap = max(3, base_opt_quota)
        window = self._windows.setdefault(source, _WindowRing())
        sent_5m = int((window.summarize()).get("sent_5m") or 0)
        ramp_active, _ = self.is_search_ramp_up_active(source, now_epoch=now_ep)
        recently_protected = ramp_active or (
            circuit.recovered_from_403_at_epoch > 0
            and (now_ep - circuit.recovered_from_403_at_epoch) < max(float(win_sec), 600.0)
        )
        post_protection_zero = recently_protected or (circuit.cooldown_triggers > 0 and sent_5m == 0)
        has_surplus = (not post_protection_zero) and (sent_5m < int(raw_cap * 0.70))

        redis_billed = False
        redis_url = (get_settings().redis_url or "").strip()
        client = cache._get_redis_client() if redis_url else None
        if client is not None:
            max_shared = (
                base_opt_quota
                if ramp_active
                else (
                    max(base_opt_quota + aged_cap, int(raw_cap * 0.50))
                    if has_surplus
                    else (base_opt_quota + (aged_cap if is_aged_guaranteed else 0))
                )
            )
            r_key = f"mediadb:opt_budget:{source}:{b_idx}"
            try:
                cur_shared = int(await client.incr(r_key))
                if cur_shared == 1:
                    await client.expire(r_key, win_sec + 15)
                if cur_shared > max_shared:
                    await client.decr(r_key)
                    return False, None, 0
                redis_billed = True
            except Exception:
                return False, None, 0

        used_before = len(circuit.optional_budget_events)
        used_aged_category = bool(
            is_aged_guaranteed and (ramp_active or (used_before >= base_opt_quota and not has_surplus))
        )
        circuit.optional_budget_events.append(now_ep)
        if used_aged_category:
            circuit.aged_optional_events.append(now_ep)
        rem_after = max(0, base_opt_quota - len(circuit.optional_budget_events))
        res_id = f"optres_{source}_{b_idx}_{secrets.token_hex(6)}"
        circuit.optional_reservations[res_id] = {
            "source": source,
            "bucket_idx": b_idx,
            "window_seconds": win_sec,
            "event_ts": now_ep,
            "category": "aged_guaranteed" if used_aged_category else "regular_optional",
            "redis_billed": redis_billed,
            "sent": False,
            "refunded": False,
        }
        while len(circuit.optional_reservations) > 1024:
            circuit.optional_reservations.popitem(last=False)
        return True, res_id, rem_after

    def mark_optional_reservation_sent(self, reservation_id: str | None) -> None:
        """标记该预留号对应请求已实际发出；一旦发出，后续即使超时或 5xx 也绝不允许退回配额"""
        if not reservation_id:
            return
        for circuit in self._circuits.values():
            entry = circuit.optional_reservations.get(reservation_id)
            if entry is not None:
                entry["sent"] = True
                return

    async def refund_optional_reservation_async(self, reservation_id: str | None) -> bool:
        """按唯一预留号、原时间桶、原类别精确退回未实际发出的预留（仅退一次；已发出或手工例外不退可选桶）"""
        if not reservation_id:
            return False
        target_circuit: _CircuitState | None = None
        entry: dict[str, Any] | None = None
        for circuit in self._circuits.values():
            if reservation_id in circuit.optional_reservations:
                target_circuit = circuit
                entry = circuit.optional_reservations[reservation_id]
                break
        if target_circuit is None or entry is None:
            return False
        if entry.get("refunded") or entry.get("sent"):
            return False
        entry["refunded"] = True
        cat = str(entry.get("category") or "")
        if cat == "manual_override":
            target_circuit.manual_optional_override_count = max(0, target_circuit.manual_optional_override_count - 1)
            return True

        ev_ts = float(entry.get("event_ts") or 0.0)
        try:
            target_circuit.optional_budget_events.remove(ev_ts)
        except ValueError:
            pass
        if cat == "aged_guaranteed":
            try:
                target_circuit.aged_optional_events.remove(ev_ts)
            except ValueError:
                pass

        if entry.get("redis_billed"):
            redis_url = (get_settings().redis_url or "").strip()
            client = cache._get_redis_client() if redis_url else None
            if client is not None:
                src_name = str(entry.get("source") or "")
                orig_b_idx = int(entry.get("bucket_idx") or 0)
                win_sec = max(60, int(entry.get("window_seconds") or 300))
                r_key = f"mediadb:opt_budget:{src_name}:{orig_b_idx}"
                try:
                    val = int(await client.decr(r_key))
                    if val < 0:
                        await client.set(r_key, "0", ex=win_sec)
                except Exception:
                    pass
        return True

    async def refund_optional_budget_async(self, source: str, *, window_seconds: float = 300.0) -> None:
        """子请求在实际发送前因熔断/限流排队被拒时退回已预扣的可选额度（未发送不扣实发数）"""
        circuit = self._circuits.get(source)
        if circuit is not None:
            if circuit.optional_budget_events:
                circuit.optional_budget_events.pop()
            if circuit.aged_optional_events:
                circuit.aged_optional_events.pop()
        redis_url = (get_settings().redis_url or "").strip()
        client = cache._get_redis_client() if redis_url else None
        if client is not None:
            win_sec = max(60, int(window_seconds))
            b_idx = int(time.time() // win_sec)
            r_key = f"mediadb:opt_budget:{source}:{b_idx}"
            try:
                val = int(await client.decr(r_key))
                if val < 0:
                    await client.set(r_key, "0", ex=win_sec)
            except Exception:
                pass

    async def sync_shared_cooldown_batch(
        self,
        source: str,
        operations: Iterable[str] = (),
        *,
        force: bool = False,
    ) -> dict[str, Any]:
        """每轮一次性同步整源冷却与一组关键操作级冷却，返回最新截止时间与采样年龄"""
        ops = [str(op).strip() for op in operations if str(op).strip()]
        await self.sync_shared_cooldown(source, operation="", force=force)
        for op in ops:
            await self.sync_shared_cooldown(source, operation=op, force=force)
        circuit = self._circuits.setdefault(source, _CircuitState())
        now_ep = time.time()
        src_until = self.get_source_cooldown_until(source)
        op_until_map: dict[str, str] = {}
        for op in ops:
            dt = self.get_source_cooldown_until(source, operation=op)
            if dt is not None:
                op_until_map[op] = dt.isoformat()
        age_sec = round(max(0.0, now_ep - circuit.last_shared_sync_epoch), 2) if circuit.last_shared_sync_epoch > 0 else None
        return {
            "source": source,
            "source_cooldown_until": src_until.isoformat() if src_until else None,
            "operation_cooldowns": op_until_map,
            "synced_at_epoch": circuit.last_shared_sync_epoch or None,
            "sample_age_seconds": age_sec,
            "coordination_degraded": self._coordination_degraded,
        }

    def _schedule_shared_cooldown_publish(
        self,
        source: str,
        circuit: _CircuitState,
        *,
        op_key: str = "",
        until_epoch: float = 0.0,
        reason: str = "",
    ) -> None:
        if not (get_settings().redis_url or "").strip():
            return
        try:
            loop = asyncio.get_running_loop()
            task = loop.create_task(
                self._publish_shared_cooldown(
                    source,
                    source_until=circuit.opened_until_epoch,
                    op_key=op_key,
                    op_until=until_epoch,
                    reason=reason or circuit.last_error,
                    reset_gen=circuit.manual_reset_generation,
                )
            )
            self._track_shared_task(task)
        except RuntimeError:
            pass

    @staticmethod
    def _parse_shared_deadline_value(raw_val: Any) -> tuple[float, str, int]:
        sval = raw_val.decode("utf-8", errors="ignore") if isinstance(raw_val, (bytes, bytearray)) else str(raw_val or "")
        parts = sval.split("|")
        if not parts:
            return 0.0, "", 0
        try:
            until_ep = float(parts[0])
        except ValueError:
            return 0.0, "", 0
        reason = parts[1] if len(parts) > 1 else ""
        rgen = 0
        if len(parts) > 2:
            try:
                rgen = int(parts[2])
            except ValueError:
                rgen = 0
        return until_ep, reason, rgen

    async def _redis_set_max_deadline(
        self,
        client: Any,
        key: str,
        deadline_epoch: float,
        reason: str,
        ttl: int,
        *,
        reset_gen: int = 0,
    ) -> bool:
        """原子比较并保留较晚的保护截止时间；过期或更短的写入绝不缩短现有保护。"""
        safe_reason = redact_sensitive_text(reason).replace("|", " ")[:200]
        deadline_epoch = math.ceil(deadline_epoch * 1000) / 1000
        payload = f"{deadline_epoch:.3f}|{safe_reason}|{int(reset_gen)}"
        lua_max_set = (
            "local cur = redis.call('GET', KEYS[1]) "
            "if cur then "
            "  local sep1 = string.find(cur, '|', 1, true) "
            "  local old_u = tonumber(sep1 and string.sub(cur, 1, sep1 - 1) or cur) or 0 "
            "  local old_g = 0 "
            "  if sep1 then "
            "    local sep2 = string.find(cur, '|', sep1 + 1, true) "
            "    if sep2 then old_g = tonumber(string.sub(cur, sep2 + 1)) or 0 end "
            "  end "
            "  local new_u = tonumber(ARGV[1]) or 0 "
            "  local new_g = tonumber(ARGV[2]) or 0 "
            "  if new_g < old_g or (new_g == old_g and new_u <= old_u) then return 0 end "
            "end "
            "redis.call('SET', KEYS[1], ARGV[3], 'EX', tonumber(ARGV[4])) "
            "return 1"
        )
        if hasattr(client, "eval"):
            try:
                await client.eval(lua_max_set, 1, key, f"{deadline_epoch:.3f}", str(int(reset_gen)), payload, str(int(ttl)))
                return True
            except TypeError:
                pass
        # 兼容内存模拟 Redis（仅实现 get/set）
        raw_cur = await client.get(key)
        if raw_cur is not None:
            old_u, _, old_g = self._parse_shared_deadline_value(raw_cur)
            if int(reset_gen) < old_g or (int(reset_gen) == old_g and deadline_epoch <= old_u):
                return True
        await client.set(key, payload, ex=int(ttl))
        return True

    async def _publish_shared_cooldown(
        self,
        source: str,
        *,
        source_until: float,
        op_key: str = "",
        op_until: float = 0.0,
        reason: str = "",
        reset_gen: int = 0,
    ) -> bool:
        client = cache._get_redis_client()
        if client is None:
            self._shared_publish_fail_count += 1
            self._coordination_degraded = True
            return False
        now_epoch = time.time()
        need_src = source_until > now_epoch
        need_op = bool(op_key and op_until > now_epoch)
        if not need_src and not need_op:
            return True
        for attempt in range(3):
            try:
                if need_src:
                    ttl = max(5, int(source_until - now_epoch) + 10)
                    await self._redis_set_max_deadline(
                        client,
                        f"mediadb:cooldown:src:{source}",
                        source_until,
                        reason,
                        ttl,
                        reset_gen=reset_gen,
                    )
                if need_op:
                    ttl = max(5, int(op_until - now_epoch) + (190 if source == "neodb" else 10))
                    await self._redis_set_max_deadline(
                        client,
                        f"mediadb:cooldown:op:{source}:{op_key}",
                        op_until,
                        reason,
                        ttl,
                        reset_gen=reset_gen,
                    )
                self._shared_publish_ok_count += 1
                self._coordination_degraded = False
                return True
            except Exception:
                if attempt < 2:
                    await asyncio.sleep(0.05 * (attempt + 1))
        self._shared_publish_fail_count += 1
        self._coordination_degraded = True
        return False

    async def _publish_shared_reset(self, source: str, reset_gen: int, reset_at_epoch: float) -> bool:
        client = cache._get_redis_client()
        if client is None:
            self._coordination_degraded = True
            return False
        for attempt in range(3):
            try:
                await client.set(f"mediadb:reset:{source}", f"{int(reset_gen)}|{reset_at_epoch:.3f}", ex=86400)
                if hasattr(client, "delete"):
                    await client.delete(f"mediadb:cooldown:src:{source}")
                    await client.delete(f"mediadb:ramp:{source}")
                    await client.delete(f"mediadb:recovered:src:{source}")
                self._shared_publish_ok_count += 1
                self._coordination_degraded = False
                return True
            except Exception:
                if attempt < 2:
                    await asyncio.sleep(0.05 * (attempt + 1))
        self._shared_publish_fail_count += 1
        self._coordination_degraded = True
        return False

    async def sync_shared_cooldown(self, source: str, *, operation: str = "", force: bool = False) -> None:
        """从 Redis 拉取跨进程共享冷却截止时间（按 1 秒短节流，严格继承剩余时长且不缩短已有更长保护）"""
        if not (get_settings().redis_url or "").strip():
            return
        cache_k = f"{source}:{operation}"
        now_m = time.monotonic()
        if not force and (now_m - self._shared_sync_cache.get(cache_k, 0.0)) < 1.0:
            return
        self._shared_sync_cache[cache_k] = now_m
        client = cache._get_redis_client()
        if client is None:
            self._coordination_degraded = True
            return
        circuit = self._circuits.setdefault(source, _CircuitState())
        now_epoch = time.time()
        try:
            raw_reset = await client.get(f"mediadb:reset:{source}")
            remote_reset_gen = 0
            remote_reset_at = 0.0
            if raw_reset:
                rstr = raw_reset.decode("utf-8", errors="ignore") if isinstance(raw_reset, (bytes, bytearray)) else str(raw_reset)
                rparts = rstr.split("|", 1)
                try:
                    remote_reset_gen = int(rparts[0])
                    remote_reset_at = float(rparts[1]) if len(rparts) > 1 else 0.0
                except ValueError:
                    remote_reset_gen, remote_reset_at = 0, 0.0
                if remote_reset_gen > circuit.manual_reset_generation:
                    circuit.manual_reset_generation = remote_reset_gen
                    circuit.manual_reset_at_epoch = max(circuit.manual_reset_at_epoch, remote_reset_at)
                    if circuit.status == "open" and (circuit.opened_until_epoch <= 0 or remote_reset_at >= circuit.opened_until_epoch - float(self._policies.setdefault(source, SourceRuntimePolicy()).cooldown_seconds)):
                        circuit.status = "closed"
                        circuit.pending_business_recovery_op = circuit.last_blocked_operation = ""
                        circuit.opened_at = None
                        circuit.opened_until_epoch = 0.0
                        circuit.opened_until_mono = 0.0
                        circuit.consecutive_failures = 0
                        circuit.generation += 1

            raw_src = await client.get(f"mediadb:cooldown:src:{source}")
            active_remote_cooldown = False
            if raw_src:
                rem_until, rem_reason, rem_rgen = self._parse_shared_deadline_value(raw_src)
                if rem_rgen >= circuit.manual_reset_generation and rem_until > 0:
                    circuit.last_open_deadline_epoch = max(circuit.last_open_deadline_epoch, rem_until)
                cur_eff_until = max(
                    circuit.opened_until_epoch,
                    (now_epoch + max(0.0, circuit.opened_until_mono - now_m)) if circuit.opened_until_mono > 0 else 0.0,
                )
                if rem_rgen >= circuit.manual_reset_generation and rem_until > now_epoch:
                    active_remote_cooldown = True
                    if rem_until > cur_eff_until:
                        rem_sec = rem_until - now_epoch
                        circuit.opened_until_epoch = rem_until
                        # 精确继承剩余时长，绝不将 opened_at 设为 now_m 导致重算整个 cooldown_seconds 周期
                        circuit.opened_until_mono = now_m + rem_sec
                        circuit.status = "open"
                        if rem_reason:
                            circuit.last_error = rem_reason[:300]
            # v1.2.16 P0-1：无活跃远端冷却时检查有效业务恢复闭合信号，防止不发包角色永久滞留 half_open
            if not active_remote_cooldown:
                raw_rec = await client.get(f"mediadb:recovered:src:{source}")
                if raw_rec:
                    rec_at, rec_rgen, _rec_gen = self._parse_shared_recovery_value(raw_rec)
                    deadline_ref = max(circuit.opened_until_epoch, circuit.last_open_deadline_epoch)
                    local_open_expired = (
                        circuit.status == "open"
                        and self._effective_open_remaining_seconds(source, circuit, now_m=now_m, now_epoch=now_epoch) <= 0
                    )
                    if (
                        rec_at > 0
                        and rec_rgen >= circuit.manual_reset_generation
                        and rec_at > circuit.last_recovered_at_epoch
                        and rec_at >= (deadline_ref - 1.0)
                        and not circuit.half_open_probe_in_flight
                        and (circuit.status == "half_open" or local_open_expired)
                    ):
                        circuit.status = "closed"
                        circuit.consecutive_failures = 0
                        circuit.opened_at = None
                        circuit.opened_at_baseline = None
                        circuit.opened_until_epoch = 0.0
                        circuit.opened_until_mono = 0.0
                        circuit.half_open_probe_in_flight = False
                        circuit.half_open_probe_started_at = None
                        circuit.half_open_probe_token = ""
                        circuit.last_error = ""
                        circuit.last_recovered_at_epoch = rec_at
                        circuit.last_recovery_received_at_epoch = now_epoch
                        circuit.last_recovery_propagation_ms = round(max(0.0, (now_epoch - rec_at) * 1000.0), 1)
                        circuit.generation += 1
                        logger.info(
                            "跨角色接收业务恢复: source=%s gen=%d rec_at=%.3f received_at=%.3f propagation_ms=%.1f",
                            source,
                            circuit.generation,
                            rec_at,
                            now_epoch,
                            circuit.last_recovery_propagation_ms,
                        )
            if operation:
                raw_op = await client.get(f"mediadb:cooldown:op:{source}:{operation}")
                if raw_op:
                    op_until, _, op_rgen = self._parse_shared_deadline_value(raw_op)
                    if op_rgen >= circuit.manual_reset_generation and op_until > now_epoch and op_until > circuit.operation_cooldowns.get(operation, 0.0):
                        circuit.operation_cooldowns[operation] = op_until
                        circuit.op_generation[operation] = int(circuit.op_generation.get(operation, 0)) + 1
                        circuit.op_last_permit_until_epoch[operation] = op_until
                    if source == "neodb" and op_rgen >= circuit.manual_reset_generation and op_until + 180 > now_epoch:
                        circuit.op_429_ramp_until_epoch[operation] = max(
                            circuit.op_429_ramp_until_epoch.get(operation, 0.0), op_until + 180,
                        )
            raw_ramp = await client.get(f"mediadb:ramp:{source}")
            if raw_ramp:
                rval = raw_ramp.decode("utf-8", errors="ignore") if isinstance(raw_ramp, (bytes, bytearray)) else str(raw_ramp)
                try:
                    ramp_ep = float(rval.strip())
                    if ramp_ep > circuit.recovered_from_403_at_epoch:
                        circuit.recovered_from_403_at_epoch = ramp_ep
                except ValueError:
                    pass
            circuit.last_shared_sync_epoch = now_epoch
            self._coordination_degraded = False
        except Exception:
            self._coordination_degraded = True

    async def _try_claim_shared_probe(self, source: str, token: str, ttl_sec: int) -> bool:
        if not (get_settings().redis_url or "").strip():
            return True
        client = cache._get_redis_client()
        if client is None:
            self._coordination_degraded = True
            return source not in self._strict_coordination_sources
        try:
            got = bool(await client.set(f"mediadb:probe:{source}", token, nx=True, ex=max(10, int(ttl_sec))))
            self._coordination_degraded = False
            return got
        except Exception:
            self._coordination_degraded = True
            return source not in self._strict_coordination_sources

    def _schedule_release_shared_probe(self, source: str, token: str) -> None:
        if not token or not (get_settings().redis_url or "").strip():
            return
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self._release_shared_probe(source, token))
        except RuntimeError:
            pass

    async def _release_shared_probe(self, source: str, token: str) -> None:
        client = cache._get_redis_client()
        if client is None or not token:
            return
        try:
            lua = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"
            await client.eval(lua, 1, f"mediadb:probe:{source}", token)
        except Exception:
            pass

    def _check_circuit_detail(
        self,
        source: str,
        *,
        operation: str = "",
        count_skip: bool = True,
        claim_probe: bool = False,
    ) -> tuple[int, bool, str]:
        """内部校验源级熔断、操作级 Retry-After 冷却与半开单探测占位，返回 (generation, is_probe, probe_token)"""
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        circuit = self._circuits.setdefault(source, _CircuitState())
        now_m = time.monotonic()
        now_epoch = time.time()

        # 0. v1.2.15 P0-A：配置了共享 Redis 且协调存储不可用时，暂停高敏受保护来源（如豆瓣）新增自动请求，不影响其他来源
        if (
            self._coordination_degraded
            and (get_settings().redis_url or "").strip()
            and source in self._strict_coordination_sources
        ):
            if count_skip:
                circuit.blocked_skips += 1
                circuit.rejected_count += 1
            raise CircuitOpenError(
                source,
                15,
                "跨进程冷却协调存储暂不可用，暂停该源新增自动请求以防穿透保护",
                operation=operation,
            )

        # 1. 先检查源级熔断（统一基于绝对截止时间 epoch/mono，避免同步后重复等待完整周期）
        if circuit.status == "open":
            rem_sec = self._effective_open_remaining_seconds(source, circuit, now_m=now_m, now_epoch=now_epoch)
            if rem_sec <= 0:
                if circuit.opened_until_epoch > 0:
                    circuit.last_open_deadline_epoch = max(circuit.last_open_deadline_epoch, circuit.opened_until_epoch)
                circuit.status = "half_open"
                circuit.opened_until_epoch = 0.0
                circuit.opened_until_mono = 0.0
                circuit.half_open_probe_in_flight = False
                circuit.half_open_probe_started_at = None
                circuit.half_open_probe_token = ""
            else:
                if count_skip:
                    circuit.blocked_skips += 1
                    circuit.rejected_count += 1
                until_dt = datetime.fromtimestamp(now_epoch + rem_sec, tz=timezone.utc)
                raise CircuitOpenError(
                    source,
                    max(1, int(rem_sec + 0.999)),
                    circuit.last_error,
                    operation=operation,
                    retry_after_at=until_dt,
                )

        # 2. 再检查 operation 级上游 Retry-After 冷却（不早于上游允许时刻发送）
        op_key = (operation or "").strip()
        if op_key:
            op_until = circuit.operation_cooldowns.get(op_key, 0.0)
            if op_until > now_epoch:
                rem_op = op_until - now_epoch
                if count_skip:
                    circuit.blocked_skips += 1
                    circuit.rejected_count += 1
                raise CircuitOpenError(
                    source,
                    max(1, int(rem_op + 0.999)),
                    f"上游要求退避等待 (operation={op_key})",
                    operation=op_key,
                    retry_after_at=datetime.fromtimestamp(op_until, tz=timezone.utc),
                )
            elif op_key in circuit.operation_cooldowns:
                circuit.operation_cooldowns.pop(op_key, None)

        # 2.5 v1.2.12 H8：403/418 恢复爬坡期对搜索操作实施节流，优先保留容量给已绑定作品详情核验
        if circuit.status == "closed" and op_key == "douban_search":
            ramp_active, _ = self.is_search_ramp_up_active(source, now_epoch=now_epoch)
            if ramp_active:
                _, ramp_itv = self._search_ramp_configs.get(source, (600, 120))
                if circuit.ramp_last_search_epoch > 0 and (now_epoch - circuit.ramp_last_search_epoch) < float(ramp_itv):
                    rem_ramp = float(ramp_itv) - (now_epoch - circuit.ramp_last_search_epoch)
                    if count_skip:
                        circuit.blocked_skips += 1
                        circuit.rejected_count += 1
                        circuit.search_ramp_deferred_count += 1
                    raise CircuitOpenError(
                        source,
                        max(1, int(rem_ramp + 0.999)),
                        "豆瓣 403/418 恢复爬坡期暂缓非紧急搜索",
                        operation=op_key,
                        retry_after_at=datetime.fromtimestamp(now_epoch + rem_ramp, tz=timezone.utc),
                    )

        # 2.6 v1.2.14 P1-3 + v1.2.15 P0-B：单操作连续高超时降级期间（如 bangumi_episodes），限制全局单探测且失败后延后下次探测机会
        if op_key and circuit.op_timeout_degraded.get(op_key):
            deg_next_at = float(circuit.op_degraded_next_probe_at.get(op_key, 0.0))
            if deg_next_at > now_epoch:
                rem_deg = deg_next_at - now_epoch
                if count_skip:
                    circuit.blocked_skips += 1
                    circuit.rejected_count += 1
                raise CircuitOpenError(
                    source,
                    max(1, int(rem_deg + 0.999)),
                    f"操作 {op_key} 高超时降级探测退避等待中",
                    operation=op_key,
                    retry_after_at=datetime.fromtimestamp(deg_next_at, tz=timezone.utc),
                )
            in_fl = int(circuit.op_degraded_in_flight.get(op_key, 0))
            if in_fl >= 1:
                if count_skip:
                    circuit.blocked_skips += 1
                    circuit.rejected_count += 1
                raise CircuitOpenError(
                    source,
                    5,
                    f"操作 {op_key} 处于高超时低并发降级保护中（单探测进行中）",
                    operation=op_key,
                )

        # 3. 半开单探测校验（含过期自动回收）
        is_probe = False
        probe_token = ""
        if circuit.status == "half_open":
            self._expire_stale_probe(source, circuit, policy)
            if circuit.half_open_probe_in_flight:
                if count_skip:
                    circuit.blocked_skips += 1
                    circuit.rejected_count += 1
                raise CircuitOpenError(
                    source,
                    5,
                    circuit.last_error or "半开探测进行中，暂缓并发放行",
                    operation=op_key,
                )
            if claim_probe:
                probe_token = secrets.token_hex(8)
                circuit.half_open_probe_in_flight = True
                circuit.half_open_probe_started_at = now_m
                circuit.half_open_probe_token = probe_token
                is_probe = True

        return circuit.generation, is_probe, probe_token

    def check_circuit(
        self,
        source: str,
        *,
        operation: str = "",
        count_skip: bool = True,
        claim_probe: bool = False,
    ) -> int:
        """公共兼容入口：校验熔断与冷却并返回当前代次整数"""
        gen, _, _ = self._check_circuit_detail(
            source,
            operation=operation,
            count_skip=count_skip,
            claim_probe=claim_probe,
        )
        return gen

    async def _wait_shared_slot(self, source: str, operation: str, start: float, budget: float | None) -> None:
        """按 Redis 服务器的相对 TTL 协调容器，进程退出后无需主动解锁。"""
        key = f"mediadb:send-slot:{source}"
        while True:
            await self.sync_shared_cooldown(source, operation=operation, force=True)
            self.check_circuit(source, operation=operation, count_skip=True, claim_probe=False)
            rate = self._policies[source].rate_per_sec * self.get_recovery_ramp_rate_multiplier(source, operation=operation)
            spacing = max(1, math.ceil(1000 / max(0.01, rate)))
            client = cache._get_redis_client()
            try:
                if client is None:
                    raise RuntimeError("共享限流暂不可用")
                if hasattr(client, "pttl"):
                    if await client.set(key, "1", nx=True, px=spacing):
                        return
                    delay = max(0.01, int(await client.pttl(key)) / 1000)
                else:
                    delay = math.ceil(spacing / 1000)
                    if await client.set(key, "1", nx=True, ex=delay):
                        return
            except Exception as exc:
                self._coordination_degraded = True
                raise CircuitOpenError(source, 15, "共享发送间隔不可用，延后重试", operation=operation) from exc
            if time.perf_counter() - start + delay > (budget if budget is not None else 60):
                self._circuits[source].blocked_skips += 1
                self._circuits[source].rejected_count += 1
                raise CircuitOpenError(source, math.ceil(delay), "共享发送间隔超出本次等待预算", operation=operation)
            await asyncio.sleep(delay)

    async def acquire_lease(
        self,
        source: str,
        *,
        operation: str = "",
        is_redirect_hop: bool = False,
        is_retry: bool = False,
        max_wait_seconds: float | None = None,
        defer_send_accounting: bool = False,
    ) -> AcquireLease:
        """
        申请一次受代次与取消保护的放行租约：
        - 任意 await 点发生 CancelledError 或异常均立即释放半开探测资格；
        - 若预计限流排队等待超过 max_wait_seconds，绝不消耗令牌也不长阻塞协程，立即抛 CircuitOpenError 释放执行槽；
        - 按事件发生时刻北京时间入桶 usage_buffer（无同步 DB 写锁阻塞）。
        """
        await self.sync_shared_cooldown(source, operation=operation)
        self.check_circuit(source, operation=operation, count_skip=True, claim_probe=False)

        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        bucket = self._buckets.setdefault(source, _BucketState(tokens=policy.burst, last_refill=time.monotonic()))
        circuit = self._circuits.setdefault(source, _CircuitState())
        window = self._windows.setdefault(source, _WindowRing())

        jitter_sec = random.uniform(0.0, policy.jitter_max_sec) if policy.jitter_max_sec > 0 else 0.0
        t_wait_start = time.perf_counter()
        wait_sec = 0.0
        ramp_mult = self.get_recovery_ramp_rate_multiplier(source, operation=operation)
        eff_rate = max(0.01, float(policy.rate_per_sec) * ramp_mult)
        # v1.2.16 P1-1：NeoDB 限制单令牌匀速发放（eff_burst <= 1.0），彻底消除并发突发打穿 429
        eff_burst = min(float(policy.burst), 1.0) if (ramp_mult < 1.0 or source == "neodb") else float(policy.burst)
        op_min_itv = self.get_operation_min_interval(source, operation) if operation else 0.0

        async with bucket.get_lock():
            now = time.monotonic()
            elapsed = now - bucket.last_refill
            avail_tokens = min(eff_burst, bucket.tokens + elapsed * eff_rate)
            token_need_wait = 0.0 if avail_tokens >= 1.0 else (1.0 - avail_tokens) / eff_rate
            op_wait = 0.0
            if operation and op_min_itv > 0:
                op_next_m = float(circuit.op_next_allowed_monotonic.get(operation, 0.0))
                if op_next_m > now:
                    op_wait = op_next_m - now
            need_wait = max(token_need_wait, op_wait)
            projected_total_wait = need_wait + jitter_sec
            if max_wait_seconds is not None and projected_total_wait > max(0.0, float(max_wait_seconds)):
                circuit.blocked_skips += 1
                circuit.rejected_count += 1
                ra_dt = datetime.now(timezone.utc) + timedelta(seconds=max(1.0, projected_total_wait))
                raise CircuitOpenError(
                    source,
                    max(1, int(projected_total_wait) + 1),
                    f"限流排队等待({projected_total_wait:.1f}s)超过单次允许窗口({float(max_wait_seconds):.1f}s)，已释放执行槽延后补齐",
                    operation=operation,
                    retry_after_at=ra_dt,
                )
            circuit.queued_count += 1
            bucket.last_refill = now
            if avail_tokens >= 1.0:
                bucket.tokens = avail_tokens - 1.0
                if need_wait > 0:
                    wait_sec = need_wait
            else:
                wait_sec = need_wait
                bucket.tokens = 0.0
                bucket.last_refill = now + token_need_wait
            if operation and op_min_itv > 0:
                circuit.op_next_allowed_monotonic[operation] = (now + wait_sec) + op_min_itv

        wait_sec += jitter_sec
        if wait_sec > 0:
            await asyncio.sleep(wait_sec)

        if source in ("neodb", "douban") and (get_settings().redis_url or "").strip():
            await self._wait_shared_slot(source, operation, t_wait_start, max_wait_seconds)
        token_wait_ms = round((time.perf_counter() - t_wait_start) * 1000.0, 2)

        # 等待完成后再次强制同步共享冷却并原子占半开探测资格（消除 1 秒同步缓存空窗防 429/403 穿透）
        await self.sync_shared_cooldown(
            source,
            operation=operation,
            force=(wait_sec > 0.0 or source in ("neodb", "douban")),
        )
        gen, is_probe, probe_token = self._check_circuit_detail(source, operation=operation, count_skip=True, claim_probe=True)
        lease = AcquireLease(
            source=source,
            operation=operation,
            generation=gen,
            is_probe=is_probe,
            probe_token=probe_token,
            token_wait_ms=token_wait_ms,
            is_redirect_hop=is_redirect_hop,
            is_retry=is_retry,
        )
        try:
            if is_probe:
                got_shared = await self._try_claim_shared_probe(
                    source, probe_token, int(policy.half_open_probe_timeout_sec)
                )
                if not got_shared:
                    self.release_probe(source, generation=gen, probe_token=probe_token)
                    circuit.blocked_skips += 1
                    circuit.rejected_count += 1
                    raise CircuitOpenError(source, 5, "跨进程半开探测进行中，暂缓并发放行", operation=operation)

            if operation and circuit.op_timeout_degraded.get(operation):
                # 跨进程单探测约束（有 Redis 时优先占操作级单探测锁）
                if (get_settings().redis_url or "").strip():
                    deg_tok = probe_token or secrets.token_hex(6)
                    got_op_probe = await self._try_claim_shared_probe(f"{source}:op:{operation}", deg_tok, 30)
                    if not got_op_probe:
                        if is_probe:
                            self.release_probe(source, generation=gen, probe_token=probe_token)
                        circuit.blocked_skips += 1
                        circuit.rejected_count += 1
                        raise CircuitOpenError(source, 5, f"操作 {operation} 跨进程单探测进行中", operation=operation)
                    if not lease.probe_token:
                        lease.probe_token = deg_tok
                circuit.op_degraded_in_flight[operation] = int(circuit.op_degraded_in_flight.get(operation, 0)) + 1

            circuit.admitted_count += 1
            if not defer_send_accounting:
                self.commit_lease_send(lease)
            return lease
        except BaseException:
            # 关键边界：任何异常或 CancelledError 都立刻按代次/令牌释放半开探测资格
            if is_probe:
                self.release_probe(source, generation=gen, probe_token=probe_token)
            raise

    def verify_permit_before_send(self, lease: AcquireLease) -> None:
        """
        v1.2.18 P0-4：发包边界最终许可复核。
        若等待或并发期间整源熔断打开、操作级冷却生效或租约代次落后于新保护，立即本地拒绝并释放探测锁，
        绝不发出网络请求，也绝不计入 sent_count。
        """
        source = lease.source
        operation = lease.operation
        circuit = self._circuits.setdefault(source, _CircuitState())
        now_m = time.monotonic()
        now_ep = time.time()

        if circuit.status == "open":
            rem = self._effective_open_remaining_seconds(source, circuit, now_m=now_m, now_epoch=now_ep)
            if rem > 0 and not (lease.is_probe and lease.generation == circuit.generation):
                self.cancel_lease_before_send(lease, reason="pre_send_circuit_open")
                circuit.blocked_skips += 1
                circuit.rejected_count += 1
                if operation:
                    circuit.op_local_rejected[operation] = int(circuit.op_local_rejected.get(operation, 0)) + 1
                raise CircuitOpenError(
                    source,
                    max(1, int(rem + 0.999)),
                    "发前复核发现整源处于保护期，已本地拒发",
                    operation=operation,
                    retry_after_at=datetime.fromtimestamp(now_ep + rem, tz=timezone.utc),
                )

        if operation:
            op_until = float(circuit.operation_cooldowns.get(operation, 0.0))
            if op_until > now_ep:
                rem_op = op_until - now_ep
                self.cancel_lease_before_send(lease, reason="pre_send_op_cooldown")
                circuit.blocked_skips += 1
                circuit.rejected_count += 1
                circuit.op_local_rejected[operation] = int(circuit.op_local_rejected.get(operation, 0)) + 1
                raise CircuitOpenError(
                    source,
                    max(1, int(rem_op + 0.999)),
                    f"发前复核发现操作 {operation} 处于冷却期，已本地拒发",
                    operation=operation,
                    retry_after_at=datetime.fromtimestamp(op_until, tz=timezone.utc),
                )

    def commit_lease_send(self, lease: AcquireLease) -> None:
        """在真实发起网络传输边界复核许可并累加发送账本（每个租约幂等至多计 1 次）。"""
        if lease.counted_as_sent or lease.cancelled_before_send:
            return
        self.verify_permit_before_send(lease)
        lease.counted_as_sent = True
        lease.request_sent = True
        source = lease.source
        operation = lease.operation
        circuit = self._circuits.setdefault(source, _CircuitState())
        window = self._windows.setdefault(source, _WindowRing())
        circuit.sent_count += 1
        circuit.total_requests += 1
        if operation == "douban_search":
            ramp_active, _ = self.is_search_ramp_up_active(source)
            if ramp_active:
                circuit.ramp_last_search_epoch = time.time()
        if lease.is_redirect_hop:
            circuit.redirect_hops_count += 1
        if lease.is_retry:
            circuit.retries_count += 1
        if operation:
            op_st = circuit.operation_stats.setdefault(
                operation,
                {
                    "sent": 0,
                    "ok": 0,
                    "valid_ok": 0,
                    "http_404": 0,
                    "fail": 0,
                    "cancelled_before_send": 0,
                    "cancelled_in_flight": 0,
                    "http_429": 0,
                    "timeout": 0,
                    "token_wait_ms_sum": 0,
                    "latency_ms_sum": 0,
                },
            )
            op_st["sent"] += 1
            op_st["token_wait_ms_sum"] = int(op_st.get("token_wait_ms_sum") or 0) + int(round(lease.token_wait_ms))
        window.record_send()
        # 异步批量冲刷按源每日用量（按事件发生北京时间分桶，零同步 WAL 提交阻塞）
        usage_buffer.record_source_request(source, 1)

    def cancel_lease_before_send(self, lease: AcquireLease, *, reason: str = "") -> None:
        """在令牌等待后、发起真实 HTTP 传输前提前终止（如任务预算耗尽）：释放探测锁且绝不虚增 sent_count。"""
        if lease.settled:
            return
        lease.cancelled_before_send = True
        circuit = self._circuits.setdefault(lease.source, _CircuitState())
        circuit.cancelled_before_send_count += 1
        if lease.operation:
            op_st = circuit.operation_stats.setdefault(
                lease.operation,
                {
                    "sent": 0,
                    "ok": 0,
                    "valid_ok": 0,
                    "http_404": 0,
                    "fail": 0,
                    "cancelled_before_send": 0,
                    "cancelled_in_flight": 0,
                    "http_429": 0,
                    "timeout": 0,
                    "token_wait_ms_sum": 0,
                    "latency_ms_sum": 0,
                },
            )
            op_st["cancelled_before_send"] = int(op_st.get("cancelled_before_send") or 0) + 1
        self.release_probe(lease.source, lease=lease)

    def record_in_flight_cancel(self, lease: AcquireLease) -> None:
        """已发出 HTTP 请求在途被取消时明确登账 cancelled_in_flight，使 sent 与终态可严格对账。"""
        if lease.settled:
            return
        circuit = self._circuits.setdefault(lease.source, _CircuitState())
        if lease.counted_as_sent:
            circuit.cancelled_in_flight_count += 1
            if lease.operation:
                op_st = circuit.operation_stats.setdefault(
                    lease.operation,
                    {
                        "sent": 0,
                        "ok": 0,
                        "valid_ok": 0,
                        "http_404": 0,
                        "fail": 0,
                        "cancelled_before_send": 0,
                        "cancelled_in_flight": 0,
                        "http_429": 0,
                        "timeout": 0,
                        "token_wait_ms_sum": 0,
                        "latency_ms_sum": 0,
                    },
                )
                op_st["cancelled_in_flight"] = int(op_st.get("cancelled_in_flight") or 0) + 1
        self.release_probe(lease.source, lease=lease)

    async def acquire(self, source: str, *, operation: str = "") -> int:
        """向后兼容入口：返回当前代次整数"""
        lease = await self.acquire_lease(source, operation=operation)
        return lease.generation

    def release_probe(
        self,
        source: str,
        generation: int | None = None,
        *,
        probe_token: str | None = None,
        lease: AcquireLease | None = None,
    ) -> None:
        if lease is not None:
            if lease.settled:
                return
            source = lease.source
            generation = lease.generation
            probe_token = lease.probe_token or probe_token
            if lease.operation:
                c_op = self._circuits.setdefault(source, _CircuitState())
                if c_op.op_degraded_in_flight.get(lease.operation, 0) > 0:
                    c_op.op_degraded_in_flight[lease.operation] = max(0, c_op.op_degraded_in_flight[lease.operation] - 1)
                if lease.probe_token and c_op.op_timeout_degraded.get(lease.operation):
                    self._schedule_release_shared_probe(f"{source}:op:{lease.operation}", lease.probe_token)
            lease.settled = True
        circuit = self._circuits.setdefault(source, _CircuitState())
        token_matches = (not probe_token) or (not circuit.half_open_probe_token) or (circuit.half_open_probe_token == probe_token)
        gen_matches = generation is None or generation == circuit.generation
        if circuit.status == "half_open" and gen_matches and token_matches:
            rel_tok = circuit.half_open_probe_token or (probe_token or "")
            circuit.half_open_probe_in_flight = False
            circuit.half_open_probe_started_at = None
            circuit.half_open_probe_token = ""
            if rel_tok:
                self._schedule_release_shared_probe(source, rel_tok)

    def record_channel_hit(self, source: str, channel: str) -> None:
        if not channel:
            return
        circuit = self._circuits.setdefault(source, _CircuitState())
        circuit.channel_stats[channel] = int(circuit.channel_stats.get(channel, 0)) + 1

    def record_image_request(
        self,
        host: str,
        *,
        ok: bool = True,
        status_code: int | None = None,
        is_placeholder: bool = False,
    ) -> None:
        """独立登记图片 CDN 请求与占位图过滤统计（不与业务 API 通道混算）"""
        h = (host or "unknown").strip().lower()[:64]
        bucket = self._image_host_stats.setdefault(
            h, {"requests": 0, "ok": 0, "failed": 0, "placeholder_skipped": 0, "http_429_or_403": 0}
        )
        if is_placeholder:
            bucket["placeholder_skipped"] += 1
            return
        bucket["requests"] += 1
        if ok:
            bucket["ok"] += 1
        else:
            bucket["failed"] += 1
            if status_code in (403, 418, 429):
                bucket["http_429_or_403"] += 1

    def record_success(
        self,
        source: str,
        *,
        generation: int | None = None,
        latency_ms: float | None = None,
        is_404: bool = False,
        business_valid: bool | None = None,
        defer_business: bool = False,
        channel: str | None = None,
        operation: str = "",
        lease: AcquireLease | None = None,
    ) -> None:
        if lease is not None:
            if lease.settled:
                return
            source = lease.source
            generation = lease.generation if generation is None else generation
            operation = operation or lease.operation
            if lease.operation and lease.probe_token:
                c_op = self._circuits.setdefault(source, _CircuitState())
                if c_op.op_timeout_degraded.get(lease.operation):
                    self._schedule_release_shared_probe(f"{source}:op:{lease.operation}", lease.probe_token)
            lease.settled = True
        circuit = self._circuits.setdefault(source, _CircuitState())
        window = self._windows.setdefault(source, _WindowRing())
        self._validation.set(None)
        pending = (defer_business or operation in {"neodb_fetch_uuid", "neodb_fetch_external"}) and business_valid is None and not is_404
        eff_business_ok = not pending and not is_404 and business_valid is not False
        if (pending or eff_business_ok) and circuit.status != "open" and (generation is None or circuit.generation == generation):
            # 半开成功只证明连通。下方状态切换会把代次推进一次。
            expected_gen = circuit.generation + int(circuit.status == "half_open")
            self._validation.set((source, operation, expected_gen, self._task_id(), pending))
        circuit.completed_count += 1
        if latency_ms is not None:
            window.record_complete(latency_ms, ok=True)
        if channel:
            circuit.channel_stats[channel] = int(circuit.channel_stats.get(channel, 0)) + 1
        if operation:
            if circuit.op_degraded_in_flight.get(operation, 0) > 0:
                circuit.op_degraded_in_flight[operation] = max(0, circuit.op_degraded_in_flight[operation] - 1)
            if generation is None or generation == circuit.generation:
                circuit.op_consecutive_429.pop(operation, None)
            op_st = circuit.operation_stats.setdefault(
                operation,
                {
                    "sent": 0,
                    "ok": 0,
                    "valid_ok": 0,
                    "http_404": 0,
                    "fail": 0,
                    "cancelled_before_send": 0,
                    "cancelled_in_flight": 0,
                    "http_429": 0,
                    "timeout": 0,
                    "token_wait_ms_sum": 0,
                    "latency_ms_sum": 0,
                },
            )
            op_st["ok"] += 1
            if is_404:
                op_st["http_404"] = int(op_st.get("http_404") or 0) + 1
            elif eff_business_ok:
                op_st["valid_ok"] = int(op_st.get("valid_ok") or 0) + 1
            if latency_ms is not None:
                op_st["latency_ms_sum"] = int(op_st.get("latency_ms_sum") or 0) + int(round(latency_ms))
            self._record_op_timeout_sample(circuit, operation, is_timeout=False)

        if circuit.status == "open":
            return
        if generation is not None and generation != circuit.generation:
            return

        if circuit.status == "half_open":
            rel_tok = circuit.half_open_probe_token
            was_risk_trip = bool(circuit.last_trip_was_risk)
            blocked_op = circuit.last_blocked_operation
            circuit.consecutive_failures = 0
            circuit.status = "closed"
            circuit.opened_at = None
            circuit.opened_until_epoch = 0.0
            circuit.opened_until_mono = 0.0
            circuit.half_open_probe_in_flight = False
            circuit.half_open_probe_started_at = None
            circuit.half_open_probe_token = ""
            circuit.last_trip_was_risk = False
            circuit.generation += 1
            circuit.connectivity_recoveries += 1
            # v1.2.14 P0-2(4) + v1.2.15 P0-A：上游连通恢复与原受阻操作有效业务恢复分开计数（404/202/重定向或非原操作仅计连通恢复）
            if eff_business_ok and (not blocked_op or operation == blocked_op):
                circuit.business_recoveries += 1
                circuit.pending_business_recovery_op = ""
                circuit.last_blocked_operation = ""
            else:
                circuit.pending_business_recovery_op = blocked_op or (operation or "unknown")
            if was_risk_trip and source in self._search_ramp_configs and self._search_ramp_configs[source][0] > 0:
                now_rec_ep = time.time()
                circuit.recovered_from_403_at_epoch = now_rec_ep
                circuit.ramp_last_search_epoch = 0.0
                self._schedule_shared_ramp_publish(source, now_rec_ep)
            if eff_business_ok and not circuit.pending_business_recovery_op:
                circuit.last_error = ""
                now_rec_close_ep = time.time()
                circuit.last_recovered_at_epoch = max(circuit.last_recovered_at_epoch, now_rec_close_ep)
                self._schedule_shared_recovery_publish(
                    source,
                    now_rec_close_ep,
                    reset_gen=circuit.manual_reset_generation,
                    generation=circuit.generation,
                )
            if rel_tok:
                self._schedule_release_shared_probe(source, rel_tok)
            logger.warning(
                "熔断器半开探测连通: source=%s operation=%s is_404=%s business_valid=%s",
                source,
                operation or "-",
                is_404,
                eff_business_ok,
            )
            return

        if (
            circuit.pending_business_recovery_op
            and eff_business_ok
            and (operation == circuit.pending_business_recovery_op or circuit.pending_business_recovery_op == "unknown")
        ):
            circuit.business_recoveries += 1
            circuit.pending_business_recovery_op = ""
            circuit.last_blocked_operation = ""
            now_rec_biz_ep = time.time()
            circuit.last_recovered_at_epoch = max(circuit.last_recovered_at_epoch, now_rec_biz_ep)
            self._schedule_shared_recovery_publish(
                source,
                now_rec_biz_ep,
                reset_gen=circuit.manual_reset_generation,
                generation=circuit.generation,
            )

        circuit.consecutive_failures = 0
        if eff_business_ok:
            circuit.last_error = ""

    @staticmethod
    def _task_id() -> int:
        try:
            return id(asyncio.current_task())
        except RuntimeError:
            return 0

    def _consume_validation(self, source: str, operation: str) -> _CircuitState | None:
        receipt = self._validation.get()
        if receipt is None or receipt[:2] != (source, operation) or receipt[3] != self._task_id():
            return None
        self._validation.set(None)
        c = self._circuits.get(source)
        return c if c and c.generation == receipt[2] and c.status == "closed" else None

    def confirm_business_success(self, source: str, *, operation: str, recover: bool = True) -> None:
        """只允许原请求在完成身份和内容检查后确认一次。"""
        receipt = self._validation.get()
        if not receipt or not receipt[4]:
            return
        c = self._consume_validation(source, operation)
        if c is None:
            return
        c.operation_stats[operation]["valid_ok"] += 1
        if not recover or c.pending_business_recovery_op not in (operation, "unknown"):
            return
        c.business_recoveries += 1
        logger.info("原操作业务验证通过 source=%s operation=%s generation=%s", source, operation, c.generation)
        c.last_error = c.pending_business_recovery_op = c.last_blocked_operation = ""
        c.last_recovered_at_epoch = max(c.last_recovered_at_epoch, time.time())
        self._schedule_shared_recovery_publish(source, c.last_recovered_at_epoch,
                                               reset_gen=c.manual_reset_generation, generation=c.generation)

    def record_business_rejection(self, source: str, *, operation: str = "", reason: str = "") -> None:
        receipt = self._validation.get()
        circuit = self._consume_validation(source, operation)
        if circuit is None:
            return
        stats = circuit.operation_stats[operation]
        if receipt and not receipt[4]:
            stats["valid_ok"] = max(0, stats["valid_ok"] - 1)
        stats["semantic_fail"] = stats.get("semantic_fail", 0) + 1
        if reason:
            circuit.error_class_counts[reason[:48]] = circuit.error_class_counts.get(reason[:48], 0) + 1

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
        operation: str = "",
        retry_after_at: datetime | None = None,
        lease: AcquireLease | None = None,
        target_key: str = "",
        error_class: str = "",
        retry_after_source: str = "",
    ) -> None:
        if lease is not None:
            if lease.settled:
                return
            source = lease.source
            generation = lease.generation if generation is None else generation
            operation = operation or lease.operation
            if lease.operation and lease.probe_token:
                c_op = self._circuits.setdefault(source, _CircuitState())
                if c_op.op_timeout_degraded.get(lease.operation):
                    self._schedule_release_shared_probe(f"{source}:op:{lease.operation}", lease.probe_token)
            lease.settled = True
        policy = self._policies.setdefault(source, SourceRuntimePolicy())
        circuit = self._circuits.setdefault(source, _CircuitState())
        window = self._windows.setdefault(source, _WindowRing())
        if latency_ms is not None:
            # 异常/超时不混入成功延迟均值与 P50/P95
            window.record_complete(latency_ms, ok=False)

        safe_err = redact_sensitive_text(str(error or ""))[:300]
        now_ep = time.time()
        now_iso = datetime.now(timezone.utc).isoformat()
        circuit.total_failures += 1
        # 严格分离：http_403_418_count 仅记真实 403/418 状态码；risk_block_count 记业务风控拦截（含 200 跳转校验页）
        if status_code in (403, 418):
            circuit.http_403_418_count += 1
        if is_risk_block:
            circuit.risk_block_count += 1
        if status_code == 429:
            circuit.http_429_count += 1
            if operation:
                dq429 = circuit.op_429_events.setdefault(operation, deque(maxlen=500))
                dq429.append(now_ep)
                while dq429 and dq429[0] < now_ep - 300.0:
                    dq429.popleft()
        if is_timeout:
            circuit.timeout_count += 1

        if operation:
            if circuit.op_degraded_in_flight.get(operation, 0) > 0:
                circuit.op_degraded_in_flight[operation] = max(0, circuit.op_degraded_in_flight[operation] - 1)
            op_st = circuit.operation_stats.setdefault(
                operation,
                {
                    "sent": 0,
                    "ok": 0,
                    "valid_ok": 0,
                    "http_404": 0,
                    "fail": 0,
                    "http_429": 0,
                    "timeout": 0,
                    "token_wait_ms_sum": 0,
                    "latency_ms_sum": 0,
                },
            )
            op_st["fail"] += 1
            if latency_ms is not None:
                op_st["latency_ms_sum"] = int(op_st.get("latency_ms_sum") or 0) + int(round(latency_ms))
            if status_code == 429:
                op_st["http_429"] += 1
            if status_code in (403, 418):
                op_st["http_403_418"] = int(op_st.get("http_403_418") or 0) + 1
            if is_timeout:
                op_st["timeout"] += 1
            low_reason = f"{safe_err} {error_class}".lower()
            if "semantic" in low_reason or "语义" in low_reason or "invalid_payload" in low_reason or "mismatch" in low_reason:
                op_st["semantic_fail"] = int(op_st.get("semantic_fail") or 0) + 1
            self._record_op_timeout_sample(circuit, operation, is_timeout=is_timeout)

        eff_op_retry_after = retry_after_at
        if status_code == 429 and operation:
            c429 = int(circuit.op_consecutive_429.get(operation, 0)) + 1
            circuit.op_consecutive_429[operation] = c429
            ra_src = str(retry_after_source or ("header" if retry_after_at is not None else "local_fallback"))
            src_cnt_map = circuit.op_retry_after_sources.setdefault(operation, {})
            src_cnt_map[ra_src] = int(src_cnt_map.get(ra_src, 0)) + 1

            base_ra_sec = 0.0
            if retry_after_at is not None:
                ra_u = retry_after_at.replace(tzinfo=timezone.utc) if retry_after_at.tzinfo is None else retry_after_at.astimezone(timezone.utc)
                base_ra_sec = max(0.0, (ra_u - datetime.fromtimestamp(now_ep, tz=timezone.utc)).total_seconds())
            if c429 >= 2:
                # v1.2.13 T5：连续 429 跨任务指数延长该操作等待，且绝不短于上游 Retry-After
                escalated_sec = max(base_ra_sec, min(300.0, max(2.0, base_ra_sec) * (2.0 ** min(6, c429 - 1))))
                eff_op_retry_after = datetime.fromtimestamp(now_ep + escalated_sec, tz=timezone.utc)
            elif eff_op_retry_after is None:
                eff_op_retry_after = datetime.fromtimestamp(now_ep + 2.0, tz=timezone.utc)

        if eff_op_retry_after is not None and operation:
            self.record_operation_cooldown(source, operation, eff_op_retry_after, reason=safe_err, also_protect_source=False)
            if status_code == 429 and source == "neodb":
                ra_u_ep = (
                    eff_op_retry_after.replace(tzinfo=timezone.utc).timestamp()
                    if eff_op_retry_after.tzinfo is None
                    else eff_op_retry_after.astimezone(timezone.utc).timestamp()
                )
                # v1.2.16 P1-1：NeoDB 429 冷却结束后附加 180 秒 0.5x 平滑恢复爬坡，防止冷却解除瞬间再次撞限
                circuit.op_429_ramp_until_epoch[operation] = max(
                    float(circuit.op_429_ramp_until_epoch.get(operation, 0.0)),
                    max(ra_u_ep, circuit.operation_cooldowns.get(operation, 0.0)) + 180.0,
                )

        # 确定性单条 400 参数/条目异常精细分类（2.3 节）：
        # - 单条已标识 target_key 的非风控 400：隔离该 (operation, target_key)，不累加整源连续失败、不触发整源 900s 熔断；
        # - 同一操作 15 分钟内 >= 3 个独立 target_key 连续返回 400：暂停该操作并告警，不误伤整源其他操作；
        # - 未识别的 400（无 target_key）、403/418、验证码与风控跳转保留保守整源保护。
        clean_tk = redact_sensitive_text(str(target_key or "")).strip()[:96]
        if status_code == 400 and not is_risk_block and not immediate_trip and clean_tk and operation:
            iso_until = now_ep + 1800.0
            circuit.isolated_item_keys[f"{operation}:{clean_tk}"] = iso_until
            if len(circuit.isolated_item_keys) > 2048:
                # 有界清理最早过期的隔离键
                expired_ks = [k for k, v in circuit.isolated_item_keys.items() if v <= now_ep]
                for ek in expired_ks:
                    circuit.isolated_item_keys.pop(ek, None)
                while len(circuit.isolated_item_keys) > 2048:
                    circuit.isolated_item_keys.pop(next(iter(circuit.isolated_item_keys)))

            op_tmap = circuit.op_400_distinct_targets.setdefault(operation, {})
            for old_tk in [k for k, ts in op_tmap.items() if ts < now_ep - 900.0]:
                op_tmap.pop(old_tk, None)
            op_tmap[clean_tk] = now_ep
            distinct_cnt = len(op_tmap)

            # 若恰逢半开探测遇到单条坏 ID 400，释放探测锁允许下一个正常条目继续探测，不把坏 ID 放大为整源 900s 熔断
            if circuit.status == "half_open" and lease is not None and lease.is_probe:
                self.release_probe(source, generation=lease.generation, probe_token=lease.probe_token)

            if distinct_cnt >= 3:
                eff_cls = "op_400_multi_target"
                circuit.http_400_op_paused_count += 1
                circuit.error_class_counts[eff_cls] = int(circuit.error_class_counts.get(eff_cls, 0)) + 1
                pause_until = datetime.fromtimestamp(now_ep + 300.0, tz=timezone.utc)
                self.record_operation_cooldown(
                    source,
                    operation,
                    pause_until,
                    reason=f"多独立条目连续 400 ({distinct_cnt} 个)，已暂停操作 {operation}",
                    also_protect_source=False,
                )
                op_tmap.clear()
                logger.warning(
                    "数据源单操作多独立条目连续 400 已暂停该操作: source=%s op=%s error_class=%s distinct_targets=%d policy_version=%d next_allowed_at=%s",
                    source,
                    operation,
                    eff_cls,
                    distinct_cnt,
                    self._policy_version,
                    pause_until.isoformat(),
                )
            else:
                eff_cls = error_class or "item_400_isolated"
                circuit.http_400_item_isolated_count += 1
                circuit.error_class_counts[eff_cls] = int(circuit.error_class_counts.get(eff_cls, 0)) + 1
                circuit.last_error = safe_err
                logger.warning(
                    "数据源单条 400 已隔离（未触发整源熔断）: source=%s op=%s target=%s error_class=%s distinct_15m=%d policy_version=%d next_allowed_at=%s",
                    source,
                    operation,
                    clean_tk,
                    eff_cls,
                    distinct_cnt,
                    self._policy_version,
                    datetime.fromtimestamp(iso_until, tz=timezone.utc).isoformat(),
                )
            return

        eff_err_cls = error_class or (
            "http_403_risk"
            if (is_risk_block or status_code in (401, 403, 418))
            else ("http_429" if status_code == 429 else ("timeout" if is_timeout else ("unknown_400" if status_code == 400 else ("upstream_5xx" if (status_code or 0) >= 500 else "other"))))
        )
        circuit.error_class_counts[eff_err_cls] = int(circuit.error_class_counts.get(eff_err_cls, 0)) + 1

        # 旧代次迟到失败且熔断已打开时不重复增加熔断触发计数
        if generation is not None and generation < circuit.generation and circuit.status == "open":
            return

        # v1.2.13 T5：NeoDB 外链解析与 UUID 详情两路分开排期，外链 429 仅冷却外链操作自身，绝不连坐封锁已绑定 UUID 详情通道
        if status_code == 429 and source == "neodb" and operation == "neodb_fetch_external" and not is_risk_block and not immediate_trip:
            circuit.last_error = safe_err
            circuit.last_risk_error = safe_err
            circuit.last_risk_at = now_iso
            if circuit.op_consecutive_429.get(operation, 0) == 1:
                logger.warning(
                    "数据源收到 429 频控（单操作独立排期）: source=%s op=%s retry_after_at=%s ra_source=%s err=%s",
                    source,
                    operation,
                    eff_op_retry_after.isoformat() if eff_op_retry_after else "-",
                    retry_after_source or "header",
                    safe_err,
                )
            return

        prev_429 = circuit.http_429_count
        circuit.consecutive_failures += 1
        circuit.last_error = safe_err
        if is_risk_block or status_code in (401, 403, 418, 429):
            circuit.last_risk_error = safe_err
            circuit.last_risk_at = now_iso

        was_half_open = circuit.status == "half_open"
        if immediate_trip or is_risk_block or was_half_open or circuit.consecutive_failures >= policy.failure_threshold:
            rel_tok = circuit.half_open_probe_token
            was_open = circuit.status == "open"
            if not was_open:
                circuit.cooldown_triggers += 1
            circuit.status = "open"
            now_m = time.monotonic()
            now_ep_trip = time.time()
            circuit.opened_at = now_m
            circuit.opened_at_baseline = now_m
            local_cooldown_until = now_ep_trip + float(policy.cooldown_seconds)
            existing_until = max(
                circuit.opened_until_epoch,
                (now_ep_trip + max(0.0, circuit.opened_until_mono - now_m)) if circuit.opened_until_mono > 0 else 0.0,
            )
            explicit_until = 0.0
            if retry_after_at is not None:
                ra_epoch = (
                    retry_after_at.replace(tzinfo=timezone.utc).timestamp()
                    if retry_after_at.tzinfo is None
                    else retry_after_at.astimezone(timezone.utc).timestamp()
                )
                explicit_until = ra_epoch
            # v1.2.15 P0-A：始终取本地策略、上游等待与已有保护中最晚的绝对截止时间作为唯一依据并写入共享存储
            effective_until = max(local_cooldown_until, explicit_until, existing_until)
            circuit.opened_until_epoch = effective_until
            circuit.opened_until_mono = now_m + max(0.0, effective_until - now_ep_trip)
            circuit.last_open_deadline_epoch = max(circuit.last_open_deadline_epoch, effective_until)
            circuit.half_open_probe_in_flight = False
            circuit.half_open_probe_started_at = None
            circuit.half_open_probe_token = ""
            circuit.pending_business_recovery_op = ""
            circuit.last_blocked_operation = operation
            if is_risk_block or status_code in (403, 418):
                circuit.last_trip_was_risk = True
                circuit.recovered_from_403_at_epoch = 0.0
                circuit.ramp_last_search_epoch = 0.0
            circuit.generation += 1
            circuit.last_risk_error = safe_err
            circuit.last_risk_at = now_iso
            if rel_tok:
                self._schedule_release_shared_probe(source, rel_tok)
            self._schedule_shared_cooldown_publish(source, circuit, reason=safe_err)
            if not was_open or was_half_open:
                until_iso = datetime.fromtimestamp(effective_until, tz=timezone.utc).isoformat()
                logger.warning(
                    "数据源触发熔断保护: source=%s op=%s status=%s risk_block=%s consecutive=%d cooldown_until=%s err=%s",
                    source,
                    operation or "-",
                    status_code,
                    is_risk_block,
                    circuit.consecutive_failures,
                    until_iso,
                    safe_err,
                )
        elif status_code == 429 and (prev_429 == 1 or circuit.consecutive_failures == 1):
            logger.warning(
                "数据源收到 429 频控: source=%s op=%s retry_after_at=%s err=%s",
                source,
                operation or "-",
                retry_after_at.isoformat() if retry_after_at else "-",
                safe_err,
            )

    def reset_circuit(self, source: str) -> None:
        circuit = self._circuits.setdefault(source, _CircuitState())
        rel_tok = circuit.half_open_probe_token
        now_ep = time.time()
        circuit.status = "closed"
        circuit.consecutive_failures = 0
        circuit.opened_at = None
        circuit.opened_at_baseline = None
        circuit.opened_until_epoch = 0.0
        circuit.opened_until_mono = 0.0
        circuit.last_open_deadline_epoch = 0.0
        circuit.last_recovered_at_epoch = now_ep
        circuit.operation_cooldowns.clear()
        circuit.pending_business_recovery_op = circuit.last_blocked_operation = ""
        circuit.op_429_ramp_until_epoch.clear()
        circuit.isolated_item_keys.clear()
        circuit.op_400_distinct_targets.clear()
        circuit.optional_budget_events.clear()
        circuit.aged_optional_events.clear()
        circuit.optional_reservations.clear()
        circuit.op_timeout_degraded.clear()
        circuit.op_timeout_clean_windows.clear()
        circuit.op_timeout_last_clean_window_idx.clear()
        circuit.op_degraded_in_flight.clear()
        circuit.op_degraded_next_probe_at.clear()
        circuit.op_degraded_consecutive_probe_fails.clear()
        circuit.op_consecutive_429.clear()
        circuit.op_retry_after_sources.clear()
        circuit.op_next_allowed_monotonic.clear()
        circuit.half_open_probe_in_flight = False
        circuit.half_open_probe_started_at = None
        circuit.half_open_probe_token = ""
        circuit.last_trip_was_risk = False
        circuit.recovered_from_403_at_epoch = 0.0
        circuit.ramp_last_search_epoch = 0.0
        circuit.last_error = ""
        circuit.generation += 1
        circuit.manual_reset_generation += 1
        circuit.manual_reset_at_epoch = now_ep
        if rel_tok:
            self._schedule_release_shared_probe(source, rel_tok)
        if (get_settings().redis_url or "").strip():
            try:
                loop = asyncio.get_running_loop()
                task = loop.create_task(self._publish_shared_reset(source, circuit.manual_reset_generation, now_ep))
                self._track_shared_task(task)
            except RuntimeError:
                pass
        logger.warning(
            "人工重置熔断保护: source=%s generation=%d manual_reset_generation=%d",
            source,
            circuit.generation,
            circuit.manual_reset_generation,
        )

    def snapshot_status(self) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        now_sec = int(time.time())
        now_epoch = time.time()
        out: dict[str, dict[str, Any]] = {}
        for source, circuit in self._circuits.items():
            policy = self._policies[source]
            window = self._windows.setdefault(source, _WindowRing())
            win_stats = window.summarize(now_sec)
            retry_after = 0
            cooldown_until_iso: str | None = None
            status = circuit.status
            if status == "open":
                rem = self._effective_open_remaining_seconds(source, circuit, now_m=now, now_epoch=now_epoch)
                if rem <= 0:
                    status = "half_open"
                else:
                    retry_after = max(1, int(rem + 0.999))
                    cooldown_until_iso = datetime.fromtimestamp(now_epoch + rem, tz=timezone.utc).isoformat()
            active_op_cooldowns = {
                op: datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
                for op, ts in circuit.operation_cooldowns.items()
                if ts > now_epoch
            }
            op_429_5m: dict[str, int] = {}
            for op_k, dq429 in circuit.op_429_events.items():
                while dq429 and dq429[0] < now_epoch - 300.0:
                    dq429.popleft()
                if dq429:
                    op_429_5m[op_k] = len(dq429)
            op_timeout_deg = {k: bool(v) for k, v in circuit.op_timeout_degraded.items() if v}
            ramp_active, ramp_rem = self.is_search_ramp_up_active(source, now_epoch=now_epoch)
            ramp_mult = self.get_recovery_ramp_rate_multiplier(source, now_epoch=now_epoch)
            out[source] = {
                "status": status,
                "search_ramp_active": ramp_active,
                "search_ramp_remaining_seconds": int(ramp_rem) if ramp_active else 0,
                "search_ramp_deferred_count": circuit.search_ramp_deferred_count,
                "ramp_rate_multiplier": ramp_mult,
                "op_consecutive_429": dict(circuit.op_consecutive_429),
                "op_retry_after_sources": {k: dict(v) for k, v in circuit.op_retry_after_sources.items()},
                "rate_per_sec": policy.rate_per_sec,
                "jitter_max_sec": policy.jitter_max_sec,
                "cooldown_seconds": policy.cooldown_seconds,
                "consecutive_failures": circuit.consecutive_failures,
                "total_requests": circuit.total_requests,
                "total_failures": circuit.total_failures,
                "queued_count": circuit.queued_count,
                "admitted_count": circuit.admitted_count,
                "sent_count": circuit.sent_count,
                "completed_count": circuit.completed_count,
                "rejected_count": circuit.rejected_count,
                "cancelled_before_send_count": circuit.cancelled_before_send_count,
                "cancelled_in_flight_count": circuit.cancelled_in_flight_count,
                "redirect_hops_count": circuit.redirect_hops_count,
                "retries_count": circuit.retries_count,
                "manual_reset_generation": circuit.manual_reset_generation,
                "shared_publish_ok_count": self._shared_publish_ok_count,
                "shared_publish_fail_count": self._shared_publish_fail_count,
                "cooldown_triggers": circuit.cooldown_triggers,
                "blocked_skips": circuit.blocked_skips,
                "http_403_418_count": circuit.http_403_418_count,
                "risk_block_count": circuit.risk_block_count,
                "http_429_count": circuit.http_429_count,
                "timeout_count": circuit.timeout_count,
                "http_400_item_isolated_count": circuit.http_400_item_isolated_count,
                "http_400_op_paused_count": circuit.http_400_op_paused_count,
                "isolated_items_active": sum(1 for v in circuit.isolated_item_keys.values() if v > now_epoch),
                "error_class_counts": dict(circuit.error_class_counts),
                "op_429_5m": op_429_5m,
                "op_cooldown_seconds_sum": dict(circuit.op_cooldown_seconds_sum),
                "op_timeout_degraded": op_timeout_deg,
                "manual_optional_override_count": circuit.manual_optional_override_count,
                "connectivity_recoveries": circuit.connectivity_recoveries,
                "business_recoveries": circuit.business_recoveries,
                "pending_business_recovery_op": circuit.pending_business_recovery_op,
                "last_recovery_published_at": (
                    datetime.fromtimestamp(circuit.last_recovery_published_at_epoch, tz=timezone.utc).isoformat()
                    if circuit.last_recovery_published_at_epoch > 0
                    else None
                ),
                "last_recovery_received_at": (
                    datetime.fromtimestamp(circuit.last_recovery_received_at_epoch, tz=timezone.utc).isoformat()
                    if circuit.last_recovery_received_at_epoch > 0
                    else None
                ),
                "last_recovery_propagation_ms": circuit.last_recovery_propagation_ms,
                "op_generation": dict(circuit.op_generation),
                "op_local_rejected": dict(circuit.op_local_rejected),
                "op_last_permit_until": {
                    k: datetime.fromtimestamp(v, tz=timezone.utc).isoformat()
                    for k, v in circuit.op_last_permit_until_epoch.items()
                    if v > 0
                },
                "op_last_reverify_reason": dict(circuit.op_last_reverify_reason),
                "last_risk_error": circuit.last_risk_error,
                "last_risk_at": circuit.last_risk_at,
                "channel_stats": dict(circuit.channel_stats),
                "operation_stats": {k: dict(v) for k, v in circuit.operation_stats.items()},
                "operation_cooldowns": active_op_cooldowns,
                "retry_after_seconds": retry_after,
                "cooldown_until": cooldown_until_iso,
                "last_error": circuit.last_error,
                "policy_version": self._policy_version,
                "applied_sources_revision": self._applied_sources_revision,
                "policy_sync_error": self._policy_sync_error,
                "coordination_degraded": self._coordination_degraded,
                **win_stats,
            }
        return out

    def snapshot_image_host_stats(self) -> dict[str, dict[str, int]]:
        return {k: dict(v) for k, v in self._image_host_stats.items()}


rate_circuit_manager = SourceRateAndCircuitManager()

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import os
from typing import Any
import uuid

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from app.core.config import get_settings
from app.core.log_archiver import sanitize_exception_message
from app.core.text_utils import TZ_CST
from app.db.models import ApiKey, SourceDailyUsage, SourceUsageFlushBatch, Work, utcnow
from app.db.session import get_session_factory

logger = logging.getLogger("mediadb.usage_buffer")


class UsageStatsBuffer:
    """
    热点统计与按源每日用量批量缓冲器：
    - 避免每次 API 鉴权、作品详情读取或外部源 HTTP 请求都触发同步 WAL 写盘；
    - 按事件发生时的北京时间日期 (day_cst) + source 分桶累加，默认每 5 秒或达到阈值时多源单事务 UPSERT；
    - 通过 (instance_id, monotonic_batch_seq) 幂等批次号去重：提交结果不明时先查库核对，杜绝重复累加或漏记；
    - 绝不修改 Work.updated_at，避免只读访问干扰资料库最近更新排序。
    """

    def __init__(self, flush_threshold: int = 50, auto_flush_interval_sec: float = 5.0) -> None:
        self._instance_id = f"u-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self._batch_seq = 0
        self._flush_threshold = max(1, int(flush_threshold))
        self._auto_flush_interval_sec = max(1.0, float(auto_flush_interval_sec))
        self._api_key_hits: dict[int, int] = {}
        self._api_key_last_used: dict[int, datetime] = {}
        self._work_last_accessed: dict[int, datetime] = {}
        self._source_usage_deltas: dict[tuple[str, str], int] = {}
        self._pending_batches: dict[str, dict[tuple[str, str], int]] = {}
        self._pending_events = 0
        self._flushed_total = 0
        self._flush_errors = 0
        self._last_flush_error = ""
        self._last_pruned_day = ""
        self._bg_task: asyncio.Task[None] | None = None
        self._flush_running = False

    def _maybe_schedule_threshold_flush(self) -> None:
        if self._pending_events < self._flush_threshold or self._flush_running:
            return
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self.flush())
        except RuntimeError:
            pass

    def record_api_key_use(self, key_id: int) -> None:
        now = utcnow()
        self._api_key_hits[key_id] = self._api_key_hits.get(key_id, 0) + 1
        self._api_key_last_used[key_id] = now
        self._pending_events += 1
        self._maybe_schedule_threshold_flush()

    def record_work_access(self, work_id: int) -> None:
        self._work_last_accessed[work_id] = utcnow()
        self._pending_events += 1
        self._maybe_schedule_threshold_flush()

    def record_source_request(
        self,
        source: str,
        delta: int = 1,
        *,
        event_dt: datetime | None = None,
    ) -> None:
        """按事件发生时的北京时间日期分桶登记按源出站请求，纯内存 O(1) 不阻塞请求热路径"""
        if not source or delta <= 0:
            return
        if event_dt is None:
            cst_dt = datetime.now(TZ_CST)
        else:
            utc_dt = event_dt.replace(tzinfo=timezone.utc) if event_dt.tzinfo is None else event_dt
            cst_dt = utc_dt.astimezone(TZ_CST)
        day_str = cst_dt.date().isoformat()
        key = (day_str, str(source)[:32])
        self._source_usage_deltas[key] = self._source_usage_deltas.get(key, 0) + int(delta)
        self._pending_events += int(delta)
        self._maybe_schedule_threshold_flush()

    def get_pending_source_usage(self, day_str: str | None = None) -> dict[str, int]:
        """读取内存尚未落盘的按源增量（合并待重试批次），用于硬预算核对与实时视图"""
        target_day = day_str or datetime.now(TZ_CST).date().isoformat()
        out: dict[str, int] = {}
        for (d, src), cnt in self._source_usage_deltas.items():
            if d == target_day:
                out[src] = out.get(src, 0) + int(cnt)
        for batch_map in self._pending_batches.values():
            for (d, src), cnt in batch_map.items():
                if d == target_day:
                    out[src] = out.get(src, 0) + int(cnt)
        return out

    async def start_auto_flush(self, interval_seconds: float | None = None) -> None:
        """API / Worker / Scheduler 各角色独立按固定周期冲刷统计与按源用量缓冲"""
        if self._bg_task is not None and not self._bg_task.done():
            return
        interval = max(1.0, float(interval_seconds or self._auto_flush_interval_sec))

        async def _flusher() -> None:
            while True:
                try:
                    await asyncio.sleep(interval)
                    await self.flush()
                except asyncio.CancelledError:
                    break
                except Exception:
                    continue

        self._bg_task = asyncio.create_task(_flusher())

    async def stop_auto_flush(self) -> None:
        if self._bg_task is not None:
            self._bg_task.cancel()
            try:
                await self._bg_task
            except asyncio.CancelledError:
                pass
            self._bg_task = None

    def should_flush(self) -> bool:
        return self._pending_events >= self._flush_threshold

    def clear(self) -> None:
        self._api_key_hits.clear()
        self._api_key_last_used.clear()
        self._work_last_accessed.clear()
        self._source_usage_deltas.clear()
        self._pending_batches.clear()
        self._pending_events = 0

    async def _flush_one_source_batch(
        self,
        session: Any,
        batch_id: str,
        deltas: dict[tuple[str, str], int],
        *,
        is_sqlite: bool,
        now: datetime,
    ) -> bool:
        """幂等提交一批按 (day_cst, source) 聚合的增量；若 batch_id 已落库则跳过，返回是否新写入"""
        exists_id = await session.scalar(
            select(SourceUsageFlushBatch.batch_id).where(SourceUsageFlushBatch.batch_id == batch_id).limit(1)
        )
        if exists_id is not None:
            return False

        session.add(SourceUsageFlushBatch(batch_id=batch_id, created_at=now))
        for (day_str, src), cnt in sorted(deltas.items()):
            if cnt <= 0:
                continue
            if is_sqlite:
                stmt = sqlite_insert(SourceDailyUsage).values(
                    day_cst=day_str,
                    source=src[:32],
                    request_count=int(cnt),
                    updated_at=now,
                )
                stmt = stmt.on_conflict_do_update(
                    index_elements=["day_cst", "source"],
                    set_={
                        "request_count": SourceDailyUsage.request_count + int(cnt),
                        "updated_at": now,
                    },
                )
            else:
                stmt = pg_insert(SourceDailyUsage).values(
                    day_cst=day_str,
                    source=src[:32],
                    request_count=int(cnt),
                    updated_at=now,
                )
                stmt = stmt.on_conflict_do_update(
                    constraint="uq_source_daily_usage_day_source",
                    set_={
                        "request_count": SourceDailyUsage.request_count + int(cnt),
                        "updated_at": now,
                    },
                )
            await session.execute(stmt)
        return True

    async def flush(self) -> dict[str, int]:
        if (
            not self._api_key_hits
            and not self._work_last_accessed
            and not self._source_usage_deltas
            and not self._pending_batches
        ):
            return {"api_keys_flushed": 0, "works_flushed": 0, "source_buckets_flushed": 0}
        if self._flush_running:
            return {"api_keys_flushed": 0, "works_flushed": 0, "source_buckets_flushed": 0}
        self._flush_running = True

        key_hits = dict(self._api_key_hits)
        key_ts = dict(self._api_key_last_used)
        work_ts = dict(self._work_last_accessed)
        src_deltas = dict(self._source_usage_deltas)
        self._api_key_hits.clear()
        self._api_key_last_used.clear()
        self._work_last_accessed.clear()
        self._source_usage_deltas.clear()
        self._pending_events = 0

        if src_deltas:
            self._batch_seq += 1
            new_batch_id = f"{self._instance_id}:{self._batch_seq}"
            self._pending_batches[new_batch_id] = src_deltas

        batches_to_flush = list(self._pending_batches.items())
        settings = get_settings()
        now = utcnow()
        flushed_source_buckets = 0

        try:
            factory = get_session_factory()
            async with factory() as session:
                for kid, delta in key_hits.items():
                    await session.execute(
                        update(ApiKey)
                        .where(ApiKey.id == kid)
                        .values(
                            request_count=ApiKey.request_count + delta,
                            last_used_at=key_ts[kid],
                        )
                    )
                for wid, ts in work_ts.items():
                    await session.execute(
                        update(Work)
                        .where(Work.id == wid)
                        .values(last_accessed_at=ts)
                    )
                for bid, b_deltas in batches_to_flush:
                    written = await self._flush_one_source_batch(
                        session,
                        bid,
                        b_deltas,
                        is_sqlite=settings.is_sqlite,
                        now=now,
                    )
                    if written:
                        flushed_source_buckets += len(b_deltas)

                # 每日最多清理一次 7 天前的幂等批次记录，防表膨胀
                today_key = datetime.now(TZ_CST).date().isoformat()
                if self._last_pruned_day != today_key:
                    self._last_pruned_day = today_key
                    cutoff = now - timedelta(days=7)
                    await session.execute(
                        delete(SourceUsageFlushBatch).where(SourceUsageFlushBatch.created_at < cutoff)
                    )

                await session.commit()

            for bid, _ in batches_to_flush:
                self._pending_batches.pop(bid, None)
            self._flushed_total += len(key_hits) + len(work_ts) + flushed_source_buckets
            self._last_flush_error = ""
            return {
                "api_keys_flushed": len(key_hits),
                "works_flushed": len(work_ts),
                "source_buckets_flushed": flushed_source_buckets,
            }
        except Exception as exc:
            # 刷盘失败或提交状态不明：API key/work 回补队列，source 批次保留在 _pending_batches 中，下次先查库幂等核对再重试
            self._flush_errors += 1
            self._last_flush_error = sanitize_exception_message(exc, max_len=240)
            logger.warning("统计与按源用量缓冲刷盘失败（已保留待幂等重试）: %s", self._last_flush_error)
            for kid, delta in key_hits.items():
                self._api_key_hits[kid] = self._api_key_hits.get(kid, 0) + delta
                self._api_key_last_used.setdefault(kid, key_ts[kid])
            for wid, ts in work_ts.items():
                self._work_last_accessed.setdefault(wid, ts)
            self._pending_events += (
                sum(key_hits.values())
                + len(work_ts)
                + sum(sum(d.values()) for d in self._pending_batches.values())
            )
            return {"api_keys_flushed": 0, "works_flushed": 0, "source_buckets_flushed": 0}
        finally:
            self._flush_running = False

    def stats(self) -> dict[str, Any]:
        pending_src_events = sum(self._source_usage_deltas.values()) + sum(
            sum(b.values()) for b in self._pending_batches.values()
        )
        return {
            "instance_id": self._instance_id,
            "pending_api_keys": len(self._api_key_hits),
            "pending_works": len(self._work_last_accessed),
            "pending_source_events": pending_src_events,
            "pending_source_batches": len(self._pending_batches),
            "pending_events": self._pending_events,
            "flushed_total": self._flushed_total,
            "flush_errors": self._flush_errors,
            "last_flush_error": self._last_flush_error,
            "volatile_memory_risk": bool(pending_src_events > 0 or self._pending_batches),
        }


usage_buffer = UsageStatsBuffer()

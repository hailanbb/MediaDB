from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

from sqlalchemy import update

from app.db.models import ApiKey, Work, utcnow
from app.db.session import get_session_factory


class UsageStatsBuffer:
    """
    热点只读接口访问统计缓冲器（F2）：
    - 避免每次 API 鉴权和作品详情读取都触发 SQLite/PG 同步写盘；
    - 保留鉴权实时有效性检查，仅批量回写 ApiKey.request_count / last_used_at 与 Work.last_accessed_at；
    - 绝不修改 Work.updated_at，避免只读访问干扰资料库最近更新排序。
    """

    def __init__(self, flush_threshold: int = 200, auto_flush_interval_sec: float = 30.0) -> None:
        self._flush_threshold = flush_threshold
        self._auto_flush_interval_sec = max(2.0, float(auto_flush_interval_sec))
        self._api_key_hits: dict[int, int] = {}
        self._api_key_last_used: dict[int, datetime] = {}
        self._work_last_accessed: dict[int, datetime] = {}
        self._pending_events = 0
        self._flushed_total = 0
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

    async def start_auto_flush(self, interval_seconds: float | None = None) -> None:
        """API 进程自主周期落库，避免拆分部署后仅调度进程刷自身空缓冲导致使用量丢失"""
        if self._bg_task is not None and not self._bg_task.done():
            return
        interval = max(2.0, float(interval_seconds or self._auto_flush_interval_sec))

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
        self._pending_events = 0

    async def flush(self) -> dict[str, int]:
        if not self._api_key_hits and not self._work_last_accessed:
            return {"api_keys_flushed": 0, "works_flushed": 0}
        if self._flush_running:
            return {"api_keys_flushed": 0, "works_flushed": 0}
        self._flush_running = True

        key_hits = dict(self._api_key_hits)
        key_ts = dict(self._api_key_last_used)
        work_ts = dict(self._work_last_accessed)
        self._api_key_hits.clear()
        self._api_key_last_used.clear()
        self._work_last_accessed.clear()
        self._pending_events = 0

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
                await session.commit()
            self._flushed_total += len(key_hits) + len(work_ts)
            return {"api_keys_flushed": len(key_hits), "works_flushed": len(work_ts)}
        except Exception:
            # 刷盘失败时合并回内存队列，防止统计丢失
            for kid, delta in key_hits.items():
                self._api_key_hits[kid] = self._api_key_hits.get(kid, 0) + delta
                self._api_key_last_used.setdefault(kid, key_ts[kid])
            for wid, ts in work_ts.items():
                self._work_last_accessed.setdefault(wid, ts)
            self._pending_events += sum(key_hits.values()) + len(work_ts)
            return {"api_keys_flushed": 0, "works_flushed": 0}
        finally:
            self._flush_running = False

    def stats(self) -> dict[str, Any]:
        return {
            "pending_api_keys": len(self._api_key_hits),
            "pending_works": len(self._work_last_accessed),
            "pending_events": self._pending_events,
            "flushed_total": self._flushed_total,
        }


usage_buffer = UsageStatsBuffer()

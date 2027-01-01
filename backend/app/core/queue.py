from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import IntEnum
import logging
import time
from typing import Any, Awaitable, Callable

from app.core.log_archiver import redact_sensitive_text, sanitize_exception_message

logger = logging.getLogger("mediadb.queue")


class TaskPriority(IntEnum):
    REALTIME_FAST = 0   # Cache Miss 实时多源补齐
    AIRING_HIGH = 1     # 在播追更 / 热门榜 / 人工触发重抓
    BULK_IMPORT = 2     # 存量批量导入 / 长尾保鲜巡检


@dataclass(order=True)
class QueuedTask:
    priority: int
    seq: int
    dedup_key: str = field(compare=False)
    task_type: str = field(compare=False)
    payload: dict[str, Any] = field(compare=False)
    enqueued_at: str = field(compare=False)


TaskHandler = Callable[[QueuedTask], Awaitable[dict[str, Any] | None]]


class PriorityTaskQueue:
    """三级优先级异步任务队列（支持实时/批量双池隔离、任务去重与执行监控）"""

    def __init__(self, max_queue_size: int = 512) -> None:
        self._max_queue_size = max(16, int(max_queue_size))
        self._fast_queue: asyncio.PriorityQueue[QueuedTask] = asyncio.PriorityQueue()
        self._bulk_queue: asyncio.PriorityQueue[QueuedTask] = asyncio.PriorityQueue()
        self._in_flight: set[str] = set()
        self._in_flight_pool: dict[str, str] = {}
        self._seq = 0
        self._reset_epoch = 1
        self._handlers: dict[str, TaskHandler] = {}
        self._workers: list[asyncio.Task[None]] = []
        self._running = False
        self._stats = {"enqueued": 0, "completed": 0, "partial": 0, "failed": 0, "deduplicated": 0, "backpressure_skipped": 0}
        self._pool_stats: dict[str, dict[str, int]] = {
            "fast": {"enqueued": 0, "started": 0, "completed": 0, "partial": 0, "failed": 0, "deduplicated": 0},
            "bulk": {"enqueued": 0, "started": 0, "completed": 0, "partial": 0, "failed": 0, "deduplicated": 0},
        }
        self._pool_active: dict[str, int] = {"fast": 0, "bulk": 0}
        self._last_recovery_metrics: dict[str, Any] = {}
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=60)
        self._partial_window_counts: dict[str, int] = {}
        self._partial_window_samples: list[str] = []
        self._last_partial_summary_at: float = time.monotonic()

    def register_handler(self, task_type: str, handler: TaskHandler) -> None:
        self._handlers[task_type] = handler

    def has_inflight(self, dedup_key: str) -> bool:
        return dedup_key in self._in_flight

    @property
    def reset_epoch(self) -> int:
        return self._reset_epoch

    def snapshot_inflight_keys(self) -> set[str]:
        return set(self._in_flight)

    def update_recovery_metrics(self, metrics: dict[str, Any]) -> None:
        self._last_recovery_metrics = dict(metrics)

    @property
    def is_running(self) -> bool:
        return self._running

    def available_capacity(self) -> int:
        used = self._fast_queue.qsize() + self._bulk_queue.qsize()
        return max(0, self._max_queue_size - used)

    async def enqueue(
        self,
        task_type: str,
        payload: dict[str, Any],
        priority: TaskPriority = TaskPriority.AIRING_HIGH,
        dedup_key: str | None = None,
        *,
        require_running: bool = False,
    ) -> bool:
        if require_running and not self._running:
            return False
        key = dedup_key or f"{task_type}:{sorted(payload.items())}"
        target_pool = "fast" if priority <= TaskPriority.AIRING_HIGH else "bulk"
        if key in self._in_flight:
            self._stats["deduplicated"] += 1
            existing_pool = self._in_flight_pool.get(key, target_pool)
            self._pool_stats[existing_pool]["deduplicated"] += 1
            return False
        if (self._fast_queue.qsize() + self._bulk_queue.qsize()) >= self._max_queue_size:
            self._stats["backpressure_skipped"] += 1
            return False

        self._seq += 1
        task = QueuedTask(
            priority=int(priority),
            seq=self._seq,
            dedup_key=key,
            task_type=task_type,
            payload=payload,
            enqueued_at=datetime.now(timezone.utc).isoformat(),
        )
        self._in_flight.add(key)
        self._in_flight_pool[key] = target_pool
        self._stats["enqueued"] += 1
        self._pool_stats[target_pool]["enqueued"] += 1
        if target_pool == "fast":
            await self._fast_queue.put(task)
        else:
            await self._bulk_queue.put(task)
        return True

    async def start(self, fast_workers: int = 3, bulk_workers: int = 2) -> None:
        if self._running:
            return
        self._running = True
        for idx in range(max(1, fast_workers)):
            self._workers.append(asyncio.create_task(self._worker_loop(f"fast-{idx}", self._fast_queue)))
        for idx in range(max(1, bulk_workers)):
            self._workers.append(asyncio.create_task(self._worker_loop(f"bulk-{idx}", self._bulk_queue)))

    async def stop(self) -> None:
        self._running = False
        self._reset_epoch += 1
        for w in self._workers:
            w.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()
        self._pool_active = {"fast": 0, "bulk": 0}

    def clear(self) -> None:
        self._fast_queue = asyncio.PriorityQueue()
        self._bulk_queue = asyncio.PriorityQueue()
        self._in_flight.clear()
        self._in_flight_pool.clear()
        self._pool_active = {"fast": 0, "bulk": 0}
        self._last_recovery_metrics = {}
        self._reset_epoch += 1
        self._stats = {"enqueued": 0, "completed": 0, "partial": 0, "failed": 0, "deduplicated": 0, "backpressure_skipped": 0}
        self._pool_stats = {
            "fast": {"enqueued": 0, "started": 0, "completed": 0, "partial": 0, "failed": 0, "deduplicated": 0},
            "bulk": {"enqueued": 0, "started": 0, "completed": 0, "partial": 0, "failed": 0, "deduplicated": 0},
        }

    async def _worker_loop(self, worker_name: str, queue: asyncio.PriorityQueue[QueuedTask]) -> None:
        while self._running:
            try:
                task = await asyncio.wait_for(queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break

            pool_name = "fast" if worker_name.startswith("fast") else "bulk"
            self._pool_active[pool_name] = self._pool_active.get(pool_name, 0) + 1
            self._pool_stats[pool_name]["started"] += 1
            started_at = datetime.now(timezone.utc).isoformat()
            try:
                handler = self._handlers.get(task.task_type)
                if handler is None:
                    raise RuntimeError(f"未注册的任务处理器: {task.task_type}")
                result = await handler(task)
                if isinstance(result, dict) and result.get("ok") is False:
                    self._stats["failed"] += 1
                    self._pool_stats[pool_name]["failed"] += 1
                    err_clean = redact_sensitive_text(str(result.get("error") or "task returned ok=false"))[:400]
                    exec_key = str(result.get("exec_key") or f"{task.dedup_key}:{started_at}")
                    self._recent_events.appendleft({
                        "worker": worker_name,
                        "task_type": task.task_type,
                        "dedup_key": task.dedup_key,
                        "exec_key": exec_key,
                        "status": "failed",
                        "started_at": started_at,
                        "finished_at": datetime.now(timezone.utc).isoformat(),
                        "error": err_clean,
                        "detail": result,
                    })
                    logger.warning(
                        "Worker 任务失败: worker=%s key=%s exec_key=%s category=%s err=%s",
                        worker_name,
                        task.dedup_key,
                        exec_key,
                        result.get("error_category") or "-",
                        err_clean[:240],
                    )
                elif isinstance(result, dict) and result.get("partial") is True:
                    self._stats["completed"] += 1
                    self._stats["partial"] += 1
                    self._pool_stats[pool_name]["completed"] += 1
                    self._pool_stats[pool_name]["partial"] += 1
                    exec_key = str(result.get("exec_key") or f"{task.dedup_key}:{started_at}")
                    self._recent_events.appendleft({
                        "worker": worker_name,
                        "task_type": task.task_type,
                        "dedup_key": task.dedup_key,
                        "exec_key": exec_key,
                        "status": "partial",
                        "started_at": started_at,
                        "finished_at": datetime.now(timezone.utc).isoformat(),
                        "detail": result,
                    })
                    cat = str(result.get("error_category") or "partial_source")
                    self._partial_window_counts[cat] = self._partial_window_counts.get(cat, 0) + 1
                    if len(self._partial_window_samples) < 3:
                        self._partial_window_samples.append(f"{task.dedup_key}({cat})")
                    now_m = time.monotonic()
                    total_p = sum(self._partial_window_counts.values())
                    if total_p >= 25 or (total_p > 0 and (now_m - self._last_partial_summary_at) >= 300.0):
                        seq_p = int(getattr(self, "_partial_summary_seq", 0)) + 1
                        self._partial_summary_seq = seq_p
                        logger.warning(
                            "Worker 部分完成分组摘要: seq=%d window_s=%d counts=%s samples=%s",
                            seq_p,
                            int(max(0.0, now_m - self._last_partial_summary_at)),
                            dict(self._partial_window_counts),
                            list(self._partial_window_samples),
                        )
                        self._partial_window_counts.clear()
                        self._partial_window_samples.clear()
                        self._last_partial_summary_at = now_m
                else:
                    self._stats["completed"] += 1
                    self._pool_stats[pool_name]["completed"] += 1
                    exec_key = str((result or {}).get("exec_key") or f"{task.dedup_key}:{started_at}") if isinstance(result, dict) else f"{task.dedup_key}:{started_at}"
                    self._recent_events.appendleft({
                        "worker": worker_name,
                        "task_type": task.task_type,
                        "dedup_key": task.dedup_key,
                        "exec_key": exec_key,
                        "status": "completed",
                        "started_at": started_at,
                        "finished_at": datetime.now(timezone.utc).isoformat(),
                        "detail": result or {},
                    })
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._stats["failed"] += 1
                self._pool_stats[pool_name]["failed"] += 1
                err_clean = sanitize_exception_message(exc, max_len=400)
                self._recent_events.appendleft({
                    "worker": worker_name,
                    "task_type": task.task_type,
                    "dedup_key": task.dedup_key,
                    "status": "failed",
                    "started_at": started_at,
                    "finished_at": datetime.now(timezone.utc).isoformat(),
                    "error": err_clean,
                })
                logger.error("Worker 任务抛出未捕获异常: worker=%s key=%s err=%s", worker_name, task.dedup_key, err_clean)
            finally:
                self._pool_active[pool_name] = max(0, self._pool_active.get(pool_name, 1) - 1)
                self._in_flight.discard(task.dedup_key)
                self._in_flight_pool.pop(task.dedup_key, None)
                queue.task_done()

    def status(self) -> dict[str, Any]:
        return {
            "running": self._running,
            "worker_count": len(self._workers),
            "max_queue_size": self._max_queue_size,
            "fast_queue_size": self._fast_queue.qsize(),
            "bulk_queue_size": self._bulk_queue.qsize(),
            "in_flight_count": len(self._in_flight),
            "pool_active": dict(self._pool_active),
            "pool_stats": {k: dict(v) for k, v in self._pool_stats.items()},
            "recovery_metrics": dict(self._last_recovery_metrics),
            "stats": dict(self._stats),
            "recent_events": list(self._recent_events)[:25],
        }


task_queue = PriorityTaskQueue()

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import logging
from pathlib import Path
import signal
import time

from app import APP_VERSION
from app.core.cluster_state import apply_pending_circuit_resets, upsert_service_heartbeat
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import flush_weekly_logs, sanitize_exception_message, setup_weekly_file_logging
from app.core.queue import task_queue
from app.core.usage_buffer import usage_buffer
from app.db.init_db import apply_rate_policies_from_db, init_database
from app.db.session import close_engine, get_session_factory
from app.services.ingest_jobs import recover_pending_ingest_items
from app.services.mediaflow_metadata import get_mediaflow_mapping_stats
from app.services.scheduler import patrol_scheduler
from app.sources.base import close_shared_source_clients
from app.sources.douban import get_douban_reduction_stats
from app.sources.neodb import get_neodb_reduction_stats

logger = logging.getLogger("mediadb.worker")


def _touch_heartbeat(path: Path) -> None:
    try:
        tmp = path.with_suffix(".heartbeat.tmp")
        tmp.write_text(str(int(time.time())), encoding="utf-8")
        tmp.replace(path)
    except OSError as exc:
        logger.warning("无法更新容器心跳 %s (%s)", path.name, type(exc).__name__)


async def _wait_inflight_drain(timeout_sec: float = 30.0) -> None:
    deadline = time.monotonic() + max(1.0, timeout_sec)
    while time.monotonic() < deadline:
        st = task_queue.status()
        if int(st.get("in_flight_count") or 0) == 0:
            return
        await asyncio.sleep(0.5)


async def _refresh_rate_policies_best_effort() -> None:
    try:
        async with get_session_factory()() as session:
            await apply_rate_policies_from_db(session)
    except Exception as exc:
        cur_rev, _ = rate_circuit_manager.get_applied_sources_revision()
        err_msg = sanitize_exception_message(exc, max_len=200)
        rate_circuit_manager.set_applied_sources_revision(cur_rev, sync_error=err_msg)
        logger.warning("刷新数据源限流策略失败(保留修订 #%d): %s", cur_rev, err_msg)


async def run_worker_role(poll_interval: float = 3.0, drain_timeout: float = 30.0) -> None:
    setup_weekly_file_logging("worker")
    settings = get_settings()
    hb_path = Path("/tmp/mediadb-worker.heartbeat")
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

    await init_database(auto_migrate=False)
    for _boot_src in ("douban", "tmdb", "bangumi", "neodb"):
        await rate_circuit_manager.sync_shared_cooldown(_boot_src, force=True)
    await usage_buffer.start_auto_flush(interval_seconds=5.0)
    patrol_scheduler.register_queue_handlers()
    await task_queue.start(fast_workers=settings.fast_workers, bulk_workers=settings.bulk_workers)
    init_rec = await recover_pending_ingest_items(
        reclaim_other_owners=not bool(settings.redis_url),
        wake_queue=True,
        check_legacy_jobs=True,
    )
    applied_resets: dict[str, float] = {}
    await apply_pending_circuit_resets(applied_resets)
    started_at_iso = datetime.now(timezone.utc).isoformat()
    ident = settings.effective_build_identity()
    _touch_heartbeat(hb_path)
    qst = task_queue.status()
    await upsert_service_heartbeat(
        service_key="worker",
        role="worker",
        status="ok",
        queue_backlog=int(init_rec.get("pending_targets", 0)),
        in_flight_count=int(qst.get("in_flight_count", 0)),
        meta={
            "app_version": APP_VERSION,
            "release_tag": ident["release_tag"],
            "build_commit": ident["build_commit"],
            "started_at": started_at_iso,
            "fast_workers": settings.fast_workers,
            "bulk_workers": settings.bulk_workers,
            "queue_status": qst,
            "sources_health": rate_circuit_manager.snapshot_status(),
            "douban_reduction_stats": get_douban_reduction_stats(),
            "neodb_reduction_stats": get_neodb_reduction_stats(),
            "mediaflow_mapping_stats": get_mediaflow_mapping_stats(),
        },
        mark_success=True,
    )
    logger.info("MediaDB worker v%s started (fast=%d, bulk=%d)", APP_VERSION, settings.fast_workers, settings.bulk_workers)

    last_policy_sync = time.monotonic()
    try:
        while not stop_event.is_set():
            poll_err = ""
            pending_cnt = 0
            await apply_pending_circuit_resets(applied_resets)
            if (time.monotonic() - last_policy_sync) >= 30.0:
                await _refresh_rate_policies_best_effort()
                last_policy_sync = time.monotonic()
            try:
                rec = await recover_pending_ingest_items(
                    reclaim_other_owners=False,
                    wake_queue=True,
                    check_legacy_jobs=False,
                )
                pending_cnt = int(rec.get("runnable_targets_total", rec.get("pending_targets", 0)))
            except Exception as exc:
                poll_err = str(exc)[:400]
                logger.warning("worker poll failed: %s", exc)
            _touch_heartbeat(hb_path)
            qst = task_queue.status()
            await upsert_service_heartbeat(
                service_key="worker",
                role="worker",
                status="error" if poll_err else "ok",
                queue_backlog=pending_cnt + int(qst.get("fast_queue_size", 0)) + int(qst.get("bulk_queue_size", 0)),
                in_flight_count=int(qst.get("in_flight_count", 0)),
                last_error=poll_err,
                meta={
                    "app_version": APP_VERSION,
                    "release_tag": ident["release_tag"],
                    "build_commit": ident["build_commit"],
                    "started_at": started_at_iso,
                    "stats": qst.get("stats", {}),
                    "queue_status": qst,
                    "sources_health": rate_circuit_manager.snapshot_status(),
                    "douban_reduction_stats": get_douban_reduction_stats(),
                    "neodb_reduction_stats": get_neodb_reduction_stats(),
                    "mediaflow_mapping_stats": get_mediaflow_mapping_stats(),
                },
                mark_success=not bool(poll_err),
            )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=max(1.0, poll_interval))
            except asyncio.TimeoutError:
                continue
    finally:
        logger.info("MediaDB worker draining in-flight tasks...")
        await _wait_inflight_drain(drain_timeout)
        await task_queue.stop()
        await rate_circuit_manager.flush_pending_shared_writes(timeout=3.0)
        await usage_buffer.stop_auto_flush()
        await usage_buffer.flush()
        await close_shared_source_clients()
        await close_engine()
        logger.info("MediaDB worker stopped cleanly")
        flush_weekly_logs()


async def run_scheduler_role() -> None:
    setup_weekly_file_logging("scheduler")
    hb_path = Path("/tmp/mediadb-scheduler.heartbeat")
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

    applied_resets: dict[str, float] = {}
    sched_ident = get_settings().effective_build_identity()
    await init_database(auto_migrate=False)
    for _boot_src in ("douban", "tmdb", "bangumi", "neodb"):
        await rate_circuit_manager.sync_shared_cooldown(_boot_src, force=True)
    await usage_buffer.start_auto_flush(interval_seconds=5.0)
    await patrol_scheduler.start()
    _touch_heartbeat(hb_path)
    init_st = patrol_scheduler.status()
    await upsert_service_heartbeat(
        service_key="scheduler",
        role="scheduler",
        status="ok",
        meta={
            "app_version": APP_VERSION,
            "release_tag": sched_ident["release_tag"],
            "build_commit": sched_ident["build_commit"],
            "last_patrol_at": init_st.get("last_patrol_at"),
            "oldest_overdue_seconds": init_st.get("oldest_overdue_seconds", 0),
            "scheduler_status": init_st,
            "sources_health": rate_circuit_manager.snapshot_status(),
        },
        mark_success=True,
    )
    logger.info("MediaDB scheduler started")

    last_policy_sync = time.monotonic()
    try:
        while not stop_event.is_set():
            await apply_pending_circuit_resets(applied_resets)
            if (time.monotonic() - last_policy_sync) >= 30.0:
                await _refresh_rate_policies_best_effort()
                last_policy_sync = time.monotonic()
            _touch_heartbeat(hb_path)
            st = patrol_scheduler.status()
            await upsert_service_heartbeat(
                service_key="scheduler",
                role="scheduler",
                status="error" if st.get("last_error") else "ok",
                last_error=str(st.get("last_error") or ""),
                meta={
                    "app_version": APP_VERSION,
                    "release_tag": sched_ident["release_tag"],
                    "build_commit": sched_ident["build_commit"],
                    "last_patrol_at": st.get("last_patrol_at"),
                    "oldest_overdue_seconds": st.get("oldest_overdue_seconds", 0),
                    "scheduler_status": st,
                    "sources_health": rate_circuit_manager.snapshot_status(),
                },
                mark_success=not bool(st.get("last_error")),
            )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=10.0)
            except asyncio.TimeoutError:
                continue
    finally:
        await patrol_scheduler.stop()
        await rate_circuit_manager.flush_pending_shared_writes(timeout=3.0)
        await usage_buffer.stop_auto_flush()
        await usage_buffer.flush()
        await close_shared_source_clients()
        await close_engine()
        logger.info("MediaDB scheduler stopped cleanly")
        flush_weekly_logs()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    parser = argparse.ArgumentParser(description="MediaDB 独立后台角色入口（worker / scheduler）")
    parser.add_argument("--role", choices=("worker", "scheduler"), required=True)
    parser.add_argument("--poll-interval", type=float, default=3.0)
    parser.add_argument("--drain-timeout", type=float, default=30.0)
    args = parser.parse_args()
    if args.role == "worker":
        asyncio.run(run_worker_role(poll_interval=args.poll_interval, drain_timeout=args.drain_timeout))
    else:
        asyncio.run(run_scheduler_role())


if __name__ == "__main__":
    main()

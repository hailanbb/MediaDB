from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
import time
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app import APP_VERSION
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.queue import task_queue
from app.core.text_utils import today_cst
from app.db.init_db import get_setting_value, set_setting_value
from app.db.models import IngestJob, IngestJobItem, Season, ServiceHeartbeat, SourceDailyUsage, Work, utcnow
from app.db.session import get_session_factory


async def upsert_service_heartbeat(
    *,
    service_key: str,
    role: str,
    instance_id: str | None = None,
    status: str = "ok",
    queue_backlog: int = 0,
    in_flight_count: int = 0,
    last_error: str = "",
    meta: dict[str, Any] | None = None,
    mark_success: bool = True,
) -> None:
    """将当前角色的活性心跳、积压与最近错误写入共享数据库，供跨容器健康检查与运维面板聚合"""
    settings = get_settings()
    ident = settings.effective_build_identity()
    now = utcnow()
    inst = (instance_id or f"{role}-{os.getpid()}")[:64]
    err_clean = (last_error or "")[:500]
    meta_payload = dict(meta or {})

    try:
        factory = get_session_factory()
        async with factory() as session:
            row = await session.get(ServiceHeartbeat, service_key)
            if row is None:
                row = ServiceHeartbeat(
                    service_key=service_key[:64],
                    role=role[:24],
                    instance_id=inst,
                    status=status[:24],
                    version=APP_VERSION,
                    build_commit=ident["build_commit"][:64],
                    queue_backlog=max(0, int(queue_backlog)),
                    in_flight_count=max(0, int(in_flight_count)),
                    last_error=err_clean,
                    meta_json=meta_payload,
                    last_success_at=now if mark_success else None,
                    updated_at=now,
                )
                session.add(row)
            else:
                row.role = role[:24]
                row.instance_id = inst
                row.status = status[:24]
                row.version = APP_VERSION
                row.build_commit = ident["build_commit"][:64]
                row.queue_backlog = max(0, int(queue_backlog))
                row.in_flight_count = max(0, int(in_flight_count))
                row.last_error = err_clean
                row.meta_json = meta_payload
                if mark_success:
                    row.last_success_at = now
                row.updated_at = now
            await session.commit()
    except Exception:
        # 心跳上报失败绝不阻断业务主流程
        pass


async def increment_source_daily_usage(source: str, delta: int = 1) -> None:
    """跨进程共享按源每日请求计数（PG / SQLite 原生 UPSERT 原子累加）"""
    if not source or delta <= 0:
        return
    day_str = today_cst().isoformat()
    now = utcnow()
    settings = get_settings()
    try:
        factory = get_session_factory()
        async with factory() as session:
            if settings.is_sqlite:
                stmt = sqlite_insert(SourceDailyUsage).values(
                    day_cst=day_str,
                    source=source[:32],
                    request_count=int(delta),
                    updated_at=now,
                )
                stmt = stmt.on_conflict_do_update(
                    index_elements=["day_cst", "source"],
                    set_={
                        "request_count": SourceDailyUsage.request_count + int(delta),
                        "updated_at": now,
                    },
                )
            else:
                stmt = pg_insert(SourceDailyUsage).values(
                    day_cst=day_str,
                    source=source[:32],
                    request_count=int(delta),
                    updated_at=now,
                )
                stmt = stmt.on_conflict_do_update(
                    constraint="uq_source_daily_usage_day_source",
                    set_={
                        "request_count": SourceDailyUsage.request_count + int(delta),
                        "updated_at": now,
                    },
                )
            await session.execute(stmt)
            await session.commit()
    except Exception:
        pass


async def get_shared_source_daily_usage(day_str: str | None = None) -> dict[str, int]:
    """读取当日所有实例汇总的按源请求数"""
    target_day = day_str or today_cst().isoformat()
    try:
        factory = get_session_factory()
        async with factory() as session:
            rows = (
                await session.execute(
                    select(SourceDailyUsage.source, SourceDailyUsage.request_count).where(
                        SourceDailyUsage.day_cst == target_day
                    )
                )
            ).all()
            return {str(src): int(cnt or 0) for src, cnt in rows}
    except Exception:
        return {}


async def read_cluster_health(*, worker_stale_seconds: int = 45, scheduler_stale_seconds: int = 90) -> dict[str, Any]:
    """
    聚合整套集群健康视图（面向多角色拆分部署）：
    - 从数据库读取持久化待执行/执行中任务数与最老待处理等待时长；
    - 从 service_heartbeats 读取 worker / scheduler / api 共享心跳、最后成功时间与最近错误；
    - 断开独立 worker 后，能立即检测出消费停滞（worker_stalled=True）与积压告警。
    """
    now = utcnow()
    factory = get_session_factory()
    async with factory() as session:
        hb_rows = list((await session.scalars(select(ServiceHeartbeat).order_by(ServiceHeartbeat.service_key.asc()))).all())
        pending_count = int(
            await session.scalar(select(func.count(IngestJobItem.id)).where(IngestJobItem.status == "pending")) or 0
        )
        claimed_count = int(
            await session.scalar(select(func.count(IngestJobItem.id)).where(IngestJobItem.status == "claimed")) or 0
        )
        oldest_pending_at = await session.scalar(
            select(func.min(IngestJobItem.created_at)).where(IngestJobItem.status == "pending")
        )

    oldest_wait_seconds = 0
    if oldest_pending_at is not None:
        if oldest_pending_at.tzinfo is None:
            oldest_pending_at = oldest_pending_at.replace(tzinfo=timezone.utc)
        oldest_wait_seconds = max(0, int((now - oldest_pending_at).total_seconds()))

    services: dict[str, dict[str, Any]] = {}
    worker_alive = False
    scheduler_alive = False

    for row in hb_rows:
        upd = row.updated_at
        if upd.tzinfo is None:
            upd = upd.replace(tzinfo=timezone.utc)
        age_sec = max(0, int((now - upd).total_seconds()))
        threshold = worker_stale_seconds if row.role == "worker" else (
            scheduler_stale_seconds if row.role == "scheduler" else 60
        )
        stale = age_sec > threshold
        healthy = (not stale) and row.status == "ok"
        if row.role == "worker" and healthy:
            worker_alive = True
        if row.role == "scheduler" and healthy:
            scheduler_alive = True
        services[row.service_key] = {
            "role": row.role,
            "instance_id": row.instance_id,
            "status": "stale" if stale else row.status,
            "healthy": healthy,
            "age_seconds": age_sec,
            "stale": stale,
            "version": row.version,
            "build_commit": row.build_commit,
            "queue_backlog": int(row.queue_backlog or 0),
            "in_flight_count": int(row.in_flight_count or 0),
            "last_error": row.last_error,
            "last_success_at": row.last_success_at.isoformat() if row.last_success_at else None,
            "updated_at": upd.isoformat(),
            "meta": row.meta_json or {},
        }

    settings = get_settings()
    split_mode = settings.normalized_app_role in ("api", "candidate")
    # 单进程 all 模式本机跑 worker；拆分模式下必须有活跃 worker 心跳
    worker_expected = split_mode or settings.effective_enable_workers
    scheduler_expected = split_mode or settings.effective_enable_scheduler
    worker_stalled = bool(worker_expected and not worker_alive and (pending_count > 0 or "worker" in services))
    scheduler_stalled = bool(scheduler_expected and not scheduler_alive and "scheduler" in services)

    overall_status = "ok"
    if worker_stalled or scheduler_stalled or any(not s["healthy"] for s in services.values()):
        overall_status = "degraded"

    return {
        "status": overall_status,
        "app_role": settings.normalized_app_role,
        "db_queue": {
            "pending_items": pending_count,
            "claimed_items": claimed_count,
            "oldest_pending_wait_seconds": oldest_wait_seconds,
        },
        "worker_alive": worker_alive,
        "scheduler_alive": scheduler_alive,
        "worker_stalled": worker_stalled,
        "scheduler_stalled": scheduler_stalled,
        "services": services,
    }


async def record_circuit_reset_signal(session: AsyncSession, source: str) -> float:
    """记录跨进程熔断器重置信号，供独立 worker / scheduler 心跳轮询消费并清空错误/熔断态"""
    ts = time.time()
    cur = dict(await get_setting_value(session, "circuit_reset_signals") or {})
    signals = dict(cur.get("signals") or {})
    signals[source] = ts
    cur["signals"] = signals
    cur["updated_at"] = utcnow().isoformat()
    await set_setting_value(session, "circuit_reset_signals", cur)
    await session.commit()
    return ts


async def apply_pending_circuit_resets(applied_map: dict[str, float]) -> list[str]:
    """独立后台进程读取尚未消费的熔断重置信号并执行本地 reset_circuit"""
    reset_done: list[str] = []
    try:
        factory = get_session_factory()
        async with factory() as session:
            cur = await get_setting_value(session, "circuit_reset_signals")
        if not isinstance(cur, dict):
            return []
        signals = cur.get("signals")
        if not isinstance(signals, dict):
            return []
        for src, raw_ts in signals.items():
            try:
                ts = float(raw_ts)
            except (TypeError, ValueError):
                continue
            if ts > applied_map.get(src, 0.0):
                rate_circuit_manager.reset_circuit(str(src))
                applied_map[src] = ts
                reset_done.append(str(src))
    except Exception:
        pass
    return reset_done


async def build_aggregated_runtime_telemetry(
    session: AsyncSession,
    allowed_sources: tuple[str, ...] | list[str],
    *,
    local_scheduler_status: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    跨进程聚合运行总览遥测（兼容单进程 all 模式与 Docker api/worker/scheduler 拆分部署）：
    1. 聚合本进程 + worker + scheduler 心跳上报的四大源限流熔断指标与持久化的 SourceDailyUsage 累计请求数；
    2. 聚合持久化任务队列（待处理去重作品数、正在抓取数、活跃用户批次总进度）与独立 worker 协程状态；
    3. 聚合独立 scheduler 进程的最新巡检时间与运行状态。
    """
    now = utcnow()
    now_epoch = now.timestamp()
    settings = get_settings()
    local_pid = os.getpid()

    hb_rows = list((await session.scalars(select(ServiceHeartbeat))).all())
    today_str = today_cst().isoformat()
    today_rows = (
        await session.execute(
            select(SourceDailyUsage.source, SourceDailyUsage.request_count).where(SourceDailyUsage.day_cst == today_str)
        )
    ).all()
    today_usage = {str(src): int(cnt or 0) for src, cnt in today_rows}

    total_rows = (
        await session.execute(
            select(SourceDailyUsage.source, func.sum(SourceDailyUsage.request_count)).group_by(SourceDailyUsage.source)
        )
    ).all()
    all_time_usage = {str(src): int(cnt or 0) for src, cnt in total_rows}

    reset_cfg = await get_setting_value(session, "circuit_reset_signals") or {}
    reset_signals = reset_cfg.get("signals") if isinstance(reset_cfg, dict) else {}
    if not isinstance(reset_signals, dict):
        reset_signals = {}

    item_status_rows = (
        await session.execute(
            select(IngestJobItem.status, func.count(IngestJobItem.id)).group_by(IngestJobItem.status)
        )
    ).all()
    item_counts = {str(st): int(cnt or 0) for st, cnt in item_status_rows}
    db_pending_items = item_counts.get("pending", 0)
    db_claimed_items = item_counts.get("claimed", 0)

    distinct_pending_subq = (
        select(IngestJobItem.media_type, IngestJobItem.tmdb_id)
        .where(IngestJobItem.status == "pending")
        .distinct()
        .subquery()
    )
    db_pending_unique = int(
        await session.scalar(select(func.count()).select_from(distinct_pending_subq)) or 0
    )

    active_job_row = (
        await session.execute(
            select(
                func.count(IngestJob.id),
                func.coalesce(func.sum(IngestJob.total_count), 0),
                func.coalesce(func.sum(IngestJob.processed_count), 0),
                func.coalesce(func.sum(IngestJob.success_count), 0),
                func.coalesce(func.sum(IngestJob.partial_count), 0),
                func.coalesce(func.sum(IngestJob.failed_count), 0),
            ).where(
                IngestJob.job_kind == "user_batch",
                IngestJob.status.in_(("queued", "running")),
            )
        )
    ).one()
    active_jobs_count = int(active_job_row[0] or 0)
    active_jobs_total = int(active_job_row[1] or 0)
    active_jobs_processed = int(active_job_row[2] or 0)
    active_jobs_success = int(active_job_row[3] or 0)
    active_jobs_partial = int(active_job_row[4] or 0)
    active_jobs_failed = int(active_job_row[5] or 0)

    local_health = rate_circuit_manager.snapshot_status()
    remote_snaps: list[tuple[str, bool, float, dict[str, Any]]] = []
    worker_hb_alive = False
    worker_meta: dict[str, Any] = {}
    scheduler_hb_alive = False
    scheduler_meta: dict[str, Any] = {}

    for row in hb_rows:
        upd = row.updated_at
        if upd.tzinfo is None:
            upd = upd.replace(tzinfo=timezone.utc)
        age_sec = max(0, int((now - upd).total_seconds()))
        upd_epoch = upd.timestamp()
        threshold = 45 if row.role == "worker" else (90 if row.role == "scheduler" else 60)
        alive = (age_sec <= threshold) and row.status == "ok"
        meta = row.meta_json if isinstance(row.meta_json, dict) else {}
        if row.role == "worker":
            worker_hb_alive = alive
            worker_meta = meta
        elif row.role == "scheduler":
            scheduler_hb_alive = alive
            scheduler_meta = meta

        # 排除与当前进程相同 PID 的心跳，防止同进程重复累加
        if row.instance_id == f"{row.role}-{local_pid}":
            continue
        sh = meta.get("sources_health")
        if isinstance(sh, dict):
            remote_snaps.append((row.role, alive, upd_epoch, sh))

    merged_sources: dict[str, dict[str, Any]] = {}
    for src in allowed_sources:
        base = dict(local_health.get(src) or {})
        if not base:
            continue
        proc_req = int(base.get("total_requests") or 0)
        proc_fail = int(base.get("total_failures") or 0)
        consec_fail = int(base.get("consecutive_failures") or 0)
        cooldown_trig = int(base.get("cooldown_triggers") or 0)
        status = str(base.get("status") or "closed")
        retry_after = int(base.get("retry_after_seconds") or 0)
        last_err = str(base.get("last_error") or "")
        reset_ts = float(reset_signals.get(src) or 0.0)

        # 按 worker -> scheduler 优先级合并跨容器实时指标
        for role_name, is_alive, hb_epoch, sh_map in sorted(
            remote_snaps,
            key=lambda x: 0 if x[0] == "worker" else 1,
        ):
            r_item = sh_map.get(src)
            if not isinstance(r_item, dict):
                continue
            proc_req += int(r_item.get("total_requests") or 0)
            proc_fail += int(r_item.get("total_failures") or 0)
            cooldown_trig += int(r_item.get("cooldown_triggers") or 0)

            # 若管理端刚下发了重置信号且心跳早于重置时间，忽略旧心跳中的熔断/错误残留
            was_reset_after_hb = reset_ts > 0 and hb_epoch < reset_ts and (now_epoch - reset_ts) < 120
            if was_reset_after_hb:
                continue

            consec_fail = max(consec_fail, int(r_item.get("consecutive_failures") or 0))
            r_err = str(r_item.get("last_error") or "").strip()
            if r_err and (role_name == "worker" or not last_err):
                last_err = r_err

            if is_alive:
                r_st = str(r_item.get("status") or "closed")
                r_rem = int(r_item.get("retry_after_seconds") or 0)
                if r_st == "open":
                    status = "open"
                    retry_after = max(retry_after, r_rem)
                elif r_st == "half_open" and status == "closed":
                    status = "half_open"

        total_req = max(proc_req, all_time_usage.get(src, 0))
        today_req = max(today_usage.get(src, 0), proc_req if all_time_usage.get(src, 0) == 0 else 0)
        base.update(
            {
                "status": status,
                "consecutive_failures": consec_fail,
                "total_requests": total_req,
                "today_requests": today_req,
                "total_failures": proc_fail,
                "cooldown_triggers": cooldown_trig,
                "retry_after_seconds": retry_after if status == "open" else 0,
                "last_error": last_err,
            }
        )
        merged_sources[src] = base

    local_q = task_queue.status()
    remote_q = worker_meta.get("queue_status") if isinstance(worker_meta.get("queue_status"), dict) else {}
    if local_q.get("running"):
        eff_q = dict(local_q)
        worker_online = True
    elif remote_q:
        eff_q = dict(remote_q)
        eff_q["running"] = bool(worker_hb_alive)
        worker_online = bool(worker_hb_alive)
    else:
        eff_q = dict(local_q)
        worker_online = False

    q_stats = dict(eff_q.get("stats") or {})
    # 用持久化明细表真实完成/失败数兜底，避免重启后清零看不到历史累计处理量
    db_done_total = item_counts.get("succeeded", 0) + item_counts.get("partial", 0)
    db_fail_total = item_counts.get("failed", 0)
    q_stats["completed"] = max(int(q_stats.get("completed") or 0), db_done_total)
    q_stats["failed"] = max(int(q_stats.get("failed") or 0), db_fail_total)
    eff_q["stats"] = q_stats
    eff_q["worker_online"] = worker_online
    eff_q["db_pending_items"] = db_pending_items
    eff_q["db_pending_unique_works"] = db_pending_unique
    eff_q["db_claimed_items"] = db_claimed_items
    eff_q["active_jobs_count"] = active_jobs_count
    eff_q["active_jobs_total"] = active_jobs_total
    eff_q["active_jobs_processed"] = active_jobs_processed
    eff_q["active_jobs_success"] = active_jobs_success
    eff_q["active_jobs_partial"] = active_jobs_partial
    eff_q["active_jobs_failed"] = active_jobs_failed

    eff_sched = dict(local_scheduler_status or {})
    remote_sched = scheduler_meta.get("scheduler_status") if isinstance(scheduler_meta.get("scheduler_status"), dict) else {}
    if not eff_sched.get("running") and remote_sched:
        merged_s = dict(eff_sched)
        merged_s.update(remote_sched)
        merged_s["running"] = bool(scheduler_hb_alive)
        eff_sched = merged_s
    elif not eff_sched.get("last_patrol_at") and scheduler_meta.get("last_patrol_at"):
        eff_sched["last_patrol_at"] = scheduler_meta.get("last_patrol_at")
    eff_sched["scheduler_online"] = bool(eff_sched.get("running") or scheduler_hb_alive)

    # 全自动裁决与周期自愈进度聚合（季级裁决分布 + 待复核作品到期态势 + 系统自愈重抓队列）
    adj_rows = (
        await session.execute(
            select(Season.adjudication_source, func.count(Season.id))
            .where(Season.season_number >= 1)
            .group_by(Season.adjudication_source)
        )
    ).all()
    dual_consensus_seasons = 0
    pt_verified_seasons = 0
    single_authority_seasons = 0
    pending_recheck_seasons = 0
    for adj_src, cnt in adj_rows:
        c = int(cnt or 0)
        key = str(adj_src or "")
        if key == "tmdb_douban_consensus":
            dual_consensus_seasons += c
        elif key in ("mediaflow_pt_verified", "mediaflow_pt_tentative_lower_bound"):
            pt_verified_seasons += c
        elif key == "auto_priority_recheck":
            pending_recheck_seasons += c
        else:
            single_authority_seasons += c

    recheck_works_total = int(
        await session.scalar(select(func.count(Work.id)).where(Work.needs_recheck.is_(True))) or 0
    )
    due_recheck_works = int(
        await session.scalar(
            select(func.count(Work.id)).where(
                Work.needs_recheck.is_(True),
                Work.next_check_at.is_not(None),
                Work.next_check_at <= now,
            )
        )
        or 0
    )
    next_recheck_dt = await session.scalar(
        select(func.min(Work.next_check_at)).where(
            Work.needs_recheck.is_(True),
            Work.next_check_at.is_not(None),
        )
    )
    sys_heal_rows = (
        await session.execute(
            select(IngestJobItem.status, func.count(IngestJobItem.id))
            .join(IngestJob, IngestJob.id == IngestJobItem.job_id)
            .where(IngestJob.job_kind == "system_enrich")
            .group_by(IngestJobItem.status)
        )
    ).all()
    sys_heal_counts = {str(st): int(cnt or 0) for st, cnt in sys_heal_rows}

    adjudication_healing = {
        "dual_consensus_seasons": dual_consensus_seasons,
        "pt_verified_seasons": pt_verified_seasons,
        "single_authority_seasons": single_authority_seasons,
        "pending_recheck_seasons": pending_recheck_seasons,
        "recheck_works_total": recheck_works_total,
        "due_recheck_works": due_recheck_works,
        "next_recheck_at": next_recheck_dt.isoformat() if next_recheck_dt else None,
        "healing_pending": sys_heal_counts.get("pending", 0),
        "healing_running": sys_heal_counts.get("claimed", 0),
        "healing_completed": sys_heal_counts.get("succeeded", 0) + sys_heal_counts.get("partial", 0),
        "healing_failed": sys_heal_counts.get("failed", 0),
    }

    return {
        "sources_health": merged_sources,
        "queue": eff_q,
        "scheduler": eff_sched,
        "adjudication_healing": adjudication_healing,
    }

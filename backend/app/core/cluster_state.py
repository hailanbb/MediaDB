from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
import time
from typing import Any
import uuid

from sqlalchemy import and_, case, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app import APP_VERSION
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import redact_sensitive_mapping, redact_sensitive_text
from app.core.queue import task_queue
from app.core.text_utils import today_cst
from app.core.usage_buffer import usage_buffer
from app.db.init_db import get_setting_value, set_setting_value
from app.db.models import (
    IngestJob,
    IngestJobItem,
    Season,
    ServiceHeartbeat,
    SourceDailyUsage,
    Work,
    WorkRecheckGap,
    utcnow,
)
from app.db.session import get_session_factory

# 进程级唯一实例后缀：彻底消除容器内多角色共享 PID=1 时心跳自过滤误杀（E02）
_PROCESS_BOOT_ID = uuid.uuid4().hex[:8]
_OWN_INSTANCE_IDS: set[str] = set()


def get_process_instance_id(role: str) -> str:
    return f"{role}-{os.getpid()}-{_PROCESS_BOOT_ID}"[:64]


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
    if instance_id:
        inst = str(instance_id)[:64]
    else:
        inst = get_process_instance_id(role)
        _OWN_INSTANCE_IDS.add(inst)
    err_clean = redact_sensitive_text(last_error or "")[:500]
    meta_payload = redact_sensitive_mapping(dict(meta or {}), hide_proxy_values=True)
    if "applied_sources_revision" not in meta_payload:
        app_rev, sync_err = rate_circuit_manager.get_applied_sources_revision()
        meta_payload["applied_sources_revision"] = app_rev
        if sync_err:
            meta_payload["policy_sync_error"] = sync_err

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
    """读取当日所有实例汇总的按源请求数（自动合并本进程尚未冲刷的按日分桶增量）"""
    target_day = day_str or today_cst().isoformat()
    out: dict[str, int] = {}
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
            out = {str(src): int(cnt or 0) for src, cnt in rows}
    except Exception:
        out = {}
    for src, pending_cnt in usage_buffer.get_pending_source_usage(target_day).items():
        out[src] = out.get(src, 0) + int(pending_cnt)
    return out


async def read_cluster_health(
    *,
    worker_stale_seconds: int = 45,
    scheduler_stale_seconds: int = 90,
    include_private_details: bool = False,
) -> dict[str, Any]:
    """
    聚合整套集群健康视图（面向多角色拆分部署）：
    - 从数据库读取持久化待执行/执行中任务数与最老待处理等待时长；
    - 从 service_heartbeats 读取 worker / scheduler / api 共享心跳、最后成功时间与停滞检测；
    - 公开探针默认收敛输出（不暴露心跳 meta 与原始错误，仅管理端显式传 include_private_details=True 才返回）。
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
        svc_entry: dict[str, Any] = {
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
            "last_success_at": row.last_success_at.isoformat() if row.last_success_at else None,
            "updated_at": upd.isoformat(),
        }
        if include_private_details:
            svc_entry["last_error"] = redact_sensitive_text(row.last_error or "")
            svc_entry["meta"] = row.meta_json or {}
        services[row.service_key] = svc_entry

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

    hb_rows = list((await session.scalars(select(ServiceHeartbeat))).all())
    today_str = today_cst().isoformat()
    today_rows = (
        await session.execute(
            select(SourceDailyUsage.source, SourceDailyUsage.request_count).where(SourceDailyUsage.day_cst == today_str)
        )
    ).all()
    today_usage = {str(src): int(cnt or 0) for src, cnt in today_rows}
    pending_today_usage = usage_buffer.get_pending_source_usage(today_str)
    for src, pcnt in pending_today_usage.items():
        today_usage[src] = today_usage.get(src, 0) + int(pcnt)

    total_rows = (
        await session.execute(
            select(SourceDailyUsage.source, func.sum(SourceDailyUsage.request_count)).group_by(SourceDailyUsage.source)
        )
    ).all()
    all_time_usage = {str(src): int(cnt or 0) for src, cnt in total_rows}
    for src, pcnt in pending_today_usage.items():
        all_time_usage[src] = all_time_usage.get(src, 0) + int(pcnt)

    rev_cfg = await get_setting_value(session, "sources_config_revision") or {}
    saved_sources_revision = int(rev_cfg.get("revision", 1)) if isinstance(rev_cfg, dict) else 1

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
                func.coalesce(func.sum(IngestJob.skipped_count), 0),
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
    active_jobs_skipped = int(active_job_row[6] or 0)

    active_jobs_unique_works = 0
    if active_jobs_count > 0:
        active_uniq_subq = (
            select(IngestJobItem.media_type, IngestJobItem.tmdb_id)
            .join(IngestJob, IngestJob.id == IngestJobItem.job_id)
            .where(
                IngestJob.job_kind == "user_batch",
                IngestJob.status.in_(("queued", "running")),
            )
            .distinct()
            .subquery()
        )
        active_jobs_unique_works = int(
            await session.scalar(select(func.count()).select_from(active_uniq_subq)) or 0
        )

    local_health = rate_circuit_manager.snapshot_status()
    local_rev, local_sync_err = rate_circuit_manager.get_applied_sources_revision()
    remote_snaps: list[tuple[str, bool, float, dict[str, Any]]] = []
    worker_hb_alive = False
    worker_meta: dict[str, Any] = {}
    scheduler_hb_alive = False
    scheduler_meta: dict[str, Any] = {}
    roles_freshness: dict[str, dict[str, Any]] = {}

    for row in hb_rows:
        upd = row.updated_at
        if upd.tzinfo is None:
            upd = upd.replace(tzinfo=timezone.utc)
        age_sec = max(0, int((now - upd).total_seconds()))
        upd_epoch = upd.timestamp()
        threshold = 45 if row.role == "worker" else (90 if row.role == "scheduler" else 60)
        alive = (age_sec <= threshold) and row.status == "ok"
        meta = row.meta_json if isinstance(row.meta_json, dict) else {}
        roles_freshness[row.service_key] = {
            "role": row.role,
            "alive": alive,
            "stale": age_sec > threshold,
            "age_seconds": age_sec,
            "status": "stale" if age_sec > threshold else row.status,
            "updated_at": upd.isoformat(),
            "applied_sources_revision": meta.get("applied_sources_revision"),
            "policy_sync_error": str(meta.get("policy_sync_error") or ""),
        }
        if row.role == "worker":
            worker_hb_alive = alive
            worker_meta = meta
        elif row.role == "scheduler":
            scheduler_hb_alive = alive
            scheduler_meta = meta

        # 仅排除本进程自身写入的精确 instance_id，绝不按裸 PID 误杀不同容器的同号进程（修复 E02）
        if row.instance_id in _OWN_INSTANCE_IDS:
            continue
        sh = meta.get("sources_health")
        if isinstance(sh, dict):
            remote_snaps.append((row.role, alive, upd_epoch, sh))

    split_mode = settings.normalized_app_role in ("api", "candidate")
    telemetry_incomplete = bool(split_mode and not worker_hb_alive)
    missing_roles: list[str] = []
    if split_mode:
        if not worker_hb_alive:
            missing_roles.append("worker")
        if not scheduler_hb_alive:
            missing_roles.append("scheduler")

    merged_sources: dict[str, dict[str, Any]] = {}
    for src in allowed_sources:
        base = dict(local_health.get(src) or {})
        if not base:
            continue
        proc_req = int(base.get("total_requests") or 0)
        proc_fail = int(base.get("total_failures") or 0)
        consec_fail = int(base.get("consecutive_failures") or 0)
        cooldown_trig = int(base.get("cooldown_triggers") or 0)
        blocked_skips = int(base.get("blocked_skips") or 0)
        http_403_418 = int(base.get("http_403_418_count") or 0)
        risk_blocks = int(base.get("risk_block_count") or 0)
        http_429 = int(base.get("http_429_count") or 0)
        timeout_cnt = int(base.get("timeout_count") or 0)
        redirect_hops = int(base.get("redirect_hops_count") or 0)
        retries_cnt = int(base.get("retries_count") or 0)
        status = str(base.get("status") or "closed")
        retry_after = int(base.get("retry_after_seconds") or 0)
        last_err = str(base.get("last_error") or "")
        last_risk_err = str(base.get("last_risk_error") or "")
        last_risk_at = base.get("last_risk_at")
        channel_stats: dict[str, int] = {
            str(k): int(v or 0) for k, v in (base.get("channel_stats") or {}).items()
        }
        sent_1m = int(base.get("sent_1m") or 0)
        sent_5m = int(base.get("sent_5m") or 0)
        completed_5m = int(base.get("completed_5m") or 0)
        errors_5m = int(base.get("errors_5m") or 0)
        latency_sum_5m = float(base.get("latency_sum_5m") or 0.0)
        p50_candidates: list[float] = [float(base["p50_latency_ms_5m"])] if base.get("p50_latency_ms_5m") is not None else []
        p95_candidates: list[float] = [float(base["p95_latency_ms_5m"])] if base.get("p95_latency_ms_5m") is not None else []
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
            blocked_skips += int(r_item.get("blocked_skips") or 0)
            http_403_418 += int(r_item.get("http_403_418_count") or 0)
            risk_blocks += int(r_item.get("risk_block_count") or 0)
            http_429 += int(r_item.get("http_429_count") or 0)
            timeout_cnt += int(r_item.get("timeout_count") or 0)
            redirect_hops += int(r_item.get("redirect_hops_count") or 0)
            retries_cnt += int(r_item.get("retries_count") or 0)
            for ck, cv in (r_item.get("channel_stats") or {}).items():
                channel_stats[str(ck)] = channel_stats.get(str(ck), 0) + int(cv or 0)

            r_risk_err = str(r_item.get("last_risk_error") or "").strip()
            r_risk_at = r_item.get("last_risk_at")
            if r_risk_err:
                if not last_risk_at or (r_risk_at and str(r_risk_at) >= str(last_risk_at)):
                    last_risk_err = r_risk_err
                    last_risk_at = r_risk_at

            if is_alive:
                sent_1m += int(r_item.get("sent_1m") or 0)
                sent_5m += int(r_item.get("sent_5m") or 0)
                completed_5m += int(r_item.get("completed_5m") or 0)
                errors_5m += int(r_item.get("errors_5m") or 0)
                latency_sum_5m += float(r_item.get("latency_sum_5m") or 0.0)
                if r_item.get("p50_latency_ms_5m") is not None:
                    p50_candidates.append(float(r_item["p50_latency_ms_5m"]))
                if r_item.get("p95_latency_ms_5m") is not None:
                    p95_candidates.append(float(r_item["p95_latency_ms_5m"]))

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
        avg_lat = round(latency_sum_5m / completed_5m, 1) if completed_5m > 0 else None
        p50_lat = round(max(p50_candidates), 1) if p50_candidates else None
        p95_lat = round(max(p95_candidates), 1) if p95_candidates else None
        base.update(
            {
                "status": status,
                "consecutive_failures": consec_fail,
                "total_requests": total_req,
                "today_requests": today_req,
                "total_failures": proc_fail,
                "cooldown_triggers": cooldown_trig,
                "blocked_skips": blocked_skips,
                "http_403_418_count": http_403_418,
                "risk_block_count": risk_blocks,
                "http_429_count": http_429,
                "timeout_count": timeout_cnt,
                "redirect_hops_count": redirect_hops,
                "retries_count": retries_cnt,
                "last_risk_error": last_risk_err,
                "last_risk_at": last_risk_at,
                "channel_stats": channel_stats,
                "retry_after_seconds": retry_after if status == "open" else 0,
                "last_error": last_err,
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
                "telemetry_incomplete": telemetry_incomplete,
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
    eff_q["telemetry_incomplete"] = telemetry_incomplete
    eff_q["db_pending_items"] = db_pending_items
    eff_q["db_pending_unique_works"] = db_pending_unique
    eff_q["db_claimed_items"] = db_claimed_items
    eff_q["active_jobs_count"] = active_jobs_count
    eff_q["active_jobs_total"] = active_jobs_total
    eff_q["active_jobs_processed"] = active_jobs_processed
    eff_q["active_jobs_success"] = active_jobs_success
    eff_q["active_jobs_partial"] = active_jobs_partial
    eff_q["active_jobs_failed"] = active_jobs_failed
    eff_q["active_jobs_skipped"] = active_jobs_skipped
    eff_q["active_jobs_unique_works"] = active_jobs_unique_works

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

    # 全自动裁决与周期自愈进度聚合（严格排除演示数据，修正 PT 暂定分类 E03，按作品去重归类生命周期）
    season_adj_rows = (
        await session.execute(
            select(Season.work_id, Season.adjudication_source, Season.field_locks)
            .join(Work, Work.id == Season.work_id)
            .where(Work.is_demo.is_(False), Season.season_number >= 1)
        )
    ).all()
    dual_consensus_seasons = 0
    pt_verified_seasons = 0
    single_authority_seasons = 0
    pending_recheck_seasons = 0
    manual_locked_seasons = 0
    unknown_adjudication_seasons = 0
    dispute_work_ids: set[int] = set()
    for wid, adj_src, flocks in season_adj_rows:
        key = str(adj_src or "")
        is_locked_ep = bool((flocks or {}).get("total_episodes"))
        if is_locked_ep:
            manual_locked_seasons += 1
        elif key == "tmdb_douban_consensus":
            dual_consensus_seasons += 1
        elif key == "mediaflow_pt_verified":
            pt_verified_seasons += 1
        elif key in ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound"):
            pending_recheck_seasons += 1
            dispute_work_ids.add(int(wid))
        elif key == "single_authority" or key.startswith("single_"):
            single_authority_seasons += 1
        else:
            unknown_adjudication_seasons += 1

    # 单 SQL LEFT JOIN 聚合所有待复核作品的生命周期阶段（彻底消除 500 ID 分片循环，恒定 1 条 SQL）
    active_items_agg = (
        select(
            IngestJobItem.media_type.label("media_type"),
            IngestJobItem.tmdb_id.label("tmdb_id"),
            func.max(
                case(
                    (
                        and_(
                            IngestJobItem.status == "claimed",
                            IngestJobItem.lease_expires_at.is_not(None),
                            IngestJobItem.lease_expires_at > now,
                        ),
                        1,
                    ),
                    else_=0,
                )
            ).label("has_running"),
            func.max(
                case(
                    (
                        and_(
                            IngestJobItem.status == "claimed",
                            or_(IngestJobItem.lease_expires_at.is_(None), IngestJobItem.lease_expires_at <= now),
                        ),
                        1,
                    ),
                    else_=0,
                )
            ).label("has_expired_lease"),
            func.max(
                case(
                    (
                        and_(
                            IngestJobItem.status == "pending",
                            or_(IngestJobItem.next_retry_at.is_(None), IngestJobItem.next_retry_at <= now),
                        ),
                        1,
                    ),
                    else_=0,
                )
            ).label("has_queued"),
            func.max(
                case(
                    (
                        and_(
                            IngestJobItem.status == "pending",
                            IngestJobItem.next_retry_at.is_not(None),
                            IngestJobItem.next_retry_at > now,
                        ),
                        1,
                    ),
                    else_=0,
                )
            ).label("has_backoff"),
        )
        .where(IngestJobItem.status.in_(("pending", "claimed")))
        .group_by(IngestJobItem.media_type, IngestJobItem.tmdb_id)
        .subquery("active_items_agg")
    )

    is_running_expr = func.coalesce(active_items_agg.c.has_running, 0) == 1
    is_queued_expr = and_(~is_running_expr, func.coalesce(active_items_agg.c.has_queued, 0) == 1)
    is_backoff_expr = and_(~is_running_expr, ~is_queued_expr, func.coalesce(active_items_agg.c.has_backoff, 0) == 1)
    no_active_item_expr = and_(~is_running_expr, ~is_queued_expr, ~is_backoff_expr)

    recheck_agg_row = (
        await session.execute(
            select(
                func.count(Work.id).label("total"),
                func.coalesce(func.sum(case((is_running_expr, 1), else_=0)), 0).label("st_running"),
                func.coalesce(func.sum(case((is_queued_expr, 1), else_=0)), 0).label("st_queued"),
                func.coalesce(func.sum(case((is_backoff_expr, 1), else_=0)), 0).label("st_backoff"),
                func.coalesce(
                    func.sum(case((and_(no_active_item_expr, Work.next_check_at.is_(None)), 1), else_=0)), 0
                ).label("st_unscheduled"),
                func.coalesce(
                    func.sum(
                        case((and_(no_active_item_expr, Work.next_check_at.is_not(None), Work.next_check_at <= now), 1), else_=0)
                    ),
                    0,
                ).label("st_due"),
                func.coalesce(
                    func.sum(
                        case((and_(no_active_item_expr, Work.next_check_at.is_not(None), Work.next_check_at > now), 1), else_=0)
                    ),
                    0,
                ).label("st_future"),
                func.coalesce(
                    func.sum(case((func.coalesce(active_items_agg.c.has_expired_lease, 0) == 1, 1), else_=0)), 0
                ).label("expired_lease_works"),
                func.coalesce(
                    func.sum(case((and_(Work.next_check_at.is_not(None), Work.next_check_at <= now), 1), else_=0)), 0
                ).label("due_works_total"),
                func.min(case((and_(Work.next_check_at.is_not(None), Work.next_check_at <= now), Work.next_check_at), else_=None)).label(
                    "oldest_overdue_dt"
                ),
                func.min(case((and_(Work.next_check_at.is_not(None), Work.next_check_at > now), Work.next_check_at), else_=None)).label(
                    "next_future_dt"
                ),
            )
            .select_from(Work)
            .outerjoin(
                active_items_agg,
                and_(
                    active_items_agg.c.media_type == Work.media_type,
                    active_items_agg.c.tmdb_id == Work.tmdb_id,
                ),
            )
            .where(Work.is_demo.is_(False), Work.needs_recheck.is_(True))
        )
    ).one()

    recheck_works_total = int(recheck_agg_row.total or 0)
    stage_counts = {
        "running": int(recheck_agg_row.st_running or 0),
        "queued": int(recheck_agg_row.st_queued or 0),
        "backoff": int(recheck_agg_row.st_backoff or 0),
        "due": int(recheck_agg_row.st_due or 0),
        "future": int(recheck_agg_row.st_future or 0),
        "unscheduled": int(recheck_agg_row.st_unscheduled or 0),
    }
    expired_lease_works = int(recheck_agg_row.expired_lease_works or 0)
    due_recheck_works = int(recheck_agg_row.due_works_total or 0)

    oldest_overdue_dt = recheck_agg_row.oldest_overdue_dt
    if oldest_overdue_dt is not None and oldest_overdue_dt.tzinfo is None:
        oldest_overdue_dt = oldest_overdue_dt.replace(tzinfo=timezone.utc)
    next_future_dt = recheck_agg_row.next_future_dt
    if next_future_dt is not None and next_future_dt.tzinfo is None:
        next_future_dt = next_future_dt.replace(tzinfo=timezone.utc)

    # 精准结构化缺口原因聚合（1 条 SQL 直接基于 WorkRecheckGap，与明细可精确对账，绝不按摘要含“豆瓣”盲算）
    gap_rows = (
        await session.execute(
            select(
                WorkRecheckGap.status,
                WorkRecheckGap.source,
                WorkRecheckGap.resource_kind,
                func.count(WorkRecheckGap.id),
                func.count(func.distinct(WorkRecheckGap.work_id)),
            )
            .join(Work, Work.id == WorkRecheckGap.work_id)
            .where(Work.is_demo.is_(False), Work.needs_recheck.is_(True), WorkRecheckGap.status.in_(("open", "paused")))
            .group_by(WorkRecheckGap.status, WorkRecheckGap.source, WorkRecheckGap.resource_kind)
        )
    ).all()

    works_with_structured_gaps = int(
        await session.scalar(
            select(func.count(func.distinct(WorkRecheckGap.work_id)))
            .join(Work, Work.id == WorkRecheckGap.work_id)
            .where(Work.is_demo.is_(False), Work.needs_recheck.is_(True), WorkRecheckGap.status.in_(("open", "paused")))
        )
        or 0
    )

    reason_counts = {
        "source_cooldown_or_error": 0,
        "episode_dispute": 0,
        "low_confidence_or_season_gap": 0,
        "subresource_gap": 0,
        "accepted_pending": 0,
        "paused_disabled_source": 0,
        "legacy_unknown": max(0, recheck_works_total - works_with_structured_gaps),
    }
    gaps_by_source: dict[str, dict[str, int]] = {}
    open_gaps_total = 0
    paused_gaps_total = 0

    for g_status, g_src, g_rkind, g_cnt, g_works in gap_rows:
        cnt_i = int(g_cnt or 0)
        wks_i = int(g_works or 0)
        src_s = str(g_src or "unknown")
        rk_s = str(g_rkind or "")
        st_s = str(g_status or "open")
        sb = gaps_by_source.setdefault(src_s, {"open": 0, "paused": 0})
        if st_s == "paused":
            paused_gaps_total += cnt_i
            sb["paused"] += cnt_i
            reason_counts["paused_disabled_source"] += wks_i
            continue
        open_gaps_total += cnt_i
        sb["open"] += cnt_i
        if rk_s == "work_meta":
            reason_counts["source_cooldown_or_error"] += wks_i
        elif rk_s == "episode_dispute":
            reason_counts["episode_dispute"] += wks_i
        elif rk_s in ("mapping", "season"):
            reason_counts["low_confidence_or_season_gap"] += wks_i
        elif rk_s == "subresources":
            reason_counts["subresource_gap"] += wks_i
        elif rk_s == "accepted_pending":
            reason_counts["accepted_pending"] += wks_i
        else:
            reason_counts["legacy_unknown"] += wks_i

    # 仅当某些历史待复核作品还没有结构化缺口且存在明确分歧季时，用真实 dispute_work_ids 补齐集数分歧统计（不猜摘要词）
    if reason_counts["episode_dispute"] == 0 and dispute_work_ids:
        reason_counts["episode_dispute"] = len(dispute_work_ids)

    oldest_overdue_recheck_sec = (
        max(0, int((now - oldest_overdue_dt).total_seconds())) if oldest_overdue_dt is not None else 0
    )
    earliest_recheck_dt = oldest_overdue_dt or next_future_dt

    sys_heal_rows = (
        await session.execute(
            select(IngestJobItem.status, func.count(IngestJobItem.id))
            .join(IngestJob, IngestJob.id == IngestJobItem.job_id)
            .where(IngestJob.job_kind == "system_enrich")
            .group_by(IngestJobItem.status)
        )
    ).all()
    sys_heal_counts = {str(st): int(cnt or 0) for st, cnt in sys_heal_rows}

    healing_net_raw = await get_setting_value(session, "healing_net_metrics")
    if isinstance(healing_net_raw, dict) and healing_net_raw.get("day_cst") == today_str:
        net_healing_today = {
            "day_cst": today_str,
            "opened_gaps": int(healing_net_raw.get("opened_gaps") or 0),
            "resolved_gaps": int(healing_net_raw.get("resolved_gaps") or 0),
            "recovered_works_count": int(healing_net_raw.get("recovered_works_count") or 0),
            "updated_at": healing_net_raw.get("updated_at"),
        }
    else:
        net_healing_today = {
            "day_cst": today_str,
            "opened_gaps": 0,
            "resolved_gaps": 0,
            "recovered_works_count": 0,
            "updated_at": None,
        }

    adjudication_healing = {
        "dual_consensus_seasons": dual_consensus_seasons,
        "pt_verified_seasons": pt_verified_seasons,
        "single_authority_seasons": single_authority_seasons,
        "pending_recheck_seasons": pending_recheck_seasons,
        "manual_locked_seasons": manual_locked_seasons,
        "unknown_adjudication_seasons": unknown_adjudication_seasons,
        "recheck_works_total": recheck_works_total,
        "due_recheck_works": due_recheck_works,
        "recheck_stages": stage_counts,
        "recheck_expired_lease_works": expired_lease_works,
        "recheck_reasons": reason_counts,
        "open_gaps_total": open_gaps_total,
        "paused_gaps_total": paused_gaps_total,
        "gaps_by_source": gaps_by_source,
        "net_healing_today": net_healing_today,
        "oldest_overdue_recheck_at": oldest_overdue_dt.isoformat() if oldest_overdue_dt else None,
        "oldest_overdue_recheck_seconds": oldest_overdue_recheck_sec,
        "next_future_recheck_at": next_future_dt.isoformat() if next_future_dt else None,
        "next_recheck_at": earliest_recheck_dt.isoformat() if earliest_recheck_dt else None,
        "healing_pending": sys_heal_counts.get("pending", 0),
        "healing_running": sys_heal_counts.get("claimed", 0),
        "healing_completed": sys_heal_counts.get("succeeded", 0) + sys_heal_counts.get("partial", 0),
        "healing_failed": sys_heal_counts.get("failed", 0),
    }

    policy_sync = {
        "saved_sources_revision": saved_sources_revision,
        "local_applied_revision": local_rev,
        "local_sync_error": local_sync_err,
        "worker_applied_revision": worker_meta.get("applied_sources_revision") if worker_meta else None,
        "worker_sync_error": str(worker_meta.get("policy_sync_error") or "") if worker_meta else "",
        "scheduler_applied_revision": scheduler_meta.get("applied_sources_revision") if scheduler_meta else None,
        "scheduler_sync_error": str(scheduler_meta.get("policy_sync_error") or "") if scheduler_meta else "",
        "worker_alive": worker_hb_alive,
        "scheduler_alive": scheduler_hb_alive,
    }

    return {
        "snapshot_generated_at": now.isoformat(),
        "roles_freshness": roles_freshness,
        "missing_roles": missing_roles,
        "policy_sync": policy_sync,
        "sources_health": merged_sources,
        "image_hosts": rate_circuit_manager.snapshot_image_host_stats(),
        "usage_buffer": usage_buffer.stats(),
        "queue": eff_q,
        "scheduler": eff_sched,
        "adjudication_healing": adjudication_healing,
    }

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
import time
from typing import Any
import uuid

from sqlalchemy import and_, case, exists, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app import APP_VERSION
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import redact_sensitive_mapping, redact_sensitive_text, sanitize_exception_message
from app.core.queue import task_queue
from app.core.text_utils import today_cst
from app.core.usage_buffer import usage_buffer
from app.db.init_db import get_setting_value, set_setting_value
from app.db.models import (
    DailyHealingStats,
    IngestJob,
    IngestJobItem,
    Season,
    ServiceHeartbeat,
    SourceDailyUsage,
    SourceSnapshot,
    SystemSetting,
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
    t_tel_start = time.perf_counter()

    t_hb0 = time.perf_counter()
    hb_rows = list((await session.scalars(select(ServiceHeartbeat))).all())
    heartbeats_ms = round((time.perf_counter() - t_hb0) * 1000.0, 2)

    t_us0 = time.perf_counter()
    today_str = today_cst().isoformat()
    usage_rows = (
        await session.execute(
            select(
                SourceDailyUsage.source,
                func.sum(case((SourceDailyUsage.day_cst == today_str, SourceDailyUsage.request_count), else_=0)),
                func.sum(SourceDailyUsage.request_count),
            ).group_by(SourceDailyUsage.source)
        )
    ).all()
    today_usage = {str(src): int(cnt or 0) for src, cnt, _ in usage_rows}
    all_time_usage = {str(src): int(cnt or 0) for src, _, cnt in usage_rows}
    pending_today_usage = usage_buffer.get_pending_source_usage(today_str)
    for src, pcnt in pending_today_usage.items():
        today_usage[src] = today_usage.get(src, 0) + int(pcnt)
        all_time_usage[src] = all_time_usage.get(src, 0) + int(pcnt)

    setting_rows = list(
        (
            await session.scalars(
                select(SystemSetting).where(
                    SystemSetting.key.in_(
                        (
                            "sources_config_revision",
                            "sources_config",
                            "runtime_config",
                            "circuit_reset_signals",
                            "healing_net_metrics",
                            "emby_auto_sync_state",
                            "emby_staged_reeval_state",
                        )
                    )
                )
            )
        ).all()
    )
    settings_kv = {str(r.key): r.value for r in setting_rows}
    rev_cfg = settings_kv.get("sources_config_revision") or {}
    saved_sources_revision = int(rev_cfg.get("revision", 1)) if isinstance(rev_cfg, dict) else 1
    sources_cfg_db = settings_kv.get("sources_config") or {}
    sources_cfg_map = (sources_cfg_db.get("sources") or {}) if isinstance(sources_cfg_db, dict) else {}

    reset_cfg = settings_kv.get("circuit_reset_signals") or {}
    reset_signals = reset_cfg.get("signals") if isinstance(reset_cfg, dict) else {}
    if not isinstance(reset_signals, dict):
        reset_signals = {}
    usage_and_settings_ms = round((time.perf_counter() - t_us0) * 1000.0, 2)

    t_q0 = time.perf_counter()
    failure_kind = case(
        (IngestJobItem.status == "failed", IngestJobItem.error_category), else_=""
    ).label("failure_kind")
    # 单次扫描 IngestJobItem 同时聚合全局状态、失败分类及 system_enrich 自愈计数（消除二次全表扫描与 1 条额外 SQL）
    item_status_rows = (
        await session.execute(
            select(
                IngestJobItem.status,
                failure_kind,
                func.count(IngestJobItem.id),
                func.coalesce(func.sum(case((IngestJob.job_kind == "system_enrich", 1), else_=0)), 0),
            )
            .select_from(IngestJobItem)
            .outerjoin(IngestJob, IngestJob.id == IngestJobItem.job_id)
            .group_by(IngestJobItem.status, "failure_kind")
        )
    ).all()
    item_counts: dict[str, int] = {}
    failed_by_category: dict[str, int] = {}
    sys_heal_counts: dict[str, int] = {}
    for st, category, count, sys_cnt in item_status_rows:
        st_s = str(st)
        cnt_i = int(count or 0)
        item_counts[st_s] = item_counts.get(st_s, 0) + cnt_i
        if int(sys_cnt or 0) > 0:
            sys_heal_counts[st_s] = sys_heal_counts.get(st_s, 0) + int(sys_cnt or 0)
        if st_s == "failed":
            name = category or "unknown"
            failed_by_category[name] = failed_by_category.get(name, 0) + cnt_i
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
    queue_agg_ms = round((time.perf_counter() - t_q0) * 1000.0, 2)

    local_health = rate_circuit_manager.snapshot_status()
    local_rev, local_sync_err = rate_circuit_manager.get_applied_sources_revision()
    remote_snaps: list[tuple[str, str, bool, float, dict[str, Any]]] = []
    worker_hb_alive = False
    worker_meta: dict[str, Any] = {}
    worker_best_ts = -1.0
    scheduler_hb_alive = False
    scheduler_meta: dict[str, Any] = {}
    scheduler_best_ts = -1.0
    roles_freshness: dict[str, dict[str, Any]] = {}

    # 按 instance_id（或 service_key）去重，只保留每个实例最新心跳，防止重启残留旧行重复累加或覆盖存活状态
    dedup_hb_by_inst: dict[str, ServiceHeartbeat] = {}
    for row in hb_rows:
        inst_key = str(row.instance_id or row.service_key)
        prev_row = dedup_hb_by_inst.get(inst_key)
        if prev_row is None:
            dedup_hb_by_inst[inst_key] = row
            continue
        r_upd = row.updated_at.replace(tzinfo=timezone.utc) if row.updated_at.tzinfo is None else row.updated_at
        p_upd = prev_row.updated_at.replace(tzinfo=timezone.utc) if prev_row.updated_at.tzinfo is None else prev_row.updated_at
        if r_upd >= p_upd:
            dedup_hb_by_inst[inst_key] = row

    for row in dedup_hb_by_inst.values():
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
            "instance_id": row.instance_id,
            "alive": alive,
            "stale": age_sec > threshold,
            "age_seconds": age_sec,
            "status": "stale" if age_sec > threshold else row.status,
            "updated_at": upd.isoformat(),
            "applied_sources_revision": meta.get("applied_sources_revision"),
            "policy_sync_error": str(meta.get("policy_sync_error") or ""),
        }
        if row.role == "worker":
            if alive:
                worker_hb_alive = True
            if (alive and not worker_meta) or upd_epoch >= worker_best_ts:
                if alive or not worker_hb_alive:
                    worker_meta = meta
                    worker_best_ts = upd_epoch
        elif row.role == "scheduler":
            if alive:
                scheduler_hb_alive = True
            if (alive and not scheduler_meta) or upd_epoch >= scheduler_best_ts:
                if alive or not scheduler_hb_alive:
                    scheduler_meta = meta
                    scheduler_best_ts = upd_epoch

        # 仅排除本进程自身写入的精确 instance_id，绝不按裸 PID 误杀不同容器的同号进程（修复 E02）
        if row.instance_id in _OWN_INSTANCE_IDS:
            continue
        sh = meta.get("sources_health")
        if isinstance(sh, dict):
            remote_snaps.append((row.role, str(row.instance_id or row.service_key), alive, upd_epoch, sh))

    # v1.2.12 H1：独立 scheduler 进程也属于分进程模式，必须检测 worker 心跳离线（修复仅 api/candidate 填充 missing_roles 的漏口）
    app_role = settings.normalized_app_role
    split_mode = app_role in ("api", "candidate", "scheduler")
    local_q_running = bool(task_queue.status().get("running"))
    if app_role == "all":
        effective_worker_alive = bool(worker_hb_alive or local_q_running or settings.effective_enable_workers)
        effective_scheduler_alive = True
        if effective_worker_alive and "worker" not in roles_freshness:
            roles_freshness["worker"] = {
                "role": "worker",
                "instance_id": get_process_instance_id("all"),
                "alive": True,
                "stale": False,
                "age_seconds": 0,
                "status": "ok",
                "updated_at": now.isoformat(),
                "applied_sources_revision": local_rev,
                "policy_sync_error": local_sync_err,
                "in_process": True,
            }
    elif app_role == "scheduler":
        effective_worker_alive = bool(worker_hb_alive)
        effective_scheduler_alive = True
    elif app_role == "worker":
        effective_worker_alive = True
        effective_scheduler_alive = bool(scheduler_hb_alive)
    else:
        effective_worker_alive = bool(worker_hb_alive)
        effective_scheduler_alive = bool(scheduler_hb_alive)

    telemetry_incomplete = bool(split_mode and not effective_worker_alive)
    missing_roles: list[str] = []
    if split_mode:
        if not effective_worker_alive:
            missing_roles.append("worker")
        if not effective_scheduler_alive:
            missing_roles.append("scheduler")

    sampled_roles_set: set[str] = {settings.normalized_app_role}
    for r_role, _, r_alive, _, _ in remote_snaps:
        if r_alive:
            sampled_roles_set.add(r_role)
    sampled_roles = sorted(sampled_roles_set)

    policy_unsynced = bool(local_sync_err) or (local_rev != saved_sources_revision)
    if worker_hb_alive and worker_meta:
        w_rev = worker_meta.get("applied_sources_revision")
        if (w_rev is not None and int(w_rev) != saved_sources_revision) or bool(worker_meta.get("policy_sync_error")):
            policy_unsynced = True
    if scheduler_hb_alive and scheduler_meta:
        s_rev = scheduler_meta.get("applied_sources_revision")
        if (s_rev is not None and int(s_rev) != saved_sources_revision) or bool(scheduler_meta.get("policy_sync_error")):
            policy_unsynced = True

    def _parse_iso_epoch(val: Any) -> float:
        if not isinstance(val, str) or not val.strip():
            return 0.0
        try:
            dt_p = datetime.fromisoformat(val.strip())
            if dt_p.tzinfo is None:
                dt_p = dt_p.replace(tzinfo=timezone.utc)
            return dt_p.timestamp()
        except ValueError:
            return 0.0

    def _classify_source_error_category(err_text: str, risk_text: str) -> str:
        merged = f"{err_text} {risk_text}".lower()
        if not merged.strip():
            return "none"
        if "429" in merged or "rate" in merged or "频控" in merged:
            return "http_429"
        if "403" in merged or "418" in merged:
            return "http_403_418"
        if "风控" in merged or "sec.douban" in merged or "captcha" in merged or "challenge" in merged:
            return "risk_challenge"
        if "timeout" in merged or "超时" in merged:
            return "timeout"
        if "401" in merged or "auth" in merged or "鉴权" in merged:
            return "auth"
        return "upstream_error"

    merged_sources: dict[str, dict[str, Any]] = {}
    for src in allowed_sources:
        base = dict(local_health.get(src) or {})
        if not base:
            continue
        scfg = sources_cfg_map.get(src) if isinstance(sources_cfg_map.get(src), dict) else {}
        src_enabled = bool(scfg.get("enabled", True))
        if src == "tmdb":
            src_configured = bool(str(scfg.get("api_key") or "").strip())
        else:
            src_configured = True

        proc_req = int(base.get("total_requests") or 0)
        proc_fail = int(base.get("total_failures") or 0)
        queued_cnt = int(base.get("queued_count") or 0)
        admitted_cnt = int(base.get("admitted_count") or 0)
        sent_cnt = int(base.get("sent_count") or 0)
        completed_cnt = int(base.get("completed_count") or 0)
        rejected_cnt = int(base.get("rejected_count") or 0)
        cancelled_before_send_cnt = int(base.get("cancelled_before_send_count") or 0)
        cancelled_in_flight_cnt = int(base.get("cancelled_in_flight_count") or 0)
        consec_fail = int(base.get("consecutive_failures") or 0)
        cooldown_trig = int(base.get("cooldown_triggers") or 0)
        blocked_skips = int(base.get("blocked_skips") or 0)
        search_ramp_deferred = int(base.get("search_ramp_deferred_count") or 0)
        search_ramp_active = bool(base.get("search_ramp_active"))
        search_ramp_rem = int(base.get("search_ramp_remaining_seconds") or 0)
        ramp_mult = float(base.get("ramp_rate_multiplier") or 1.0)
        op_consecutive_429: dict[str, int] = {
            str(ok): int(ov or 0) for ok, ov in (base.get("op_consecutive_429") or {}).items() if int(ov or 0) > 0
        }
        op_retry_after_sources: dict[str, dict[str, int]] = {
            str(ok): {str(sk): int(sv or 0) for sk, sv in (ov or {}).items()}
            for ok, ov in (base.get("op_retry_after_sources") or {}).items()
            if isinstance(ov, dict)
        }
        http_403_418 = int(base.get("http_403_418_count") or 0)
        risk_blocks = int(base.get("risk_block_count") or 0)
        http_429 = int(base.get("http_429_count") or 0)
        timeout_cnt = int(base.get("timeout_count") or 0)
        http_400_item_iso = int(base.get("http_400_item_isolated_count") or 0)
        http_400_op_paused = int(base.get("http_400_op_paused_count") or 0)
        iso_active = int(base.get("isolated_items_active") or 0)
        error_class_counts: dict[str, int] = {
            str(ek): int(ev or 0) for ek, ev in (base.get("error_class_counts") or {}).items()
        }
        op_429_5m: dict[str, int] = {
            str(ok): int(ov or 0) for ok, ov in (base.get("op_429_5m") or {}).items()
        }
        op_cooldown_sec_sum: dict[str, float] = {
            str(ok): float(ov or 0.0) for ok, ov in (base.get("op_cooldown_seconds_sum") or {}).items()
        }
        op_timeout_degraded: dict[str, bool] = {
            str(ok): bool(ov) for ok, ov in (base.get("op_timeout_degraded") or {}).items() if ov
        }
        manual_opt_overrides = int(base.get("manual_optional_override_count") or 0)
        conn_recoveries = int(base.get("connectivity_recoveries") or 0)
        biz_recoveries = int(base.get("business_recoveries") or 0)
        pending_biz_op = str(base.get("pending_business_recovery_op") or "")
        redirect_hops = int(base.get("redirect_hops_count") or 0)
        retries_cnt = int(base.get("retries_count") or 0)
        shared_pub_ok = int(base.get("shared_publish_ok_count") or 0)
        shared_pub_fail = int(base.get("shared_publish_fail_count") or 0)
        local_role_name = settings.normalized_app_role
        local_st_raw = str(base.get("status") or "closed")
        local_retry_after_raw = int(base.get("retry_after_seconds") or 0)
        local_cd_ep = _parse_iso_epoch(base.get("cooldown_until"))
        if local_st_raw == "open" and local_retry_after_raw > 0 and local_cd_ep <= 0:
            local_cd_ep = now_epoch + local_retry_after_raw
        local_sent_total = int(base.get("sent_count") or 0) + int(base.get("total_requests") or 0)
        local_is_sender = (local_role_name in ("worker", "all")) or (local_sent_total > 0)

        any_active_open = local_st_raw == "open" and local_cd_ep > now_epoch
        max_cooldown_until_epoch = local_cd_ep if any_active_open else 0.0
        retry_after = local_retry_after_raw if any_active_open else 0
        alive_sender_seen = local_is_sender
        alive_sender_half_open = bool(local_is_sender and (not any_active_open) and local_st_raw in ("open", "half_open"))
        alive_nonsender_half_open = bool((not local_is_sender) and (not any_active_open) and local_st_raw in ("open", "half_open"))
        status = "open" if any_active_open else ("half_open" if (alive_sender_half_open or alive_nonsender_half_open) else "closed")

        merged_op_cooldown_epochs: dict[str, float] = {}
        for op_k, op_iso in (base.get("operation_cooldowns") or {}).items():
            op_ep = _parse_iso_epoch(op_iso)
            if op_ep > now_epoch:
                merged_op_cooldown_epochs[str(op_k)] = op_ep

        merged_op_stats: dict[str, dict[str, int]] = {}
        for op_k, op_dict in (base.get("operation_stats") or {}).items():
            if isinstance(op_dict, dict):
                merged_op_stats[str(op_k)] = {str(mk): int(mv or 0) for mk, mv in op_dict.items()}

        coord_degraded = bool(base.get("coordination_degraded"))
        last_err = redact_sensitive_text(str(base.get("last_error") or ""))[:240]
        last_risk_err = redact_sensitive_text(str(base.get("last_risk_error") or ""))[:240]
        last_risk_at = base.get("last_risk_at")
        last_known_status = status
        last_known_at: str | None = now.isoformat() if not split_mode else None
        reset_unsynced_roles: list[str] = []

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

        # 按 worker -> scheduler 优先级合并跨实例指标（每个实例已去重）
        for role_name, _inst_id, is_alive, hb_epoch, sh_map in sorted(
            remote_snaps,
            key=lambda x: 0 if x[0] == "worker" else 1,
        ):
            r_item = sh_map.get(src)
            if not isinstance(r_item, dict):
                continue
            hb_iso = datetime.fromtimestamp(hb_epoch, tz=timezone.utc).isoformat()
            if role_name == "worker" or last_known_at is None:
                last_known_status = str(r_item.get("status") or last_known_status)
                last_known_at = hb_iso

            if is_alive:
                proc_req += int(r_item.get("total_requests") or 0)
                proc_fail += int(r_item.get("total_failures") or 0)
                queued_cnt += int(r_item.get("queued_count") or 0)
                admitted_cnt += int(r_item.get("admitted_count") or 0)
                sent_cnt += int(r_item.get("sent_count") or 0)
                completed_cnt += int(r_item.get("completed_count") or 0)
                rejected_cnt += int(r_item.get("rejected_count") or 0)
                cancelled_before_send_cnt += int(r_item.get("cancelled_before_send_count") or 0)
                cancelled_in_flight_cnt += int(r_item.get("cancelled_in_flight_count") or 0)
                cooldown_trig += int(r_item.get("cooldown_triggers") or 0)
                blocked_skips += int(r_item.get("blocked_skips") or 0)
                search_ramp_deferred += int(r_item.get("search_ramp_deferred_count") or 0)
                if r_item.get("search_ramp_active"):
                    search_ramp_active = True
                    search_ramp_rem = max(search_ramp_rem, int(r_item.get("search_ramp_remaining_seconds") or 0))
                if r_item.get("ramp_rate_multiplier") is not None:
                    ramp_mult = min(ramp_mult, float(r_item.get("ramp_rate_multiplier") or 1.0))
                for ok, ov in (r_item.get("op_consecutive_429") or {}).items():
                    if int(ov or 0) > 0:
                        op_consecutive_429[str(ok)] = max(op_consecutive_429.get(str(ok), 0), int(ov or 0))
                for ok, ov in (r_item.get("op_retry_after_sources") or {}).items():
                    if isinstance(ov, dict):
                        tgt_ras = op_retry_after_sources.setdefault(str(ok), {})
                        for sk, sv in ov.items():
                            tgt_ras[str(sk)] = tgt_ras.get(str(sk), 0) + int(sv or 0)
                http_403_418 += int(r_item.get("http_403_418_count") or 0)
                risk_blocks += int(r_item.get("risk_block_count") or 0)
                http_429 += int(r_item.get("http_429_count") or 0)
                timeout_cnt += int(r_item.get("timeout_count") or 0)
                http_400_item_iso += int(r_item.get("http_400_item_isolated_count") or 0)
                http_400_op_paused += int(r_item.get("http_400_op_paused_count") or 0)
                iso_active += int(r_item.get("isolated_items_active") or 0)
                for ek, ev in (r_item.get("error_class_counts") or {}).items():
                    error_class_counts[str(ek)] = error_class_counts.get(str(ek), 0) + int(ev or 0)
                for ok, ov in (r_item.get("op_429_5m") or {}).items():
                    op_429_5m[str(ok)] = op_429_5m.get(str(ok), 0) + int(ov or 0)
                for ok, ov in (r_item.get("op_cooldown_seconds_sum") or {}).items():
                    op_cooldown_sec_sum[str(ok)] = round(op_cooldown_sec_sum.get(str(ok), 0.0) + float(ov or 0.0), 1)
                for ok, ov in (r_item.get("op_timeout_degraded") or {}).items():
                    if ov:
                        op_timeout_degraded[str(ok)] = True
                manual_opt_overrides += int(r_item.get("manual_optional_override_count") or 0)
                conn_recoveries += int(r_item.get("connectivity_recoveries") or 0)
                biz_recoveries += int(r_item.get("business_recoveries") or 0)
                if r_item.get("pending_business_recovery_op") and not pending_biz_op:
                    pending_biz_op = str(r_item.get("pending_business_recovery_op") or "")
                redirect_hops += int(r_item.get("redirect_hops_count") or 0)
                retries_cnt += int(r_item.get("retries_count") or 0)
                shared_pub_ok += int(r_item.get("shared_publish_ok_count") or 0)
                shared_pub_fail += int(r_item.get("shared_publish_fail_count") or 0)
                coord_degraded = coord_degraded or bool(r_item.get("coordination_degraded"))
                for ck, cv in (r_item.get("channel_stats") or {}).items():
                    channel_stats[str(ck)] = channel_stats.get(str(ck), 0) + int(cv or 0)
                for op_k, op_dict in (r_item.get("operation_stats") or {}).items():
                    if isinstance(op_dict, dict):
                        tgt = merged_op_stats.setdefault(str(op_k), {})
                        for mk, mv in op_dict.items():
                            tgt[str(mk)] = tgt.get(str(mk), 0) + int(mv or 0)

                sent_1m += int(r_item.get("sent_1m") or 0)
                sent_5m += int(r_item.get("sent_5m") or 0)
                completed_5m += int(r_item.get("completed_5m") or 0)
                errors_5m += int(r_item.get("errors_5m") or 0)
                latency_sum_5m += float(r_item.get("latency_sum_5m") or 0.0)
                if r_item.get("p50_latency_ms_5m") is not None:
                    p50_candidates.append(float(r_item["p50_latency_ms_5m"]))
                if r_item.get("p95_latency_ms_5m") is not None:
                    p95_candidates.append(float(r_item["p95_latency_ms_5m"]))

            r_risk_err = redact_sensitive_text(str(r_item.get("last_risk_error") or "").strip())[:240]
            r_risk_at = r_item.get("last_risk_at")
            if r_risk_err:
                if not last_risk_at or (r_risk_at and str(r_risk_at) >= str(last_risk_at)):
                    last_risk_err = r_risk_err
                    last_risk_at = r_risk_at

            was_reset_after_hb = reset_ts > 0 and hb_epoch < reset_ts and (now_epoch - reset_ts) < 120
            if was_reset_after_hb:
                if is_alive and (
                    str(r_item.get("status") or "closed") != "closed"
                    or bool(r_item.get("operation_cooldowns"))
                    or bool(r_item.get("last_error"))
                ):
                    reset_unsynced_roles.append(role_name)
                continue

            if is_alive:
                consec_fail = max(consec_fail, int(r_item.get("consecutive_failures") or 0))
            r_err = redact_sensitive_text(str(r_item.get("last_error") or "").strip())[:240]
            if r_err and (role_name == "worker" or not last_err):
                last_err = r_err

            # 合并操作级冷却（取相同来源与操作的最晚有效截止，绝不把单操作 429 扩大成整源 open）
            for op_k, op_iso in (r_item.get("operation_cooldowns") or {}).items():
                op_ep = _parse_iso_epoch(op_iso)
                if op_ep > now_epoch:
                    prev_op_ep = merged_op_cooldown_epochs.get(str(op_k), 0.0)
                    if op_ep > prev_op_ep:
                        merged_op_cooldown_epochs[str(op_k)] = op_ep

            r_st = str(r_item.get("status") or "closed")
            r_cd_epoch = _parse_iso_epoch(r_item.get("cooldown_until"))
            r_rem_raw = int(r_item.get("retry_after_seconds") or 0)
            if r_cd_epoch <= 0 and r_st == "open" and r_rem_raw > 0:
                r_cd_epoch = hb_epoch + r_rem_raw
            r_sent_total = int(r_item.get("sent_count") or 0) + int(r_item.get("total_requests") or 0)
            r_is_sender = (role_name in ("worker", "all")) or (r_sent_total > 0)

            # v1.2.16 P0-1：四态严谨合并：
            # 1) 任一角色存在未过期 open 保护 -> 整源 open；
            # 2) 任一存活发包角色处于 half_open/过期 open -> 整源 half_open；
            # 3) 存活发包角色均已验证 closed -> 零发包角色（scheduler/api）的过期本地 half_open 不得覆盖为 half_open；
            # 4) 无存活发包角色时若非发包角色仍报 half_open/过期 open -> fail-closed 维持 half_open。
            if r_st == "open" and r_cd_epoch > now_epoch:
                any_active_open = True
                max_cooldown_until_epoch = max(max_cooldown_until_epoch, r_cd_epoch)
            elif is_alive:
                if r_is_sender:
                    alive_sender_seen = True
                    if r_st in ("open", "half_open"):
                        alive_sender_half_open = True
                elif r_st in ("open", "half_open"):
                    alive_nonsender_half_open = True

        if any_active_open:
            status = "open"
        elif alive_sender_half_open:
            status = "half_open"
        elif alive_sender_seen:
            status = "closed"
        elif alive_nonsender_half_open:
            status = "half_open"
        else:
            status = "closed"

        if status == "open":
            if max_cooldown_until_epoch > now_epoch:
                rem_sec = max(1, int((max_cooldown_until_epoch - now_epoch) + 0.999))
                retry_after = max(retry_after, rem_sec)
                cooldown_until_out: str | None = datetime.fromtimestamp(max_cooldown_until_epoch, tz=timezone.utc).isoformat()
            elif retry_after > 0:
                cooldown_until_out = datetime.fromtimestamp(now_epoch + retry_after, tz=timezone.utc).isoformat()
            else:
                status = "half_open"
                retry_after = 0
                cooldown_until_out = None
        else:
            retry_after = 0
            cooldown_until_out = None

        merged_op_cooldowns = {
            op_k: datetime.fromtimestamp(op_ep, tz=timezone.utc).isoformat()
            for op_k, op_ep in sorted(merged_op_cooldown_epochs.items())
            if op_ep > now_epoch
        }

        op_sent_sum = sum(int(d.get("sent") or 0) for d in merged_op_stats.values() if isinstance(d, dict))
        op_valid_ok_sum = sum(int(d.get("valid_ok") or 0) for d in merged_op_stats.values() if isinstance(d, dict))
        op_http_404_sum = sum(int(d.get("http_404") or 0) for d in merged_op_stats.values() if isinstance(d, dict))
        op_semantic_fail_sum = sum(int(d.get("semantic_fail") or 0) for d in merged_op_stats.values() if isinstance(d, dict))
        op_cancel_before_sum = sum(int(d.get("cancelled_before_send") or 0) for d in merged_op_stats.values() if isinstance(d, dict))
        op_comp_sum = sum(
            int(d.get("ok") or 0) + int(d.get("fail") or 0)
            for d in merged_op_stats.values()
            if isinstance(d, dict)
        )
        op_token_wait_sum = sum(int(d.get("token_wait_ms_sum") or 0) for d in merged_op_stats.values() if isinstance(d, dict))
        op_latency_sum = sum(int(d.get("latency_ms_sum") or 0) for d in merged_op_stats.values() if isinstance(d, dict))
        token_wait_avg_ms = (
            round(op_token_wait_sum / op_sent_sum, 1)
            if (not telemetry_incomplete and op_sent_sum > 0)
            else None
        )
        net_latency_avg_ms = (
            round(op_latency_sum / op_comp_sum, 1)
            if (not telemetry_incomplete and op_comp_sum > 0)
            else None
        )
        eff_sent_count = max(sent_cnt, op_sent_sum, proc_req)
        total_req = max(proc_req, all_time_usage.get(src, 0))
        today_req = max(today_usage.get(src, 0), proc_req if all_time_usage.get(src, 0) == 0 else 0)
        avg_lat = round(latency_sum_5m / completed_5m, 1) if completed_5m > 0 else None
        p50_lat = round(max(p50_candidates), 1) if p50_candidates else None
        p95_lat = round(max(p95_candidates), 1) if p95_candidates else None
        base.update(
            {
                "enabled": src_enabled,
                "configured": src_configured,
                "status": status,
                "last_known_status": last_known_status,
                "last_known_at": last_known_at,
                "sampled_roles": sampled_roles,
                "policy_unsynced": policy_unsynced,
                "coordination_degraded": coord_degraded,
                "reset_pending_roles": sorted(set(reset_unsynced_roles)),
                "consecutive_failures": consec_fail,
                "queued_count": queued_cnt,
                "admitted_count": admitted_cnt,
                "sent_count": eff_sent_count,
                "completed_count": completed_cnt,
                "valid_ok_count": op_valid_ok_sum,
                "http_404_count": op_http_404_sum,
                "semantic_fail_count": op_semantic_fail_sum,
                "cancelled_before_send_count": max(cancelled_before_send_cnt, op_cancel_before_sum),
                "cancelled_in_flight_count": cancelled_in_flight_cnt,
                "rejected_count": rejected_cnt,
                "total_requests": total_req,
                "today_requests": today_req,
                "total_failures": proc_fail,
                "cooldown_triggers": cooldown_trig,
                "blocked_skips": blocked_skips,
                "search_ramp_active": search_ramp_active,
                "search_ramp_remaining_seconds": search_ramp_rem if search_ramp_active else 0,
                "search_ramp_deferred_count": search_ramp_deferred,
                "ramp_rate_multiplier": ramp_mult,
                "op_consecutive_429": op_consecutive_429,
                "op_retry_after_sources": op_retry_after_sources,
                "http_403_418_count": http_403_418,
                "risk_block_count": risk_blocks,
                "http_429_count": http_429,
                "timeout_count": timeout_cnt,
                "http_400_item_isolated_count": http_400_item_iso,
                "http_400_op_paused_count": http_400_op_paused,
                "isolated_items_active": iso_active,
                "error_class_counts": error_class_counts,
                "op_429_5m": op_429_5m,
                "op_cooldown_seconds_sum": op_cooldown_sec_sum,
                "op_timeout_degraded": op_timeout_degraded,
                "manual_optional_override_count": manual_opt_overrides,
                "connectivity_recoveries": conn_recoveries,
                "business_recoveries": biz_recoveries,
                "pending_business_recovery_op": pending_biz_op,
                "token_wait_ms_per_sent": token_wait_avg_ms,
                "network_latency_ms_per_completed": net_latency_avg_ms,
                "redirect_hops_count": redirect_hops,
                "retries_count": retries_cnt,
                "shared_publish_ok_count": shared_pub_ok,
                "shared_publish_fail_count": shared_pub_fail,
                "last_risk_error": last_risk_err,
                "last_risk_at": last_risk_at,
                "error_category": _classify_source_error_category(last_err, last_risk_err),
                "channel_stats": channel_stats,
                "operation_stats": merged_op_stats,
                "operation_cooldowns": merged_op_cooldowns,
                "retry_after_seconds": retry_after,
                "cooldown_until": cooldown_until_out,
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
    eff_q["persisted_counts"] = item_counts
    eff_q["failed_by_category"] = failed_by_category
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

    # v1.2.15 P1-B：用 3 张按 needs_recheck=True 预过滤的平铺 GROUP BY work_id 聚合子查询 + LEFT OUTER JOIN
    # 彻底替代原 8 个按行关联 EXISTS（尤其是嵌套双层 EXISTS），保持恒定 1 条 SQL 并拆分“证据完整 / 历史无快照待验证”：
    t_rd0 = time.perf_counter()
    w_rc_gap = aliased(Work)
    w_rc_snap = aliased(Work)
    w_rc_season = aliased(Work)

    gap_sub_has_parent = exists(
        select(1).where(
            SourceSnapshot.work_id == WorkRecheckGap.work_id,
            SourceSnapshot.source == WorkRecheckGap.source,
            SourceSnapshot.season_number.in_((-1, WorkRecheckGap.season_number)),
        )
    )
    readiness_gap_agg = (
        select(
            WorkRecheckGap.work_id.label("work_id"),
            func.max(
                case(
                    (and_(WorkRecheckGap.status == "open", WorkRecheckGap.resource_kind == "subresources"), 1),
                    else_=0,
                )
            ).label("has_open_opt"),
            func.max(case((WorkRecheckGap.status == "paused", 1), else_=0)).label("has_paused"),
            func.max(case((WorkRecheckGap.resource_kind != "subresources", 1), else_=0)).label("has_non_opt"),
            func.max(
                case(
                    (
                        and_(
                            WorkRecheckGap.status == "open",
                            WorkRecheckGap.resource_kind == "subresources",
                            ~gap_sub_has_parent,
                        ),
                        1,
                    ),
                    else_=0,
                )
            ).label("missing_opt_parent"),
        )
        .join(w_rc_gap, w_rc_gap.id == WorkRecheckGap.work_id)
        .where(
            w_rc_gap.is_demo.is_(False),
            w_rc_gap.needs_recheck.is_(True),
            WorkRecheckGap.status.in_(("open", "paused")),
        )
        .group_by(WorkRecheckGap.work_id)
        .subquery("readiness_gap_agg")
    )
    readiness_snap_agg = (
        select(
            SourceSnapshot.work_id.label("work_id"),
            func.count(SourceSnapshot.id).label("snap_cnt"),
            func.max(
                case(
                    (and_(SourceSnapshot.source == "tmdb", SourceSnapshot.season_number == -1), 1),
                    else_=0,
                )
            ).label("has_tmdb_subj"),
        )
        .join(w_rc_snap, w_rc_snap.id == SourceSnapshot.work_id)
        .where(w_rc_snap.is_demo.is_(False), w_rc_snap.needs_recheck.is_(True))
        .group_by(SourceSnapshot.work_id)
        .subquery("readiness_snap_agg")
    )
    readiness_season_agg = (
        select(
            Season.work_id.label("work_id"),
            func.max(
                case(
                    (
                        and_(
                            Season.season_number >= 1,
                            ~func.coalesce(Season.field_locks["total_episodes"].as_boolean(), False),
                            Season.adjudication_source.in_(
                                ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound")
                            ),
                        ),
                        1,
                    ),
                    else_=0,
                )
            ).label("has_dispute"),
            func.max(
                case(
                    (and_(Season.season_number >= 1, func.coalesce(Season.total_episodes, 0) >= 1), 1),
                    else_=0,
                )
            ).label("has_regular_ep_season"),
        )
        .join(w_rc_season, w_rc_season.id == Season.work_id)
        .where(w_rc_season.is_demo.is_(False), w_rc_season.needs_recheck.is_(True), Season.season_number >= 1)
        .group_by(Season.work_id)
        .subquery("readiness_season_agg")
    )

    has_open_optional_gap_expr = func.coalesce(readiness_gap_agg.c.has_open_opt, 0) == 1
    has_paused_gap_expr = func.coalesce(readiness_gap_agg.c.has_paused, 0) == 1
    has_non_optional_gap_expr = func.coalesce(readiness_gap_agg.c.has_non_opt, 0) == 1
    missing_subresource_parent_snap_expr = func.coalesce(readiness_gap_agg.c.missing_opt_parent, 0) == 1
    has_season_dispute_expr = func.coalesce(readiness_season_agg.c.has_dispute, 0) == 1
    has_any_snapshot_expr = func.coalesce(readiness_snap_agg.c.snap_cnt, 0) > 0
    has_tmdb_subject_snap_expr = func.coalesce(readiness_snap_agg.c.has_tmdb_subj, 0) == 1
    has_required_tv_season_expr = or_(
        Work.media_type != "tv",
        Work.work_status == "upcoming",
        func.coalesce(readiness_season_agg.c.has_regular_ep_season, 0) == 1,
    )
    verified_subject_and_seasons_expr = and_(
        has_tmdb_subject_snap_expr,
        ~missing_subresource_parent_snap_expr,
        has_required_tv_season_expr,
    )
    is_strict_complete_expr = and_(Work.sync_status == "ready", Work.needs_recheck.is_(False))
    is_optional_only_base_expr = and_(
        Work.sync_status.in_(("ready", "partial")),
        Work.needs_recheck.is_(True),
        Work.tmdb_id > 0,
        Work.title.is_not(None),
        Work.title != "",
        has_open_optional_gap_expr,
        ~has_non_optional_gap_expr,
        ~has_paused_gap_expr,
        ~has_season_dispute_expr,
    )
    is_optional_only_verified_expr = and_(is_optional_only_base_expr, verified_subject_and_seasons_expr)
    is_optional_only_legacy_expr = and_(
        is_optional_only_base_expr,
        ~verified_subject_and_seasons_expr,
        Work.sync_status == "ready",
        ~has_any_snapshot_expr,
    )
    is_optional_only_expr = or_(is_optional_only_verified_expr, is_optional_only_legacy_expr)
    is_core_ready_expr = or_(is_strict_complete_expr, is_optional_only_expr)

    cat_rows = (
        await session.execute(
            select(
                Work.category_group,
                func.count(Work.id),
                func.count(case((is_strict_complete_expr, 1))),
                func.count(case((Work.needs_recheck.is_(True), 1))),
                func.count(case((is_core_ready_expr, 1))),
                func.count(case((is_optional_only_expr, 1))),
                func.count(case((is_optional_only_verified_expr, 1))),
                func.count(case((is_optional_only_legacy_expr, 1))),
            )
            .select_from(Work)
            .outerjoin(readiness_gap_agg, readiness_gap_agg.c.work_id == Work.id)
            .outerjoin(readiness_snap_agg, readiness_snap_agg.c.work_id == Work.id)
            .outerjoin(readiness_season_agg, readiness_season_agg.c.work_id == Work.id)
            .where(Work.is_demo.is_(False))
            .group_by(Work.category_group)
        )
    ).all()
    readiness_ms = round((time.perf_counter() - t_rd0) * 1000.0, 2)
    work_readiness_dual: dict[str, dict[str, int]] = {
        c_key: {
            "total": 0,
            "complete": 0,
            "recheck": 0,
            "other": 0,
            "core_ready": 0,
            "optional_only": 0,
            "optional_only_verified": 0,
            "optional_only_legacy_unverified": 0,
        }
        for c_key in ("tv", "movie", "anime", "all")
    }
    for c_grp, c_tot, c_comp, c_rec, c_core, c_opt, c_opt_v, c_opt_leg in cat_rows:
        ck = str(c_grp or "").strip().lower()
        row_d = {
            "total": int(c_tot or 0),
            "complete": int(c_comp or 0),
            "recheck": int(c_rec or 0),
            "other": max(0, int(c_tot or 0) - int(c_comp or 0) - int(c_rec or 0)),
            "core_ready": int(c_core or 0),
            "optional_only": int(c_opt or 0),
            "optional_only_verified": int(c_opt_v or 0),
            "optional_only_legacy_unverified": int(c_opt_leg or 0),
        }
        if ck in work_readiness_dual:
            work_readiness_dual[ck] = row_d
        for sum_k in (
            "total",
            "complete",
            "recheck",
            "other",
            "core_ready",
            "optional_only",
            "optional_only_verified",
            "optional_only_legacy_unverified",
        ):
            work_readiness_dual["all"][sum_k] += row_d[sum_k]
    tv_dual = work_readiness_dual["tv"]
    tv_progress = {
        "total": tv_dual["total"],
        "complete": tv_dual["complete"],
        "recheck": tv_dual["recheck"],
        "other": tv_dual["other"],
    }

    t_sea0 = time.perf_counter()

    # 先在数据库投影正片季的结论，避免每次刷新传输整库的锁、证据和日期。
    locked = func.coalesce(Season.field_locks["total_episodes"].as_boolean(), False)
    seasons = (
        select(
            Season.work_id,
            case((locked, "locked"), else_=Season.adjudication_source).label("kind"),
            case(
                (or_(Work.needs_recheck.is_(False), Work.next_check_at.is_(None)), "unscheduled"),
                (Work.next_check_at <= now, "due"),
                else_="future",
            ).label("plan"),
        )
        .join(Work, Work.id == Season.work_id)
        .where(Work.is_demo.is_(False), Season.season_number >= 1)
        .subquery()
    )
    kind = seasons.c.kind
    dispute = kind.in_(("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound"))

    def count_if(condition):
        return func.count(case((condition, 1)))

    season_stats = (
        await session.execute(
            select(
                func.count().label("total"),
                count_if(kind == "locked").label("locked"),
                count_if(kind == "tmdb_douban_consensus").label("dual"),
                count_if(kind == "mediaflow_pt_verified").label("verified"),
                count_if(kind.startswith("single_", autoescape=True)).label("single"),
                count_if(kind == "mediaflow_pt_tentative_lower_bound").label("tentative"),
                count_if(kind == "auto_priority_recheck").label("fallback"),
                count_if(and_(dispute, seasons.c.plan == "due")).label("due"),
                count_if(and_(dispute, seasons.c.plan == "future")).label("future"),
                count_if(and_(dispute, seasons.c.plan == "unscheduled")).label("unscheduled"),
                func.count(func.distinct(case((dispute, seasons.c.work_id)))).label("works"),
            )
        )
    ).one()
    pending_season_progress = {
        k: season_stats._mapping[k] for k in ("tentative", "fallback", "due", "future", "unscheduled", "works")
    }
    pending_recheck_seasons = season_stats.tentative + season_stats.fallback
    unknown_adjudication_seasons = (
        season_stats.total - season_stats.locked - season_stats.dual
        - season_stats.verified - season_stats.single - pending_recheck_seasons
    )
    seasons_ms = round((time.perf_counter() - t_sea0) * 1000.0, 2)

    t_rc0 = time.perf_counter()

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

    is_due_now_expr = and_(Work.next_check_at.is_not(None), Work.next_check_at <= now)
    planned_due_expr = and_(
        func.coalesce(Work.first_due_at, Work.next_check_at).is_not(None),
        func.coalesce(Work.first_due_at, Work.next_check_at) <= now,
    )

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
                func.coalesce(func.sum(case((is_due_now_expr, 1), else_=0)), 0).label("due_works_total"),
                # 4.3 节：按时间已到期 × 运行状态精确交集（保证 due_and_running + due_and_queued + due_and_backoff + due_and_unassigned == due_recheck_works 恒等）
                func.coalesce(func.sum(case((and_(is_due_now_expr, is_running_expr), 1), else_=0)), 0).label("due_and_running"),
                func.coalesce(func.sum(case((and_(is_due_now_expr, is_queued_expr), 1), else_=0)), 0).label("due_and_queued"),
                func.coalesce(func.sum(case((and_(is_due_now_expr, is_backoff_expr), 1), else_=0)), 0).label("due_and_backoff"),
                func.coalesce(func.sum(case((and_(is_due_now_expr, no_active_item_expr), 1), else_=0)), 0).label("due_and_unassigned"),
                # 4.2 / 5.3 节 + v1.2.14 P1-4：按原始计划时间已到期（first_due_at）× 当前排期（next_check_at）精确交集
                func.coalesce(func.sum(case((planned_due_expr, 1), else_=0)), 0).label("planned_due_works"),
                func.coalesce(func.sum(case((Work.first_due_at.is_not(None), 1), else_=0)), 0).label("has_first_due_cnt"),
                func.coalesce(func.sum(case((and_(planned_due_expr, is_due_now_expr), 1), else_=0)), 0).label("plan_due_cur_due"),
                func.coalesce(
                    func.sum(case((and_(planned_due_expr, Work.next_check_at.is_not(None), Work.next_check_at > now), 1), else_=0)),
                    0,
                ).label("plan_due_cur_future"),
                func.coalesce(
                    func.sum(case((and_(planned_due_expr, Work.next_check_at.is_(None)), 1), else_=0)),
                    0,
                ).label("plan_due_cur_unscheduled"),
                func.coalesce(
                    func.sum(case((and_(~planned_due_expr, Work.next_check_at.is_not(None), Work.next_check_at > now), 1), else_=0)),
                    0,
                ).label("plan_future_cur_future"),
                func.min(case((is_due_now_expr, Work.next_check_at), else_=None)).label(
                    "oldest_overdue_dt"
                ),
                func.min(case((and_(Work.first_due_at.is_not(None), Work.first_due_at <= now), Work.first_due_at), else_=None)).label(
                    "planned_oldest_overdue_dt"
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
    has_first_due_baseline = int(recheck_agg_row.has_first_due_cnt or 0) > 0
    planned_due_works = int(recheck_agg_row.planned_due_works or 0)
    recheck_due_intersection = {
        "running": int(recheck_agg_row.due_and_running or 0),
        "queued": int(recheck_agg_row.due_and_queued or 0),
        "backoff": int(recheck_agg_row.due_and_backoff or 0),
        "unassigned": int(recheck_agg_row.due_and_unassigned or 0),
    }
    first_due_plan_matrix = {
        "planned_due_and_current_due": int(recheck_agg_row.plan_due_cur_due or 0),
        "planned_due_and_current_future": int(recheck_agg_row.plan_due_cur_future or 0),
        "planned_due_and_unscheduled": int(recheck_agg_row.plan_due_cur_unscheduled or 0),
        "planned_future_and_current_future": int(recheck_agg_row.plan_future_cur_future or 0),
    }
    sched_lane_recheck = ((eff_sched.get("patrol_lane_stats") or {}).get("recheck") or {}) if isinstance(eff_sched.get("patrol_lane_stats"), dict) else {}
    pre_dispatch_runnable_candidates = (
        int(sched_lane_recheck["pre_dispatch_candidates"])
        if isinstance(sched_lane_recheck.get("pre_dispatch_candidates"), int)
        else (
            int(sched_lane_recheck["candidates"])
            if isinstance(sched_lane_recheck.get("candidates"), int)
            else None
        )
    )
    runnable_scan_exhaustive = (
        bool(sched_lane_recheck["scan_exhaustive"])
        if isinstance(sched_lane_recheck.get("scan_exhaustive"), bool)
        else None
    )
    runnable_scan_time = str(sched_lane_recheck.get("scan_time") or "") or None
    sched_post_unassigned = (
        int(sched_lane_recheck["runnable_unassigned"])
        if isinstance(sched_lane_recheck.get("runnable_unassigned"), int)
        else None
    )
    # v1.2.15 P0-D：同一时刻、同一作品键集合输出派发后可运行数，严禁把派发前候选叠加到派发后 queued 上造成越界！
    # - 若当前未分配到期数为 0，则可运行未派必为 0、可运行总数 = running + queued（恒 <= due_recheck_works）；
    # - 否则仅当调度器提供派发后完整扫描结果且不超出当前未分配到期数时输出精确值；否则标为未知 None，绝不截断掩盖。
    if recheck_due_intersection["unassigned"] == 0:
        runnable_unassigned_works: int | None = 0
        runnable_now_works: int | None = recheck_due_intersection["running"] + recheck_due_intersection["queued"]
    elif (
        runnable_scan_exhaustive is True
        and sched_post_unassigned is not None
        and 0 <= sched_post_unassigned <= recheck_due_intersection["unassigned"]
    ):
        runnable_unassigned_works = sched_post_unassigned
        runnable_now_works = recheck_due_intersection["running"] + recheck_due_intersection["queued"] + sched_post_unassigned
    else:
        runnable_unassigned_works = None
        runnable_now_works = None

    oldest_overdue_dt = recheck_agg_row.oldest_overdue_dt
    if oldest_overdue_dt is not None and oldest_overdue_dt.tzinfo is None:
        oldest_overdue_dt = oldest_overdue_dt.replace(tzinfo=timezone.utc)
    planned_oldest_overdue_dt = recheck_agg_row.planned_oldest_overdue_dt
    if planned_oldest_overdue_dt is not None and planned_oldest_overdue_dt.tzinfo is None:
        planned_oldest_overdue_dt = planned_oldest_overdue_dt.replace(tzinfo=timezone.utc)
    next_future_dt = recheck_agg_row.next_future_dt
    if next_future_dt is not None and next_future_dt.tzinfo is None:
        next_future_dt = next_future_dt.replace(tzinfo=timezone.utc)
    recheck_agg_ms = round((time.perf_counter() - t_rc0) * 1000.0, 2)

    t_gap0 = time.perf_counter()

    # 精准结构化缺口原因聚合（1 条 SQL 直接基于 WorkRecheckGap，含实际 reason 分解，绝不把 work_meta 一律归为冷却或错误）
    gap_rows = (
        await session.execute(
            select(
                WorkRecheckGap.status,
                WorkRecheckGap.source,
                WorkRecheckGap.resource_kind,
                WorkRecheckGap.reason,
                func.count(WorkRecheckGap.id),
                func.count(func.distinct(WorkRecheckGap.work_id)),
            )
            .join(Work, Work.id == WorkRecheckGap.work_id)
            .where(Work.is_demo.is_(False), Work.needs_recheck.is_(True), WorkRecheckGap.status.in_(("open", "paused")))
            .group_by(WorkRecheckGap.status, WorkRecheckGap.source, WorkRecheckGap.resource_kind, WorkRecheckGap.reason)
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
    reason_gap_items = {k: 0 for k in reason_counts}
    gaps_by_source: dict[str, dict[str, int]] = {}
    open_gap_kinds: dict[str, int] = {}
    open_gaps_by_reason: dict[str, int] = {}
    work_meta_by_reason: dict[str, int] = {}
    open_gaps_total = 0
    paused_gaps_total = 0

    for g_status, g_src, g_rkind, g_reason, g_cnt, g_works in gap_rows:
        cnt_i = int(g_cnt or 0)
        wks_i = int(g_works or 0)
        src_s = str(g_src or "unknown")
        rk_s = str(g_rkind or "")
        rsn_s = str(g_reason or "unknown").strip() or "unknown"
        st_s = str(g_status or "open")
        sb = gaps_by_source.setdefault(src_s, {"open": 0, "paused": 0})
        if st_s == "paused":
            paused_gaps_total += cnt_i
            sb["paused"] += cnt_i
            reason_counts["paused_disabled_source"] += wks_i
            reason_gap_items["paused_disabled_source"] += cnt_i
            continue
        open_gaps_total += cnt_i
        sb["open"] += cnt_i
        open_gap_kinds[rk_s] = open_gap_kinds.get(rk_s, 0) + cnt_i
        open_gaps_by_reason[rsn_s] = open_gaps_by_reason.get(rsn_s, 0) + cnt_i
        if rk_s == "work_meta":
            work_meta_by_reason[rsn_s] = work_meta_by_reason.get(rsn_s, 0) + cnt_i
            reason_counts["source_cooldown_or_error"] += wks_i
            reason_gap_items["source_cooldown_or_error"] += cnt_i
        elif rk_s == "episode_dispute":
            reason_counts["episode_dispute"] += wks_i
            reason_gap_items["episode_dispute"] += cnt_i
        elif rk_s in ("mapping", "season"):
            reason_counts["low_confidence_or_season_gap"] += wks_i
            reason_gap_items["low_confidence_or_season_gap"] += cnt_i
        elif rk_s == "subresources":
            reason_counts["subresource_gap"] += wks_i
            reason_gap_items["subresource_gap"] += cnt_i
        elif rk_s == "accepted_pending":
            reason_counts["accepted_pending"] += wks_i
            reason_gap_items["accepted_pending"] += cnt_i
        else:
            reason_counts["legacy_unknown"] += wks_i
            reason_gap_items["legacy_unknown"] += cnt_i

    if reason_counts["episode_dispute"] == 0:
        reason_counts["episode_dispute"] = season_stats.works

    oldest_overdue_recheck_sec = (
        max(0, int((now - oldest_overdue_dt).total_seconds())) if oldest_overdue_dt is not None else 0
    )
    planned_oldest_overdue_recheck_sec = (
        max(0, int((now - planned_oldest_overdue_dt).total_seconds())) if planned_oldest_overdue_dt is not None else None
    )
    earliest_recheck_dt = oldest_overdue_dt or next_future_dt

    daily_stats_row = await session.get(DailyHealingStats, today_str)
    gaps_ms = round((time.perf_counter() - t_gap0) * 1000.0, 2)
    t_asm0 = time.perf_counter()
    healing_net_raw = settings_kv.get("healing_net_metrics")
    if daily_stats_row is not None:
        net_healing_today = {
            "day_cst": today_str,
            "opening_recheck_works": (
                int(daily_stats_row.opening_recheck_works)
                if getattr(daily_stats_row, "opening_recheck_works", None) is not None
                else None
            ),
            "opening_captured_at": (
                daily_stats_row.opening_captured_at.isoformat()
                if getattr(daily_stats_row, "opening_captured_at", None) is not None
                else None
            ),
            "opened_gaps": int(daily_stats_row.opened_gaps or 0),
            "resolved_gaps": int(daily_stats_row.resolved_gaps or 0),
            "recovered_works_count": int(daily_stats_row.recovered_works_count or 0),
            "recovered_events_count": int(getattr(daily_stats_row, "recovered_events_count", 0) or 0),
            "first_entered_works": int(getattr(daily_stats_row, "first_entered_works", 0) or 0),
            "reopened_works": int(getattr(daily_stats_row, "reopened_works", 0) or 0),
            "scope_delta_works": int(getattr(daily_stats_row, "scope_delta_works", 0) or 0),
            "stats_schema_version": str(getattr(daily_stats_row, "stats_schema_version", "v1.2.15") or "v1.2.15"),
            "updated_at": daily_stats_row.updated_at.isoformat() if daily_stats_row.updated_at else None,
        }
    elif isinstance(healing_net_raw, dict) and healing_net_raw.get("day_cst") == today_str:
        net_healing_today = {
            "day_cst": today_str,
            "opened_gaps": int(healing_net_raw.get("opened_gaps") or 0),
            "resolved_gaps": int(healing_net_raw.get("resolved_gaps") or 0),
            "recovered_works_count": int(healing_net_raw.get("recovered_works_count") or 0),
            "first_entered_works": int(healing_net_raw.get("first_entered_works") or 0),
            "reopened_works": int(healing_net_raw.get("reopened_works") or 0),
            "scope_delta_works": int(healing_net_raw.get("scope_delta_works") or 0),
            "updated_at": healing_net_raw.get("updated_at"),
        }
    else:
        net_healing_today = {
            "day_cst": today_str,
            "opened_gaps": 0,
            "resolved_gaps": 0,
            "recovered_works_count": 0,
            "first_entered_works": 0,
            "reopened_works": 0,
            "scope_delta_works": 0,
            "updated_at": None,
        }

    adjudication_healing = {
        "units": {
            "recheck_works_total": "works",
            "pending_recheck_seasons": "seasons",
            "open_gaps_total": "gaps",
            "paused_gaps_total": "gaps",
            "healing_pending": "task_items",
            "recovered_works_count": "works",
            "resolved_gaps": "gaps",
        },
        "tv_progress": tv_progress,
        "work_readiness_dual": work_readiness_dual,
        "pending_season_progress": pending_season_progress,
        "dual_consensus_seasons": season_stats.dual,
        "pt_verified_seasons": season_stats.verified,
        "single_authority_seasons": season_stats.single,
        "pending_recheck_seasons": pending_recheck_seasons,
        "manual_locked_seasons": season_stats.locked,
        "unknown_adjudication_seasons": unknown_adjudication_seasons,
        "recheck_works_total": recheck_works_total,
        "due_recheck_works": due_recheck_works,
        "eligible_now_works": due_recheck_works,
        "runnable_now_works": runnable_now_works,
        "runnable_unassigned_works": runnable_unassigned_works,
        "pre_dispatch_runnable_candidates": pre_dispatch_runnable_candidates,
        "runnable_scan_exhaustive": runnable_scan_exhaustive,
        "runnable_scan_time": runnable_scan_time,
        "planned_due_works": planned_due_works,
        "has_first_due_baseline": has_first_due_baseline,
        "recheck_due_intersection": recheck_due_intersection,
        "first_due_plan_matrix": first_due_plan_matrix,
        "recheck_stages": stage_counts,
        "recheck_expired_lease_works": expired_lease_works,
        "recheck_reasons": reason_counts,
        "recheck_reasons_gap_items": reason_gap_items,
        "recheck_reasons_meta": {"overlap_allowed": True, "unit": "works_per_source_group"},
        "open_gaps_total": open_gaps_total,
        "paused_gaps_total": paused_gaps_total,
        "gaps_by_source": gaps_by_source,
        "open_gap_kinds": open_gap_kinds,
        "open_gaps_by_reason": open_gaps_by_reason,
        "work_meta_by_reason": work_meta_by_reason,
        "net_healing_today": net_healing_today,
        "oldest_overdue_recheck_at": oldest_overdue_dt.isoformat() if oldest_overdue_dt else None,
        "oldest_overdue_recheck_seconds": oldest_overdue_recheck_sec,
        "planned_oldest_overdue_recheck_seconds": planned_oldest_overdue_recheck_sec,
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
        "worker_alive": effective_worker_alive,
        "scheduler_alive": effective_scheduler_alive,
    }

    today_four_req = sum(int((merged_sources.get(src) or {}).get("today_requests") or 0) for src in allowed_sources)
    today_resolved_gaps = int(net_healing_today.get("resolved_gaps") or 0)
    resolved_per_100 = round((today_resolved_gaps * 100.0) / today_four_req, 2) if today_four_req > 0 else None

    q_enq_proc = int(q_stats.get("enqueued") or 0)
    q_dedup_proc = int(q_stats.get("deduplicated") or 0)
    q_wake_total = q_enq_proc + q_dedup_proc
    dup_wake_rate_pct = round((q_dedup_proc * 100.0) / q_wake_total, 1) if q_wake_total > 0 else None

    from app.services.emby_sync import evaluate_emby_expansion_gate
    from app.services.mediaflow_metadata import get_mediaflow_mapping_stats
    from app.sources.douban import get_douban_reduction_stats

    from app.sources.neodb import get_neodb_reduction_stats

    neodb_reduction = get_neodb_reduction_stats()
    remote_neo = worker_meta.get("neodb_reduction_stats") if worker_meta and worker_hb_alive else None
    if isinstance(remote_neo, dict):
        for key in neodb_reduction:
            value = remote_neo.get(key)
            if type(value) is int and value >= 0:
                neodb_reduction[key] += value

    douban_reduction = {
        k: (dict(v) if isinstance(v, dict) else v) for k, v in get_douban_reduction_stats().items()
    }
    remote_db_red = worker_meta.get("douban_reduction_stats") if (worker_meta and worker_hb_alive) else None
    if isinstance(remote_db_red, dict):
        for rk, rv in remote_db_red.items():
            rk_s = str(rk)
            if isinstance(rv, dict):
                base_map = dict(douban_reduction.get(rk_s) or {}) if isinstance(douban_reduction.get(rk_s), dict) else {}
                for sub_k, sub_v in rv.items():
                    base_map[str(sub_k)] = int(base_map.get(str(sub_k), 0)) + int(sub_v or 0)
                douban_reduction[rk_s] = base_map
            else:
                douban_reduction[rk_s] = int(douban_reduction.get(rk_s, 0) or 0) + int(rv or 0)

    mf_mapping = get_mediaflow_mapping_stats(settings_kv.get("runtime_config") if isinstance(settings_kv.get("runtime_config"), dict) else None)
    remote_mf_map = worker_meta.get("mediaflow_mapping_stats") if (worker_meta and worker_hb_alive) else None
    if isinstance(remote_mf_map, dict):
        for mk in (
            "lookups_total",
            "targets_queried",
            "search_saved_hits",
            "observe_would_save_hits",
            "detail_saved_hits",
            "summary_clue_only",
            "stale_count",
            "miss_count",
            "conflict_count",
            "rejected_cycle_count",
            "rejected_mismatch_count",
            "rejected_lock_count",
            "unavailable_count",
        ):
            mf_mapping[mk] = int(mf_mapping.get(mk, 0)) + int(remote_mf_map.get(mk, 0))
        if remote_mf_map.get("degraded"):
            mf_mapping["degraded"] = True
            mf_mapping["degraded_until"] = remote_mf_map.get("degraded_until") or mf_mapping.get("degraded_until")
        if remote_mf_map.get("last_error") and not mf_mapping.get("last_error"):
            mf_mapping["last_error"] = str(remote_mf_map.get("last_error"))

    efficiency_metrics = {
        "today_four_sources_requests": today_four_req,
        "today_resolved_gaps": today_resolved_gaps,
        "resolved_gaps_per_100_requests": resolved_per_100,
        "queue_enqueued_process": q_enq_proc,
        "queue_deduplicated_process": q_dedup_proc,
        "duplicate_wake_rate_pct": dup_wake_rate_pct,
        "fast_queue_size": int(eff_q.get("fast_queue_size") or 0),
        "bulk_queue_size": int(eff_q.get("bulk_queue_size") or 0),
        "pool_active": dict(eff_q.get("pool_active") or {"fast": 0, "bulk": 0}),
        "recovery_metrics": dict(eff_q.get("recovery_metrics") or {}),
        "douban_reduction": douban_reduction,
        "neodb_reduction": neodb_reduction,
        "mediaflow_mapping": mf_mapping,
    }

    emby_auto_raw = settings_kv.get("emby_auto_sync_state")
    emby_reeval_raw = settings_kv.get("emby_staged_reeval_state")
    tele_out = {
        "snapshot_generated_at": now.isoformat(),
        "roles_freshness": roles_freshness,
        "missing_roles": missing_roles,
        "worker_online": effective_worker_alive,
        "telemetry_incomplete": telemetry_incomplete,
        "policy_sync": policy_sync,
        "sources_health": merged_sources,
        "image_hosts": rate_circuit_manager.snapshot_image_host_stats(),
        "usage_buffer": usage_buffer.stats(),
        "queue": eff_q,
        "scheduler": eff_sched,
        "adjudication_healing": adjudication_healing,
        "efficiency_metrics": efficiency_metrics,
        "douban_reduction": douban_reduction,
        "neodb_reduction": neodb_reduction,
        "mediaflow_mapping": mf_mapping,
        "emby_last_auto_sync": emby_auto_raw if isinstance(emby_auto_raw, dict) else {},
        "emby_staged_reeval": emby_reeval_raw if isinstance(emby_reeval_raw, dict) else {},
    }
    rt_cfg_db = settings_kv.get("runtime_config") if isinstance(settings_kv.get("runtime_config"), dict) else {}
    emby_cfg_db = rt_cfg_db.get("emby") if isinstance(rt_cfg_db.get("emby"), dict) else {}
    approved_cap_db = max(1, min(100, int(emby_cfg_db.get("approved_pilot_stage_cap", 20) or 20)))
    gate_now = evaluate_emby_expansion_gate(
        tele_out,
        eff_sched.get("recheck_trend") if isinstance(eff_sched.get("recheck_trend"), dict) else None,
        max_pilot_batch=approved_cap_db,
    )
    tele_out["emby_expansion_gate"] = gate_now
    if isinstance(tele_out.get("scheduler"), dict):
        tele_out["scheduler"]["emby_expansion_gate"] = gate_now
    gate_and_assembly_ms = round((time.perf_counter() - t_asm0) * 1000.0, 2)
    tele_out["telemetry_timings_ms"] = {
        "heartbeats_ms": heartbeats_ms,
        "usage_and_settings_ms": usage_and_settings_ms,
        "queue_agg_ms": queue_agg_ms,
        "readiness_ms": readiness_ms,
        "seasons_ms": seasons_ms,
        "recheck_agg_ms": recheck_agg_ms,
        "gaps_ms": gaps_ms,
        "gate_and_assembly_ms": gate_and_assembly_ms,
        "total_ms": round((time.perf_counter() - t_tel_start) * 1000.0, 2),
    }
    return tele_out

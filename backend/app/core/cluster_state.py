from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from app import APP_VERSION
from app.core.config import get_settings
from app.core.text_utils import today_cst
from app.db.models import IngestJobItem, ServiceHeartbeat, SourceDailyUsage, utcnow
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

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import logging
import mimetypes
from pathlib import Path
import time
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select, text

from app import APP_VERSION
from app.api.admin import router as admin_router
from app.api.v1 import router as v1_router
from app.core.cache import cache
from app.core.cluster_state import read_cluster_health, upsert_service_heartbeat
from app.core.config import PROJECT_ROOT, get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import flush_weekly_logs, redact_sensitive_text, setup_weekly_file_logging
from app.core.queue import task_queue
from app.core.usage_buffer import usage_buffer
from app.db.init_db import CURRENT_SCHEMA_VERSION, init_database
from app.db.models import SchemaMigration
from app.db.session import close_engine, get_session_factory
from app.services.ingest_jobs import recover_pending_ingest_items
from app.services.poster_storage import resolve_local_poster_file
from app.services.scheduler import patrol_scheduler
from app.sources.base import close_shared_source_clients

logger = logging.getLogger("mediadb")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    settings = get_settings()
    week_log_dir = setup_weekly_file_logging(settings.normalized_app_role)
    logger.info(
        "MediaDB v%s starting (role=%s, slot=%s, week_log_dir=%s)",
        APP_VERSION,
        settings.normalized_app_role,
        settings.slot_name or "-",
        week_log_dir,
    )
    for warn in settings.production_security_warnings():
        logger.warning("[MediaDB 安全提示] %s", warn)
    is_candidate = settings.normalized_app_role == "candidate"
    await init_database(auto_migrate=settings.effective_auto_migrate, read_only_check=is_candidate)
    # 启动发请求/起调度前先从共享协调存储恢复各源保护与爬坡状态（防止版本交接空档穿透保护）
    for _boot_src in ("douban", "tmdb", "bangumi", "neodb"):
        await rate_circuit_manager.sync_shared_cooldown(_boot_src, force=True)
    patrol_scheduler.register_queue_handlers()
    await usage_buffer.start_auto_flush(interval_seconds=5.0)
    if settings.effective_enable_workers:
        await task_queue.start(fast_workers=settings.fast_workers, bulk_workers=settings.bulk_workers)
        await recover_pending_ingest_items(
            reclaim_other_owners=not bool(settings.redis_url),
            wake_queue=True,
            check_legacy_jobs=True,
        )
    if settings.effective_enable_scheduler:
        await patrol_scheduler.start()
    api_hb_stop = asyncio.Event()
    api_hb_task: asyncio.Task[None] | None = None
    if not is_candidate:
        ident = settings.effective_build_identity()
        svc_key = f"api-{ident['slot']}" if ident["slot"] else f"api-{settings.normalized_app_role}"
        await upsert_service_heartbeat(
            service_key=svc_key,
            role=settings.normalized_app_role,
            status="ok",
            meta={
                "app_version": APP_VERSION,
                "slot": ident["slot"],
                "release_tag": ident["release_tag"],
                "build_commit": ident["build_commit"],
                "sources_health": rate_circuit_manager.snapshot_status(),
            },
            mark_success=True,
        )

        async def _api_heartbeat_loop() -> None:
            while not api_hb_stop.is_set():
                try:
                    await asyncio.wait_for(api_hb_stop.wait(), timeout=30.0)
                    return
                except asyncio.TimeoutError:
                    pass
                await upsert_service_heartbeat(
                    service_key=svc_key,
                    role=settings.normalized_app_role,
                    status="ok",
                    meta={
                        "app_version": APP_VERSION,
                        "slot": ident["slot"],
                        "release_tag": ident["release_tag"],
                        "build_commit": ident["build_commit"],
                        "sources_health": rate_circuit_manager.snapshot_status(),
                    },
                    mark_success=True,
                )

        api_hb_task = asyncio.create_task(_api_heartbeat_loop())
    try:
        yield
    finally:
        logger.info("MediaDB v%s stopping (role=%s)", APP_VERSION, settings.normalized_app_role)
        api_hb_stop.set()
        if api_hb_task is not None:
            api_hb_task.cancel()
            try:
                await api_hb_task
            except asyncio.CancelledError:
                pass
        await patrol_scheduler.stop()
        await task_queue.stop()
        await rate_circuit_manager.flush_pending_shared_writes(timeout=3.0)
        await usage_buffer.stop_auto_flush()
        await usage_buffer.flush()
        await close_shared_source_clients()
        await close_engine()
        flush_weekly_logs()


_boot_settings = get_settings()
app = FastAPI(
    title="MediaDB 自建影视媒体资料平台",
    version=APP_VERSION,
    description="全自动免人工审核多源影视（电影 / 电视剧 / 动漫剧）权威资料中台：聚合 REST API + MediaFlow PT 印证 + 资料库管理控制台",
    docs_url="/docs" if _boot_settings.enable_docs else None,
    redoc_url="/redoc" if _boot_settings.enable_docs else None,
    openapi_url="/openapi.json" if _boot_settings.enable_docs else None,
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=_boot_settings.parsed_cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(v1_router)
app.include_router(admin_router)


_UNAUTH_EMPTY_401_AGG: dict[tuple[str, str], dict[str, Any]] = {}


@app.middleware("http")
async def weekly_audit_log_middleware(request: Request, call_next):
    """记录 HTTP 异常响应（>=400）与慢请求（>=1500ms）到按周脱敏日志，方便后续排障分析"""
    t0 = time.perf_counter()
    path = request.url.path
    raw_target = f"{path}?{request.url.query}" if request.url.query else path
    safe_target = redact_sensitive_text(raw_target)
    try:
        response = await call_next(request)
    except Exception:
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        logger.exception("HTTP 500 unhandled exception: %s %s (%.1fms)", request.method, safe_target, elapsed_ms)
        raise

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    status_code = response.status_code
    is_routine_unauth_probe = status_code == 401 and path == "/api/admin/auth/me"
    has_auth_credential = bool(
        (request.headers.get("authorization") or "").strip()
        or (request.headers.get("x-api-key") or "").strip()
    )
    if status_code >= 500:
        logger.error("HTTP %d: %s %s (%.1fms)", status_code, request.method, safe_target, elapsed_ms)
    elif status_code == 401 and not is_routine_unauth_probe and not has_auth_credential:
        # v1.2.16 P1-3：无 Authorization/X-API-Key 头的空凭据 401 按路径 60s 窗口聚合记 INFO，防过期前端轮询刷屏 WARNING；
        # 携带无效/伪造凭据的 401 仍逐条保留 WARNING 安全审计。
        now_m = time.monotonic()
        agg_k = (request.method, path)
        bucket = _UNAUTH_EMPTY_401_AGG.get(agg_k)
        if bucket is None or (now_m - float(bucket["window_start"])) >= 60.0:
            if bucket is not None and int(bucket["count"]) > 1:
                logger.info(
                    "HTTP 401 (no_credentials, 60s_agg=%d): %s %s (%.1fms)",
                    int(bucket["count"]),
                    request.method,
                    safe_target,
                    elapsed_ms,
                )
            else:
                logger.info("HTTP 401 (no_credentials): %s %s (%.1fms)", request.method, safe_target, elapsed_ms)
            _UNAUTH_EMPTY_401_AGG[agg_k] = {"window_start": now_m, "count": 1}
            if len(_UNAUTH_EMPTY_401_AGG) > 256:
                _UNAUTH_EMPTY_401_AGG.pop(next(iter(_UNAUTH_EMPTY_401_AGG)))
        else:
            bucket["count"] = int(bucket["count"]) + 1
    elif status_code >= 400 and not is_routine_unauth_probe:
        logger.warning("HTTP %d: %s %s (%.1fms)", status_code, request.method, safe_target, elapsed_ms)
    elif elapsed_ms >= 1500.0 and not path.startswith("/posters/"):
        logger.warning("HTTP slow request %d: %s %s (%.1fms)", status_code, request.method, safe_target, elapsed_ms)
    return response


@app.get("/health", tags=["Health"])
async def health() -> dict[str, Any]:
    settings = get_settings()
    ident = settings.effective_build_identity()
    return {
        "service": "mediadb",
        "version": app.version,
        "slot": ident["slot"],
        "build_commit": ident["build_commit"],
        "release_tag": ident["release_tag"],
        "app_role": settings.normalized_app_role,
        "env_mode": settings.env_mode,
        "schema_version": CURRENT_SCHEMA_VERSION,
        "status": "ok",
        "db_mode": "sqlite_wal" if settings.is_sqlite else "postgresql",
        "docs_enabled": bool(settings.enable_docs),
        "queue_running": task_queue.status()["running"],
        "scheduler_running": patrol_scheduler.status()["running"],
    }


@app.get("/readyz", tags=["Health"])
async def readyz() -> JSONResponse:
    """生产级就绪探针：严格校验数据库连通性、期望结构版本、缓存后端与本进程角色状态"""
    settings = get_settings()
    ident = settings.effective_build_identity()
    t0 = time.perf_counter()
    db_connected = False
    schema_ok = False
    db_error = ""
    applied_schema = ""
    try:
        factory = get_session_factory()
        async with factory() as session:
            await session.execute(text("SELECT 1"))
            db_connected = True
            matched_ver = await session.scalar(
                select(SchemaMigration.version).where(SchemaMigration.version == CURRENT_SCHEMA_VERSION).limit(1)
            )
            if matched_ver:
                applied_schema = str(matched_ver)
                schema_ok = True
            else:
                latest_ver = await session.scalar(
                    select(SchemaMigration.version).order_by(SchemaMigration.applied_at.desc()).limit(1)
                )
                applied_schema = str(latest_ver or "")
                db_error = f"数据库结构版本不达标（当前: {applied_schema or 'missing'}，期望: {CURRENT_SCHEMA_VERSION}）"
    except Exception as exc:
        db_error = str(exc)[:200]
    db_ok = db_connected and schema_ok
    db_latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    redis_ok = True
    redis_status = "disabled"
    if settings.redis_url:
        ping_ok, ping_msg = await cache.ping_backend()
        redis_ok = ping_ok
        redis_status = "ok" if ping_ok else f"error: {ping_msg}"

    q_status = task_queue.status()
    s_status = patrol_scheduler.status()
    workers_required = settings.effective_enable_workers and settings.normalized_app_role in ("worker",)
    scheduler_required = settings.effective_enable_scheduler and settings.normalized_app_role in ("scheduler",)
    workers_ok = (not workers_required) or bool(q_status["running"])
    scheduler_ok = (not scheduler_required) or bool(s_status["running"])

    is_ready = db_ok and redis_ok and workers_ok and scheduler_ok
    payload = {
        "service": "mediadb",
        "status": "ready" if is_ready else "not_ready",
        "version": app.version,
        "slot": ident["slot"],
        "build_commit": ident["build_commit"],
        "release_tag": ident["release_tag"],
        "app_role": settings.normalized_app_role,
        "env_mode": settings.env_mode,
        "db_mode": "sqlite_wal" if settings.is_sqlite else "postgresql",
        "checks": {
            "database": {
                "ok": db_ok,
                "connected": db_connected,
                "schema_ok": schema_ok,
                "latency_ms": db_latency_ms,
                "expected_schema_version": CURRENT_SCHEMA_VERSION,
                "applied_schema_version": applied_schema,
                "error": db_error,
            },
            "redis": {
                "ok": redis_ok,
                "status": redis_status,
            },
            "queue": {
                "ok": workers_ok,
                "running": q_status["running"],
                "backlog": int(q_status["fast_queue_size"]) + int(q_status["bulk_queue_size"]),
                "in_flight": int(q_status["in_flight_count"]),
            },
            "scheduler": {
                "ok": scheduler_ok,
                "running": s_status["running"],
                "last_patrol_at": s_status["last_patrol_at"],
                "oldest_overdue_seconds": s_status["oldest_overdue_seconds"],
                "last_error": s_status.get("last_error", ""),
            },
        },
    }
    return JSONResponse(status_code=200 if is_ready else 503, content=payload)


@app.get("/cluster-health", tags=["Health"])
async def cluster_health() -> dict[str, Any]:
    """整套服务状态探针：聚合 DB 持久化待处理队列、独立 worker / scheduler 共享心跳、最后成功时间与停滞检测（公开探针不含敏感诊断明细）"""
    settings = get_settings()
    ident = settings.effective_build_identity()
    data = await read_cluster_health(include_private_details=False)
    return {
        "service": "mediadb",
        "version": app.version,
        "slot": ident["slot"],
        "release_tag": ident["release_tag"],
        "build_commit": ident["build_commit"],
        **data,
    }


@app.get("/posters/{rel_path:path}", tags=["Local Posters"])
async def serve_local_poster(rel_path: str) -> FileResponse:
    """直出本地两级分桶永久落盘的作品海报与演职员海报（生产 Docker 可由 Nginx sendfile 直接托管）"""
    try:
        file_path = resolve_local_poster_file(rel_path)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if not file_path.exists() or not file_path.is_file():
        raise HTTPException(status_code=404, detail="本地海报文件不存在")

    mime, _ = mimetypes.guess_type(str(file_path))
    return FileResponse(
        path=file_path,
        media_type=mime or "image/jpeg",
        headers={"Cache-Control": "public, max-age=2592000"},
    )


# 挂载构建好的 Vue 3 管理控制台（SPA History Fallback，兼容源码目录与 wheel 安装定位）
FRONTEND_DIST = _boot_settings.resolved_frontend_dist_dir
FRONTEND_PUBLIC_FALLBACK = PROJECT_ROOT / "frontend" / "public"
if (FRONTEND_DIST / "assets").exists():
    app.mount("/assets", StaticFiles(directory=str(FRONTEND_DIST / "assets")), name="frontend-assets")

# 公开品牌图标与 Web Manifest 路由映射（无鉴权、兼容 GET/HEAD、带准确 MIME 与 CORS，便于第三方导航站/工具直接通过网页链接抓取）
_BRAND_PUBLIC_ASSETS: dict[str, tuple[str, str]] = {
    "favicon.ico": ("favicon.ico", "image/x-icon"),
    "favicon.svg": ("favicon.svg", "image/svg+xml"),
    "favicon-16x16.png": ("favicon-16x16.png", "image/png"),
    "favicon-32x32.png": ("favicon-32x32.png", "image/png"),
    "apple-touch-icon.png": ("apple-touch-icon.png", "image/png"),
    "apple-touch-icon-precomposed.png": ("apple-touch-icon.png", "image/png"),
    "icon-192.png": ("icon-192.png", "image/png"),
    "icon-512.png": ("icon-512.png", "image/png"),
    "icon-512-maskable.png": ("icon-512-maskable.png", "image/png"),
    "logo.svg": ("favicon.svg", "image/svg+xml"),
    "icon.svg": ("favicon.svg", "image/svg+xml"),
    "logo.png": ("icon-512.png", "image/png"),
    "icon.png": ("icon-512.png", "image/png"),
    "site.webmanifest": ("site.webmanifest", "application/manifest+json"),
    "manifest.json": ("site.webmanifest", "application/manifest+json"),
}
_STATIC_NON_HTML_EXTS = (
    ".ico",
    ".png",
    ".jpg",
    ".jpeg",
    ".webp",
    ".gif",
    ".svg",
    ".webmanifest",
    ".json",
    ".xml",
    ".txt",
    ".js",
    ".css",
    ".map",
)


def _resolve_brand_asset(rel_path: str) -> tuple[Path, str] | None:
    clean = rel_path.lstrip("/")
    if not clean or "/" in clean:
        return None
    lowered = clean.lower()
    mapped = _BRAND_PUBLIC_ASSETS.get(lowered)
    if mapped is None and lowered.startswith("apple-touch-icon") and lowered.endswith(".png"):
        mapped = ("apple-touch-icon.png", "image/png")
    if mapped is None:
        return None

    filename, media_type = mapped
    for base_dir in (FRONTEND_DIST, FRONTEND_PUBLIC_FALLBACK):
        candidate = base_dir / filename
        if candidate.exists() and candidate.is_file():
            return candidate, media_type
    return None


@app.api_route("/{full_path:path}", methods=["GET", "HEAD"], include_in_schema=False)
async def serve_spa(full_path: str):
    if full_path.startswith(("api/", "posters/", "tmdb/", "img/", "docs", "redoc", "openapi.json")):
        raise HTTPException(status_code=404, detail="Not Found")

    brand_asset = _resolve_brand_asset(full_path)
    if brand_asset is not None:
        asset_path, media_type = brand_asset
        return FileResponse(
            path=asset_path,
            media_type=media_type,
            headers={
                "Cache-Control": "public, max-age=86400",
                "Access-Control-Allow-Origin": "*",
            },
        )

    if full_path:
        try:
            dist_root = FRONTEND_DIST.resolve()
            candidate = (FRONTEND_DIST / full_path).resolve()
            if candidate.is_relative_to(dist_root) and candidate.exists() and candidate.is_file():
                return FileResponse(candidate)
        except OSError:
            pass
        if full_path.lower().endswith(_STATIC_NON_HTML_EXTS):
            raise HTTPException(status_code=404, detail="Not Found")

    index_file = FRONTEND_DIST / "index.html"
    if index_file.exists():
        return FileResponse(index_file)

    return {
        "service": "MediaDB Backend API",
        "docs": "/docs",
        "hint": "前端静态文件尚未构建，请运行 frontend 构建或直接访问 /docs 调试接口。",
    }

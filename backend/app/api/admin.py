from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import logging
import time
from typing import Any, Literal

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Response, UploadFile
from pydantic import BaseModel, Field
from sqlalchemy import and_, case, delete, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app import APP_VERSION
from app.api.deps import require_admin
from app.api.docs_export import build_api_v1_markdown, build_api_v1_proto, sanitize_doc_origin
from app.core.cache import cache
from app.core.cluster_state import (
    build_aggregated_runtime_telemetry,
    read_cluster_health,
    record_circuit_reset_signal,
)
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import (
    current_cst_week_key,
    list_weekly_log_archives,
    redact_sensitive_mapping,
    redact_sensitive_text,
    sanitize_exception_message,
)
from app.core.queue import TaskPriority, task_queue
from app.core.progress import query_backlog_patrol_history, query_source_patrol_history
from app.core.security import (
    create_access_token,
    generate_api_key,
    hash_password,
    is_masked_secret,
    mask_runtime_config,
    mask_secret_value,
    mask_sources_config,
    merge_runtime_config_secrets,
    merge_sources_config_secrets,
    validate_sources_config_payload,
    verify_password,
)
from app.core.taxonomy import CATEGORY_TREE, apply_work_classification, is_valid_category
from app.core.text_utils import TZ_CST, make_sort_title, parse_date_safe, parse_datetime_cst, to_cst_datetime
from app.db.init_db import (
    ALLOWED_SOURCES,
    apply_rate_policies_from_db,
    build_default_runtime_config,
    build_default_sources_config,
    get_setting_value,
    set_setting_value,
)
from app.db.models import (
    AdminUser,
    ApiKey,
    EmbyStagedCandidate,
    Episode,
    ExternalLink,
    IngestJob,
    IngestJobItem,
    Person,
    Season,
    SourceSnapshot,
    Work,
    WorkCredit,
    WorkRecheckGap,
    utcnow,
)
from app.db.session import get_db
from app.services.bulk_parser import (
    IMPORT_PARSER_VERSION,
    compute_import_preview_digest,
    generate_import_template,
    parse_single_tmdb_input,
    parse_smart_text_report,
    parse_uploaded_import_report,
)
from app.services.emby_sync import (
    build_emby_staged_progress,
    scan_emby_inventory_delta,
    set_emby_pause_state,
    sync_from_emby_server,
    test_emby_connection_and_libraries,
)
from app.services.fusion import (
    audit_existing_pt_seasons,
    compute_next_check_at,
    fuse_work_from_snapshots,
    recalculate_season_aggregates,
    record_work_change,
    record_work_deleted,
    upsert_external_link,
)
from app.services.gaps import (
    GAP_STATUS_OPEN,
    GAP_STATUS_PAUSED,
    GAP_STATUS_RESOLVED,
    capture_daily_opening_before_mutation,
    compute_effective_next_check_at,
    reconcile_daily_work_conservation,
    record_work_state_event,
    resolve_work_gap,
    upsert_work_gap,
)
from app.services.ingest import (
    clear_demo_samples,
    enrich_work_full,
    fast_fetch_tmdb_skeleton,
    load_demo_samples,
    sync_trending_auto,
)
from app.services.ingest_jobs import (
    cancel_pending_ingest_job,
    create_and_enqueue_ingest_job,
    deduplicate_pending_user_jobs,
    list_ingest_job_items_paginated,
    preview_or_retry_job_items,
    serialize_ingest_job,
    serialize_ingest_jobs_batch,
)
from app.services.mediaflow_pt import test_mediaflow_connection
from app.services.poster_storage import (
    build_local_poster_url,
    delete_local_poster,
    get_storage_stats,
    save_person_avatar_bytes,
    save_poster_bytes,
)
from app.services.scheduler import patrol_scheduler
from app.services.search import search_works_local, sync_search_document
from app.services.serializer import serialize_episode, serialize_work_full, serialize_works_batch
from app.sources.bangumi import BangumiClient
from app.sources.base import CircuitOpenError, SourceFetchError
from app.sources.douban import DoubanClient
from app.sources.neodb import NeoDBClient
from app.sources.tmdb import TMDBClient

router = APIRouter(prefix="/api/admin", tags=["Admin Console API"])
admin_logger = logging.getLogger("mediadb.admin")
_DASHBOARD_INVENTORY_FLIGHT: dict[str, asyncio.Task[dict[str, Any]]] = {}
_DASHBOARD_TELEMETRY_FLIGHT: dict[str, asyncio.Task[dict[str, Any]]] = {}


# ==================== 请求模型 ====================

class LoginRequest(BaseModel):
    username: str
    password: str


class ChangePasswordRequest(BaseModel):
    old_password: str = Field(..., min_length=1)
    new_password: str = Field(..., min_length=6, max_length=128)


class FetchWorkRequest(BaseModel):
    media_type: str = Field(default="auto", pattern="^(auto|tv|movie)$")
    tmdb_id: int | None = Field(default=None, ge=1)
    raw_input: str = Field(default="", description="支持直接填正整数 TMDB ID 或粘贴 TMDB 电影/剧集网址")
    wait_full: bool = Field(default=False)
    on_conflict: str = Field(default="prompt", pattern="^(prompt|auto)$")


class WorkPatchRequest(BaseModel):
    updates: dict[str, Any] = Field(default_factory=dict)
    lock_updated_fields: bool = True
    unlock_fields: list[str] = Field(default_factory=list)
    expected_data_version: int | None = None


class SeasonPatchRequest(BaseModel):
    updates: dict[str, Any] = Field(default_factory=dict)
    lock_updated_fields: bool = True
    unlock_fields: list[str] = Field(default_factory=list)


class EpisodePatchRequest(BaseModel):
    updates: dict[str, Any] = Field(default_factory=dict)
    lock_updated_fields: bool = True
    unlock_fields: list[str] = Field(default_factory=list)
    preserve_time_of_day: bool = False


class ExternalLinkBindRequest(BaseModel):
    season_number: int = Field(default=-1, description="-1 表示作品级，>=0 表示特定单季级")
    source: str = Field(..., pattern="^(imdb|douban|neodb|bangumi)$")
    external_id: str = Field(..., min_length=1)
    external_url: str = ""
    lock: bool = True
    allow_unlock: bool = False


class RetryJobItemsRequest(BaseModel):
    statuses: list[str] = Field(default_factory=lambda: ["failed", "partial"])
    item_ids: list[int] | None = None
    apply: bool = False
    idempotency_key: str | None = None
    include_confirmed_404: bool = False


class BulkImportIdsRequest(BaseModel):
    job_name: str = "存量清单批量导入"
    media_type: str = Field(default="tv", pattern="^(tv|movie)$")
    raw_text: str = Field(..., min_length=1, description="支持换行/逗号/空格分隔的 TMDB ID 或 TMDB 网址清单")


class CreateApiKeyRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=64)
    scopes: list[str] = Field(default_factory=lambda: ["v1"])


class RefreshWorkRequest(BaseModel):
    sources: list[str] | None = None
    force_download_posters: bool = False


class EmbyScanRequest(BaseModel):
    library_ids: list[str] | None = None


class EmbySyncRequest(BaseModel):
    mode: str = Field(default="delta", pattern="^(delta|all)$")
    library_ids: list[str] | None = None
    job_name: str = ""
    batch_limit: int | None = Field(default=None, ge=1, le=5000)
    idempotency_key: str = ""
    release_staged_only: bool = False


class EmbyPauseRequest(BaseModel):
    paused: bool = True


async def _compute_category_breakdown(session: AsyncSession) -> dict[str, Any]:
    """统计电影 / 电视剧 / 动漫剧三大类及各自全部子分类的收录量"""
    rows = (
        await session.execute(
            select(Work.category_group, Work.sub_category, func.count(Work.id))
            .group_by(Work.category_group, Work.sub_category)
        )
    ).all()

    raw_map: dict[tuple[str, str], int] = {(str(cg), str(sub)): int(cnt) for cg, sub, cnt in rows}
    breakdown: dict[str, Any] = {}

    for cg_key, meta in CATEGORY_TREE.items():
        sub_list = []
        cg_total = 0
        for sub_name in meta["sub_categories"]:
            c = raw_map.get((cg_key, sub_name), 0)
            cg_total += c
            sub_list.append({"name": sub_name, "count": c})
        # 兜底未命名的历史值归入其他
        for (k_cg, k_sub), c in raw_map.items():
            if k_cg == cg_key and k_sub not in meta["sub_categories"]:
                cg_total += c
                for item in sub_list:
                    if item["name"] == "其他":
                        item["count"] += c
                        break
        breakdown[cg_key] = {
            "key": cg_key,
            "label": meta["label"],
            "total": cg_total,
            "sub_categories": sub_list,
        }
    return breakdown


# ==================== 1. 认证 ====================

@router.post("/auth/login")
async def admin_login(body: LoginRequest, session: AsyncSession = Depends(get_db)) -> dict[str, Any]:
    user = await session.scalar(select(AdminUser).where(AdminUser.username == body.username.strip()))
    if user is None or not user.is_active or not verify_password(body.password, user.password_hash):
        raise HTTPException(status_code=401, detail="用户名或密码错误")
    user.last_login_at = utcnow()
    await session.commit()
    token = create_access_token(user.username)
    return {"access_token": token, "token_type": "bearer", "username": user.username}


@router.get("/auth/me")
async def admin_me(user: AdminUser = Depends(require_admin)) -> dict[str, Any]:
    return {"username": user.username, "last_login_at": user.last_login_at.isoformat() if user.last_login_at else None}


@router.post("/auth/change-password")
async def admin_change_password(
    body: ChangePasswordRequest,
    user: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    if not verify_password(body.old_password, user.password_hash):
        raise HTTPException(status_code=400, detail="当前密码不正确")
    if verify_password(body.new_password, user.password_hash):
        raise HTTPException(status_code=400, detail="新密码不能与当前密码相同")
    user.password_hash = hash_password(body.new_password)
    await session.commit()
    new_token = create_access_token(user.username)
    return {"ok": True, "username": user.username, "access_token": new_token}


# ==================== 2. 平台运行总览（三级分类看板） ====================

async def _compute_dashboard_inventory(session: AsyncSession) -> dict[str, Any]:
    """合并作品、季与单集库存统计为固定 4 条条件聚合 SQL（彻底消除 6 次季扫描 + 3 次集扫描）"""
    breakdown = await _compute_category_breakdown(session)
    movie_count = breakdown["movie"]["total"]
    tv_count = breakdown["tv"]["total"]
    anime_count = breakdown["anime"]["total"]
    works_total = movie_count + tv_count + anime_count

    work_flags_row = (
        await session.execute(
            select(
                func.coalesce(func.sum(case((Work.is_demo.is_(True), 1), else_=0)), 0).label("demo_count"),
                func.coalesce(
                    func.sum(case((and_(Work.is_demo.is_(False), Work.needs_recheck.is_(True)), 1), else_=0)),
                    0,
                ).label("recheck_count"),
            )
        )
    ).one()

    season_agg = (
        await session.execute(
            select(
                func.count(Season.id).label("seasons_total"),
                func.coalesce(func.sum(case((Season.season_broadcast_status == "airing", 1), else_=0)), 0).label("airing_seasons"),
                func.coalesce(
                    func.sum(case((and_(Work.is_demo.is_(False), Season.season_number >= 1), 1), else_=0)), 0
                ).label("regular_seasons_total"),
                func.coalesce(
                    func.sum(case((and_(Work.is_demo.is_(False), Season.season_number == 0), 1), else_=0)), 0
                ).label("special_seasons_total"),
                func.coalesce(
                    func.sum(
                        case(
                            (
                                and_(
                                    Work.is_demo.is_(False),
                                    Season.season_number >= 1,
                                    Season.season_broadcast_status == "airing",
                                ),
                                1,
                            ),
                            else_=0,
                        )
                    ),
                    0,
                ).label("airing_regular_seasons"),
                func.coalesce(
                    func.sum(
                        case(
                            (
                                and_(
                                    Work.is_demo.is_(False),
                                    Season.season_number == 0,
                                    Season.season_broadcast_status == "airing",
                                ),
                                1,
                            ),
                            else_=0,
                        )
                    ),
                    0,
                ).label("airing_special_seasons"),
            )
            .select_from(Season)
            .join(Work, Work.id == Season.work_id)
        )
    ).one()

    episode_agg = (
        await session.execute(
            select(
                func.count(Episode.id).label("episodes_total"),
                func.coalesce(
                    func.sum(
                        case(
                            (and_(Work.is_demo.is_(False), Episode.season_number >= 1, Episode.is_regular.is_(True)), 1),
                            else_=0,
                        )
                    ),
                    0,
                ).label("regular_episodes_total"),
                func.coalesce(
                    func.sum(
                        case(
                            (
                                and_(
                                    Work.is_demo.is_(False),
                                    or_(Episode.season_number <= 0, Episode.is_regular.is_(False)),
                                ),
                                1,
                            ),
                            else_=0,
                        )
                    ),
                    0,
                ).label("non_regular_episodes_total"),
            )
            .select_from(Episode)
            .join(Work, Work.id == Episode.work_id)
        )
    ).one()

    return {
        "counts": {
            "works_total": works_total,
            "movie_count": movie_count,
            "tv_count": tv_count,
            "anime_count": anime_count,
            "seasons_total": int(season_agg.seasons_total or 0),
            "episodes_total": int(episode_agg.episodes_total or 0),
            "airing_seasons": int(season_agg.airing_seasons or 0),
            "regular_seasons_total": int(season_agg.regular_seasons_total or 0),
            "special_seasons_total": int(season_agg.special_seasons_total or 0),
            "airing_regular_seasons": int(season_agg.airing_regular_seasons or 0),
            "airing_special_seasons": int(season_agg.airing_special_seasons or 0),
            "regular_episodes_total": int(episode_agg.regular_episodes_total or 0),
            "non_regular_episodes_total": int(episode_agg.non_regular_episodes_total or 0),
            "recheck_count": int(work_flags_row.recheck_count or 0),
            "demo_count": int(work_flags_row.demo_count or 0),
        },
        "category_breakdown": breakdown,
    }


@router.get("/dashboard")
async def get_dashboard(
    refresh: bool = Query(default=False, description="是否跳过静态库存短缓存强制实时查询"),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    t_start = time.perf_counter()
    settings = get_settings()

    # 1. 静态库存层（生产模式启用 30s 共享缓存 + singleflight 防并发穿透；支持 ?refresh=1 强制穿透）
    t_inv0 = time.perf_counter()
    inv_ttl = 30 if settings.env_mode == "production" else 0
    inv_cache_key = "dashboard:inventory:v1"
    inv_data: dict[str, Any] | None = None
    inv_cache_hit = False
    if inv_ttl > 0 and not refresh:
        inv_data = await cache.get(inv_cache_key)
        if inv_data is not None:
            inv_cache_hit = True
    if inv_data is None:
        if inv_ttl > 0:
            flight = _DASHBOARD_INVENTORY_FLIGHT.get(inv_cache_key)
            if flight is None or flight.done():
                async def _compute_and_store() -> dict[str, Any]:
                    from app.db.session import get_session_factory

                    async with get_session_factory()() as inv_sess:
                        res = await _compute_dashboard_inventory(inv_sess)
                    await cache.set(inv_cache_key, res, ttl_seconds=inv_ttl)
                    return res

                flight = asyncio.create_task(_compute_and_store())
                _DASHBOARD_INVENTORY_FLIGHT[inv_cache_key] = flight
            try:
                inv_data = await flight
            finally:
                if _DASHBOARD_INVENTORY_FLIGHT.get(inv_cache_key) is flight:
                    _DASHBOARD_INVENTORY_FLIGHT.pop(inv_cache_key, None)
        else:
            inv_data = await _compute_dashboard_inventory(session)
    inventory_ms = round((time.perf_counter() - t_inv0) * 1000.0, 2)

    t_cfg0 = time.perf_counter()
    sources_cfg = await get_setting_value(session, "sources_config") or build_default_sources_config()
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    emby_auto_state = await get_setting_value(session, "emby_auto_sync_state") or {}
    tmdb_configured = bool(((sources_cfg.get("sources") or {}).get("tmdb") or {}).get("api_key"))
    mf_cfg = runtime_cfg.get("mediaflow") or {}
    mediaflow_enabled = bool(mf_cfg.get("enabled") and mf_cfg.get("base_url"))
    emby_cfg = runtime_cfg.get("emby") or {}
    emby_configured = bool(emby_cfg.get("enabled") and emby_cfg.get("base_url") and emby_cfg.get("api_key"))
    emby_auto_sync = bool(emby_configured and emby_cfg.get("auto_sync_enabled"))
    config_ms = round((time.perf_counter() - t_cfg0) * 1000.0, 2)

    t_tel0 = time.perf_counter()
    # 2. 运行态遥测层（生产模式启用 8s 共享快照缓存 + singleflight 防并发穿透；支持 ?refresh=1 强制重算，管理决策/Emby 闸门仍走直连实时查询）
    tel_ttl = 8 if settings.env_mode == "production" else 0
    tel_cache_key = "dashboard:telemetry:v1"
    telemetry: dict[str, Any] | None = None
    tel_cache_hit = False
    if tel_ttl > 0 and not refresh:
        cached_tel = await cache.get(tel_cache_key)
        if isinstance(cached_tel, dict) and cached_tel.get("snapshot_generated_at"):
            telemetry = cached_tel
            tel_cache_hit = True
    if telemetry is None:
        if tel_ttl > 0:
            flight_key = f"{tel_cache_key}:refresh" if refresh else tel_cache_key
            flight = _DASHBOARD_TELEMETRY_FLIGHT.get(flight_key)
            if flight is None or flight.done():
                async def _compute_and_store_telemetry() -> dict[str, Any]:
                    from app.db.session import get_session_factory

                    async with get_session_factory()() as tel_sess:
                        res = await build_aggregated_runtime_telemetry(
                            tel_sess,
                            ALLOWED_SOURCES,
                            local_scheduler_status=patrol_scheduler.status(),
                        )
                    await cache.set(tel_cache_key, res, ttl_seconds=tel_ttl)
                    return res

                flight = asyncio.create_task(_compute_and_store_telemetry())
                _DASHBOARD_TELEMETRY_FLIGHT[flight_key] = flight
            try:
                telemetry = await flight
            finally:
                if _DASHBOARD_TELEMETRY_FLIGHT.get(flight_key) is flight:
                    _DASHBOARD_TELEMETRY_FLIGHT.pop(flight_key, None)
        else:
            telemetry = await build_aggregated_runtime_telemetry(
                session,
                ALLOWED_SOURCES,
                local_scheduler_status=patrol_scheduler.status(),
            )
    telemetry_ms = round((time.perf_counter() - t_tel0) * 1000.0, 2)

    snap_age_sec = 0.0
    try:
        snap_dt = datetime.fromisoformat(str(telemetry.get("snapshot_generated_at") or ""))
        if snap_dt.tzinfo is None:
            snap_dt = snap_dt.replace(tzinfo=timezone.utc)
        snap_age_sec = round(max(0.0, (utcnow() - snap_dt).total_seconds()), 2)
    except (TypeError, ValueError):
        snap_age_sec = 0.0

    t_sto0 = time.perf_counter()
    storage_stats = get_storage_stats()
    storage_ms = round((time.perf_counter() - t_sto0) * 1000.0, 2)

    total_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
    tel_breakdown = telemetry.get("telemetry_timings_ms") if isinstance(telemetry.get("telemetry_timings_ms"), dict) else {}
    timing = {
        "inventory_ms": inventory_ms,
        "inventory_cache_hit": inv_cache_hit,
        "config_ms": config_ms,
        "telemetry_ms": telemetry_ms,
        "telemetry_cache_hit": tel_cache_hit,
        "snapshot_age_seconds": snap_age_sec,
        "telemetry_breakdown_ms": tel_breakdown,
        "storage_ms": storage_ms,
        "total_ms": total_ms,
    }
    if total_ms >= 1000.0:
        admin_logger.warning(
            "Dashboard 分段耗时告警: total=%.1fms inventory=%.1fms(hit=%s) config=%.1fms telemetry=%.1fms(hit=%s,rd=%.1f,rc=%.1f,q=%.1f,gap=%.1f) storage=%.1fms",
            total_ms,
            inventory_ms,
            inv_cache_hit,
            config_ms,
            telemetry_ms,
            tel_cache_hit,
            float(tel_breakdown.get("readiness_ms") or 0.0),
            float(tel_breakdown.get("recheck_agg_ms") or 0.0),
            float(tel_breakdown.get("queue_agg_ms") or 0.0),
            float(tel_breakdown.get("gaps_ms") or 0.0),
            storage_ms,
        )

    return {
        "counts": inv_data["counts"],
        "category_breakdown": inv_data["category_breakdown"],
        "docs_enabled": bool(settings.enable_docs),
        "tmdb_configured": tmdb_configured,
        "mediaflow_enabled": mediaflow_enabled,
        "emby_configured": emby_configured,
        "emby_auto_sync": emby_auto_sync,
        "emby_paused": bool(emby_cfg.get("pause_new_batches", False)),
        "emby_staged_reeval_mode": str(emby_cfg.get("staged_reeval_mode") or "suggest_only"),
        "emby_last_auto_sync": emby_auto_state if isinstance(emby_auto_state, dict) else (telemetry.get("emby_last_auto_sync") or {}),
        "emby_staged_reeval": telemetry.get("emby_staged_reeval") or {},
        "snapshot_generated_at": telemetry["snapshot_generated_at"],
        "snapshot_cache": {
            "telemetry_cache_hit": tel_cache_hit,
            "inventory_cache_hit": inv_cache_hit,
            "telemetry_ttl_seconds": tel_ttl,
            "inventory_ttl_seconds": inv_ttl,
            "snapshot_age_seconds": snap_age_sec,
        },
        "roles_freshness": telemetry["roles_freshness"],
        "missing_roles": telemetry["missing_roles"],
        "policy_sync": telemetry["policy_sync"],
        "sources_health": telemetry["sources_health"],
        "image_hosts": telemetry["image_hosts"],
        "usage_buffer": telemetry["usage_buffer"],
        "queue": telemetry["queue"],
        "scheduler": telemetry["scheduler"],
        "adjudication_healing": telemetry["adjudication_healing"],
        "efficiency_metrics": telemetry["efficiency_metrics"],
        "douban_reduction": telemetry.get("douban_reduction") or {},
        "mediaflow_mapping": telemetry.get("mediaflow_mapping") or {},
        "emby_expansion_gate": telemetry.get("emby_expansion_gate") or {},
        "weekly_logs": {
            "logs_root": str(settings.logs_dir),
            "current_week": current_cst_week_key(),
        },
        "cache": cache.stats(),
        "storage": storage_stats,
        "diagnostics_timing": timing,
    }


@router.get("/dashboard/items")
async def dashboard_items(
    kind: Literal["failed", "pending", "verified"],
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=50),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """按需查看历史失败任务或当前正片季结论，不传原始异常、种子名和上游响应。"""
    offset = (page - 1) * page_size
    if kind == "failed":
        item = IngestJobItem
        active = item.__table__.alias("other_task")
        later_ok_tbl = item.__table__.alias("later_ok_task")
        in_progress = (
            select(1).select_from(active)
            .where(
                active.c.media_type == item.media_type,
                active.c.tmdb_id == item.tmdb_id,
                active.c.status.in_(("pending", "claimed")),
            ).exists()
        )
        later_succeeded = (
            select(1).select_from(later_ok_tbl)
            .where(
                later_ok_tbl.c.media_type == item.media_type,
                later_ok_tbl.c.tmdb_id == item.tmdb_id,
                later_ok_tbl.c.id > item.id,
                later_ok_tbl.c.status.in_(("succeeded", "partial")),
            ).exists()
        )
        quarantined_cand = (
            select(1).select_from(EmbyStagedCandidate)
            .where(
                EmbyStagedCandidate.media_type == item.media_type,
                EmbyStagedCandidate.tmdb_id == item.tmdb_id,
                EmbyStagedCandidate.status == "quarantined",
            ).exists()
        )
        stmt = (
            select(
                item.id.label("item_id"),
                item.job_id,
                item.media_type,
                item.tmdb_id,
                item.error_category,
                item.attempt_count,
                item.finished_at,
                item.result_summary["error_source"].as_string().label("source"),
                item.result_summary["http_status"].as_string().label("http_status"),
                item.result_summary["stage"].as_string().label("stage"),
                item.result_summary["app_version"].as_string().label("app_version"),
                Work.title,
                Work.sync_status,
                Work.needs_recheck,
                in_progress.label("active"),
                later_succeeded.label("later_succeeded"),
                quarantined_cand.label("quarantined"),
            )
            .select_from(item)
            .outerjoin(Work, and_(Work.media_type == item.media_type, Work.tmdb_id == item.tmdb_id))
            .where(item.status == "failed")
            .order_by(item.id.desc())
        )
        rows = (await session.execute(stmt.offset(offset).limit(page_size + 1))).mappings().all()
        out_items: list[dict[str, Any]] = []
        for r in rows[:page_size]:
            d = dict(r)
            ecat = str(d.get("error_category") or "failed")
            esrc = redact_sensitive_text(str(d.get("source") or "system"))[:32]
            hst = redact_sensitive_text(str(d.get("http_status") or "-"))[:16]
            stg = redact_sensitive_text(str(d.get("stage") or ""))[:48]
            has_work = d.get("sync_status") is not None
            is_ready_complete = bool(d.get("sync_status") == "ready" and d.get("needs_recheck") is False)
            is_later_ok = bool(d.get("later_succeeded"))
            is_active = bool(d.get("active"))
            is_quar = bool(d.get("quarantined"))
            if is_ready_complete or (has_work and is_later_ok):
                rec_state = "recovered_historical"
                rec_label = "已恢复（仅保留历史记录）"
            elif has_work:
                rec_state = "in_db_rechecking"
                rec_label = "已在库待复核"
            elif is_active:
                rec_state = "active_in_flight"
                rec_label = "在途处理中"
            elif is_quar or ecat == "not_found":
                rec_state = "quarantined_waiting_evidence"
                rec_label = "已隔离等待新证据"
            else:
                rec_state = "isolated_pending_diagnose"
                rec_label = "待按指纹复现单点重放"
            d["error_stage"] = stg
            d["error_fingerprint"] = f"{ecat}:{esrc}:{hst}" + (f":{stg}" if stg else "")
            d["reconcile_state"] = rec_state
            d["reconcile_label"] = rec_label
            out_items.append(d)
        return {"items": out_items, "has_more": len(rows) > page_size, "bulk_retry_allowed": False}
    else:
        sources = ("mediaflow_pt_verified",) if kind == "verified" else (
            "auto_priority_recheck", "mediaflow_pt_tentative_lower_bound",
        )
        stmt = (
            select(
                Work.title, Work.tmdb_id, Work.media_type, Work.needs_recheck, Work.next_check_at,
                Season.season_number, Season.total_episodes, Season.adjudication_source,
                Season.pt_evidence["pt_status"].as_string().label("pt_status"),
                Season.pt_evidence["tmdb"].as_string().label("tmdb"),
                Season.pt_evidence["douban"].as_string().label("douban"),
                Season.pt_evidence["observed_max_episode"].as_string().label("observed"),
            )
            .select_from(Season).join(Work, Work.id == Season.work_id)
            .where(
                Work.is_demo.is_(False), Season.season_number >= 1,
                Season.adjudication_source.in_(sources),
                func.coalesce(Season.field_locks["total_episodes"].as_boolean(), False).is_(False),
            )
            .order_by(Season.id.desc())
        )
    rows = (await session.execute(stmt.offset(offset).limit(page_size + 1))).mappings().all()
    return {"items": [dict(r) for r in rows[:page_size]], "has_more": len(rows) > page_size}


@router.get("/dashboard/pt-audit")
async def dashboard_pt_audit(
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """只读输出存量 PT 集数确认与待确认季的保留/可疑/需重新取证/锁定跳过清单，不改动数据库。"""
    return await audit_existing_pt_seasons(session)


@router.get("/dashboard/source-history")
async def dashboard_source_history(
    source: Literal["tmdb", "douban", "bangumi", "neodb"],
    range: Literal["1h", "6h", "available"] = Query(default="6h"),
    _admin: AdminUser = Depends(require_admin),
) -> dict[str, Any]:
    """按需读取单个核心数据源的巡检历史请求量与保护状态（有界解析最近两周归档，不阻塞主总览刷新）。"""
    logs_root = get_settings().logs_dir
    return await asyncio.to_thread(
        query_source_patrol_history,
        logs_root,
        source=source,
        range_key=range,
    )


@router.get("/dashboard/backlog-history")
async def dashboard_backlog_history(
    range: Literal["6h", "24h", "available"] = Query(default="24h"),
    _admin: AdminUser = Depends(require_admin),
) -> dict[str, Any]:
    """按需读取全库积压巡检三线历史趋势（待复核总量 / 按计划已到期 / 全队列等待去重，零额外 DB 查询）。"""
    logs_root = get_settings().logs_dir
    return await asyncio.to_thread(
        query_backlog_patrol_history,
        logs_root,
        range_key=range,
    )


@router.get("/dashboard/gap-breakdown")
async def dashboard_gap_breakdown(
    limit_samples: int = Query(default=20, ge=0, le=100),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """
    v1.2.14 P1-1 / P1-4 按需钻取（零主总览轮询开销）：
    - 输出“来源 × 缺口种类 × 年龄分桶（0-6h / 6-24h / 24-48h / 48-72h / >72h）”，分开普通补资料与长期集数争议并计算 P50/P95；
    - 输出“首次计划 × 当前排期”延迟样本与下次允许时间/退避原因；
    - 输出今日作品级守恒对账（期初 + 首次进入 + 重开 - 恢复 ± 范围变动 = 期末）。
    """
    from math import ceil

    now = utcnow()
    rows = (
        await session.execute(
            select(
                WorkRecheckGap.source,
                WorkRecheckGap.resource_kind,
                WorkRecheckGap.status,
                WorkRecheckGap.reason,
                WorkRecheckGap.work_id,
                WorkRecheckGap.opened_at,
                WorkRecheckGap.created_at,
                WorkRecheckGap.next_allowed_at,
            )
            .join(Work, Work.id == WorkRecheckGap.work_id)
            .where(
                Work.is_demo.is_(False),
                Work.needs_recheck.is_(True),
                WorkRecheckGap.status.in_(("open", "paused")),
            )
        )
    ).all()

    def _age_bucket(hours_f: float) -> str:
        if hours_f < 6.0:
            return "0_6h"
        if hours_f < 24.0:
            return "6_24h"
        if hours_f < 48.0:
            return "24_48h"
        if hours_f < 72.0:
            return "48_72h"
        return "gt_72h"

    def _pct(vals: list[float], p: float) -> float | None:
        if not vals:
            return None
        sv = sorted(vals)
        idx = min(len(sv) - 1, max(0, ceil(len(sv) * p) - 1))
        return round(sv[idx], 1)

    grouped: dict[tuple[str, str, str], dict[str, Any]] = {}
    regular_ages_h: list[float] = []
    dispute_ages_h: list[float] = []
    regular_buckets = {"0_6h": 0, "6_24h": 0, "24_48h": 0, "48_72h": 0, "gt_72h": 0}
    dispute_buckets = {"0_6h": 0, "6_24h": 0, "24_48h": 0, "48_72h": 0, "gt_72h": 0}

    for g_src, g_rk, g_st, g_rsn, g_wid, g_open, g_creat, g_next in rows:
        src_s = str(g_src or "unknown")
        rk_s = str(g_rk or "unknown")
        st_s = str(g_st or "open")
        is_disp = rk_s == "episode_dispute"
        ref_open = g_open or g_creat
        if ref_open is not None:
            ro_utc = ref_open.replace(tzinfo=now.tzinfo) if ref_open.tzinfo is None else ref_open.astimezone(now.tzinfo)
            age_h = max(0.0, (now - ro_utc).total_seconds() / 3600.0)
        else:
            age_h = 0.0
        b_key = _age_bucket(age_h)
        if is_disp:
            dispute_ages_h.append(age_h)
            dispute_buckets[b_key] += 1
        else:
            regular_ages_h.append(age_h)
            regular_buckets[b_key] += 1

        gk = (src_s, rk_s, st_s)
        entry = grouped.get(gk)
        if entry is None:
            entry = {
                "source": src_s,
                "resource_kind": rk_s,
                "status": st_s,
                "is_dispute": is_disp,
                "gap_items": 0,
                "_works": set(),
                "gated_items": 0,
                "age_buckets": {"0_6h": 0, "6_24h": 0, "24_48h": 0, "48_72h": 0, "gt_72h": 0},
                "_reasons": {},
                "earliest_next_allowed_at": None,
            }
            grouped[gk] = entry
        entry["gap_items"] += 1
        entry["_works"].add(int(g_wid))
        entry["age_buckets"][b_key] += 1
        rsn_s = str(g_rsn or "")
        if rsn_s:
            entry["_reasons"][rsn_s] = int(entry["_reasons"].get(rsn_s, 0)) + 1
        if g_next is not None:
            gn_utc = g_next if g_next.tzinfo is not None else g_next.replace(tzinfo=now.tzinfo)
            if gn_utc > now:
                entry["gated_items"] += 1
                gn_iso = gn_utc.isoformat()
                if entry["earliest_next_allowed_at"] is None or gn_iso < entry["earliest_next_allowed_at"]:
                    entry["earliest_next_allowed_at"] = gn_iso

    matrix_out: list[dict[str, Any]] = []
    for entry in sorted(grouped.values(), key=lambda x: (-int(x["gap_items"]), x["source"], x["resource_kind"])):
        reasons_map: dict[str, int] = entry.pop("_reasons")
        works_set: set[int] = entry.pop("_works")
        top_reason = max(reasons_map.items(), key=lambda kv: kv[1])[0] if reasons_map else ""
        matrix_out.append(
            {
                **entry,
                "works_count": len(works_set),
                "top_reason": top_reason,
            }
        )

    plan_samples: list[dict[str, Any]] = []
    if limit_samples > 0:
        sample_works = (
            await session.execute(
                select(
                    Work.id,
                    Work.media_type,
                    Work.tmdb_id,
                    Work.title,
                    Work.category_group,
                    Work.first_due_at,
                    Work.next_check_at,
                )
                .where(
                    Work.is_demo.is_(False),
                    Work.needs_recheck.is_(True),
                    Work.first_due_at.is_not(None),
                    Work.first_due_at <= now,
                    Work.next_check_at.is_not(None),
                    Work.next_check_at > now,
                )
                .order_by(Work.first_due_at.asc(), Work.id.asc())
                .limit(limit_samples)
            )
        ).all()
        sw_ids = [int(r[0]) for r in sample_works]
        sw_gaps: dict[int, list[tuple[str, str, str, Any]]] = {}
        if sw_ids:
            sw_g_rows = (
                await session.execute(
                    select(
                        WorkRecheckGap.work_id,
                        WorkRecheckGap.source,
                        WorkRecheckGap.resource_kind,
                        WorkRecheckGap.reason,
                        WorkRecheckGap.next_allowed_at,
                    ).where(
                        WorkRecheckGap.work_id.in_(sw_ids),
                        WorkRecheckGap.status.in_(("open", "paused")),
                    )
                )
            ).all()
            for wid_i, gs, grk, grsn, gna in sw_g_rows:
                sw_gaps.setdefault(int(wid_i), []).append((str(gs), str(grk), str(grsn or ""), gna))
        for wid_i, w_mt, w_tid, w_title, w_cat, w_fd, w_nc in sample_works:
            g_list = sw_gaps.get(int(wid_i)) or []
            reasons_short = [f"{gs}.{grk}({grsn})" for gs, grk, grsn, _ in g_list[:3]]
            plan_samples.append(
                {
                    "media_type": str(w_mt),
                    "tmdb_id": int(w_tid),
                    "title": str(w_title or ""),
                    "category_group": str(w_cat or "tv"),
                    "first_due_at": w_fd.isoformat() if w_fd else None,
                    "next_check_at": w_nc.isoformat() if w_nc else None,
                    "blocking_gaps": reasons_short,
                }
            )

    conservation = await reconcile_daily_work_conservation(session, now=now)
    return {
        "as_of": now.isoformat(),
        "matrix": matrix_out,
        "age_summary": {
            "regular": {
                "total_gaps": len(regular_ages_h),
                "buckets": regular_buckets,
                "p50_hours": _pct(regular_ages_h, 0.50),
                "p95_hours": _pct(regular_ages_h, 0.95),
            },
            "dispute": {
                "total_gaps": len(dispute_ages_h),
                "buckets": dispute_buckets,
                "p50_hours": _pct(dispute_ages_h, 0.50),
                "p95_hours": _pct(dispute_ages_h, 0.95),
            },
        },
        "planned_due_deferred_samples": plan_samples,
        "conservation_today": conservation,
    }


@router.get("/dashboard/mediaflow-mapping-stats")
async def dashboard_mediaflow_mapping_stats(
    sample_limit: int = Query(default=100, ge=0, le=500),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """只读输出 MediaFlow 同机映射协同运行统计与库内待豆瓣搜索目标脱敏清单（P1 并行覆盖率基线，零外部调用）。"""
    from app.services.mediaflow_metadata import build_douban_search_need_summary, get_mediaflow_mapping_stats

    rt = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    need_summary = await build_douban_search_need_summary(session, sample_limit=sample_limit)
    return {
        "mapping_stats": get_mediaflow_mapping_stats(rt),
        "search_need_baseline": need_summary,
    }


@router.get("/cluster-health")
async def admin_cluster_health(_admin: AdminUser = Depends(require_admin)) -> dict[str, Any]:
    """管理端完整集群健康诊断（含脱敏错误与服务元数据，需管理员鉴权）"""
    settings = get_settings()
    ident = settings.effective_build_identity()
    data = await read_cluster_health(include_private_details=True)
    return {
        "service": "mediadb",
        "version": APP_VERSION,
        "slot": ident["slot"],
        "release_tag": ident["release_tag"],
        "build_commit": ident["build_commit"],
        **data,
    }


# ==================== 3. 影视资料库检索、豆瓣风详情与按需维护 ====================

@router.get("/works")
async def admin_list_works(
    q: str = Query(default=""),
    category_group: str | None = Query(default=None),
    sub_category: str | None = Query(default=None),
    media_type: str | None = Query(default=None),
    work_status: str | None = Query(default=None),
    recheck_filter: str | None = Query(default=None),
    year_band: str | None = Query(default=None),
    sort_by: str = Query(default="updated_desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=24, ge=1, le=100),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    rows, total = await search_works_local(
        session,
        q,
        media_type=media_type,
        category_group=category_group,
        sub_category=sub_category,
        work_status=work_status,
        recheck_filter=recheck_filter,
        year_band=year_band,
        sort_by=sort_by,
        page=page,
        page_size=page_size,
    )
    breakdown = await _compute_category_breakdown(session)
    # 管理台与浏览器同源，海报/头像一律返回相对路径 /posters/...，避免 public_base_url 为内网 IP 或协议不一致时裂图
    items = await serialize_works_batch(session, rows, "", include_seasons=True, include_admin_fields=True)
    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "category_breakdown": breakdown,
        "items": items,
    }


@router.post("/works/fetch")
async def admin_fetch_work(
    body: FetchWorkRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """输入真实 TMDB ID 或粘贴 TMDB 链接即时拉取建档（自动识别电影/剧集，免预先手选类型）"""
    mt = body.media_type
    tid = body.tmdb_id
    raw_s = body.raw_input.strip()
    if raw_s:
        parsed_one = parse_single_tmdb_input(raw_s, media_type_hint=mt)
        if not parsed_one:
            if "http://" in raw_s.lower() or "https://" in raw_s.lower():
                raise HTTPException(
                    status_code=400,
                    detail="仅支持粘贴 TMDB 官方链接（如 https://www.themoviedb.org/tv/304083 或 /movie/129）或直接输入正整数 TMDB ID",
                )
            raise HTTPException(status_code=400, detail="未识别到有效的正整数 TMDB ID 或 TMDB 链接")
        mt, tid = parsed_one
    if not tid or tid < 1:
        raise HTTPException(status_code=400, detail="请输入有效的正整数 TMDB ID 或粘贴 TMDB 链接")

    try:
        if mt == "auto":
            sources_cfg = await get_setting_value(session, "sources_config") or build_default_sources_config()
            existing_rows = list(
                (await session.scalars(select(Work.media_type).where(Work.tmdb_id == tid))).all()
            )
            existing_types = set(existing_rows)
            await session.commit()  # 释放数据库事务再发起外部探测

            tmdb_client = TMDBClient(sources_cfg)
            candidates = await tmdb_client.probe_media_candidates(tid)
            if not candidates:
                raise HTTPException(
                    status_code=404,
                    detail=f"TMDB 未找到 ID={tid} 对应的电影或剧集，请核对 TMDB ID 或直接粘贴 TMDB 链接",
                )
            for c in candidates:
                c["already_in_db"] = c["media_type"] in existing_types

            if len(candidates) == 1:
                mt = candidates[0]["media_type"]
            else:
                c0, c1 = candidates[0], candidates[1]
                c1_is_empty_stub = c1["vote_count"] == 0 and not c1["overview"] and not c1["poster_url"]
                c0_has_substance = c0["vote_count"] >= 3 or bool(c0["overview"] and c0["poster_url"])
                if body.on_conflict == "auto" or (c1_is_empty_stub and c0_has_substance):
                    mt = c0["media_type"]
                else:
                    return {
                        "ok": False,
                        "ambiguous": True,
                        "tmdb_id": tid,
                        "candidates": candidates,
                    }

        if body.wait_full:
            await session.commit()
            res = await enrich_work_full(mt, tid)
            work = await session.scalar(select(Work).where(Work.media_type == mt, Work.tmdb_id == tid))
            return {"ok": True, "work_id": work.id if work else None, "media_type": mt, "tmdb_id": tid, "result": res}

        work = await fast_fetch_tmdb_skeleton(session, mt, tid, enqueue_enrich=True)
        return {"ok": True, "work_id": work.id, "media_type": mt, "tmdb_id": work.tmdb_id, "sync_status": work.sync_status}
    except SourceFetchError as exc:
        if exc.status_code == 404:
            kind_label = "电影 (movie)" if mt == "movie" else "电视剧/动漫 (tv)"
            raise HTTPException(
                status_code=404,
                detail=f"TMDB 未找到该{kind_label} ID={tid}，请核对 TMDB ID 或直接粘贴 TMDB 链接",
            ) from exc
        if exc.status_code == 429 or exc.is_blocked:
            raise HTTPException(status_code=429, detail=str(exc)) from exc
        raise HTTPException(status_code=502, detail=f"抓取外部源失败: {exc}") from exc
    except CircuitOpenError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc


async def _read_upload_bounded(upload: UploadFile, max_bytes: int) -> bytes:
    """分块限流读取上传文件，超限时立即返回 HTTP 413 防内存耗尽"""
    buf = bytearray()
    chunk_size = 65536
    while True:
        chunk = await upload.read(chunk_size)
        if not chunk:
            break
        buf.extend(chunk)
        if len(buf) > max_bytes:
            limit_mb = max(1, max_bytes // (1024 * 1024))
            raise HTTPException(
                status_code=413,
                detail=f"上传文件体积超出安全上限（最大 {limit_mb} MB）",
            )
    return bytes(buf)


async def _serialize_work_snapshots(
    session: AsyncSession,
    work: Work,
    *,
    include_raw: bool = False,
) -> list[dict[str, Any]]:
    anime_flag = bool(work.is_anime or work.category_group == "anime")
    snaps = list(
        (
            await session.scalars(
                select(SourceSnapshot)
                .where(SourceSnapshot.work_id == work.id)
                .order_by(SourceSnapshot.season_number.asc(), SourceSnapshot.source.asc())
            )
        ).all()
    )
    out: list[dict[str, Any]] = []
    for s in snaps:
        if not anime_flag and s.source == "bangumi":
            continue
        item: dict[str, Any] = {
            "season_number": s.season_number,
            "source": s.source,
            "external_id": s.external_id,
            "payload_sha256": s.payload_sha256 or "",
            "normalized_data": s.normalized_data or {},
            "has_raw_payload": bool(s.raw_payload),
            "fetched_at": s.fetched_at.isoformat(),
            "last_checked_at": s.last_checked_at.isoformat(),
        }
        if include_raw:
            item["raw_payload"] = s.raw_payload or {}
        out.append(item)
    return out


async def _apply_manual_work_credits(
    session: AsyncSession,
    work: Work,
    cleaned_credits: list[dict[str, Any]],
) -> bool:
    """
    安全更新单部作品的演职员与声优关联表（导演 / 编剧 / 主演与配音角色）：
    - 仅在该人物被本作品独占（或原名一致的中文译名修正）时原地更新 Person，
      若该 Person 被其他作品共享且管理员改成了不同姓名，则自动匹配或新建独立 Person，绝不污染其他作品演职员；
    - 无实际差异时返回 False，避免空转递增 data_version。
    """
    cur_rows = (
        await session.execute(
            select(WorkCredit, Person)
            .join(Person, Person.id == WorkCredit.person_id)
            .where(WorkCredit.work_id == work.id)
            .order_by(WorkCredit.display_order.asc(), WorkCredit.id.asc())
        )
    ).all()
    before_sig = [
        (wc.credit_type, p.name, p.original_name or "", wc.role_name or "")
        for wc, p in cur_rows
    ]

    desired_slots: dict[tuple[str, int], dict[str, Any]] = {}
    ordered_keys: list[tuple[str, int]] = []

    for idx, entry in enumerate(cleaned_credits):
        ctype = entry["credit_type"]
        name = entry["name"]
        orig_name = entry["original_name"]
        role_name = entry["role_name"]
        pid = entry.get("person_id")

        person: Person | None = None
        if pid:
            cand = await session.get(Person, int(pid))
            if cand is not None:
                other_cnt = int(
                    await session.scalar(
                        select(func.count(func.distinct(WorkCredit.work_id))).where(
                            WorkCredit.person_id == cand.id,
                            WorkCredit.work_id != work.id,
                        )
                    )
                    or 0
                )
                if cand.name == name:
                    person = cand
                    if orig_name != (cand.original_name or "") and (other_cnt == 0 or not cand.original_name):
                        cand.original_name = orig_name
                else:
                    has_ext_pid = bool(cand.tmdb_person_id or cand.bangumi_person_id or cand.douban_person_id)
                    same_orig = bool(orig_name and orig_name == (cand.original_name or ""))
                    if other_cnt == 0 and (not has_ext_pid or same_orig):
                        cand.name = name
                        cand.original_name = orig_name
                        person = cand

        if person is None:
            matches = list((await session.scalars(select(Person).where(Person.name == name).limit(5))).all())
            if orig_name:
                person = (
                    next((m for m in matches if (m.original_name or "") == orig_name), None)
                    or next((m for m in matches if not m.original_name), None)
                )
            else:
                person = matches[0] if matches else None
            if person is None:
                person = Person(name=name, original_name=orig_name)
                session.add(person)
                await session.flush()
            elif orig_name and not person.original_name:
                person.original_name = orig_name

        slot_key = (ctype, int(person.id))
        if slot_key in desired_slots:
            prev_role = desired_slots[slot_key]["role_name"]
            if role_name and role_name not in prev_role.split(" / ") and ctype == "cast":
                desired_slots[slot_key]["role_name"] = f"{prev_role} / {role_name}" if prev_role else role_name
            continue
        desired_slots[slot_key] = {
            "person": person,
            "person_id": int(person.id),
            "credit_type": ctype,
            "role_name": role_name,
            "display_order": len(ordered_keys),
        }
        ordered_keys.append(slot_key)

    after_sig = [
        (
            desired_slots[k]["credit_type"],
            desired_slots[k]["person"].name,
            desired_slots[k]["person"].original_name or "",
            desired_slots[k]["role_name"],
        )
        for k in ordered_keys
    ]
    if after_sig == before_sig:
        return False

    existing_map: dict[tuple[str, int], WorkCredit] = {}
    to_delete_ids: list[int] = []
    for wc, _p in cur_rows:
        key = (wc.credit_type, int(wc.person_id))
        if key in existing_map or key not in desired_slots:
            to_delete_ids.append(int(wc.id))
        else:
            existing_map[key] = wc

    if to_delete_ids:
        await session.execute(delete(WorkCredit).where(WorkCredit.id.in_(to_delete_ids)))

    for key in ordered_keys:
        target = desired_slots[key]
        wc = existing_map.get(key)
        if wc is None:
            session.add(
                WorkCredit(
                    work_id=work.id,
                    person_id=target["person_id"],
                    credit_type=target["credit_type"],
                    role_name=target["role_name"],
                    display_order=target["display_order"],
                )
            )
        else:
            wc.role_name = target["role_name"]
            wc.display_order = target["display_order"]

    await session.flush()
    return True


@router.get("/works/{work_id}")
async def admin_get_work_detail(
    work_id: int,
    include_episodes: Literal["all", "current", "none"] = Query(default="all"),
    season_number: int | None = Query(default=None),
    include_snapshots: bool = Query(default=True),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")

    load_episodes = include_episodes != "none"
    target_ep_season: int | None = None
    if include_episodes == "current":
        if season_number is not None:
            target_ep_season = season_number
        elif work.media_type == "tv":
            s_nums = list(
                (
                    await session.scalars(
                        select(Season.season_number)
                        .where(Season.work_id == work.id)
                        .order_by(Season.season_number.asc())
                    )
                ).all()
            )
            if s_nums:
                target_ep_season = next((n for n in s_nums if n >= 1), s_nums[0])
            else:
                load_episodes = False
        else:
            load_episodes = False

    data = await serialize_work_full(
        session,
        work,
        "",
        include_seasons=True,
        include_episodes=load_episodes,
        episodes_season_number=target_ep_season,
        include_cast=True,
        include_episode_groups=True,
        include_admin_fields=True,
    )

    if include_episodes == "all":
        data["loaded_episode_seasons"] = [s["season_number"] for s in data.get("seasons") or []]
    elif load_episodes and target_ep_season is not None:
        data["loaded_episode_seasons"] = [target_ep_season]
    else:
        data["loaded_episode_seasons"] = []

    if include_snapshots:
        data["source_snapshots"] = await _serialize_work_snapshots(session, work)
        data["source_snapshots_loaded"] = True
    else:
        data["source_snapshots_loaded"] = False
    return data


@router.get("/works/{work_id}/seasons/{season_number}/episodes")
async def admin_get_season_episodes(
    work_id: int,
    season_number: int,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    season = await session.scalar(
        select(Season).where(Season.work_id == work_id, Season.season_number == season_number)
    )
    if season is None:
        raise HTTPException(status_code=404, detail="单季不存在")
    eps = list(
        (
            await session.scalars(
                select(Episode)
                .where(Episode.work_id == work_id, Episode.season_number == season_number)
                .order_by(Episode.episode_number.asc())
            )
        ).all()
    )
    return {
        "work_id": work_id,
        "season_number": season_number,
        "episodes": [serialize_episode(e) for e in eps],
    }


@router.get("/works/{work_id}/snapshots")
async def admin_get_work_snapshots(
    work_id: int,
    include_raw: bool = Query(default=False, description="是否一并返回各源原始响应 raw_payload"),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    return {
        "work_id": work_id,
        "include_raw": include_raw,
        "source_snapshots": await _serialize_work_snapshots(session, work, include_raw=include_raw),
    }


@router.patch("/works/{work_id}")
async def admin_patch_work(
    work_id: int,
    body: WorkPatchRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    if body.expected_data_version is not None and int(work.data_version) != int(body.expected_data_version):
        raise HTTPException(
            status_code=409,
            detail=f"作品已被其他任务或管理员更新（当前版本 v{work.data_version}，提交基线 v{body.expected_data_version}），请刷新后重试",
        )

    editable = {
        "title", "original_title", "en_title", "aliases", "sort_title", "is_anime",
        "category_group", "sub_category",
        "first_air_date", "release_year", "work_status", "end_date", "overview", "tagline",
        "genres", "tags", "origin_country", "original_language", "episode_run_time",
        "community_rating", "content_rating", "studios", "seasons_present",
        "theatrical_date", "digital_date", "physical_date", "credits",
    }
    valid_statuses = {"ended", "returning", "upcoming", "unknown"}
    valid_credit_types = {"director", "writer", "cast"}
    date_fields = {"first_air_date", "end_date", "theatrical_date", "digital_date", "physical_date"}
    str_fields = {"original_title", "en_title", "sort_title", "overview", "tagline", "original_language", "content_rating"}
    str_list_fields = {"aliases", "genres", "tags", "origin_country", "studios"}

    unknown_fields = [k for k in body.updates if k not in editable]
    if unknown_fields:
        raise HTTPException(status_code=422, detail=f"包含不支持编辑的字段: {', '.join(sorted(unknown_fields))}")

    prev_category_for_event = str(work.category_group or "tv")
    prev_recheck_for_event = bool(work.needs_recheck)
    locks = dict(work.field_locks or {})
    effective_locks = {k: v for k, v in locks.items() if k not in body.unlock_fields}

    # 先完整校验与规范化所有输入，任何非法输入直接返回 422，绝不落库或增加版本
    normalized: dict[str, Any] = {}
    for k, v in body.updates.items():
        if k == "title":
            if not isinstance(v, str) or not v.strip():
                raise HTTPException(status_code=422, detail="简体中文主标题不能为空")
            normalized[k] = v.strip()
        elif k in str_fields:
            if v is not None and not isinstance(v, str):
                raise HTTPException(status_code=422, detail=f"字段 {k} 必须为字符串")
            normalized[k] = (v or "").strip()
        elif k == "is_anime":
            if not isinstance(v, bool):
                raise HTTPException(status_code=422, detail="字段 is_anime 必须为布尔值")
            normalized[k] = v
        elif k == "work_status":
            if not isinstance(v, str) or v not in valid_statuses:
                raise HTTPException(status_code=422, detail=f"无效的 work_status: {v!r}，可选值: {sorted(valid_statuses)}")
            normalized[k] = v
        elif k == "category_group":
            if not isinstance(v, str) or v not in CATEGORY_TREE:
                raise HTTPException(status_code=422, detail=f"无效的一级分类 category_group: {v!r}")
            normalized[k] = v
        elif k == "sub_category":
            if not isinstance(v, str) or not v.strip():
                raise HTTPException(status_code=422, detail="二级子分类 sub_category 不能为空")
            normalized[k] = v.strip()
        elif k in date_fields:
            if v is None or (isinstance(v, str) and not v.strip()):
                normalized[k] = None
            else:
                if not isinstance(v, str):
                    raise HTTPException(status_code=422, detail=f"日期字段 {k} 必须为 YYYY-MM-DD 字符串")
                parsed = parse_date_safe(v)
                if parsed is None:
                    raise HTTPException(status_code=422, detail=f"日期字段 {k} 格式无效: {v!r}")
                normalized[k] = parsed
        elif k == "episode_run_time":
            if v is None or v == "":
                normalized[k] = None
            elif isinstance(v, bool) or not isinstance(v, int) or v <= 0 or v > 1440:
                raise HTTPException(status_code=422, detail="片长 episode_run_time 必须为 1~1440 的整数或留空")
            else:
                normalized[k] = v
        elif k == "community_rating":
            if v is None or v == "":
                normalized[k] = None
            elif isinstance(v, bool) or not isinstance(v, (int, float)) or float(v) < 0.0 or float(v) > 10.0:
                raise HTTPException(status_code=422, detail="评分 community_rating 必须在 0~10 之间或留空")
            else:
                normalized[k] = round(float(v), 2)
        elif k in str_list_fields:
            if not isinstance(v, list):
                raise HTTPException(status_code=422, detail=f"字段 {k} 必须为字符串数组")
            cleaned_list: list[str] = []
            for item in v:
                if not isinstance(item, str):
                    raise HTTPException(status_code=422, detail=f"字段 {k} 列表元素必须为字符串")
                s = item.strip()
                if not s:
                    continue
                if k == "origin_country":
                    s = s.upper()
                if s not in cleaned_list:
                    cleaned_list.append(s)
            normalized[k] = cleaned_list
        elif k == "seasons_present":
            if not isinstance(v, list) or any(isinstance(x, bool) or not isinstance(x, int) or x < 0 for x in v):
                raise HTTPException(status_code=422, detail="seasons_present 必须为非负整数数组")
            normalized[k] = sorted(set(v))
        elif k == "release_year":
            if v is None or v == "":
                normalized[k] = None
            elif isinstance(v, bool) or not isinstance(v, int) or v < 1870 or v > 2100:
                raise HTTPException(status_code=422, detail="年份 release_year 必须为 1870~2100 的整数或留空")
            else:
                normalized[k] = v
        elif k == "credits":
            if not isinstance(v, list) or len(v) > 80:
                raise HTTPException(status_code=422, detail="演职员列表 credits 必须为不超过 80 项的数组")
            cleaned_credits: list[dict[str, Any]] = []
            for idx, item in enumerate(v):
                if not isinstance(item, dict):
                    raise HTTPException(status_code=422, detail=f"演职员第 {idx + 1} 项格式无效")
                ctype = str(item.get("credit_type") or "cast").strip()
                if ctype not in valid_credit_types:
                    raise HTTPException(status_code=422, detail=f"演职员第 {idx + 1} 项职务无效: {ctype!r}")
                cname = str(item.get("name") or "").strip()
                if not cname or len(cname) > 120:
                    raise HTTPException(status_code=422, detail=f"演职员第 {idx + 1} 项姓名不能为空且不超过 120 字")
                corig = str(item.get("original_name") or "").strip()[:160]
                crole = str(item.get("role_name") or "").strip()[:160]
                raw_pid = item.get("person_id")
                pid_val: int | None = None
                if raw_pid not in (None, ""):
                    if isinstance(raw_pid, bool) or not isinstance(raw_pid, int) or raw_pid <= 0:
                        raise HTTPException(status_code=422, detail=f"演职员第 {idx + 1} 项 person_id 无效")
                    pid_val = raw_pid
                cleaned_credits.append(
                    {
                        "person_id": pid_val,
                        "credit_type": ctype,
                        "name": cname,
                        "original_name": corig,
                        "role_name": crole,
                    }
                )
            normalized[k] = cleaned_credits

    target_cg = normalized.get("category_group", work.category_group)
    target_sub = normalized.get("sub_category", work.sub_category)
    if "sub_category" in normalized and not is_valid_category(target_cg, target_sub):
        raise HTTPException(
            status_code=422,
            detail=f"二级子分类 {target_sub!r} 不属于一级分类 {target_cg!r}",
        )
    if "category_group" in normalized and "sub_category" not in normalized:
        if not is_valid_category(target_cg, work.sub_category) and effective_locks.get("sub_category"):
            raise HTTPException(
                status_code=422,
                detail="当前 sub_category 已锁定且不属于新的一级分类，请同时修改或先解锁 sub_category",
            )
    if "category_group" in normalized and "is_anime" in normalized:
        if normalized["category_group"] == "anime" and not normalized["is_anime"]:
            raise HTTPException(status_code=422, detail="category_group=anime 与 is_anime=false 存在矛盾")
        if normalized["category_group"] == "tv" and normalized["is_anime"]:
            raise HTTPException(status_code=422, detail="category_group=tv 与 is_anime=true 存在矛盾")

    changed_fields: list[str] = []
    for k, val in normalized.items():
        if k == "credits":
            continue
        if getattr(work, k) != val:
            setattr(work, k, val)
            changed_fields.append(k)
            if k == "first_air_date" and "release_year" not in normalized and not effective_locks.get("release_year"):
                derived_year = val.year if val else None
                if work.release_year != derived_year:
                    work.release_year = derived_year
        if body.lock_updated_fields:
            locks[k] = True

    if "credits" in normalized:
        credits_changed = await _apply_manual_work_credits(session, work, normalized["credits"])
        if credits_changed:
            changed_fields.append("credits")
        if body.lock_updated_fields:
            locks["credits"] = True

    for uf in body.unlock_fields:
        locks.pop(uf, None)
    locks_changed = locks != dict(work.field_locks or {})
    work.field_locks = locks

    if "category_group" in changed_fields and "is_anime" not in normalized and not locks.get("is_anime"):
        if work.category_group == "anime" and not work.is_anime:
            work.is_anime = True
            changed_fields.append("is_anime")
        elif work.category_group == "tv" and work.is_anime:
            work.is_anime = False
            changed_fields.append("is_anime")

    if "title" in changed_fields and "sort_title" not in normalized and not locks.get("sort_title"):
        new_sort = make_sort_title(work.title)
        if work.sort_title != new_sort:
            work.sort_title = new_sort
            changed_fields.append("sort_title")

    # 仅在分类依赖字段变化时按统一入口重算分类，且严格尊重已锁定分类字段
    classification_inputs = {"is_anime", "origin_country", "original_language", "genres", "tags", "episode_run_time"}
    should_reclassify = (
        any(k in classification_inputs for k in changed_fields)
        or ("category_group" in changed_fields and "sub_category" not in normalized)
    )
    if should_reclassify:
        prev_cg, prev_sub = work.category_group, work.sub_category
        runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
        new_cg, new_sub = apply_work_classification(work, runtime_cfg=runtime_cfg, respect_locks=True)
        if new_cg != prev_cg and "category_group" not in changed_fields:
            changed_fields.append("category_group")
        if new_sub != prev_sub and "sub_category" not in changed_fields:
            changed_fields.append("sub_category")

    # 若当前作品变为非动漫，停止让 Bangumi 评分参与展示，但保留历史原始 SourceSnapshot 证据以防误切丢证
    if not (work.is_anime or work.category_group == "anime") and any(
        k in changed_fields for k in ("is_anime", "category_group", "genres")
    ):
        if isinstance(work.multi_ratings, dict) and "bangumi" in work.multi_ratings:
            work.multi_ratings = {k: v for k, v in work.multi_ratings.items() if k != "bangumi"}

    if "work_status" in changed_fields:
        all_seasons = list((await session.scalars(select(Season).where(Season.work_id == work.id))).all())
        runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
        work.next_check_at = compute_next_check_at(work, all_seasons, runtime_cfg.get("scheduler") or {})

    if changed_fields:
        cur_category_after_edit = str(work.category_group or "tv")
        if not work.is_demo and cur_category_after_edit != prev_category_for_event:
            await record_work_state_event(
                session,
                event_type="recategorize",
                work_id=int(work.id),
                media_type=work.media_type,
                tmdb_id=int(work.tmdb_id),
                category_group=cur_category_after_edit,
                before_category=prev_category_for_event,
                before_sync_status=str(work.sync_status or ""),
                after_sync_status=str(work.sync_status or ""),
                before_needs_recheck=prev_recheck_for_event,
                after_needs_recheck=bool(work.needs_recheck),
                trigger_type="admin_patch_work",
                reason=f"{prev_category_for_event}->{cur_category_after_edit}",
            )
        await sync_search_document(session, work)
        await record_work_change(session, work, "manual_edit", f"更新作品资料: {changed_fields}")
        await session.commit()
        await cache.delete_prefix(f"work:{work.media_type}:{work.tmdb_id}")
    elif locks_changed:
        await session.commit()
        await cache.delete_prefix(f"work:{work.media_type}:{work.tmdb_id}")

    return {
        "ok": True,
        "changed_fields": changed_fields,
        "field_locks": work.field_locks,
        "data_version": work.data_version,
    }


@router.delete("/works/{work_id}")
async def admin_delete_work(
    work_id: int,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    mt, tid = work.media_type, work.tmdb_id
    poster_rel = work.poster_local_path
    if not work.is_demo:
        await capture_daily_opening_before_mutation(session, captured_by="api_delete_work")
        await record_work_state_event(
            session,
            event_type="delete",
            work_id=int(work.id),
            media_type=work.media_type,
            tmdb_id=int(work.tmdb_id),
            category_group=str(work.category_group or "tv"),
            before_category=str(work.category_group or "tv"),
            before_sync_status=str(work.sync_status or ""),
            after_sync_status="deleted",
            before_needs_recheck=bool(work.needs_recheck),
            after_needs_recheck=False,
            trigger_type="admin_delete_work",
            reason="manual_delete",
        )
    seq = await record_work_deleted(session, work)
    await session.delete(work)
    await session.commit()
    delete_local_poster(poster_rel)
    await cache.delete_prefix(f"work:{mt}:{tid}")
    return {"ok": True, "deleted_seq": seq}


@router.patch("/works/{work_id}/seasons/{season_number}")
async def admin_patch_season(
    work_id: int,
    season_number: int,
    body: SeasonPatchRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    season = await session.scalar(select(Season).where(Season.work_id == work_id, Season.season_number == season_number))
    if season is None:
        raise HTTPException(status_code=404, detail="单季不存在")

    editable = {
        "season_name", "season_overview", "season_air_date", "total_episodes",
        "season_broadcast_status", "continuing_announcement",
    }
    valid_broadcast_statuses = {"finished", "airing", "upcoming", "unknown"}
    unknown_fields = [k for k in body.updates if k not in editable]
    if unknown_fields:
        raise HTTPException(status_code=422, detail=f"包含不支持编辑的单季字段: {', '.join(sorted(unknown_fields))}")

    normalized: dict[str, Any] = {}
    for k, v in body.updates.items():
        if k in ("season_name", "season_overview"):
            if v is not None and not isinstance(v, str):
                raise HTTPException(status_code=422, detail=f"字段 {k} 必须为字符串")
            normalized[k] = (v or "").strip()
        elif k == "season_air_date":
            if v is None or (isinstance(v, str) and not v.strip()):
                normalized[k] = None
            else:
                if not isinstance(v, str):
                    raise HTTPException(status_code=422, detail="season_air_date 必须为 YYYY-MM-DD 字符串")
                dp = parse_date_safe(v)
                if dp is None:
                    raise HTTPException(status_code=422, detail=f"无效的单季播出日期: {v!r}")
                normalized[k] = dp
        elif k == "total_episodes":
            if v is None or v == "":
                normalized[k] = None
            elif isinstance(v, bool) or not isinstance(v, int) or v < 0 or v > 10000:
                raise HTTPException(status_code=422, detail="total_episodes 必须为 0~10000 的整数或留空")
            else:
                normalized[k] = v
        elif k == "season_broadcast_status":
            if not isinstance(v, str) or v not in valid_broadcast_statuses:
                raise HTTPException(status_code=422, detail=f"无效的播期状态: {v!r}")
            normalized[k] = v
        elif k == "continuing_announcement":
            if not isinstance(v, bool):
                raise HTTPException(status_code=422, detail="continuing_announcement 必须为布尔值")
            normalized[k] = v

    locks = dict(season.field_locks or {})
    changed_fields: list[str] = []
    for k, val in normalized.items():
        if getattr(season, k) != val:
            setattr(season, k, val)
            changed_fields.append(k)
            if k == "season_air_date":
                season.season_year = val.year if val else None
        if body.lock_updated_fields:
            locks[k] = True

    for uf in body.unlock_fields:
        locks.pop(uf, None)
    locks_changed = locks != dict(season.field_locks or {})
    season.field_locks = locks

    unlocked_total_ep = "total_episodes" in body.unlock_fields and not locks.get("total_episodes")
    locked_total_ep = bool(locks.get("total_episodes"))

    if changed_fields or locks_changed:
        prev_needs_recheck_s = bool(work.needs_recheck)
        prev_sync_status_s = str(work.sync_status or "")
        if not work.is_demo:
            await capture_daily_opening_before_mutation(session, captured_by="api_patch_season")
        runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
        if locked_total_ep:
            prev_ev = dict(season.pt_evidence) if isinstance(season.pt_evidence, dict) else {}
            prev_ev["manual_locked"] = True
            prev_ev["evidence_level"] = "manual_locked"
            prev_ev["confirmed_episodes"] = season.total_episodes
            prev_ev["tentative_episodes"] = None
            prev_ev["needs_recheck"] = False
            prev_ev["needs_recheck_reason"] = ""
            prev_ev["next_recheck_at"] = None
            season.pt_evidence = prev_ev
            await resolve_work_gap(
                session,
                work_id=work_id,
                source="tmdb",
                resource_kind="episode_dispute",
                season_number=season_number,
                resolve_reason="manual_locked",
            )
        elif unlocked_total_ep:
            await fuse_work_from_snapshots(
                session,
                work,
                runtime_cfg=runtime_cfg,
                pt_torrents_override={season_number: {"_pt_status": "recheck_after_unlock"}},
                allow_network_pt=False,
            )
            s_ev = season.pt_evidence if isinstance(season.pt_evidence, dict) else {}
            if season.adjudication_source in ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound") or bool(s_ev.get("needs_recheck")):
                await upsert_work_gap(
                    session,
                    work_id=work_id,
                    source="tmdb",
                    resource_kind="episode_dispute",
                    season_number=season_number,
                    reason="episode_count_dispute",
                    status=GAP_STATUS_OPEN,
                )

        all_seasons = list((await session.scalars(select(Season).where(Season.work_id == work_id))).all())
        await recalculate_season_aggregates(session, work, season)
        rem_gaps = list(
            (
                await session.scalars(
                    select(WorkRecheckGap).where(
                        WorkRecheckGap.work_id == work_id,
                        WorkRecheckGap.status.in_((GAP_STATUS_OPEN, GAP_STATUS_PAUSED)),
                    )
                )
            ).all()
        )
        open_gaps_only = [g for g in rem_gaps if g.status == GAP_STATUS_OPEN]
        if work.media_type != "movie":
            any_dispute_season = any(
                not bool((sr.field_locks or {}).get("total_episodes"))
                and (
                    sr.adjudication_source in ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound")
                    or bool((sr.pt_evidence or {}).get("needs_recheck"))
                )
                for sr in all_seasons
                if sr.season_number > 0
            )
            work.needs_recheck = bool(rem_gaps or any_dispute_season)
            if not work.is_demo and bool(work.needs_recheck) != prev_needs_recheck_s:
                ev_t = "reopen" if work.needs_recheck else "recover"
                if not work.needs_recheck and work.sync_status == "partial":
                    work.sync_status = "ready"
                await record_work_state_event(
                    session,
                    event_type=ev_t,
                    work_id=int(work.id),
                    media_type=work.media_type,
                    tmdb_id=int(work.tmdb_id),
                    category_group=str(work.category_group or "tv"),
                    before_sync_status=prev_sync_status_s,
                    after_sync_status=str(work.sync_status or ""),
                    before_needs_recheck=prev_needs_recheck_s,
                    after_needs_recheck=bool(work.needs_recheck),
                    trigger_type="admin_patch_season",
                    source="tmdb",
                    season_number=int(season_number),
                    reason="manual_locked" if locked_total_ep else ("recheck_after_unlock" if unlocked_total_ep else "manual_season_edit"),
                    is_demo=bool(work.is_demo),
                )
        work.next_check_at = compute_effective_next_check_at(
            work, all_seasons, open_gaps_only, runtime_cfg.get("scheduler") or {}
        )
        if changed_fields or unlocked_total_ep:
            await record_work_change(
                session,
                work,
                "season",
                f"更新第 {season_number} 季: {changed_fields or ['unlock:total_episodes']}",
            )
        await session.commit()
        await cache.delete_prefix(f"work:{work.media_type}:{work.tmdb_id}")

    return {
        "ok": True,
        "changed_fields": changed_fields,
        "field_locks": season.field_locks,
        "data_version": work.data_version,
        "season": {
            "season_number": season.season_number,
            "season_name": season.season_name,
            "season_overview": season.season_overview,
            "season_air_date": season.season_air_date.isoformat() if season.season_air_date else None,
            "total_episodes": season.total_episodes,
            "season_broadcast_status": season.season_broadcast_status,
            "continuing_announcement": season.continuing_announcement,
            "aired_regular_count": season.aired_regular_count,
            "regular_episode_count": season.regular_episode_count,
            "last_episode_air_date": season.last_episode_air_date.isoformat() if season.last_episode_air_date else None,
            "next_episode_air_date": (
                to_cst_datetime(season.next_episode_air_date).isoformat() if season.next_episode_air_date else None
            ),
            "field_locks": season.field_locks or {},
        },
    }


@router.patch("/works/{work_id}/episodes/{season_number}/{episode_number}")
async def admin_patch_episode(
    work_id: int,
    season_number: int,
    episode_number: int,
    body: EpisodePatchRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    ep = await session.scalar(
        select(Episode).where(
            Episode.work_id == work_id,
            Episode.season_number == season_number,
            Episode.episode_number == episode_number,
        )
    )
    if ep is None:
        raise HTTPException(status_code=404, detail="分集不存在")

    editable = {
        "episode_title", "episode_en_title", "episode_air_date", "episode_air_timestamp",
        "is_regular", "episode_type", "episode_overview", "episode_runtime",
    }
    regular_types = {"standard", "finale"}
    non_regular_types = {"special", "trailer"}
    valid_ep_types = regular_types | non_regular_types

    unknown_fields = [k for k in body.updates if k not in editable]
    if unknown_fields:
        raise HTTPException(status_code=422, detail=f"包含不支持编辑的分集字段: {', '.join(sorted(unknown_fields))}")

    normalized: dict[str, Any] = {}
    for k, v in body.updates.items():
        if k in ("episode_title", "episode_en_title", "episode_overview"):
            if v is not None and not isinstance(v, str):
                raise HTTPException(status_code=422, detail=f"字段 {k} 必须为字符串")
            normalized[k] = (v or "").strip()
        elif k == "episode_air_date":
            if v is None or (isinstance(v, str) and not v.strip()):
                normalized[k] = None
            else:
                if not isinstance(v, str):
                    raise HTTPException(status_code=422, detail="episode_air_date 必须为 YYYY-MM-DD 字符串")
                dp = parse_date_safe(v)
                if dp is None:
                    raise HTTPException(status_code=422, detail=f"无效的分集播出日期: {v!r}")
                normalized[k] = dp
        elif k == "episode_air_timestamp":
            if v is None or (isinstance(v, str) and not v.strip()):
                normalized[k] = None
            else:
                if not isinstance(v, str):
                    raise HTTPException(status_code=422, detail="episode_air_timestamp 必须为 ISO 日期时间字符串")
                parsed_ts = parse_datetime_cst(v)
                if parsed_ts is None:
                    raise HTTPException(status_code=422, detail=f"无效的分集精确播出时间: {v!r}")
                normalized[k] = parsed_ts
        elif k == "episode_runtime":
            if v is None or v == "":
                normalized[k] = None
            elif isinstance(v, bool) or not isinstance(v, int) or v <= 0 or v > 1440:
                raise HTTPException(status_code=422, detail="episode_runtime 必须为 1~1440 的整数或留空")
            else:
                normalized[k] = v
        elif k == "is_regular":
            if not isinstance(v, bool):
                raise HTTPException(status_code=422, detail="is_regular 必须为布尔值")
            normalized[k] = v
        elif k == "episode_type":
            if not isinstance(v, str) or v not in valid_ep_types:
                raise HTTPException(
                    status_code=422,
                    detail=f"无效的 episode_type: {v!r}，可选值: {sorted(valid_ep_types)}",
                )
            normalized[k] = v

    # R3：把日期、精确时间与精度作为同一播出计划联动校验与同步
    schedule_auto_aligned: dict[str, Any] = {}
    has_date_upd = "episode_air_date" in normalized
    has_ts_upd = "episode_air_timestamp" in normalized
    if has_ts_upd:
        new_ts = normalized["episode_air_timestamp"]
        if new_ts is not None:
            new_ts_cst = to_cst_datetime(new_ts)
            assert new_ts_cst is not None
            if has_date_upd and normalized["episode_air_date"] is not None and normalized["episode_air_date"] != new_ts_cst.date():
                raise HTTPException(
                    status_code=422,
                    detail="episode_air_date 与 episode_air_timestamp 东八区日期不一致，请修正后提交",
                )
            if not has_date_upd:
                schedule_auto_aligned["episode_air_date"] = new_ts_cst.date()
            schedule_auto_aligned["episode_air_time_precision"] = "exact"
        else:
            final_date = normalized["episode_air_date"] if has_date_upd else ep.episode_air_date
            schedule_auto_aligned["episode_air_time_precision"] = "date" if final_date is not None else "none"
    elif has_date_upd:
        new_date = normalized["episode_air_date"]
        old_ts_cst = to_cst_datetime(ep.episode_air_timestamp)
        if new_date is None:
            # 清空日期时一并清空旧精确时间戳
            schedule_auto_aligned["episode_air_timestamp"] = None
            schedule_auto_aligned["episode_air_time_precision"] = "none"
        elif old_ts_cst is not None and old_ts_cst.date() != new_date:
            if body.preserve_time_of_day:
                rebuilt_ts = datetime(
                    new_date.year,
                    new_date.month,
                    new_date.day,
                    old_ts_cst.hour,
                    old_ts_cst.minute,
                    old_ts_cst.second,
                    tzinfo=TZ_CST,
                )
                schedule_auto_aligned["episode_air_timestamp"] = rebuilt_ts
                schedule_auto_aligned["episode_air_time_precision"] = "exact"
            else:
                # 跨日改期默认清除与新日期冲突的旧精确时间戳
                schedule_auto_aligned["episode_air_timestamp"] = None
                schedule_auto_aligned["episode_air_time_precision"] = "date"
        else:
            schedule_auto_aligned["episode_air_time_precision"] = "exact" if old_ts_cst is not None else "date"

    locks = dict(ep.field_locks or {})
    effective_locks = {k: v for k, v in locks.items() if k not in body.unlock_fields}

    # 校验 episode_type 与 is_regular 组合一致性
    auto_aligned: dict[str, Any] = dict(schedule_auto_aligned)
    if "is_regular" in normalized and "episode_type" in normalized:
        expected_reg = normalized["episode_type"] in regular_types
        if normalized["is_regular"] != expected_reg:
            raise HTTPException(
                status_code=422,
                detail="episode_type 与 is_regular 存在矛盾：standard/finale 必须为正片(is_regular=true)，special/trailer 必须为非正片(is_regular=false)",
            )
    elif "episode_type" in normalized:
        implied_reg = normalized["episode_type"] in regular_types
        if ep.is_regular != implied_reg:
            if effective_locks.get("is_regular"):
                raise HTTPException(
                    status_code=422,
                    detail="is_regular 已锁定且与目标 episode_type 矛盾，请同时修改或先解锁 is_regular",
                )
            auto_aligned["is_regular"] = implied_reg
    elif "is_regular" in normalized:
        new_reg = normalized["is_regular"]
        cur_type_is_reg = ep.episode_type in regular_types
        if cur_type_is_reg != new_reg:
            if effective_locks.get("episode_type"):
                raise HTTPException(
                    status_code=422,
                    detail="episode_type 已锁定且与目标 is_regular 矛盾，请同时修改或先解锁 episode_type",
                )
            auto_aligned["episode_type"] = "standard" if new_reg else ("special" if season_number == 0 else "trailer")

    changed_fields: list[str] = []
    for k, val in normalized.items():
        if getattr(ep, k) != val:
            setattr(ep, k, val)
            changed_fields.append(k)
        if body.lock_updated_fields:
            locks[k] = True
    for k, val in auto_aligned.items():
        if getattr(ep, k) != val:
            setattr(ep, k, val)
            changed_fields.append(k)
    if body.lock_updated_fields and (has_date_upd or has_ts_upd):
        # 日期锁与精确时间锁作为播出计划联动保护
        locks["episode_air_date"] = True
        if has_ts_upd or body.preserve_time_of_day or ep.episode_air_timestamp is None:
            locks["episode_air_timestamp"] = True

    for uf in body.unlock_fields:
        locks.pop(uf, None)
        if uf == "episode_air_date" and not has_ts_upd:
            locks.pop("episode_air_timestamp", None)
        elif uf == "episode_air_timestamp" and not has_date_upd:
            locks.pop("episode_air_date", None)
    locks_changed = locks != dict(ep.field_locks or {})
    ep.field_locks = locks

    season_obj: Season | None = None
    if changed_fields:
        all_seasons = list((await session.scalars(select(Season).where(Season.work_id == work_id))).all())
        season_obj = next((s for s in all_seasons if s.season_number == season_number), None)
        if season_obj:
            await recalculate_season_aggregates(session, work, season_obj)
        runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
        work.next_check_at = compute_next_check_at(work, all_seasons, runtime_cfg.get("scheduler") or {})
        await record_work_change(session, work, "episodes", f"更新 S{season_number}E{episode_number}: {changed_fields}")
        await session.commit()
        await cache.delete_prefix(f"work:{work.media_type}:{work.tmdb_id}")
    elif locks_changed:
        await session.commit()
        await cache.delete_prefix(f"work:{work.media_type}:{work.tmdb_id}")

    season_summary: dict[str, Any] | None = None
    if season_obj is not None:
        season_summary = {
            "season_number": season_obj.season_number,
            "aired_regular_count": season_obj.aired_regular_count,
            "dated_regular_count": season_obj.dated_regular_count,
            "regular_episode_count": season_obj.regular_episode_count,
            "season_broadcast_status": season_obj.season_broadcast_status,
            "last_episode_air_date": season_obj.last_episode_air_date.isoformat() if season_obj.last_episode_air_date else None,
            "next_episode_air_date": (
                to_cst_datetime(season_obj.next_episode_air_date).isoformat() if season_obj.next_episode_air_date else None
            ),
        }

    return {
        "ok": True,
        "changed_fields": changed_fields,
        "field_locks": ep.field_locks,
        "data_version": work.data_version,
        "next_check_at": work.next_check_at.isoformat() if work.next_check_at else None,
        "episode": serialize_episode(ep),
        "season": season_summary,
    }


@router.post("/works/{work_id}/external-links")
async def admin_bind_external_link(
    work_id: int,
    body: ExternalLinkBindRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    cleaned_id = body.external_id.strip()
    if not cleaned_id:
        raise HTTPException(status_code=422, detail="外部平台 ID 不能为空或纯空白")
    if body.season_number < -1:
        raise HTTPException(status_code=422, detail="season_number 必须为 -1（作品级）或非负季号")
    if body.season_number >= 0:
        if work.media_type != "tv":
            raise HTTPException(status_code=422, detail="电影作品仅支持作品级（season_number=-1）外部 ID 绑定")
        season_exists = await session.scalar(
            select(Season.id).where(Season.work_id == work.id, Season.season_number == body.season_number).limit(1)
        )
        if season_exists is None:
            raise HTTPException(status_code=422, detail=f"第 {body.season_number} 季不存在，无法绑定单季外部 ID")
    if body.source == "bangumi" and not (work.is_anime or work.category_group == "anime"):
        raise HTTPException(status_code=400, detail="非动漫作品不支持绑定或展示 Bangumi 信息")

    prev_link = await session.scalar(
        select(ExternalLink).where(
            ExternalLink.work_id == work.id,
            ExternalLink.season_number == body.season_number,
            ExternalLink.source == body.source,
        )
    )
    old_id = prev_link.external_id if prev_link else ""

    link = await upsert_external_link(
        session,
        work.id,
        body.source,
        cleaned_id,
        season_number=body.season_number,
        external_url=body.external_url.strip(),
        confidence=1.0,
        lock=body.lock,
        allow_unlock=body.allow_unlock,
    )
    # 若重绑为不同外部 ID，清除对应旧外部 ID 的快照，防止后续融合混入旧对象数据
    if old_id and old_id != cleaned_id:
        await session.execute(
            delete(SourceSnapshot).where(
                SourceSnapshot.work_id == work.id,
                SourceSnapshot.season_number == body.season_number,
                SourceSnapshot.source == body.source,
                SourceSnapshot.external_id == old_id,
            )
        )
    await sync_search_document(session, work)
    await record_work_change(
        session,
        work,
        "metadata",
        f"绑定外部 ID {body.source}={cleaned_id} (S{body.season_number}, lock={body.lock})",
    )
    await session.commit()
    await cache.delete_prefix(f"work:{work.media_type}:{work.tmdb_id}")
    return {"ok": True, "link_id": link.id if link else None, "is_locked": bool(link.is_locked) if link else False}


@router.delete("/works/{work_id}/external-links")
async def admin_unbind_external_link(
    work_id: int,
    source: str = Query(..., pattern="^(imdb|douban|neodb|bangumi)$"),
    season_number: int = Query(default=-1, ge=-1),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """受审计的外部平台 ID 解绑接口（移除锁定绑定并清理对应旧快照关联）"""
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    existing = await session.scalar(
        select(ExternalLink).where(
            ExternalLink.work_id == work.id,
            ExternalLink.season_number == season_number,
            ExternalLink.source == source,
        )
    )
    if existing is None:
        return {"ok": True, "removed": False}
    old_id = existing.external_id
    await session.delete(existing)
    await sync_search_document(session, work)
    await record_work_change(session, work, "metadata", f"解绑外部 ID {source}={old_id} (S{season_number})")
    await session.commit()
    await cache.delete_prefix(f"work:{work.media_type}:{work.tmdb_id}")
    return {"ok": True, "removed": True, "old_external_id": old_id}


@router.post("/works/{work_id}/poster")
async def admin_upload_work_poster(
    work_id: int,
    file: UploadFile = File(...),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """上传本地高清图片替换作品主海报（强制两级分桶本地持久化并加锁）"""
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    raw = await _read_upload_bounded(file, get_settings().max_import_upload_bytes)
    try:
        rel_path, size = save_poster_bytes(
            work.media_type,
            work.tmdb_id,
            raw,
            previous_rel_path=work.poster_local_path,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"无效的图片文件: {exc}") from exc

    work.poster_local_path = rel_path
    locks = dict(work.field_locks or {})
    locks["poster_source_url"] = True
    work.field_locks = locks

    await record_work_change(session, work, "metadata", f"上传作品主海报 ({rel_path})")
    await session.commit()
    await cache.delete_prefix(f"work:{work.media_type}:{work.tmdb_id}")
    return {
        "ok": True,
        "local_path": rel_path,
        "dimensions": size,
        "poster_url": build_local_poster_url("", rel_path),
    }


@router.post("/people/{person_id}/avatar")
async def admin_upload_person_avatar(
    person_id: int,
    file: UploadFile = File(...),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """上传本地高清图片替换演职员海报（头像）"""
    person = await session.get(Person, person_id)
    if person is None:
        raise HTTPException(status_code=404, detail="演职员不存在")
    raw = await _read_upload_bounded(file, get_settings().max_import_upload_bytes)
    try:
        rel_path, size = save_person_avatar_bytes(
            person.id,
            raw,
            previous_rel_path=person.avatar_local_path,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"无效的图片文件: {exc}") from exc

    person.avatar_local_path = rel_path
    await session.commit()
    await cache.clear()
    return {
        "ok": True,
        "person_id": person.id,
        "local_path": rel_path,
        "dimensions": size,
        "avatar_url": build_local_poster_url("", rel_path),
    }


@router.post("/works/{work_id}/refresh")
async def admin_refresh_work(
    work_id: int,
    body: RefreshWorkRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.get(Work, work_id)
    if work is None:
        raise HTTPException(status_code=404, detail="作品不存在")
    req_sources = body.sources
    if req_sources and not (work.is_anime or work.category_group == "anime"):
        req_sources = [s for s in req_sources if s != "bangumi"]
        if not req_sources:
            raise HTTPException(status_code=400, detail="非动漫作品不抓取 Bangumi 数据源")
    try:
        res = await enrich_work_full(
            work.media_type,
            work.tmdb_id,
            sources_filter=req_sources,
            force_download_posters=body.force_download_posters,
        )
    except SourceFetchError as exc:
        raise HTTPException(status_code=502, detail=f"刷新外部源失败: {exc}") from exc
    except CircuitOpenError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    return {"ok": True, "result": res}


# ==================== 4. 多格式批量导入（Excel / CSV / JSON / 文本）与热门同步 ====================

async def _enqueue_parsed_import_items(
    session: AsyncSession,
    *,
    job_name: str,
    source_format: str,
    items: list[tuple[str, int]],
    duplicate_count: int = 0,
    rejected_count: int = 0,
    rejected_samples: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    dup_cnt = max(0, int(duplicate_count))
    rej_cnt = max(0, int(rejected_count))
    rej_list = list(rejected_samples or [])[:20]
    if not items:
        hint = ""
        if rej_cnt > 0 and rej_list:
            hint = f"（已拒收 {rej_cnt} 项，示例：{rej_list[0].get('reason', '')}）"
        raise HTTPException(
            status_code=400,
            detail=f"未解析出有效的正整数 TMDB ID（请检查文件内容或使用标准模板）{hint}",
        )

    res = await create_and_enqueue_ingest_job(
        session,
        job_name=job_name,
        source_format=source_format,
        items=items,
        priority="bulk",
        submitted_count=len(items) + dup_cnt + rej_cnt,
        skipped_count=rej_cnt,
        extra_duplicate_count=dup_cnt,
    )
    res["rejected_count"] = rej_cnt
    res["rejected_samples"] = rej_list
    return res


@router.post("/imports/tmdb-ids")
async def admin_bulk_import_ids(
    body: BulkImportIdsRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    settings = get_settings()
    try:
        rep = parse_smart_text_report(
            body.raw_text,
            default_media_type=body.media_type,
            max_rows=settings.max_import_rows,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return await _enqueue_parsed_import_items(
        session,
        job_name=body.job_name,
        source_format="text",
        items=rep["items"],
        duplicate_count=rep["duplicate_count"],
        rejected_count=rep["rejected_count"],
        rejected_samples=rep["rejected"],
    )


@router.post("/imports/preview")
async def admin_preview_import(
    file: UploadFile | None = File(default=None),
    raw_text: str = Form(default=""),
    default_media_type: str = Form(default="tv"),
    _admin: AdminUser = Depends(require_admin),
) -> dict[str, Any]:
    """预解析上传文件或文本清单（不入库、不入队），返回有效 / 重复 / 拒收明细与防漂移预览摘要"""
    if default_media_type not in ("tv", "movie"):
        default_media_type = "tv"
    settings = get_settings()
    fname = ""
    raw_bytes = b""
    try:
        if file is not None:
            raw_bytes = await _read_upload_bounded(file, settings.max_import_upload_bytes)
            fname = file.filename or "import.txt"
            fmt, rep = parse_uploaded_import_report(
                fname,
                raw_bytes,
                default_media_type=default_media_type,
                max_upload_bytes=settings.max_import_upload_bytes,
                max_xlsx_uncompressed_bytes=settings.max_import_xlsx_uncompressed_bytes,
                max_rows=settings.max_import_rows,
            )
        elif raw_text.strip():
            raw_bytes = raw_text.encode("utf-8")
            fmt = "text"
            rep = parse_smart_text_report(
                raw_text,
                default_media_type=default_media_type,
                max_rows=settings.max_import_rows,
            )
        else:
            raise HTTPException(status_code=400, detail="请提供待预览的文件或文本清单")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    file_sha256, preview_digest = compute_import_preview_digest(raw_bytes, default_media_type)
    items = rep["items"]
    return {
        "ok": True,
        "source_format": fmt,
        "filename": fname,
        "default_media_type": default_media_type,
        "parser_version": IMPORT_PARSER_VERSION,
        "file_sha256": file_sha256,
        "preview_digest": preview_digest,
        "valid_count": rep["valid_count"],
        "duplicate_count": rep["duplicate_count"],
        "rejected_count": rep["rejected_count"],
        "tv_count": sum(1 for mt, _ in items if mt == "tv"),
        "movie_count": sum(1 for mt, _ in items if mt == "movie"),
        "sample_items": [{"media_type": mt, "tmdb_id": tid} for mt, tid in items[:20]],
        "rejected_samples": rep["rejected"][:20],
    }


@router.post("/imports/upload")
async def admin_bulk_import_file(
    file: UploadFile = File(...),
    job_name: str = Form(default=""),
    default_media_type: str = Form(default="tv"),
    expected_preview_digest: str = Form(default=""),
    expected_media_type: str = Form(default=""),
    expected_parser_version: str = Form(default=""),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """上传 Excel (.xlsx)、CSV (.csv)、JSON (.json/.jsonl) 或 TXT 文件批量导入 TMDB ID（支持防漂移摘要校验）"""
    if default_media_type not in ("tv", "movie"):
        default_media_type = "tv"
    settings = get_settings()
    raw = await _read_upload_bounded(file, settings.max_import_upload_bytes)
    fname = file.filename or "import.txt"

    _file_sha, actual_digest = compute_import_preview_digest(raw, default_media_type)
    if expected_parser_version.strip() and expected_parser_version.strip() != IMPORT_PARSER_VERSION:
        raise HTTPException(
            status_code=409,
            detail="导入解析规则版本已变更，请重新预览确认后再提交导入",
        )
    if expected_media_type.strip() and expected_media_type.strip() != default_media_type:
        raise HTTPException(
            status_code=409,
            detail=f"提交的默认类型({default_media_type})与预览类型({expected_media_type})不一致，请重新预览后再提交",
        )
    if expected_preview_digest.strip() and expected_preview_digest.strip() != actual_digest:
        raise HTTPException(
            status_code=409,
            detail="文件内容或默认类型与上次预览摘要不匹配，请重新预览后再确认导入",
        )

    try:
        fmt, rep = parse_uploaded_import_report(
            fname,
            raw,
            default_media_type=default_media_type,
            max_upload_bytes=settings.max_import_upload_bytes,
            max_xlsx_uncompressed_bytes=settings.max_import_xlsx_uncompressed_bytes,
            max_rows=settings.max_import_rows,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    final_name = job_name.strip() or f"文件导入：{fname}"
    return await _enqueue_parsed_import_items(
        session,
        job_name=final_name,
        source_format=fmt,
        items=rep["items"],
        duplicate_count=rep["duplicate_count"],
        rejected_count=rep["rejected_count"],
        rejected_samples=rep["rejected"],
    )


@router.get("/imports/template")
async def admin_download_import_template(
    fmt: str = Query(default="xlsx", pattern="^(xlsx|csv|json)$"),
    _admin: AdminUser = Depends(require_admin),
) -> Response:
    content, media_type, filename = generate_import_template(fmt)
    return Response(
        content=content,
        media_type=media_type,
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/imports/jobs")
async def admin_list_import_jobs(
    include_system: bool = Query(default=False, description="是否包含系统自动补齐任务（默认仅展示用户批次）"),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> list[dict[str, Any]]:
    stmt = select(IngestJob)
    if not include_system:
        stmt = stmt.where(IngestJob.job_kind == "user_batch")
    rows = list((await session.scalars(stmt.order_by(IngestJob.created_at.desc()).limit(30))).all())
    return await serialize_ingest_jobs_batch(session, rows, include_failed_summary=False)


@router.get("/imports/jobs/{job_id}")
async def admin_get_import_job_detail(
    job_id: int,
    include_items: bool = Query(default=True),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    job = await session.get(IngestJob, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"导入任务 #{job_id} 不存在")
    return await serialize_ingest_job(session, job, include_items=include_items)


@router.get("/imports/jobs/{job_id}/items")
async def admin_list_import_job_items(
    job_id: int,
    status: str = Query(default="issues", description="筛选状态: issues|failed|partial|succeeded|pending|claimed|skipped|all"),
    error_category: str | None = Query(default=None),
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """按自增主键游标分页查询导入任务明细（支持第 201+ 条异常查阅，批次结束后长期可查）"""
    try:
        return await list_ingest_job_items_paginated(
            session,
            job_id,
            status=status,
            error_category=error_category,
            after_id=after_id,
            limit=limit,
        )
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/imports/jobs/{job_id}/retry-failed")
async def admin_retry_import_job_items(
    job_id: int,
    body: RetryJobItemsRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """安全预览或幂等重试失败/部分完成项（保留原批次历史结果，创建关联新批次）"""
    try:
        return await preview_or_retry_job_items(
            session,
            job_id,
            statuses=tuple(body.statuses or ["failed", "partial"]),
            item_ids=body.item_ids,
            apply=body.apply,
            idempotency_key=body.idempotency_key,
            include_confirmed_404=body.include_confirmed_404,
        )
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/imports/jobs/deduplicate")
async def admin_deduplicate_import_jobs(
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """一键清理多个活跃导入任务之间的重复待处理项（保留最早入队的任务明细）"""
    return await deduplicate_pending_user_jobs(session)


@router.post("/imports/jobs/{job_id}/cancel")
async def admin_cancel_import_job(
    job_id: int,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """取消指定任务剩余未开始的 pending 明细"""
    try:
        return await cancel_pending_ingest_job(session, job_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/imports/sync-trending")
async def admin_sync_trending_now(_admin: AdminUser = Depends(require_admin)) -> dict[str, Any]:
    res = await sync_trending_auto()
    return {"ok": True, **res}


@router.post("/imports/emby/scan")
async def admin_scan_emby_inventory(
    body: EmbyScanRequest | None = None,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """只读预览扫描 Emby 服务器顶层电影与剧集（不覆写正式同步水位与 IMDb 正式缓存状态）"""
    try:
        scan = await scan_emby_inventory_delta(
            session,
            library_ids_override=body.library_ids if body else None,
            persist_imdb_state=False,
        )
        return {"ok": True, **{k: v for k, v in scan.items() if not k.startswith("_")}}
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/imports/emby/status")
async def admin_get_emby_sync_status(
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """返回 Emby 最近一次定时同步与手动同步的持久化回执、分批扩库进度/估时及实时扩库健康门槛评估"""
    auto_state = await get_setting_value(session, "emby_auto_sync_state") or {}
    manual_state = await get_setting_value(session, "emby_last_manual_sync_state") or {}
    staged_progress = await build_emby_staged_progress(session)
    sched_st = patrol_scheduler.status()
    gate = sched_st.get("emby_expansion_gate") if isinstance(sched_st.get("emby_expansion_gate"), dict) else {}
    return {
        "auto_sync": auto_state if isinstance(auto_state, dict) else {},
        "manual_sync": manual_state if isinstance(manual_state, dict) else {},
        "staged_progress": staged_progress,
        "expansion_gate": gate,
    }


@router.post("/imports/emby/pause")
async def admin_set_emby_pause(
    body: EmbyPauseRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """暂停或恢复 Emby 自动与手动后续新批次发放（不影响已入队任务，不删在库作品）"""
    res = await set_emby_pause_state(session, paused=bool(body.paused))
    await cache.clear()
    return res


@router.post("/imports/emby/sync")
async def admin_sync_emby_inventory(
    body: EmbySyncRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """将 Emby 新增存量（支持分批限量放行与从待发清单续传）或全量投递至后台批量采集队列（附带统一门槛判断）"""
    try:
        tele = await build_aggregated_runtime_telemetry(session, ALLOWED_SOURCES)
        gate_now = tele.get("emby_expansion_gate") if isinstance(tele, dict) else None
        res = await sync_from_emby_server(
            session,
            mode=body.mode,
            library_ids_override=body.library_ids,
            job_name=body.job_name,
            triggered_by="manual",
            batch_limit_override=body.batch_limit,
            idempotency_key=body.idempotency_key,
            release_staged_only=body.release_staged_only,
            gate_decision=gate_now if isinstance(gate_now, dict) else None,
        )
        if isinstance(res, dict) and isinstance(gate_now, dict):
            res["emby_expansion_gate"] = gate_now
        return res
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/demo/load")
async def admin_load_demo(
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    return await load_demo_samples(session)


@router.delete("/demo/clear")
async def admin_clear_demo(
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    removed = await clear_demo_samples(session)
    return {"ok": True, "removed": removed}


# ==================== 5. 四大核心数据源、MediaFlow PT 联动与 API Key 管理 ====================

@router.get("/settings")
async def admin_get_settings(
    admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    settings = get_settings()
    sources_cfg = await get_setting_value(session, "sources_config") or build_default_sources_config()
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    rev_raw = await get_setting_value(session, "sources_config_revision") or {}
    sources_rev = int(rev_raw.get("revision", 1)) if isinstance(rev_raw, dict) else 1
    telemetry = await build_aggregated_runtime_telemetry(session, ALLOWED_SOURCES)
    db_public_base = str((runtime_cfg or {}).get("public_base_url") or "").strip()
    env_public_base = str(settings.public_base_url or "").strip()
    return {
        "admin_username": admin.username,
        "version": APP_VERSION,
        "app_role": settings.normalized_app_role,
        "env_mode": settings.env_mode,
        "sources_config": mask_sources_config(sources_cfg),
        "sources_config_revision": sources_rev,
        "policy_sync": telemetry["policy_sync"],
        "runtime_config": mask_runtime_config(runtime_cfg),
        "effective_sources": {
            "public_base_url": {
                "effective_value": db_public_base or env_public_base,
                "source": "db_runtime_config" if db_public_base else "env",
                "env_value": env_public_base,
                "db_override": bool(db_public_base and db_public_base != env_public_base),
            },
        },
        "security_warnings": settings.production_security_warnings(),
        "sources_health": telemetry["sources_health"],
    }


@router.get("/config/effective")
async def admin_get_effective_config(
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """返回非敏感运行时生效值及来源（供管理端与 Ubuntu 运维脚本回读核验）"""
    settings = get_settings()
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    db_public_base = str((runtime_cfg or {}).get("public_base_url") or "").strip()
    env_public_base = str(settings.public_base_url or "").strip()
    effective_public_base = db_public_base or env_public_base
    return {
        "version": APP_VERSION,
        "build_commit": settings.build_commit,
        "app_role": settings.normalized_app_role,
        "env_mode": settings.env_mode,
        "db_mode": "sqlite_wal" if settings.is_sqlite else "postgresql",
        "redis_enabled": bool(settings.redis_url),
        "meilisearch_enabled": bool(settings.meilisearch_url),
        "docs_enabled": bool(settings.enable_docs),
        "public_base_url": effective_public_base,
        "public_base_url_source": "db_runtime_config" if db_public_base else "env",
        "env_public_base_url": env_public_base,
        "db_override_detected": bool(db_public_base and db_public_base != env_public_base),
        "poster_bucket_depth": settings.poster_bucket_depth,
        "fast_workers": settings.fast_workers,
        "bulk_workers": settings.bulk_workers,
        "enable_workers": settings.effective_enable_workers,
        "enable_scheduler": settings.effective_enable_scheduler,
    }


async def _bump_sources_revision_in_tx(session: AsyncSession, expected_revision: int | None = None) -> int:
    rev_raw = await get_setting_value(session, "sources_config_revision") or {}
    cur_rev = int(rev_raw.get("revision", 1)) if isinstance(rev_raw, dict) else 1
    if expected_revision is not None and int(expected_revision) != cur_rev:
        raise HTTPException(
            status_code=409,
            detail=f"数据源配置已被其他会话更新（当前版本 #{cur_rev}，提交基线 #{expected_revision}），请先刷新后再保存",
        )
    new_rev = cur_rev + 1
    await set_setting_value(
        session,
        "sources_config_revision",
        {"revision": new_rev, "updated_at": utcnow().isoformat()},
    )
    return new_rev


@router.put("/settings/sources")
async def admin_update_sources_settings(
    payload: dict[str, Any],
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    expected_rev = payload.get("expected_revision")
    existing = await get_setting_value(session, "sources_config") or build_default_sources_config()
    merged = merge_sources_config_secrets(payload, existing)
    if isinstance(merged.get("sources"), dict):
        merged["sources"] = {k: v for k, v in merged["sources"].items() if k in ALLOWED_SOURCES}
    try:
        validate_sources_config_payload(merged, ALLOWED_SOURCES)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    new_rev = await _bump_sources_revision_in_tx(
        session,
        int(expected_rev) if expected_rev is not None else None,
    )
    await set_setting_value(session, "sources_config", merged)
    await session.commit()
    await apply_rate_policies_from_db(session)
    return {
        "ok": True,
        "revision": new_rev,
        "sources_config": mask_sources_config(merged),
    }


@router.patch("/settings/sources/{source}")
async def admin_update_single_source_settings(
    source: str,
    payload: dict[str, Any],
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """按单个数据源独立分区保存（带持久化修订号乐观锁校验，绝不覆盖其他源或全局配置）"""
    if source not in ALLOWED_SOURCES:
        raise HTTPException(status_code=400, detail=f"不支持的数据源: {source}")
    expected_rev = payload.get("expected_revision")
    source_body = dict(payload.get("source_config") if isinstance(payload.get("source_config"), dict) else payload)
    source_body.pop("expected_revision", None)
    source_body.pop("clear_secrets", None)

    existing = await get_setting_value(session, "sources_config") or build_default_sources_config()
    partial_envelope: dict[str, Any] = {"sources": {source: source_body}}
    if "clear_secrets" in payload:
        partial_envelope["clear_secrets"] = payload["clear_secrets"]
    merged = merge_sources_config_secrets(partial_envelope, existing)
    if isinstance(merged.get("sources"), dict):
        merged["sources"] = {k: v for k, v in merged["sources"].items() if k in ALLOWED_SOURCES}
    try:
        validate_sources_config_payload(merged, ALLOWED_SOURCES)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    new_rev = await _bump_sources_revision_in_tx(
        session,
        int(expected_rev) if expected_rev is not None else None,
    )
    await set_setting_value(session, "sources_config", merged)
    await session.commit()
    await apply_rate_policies_from_db(session)
    masked_all = mask_sources_config(merged)
    return {
        "ok": True,
        "source": source,
        "revision": new_rev,
        "source_config": (masked_all.get("sources") or {}).get(source) or {},
    }


@router.put("/settings/runtime")
async def admin_update_runtime_settings(
    payload: dict[str, Any],
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    existing = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    merged = merge_runtime_config_secrets(payload, existing)
    sched = merged.get("scheduler")
    if isinstance(sched, dict):
        if "airing_interval_hours" in sched:
            try:
                v = int(sched["airing_interval_hours"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="airing_interval_hours 必须为整数")
            if v < 1 or v > 168:
                raise HTTPException(status_code=422, detail="airing_interval_hours 必须在 1~168 小时之间")
            sched["airing_interval_hours"] = v
        if "recheck_interval_hours" in sched:
            try:
                v = int(sched["recheck_interval_hours"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="recheck_interval_hours 必须为整数")
            if v < 1 or v > 168:
                raise HTTPException(status_code=422, detail="recheck_interval_hours 必须在 1~168 小时之间")
            sched["recheck_interval_hours"] = v
        if "patrol_batch_limit" in sched:
            try:
                v = int(sched["patrol_batch_limit"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="patrol_batch_limit 必须为整数")
            if v < 1 or v > 200:
                raise HTTPException(status_code=422, detail="patrol_batch_limit 必须在 1~200 之间")
            sched["patrol_batch_limit"] = v
        if "targeted_ingest_mode" in sched:
            tm = str(sched["targeted_ingest_mode"] or "").strip().lower()
            if tm not in ("observe", "active"):
                raise HTTPException(status_code=422, detail="targeted_ingest_mode 必须为 observe 或 active")
            sched["targeted_ingest_mode"] = tm
        if "tmdb_history_season_mode" in sched and sched["tmdb_history_season_mode"] not in ("inherit", "off", "pilot"):
            raise HTTPException(status_code=422, detail="完结季策略必须为 inherit、off 或 pilot")
        if "tmdb_history_season_percent" in sched:
            pct = sched["tmdb_history_season_percent"]
            if type(pct) is not int or pct not in (0, 5, 20, 100):
                raise HTTPException(status_code=422, detail="完结季灰度比例仅支持 0、5、20 或 100")
        if "targeted_ingest_sample_percent" in sched:
            try:
                sp = int(sched["targeted_ingest_sample_percent"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="targeted_ingest_sample_percent 必须为 0~100 整数")
            if sp < 0 or sp > 100 or isinstance(sched["targeted_ingest_sample_percent"], bool):
                raise HTTPException(status_code=422, detail="targeted_ingest_sample_percent 必须在 0~100 之间")
            sched["targeted_ingest_sample_percent"] = sp
        if "pt_adjudication_mode" in sched:
            pm = str(sched["pt_adjudication_mode"] or "").strip().lower()
            if pm not in ("active", "shadow", "legacy"):
                raise HTTPException(status_code=422, detail="pt_adjudication_mode 必须为 active、shadow 或 legacy")
            sched["pt_adjudication_mode"] = pm
        if "queue_fair_wake_enabled" in sched:
            sched["queue_fair_wake_enabled"] = bool(sched["queue_fair_wake_enabled"])
        if "douban_subresource_reuse_days" in sched:
            try:
                rd = int(sched["douban_subresource_reuse_days"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="douban_subresource_reuse_days 必须为整数")
            if rd < 1 or rd > 30 or isinstance(sched["douban_subresource_reuse_days"], bool):
                raise HTTPException(status_code=422, detail="douban_subresource_reuse_days 必须在 1~30 天之间")
            sched["douban_subresource_reuse_days"] = rd
        if "douban_rating_reuse_hours" in sched:
            try:
                rh = int(sched["douban_rating_reuse_hours"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="douban_rating_reuse_hours 必须为整数")
            if rh < 1 or rh > 168 or isinstance(sched["douban_rating_reuse_hours"], bool):
                raise HTTPException(status_code=422, detail="douban_rating_reuse_hours 必须在 1~168 小时之间")
            sched["douban_rating_reuse_hours"] = rh
        if "recheck_stagger_max_minutes" in sched:
            try:
                sm = int(sched["recheck_stagger_max_minutes"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="recheck_stagger_max_minutes 必须为整数")
            if sm < 15 or sm > 120 or isinstance(sched["recheck_stagger_max_minutes"], bool):
                raise HTTPException(status_code=422, detail="recheck_stagger_max_minutes 必须在 15~120 分钟之间")
            sched["recheck_stagger_max_minutes"] = sm
        if "douban_search_ramp_duration_seconds" in sched:
            try:
                rdur = int(sched["douban_search_ramp_duration_seconds"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="douban_search_ramp_duration_seconds 必须为整数")
            if rdur < 0 or rdur > 3600 or isinstance(sched["douban_search_ramp_duration_seconds"], bool):
                raise HTTPException(status_code=422, detail="douban_search_ramp_duration_seconds 必须在 0~3600 秒之间")
            sched["douban_search_ramp_duration_seconds"] = rdur
        if "douban_search_ramp_interval_seconds" in sched:
            try:
                ritv = int(sched["douban_search_ramp_interval_seconds"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="douban_search_ramp_interval_seconds 必须为整数")
            if ritv < 10 or ritv > 600 or isinstance(sched["douban_search_ramp_interval_seconds"], bool):
                raise HTTPException(status_code=422, detail="douban_search_ramp_interval_seconds 必须在 10~600 秒之间")
            sched["douban_search_ramp_interval_seconds"] = ritv
        if "protection_defer_max_minutes" in sched:
            try:
                pmax = int(sched["protection_defer_max_minutes"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="protection_defer_max_minutes 必须为整数")
            if pmax < 15 or pmax > 360 or isinstance(sched["protection_defer_max_minutes"], bool):
                raise HTTPException(status_code=422, detail="protection_defer_max_minutes 必须在 15~360 分钟之间")
            sched["protection_defer_max_minutes"] = pmax
        if "douban_airing_subresource_reuse_days" in sched:
            try:
                ard = int(sched["douban_airing_subresource_reuse_days"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="douban_airing_subresource_reuse_days 必须为整数")
            if ard < 1 or ard > 30 or isinstance(sched["douban_airing_subresource_reuse_days"], bool):
                raise HTTPException(status_code=422, detail="douban_airing_subresource_reuse_days 必须在 1~30 天之间")
            sched["douban_airing_subresource_reuse_days"] = ard
        if "freshness_floor_quota" in sched:
            try:
                ffq = int(sched["freshness_floor_quota"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="freshness_floor_quota 必须为整数")
            if ffq < 0 or ffq > 5 or isinstance(sched["freshness_floor_quota"], bool):
                raise HTTPException(status_code=422, detail="freshness_floor_quota 必须在 0~5 之间")
            sched["freshness_floor_quota"] = ffq
        if "freshness_floor_min_age_seconds" in sched:
            try:
                ffm = int(sched["freshness_floor_min_age_seconds"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="freshness_floor_min_age_seconds 必须为整数")
            if ffm < 60 or ffm > 86400 or isinstance(sched["freshness_floor_min_age_seconds"], bool):
                raise HTTPException(status_code=422, detail="freshness_floor_min_age_seconds 必须在 60~86400 秒之间")
            sched["freshness_floor_min_age_seconds"] = ffm
        if "douban_subject_reuse_hours" in sched:
            try:
                srh = int(sched["douban_subject_reuse_hours"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="douban_subject_reuse_hours 必须为整数")
            if srh < 1 or srh > 168 or isinstance(sched["douban_subject_reuse_hours"], bool):
                raise HTTPException(status_code=422, detail="douban_subject_reuse_hours 必须在 1~168 小时之间")
            sched["douban_subject_reuse_hours"] = srh
        if "unbound_max_wait_cap_seconds" in sched:
            try:
                uwc = int(sched["unbound_max_wait_cap_seconds"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="unbound_max_wait_cap_seconds 必须为整数")
            if uwc < 600 or uwc > 86400 or isinstance(sched["unbound_max_wait_cap_seconds"], bool):
                raise HTTPException(status_code=422, detail="unbound_max_wait_cap_seconds 必须在 600~86400 秒之间")
            sched["unbound_max_wait_cap_seconds"] = uwc
        rate_circuit_manager.configure_search_ramp(
            "douban",
            duration_seconds=int(sched.get("douban_search_ramp_duration_seconds", 600)),
            interval_seconds=int(sched.get("douban_search_ramp_interval_seconds", 120)),
        )

    mf_sec = merged.get("mediaflow")
    if isinstance(mf_sec, dict):
        if "mapping_mode" in mf_sec:
            mm = str(mf_sec["mapping_mode"] or "off").strip().lower()
            if mm not in ("off", "observe", "active"):
                raise HTTPException(status_code=422, detail="mediaflow.mapping_mode 必须为 off、observe 或 active")
            mf_sec["mapping_mode"] = mm
        if "mapping_sample_percent" in mf_sec:
            try:
                msp = int(mf_sec["mapping_sample_percent"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="mediaflow.mapping_sample_percent 必须为 0~100 整数")
            if msp < 0 or msp > 100 or isinstance(mf_sec["mapping_sample_percent"], bool):
                raise HTTPException(status_code=422, detail="mediaflow.mapping_sample_percent 必须在 0~100 之间")
            mf_sec["mapping_sample_percent"] = msp
        if "mapping_allow_movie" in mf_sec:
            mf_sec["mapping_allow_movie"] = bool(mf_sec["mapping_allow_movie"])
        if "mapping_timeout_seconds" in mf_sec:
            try:
                mt = int(mf_sec["mapping_timeout_seconds"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="mediaflow.mapping_timeout_seconds 必须为整数")
            if mt < 1 or mt > 15 or isinstance(mf_sec["mapping_timeout_seconds"], bool):
                raise HTTPException(status_code=422, detail="mediaflow.mapping_timeout_seconds 必须在 1~15 秒之间")
            mf_sec["mapping_timeout_seconds"] = mt

    emby_sec = merged.get("emby")
    if isinstance(emby_sec, dict):
        if "staged_batch_enabled" in emby_sec:
            emby_sec["staged_batch_enabled"] = bool(emby_sec["staged_batch_enabled"])
        if "pause_new_batches" in emby_sec:
            emby_sec["pause_new_batches"] = bool(emby_sec["pause_new_batches"])
        if "batch_release_limit" in emby_sec:
            try:
                bl = int(emby_sec["batch_release_limit"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="batch_release_limit 必须为 0~5000 整数")
            if bl < 0 or bl > 5000 or isinstance(emby_sec["batch_release_limit"], bool):
                raise HTTPException(status_code=422, detail="batch_release_limit 必须在 0~5000 之间")
            emby_sec["batch_release_limit"] = bl
        if "staged_reeval_mode" in emby_sec:
            srm = str(emby_sec["staged_reeval_mode"] or "suggest_only").strip().lower()
            if srm not in ("off", "suggest_only", "authorized_pilot"):
                raise HTTPException(status_code=422, detail="emby.staged_reeval_mode 必须为 off、suggest_only 或 authorized_pilot")
            emby_sec["staged_reeval_mode"] = srm
        if "staged_reeval_interval_minutes" in emby_sec:
            try:
                sri = int(emby_sec["staged_reeval_interval_minutes"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="emby.staged_reeval_interval_minutes 必须为整数")
            if sri < 5 or sri > 360 or isinstance(emby_sec["staged_reeval_interval_minutes"], bool):
                raise HTTPException(status_code=422, detail="emby.staged_reeval_interval_minutes 必须在 5~360 分钟之间")
            emby_sec["staged_reeval_interval_minutes"] = sri
        if "approved_pilot_stage_cap" in emby_sec:
            try:
                apc = int(emby_sec["approved_pilot_stage_cap"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="emby.approved_pilot_stage_cap 必须为整数")
            if apc < 0 or apc > 100 or isinstance(emby_sec["approved_pilot_stage_cap"], bool):
                raise HTTPException(status_code=422, detail="emby.approved_pilot_stage_cap 必须在 0~100 之间")
            emby_sec["approved_pilot_stage_cap"] = apc
        if "post_release_observe_hours" in emby_sec:
            try:
                pro = int(emby_sec["post_release_observe_hours"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="emby.post_release_observe_hours 必须为整数")
            if pro < 0 or pro > 168 or isinstance(emby_sec["post_release_observe_hours"], bool):
                raise HTTPException(status_code=422, detail="emby.post_release_observe_hours 必须在 0~168 小时之间")
            emby_sec["post_release_observe_hours"] = pro
        if "daily_release_cap" in emby_sec:
            try:
                drc = int(emby_sec["daily_release_cap"])
            except (TypeError, ValueError):
                raise HTTPException(status_code=422, detail="emby.daily_release_cap 必须为整数")
            if drc < 0 or drc > 500 or isinstance(emby_sec["daily_release_cap"], bool):
                raise HTTPException(status_code=422, detail="emby.daily_release_cap 必须在 0~500 之间")
            emby_sec["daily_release_cap"] = drc
    await set_setting_value(session, "runtime_config", merged)
    await session.commit()
    await cache.clear()
    return {"ok": True, "runtime_config": mask_runtime_config(merged)}


@router.post("/mediaflow/test")
async def admin_test_mediaflow(
    payload: dict[str, Any] | None = None,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    existing = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    if payload and "mediaflow" in payload:
        runtime_cfg = merge_runtime_config_secrets(payload, existing)
    else:
        runtime_cfg = existing
    return await test_mediaflow_connection(runtime_cfg)


@router.post("/emby/test")
async def admin_test_emby(
    payload: dict[str, Any] | None = None,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """测试 Emby 服务器连通性并返回媒体库（VirtualFolders）列表供勾选过滤"""
    existing = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    existing_emby = existing.get("emby") or {}
    if payload and "emby" in payload and isinstance(payload["emby"], dict):
        emby_cfg = dict(payload["emby"])
    elif payload and "base_url" in payload:
        emby_cfg = dict(payload)
    else:
        emby_cfg = dict(existing_emby)
    incoming_key = str(emby_cfg.get("api_key") or "").strip()
    if not incoming_key or is_masked_secret(incoming_key):
        emby_cfg["api_key"] = str(existing_emby.get("api_key") or "")
    return await test_emby_connection_and_libraries(emby_cfg)


@router.post("/sources/{source}/test")
async def admin_test_source(
    source: str,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """测试已保存数据源连通性：仅返回脱敏出口模式、操作名、耗时与脱敏错误码，绝不泄露原始代理地址或凭据"""
    sources_cfg = await get_setting_value(session, "sources_config") or build_default_sources_config()
    client_map = {
        "tmdb": TMDBClient,
        "douban": DoubanClient,
        "bangumi": BangumiClient,
        "neodb": NeoDBClient,
    }
    cls = client_map.get(source)
    if cls is None:
        raise HTTPException(status_code=400, detail="未知数据源")
    client = cls(sources_cfg, timeout=12.0)
    t0 = time.perf_counter()
    try:
        res = await client.health_check()
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        safe_detail = redact_sensitive_mapping(res if isinstance(res, dict) else {"raw": res}, hide_proxy_values=True)
        return {
            "ok": True,
            "source": source,
            "exit_mode": client.exit_mode,
            "operation": str(safe_detail.get("operation") or f"{source}_health"),
            "elapsed_ms": elapsed_ms,
            "detail": safe_detail,
        }
    except CircuitOpenError as exc:
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        return {
            "ok": False,
            "source": source,
            "exit_mode": client.exit_mode,
            "operation": exc.operation or f"{source}_health",
            "elapsed_ms": elapsed_ms,
            "error_code": "circuit_open",
            "retry_after_seconds": exc.retry_after,
            "error": redact_sensitive_text(str(exc)),
        }
    except SourceFetchError as exc:
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        return {
            "ok": False,
            "source": source,
            "exit_mode": client.exit_mode,
            "operation": exc.operation or f"{source}_health",
            "elapsed_ms": elapsed_ms,
            "status_code": exc.status_code,
            "error_code": exc.error_kind or "source_fetch_error",
            "error": redact_sensitive_text(str(exc)),
        }
    except Exception as exc:
        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        return {
            "ok": False,
            "source": source,
            "exit_mode": client.exit_mode,
            "operation": f"{source}_health",
            "elapsed_ms": elapsed_ms,
            "error_code": type(exc).__name__,
            "error": sanitize_exception_message(exc, max_len=240),
        }


@router.post("/sources/{source}/reset-circuit")
async def admin_reset_circuit(
    source: str,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    if source not in ALLOWED_SOURCES:
        raise HTTPException(status_code=422, detail=f"不支持的数据源: {source}")
    rate_circuit_manager.reset_circuit(source)
    await record_circuit_reset_signal(session, source)
    await session.commit()
    telemetry = await build_aggregated_runtime_telemetry(session, ALLOWED_SOURCES)
    src_st = telemetry["sources_health"].get(source) or rate_circuit_manager.snapshot_status().get(source) or {}
    pending_roles = list(src_st.get("reset_pending_roles") or [])
    if telemetry["queue"].get("telemetry_incomplete"):
        pending_roles.append("worker_offline")
    return {
        "ok": True,
        "reset_synced": len(pending_roles) == 0,
        "pending_roles": sorted(set(pending_roles)),
        "roles_freshness": telemetry["roles_freshness"],
        "status": src_st,
    }


@router.post("/scheduler/run-now")
async def admin_run_scheduler_now(_admin: AdminUser = Depends(require_admin)) -> dict[str, Any]:
    return await patrol_scheduler.run_once(include_trending=False)


@router.get("/logs/weekly")
async def admin_list_weekly_logs(_admin: AdminUser = Depends(require_admin)) -> dict[str, Any]:
    """查询按周归档的脱敏系统日志与每周诊断快照清单"""
    return list_weekly_log_archives()


@router.get("/api-keys")
async def admin_list_api_keys(
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> list[dict[str, Any]]:
    """列表只返回标识、状态、用途与掩码，绝不暴露完整明文 key_value"""
    rows = list((await session.scalars(select(ApiKey).order_by(ApiKey.created_at.desc()))).all())
    return [
        {
            "id": k.id,
            "name": k.name,
            "key_masked": mask_secret_value(k.key_value),
            "scopes": k.scopes,
            "is_active": k.is_active,
            "request_count": k.request_count,
            "last_used_at": k.last_used_at.isoformat() if k.last_used_at else None,
            "created_at": k.created_at.isoformat(),
        }
        for k in rows
    ]


@router.post("/api-keys")
async def admin_create_api_key(
    body: CreateApiKeyRequest,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    key = ApiKey(name=body.name.strip(), key_value=generate_api_key(), scopes=body.scopes, is_active=True)
    session.add(key)
    await session.commit()
    return {
        "id": key.id,
        "name": key.name,
        "key_value": key.key_value,
        "key_masked": mask_secret_value(key.key_value),
        "scopes": key.scopes,
        "is_active": key.is_active,
        "one_time_plaintext": True,
    }


@router.patch("/api-keys/{key_id}")
async def admin_toggle_api_key(
    key_id: int,
    is_active: bool = Query(...),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    key = await session.get(ApiKey, key_id)
    if key is None:
        raise HTTPException(status_code=404, detail="API Key 不存在")
    key.is_active = is_active
    await session.commit()
    return {"ok": True, "is_active": key.is_active}


@router.delete("/api-keys/{key_id}")
async def admin_delete_api_key(
    key_id: int,
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    key = await session.get(ApiKey, key_id)
    if key is None:
        raise HTTPException(status_code=404, detail="API Key 不存在")
    await session.delete(key)
    await session.commit()
    return {"ok": True}


async def _resolve_api_doc_origin(session: AsyncSession, base_url: str | None) -> str:
    settings = get_settings()
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    fallback = str((runtime_cfg or {}).get("public_base_url") or settings.public_base_url or "http://127.0.0.1:5217")
    return sanitize_doc_origin(base_url, fallback=fallback)


@router.get("/api-docs/markdown")
async def admin_download_api_docs_markdown(
    base_url: str | None = Query(default=None, description="可选当前站点来源 origin（仅保留 scheme://host[:port]）"),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """下载 MediaDB 对外 REST API v1 完整 Markdown 接入文档"""
    origin = await _resolve_api_doc_origin(session, base_url)
    content = build_api_v1_markdown(origin=origin, app_version=APP_VERSION)
    return Response(
        content=content.encode("utf-8"),
        media_type="text/markdown; charset=utf-8",
        headers={
            "Content-Disposition": 'attachment; filename="mediadb-api-v1.md"',
            "Cache-Control": "no-store",
        },
    )


@router.get("/api-docs/proto")
async def admin_download_api_docs_proto(
    base_url: str | None = Query(default=None, description="可选当前站点来源 origin（仅保留 scheme://host[:port]）"),
    _admin: AdminUser = Depends(require_admin),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """下载 MediaDB 对外 REST API v1 标准 Proto3 接口契约定义文件"""
    origin = await _resolve_api_doc_origin(session, base_url)
    content = build_api_v1_proto(origin=origin, app_version=APP_VERSION)
    return Response(
        content=content.encode("utf-8"),
        media_type="text/plain; charset=utf-8",
        headers={
            "Content-Disposition": 'attachment; filename="mediadb_v1.proto"',
            "Cache-Control": "no-store",
        },
    )

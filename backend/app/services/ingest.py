from __future__ import annotations

import asyncio
import copy
from datetime import date, datetime, timedelta, timezone
from difflib import SequenceMatcher
import hashlib
import inspect
import logging
import re
import time
from typing import Any, Awaitable, Callable

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.cache import cache
from app.core.limiter import CircuitOpenError, rate_circuit_manager
from app.sources.base import SourceFetchError
from app.core.log_archiver import redact_sensitive_text, sanitize_exception_message
from app.core.queue import QueuedTask, TaskPriority, task_queue
from app.core.taxonomy import classify_work, get_short_drama_max_minutes
from app.core.text_utils import clean_main_title, make_sort_title, parse_date_safe, today_cst, to_simplified
from app.db.init_db import build_default_runtime_config, build_default_sources_config, get_setting_value
from app.db.models import (
    Episode,
    ExternalLink,
    IngestJob,
    Person,
    Season,
    SourceSnapshot,
    Work,
    WorkCredit,
    WorkRecheckGap,
    WorkVerificationFact,
    utcnow,
)
from app.db.session import get_session_factory
from app.services.fusion import (
    compute_next_check_at,
    compute_payload_sha256,
    compute_work_business_fingerprint,
    fuse_work_from_snapshots,
    record_work_change,
    record_work_deleted,
    upsert_external_link,
    upsert_source_snapshot,
)
from app.services.gaps import (
    GAP_STATUS_OPEN,
    GAP_STATUS_PAUSED,
    TARGETED_POLICY_VERSION,
    VERIFICATION_EVIDENCE_VERSION,
    compute_cooling_defer_until,
    compute_effective_next_check_at,
    evaluate_work_gap_readiness,
    is_work_in_targeted_sample,
    reconcile_work_gaps_after_enrich,
    resolve_targeted_ingest_decision,
)
from app.services.mediaflow_metadata import lookup_mediaflow_douban_binding
from app.services.mediaflow_pt import query_mediaflow_pt
from app.services.poster_storage import (
    delete_local_poster,
    download_and_persist_person_avatar,
    download_and_persist_poster,
    generate_demo_card_bytes,
    resolve_local_poster_file,
    save_person_avatar_bytes,
    save_poster_bytes,
)
from app.services.search import sync_search_document
from app.sources.bangumi import BangumiClient
from app.sources.base import is_source_enabled
from app.sources.douban import DoubanClient, is_douban_placeholder_image
from app.sources.neodb import NeoDBClient
from app.sources.tmdb import TMDBClient

logger = logging.getLogger("mediadb.ingest")


async def _load_configs(session: AsyncSession) -> tuple[dict[str, Any], dict[str, Any]]:
    sources_cfg = await get_setting_value(session, "sources_config") or build_default_sources_config()
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    return sources_cfg, runtime_cfg


def _norm_match_title(raw: str | None) -> str:
    if not raw:
        return ""
    s = clean_main_title(raw) or to_simplified(raw)
    return re.sub(r"[\W_]+", "", s.lower())


def _select_confident_search_hit(
    hits: list[dict[str, Any]],
    *,
    work: Work,
    media_type: str,
    title_keys: tuple[str, ...],
    year_key: str | None = None,
    date_key: str | None = None,
    type_key: str | None = None,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """
    跨源片名检索高置信度校验（防同名异年、影剧错配）：
    - 校验类型（若返回类别）、归一化标题相似度与首播年份差（≤1 年）；
    - 无年份命中或相似度不足时不盲取首项，返回低置信度候选列表并避免写入权威外部绑定。
    """
    if not hits:
        return None, []

    ref_titles = [
        t
        for t in {
            _norm_match_title(work.title),
            _norm_match_title(work.original_title),
            _norm_match_title(work.en_title),
        }
        if t
    ]
    best_hit: dict[str, Any] | None = None
    best_score = 0.0
    low_conf: list[dict[str, Any]] = []

    for h in hits[:6]:
        # 1. 类型校验（电影 vs 剧集）
        if type_key and h.get(type_key):
            raw_t = str(h[type_key]).strip().lower()
            if media_type == "movie" and raw_t in ("tv", "tv_season", "series", "show", "电视剧", "剧集"):
                continue
            if media_type == "tv" and raw_t in ("movie", "film", "电影"):
                continue

        # 2. 年份提取与校验
        hit_year: int | None = None
        if year_key and h.get(year_key) is not None:
            ys = str(h[year_key]).strip()
            if ys[:4].isdigit():
                hit_year = int(ys[:4])
        elif date_key and h.get(date_key):
            dp = parse_date_safe(h[date_key])
            if dp:
                hit_year = dp.year

        year_matched: bool | None = None
        if work.release_year and hit_year:
            diff = abs(hit_year - int(work.release_year))
            if diff > 1:
                low_conf.append({"title": h.get(title_keys[0]), "year": hit_year, "reason": "year_mismatch"})
                continue
            year_matched = True
        elif work.release_year and not hit_year:
            year_matched = False

        # 3. 标题相似度校验
        hit_norms = [_norm_match_title(str(h.get(k) or "")) for k in title_keys]
        hit_norms = [x for x in hit_norms if x]
        title_score = 0.0
        for hn in hit_norms:
            for rn in ref_titles:
                if hn == rn:
                    title_score = 1.0
                    break
                if len(hn) >= 2 and len(rn) >= 2 and (hn in rn or rn in hn):
                    ratio = min(len(hn), len(rn)) / max(len(hn), len(rn))
                    title_score = max(title_score, 0.78 if ratio >= 0.6 else ratio)
                else:
                    title_score = max(title_score, SequenceMatcher(None, hn, rn).ratio())
            if title_score >= 1.0:
                break

        # 有年份匹配时要求标题相似度 >= 0.72；缺年份信息时必须精确命中（>= 0.95）防止同名异年串条
        min_req = 0.72 if year_matched is True else 0.95
        if title_score >= min_req:
            combined_score = title_score + (0.2 if year_matched is True else 0.0)
            if combined_score > best_score:
                best_score = combined_score
                best_hit = h
        else:
            low_conf.append(
                {
                    "title": next((h.get(k) for k in title_keys if h.get(k)), ""),
                    "year": hit_year,
                    "score": round(title_score, 2),
                    "reason": "low_confidence",
                }
            )

    return best_hit, low_conf[:5]


async def _fast_fetch_tmdb_skeleton_impl(
    session: AsyncSession,
    media_type: str,
    tmdb_id: int,
    *,
    enqueue_enrich: bool = True,
    lease_guard: Callable[[AsyncSession], Awaitable[bool]] | None = None,
) -> tuple[Work, dict[str, Any] | None, dict[str, Any] | None]:
    """内部实现：返回 (work, raw_tmdb_payload, normalized_tmdb_payload) 以便 enrich_work_full 同轮复用，避免重复拉详情"""
    existing = await session.scalar(select(Work).where(Work.media_type == media_type, Work.tmdb_id == tmdb_id))
    if existing is not None:
        return existing, None, None

    sources_cfg, runtime_cfg = await _load_configs(session)
    tmdb = TMDBClient(sources_cfg, timeout=15.0)

    if media_type == "movie":
        raw = await tmdb.fetch_movie_detail(tmdb_id)
        norm = tmdb.normalize_movie(raw)
    else:
        raw = await tmdb.fetch_tv_detail(tmdb_id)
        norm = tmdb.normalize_tv(raw)

    first_air = parse_date_safe(norm.get("first_air_date"))
    is_anime = bool(norm.get("is_anime"))
    cg, sub = classify_work(
        media_type=media_type,
        is_anime=is_anime,
        origin_country=norm.get("origin_country"),
        original_language=norm.get("original_language"),
        genres=norm.get("genres"),
        episode_run_time=norm.get("episode_run_time"),
        short_drama_max_minutes=get_short_drama_max_minutes(runtime_cfg),
    )

    work = Work(
        media_type=media_type,
        tmdb_id=tmdb_id,
        category_group=cg,
        sub_category=sub,
        title=clean_main_title(norm.get("title")) or norm.get("original_title") or f"TMDB-{tmdb_id}",
        original_title=norm.get("original_title") or "",
        en_title=norm.get("en_title") or "",
        sort_title=make_sort_title(norm.get("title") or norm.get("original_title") or ""),
        aliases=norm.get("aliases") or [],
        is_anime=is_anime,
        first_air_date=first_air,
        release_year=first_air.year if first_air else None,
        work_status=norm.get("work_status") or "unknown",
        end_date=parse_date_safe(norm.get("end_date")),
        overview=norm.get("overview") or "",
        tagline=norm.get("tagline") or "",
        genres=norm.get("genres") or [],
        origin_country=norm.get("origin_country") or [],
        original_language=norm.get("original_language") or "",
        episode_run_time=norm.get("episode_run_time"),
        content_rating=norm.get("content_rating") or "",
        studios=norm.get("studios") or [],
        poster_source_url=norm.get("poster_source_url"),
        seasons_present=norm.get("seasons_present") or [],
        theatrical_date=parse_date_safe(norm.get("theatrical_date")),
        digital_date=parse_date_safe(norm.get("digital_date")),
        physical_date=parse_date_safe(norm.get("physical_date")),
        sync_status="enriching" if enqueue_enrich else "skeleton",
        last_synced_at=utcnow(),
    )
    if norm.get("rating"):
        work.multi_ratings = {"tmdb": norm["rating"]}
        work.community_rating = float(norm["rating"]["score"])

    session.add(work)
    await session.flush()

    await upsert_source_snapshot(session, work.id, "tmdb", norm, raw, season_number=-1, external_id=str(tmdb_id))
    for src_name, ext_id in (norm.get("external_ids") or {}).items():
        await upsert_external_link(session, work.id, src_name, ext_id, season_number=-1)

    for s in norm.get("seasons") or []:
        s_air = parse_date_safe(s.get("season_air_date"))
        session.add(
            Season(
                work_id=work.id,
                season_number=int(s["season_number"]),
                season_name=s.get("season_name") or "",
                season_overview=s.get("season_overview") or "",
                season_air_date=s_air,
                season_year=s_air.year if s_air else None,
                total_episodes=int(s["episode_count"]) if s.get("episode_count") and int(s["season_number"]) > 0 else None,
            )
        )

    await fuse_work_from_snapshots(session, work, runtime_cfg=runtime_cfg)
    await sync_search_document(session, work)
    await record_work_change(session, work, "ingest", f"TMDB 骨架入库 ({media_type}:{tmdb_id})")

    # R1：骨架、变更事件与持久化补齐请求在同一事务内原子提交，确保生产者立刻重启也不丢任务
    from app.services.ingest_jobs import LeaseLostError, enqueue_system_enrich_in_tx, wake_local_worker_if_running

    if lease_guard is not None and not await lease_guard(session):
        await session.rollback()
        raise LeaseLostError(f"租约已失效，中止骨架入库 ({media_type}:{tmdb_id})")

    persisted_enrich: dict[str, Any] | None = None
    if enqueue_enrich:
        persisted_enrich = await enqueue_system_enrich_in_tx(
            session,
            items=[(media_type, tmdb_id)],
            source_origin="realtime_skeleton",
            priority="fast",
            job_name=f"实时建档补齐 {media_type}:{tmdb_id}",
        )

    await session.commit()
    await cache.delete_prefix(f"work:{media_type}:{tmdb_id}")

    if persisted_enrich and persisted_enrich["targets"]:
        await wake_local_worker_if_running([(media_type, tmdb_id, TaskPriority.REALTIME_FAST)])
    return work, raw, norm


async def fast_fetch_tmdb_skeleton(
    session: AsyncSession,
    media_type: str,
    tmdb_id: int,
    *,
    enqueue_enrich: bool = True,
) -> Work:
    """
    快慢双路径 — 快路径：
    同步实时拉取 TMDB 单作品聚合接口（~0.5-1s）立即落库返回，
    并投递高优异步队列补齐豆瓣 + Bangumi + NeoDB、MediaFlow PT 裁决以及作品海报/演职员海报本地落盘。
    """
    work, _, _ = await _fast_fetch_tmdb_skeleton_impl(session, media_type, tmdb_id, enqueue_enrich=enqueue_enrich)
    return work


def _compute_tmdb_season_overview_sig(ov: dict[str, Any] | None) -> str:
    if not isinstance(ov, dict):
        return ""
    sid = ov.get("season_id", ov.get("id"))
    count = ov.get("episode_count")
    sn = ov.get("season_number")
    if (type(ov.get("tmdb_id")) is not int or ov["tmdb_id"] <= 0
            or type(sid) is not int or sid <= 0 or ov.get("id", sid) != sid
            or type(count) is not int or count < 0 or type(sn) is not int or sn <= 0):
        return ""
    payload = {
        "work": ov.get("tmdb_id"), "season_id": sid, "season_number": sn,
        "episode_count": count, "air_date": ov.get("season_air_date", ov.get("air_date")),
        "name": ov.get("season_name", ov.get("name")),
        "overview": ov.get("season_overview", ov.get("overview")),
    }
    return "v2:" + compute_payload_sha256(payload)[:24]


def _is_season_fresh_enough(comp_info: dict[str, Any], *, now_utc: datetime, max_age_days: int = 30) -> bool:
    stamp = _parse_valid_aware_past_dt(comp_info.get("last_complete_sync_at"), now_utc=now_utc)
    return stamp is not None and timedelta(0) <= now_utc - stamp < timedelta(days=max_age_days)


def _is_tmdb_season_stable_skippable(
    sn: int,
    *,
    existing_season_info: dict[str, Any] | None,
    existing_tmdb_snap_norm: dict[str, Any] | None,
    tmdb_overview: dict[str, Any] | None,
    tmdb_gap_seasons: set[int],
    dispute_gap_seasons: set[int],
    now_utc: datetime,
) -> tuple[bool, str]:
    """
    依据复审方案 3.3 节优先级 1~4 判定 TMDB 单季是否稳定可跳过：
    - 比较同源指纹 tmdb_overview_sig（不混比 TMDB episode_count 与融合后 total_episodes）；
    - 独立校验 _completeness、历史失败、集数分歧与低频保鲜抽查期。
    """
    if not existing_tmdb_snap_norm or not (existing_tmdb_snap_norm.get("episodes")):
        return False, "missing_tmdb_snapshot"
    if existing_season_info is None:
        return False, "missing_season_row"
    if sn in tmdb_gap_seasons or sn in dispute_gap_seasons:
        return False, "has_season_or_dispute_gap"
    if existing_season_info.get("season_broadcast_status") != "finished":
        return False, "not_finished"
    if existing_season_info.get("adjudication_source") in ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound"):
        return False, "adjudication_dispute"
    pt_ev = existing_season_info.get("pt_evidence") or {}
    comp = pt_ev.get("_completeness") if isinstance(pt_ev, dict) else None
    if not isinstance(comp, dict) or comp.get("complete") is not True or comp.get("failed_sources"):
        return False, "incomplete_or_failed_prev"
    if not _is_season_fresh_enough(comp, now_utc=now_utc):
        return False, "freshness_audit_due"
    sig = _compute_tmdb_season_overview_sig(tmdb_overview)
    if not sig or comp.get("tmdb_overview_sig") != sig or (tmdb_overview or {}).get("season_number") != sn:
        return False, "tmdb_overview_sig_changed"
    if any((existing_season_info.get("field_locks") or {}).get(k) for k in ("total_episodes", "episodes", "season_air_date", "season_number")):
        return False, "locked_season"
    if (tmdb_overview or {}).get("episode_count") != len(existing_tmdb_snap_norm["episodes"]):
        return False, "tmdb_same_source_ep_count_changed"
    return True, "stable_finished"


class _WorkSearchStub:
    """脱离 ORM Session 的轻量匹配上下文，用于阶段 B 纯网络期间进行置信度匹配"""

    def __init__(self, ctx: dict[str, Any]) -> None:
        self.title = str(ctx.get("title") or "")
        self.original_title = str(ctx.get("original_title") or "")
        self.en_title = str(ctx.get("en_title") or "")
        self.aliases = list(ctx.get("aliases") or [])
        self.release_year = ctx.get("release_year")


def _resolve_verified_douban_raw(
    existing_snap: dict[str, Any] | None,
    target_douban_id: str,
) -> dict[str, Any]:
    """仅保留与目标绑定 ID 严格一致的豆瓣原文快照，避免跨条目复制旧演职员/影片信息/时间戳（v1.2.12 H4）"""
    if not isinstance(existing_snap, dict) or not target_douban_id:
        return {}
    t_id = str(target_douban_id).strip()
    snap_ext = str(existing_snap.get("external_id") or "").strip()
    if snap_ext and snap_ext != t_id:
        return {}
    raw = existing_snap.get("raw_payload")
    if not isinstance(raw, dict) or not raw:
        return {}
    raw_id = str(raw.get("id") or raw.get("douban_id") or "").strip()
    if not raw_id or raw_id != t_id:
        return {}
    return raw


def _parse_valid_aware_past_dt(
    raw_val: Any,
    *,
    now_utc: datetime,
    future_tolerance_seconds: int = 300,
) -> datetime | None:
    """
    v1.2.14 P0-2(2)：严格校验验证时间戳：
    - 非法字符串、缺失时区（naive datetime）或超出容差（默认 5 分钟）的未来时间一律判无效；
    - 杜绝坏时间戳或伪造未来时间把陈旧快照长期续命。
    """
    if isinstance(raw_val, datetime):
        if raw_val.tzinfo is None:
            return None
        dt_u = raw_val.astimezone(timezone.utc)
    elif isinstance(raw_val, str) and raw_val.strip():
        try:
            parsed = datetime.fromisoformat(raw_val.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return None
        dt_u = parsed.astimezone(timezone.utc)
    else:
        return None
    if dt_u > now_utc + timedelta(seconds=max(0, int(future_tolerance_seconds))):
        return None
    return dt_u


def _compute_valid_unexpired_douban_subresources(
    *,
    existing_raw: dict[str, Any],
    existing_fetched_at: datetime | None,
    existing_ext_id: str,
    target_douban_id: str,
    sched_cfg: dict[str, Any],
    now_utc: datetime,
) -> set[str]:
    """
    识别同一绑定下当前仍有效且未过期的豆瓣子资源字段集合（v1.2.13 T1/T4 + v1.2.14 P0-2）：
    - 严格校验绑定 ID 一致，跨条目绝不认定有效；
    - 优先读取 _subresource_last_success_at（分离 attempted_at / negative_until，404 绝不刷新正值寿命）；
    - 非法、无时区或未来时间戳一律判无效；演职员与影片信息默认 7 天有效，评分分布默认 24 小时有效。
    """
    if not existing_raw or not target_douban_id:
        return set()
    if existing_ext_id and str(existing_ext_id) != str(target_douban_id):
        return set()
    raw_did = str(existing_raw.get("id") or existing_raw.get("douban_id") or "").strip()
    if raw_did and raw_did != str(target_douban_id):
        return set()

    sub_days = max(1, min(30, int(sched_cfg.get("douban_subresource_reuse_days", 7))))
    rating_hours = max(1, min(168, int(sched_cfg.get("douban_rating_reuse_hours", 24))))
    last_succ_map = (
        existing_raw.get("_subresource_last_success_at")
        if isinstance(existing_raw.get("_subresource_last_success_at"), dict)
        else {}
    )
    legacy_ts_map = (
        existing_raw.get("_subresource_fetched_at")
        if isinstance(existing_raw.get("_subresource_fetched_at"), dict)
        else {}
    )
    sub_status_map = (
        existing_raw.get("_subresource_status")
        if isinstance(existing_raw.get("_subresource_status"), dict)
        else {}
    )

    def _field_fresh(field_key: str, max_age: timedelta) -> bool:
        st_v = str(sub_status_map.get(field_key) or "").strip().lower()
        if st_v in ("not_found", "not_found_cached", "empty_payload", "invalid_payload"):
            return False
        has_explicit_ts = (field_key in last_succ_map) or (field_key in legacy_ts_map)
        if has_explicit_ts:
            raw_ts = last_succ_map.get(field_key) if (field_key in last_succ_map) else legacy_ts_map.get(field_key)
            ts_dt = _parse_valid_aware_past_dt(raw_ts, now_utc=now_utc)
            if ts_dt is None:
                return False
        else:
            ts_dt = _parse_valid_aware_past_dt(existing_fetched_at, now_utc=now_utc)
            if ts_dt is None:
                return False
        return (now_utc - ts_dt) < max_age

    valid_fields: set[str] = set()
    celeb_obj = existing_raw.get("_celebrities_detail")
    if isinstance(celeb_obj, dict) and (celeb_obj.get("actors") or celeb_obj.get("directors") or celeb_obj.get("writers")):
        if _field_fresh("celebrities", timedelta(days=sub_days)):
            valid_fields.add("celebrities")

    desc_obj = existing_raw.get("_desc_map")
    if isinstance(desc_obj, dict) and desc_obj:
        if _field_fresh("desc_html", timedelta(days=sub_days)):
            valid_fields.add("desc_html")

    rating_obj = existing_raw.get("_rating_detail")
    if isinstance(rating_obj, dict) and isinstance(rating_obj.get("stats"), list) and len(rating_obj["stats"]) == 5:
        if _field_fresh("rating", timedelta(hours=rating_hours)):
            valid_fields.add("rating")

    return valid_fields


def _extract_present_douban_subresources(existing_raw: dict[str, Any]) -> set[str]:
    """提取同绑定豆瓣快照中已实际抓取并落盘的非空子资源字段（用于已完成在播剧遇保护/预算暂缓时保 ready，不续期）"""
    if not isinstance(existing_raw, dict) or not existing_raw:
        return set()
    present: set[str] = set()
    celeb_obj = existing_raw.get("_celebrities_detail")
    if isinstance(celeb_obj, dict) and (celeb_obj.get("actors") or celeb_obj.get("directors") or celeb_obj.get("writers")):
        present.add("celebrities")
    desc_obj = existing_raw.get("_desc_map")
    if isinstance(desc_obj, dict) and desc_obj:
        present.add("desc_html")
    rating_obj = existing_raw.get("_rating_detail")
    if isinstance(rating_obj, dict) and isinstance(rating_obj.get("stats"), list) and len(rating_obj["stats"]) == 5:
        present.add("rating")
    return present


def _is_douban_subject_valid_unexpired(
    *,
    existing_raw: dict[str, Any],
    existing_fetched_at: datetime | None,
    existing_ext_id: str,
    target_douban_id: str,
    sched_cfg: dict[str, Any],
    now_utc: datetime,
) -> bool:
    """
    v1.2.14 P0-2 / P1-2 + v1.2.15 P0-C：判断同一绑定下豆瓣主体详情（work_meta / season subject）是否有效且未过期：
    - 拆开 _subject_last_success_at（真实主体成功时刻）、逐字段成功、最后尝试与快照落盘 fetched_at；
    - 优先按 _subject_last_success_at 校验，禁止通过纯缓存回写或子字段回写刷新 fetched_at 实现无限续期；
    - 未来时间、缺失可靠主体成功时间（如被仅复用/子字段写回覆盖且无 _subject_last_success_at）一律按待验证返回 False。
    """
    if not existing_raw or not target_douban_id:
        return False
    t_did = str(target_douban_id).strip()
    if str(existing_ext_id or "").strip() != t_did:
        return False
    raw_did = str(existing_raw.get("id") or existing_raw.get("douban_id") or "").strip()
    if raw_did != t_did:
        return False
    parsed_web = existing_raw.get("parsed") if isinstance(existing_raw.get("parsed"), dict) else {}
    raw_title = str(existing_raw.get("title") or parsed_web.get("title") or "").strip()
    if not raw_title:
        return False

    subj_hours = max(1, min(168, int(sched_cfg.get("douban_subject_reuse_hours", 24))))
    if "_subject_last_success_at" in existing_raw:
        subj_ok_dt = _parse_valid_aware_past_dt(existing_raw.get("_subject_last_success_at"), now_utc=now_utc)
        if subj_ok_dt is None:
            return False
        return (now_utc - subj_ok_dt) < timedelta(hours=subj_hours)

    # 历史快照尚无 _subject_last_success_at：若已被纯缓存/子字段回写标记污染，则不再信任 fetched_at，按待验证处理
    if existing_raw.get("_subject_reused_only"):
        return False
    fetched_dt = _parse_valid_aware_past_dt(existing_fetched_at, now_utc=now_utc)
    if fetched_dt is None:
        return False
    return (now_utc - fetched_dt) < timedelta(hours=subj_hours)


def _compute_douban_reusable_subresources(
    *,
    existing_raw: dict[str, Any],
    existing_fetched_at: datetime | None,
    existing_ext_id: str,
    target_douban_id: str,
    is_work_airing: bool,
    force_all_seasons: bool,
    has_subresource_gap: bool,
    missing_sub_fields: set[str] | None = None,
    sched_cfg: dict[str, Any],
    now_utc: datetime,
) -> set[str]:
    """
    计算豆瓣子资源（celebrities / desc_html / rating）可安全免抓复用的字段集合（v1.2.13 T4 按字段复用）：
    - 仅对非首次、非强制全量、非在播、绑定未变且本地已有有效非空子资源的作品生效；
    - 稳定完结非在播作品：演职员与简介默认 7 天复用，评分分布默认 24 小时复用；
    - 按字段独立排除有缺口项（如仅缺评分分布时保留有效演职员与简介免抓复用，绝不一刀切全量重抓）。
    """
    if force_all_seasons or is_work_airing or not existing_raw or not target_douban_id:
        return set()
    valid_fields = _compute_valid_unexpired_douban_subresources(
        existing_raw=existing_raw,
        existing_fetched_at=existing_fetched_at,
        existing_ext_id=existing_ext_id,
        target_douban_id=target_douban_id,
        sched_cfg=sched_cfg,
        now_utc=now_utc,
    )
    if not has_subresource_gap:
        return valid_fields
    explicit_missing: set[str] = {str(x).strip() for x in (missing_sub_fields or set()) if str(x).strip()}
    if not explicit_missing:
        for raw_g in (existing_raw.get("_subresource_gaps") or []):
            fk = str(raw_g or "").split(":", 1)[0].strip()
            if fk in ("celebrities", "desc_html", "rating"):
                explicit_missing.add(fk)
    if not explicit_missing:
        # 存在未指明具体字段的子资源缺口时保守重抓全部子资源
        return set()
    return valid_fields - explicit_missing


async def enrich_work_full(
    media_type: str,
    tmdb_id: int,
    *,
    sources_filter: list[str] | None = None,
    target_scope: dict[str, Any] | None = None,
    force_download_posters: bool = False,
    force_all_seasons: bool = False,
    lease_guard: Callable[[AsyncSession], Awaitable[bool]] | None = None,
    job_id: int | None = None,
    event_idempotency_key: str = "",
) -> dict[str, Any]:
    """
    深度四源补齐、全自动免人工裁决与海报持久化（短事务 + 定向采集 + 缺口精准对账）：
    阶段 A：短读事务读取配置、快照、锁与未解决缺口后立刻释放数据库连接；
    阶段 B：纯网络采集（支持 observe 只读采样 / active 定向跳过、NeoDB 202/429 保护、豆瓣子资源纳管）；
    阶段 C：短写事务复核租约与最新人工锁，原子落库快照、融合、缺口台账、分开排期与真实变更事件；
    阶段 D：事务外下载海报/头像并独立短事务更新资产路径。
    """
    factory = get_session_factory()
    prefetched_tmdb_raw: dict[str, Any] | None = None
    prefetched_tmdb_norm: dict[str, Any] | None = None

    # ---------------- 阶段 A：短读事务读取当前状态并释放会话 ----------------
    async with factory() as read_session:
        sources_cfg, runtime_cfg = await _load_configs(read_session)
        work = await read_session.scalar(select(Work).where(Work.media_type == media_type, Work.tmdb_id == tmdb_id))
        is_first_ingest = work is None
        if work is None:
            work, prefetched_tmdb_raw, prefetched_tmdb_norm = await _fast_fetch_tmdb_skeleton_impl(
                read_session, media_type, tmdb_id, enqueue_enrich=False, lease_guard=lease_guard
            )

        before_meta_fp = await compute_work_business_fingerprint(read_session, work, include_assets=False)
        work_id = int(work.id)
        work_ctx: dict[str, Any] = {
            "id": work_id,
            "media_type": work.media_type,
            "tmdb_id": int(work.tmdb_id),
            "title": str(work.title or ""),
            "original_title": str(work.original_title or ""),
            "en_title": str(work.en_title or ""),
            "aliases": list(work.aliases or []),
            "release_year": work.release_year,
            "is_anime": bool(work.is_anime),
            "category_group": str(work.category_group or "tv"),
            "genres": list(work.genres or []),
            "field_locks": dict(work.field_locks or {}),
            "needs_recheck": bool(work.needs_recheck),
            "adjudication_summary": str(work.adjudication_summary or ""),
            "poster_local_path": work.poster_local_path,
            "poster_source_url": work.poster_source_url,
            "sync_status": str(work.sync_status or "skeleton"),
            "work_status": str(work.work_status or "unknown"),
            "first_due_at": work.first_due_at,
            "next_check_at": work.next_check_at,
        }

        links_rows = list((await read_session.scalars(select(ExternalLink).where(ExternalLink.work_id == work_id))).all())
        ext_map_work: dict[str, str] = {l.source: l.external_id for l in links_rows if l.season_number == -1}
        ext_locks_work: dict[str, bool] = {l.source: bool(l.is_locked) for l in links_rows if l.season_number == -1}
        ext_map_season: dict[tuple[int, str], str] = {
            (int(l.season_number), l.source): l.external_id for l in links_rows if l.season_number >= 0
        }
        ext_locks_season: dict[tuple[int, str], bool] = {
            (int(l.season_number), l.source): bool(l.is_locked) for l in links_rows if l.season_number >= 0
        }
        existing_seasons_ctx: dict[int, dict[str, Any]] = {
            int(s.season_number): {
                "season_broadcast_status": str(s.season_broadcast_status or "unknown"),
                "total_episodes": s.total_episodes,
                "season_year": s.season_year,
                "field_locks": dict(s.field_locks or {}),
                "pt_evidence": dict(s.pt_evidence or {}) if isinstance(s.pt_evidence, dict) else {},
                "adjudication_source": str(s.adjudication_source or ""),
            }
            for s in (await read_session.scalars(select(Season).where(Season.work_id == work_id))).all()
        }
        existing_snaps_rows = list(
            (await read_session.scalars(select(SourceSnapshot).where(SourceSnapshot.work_id == work_id))).all()
        )
        existing_snaps_ctx: dict[tuple[str, int], dict[str, Any]] = {
            (str(s.source), int(s.season_number)): {
                "normalized_data": dict(s.normalized_data or {}) if isinstance(s.normalized_data, dict) else {},
                "raw_payload": dict(s.raw_payload or {}) if isinstance(s.raw_payload, dict) else {},
                "external_id": str(s.external_id or ""),
                "fetched_at": s.fetched_at,
            }
            for s in existing_snaps_rows
        }
        open_gap_rows = list(
            (
                await read_session.scalars(
                    select(WorkRecheckGap).where(
                        WorkRecheckGap.work_id == work_id,
                        WorkRecheckGap.status == GAP_STATUS_OPEN,
                    )
                )
            ).all()
        )
        open_gaps_ctx = [
            {
                "source": str(g.source),
                "resource_kind": str(g.resource_kind),
                "season_number": int(g.season_number),
                "reason": str(g.reason or ""),
                "next_allowed_at": g.next_allowed_at,
                "opened_at": g.opened_at,
                "created_at": g.created_at,
                "evidence_json": dict(g.evidence_json or {}) if isinstance(g.evidence_json, dict) else {},
                "last_error": str(g.last_error or ""),
                "attempt_count": int(g.attempt_count or 0),
            }
            for g in open_gap_rows
        ]
        verif_fact_rows = list(
            (await read_session.scalars(select(WorkVerificationFact).where(WorkVerificationFact.work_id == work_id))).all()
        )
        verif_facts_ctx = [
            {
                "source": str(f.source),
                "resource_kind": str(f.resource_kind),
                "season_number": int(f.season_number),
                "outcome": str(f.outcome),
                "evidence_version": str(f.evidence_version or "v1"),
                "bound_external_id": str(f.bound_external_id or ""),
                "content_sig": str(f.content_sig or ""),
                "valid_until": f.valid_until,
                "next_allowed_at": f.next_allowed_at,
                "detail": str(f.detail or ""),
            }
            for f in verif_fact_rows
        ]
    # 读会话已关闭：以下网络请求全程不占用数据库连接

    now_utc = utcnow()
    now_iso = now_utc.isoformat()
    sched_cfg = (runtime_cfg or {}).get("scheduler") or {}
    # v1.2.12 H8：同步豆瓣恢复爬坡参数至限流器（只收紧，不突破 0.2 req/s）
    rate_circuit_manager.configure_search_ramp(
        "douban",
        duration_seconds=int(sched_cfg.get("douban_search_ramp_duration_seconds", 600)),
        interval_seconds=int(sched_cfg.get("douban_search_ramp_interval_seconds", 120)),
    )
    protection_defer_max_min = max(15, min(360, int(sched_cfg.get("protection_defer_max_minutes", 120))))
    scope_dict = target_scope if isinstance(target_scope, dict) else {}

    tmdb_gap_seasons = {
        g["season_number"]
        for g in open_gaps_ctx
        if g["source"] == "tmdb" and g["resource_kind"] == "season" and g["season_number"] >= 0
    }
    dispute_gap_seasons = {
        g["season_number"]
        for g in open_gaps_ctx
        if g["resource_kind"] == "episode_dispute" and g["season_number"] >= 0
    }

    is_work_airing = (
        work_ctx["work_status"] in ("returning", "upcoming")
        or any(s["season_broadcast_status"] == "airing" for sn, s in existing_seasons_ctx.items() if sn > 0)
    )
    title_year_sig_cur = hashlib.sha256(
        f"{work_ctx['title']}|{work_ctx['original_title']}|{work_ctx['release_year'] or ''}".encode("utf-8")
    ).hexdigest()[:24]
    reusable_verified_sources: set[str] = set()
    open_gap_sources = {g["source"] for g in open_gaps_ctx}
    for vf in verif_facts_ctx:
        if vf["season_number"] != -1 or vf["resource_kind"] != "work_meta":
            continue
        if vf["outcome"] not in ("verified", "no_match_confirmed"):
            continue
        v_dt = vf["valid_until"]
        if v_dt is not None:
            if v_dt.tzinfo is None:
                v_dt = v_dt.replace(tzinfo=timezone.utc)
            if v_dt <= now_utc:
                continue
        v_src = vf["source"]
        if v_src in open_gap_sources:
            continue
        cur_b = str(tmdb_id) if v_src == "tmdb" else str(ext_map_work.get(v_src) or "")
        if vf["outcome"] == "verified" and vf["bound_external_id"] and cur_b and vf["bound_external_id"] != cur_b:
            continue
        if vf["outcome"] == "no_match_confirmed" and (cur_b or (vf["content_sig"] and vf["content_sig"] != title_year_sig_cur)):
            continue
        if v_src == "tmdb" and (dispute_gap_seasons or tmdb_gap_seasons or not existing_snaps_ctx.get(("tmdb", -1))):
            continue
        if v_src == "douban" and dispute_gap_seasons:
            continue
        reusable_verified_sources.add(v_src)

    # P0-1 统一决策纯函数：调度器与 Worker 严格共用固定分桶、来源意图与回退重审规则
    targeted_decision = resolve_targeted_ingest_decision(
        media_type=media_type,
        tmdb_id=tmdb_id,
        sched_cfg=sched_cfg,
        target_scope=scope_dict,
        sources_filter=sources_filter,
        force_all_seasons=force_all_seasons,
        is_first_ingest=is_first_ingest,
        is_work_airing=is_work_airing,
        open_gaps=open_gaps_ctx,
        reusable_verified_sources=reusable_verified_sources,
        has_tmdb_work_snap=bool(existing_snaps_ctx.get(("tmdb", -1))),
    )
    targeted_mode = str(targeted_decision["targeted_mode"])
    effective_targeted_mode = str(targeted_decision["effective_targeted_mode"])
    sample_percent = int(targeted_decision["sample_percent"])
    sampled_in = bool(targeted_decision["sampled_in"])
    plan_origin = str(targeted_decision["plan_origin"])
    history_mode = sched_cfg.get("tmdb_history_season_mode", "inherit")
    history_pct = sched_cfg.get("tmdb_history_season_percent", 0)
    history_eligible = (
        media_type == "tv" and plan_origin == "auto_patrol" and not is_work_airing
        and not is_first_ingest and not force_all_seasons and not dispute_gap_seasons
        and not any(work_ctx["field_locks"].values()) and not any(ext_locks_work.values())
        and not any(ext_locks_season.values())
    )
    history_sample = (history_mode == "pilot" and history_eligible and type(history_pct) is int
                      and history_pct in (5, 20, 100) and is_work_in_targeted_sample(media_type, tmdb_id, history_pct))
    stale_auto_scope_reverted = bool(targeted_decision["stale_auto_scope_reverted"])
    explicit_targeted_scope = bool(targeted_decision["explicit_targeted_scope"])
    scope_targets: list[tuple[str, str, int]] = list(targeted_decision["scope_targets"])
    explicit_seasons_scope: set[int] = set(targeted_decision["explicit_seasons_scope"])
    explicit_rkinds_scope: set[str] = set(targeted_decision["explicit_rkinds_scope"])
    would_skip_sources: list[str] = list(targeted_decision["would_skip_sources"])
    allowed: set[str] = set(targeted_decision["allowed_sources"])

    src_target_rkinds: dict[str, set[str]] = {}
    src_target_seasons: dict[str, set[int]] = {}
    if scope_targets:
        for t_s, t_rk, t_sn in scope_targets:
            src_target_rkinds.setdefault(t_s, set()).add(t_rk)
            if t_sn >= 0:
                src_target_seasons.setdefault(t_s, set()).add(t_sn)

    scope_trigger = str(scope_dict.get("trigger") or "").strip().lower()
    ops_to_sync_worker: dict[str, tuple[str, ...]] = {
        "tmdb": ("tmdb_detail", "tmdb_season"),
        "douban": (
            "douban_search",
            "douban_subject",
            "douban_sub_celebrities",
            "douban_sub_desc_html",
            "douban_sub_rating",
        ),
        "neodb": ("neodb_fetch_external", "neodb_fetch_uuid"),
        "bangumi": ("bangumi_subject", "bangumi_search"),
    }
    cooling_now: set[str] = set()
    op_cooling_now: dict[tuple[str, str], bool] = {}
    for _csrc in ("tmdb", "neodb", "bangumi", "douban"):
        await rate_circuit_manager.sync_shared_cooldown_batch(_csrc, ops_to_sync_worker.get(_csrc, ()))
        if rate_circuit_manager.is_source_blocked_or_cooling(_csrc):
            cooling_now.add(_csrc)
        for _cop in ops_to_sync_worker.get(_csrc, ()):
            if rate_circuit_manager.is_source_blocked_or_cooling(_csrc, operation=_cop):
                op_cooling_now[(_csrc, _cop)] = True
    if rate_circuit_manager.coordination_degraded:
        cooling_now.add("douban")
    search_ramp_throttled_now, _ = rate_circuit_manager.is_search_ramp_throttled("douban")
    if search_ramp_throttled_now:
        op_cooling_now[("douban", "douban_search")] = True

    # 1) v1.2.13 T2 + v1.2.14 P0-4 统一领取后可执行与排期判断：共用 plan_work_gap_schedule（独立事项取最早，绝不以 7 天映射拖延 20 分钟复查）
    from app.services.gaps import plan_work_gap_schedule

    should_defer_cooling = False
    defer_sources: set[str] = set()
    early_mapping_backoff_sources: set[str] = set()
    planned_defer_until: datetime | None = None
    planned_prot_by_gap: dict[tuple[str, str, int], datetime] = {}
    mixed_blocked_aux_sources: set[str] = set()
    init_title_year_sig = hashlib.sha256(
        f"{work_ctx['title'] or ''}|{work_ctx['original_title'] or ''}|{work_ctx['release_year'] or ''}".encode("utf-8")
    ).hexdigest()[:24]
    if (
        not is_first_ingest
        and not force_all_seasons
        and sources_filter is None
        and plan_origin != "user_explicit"
    ):
        if scope_trigger in ("patrol_recheck", "patrol_airing") and open_gaps_ctx:
            gap_plan_now = plan_work_gap_schedule(
                open_gaps_ctx,
                tmdb_id=tmdb_id,
                bound_work_sources=set(ext_map_work.keys()),
                bound_season_sources=set(ext_map_season.keys()),
                cooling_sources=cooling_now,
                op_cooling_map=op_cooling_now,
                search_ramp_throttled=search_ramp_throttled_now,
                current_title_year_sig=init_title_year_sig,
                now=now_utc,
                protection_defer_max_minutes=protection_defer_max_min,
            )
            runnable_g_now = gap_plan_now["runnable_gaps"]
            blocked_g_now = gap_plan_now["blocked_gaps"]
            if scope_trigger == "patrol_recheck" and not is_work_airing:
                if explicit_targeted_scope and allowed and allowed.issubset(cooling_now):
                    should_defer_cooling = True
                    defer_sources = set(allowed)
                elif not runnable_g_now and blocked_g_now:
                    should_defer_cooling = True
                    defer_sources = {str(bg["source"]) for bg in blocked_g_now if bg.get("source")}
                    early_mapping_backoff_sources = set(gap_plan_now["mapping_backoff_sources"])
                    planned_defer_until = gap_plan_now["earliest_next_at"]
                    planned_prot_by_gap = dict(gap_plan_now["protection_caused_next_at"])
            if not should_defer_cooling and blocked_g_now:
                # 混合任务（部分可执行或在播 TMDB 核心可执行）：先做可执行部分，完全受阻的辅助源本轮跳过并保留未验证缺口
                runnable_srcs_now = {str(rg["source"]) for rg in runnable_g_now if rg.get("source")}
                blocked_srcs_now = {str(bg["source"]) for bg in blocked_g_now if bg.get("source")}
                for b_aux in ("douban", "neodb", "bangumi"):
                    if b_aux in blocked_srcs_now and b_aux not in runnable_srcs_now:
                        mixed_blocked_aux_sources.add(b_aux)
        elif (
            scope_trigger == "patrol_recheck"
            and not is_work_airing
            and explicit_targeted_scope
            and allowed
            and allowed.issubset(cooling_now)
        ):
            should_defer_cooling = True
            defer_sources = set(allowed)
        elif (
            scope_trigger == "patrol_freshness"
            and not work_ctx["needs_recheck"]
            and work_ctx["sync_status"] == "ready"
            and not open_gaps_ctx
            and bool(cooling_now & {"tmdb", "douban"})
        ):
            should_defer_cooling = True
            defer_sources = cooling_now & {"tmdb", "douban"}

    if should_defer_cooling:
        from app.sources.douban import bump_douban_reduction_counter

        bump_douban_reduction_counter("zero_req_cooling_rescheduled", 1)
        if "douban" in early_mapping_backoff_sources:
            bump_douban_reduction_counter("mapping_backoff_skipped", 1)
        defer_until = planned_defer_until or compute_cooling_defer_until(tmdb_id, defer_sources or {"douban"}, now=now_utc)
        async with factory() as defer_session:
            if lease_guard is not None and not await lease_guard(defer_session):
                from app.services.ingest_jobs import LeaseLostError

                raise LeaseLostError(f"租约在延后冷却排期前已失效 ({media_type}:{tmdb_id})")
            w_def = await defer_session.get(Work, work_id)
            cur_ver = int(w_def.data_version) if w_def is not None else 0
            cur_sync = str(w_def.sync_status) if w_def is not None else work_ctx["sync_status"]
            cur_recheck = bool(w_def.needs_recheck) if w_def is not None else work_ctx["needs_recheck"]
            if w_def is not None:
                prev_nc = w_def.next_check_at
                if prev_nc is not None and prev_nc.tzinfo is None:
                    prev_nc = prev_nc.replace(tzinfo=timezone.utc)
                if w_def.first_due_at is None and prev_nc is not None and prev_nc <= now_utc:
                    w_def.first_due_at = prev_nc
                if prev_nc is None or prev_nc < defer_until:
                    w_def.next_check_at = defer_until
                if scope_trigger == "patrol_recheck" and defer_sources:
                    open_g_rows = list(
                        (
                            await defer_session.scalars(
                                select(WorkRecheckGap).where(
                                    WorkRecheckGap.work_id == work_id,
                                    WorkRecheckGap.status == GAP_STATUS_OPEN,
                                    WorkRecheckGap.source.in_(sorted(defer_sources)),
                                )
                            )
                        ).all()
                    )
                    for og in open_g_rows:
                        og_key = (str(og.source), str(og.resource_kind), int(og.season_number))
                        target_og_dt = planned_prot_by_gap.get(og_key)
                        if target_og_dt is None and not planned_prot_by_gap and str(og.source) in cooling_now:
                            target_og_dt = defer_until
                        if target_og_dt is not None:
                            prev_na = og.next_allowed_at
                            if prev_na is not None and prev_na.tzinfo is None:
                                prev_na = prev_na.replace(tzinfo=timezone.utc)
                            if prev_na is None or prev_na < target_og_dt:
                                og.next_allowed_at = target_og_dt
                                og.updated_at = now_utc
                await defer_session.commit()
        return {
            "ok": True,
            "work_id": work_id,
            "media_type": media_type,
            "tmdb_id": tmdb_id,
            "title": work_ctx["title"],
            "fetched_sources": [],
            "verified_sources": [],
            "errors": {},
            "failed_seasons": {},
            "enrichment_complete": False,
            "deferred_cooling": True,
            "defer_reason": "source_cooling_deferred",
            "deferred_sources": sorted(defer_sources),
            "mapping_backoff_skipped_sources": sorted(early_mapping_backoff_sources),
            "deferred_until": defer_until.isoformat(),
            "sync_status": cur_sync,
            "needs_recheck": cur_recheck,
            "data_version": cur_ver,
            "data_available": True,
        }

    # 2) 熔断防倒灌与混合任务可执行裁剪（T1/T2）：
    # - 已完成作品在播追更/常规保鲜期间遇辅助源整源保护，跳过该辅助源保留旧快照；
    # - 混合复核/在播任务中某辅助源缺口全部受阻（next_allowed_at / 操作冷却 / 爬坡），本轮跳过该受阻源，先完成可执行源且不误销未执行缺口
    cooling_aux_skipped: list[str] = []
    if mixed_blocked_aux_sources:
        for _m_aux in sorted(mixed_blocked_aux_sources):
            if _m_aux in allowed:
                allowed.discard(_m_aux)
                cooling_aux_skipped.append(_m_aux)
    if (
        scope_trigger in ("patrol_airing", "patrol_freshness")
        and not is_first_ingest
        and not force_all_seasons
        and sources_filter is None
        and not work_ctx["needs_recheck"]
        and work_ctx["sync_status"] == "ready"
        and not open_gaps_ctx
    ):
        for _aux in ("douban", "neodb", "bangumi"):
            if _aux not in allowed:
                continue
            aux_op_cooled = False
            if _aux == "neodb":
                aux_op_cooled = bool(
                    op_cooling_now.get(("neodb", "neodb_fetch_uuid"))
                    or (not ext_map_work.get("neodb") and op_cooling_now.get(("neodb", "neodb_fetch_external")))
                )
            elif _aux == "douban":
                has_db_bind = bool(ext_map_work.get("douban") or ext_map_season.get((1, "douban")))
                aux_op_cooled = bool(
                    (not has_db_bind and (search_ramp_throttled_now or op_cooling_now.get(("douban", "douban_search"))))
                    or (has_db_bind and op_cooling_now.get(("douban", "douban_subject")))
                )
            elif _aux == "bangumi":
                aux_op_cooled = bool(op_cooling_now.get(("bangumi", "bangumi_subject")))
            if _aux in cooling_now or aux_op_cooled:
                allowed.discard(_aux)
                if _aux not in cooling_aux_skipped:
                    cooling_aux_skipped.append(_aux)
    # T3 保鲜保底“仅核验变化字段”：当作品所有辅助源均在有效验证期内且非在播时，保底任务不重复冲击已验证未过期的慢辅助源
    if history_mode == "inherit" and bool(scope_dict.get("verify_changed_only")) and scope_trigger == "patrol_freshness" and not is_work_airing and not open_gaps_ctx:
        for _f_aux in ("douban", "neodb", "bangumi"):
            if _f_aux in reusable_verified_sources and _f_aux in allowed:
                allowed.discard(_f_aux)

    work_stub = _WorkSearchStub(work_ctx)
    fetched_sources: list[str] = []
    verified_sources: set[str] = set()
    no_match_sources: set[str] = set()
    fetched_seasons_ok: dict[str, set[int]] = {}
    errors: dict[str, Any] = {}
    error_retry_after: dict[str, datetime] = {}
    failed_seasons: dict[str, list[int]] = {}
    unmatched_candidates: dict[str, list[dict[str, Any]]] = {}
    season_completeness: dict[int, dict[str, Any]] = {}
    douban_subresource_gaps: list[str] = []
    douban_subresource_gaps_by_season: dict[int, list[str]] = {}
    douban_subresources_evaluated_seasons: set[int] = set()
    douban_verified_sub_fields_by_season: dict[int, set[str]] = {}
    douban_full_sub_checked_seasons: set[int] = set()
    douban_season_subject_ids: dict[int, str] = {}
    mediaflow_mapping_result: dict[str, Any] = {}
    bangumi_subresource_gaps: list[str] = []
    bangumi_valid_old_sub_fields: set[str] = set()
    error_kinds_by_source: dict[str, str] = {}
    neodb_accepted_pending = False
    # v1.2.12 H9/H10 + v1.2.13 T1/T4：保护类暂缓、同绑定有效旧值与可信无匹配负缓存独立追踪
    protection_deferred_sources: dict[str, dict[str, Any]] = {}
    protection_deferred_seasons: dict[str, dict[int, dict[str, Any]]] = {}
    valid_old_subresources_by_season: dict[int, set[str]] = {}
    existing_subresource_fields_by_season: dict[int, set[str]] = {}
    douban_double_404_facts: list[dict[str, Any]] = []
    tmdb_unbroadcast_seasons: dict[int, datetime] = {}
    tmdb_undated_empty_seasons: dict[int, str] = {}
    reservation_skips: dict[int, datetime] = {}
    tmdb_new_seasons_detected = False
    no_match_cache_reused_sources: set[str] = set()
    mapping_backoff_skipped_sources: set[str] = set()
    work_title_year_sig = hashlib.sha256(
        f"{work_ctx['title'] or ''}|{work_ctx['original_title'] or ''}|{work_ctx['release_year'] or ''}".encode("utf-8")
    ).hexdigest()[:24]

    existing_valid_sources: set[str] = set()
    stale_expired_sources: set[str] = set()
    is_already_ready_work = bool(
        not is_first_ingest and not work_ctx["needs_recheck"] and work_ctx["sync_status"] == "ready"
    )
    for _vsrc in ("douban", "neodb", "bangumi"):
        has_v_bind = bool(ext_map_work.get(_vsrc)) or any(bs_src == _vsrc for _, bs_src in ext_map_season)
        has_v_snap = bool(existing_snaps_ctx.get((_vsrc, -1))) or bool(existing_snaps_ctx.get((_vsrc, 1)))
        has_v_open = any(
            g["source"] == _vsrc and g["resource_kind"] in ("work_meta", "mapping", "legacy_unclassified")
            for g in open_gaps_ctx
        )
        src_meta_facts = [
            vf
            for vf in verif_facts_ctx
            if vf["source"] == _vsrc
            and vf["resource_kind"] == "work_meta"
            and vf["season_number"] == -1
            and vf["outcome"] in ("verified", "no_match_confirmed")
        ]
        fact_explicitly_expired = False
        fact_valid_unexpired = False
        for vf in src_meta_facts:
            vf_bound = str(vf.get("bound_external_id") or "")
            cur_bound = str(ext_map_work.get(_vsrc) or "")
            if vf["outcome"] == "verified" and cur_bound and vf_bound and vf_bound != cur_bound:
                fact_explicitly_expired = True
                continue
            vf_sig = str(vf.get("content_sig") or "")
            if vf_sig and work_title_year_sig and vf_sig != work_title_year_sig:
                fact_explicitly_expired = True
                continue
            vu = vf.get("valid_until")
            if vu is not None:
                vu_u = vu.replace(tzinfo=timezone.utc) if vu.tzinfo is None else vu.astimezone(timezone.utc)
                if vu_u <= now_utc:
                    fact_explicitly_expired = True
                    continue
            fact_valid_unexpired = True
        if fact_explicitly_expired and not fact_valid_unexpired:
            stale_expired_sources.add(_vsrc)
        has_v_no_match = any(
            vf["outcome"] == "no_match_confirmed" and not vf["bound_external_id"]
            for vf in src_meta_facts
            if (vf.get("valid_until") is None or (
                (vf["valid_until"].replace(tzinfo=timezone.utc) if vf["valid_until"].tzinfo is None else vf["valid_until"].astimezone(timezone.utc)) > now_utc
            ))
        )
        if not has_v_open and _vsrc not in stale_expired_sources and (
            (has_v_bind and has_v_snap)
            or (is_already_ready_work and (_vsrc in reusable_verified_sources or has_v_no_match))
        ):
            existing_valid_sources.add(_vsrc)

    def _should_skip_mapping_backoff(src_name: str) -> bool:
        """v1.2.12 H10：低置信映射缺口在标题/年份未变且处于逐级退避期内时，自动任务暂缓重复搜索"""
        if force_all_seasons or is_first_ingest or plan_origin == "user_explicit" or sources_filter is not None:
            return False
        for g in open_gaps_ctx:
            if g["source"] == src_name and g["resource_kind"] == "mapping" and g["season_number"] == -1:
                ev = g.get("evidence_json") or {}
                if ev.get("title_year_sig") and ev.get("title_year_sig") != work_title_year_sig:
                    return False
                na = g.get("next_allowed_at")
                if na is not None:
                    na_u = na.replace(tzinfo=timezone.utc) if na.tzinfo is None else na.astimezone(timezone.utc)
                    if na_u > now_utc:
                        return True
        return False

    raw_source_origin = str(scope_dict.get("source_origin") or "").strip().lower()
    is_explicit_manual_call = bool(
        force_all_seasons
        or sources_filter is not None
        or str(scope_dict.get("plan_origin") or "").strip().lower() == "user_explicit"
    )

    def _can_reuse_confirmed_no_match(src_name: str, live_ty_sig: str) -> bool:
        """
        v1.2.13 T4：可信无匹配短期负缓存复用（网络错误/低置信绝不写入，标题/年份/人工绑定/证据版本变化或到期自动失效）：
        - 即使在 targeted_ingest_mode=observe 期间也可直接省去无谓的重复上游搜索；人工显式强制重刷可穿透重查。
        """
        if is_first_ingest or is_explicit_manual_call:
            return False
        if ext_map_work.get(src_name) or ext_locks_work.get(src_name):
            return False
        if any(bs_src == src_name for _, bs_src in ext_map_season) or any(ls_src == src_name and locked for (_, ls_src), locked in ext_locks_season.items()):
            return False
        if any(g["source"] == src_name for g in open_gaps_ctx):
            return False
        for vf in verif_facts_ctx:
            if vf["source"] != src_name or vf["resource_kind"] != "work_meta" or vf["season_number"] != -1:
                continue
            if vf["outcome"] != "no_match_confirmed":
                continue
            if vf.get("evidence_version") and vf["evidence_version"] != VERIFICATION_EVIDENCE_VERSION:
                continue
            if vf["bound_external_id"]:
                continue
            if not vf["content_sig"] or vf["content_sig"] != live_ty_sig:
                continue
            v_dt = vf["valid_until"]
            if v_dt is None:
                continue
            v_dt_u = v_dt.replace(tzinfo=timezone.utc) if v_dt.tzinfo is None else v_dt.astimezone(timezone.utc)
            if v_dt_u > now_utc:
                return True
        return False

    def _find_persisted_douban_double_404(
        target_douban_id: str,
        season_num: int,
        live_ty_sig: str,
    ) -> tuple[datetime | None, int]:
        """v1.2.16 P1-2：从数据库 WorkVerificationFact 检索可失效豆瓣双 404 阶梯退避（换绑/改片名年份/强刷立即失效）"""
        t_did = str(target_douban_id or "").strip()
        if not t_did:
            return None, 0
        want_rk = "work_meta" if int(season_num) == -1 else "season"
        prev_hits = 0
        active_until: datetime | None = None
        for vf in verif_facts_ctx:
            if (
                vf["source"] != "douban"
                or vf["resource_kind"] != want_rk
                or int(vf["season_number"]) != int(season_num)
                or vf["outcome"] != "double_404_backoff"
            ):
                continue
            if str(vf.get("bound_external_id") or "").strip() != t_did:
                continue
            if vf.get("content_sig") and live_ty_sig and vf["content_sig"] != live_ty_sig:
                continue
            m_hits = re.search(r"double_404_hits=(\d+)", str(vf.get("detail") or ""))
            if m_hits:
                prev_hits = max(prev_hits, int(m_hits.group(1)))
            else:
                prev_hits = max(prev_hits, 1)
            na_dt = vf.get("next_allowed_at") or vf.get("valid_until")
            if na_dt is not None:
                na_u = na_dt.replace(tzinfo=timezone.utc) if na_dt.tzinfo is None else na_dt.astimezone(timezone.utc)
                if na_u > now_utc and not is_first_ingest and not is_explicit_manual_call:
                    if active_until is None or na_u > active_until:
                        active_until = na_u
        return active_until, prev_hits

    def _is_subresource_gap_aged(src_name: str, snums: tuple[int, ...], min_hours: float = 6.0) -> bool:
        """v1.2.13 T4 + v1.2.14 P0-4：优先按子资源缺口本轮打开时间 opened_at（重开即重置）判断可选超龄保底"""
        cutoff_dt = now_utc - timedelta(hours=max(1.0, float(min_hours)))
        for g in open_gaps_ctx:
            if g["source"] == src_name and g["resource_kind"] == "subresources" and g["season_number"] in snums:
                c_at = g.get("opened_at") or g.get("created_at")
                if c_at is not None:
                    c_u = c_at.replace(tzinfo=timezone.utc) if c_at.tzinfo is None else c_at.astimezone(timezone.utc)
                    if c_u <= cutoff_dt:
                        return True
        return False

    def _classify_task_origin() -> str:
        raw_so = str(scope_dict.get("source_origin") or "").strip().lower()
        if raw_so in ("emby_auto", "emby_api"):
            return "emby_batch"
        if scope_trigger in ("patrol_recheck", "patrol_airing", "patrol_freshness"):
            return scope_trigger
        if plan_origin == "user_explicit":
            return "user_explicit"
        if plan_origin == "legacy_unknown":
            return "legacy_batch"
        return "other"

    would_skip_tmdb_seasons: list[int] = []
    actual_skipped_tmdb_seasons: list[int] = []
    would_reuse_en_seasons: list[int] = []
    actual_reused_en_seasons: list[int] = []
    season_reuse_reasons: dict[int, str] = {}
    tmdb_season_fetch_stats: dict[str, int] = {
        "fetched": 0,
        "reused_valid": 0,
        "fallback_failed": 0,
        "not_requested": 0,
        "en_empty": 0,
        "en_incomplete": 0,
        "en_duplicate_episode_number": 0,
        "unbroadcast_empty": 0,
        "zh_duplicate_episode_number": 0,
        "season_id_mismatch": 0,
        "en_id_mismatch": 0,
    }
    actual_tmdb_http_requests = 0
    used_lightweight_reuse = bool(scope_dict.get("verify_changed_only"))
    bangumi_verified_sub_fields: list[str] = []
    douban_work_meta_verified = False
    bangumi_work_meta_verified = False
    tmdb_all_seasons_nums: list[int] = []

    pending_snapshots: list[tuple[str, dict[str, Any], dict[str, Any], int, str]] = []
    pending_links: list[tuple[str, str, int, str]] = []

    # ---------------- 阶段 B1：TMDB 详情 + 精准季级增量 ----------------
    tmdb_norm: dict[str, Any] = {}
    if "tmdb" in allowed and is_source_enabled(sources_cfg, "tmdb") and (sources_cfg["sources"]["tmdb"].get("api_key")):
        tmdb = TMDBClient(sources_cfg)
        try:
            if prefetched_tmdb_raw is not None and prefetched_tmdb_norm is not None:
                raw = prefetched_tmdb_raw
                tmdb_norm = dict(prefetched_tmdb_norm)
                actual_tmdb_http_requests += 1
            elif media_type == "movie":
                raw = await tmdb.fetch_movie_detail(tmdb_id)
                tmdb_norm = tmdb.normalize_movie(raw)
                actual_tmdb_http_requests += 1
            else:
                raw = await tmdb.fetch_tv_detail(tmdb_id)
                tmdb_norm = tmdb.normalize_tv(raw)
                actual_tmdb_http_requests += 1

            if media_type == "tv":
                sem = asyncio.Semaphore(4)
                tmdb_seasons_overview = {
                    int(s["season_number"]): s for s in (tmdb_norm.get("seasons") or []) if "season_number" in s
                }
                all_season_nums = [int(sn) for sn in (tmdb_norm.get("seasons_present") or [])]
                tmdb_all_seasons_nums = list(all_season_nums)
                tmdb_scoped_seasons = (
                    src_target_seasons.get("tmdb", set())
                    if scope_targets
                    else (explicit_seasons_scope if explicit_targeted_scope else set())
                )
                tmdb_has_work_wide_target = any(
                    t_s == "tmdb" and t_sn < 0 for t_s, _t_rk, t_sn in scope_targets
                )
                # v1.2.14 P0-1：若显式请求了库内不存在/未返回的特定季（如请求 S2 但上游仅返回 S1），绝不可漏写失败或误标已验证
                if explicit_targeted_scope and tmdb_scoped_seasons:
                    present_sn_set = set(all_season_nums)
                    for req_sn in sorted(tmdb_scoped_seasons):
                        if req_sn not in present_sn_set:
                            failed_seasons.setdefault("tmdb", []).append(int(req_sn))
                            errors.setdefault("tmdb_seasons", {})[str(req_sn)] = f"TMDB 总览不存在第 {req_sn} 季，未获验证证据"

                seasons_to_fetch: list[int] = []
                reservations = {v["season_number"]: v for v in verif_facts_ctx
                                if v["source"] == "tmdb" and v["resource_kind"] == "season"
                                and v["outcome"] == "unbroadcast_season_pending"}
                stable_seasons_set: set[int] = set()
                for sn in all_season_nums:
                    existing_snap_entry = existing_snaps_ctx.get(("tmdb", sn))
                    existing_snap_norm = existing_snap_entry["normalized_data"] if existing_snap_entry else None
                    prev_raw_s = existing_snap_entry.get("raw_payload") if (existing_snap_entry and isinstance(existing_snap_entry.get("raw_payload"), dict)) else {}
                    ov = tmdb_seasons_overview.get(sn)
                    ov_sig = _compute_tmdb_season_overview_sig(ov)

                    if explicit_targeted_scope and tmdb_scoped_seasons and not tmdb_has_work_wide_target and sn not in tmdb_scoped_seasons:
                        actual_skipped_tmdb_seasons.append(sn)
                        season_reuse_reasons[sn] = "outside_targeted_season_scope"
                        season_completeness[sn] = {"skipped_stable": True, "tmdb_overview_sig": ov_sig}
                        continue

                    reservation = reservations.get(sn)
                    if (reservation and ov_sig and plan_origin == "auto_patrol" and not is_explicit_manual_call
                            and sn not in tmdb_gap_seasons and sn not in dispute_gap_seasons
                            and ov and ov.get("episode_count") == 0
                            and str(ov.get("season_air_date") or "") > today_cst().isoformat()
                            and reservation["bound_external_id"] == f"{tmdb_id}:S{sn}"
                            and reservation["detail"] == f"unbroadcast:{ov_sig}"
                            and reservation["next_allowed_at"] and reservation["next_allowed_at"] > now_utc):
                        reservation_skips[sn] = reservation["next_allowed_at"]
                        season_reuse_reasons[sn] = "unbroadcast_not_due"
                        used_lightweight_reuse = True
                        continue

                    stable_ok, stable_reason = _is_tmdb_season_stable_skippable(
                        sn,
                        existing_season_info=existing_seasons_ctx.get(sn),
                        existing_tmdb_snap_norm=existing_snap_norm,
                        tmdb_overview=ov,
                        tmdb_gap_seasons=tmdb_gap_seasons,
                        dispute_gap_seasons=dispute_gap_seasons,
                        now_utc=now_utc,
                    )
                    if history_mode == "pilot" and (
                        not history_eligible or any(g["season_number"] == sn for g in open_gaps_ctx)
                        or any((existing_seasons_ctx.get(sn, {}).get("field_locks") or {}).values())
                        or prev_raw_s.get("episodes_complete") is not True
                        or tmdb_norm.get("work_status") != "ended"
                    ):
                        stable_ok, stable_reason = False, "pilot_excluded"
                    if stable_ok:
                        stable_seasons_set.add(sn)
                    season_reuse_reasons[sn] = "force_all_seasons" if force_all_seasons else ("first_ingest" if is_first_ingest else stable_reason)
                    if stable_ok and not force_all_seasons and not is_first_ingest:
                        would_skip_tmdb_seasons.append(sn)
                        if (
                            isinstance(prev_raw_s.get("en"), dict)
                            and (prev_raw_s["en"].get("episodes"))
                            and isinstance(prev_raw_s.get("zh"), dict)
                            and (prev_raw_s["zh"].get("episodes"))
                        ):
                            would_reuse_en_seasons.append(sn)

                    if force_all_seasons or is_first_ingest or not existing_snap_norm:
                        seasons_to_fetch.append(sn)
                        continue

                    if history_mode != "inherit":
                        if history_sample and stable_ok:
                            actual_skipped_tmdb_seasons.append(sn)
                            season_completeness[sn] = {"skipped_stable": True}
                        else:
                            seasons_to_fetch.append(sn)
                        continue
                    if effective_targeted_mode == "active" or explicit_targeted_scope:
                        if stable_ok:
                            actual_skipped_tmdb_seasons.append(sn)
                            # 跳过稳定季绝不伪造 complete=true 或清除历史失败
                            season_completeness[sn] = {"skipped_stable": True, "tmdb_overview_sig": ov_sig}
                            continue
                        seasons_to_fetch.append(sn)
                    else:
                        # observe 只读采样模式：保持 v1.2.5 保守行为，但记录 would_skip_tmdb_seasons 供对照验收
                        if work_ctx["needs_recheck"]:
                            seasons_to_fetch.append(sn)
                            continue
                        if stable_ok:
                            actual_skipped_tmdb_seasons.append(sn)
                            season_completeness[sn] = {"skipped_stable": True, "tmdb_overview_sig": ov_sig}
                        else:
                            seasons_to_fetch.append(sn)

                try:
                    _season_sig = inspect.signature(tmdb.fetch_tv_season)
                    _season_has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in _season_sig.parameters.values())
                    _season_accepts_reuse = ("reuse_en_if_unchanged" in _season_sig.parameters) or _season_has_varkw
                    _season_accepts_expected_cnt = ("expected_episode_count" in _season_sig.parameters) or _season_has_varkw
                    _season_accepts_expected_sid = ("expected_season_id" in _season_sig.parameters) or _season_has_varkw
                except (TypeError, ValueError):
                    _season_accepts_reuse = False
                    _season_accepts_expected_cnt = False
                    _season_accepts_expected_sid = False

                try:
                    _can_reuse_sig = inspect.signature(tmdb._can_reuse_en_season_snapshot)
                    _can_reuse_accepts_expected = (
                        "expected_episode_count" in _can_reuse_sig.parameters
                        or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in _can_reuse_sig.parameters.values())
                    )
                except (TypeError, ValueError):
                    _can_reuse_accepts_expected = False

                reuse_stable_en_cfg = history_mode == "inherit" and bool(sched_cfg.get("tmdb_reuse_stable_en_enabled", True))
                reuse_en_in_recheck_observe = bool(sched_cfg.get("tmdb_reuse_stable_en_in_recheck_observe", False))
                today_iso_date = today_cst().isoformat()

                tmdb_season_fetch_stats["not_requested"] += len(actual_skipped_tmdb_seasons)
                if actual_skipped_tmdb_seasons:
                    used_lightweight_reuse = True

                async def _fetch_s(snum: int) -> tuple[int, dict[str, Any], dict[str, Any] | None, bool, str, dict[str, Any]]:
                    nonlocal actual_tmdb_http_requests, used_lightweight_reuse
                    async with sem:
                        prev_entry = existing_snaps_ctx.get(("tmdb", snum)) or {}
                        prev_raw = prev_entry.get("raw_payload") if isinstance(prev_entry.get("raw_payload"), dict) else {}
                        prev_zh = prev_raw.get("zh") if isinstance(prev_raw.get("zh"), dict) else None
                        prev_en = prev_raw.get("en") if isinstance(prev_raw.get("en"), dict) else None
                        ov_s = tmdb_seasons_overview.get(snum) or {}
                        raw_exp_cnt = ov_s.get("episode_count")
                        exp_ep_cnt = (
                            int(raw_exp_cnt)
                            if isinstance(raw_exp_cnt, int) and not isinstance(raw_exp_cnt, bool) and int(raw_exp_cnt) >= 0
                            else None
                        )
                        exp_pos_cnt = exp_ep_cnt if (exp_ep_cnt is not None and exp_ep_cnt > 0) else None
                        raw_exp_sid = ov_s.get("id") if ov_s.get("id") is not None else ov_s.get("season_id")
                        exp_sid = int(raw_exp_sid) if isinstance(raw_exp_sid, int) and not isinstance(raw_exp_sid, bool) else None
                        is_stable_finished_s = (
                            snum in stable_seasons_set
                            and snum not in tmdb_gap_seasons
                            and snum not in dispute_gap_seasons
                            and not force_all_seasons
                            and not is_first_ingest
                        )
                        if exp_pos_cnt is not None and isinstance(prev_en, dict):
                            if len(prev_en.get("episodes") or []) < exp_pos_cnt:
                                is_stable_finished_s = False
                        allow_en_reuse_mode = (
                            effective_targeted_mode == "active"
                            or explicit_targeted_scope
                            or (not work_ctx["needs_recheck"])
                            or reuse_en_in_recheck_observe
                        )
                        can_reuse_en = bool(reuse_stable_en_cfg and allow_en_reuse_mode and is_stable_finished_s)
                        s_meta: dict[str, Any] = {}
                        is_native_fetch = bool(
                            hasattr(tmdb, "fetch_tv_season_with_meta")
                            and getattr(tmdb.fetch_tv_season, "_is_native_tmdb_fetch", False)
                        )
                        if is_native_fetch:
                            try:
                                _meta_sig = inspect.signature(tmdb.fetch_tv_season_with_meta)
                                _meta_has_varkw = any(
                                    p.kind == inspect.Parameter.VAR_KEYWORD for p in _meta_sig.parameters.values()
                                )
                                _meta_accepts_dates = (
                                    "season_air_date" in _meta_sig.parameters and "today_iso" in _meta_sig.parameters
                                ) or _meta_has_varkw
                            except (TypeError, ValueError):
                                _meta_accepts_dates = False
                            meta_kw: dict[str, Any] = {
                                "existing_en_raw": prev_en,
                                "existing_zh_raw": prev_zh,
                                "reuse_en_if_unchanged": can_reuse_en,
                                "expected_episode_count": exp_ep_cnt,
                                "expected_season_id": exp_sid,
                            }
                            if _meta_accepts_dates:
                                meta_kw["season_air_date"] = ov_s.get("season_air_date")
                                meta_kw["today_iso"] = today_iso_date
                            zh_r, en_r, s_meta = await tmdb.fetch_tv_season_with_meta(
                                tmdb_id,
                                snum,
                                **meta_kw,
                            )
                        elif _season_accepts_reuse:
                            s_kw: dict[str, Any] = {
                                "existing_en_raw": prev_en,
                                "existing_zh_raw": prev_zh,
                                "reuse_en_if_unchanged": can_reuse_en,
                            }
                            if _season_accepts_expected_cnt:
                                s_kw["expected_episode_count"] = exp_pos_cnt
                            if _season_accepts_expected_sid:
                                s_kw["expected_season_id"] = exp_sid
                            zh_r, en_r = await tmdb.fetch_tv_season(tmdb_id, snum, **s_kw)
                            s_meta = dict((getattr(tmdb, "last_season_fetch_meta", None) or {}).get(int(snum)) or {})
                        else:
                            zh_r, en_r = await tmdb.fetch_tv_season(tmdb_id, snum)
                            s_meta = dict((getattr(tmdb, "last_season_fetch_meta", None) or {}).get(int(snum)) or {})
                        if _can_reuse_accepts_expected:
                            reusable_check = tmdb._can_reuse_en_season_snapshot(
                                zh_r,
                                prev_zh,
                                prev_en,
                                expected_episode_count=exp_pos_cnt,
                            )
                        else:
                            reusable_check = tmdb._can_reuse_en_season_snapshot(zh_r, prev_zh, prev_en)
                        if is_stable_finished_s and reusable_check and snum not in would_reuse_en_seasons:
                            would_reuse_en_seasons.append(snum)
                        actually_reused = bool(
                            s_meta.get("en_reused")
                            if "en_reused" in s_meta
                            else (can_reuse_en and reusable_check and en_r is prev_en)
                        )
                        sent_n = int(s_meta["http_requests_sent"]) if "http_requests_sent" in s_meta else (1 if actually_reused else 2)
                        # v1.2.15 P0-B：原生通道缺状态一律按 unverified 处理，绝不默认当 fetched；仅外部 mock 替换 fetch_tv_season 且未提供 meta 时兼容返回 fetched
                        if s_meta.get("status"):
                            s_status = str(s_meta["status"])
                        elif is_native_fetch:
                            s_status = "unverified"
                        elif actually_reused:
                            s_status = "reused_valid"
                        elif isinstance(zh_r, dict) and (isinstance(en_r, dict) or not s_meta):
                            s_status = "fetched"
                        else:
                            s_status = "unverified"
                        actual_tmdb_http_requests += sent_n
                        if actually_reused:
                            actual_reused_en_seasons.append(snum)
                            used_lightweight_reuse = True
                        return snum, zh_r, en_r, actually_reused, s_status, s_meta

                season_results = (
                    await asyncio.gather(*[_fetch_s(sn) for sn in seasons_to_fetch], return_exceptions=True)
                    if seasons_to_fetch
                    else []
                )
                for sn, res in zip(seasons_to_fetch, season_results):
                    ov_s_cur = tmdb_seasons_overview.get(sn) or {}
                    ov_sig = _compute_tmdb_season_overview_sig(ov_s_cur)
                    raw_cnt_cur = ov_s_cur.get("episode_count")
                    exp_cnt_cur = (
                        int(raw_cnt_cur)
                        if isinstance(raw_cnt_cur, int) and not isinstance(raw_cnt_cur, bool) and int(raw_cnt_cur) >= 0
                        else None
                    )
                    raw_sid_cur = ov_s_cur.get("id") if ov_s_cur.get("id") is not None else ov_s_cur.get("season_id")
                    exp_sid_cur = int(raw_sid_cur) if isinstance(raw_sid_cur, int) and not isinstance(raw_sid_cur, bool) else None
                    if isinstance(res, Exception):
                        failed_seasons.setdefault("tmdb", []).append(sn)
                        errors.setdefault("tmdb_seasons", {})[str(sn)] = sanitize_exception_message(res, max_len=240)
                        if getattr(res, "retry_after_at", None):
                            error_retry_after["tmdb"] = res.retry_after_at
                        season_completeness[sn] = {"complete": False, "failed_sources": ["tmdb"], "tmdb_overview_sig": ov_sig}
                        continue
                    snum, zh_r, en_r, _reused, s_status, s_meta = res
                    if s_status in tmdb_season_fetch_stats:
                        tmdb_season_fetch_stats[s_status] += 1
                    s_norm = tmdb.normalize_season_episodes(snum, zh_r, en_r)
                    is_s_complete, s_comp_reason = tmdb.validate_season_episodes_completeness(
                        snum,
                        s_norm,
                        zh_r,
                        en_r,
                        expected_episode_count=exp_cnt_cur,
                        expected_season_id=exp_sid_cur,
                        en_fetch_status=s_status,
                        season_air_date=ov_s_cur.get("season_air_date"),
                        today_iso=today_iso_date,
                        zh_id_conflict=bool(s_meta.get("zh_id_conflict")),
                        en_id_conflict=bool(s_meta.get("en_id_conflict")),
                    )
                    has_eps = bool(s_norm.get("episodes"))
                    prev_entry = existing_snaps_ctx.get(("tmdb", snum)) or {}
                    prev_raw_s = prev_entry.get("raw_payload") if isinstance(prev_entry.get("raw_payload"), dict) else {}
                    prev_eps = (prev_entry.get("normalized_data") or {}).get("episodes") or []
                    prev_complete_flag = bool(prev_raw_s.get("episodes_complete", bool(prev_eps)))
                    prior_s_baseline = (
                        prev_raw_s.get("last_complete_baseline")
                        if isinstance(prev_raw_s.get("last_complete_baseline"), dict)
                        else (
                            {
                                "zh": prev_raw_s.get("zh"),
                                "en": prev_raw_s.get("en"),
                                "episodes_count": len(prev_eps),
                                "verified_at": prev_raw_s.get("last_complete_verified_at"),
                            }
                            if prev_complete_flag and prev_eps
                            else None
                        )
                    )
                    # v1.2.15 P0-B：严禁以“长度不短于旧表”作为覆盖完整旧表的授权！
                    # - 完整新表：覆写并刷新 last_complete_baseline / last_complete_verified_at；
                    # - 冲突/缺集/空季且已有旧完整基线：绝不覆写旧完整快照；
                    # - 仅英文缺失/回退且中文可信完整：保留旧完整基线记录，若尚无旧完整表则可独立保存可信中文并单列英文待复核状态。
                    zh_trusted_only = (
                        s_comp_reason
                        in (
                            "tmdb_en_missing",
                            "tmdb_en_fallback_stale",
                            "tmdb_en_empty",
                            "tmdb_en_incomplete",
                            "tmdb_en_duplicate_episode_number",
                        )
                        or s_comp_reason.startswith("tmdb_en_episode_count_short")
                    ) and bool(s_meta.get("zh_ok", True)) and not bool(s_meta.get("zh_id_conflict")) and has_eps
                    if is_s_complete:
                        raw_store_s: dict[str, Any] = {
                            "zh": zh_r,
                            "en": en_r,
                            "episodes_complete": True,
                            "zh_complete": True,
                            "en_complete": True,
                            "completeness_reason": "ok",
                            "en_status": s_status,
                            "en_verified_at": now_iso,
                            "last_complete_verified_at": now_iso,
                            "last_complete_baseline": {
                                "zh": zh_r,
                                "en": en_r,
                                "episodes_count": len(s_norm.get("episodes") or []),
                                "verified_at": now_iso,
                            },
                        }
                        pending_snapshots.append(("tmdb", s_norm, raw_store_s, snum, f"{tmdb_id}:S{snum}"))
                    elif not prev_complete_flag and (zh_trusted_only or (not prev_eps and has_eps and bool(s_meta.get("zh_ok", True)) and not bool(s_meta.get("zh_id_conflict")))):
                        raw_store_s = {
                            "zh": zh_r,
                            "en": en_r,
                            "episodes_complete": False,
                            "zh_complete": bool(zh_trusted_only or s_meta.get("zh_ok", False)),
                            "en_complete": False,
                            "en_verified_at": prev_raw_s.get("en_verified_at"),
                            "completeness_reason": s_comp_reason,
                            "en_status": s_status,
                        }
                        if prior_s_baseline is not None:
                            raw_store_s["last_complete_baseline"] = prior_s_baseline
                        pending_snapshots.append(("tmdb", s_norm, raw_store_s, snum, f"{tmdb_id}:S{snum}"))

                    season_meta_extra = {
                        "is_special": int(snum) == 0,
                        "zh_complete": bool(is_s_complete or zh_trusted_only),
                        "en_complete": bool(is_s_complete),
                        "expected_episode_count": exp_cnt_cur,
                        "zh_unique_episodes": s_meta.get("zh_unique_episodes"),
                        "en_unique_episodes": s_meta.get("en_unique_episodes"),
                        "date_reliability": s_meta.get("date_reliability"),
                        "used_prior_complete": bool(prev_complete_flag and not is_s_complete) or bool(s_meta.get("used_prior_complete")),
                        "probe_generation": s_meta.get("probe_generation"),
                    }
                    if is_s_complete:
                        fetched_seasons_ok.setdefault("tmdb", set()).add(snum)
                        season_completeness[snum] = {
                            "complete": True,
                            "failed_sources": [],
                            "last_complete_sync_at": now_iso,
                            "tmdb_overview_sig": ov_sig,
                            **season_meta_extra,
                        }
                    elif s_comp_reason == "tmdb_unbroadcast_empty_season":
                        # v1.2.16 P1-2：未来未播空季按首播日或 24h 待播预约，绝不归入 failed_seasons / season_fetch_failed 故障
                        unb_next_dt = now_utc + timedelta(hours=24)
                        raw_air_s = str(ov_s_cur.get("season_air_date") or "").strip()[:10]
                        if re.match(r"^\d{4}-\d{2}-\d{2}$", raw_air_s):
                            try:
                                air_dt = datetime.fromisoformat(f"{raw_air_s}T00:00:00+08:00").astimezone(timezone.utc)
                                if air_dt > now_utc:
                                    unb_next_dt = min(air_dt, now_utc + timedelta(days=7))
                            except ValueError:
                                pass
                        tmdb_unbroadcast_seasons[snum] = unb_next_dt
                        season_completeness[snum] = {
                            "complete": False,
                            "failed_sources": [],
                            "unbroadcast_pending": True,
                            "last_complete_sync_at": None,
                            "tmdb_overview_sig": ov_sig,
                            **season_meta_extra,
                        }
                    else:
                        if s_comp_reason == "tmdb_empty" and (exp_cnt_cur in (0, None)):
                            tmdb_undated_empty_seasons[snum] = ov_sig
                        if snum > 0 or not has_eps:
                            failed_seasons.setdefault("tmdb", []).append(snum)
                            err_tag = f"{s_comp_reason};undated_empty" if snum in tmdb_undated_empty_seasons else s_comp_reason
                            errors.setdefault("tmdb_seasons", {})[str(sn)] = f"TMDB 季集表未达完整边界 ({err_tag})"
                        season_completeness[snum] = {
                            "complete": False,
                            "failed_sources": [s_comp_reason],
                            "last_complete_sync_at": (
                                (existing_seasons_ctx.get(snum, {}).get("pt_evidence") or {}).get("_completeness", {}).get("last_complete_sync_at")
                                if prev_complete_flag
                                else None
                            ),
                            "tmdb_overview_sig": ov_sig,
                            **season_meta_extra,
                        }

                detailed_groups: list[dict[str, Any]] = []
                for g in (tmdb_norm.get("episode_groups") or [])[:3]:
                    gdetail = await tmdb.fetch_episode_group_detail(g["group_id"])
                    if gdetail:
                        sub_groups = [
                            {
                                "name": sg.get("name"),
                                "order": sg.get("order"),
                                "episodes": [
                                    {
                                        "season_number": ep.get("season_number"),
                                        "episode_number": ep.get("episode_number"),
                                        "order": ep.get("order"),
                                    }
                                    for ep in (sg.get("episodes") or [])
                                ],
                            }
                            for sg in (gdetail.get("groups") or [])
                        ]
                        detailed_groups.append({**g, "groups_data": sub_groups})
                tmdb_norm["episode_groups_detailed"] = detailed_groups

            pending_snapshots.append(("tmdb", tmdb_norm, raw, -1, str(tmdb_id)))
            if media_type == "tv":
                ov_pos_sns = {
                    int(ts_i.get("season_number"))
                    for ts_i in (tmdb_norm.get("seasons") or [])
                    if isinstance(ts_i, dict) and int(ts_i.get("season_number") or 0) > 0
                }
                existing_pos_sns = {sn for sn in existing_seasons_ctx.keys() if sn > 0}
                if ov_pos_sns - existing_pos_sns:
                    tmdb_new_seasons_detected = True
            if tmdb_norm.get("title"):
                work_stub.title = str(tmdb_norm["title"])
            if tmdb_norm.get("original_title"):
                work_stub.original_title = str(tmdb_norm["original_title"])
            if tmdb_norm.get("release_year") is not None:
                work_stub.release_year = tmdb_norm["release_year"]
            work_title_year_sig = hashlib.sha256(
                f"{work_stub.title or ''}|{work_stub.original_title or ''}|{work_stub.release_year or ''}".encode("utf-8")
            ).hexdigest()[:24]
            for src_k, ext_v in (tmdb_norm.get("external_ids") or {}).items():
                if ext_v:
                    pending_links.append((src_k, str(ext_v), -1, ""))
                    ext_map_work.setdefault(src_k, str(ext_v))
            fetched_sources.append("tmdb")
            if not failed_seasons.get("tmdb"):
                verified_sources.add("tmdb")
        except Exception as exc:
            errors["tmdb"] = sanitize_exception_message(exc, max_len=240)
            if getattr(exc, "retry_after_at", None):
                error_retry_after["tmdb"] = exc.retry_after_at

    # 严格判定是否为动漫作品：非动漫作品一律不绑定、不抓取、不保留任何 Bangumi 数据
    if (work_ctx["field_locks"]).get("is_anime") or (work_ctx["field_locks"]).get("category_group"):
        is_anime_flag = bool(work_ctx["is_anime"] or work_ctx["category_group"] == "anime")
    elif tmdb_norm:
        is_anime_flag = bool(tmdb_norm.get("is_anime"))
    else:
        is_anime_flag = bool(
            work_ctx["is_anime"]
            or work_ctx["category_group"] == "anime"
            or any("动画" in str(g) or str(g).lower() == "animation" for g in (work_ctx["genres"] or []))
        )

    if not is_anime_flag:
        allowed.discard("bangumi")
        ext_map_work.pop("bangumi", None)
        for k in [k for k in ext_map_season if k[1] == "bangumi"]:
            ext_map_season.pop(k, None)

    # ---------------- 阶段 B2：NeoDB 跨站路由枢纽（202/429/单季隔离保护 + 24h 周期快照复用） ----------------
    neodb_norm: dict[str, Any] | None = None
    if "neodb" in allowed and is_source_enabled(sources_cfg, "neodb"):
        neodb = NeoDBClient(sources_cfg)
        try:
            tmdb_url = f"https://www.themoviedb.org/{media_type}/{tmdb_id}"
            raw_neo: dict[str, Any] | None = None
            from app.sources.neodb import bump_neodb_reduction_counter, try_acquire_neodb_expiry_reverify_slot

            neodb_reused_valid = False
            neodb_expiry_dispersed = False
            bound_neo_uuid = str(ext_map_work.get("neodb") or "").strip()
            neodb_reuse_hours = max(1, min(168, int(sched_cfg.get("neodb_uuid_reuse_hours", 24))))
            has_open_neo_gap = any(g["source"] == "neodb" for g in open_gaps_ctx)
            if bound_neo_uuid:
                bump_neodb_reduction_counter("uuid_bound_checks")
            if (
                bound_neo_uuid
                and not is_first_ingest
                and not force_all_seasons
                and not is_explicit_manual_call
                and not tmdb_new_seasons_detected
                and not has_open_neo_gap
                and bool(sched_cfg.get("neodb_uuid_reuse_enabled", True))
            ):
                bump_neodb_reduction_counter("uuid_eligible")
                ex_neo_snap = existing_snaps_ctx.get(("neodb", -1)) or {}
                ex_neo_raw = ex_neo_snap.get("raw_payload") if isinstance(ex_neo_snap.get("raw_payload"), dict) else {}
                if (
                    ex_neo_raw
                    and str(ex_neo_snap.get("external_id") or "").strip() == bound_neo_uuid
                    and ex_neo_raw.get("_neodb_status") != "accepted_pending"
                ):
                    if "_neodb_last_success_at" in ex_neo_raw:
                        neo_ok_dt = _parse_valid_aware_past_dt(ex_neo_raw.get("_neodb_last_success_at"), now_utc=now_utc)
                    elif not ex_neo_raw.get("_neodb_reused_only"):
                        neo_ok_dt = _parse_valid_aware_past_dt(ex_neo_snap.get("fetched_at"), now_utc=now_utc)
                    else:
                        neo_ok_dt = None
                    if not neo_ok_dt or neo_ok_dt > now_utc:
                        bump_neodb_reduction_counter("uuid_invalid_timestamp")
                    elif now_utc - neo_ok_dt >= timedelta(hours=neodb_reuse_hours):
                        bump_neodb_reduction_counter("uuid_expired")
                        # v1.2.18 P1-2：集中到期突发或 429 爬坡期分散重验，绝不续写过期验证时间；仅例行就绪巡检允许短时分散
                        neo_ramp_active = rate_circuit_manager.get_recovery_ramp_rate_multiplier("neodb", operation="neodb_fetch_uuid") < 1.0
                        neo_reverify_cap = max(2, int(sched_cfg.get("neodb_expiry_reverify_per_minute", 8)))
                        if is_already_ready_work and scope_trigger in ("patrol_airing", "patrol_freshness"):
                            slot_ok, slot_reason = try_acquire_neodb_expiry_reverify_slot(
                                f"{media_type}:{tmdb_id}:{bound_neo_uuid}",
                                max_per_minute=neo_reverify_cap,
                                in_429_ramp=neo_ramp_active,
                            )
                            c_neo = rate_circuit_manager._circuits.get("neodb")
                            if c_neo is not None:
                                c_neo.op_last_reverify_reason["neodb_fetch_uuid"] = slot_reason
                            if not slot_ok:
                                bump_neodb_reduction_counter("uuid_expiry_dispersed_deferred")
                                neodb_expiry_dispersed = True
                                used_lightweight_reuse = True
                                neodb_norm = dict(ex_neo_snap.get("normalized_data") or {}) or neodb.normalize(ex_neo_raw)
                                # 严禁将已过期快照标为新验证或延长有效时间：记为冷却/分散跳过，保留既有快照待下轮重验
                                cooling_aux_skipped.append("neodb")
                    else:
                        age_h = (now_utc - neo_ok_dt).total_seconds() / 3600
                        bump_neodb_reduction_counter("uuid_reused_under_6h" if age_h < 6 else
                                                     "uuid_reused_6h_to_24h" if age_h < 24 else "uuid_reused_over_24h")
                        bump_neodb_reduction_counter("uuid_snapshot_reused_saved")
                        neodb_reused_valid = True
                        used_lightweight_reuse = True
                        neodb_norm = dict(ex_neo_snap.get("normalized_data") or {}) or neodb.normalize(ex_neo_raw)
                        verified_sources.add("neodb")

                else:
                    bump_neodb_reduction_counter("uuid_missing_or_changed")
            elif bound_neo_uuid:
                bump_neodb_reduction_counter("uuid_bypass")

            if not neodb_reused_valid and not neodb_expiry_dispersed:
                if bound_neo_uuid:
                    raw_neo = await neodb.fetch_by_uuid(bound_neo_uuid, media_type=media_type)
                if raw_neo is None:
                    raw_neo = await neodb.fetch_by_external_url(tmdb_url)

                if isinstance(raw_neo, dict) and raw_neo.get("_neodb_status") == "accepted_pending":
                    # HTTP 202 处理中：严禁降级为片名模糊搜索，延后核验并保留已有可信绑定与快照
                    neodb_accepted_pending = True
                    raw_neo = None
                elif raw_neo is None and work_stub.title:
                    hits = await neodb.search_catalog(work_stub.title, media_type=media_type)
                    matched_neo, low_neo = _select_confident_search_hit(
                        hits,
                        work=work_stub,
                        media_type=media_type,
                        title_keys=("title", "display_title", "orig_title"),
                        year_key="year",
                        type_key="category",
                    )
                    if matched_neo is not None:
                        raw_neo = matched_neo
                    elif low_neo:
                        unmatched_candidates["neodb"] = low_neo

            if raw_neo and not neodb_reused_valid:
                raw_neo["_neodb_last_success_at"] = now_iso
                raw_neo.pop("_neodb_reused_only", None)
                neodb_norm = neodb.normalize(raw_neo)
                neo_uuid = str(neodb_norm.get("neodb_uuid") or raw_neo.get("id") or "").strip()
                if not neo_uuid:
                    raise SourceFetchError("neodb", "NeoDB 200 响应缺少有效主键 uuid", operation="neodb_fetch", retryable=False, error_kind="missing_uuid")
                rkind = str(neodb_norm.get("resource_kind") or media_type)
                if (media_type == "movie" and rkind != "movie") or (media_type == "tv" and rkind == "movie"):
                    raise SourceFetchError(
                        "neodb",
                        f"NeoDB 条目类型与当前作品冲突 (expected={media_type}, got={rkind})",
                        operation="neodb_fetch",
                        retryable=False,
                        error_kind="media_type_mismatch",
                    )
                neo_ext_ids = neodb_norm.get("external_ids") or {}
                if media_type == "movie":
                    if neo_ext_ids.get("tmdb_movie") and str(neo_ext_ids["tmdb_movie"]) != str(tmdb_id):
                        raise SourceFetchError("neodb", f"NeoDB 电影归属 TMDB ID 冲突 ({neo_ext_ids['tmdb_movie']} != {tmdb_id})", operation="neodb_fetch", retryable=False, error_kind="ownership_mismatch")
                else:
                    if neo_ext_ids.get("tmdb") and str(neo_ext_ids["tmdb"]) != str(tmdb_id):
                        raise SourceFetchError("neodb", f"NeoDB 剧集归属 TMDB ID 冲突 ({neo_ext_ids['tmdb']} != {tmdb_id})", operation="neodb_fetch", retryable=False, error_kind="ownership_mismatch")

                neo_snum_raw = neodb_norm.get("season_number")
                neo_snum = int(neo_snum_raw) if isinstance(neo_snum_raw, int) and not isinstance(neo_snum_raw, bool) and neo_snum_raw >= 1 else None
                is_single_season_entry = (media_type == "tv" and rkind == "tv_season")
                if is_single_season_entry and neo_snum is None:
                    # 尝试从标题解析明确的阿拉伯数字季号（如 Season 2 / 第2季），若仍无季号则严禁落到作品层 -1（P0-3）
                    m_nsn = re.search(r"(?:第\s*(\d+)\s*季|Season\s*(\d+))", str(neodb_norm.get("title") or neodb_norm.get("original_title") or ""), re.IGNORECASE)
                    if m_nsn:
                        parsed_sn = int(m_nsn.group(1) or m_nsn.group(2))
                        if parsed_sn >= 1:
                            neo_snum = parsed_sn
                    if neo_snum is None:
                        raise SourceFetchError(
                            "neodb",
                            "NeoDB 单季条目缺少可核验季号，已拦截写入防止污染作品层",
                            operation="neodb_fetch",
                            retryable=False,
                            error_kind="missing_season_number",
                        )

                if is_single_season_entry and neo_snum is not None:
                    target_sn = int(neo_snum)
                    pending_snapshots.append(("neodb", neodb_norm, raw_neo, target_sn, neo_uuid))
                    fetched_seasons_ok.setdefault("neodb", set()).add(target_sn)
                    allowed_season_srcs = ("douban", "bangumi", "neodb") if is_anime_flag else ("douban", "neodb")
                    for src_k, ext_v in neo_ext_ids.items():
                        if src_k == "imdb" and ext_v:
                            pending_links.append((src_k, str(ext_v), -1, ""))
                            ext_map_work.setdefault(src_k, str(ext_v))
                        elif src_k in allowed_season_srcs and ext_v:
                            pending_links.append((src_k, str(ext_v), target_sn, ""))
                            ext_map_season[(target_sn, src_k)] = str(ext_v)
                else:
                    pending_snapshots.append(("neodb", neodb_norm, raw_neo, -1, neo_uuid))
                    allowed_ext_srcs = ("douban", "bangumi", "imdb", "neodb") if is_anime_flag else ("douban", "imdb", "neodb")
                    allowed_season_srcs = ("douban", "bangumi", "neodb") if is_anime_flag else ("douban", "neodb")
                    for src_k, ext_v in neo_ext_ids.items():
                        if src_k in allowed_ext_srcs and ext_v:
                            pending_links.append((src_k, str(ext_v), -1, ""))
                            ext_map_work.setdefault(src_k, str(ext_v))
                            if media_type == "tv" and src_k in allowed_season_srcs and (1, src_k) not in ext_map_season:
                                pending_links.append((src_k, str(ext_v), 1, ""))
                                ext_map_season[(1, src_k)] = str(ext_v)
                fetched_sources.append("neodb")
                verified_sources.add("neodb")
            elif not neodb_reused_valid and not neodb_expiry_dispersed and not neodb_accepted_pending and "neodb" not in unmatched_candidates:
                verified_sources.add("neodb")
                no_match_sources.add("neodb")
        except CircuitOpenError as exc:
            from app.sources.douban import bump_douban_reduction_counter

            bump_douban_reduction_counter("protection_deferred_count", 1, source="neodb")
            preserved = "neodb" in existing_valid_sources
            if preserved:
                bump_douban_reduction_counter("protected_ready_preserved", 1, source="neodb")
            protection_deferred_sources["neodb"] = {
                "error": sanitize_exception_message(exc, max_len=240),
                "retry_after_at": getattr(exc, "retry_after_at", None),
                "operation": getattr(exc, "operation", ""),
                "ready_preserved": preserved,
            }
            if getattr(exc, "retry_after_at", None):
                error_retry_after["neodb"] = exc.retry_after_at
        except Exception as exc:
            errors["neodb"] = sanitize_exception_message(exc, max_len=240)
            if isinstance(exc, SourceFetchError):
                error_kinds_by_source["neodb"] = str(exc.error_kind or "")
            if getattr(exc, "retry_after_at", None):
                error_retry_after["neodb"] = exc.retry_after_at

    # ---------------- 阶段 B3：Bangumi 番组计划（仅限动漫作品 + 主体与可选人物/角色分离保护） ----------------
    if is_anime_flag and "bangumi" in allowed and is_source_enabled(sources_cfg, "bangumi"):
        bgm = BangumiClient(sources_cfg)
        bgm_deadline = time.monotonic() + 35.0
        bgm_rkinds = src_target_rkinds.get("bangumi") if scope_targets else (explicit_rkinds_scope if explicit_targeted_scope else None)
        bgm_seasons_only = (
            bool(bgm_rkinds)
            and bgm_rkinds == {"season"}
            and bool(src_target_seasons.get("bangumi"))
            and all(sn >= 2 for sn in src_target_seasons.get("bangumi", set()))
        )
        existing_bgm_snap = existing_snaps_ctx.get(("bangumi", -1)) or {}
        existing_bgm_raw = existing_bgm_snap.get("raw_payload") if isinstance(existing_bgm_snap.get("raw_payload"), dict) else {}
        bgm_only_subresources = (
            bool(bgm_rkinds)
            and bgm_rkinds == {"subresources"}
            and isinstance(existing_bgm_raw.get("subject"), dict)
        )
        if not bgm_seasons_only:
            try:
                from app.sources.bangumi import compute_bangumi_subject_version_sig

                try:
                    _bgm_ep_sig = inspect.signature(bgm.fetch_episodes)
                    _bgm_ep_accepts_v1213 = (
                        "subject_version_sig" in _bgm_ep_sig.parameters
                        or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in _bgm_ep_sig.parameters.values())
                    )
                except (TypeError, ValueError):
                    _bgm_ep_accepts_v1213 = False

                bgm_id_w = ext_map_season.get((1, "bangumi")) or ext_map_work.get("bangumi")
                bgm_skip_mapping = (not bgm_id_w) and _should_skip_mapping_backoff("bangumi")
                bgm_skip_no_match = (not bgm_id_w) and (not bgm_skip_mapping) and _can_reuse_confirmed_no_match("bangumi", work_title_year_sig)
                if bgm_skip_mapping:
                    mapping_backoff_skipped_sources.add("bangumi")
                elif bgm_skip_no_match:
                    no_match_cache_reused_sources.add("bangumi")
                elif not bgm_id_w and (work_stub.original_title or work_stub.title):
                    hits = await bgm.search_anime(work_stub.original_title or work_stub.title)
                    matched_bgm, low_bgm = _select_confident_search_hit(
                        hits,
                        work=work_stub,
                        media_type=media_type,
                        title_keys=("name_cn", "name"),
                        date_key="date",
                    )
                    if matched_bgm is not None and matched_bgm.get("id"):
                        bgm_id_w = str(matched_bgm["id"])
                    elif low_bgm:
                        unmatched_candidates["bangumi"] = low_bgm

                if bgm_id_w:
                    prev_bgm_ext = str(existing_bgm_snap.get("external_id") or "").strip()
                    same_bgm_binding = prev_bgm_ext == str(bgm_id_w)
                    # v1.2.14 P0-3：持久化上次完整版本与本次尝试两份状态，连续中断或单补人物绝不丢失/伪造完整基线
                    prior_baseline_obj: dict[str, Any] | None = None
                    prior_complete_bgm_eps: list[dict[str, Any]] | None = None
                    if same_bgm_binding:
                        saved_base = existing_bgm_raw.get("last_complete_baseline")
                        if isinstance(saved_base, dict) and isinstance(saved_base.get("episodes"), list) and saved_base["episodes"]:
                            prior_baseline_obj = dict(saved_base)
                            prior_complete_bgm_eps = list(saved_base["episodes"])
                        elif (
                            existing_bgm_raw.get("episodes_complete") is True
                            and isinstance(existing_bgm_raw.get("episodes"), list)
                            and existing_bgm_raw.get("episodes")
                        ):
                            prev_ep_list = list(existing_bgm_raw["episodes"])
                            prior_complete_bgm_eps = prev_ep_list
                            prior_baseline_obj = {
                                "version_sig": compute_bangumi_subject_version_sig(existing_bgm_raw.get("subject")),
                                "episodes": prev_ep_list[:2500],
                                "episodes_count": len(prev_ep_list),
                            }

                    bgm_ep_incomplete_fallback = False
                    bgm_ep_truncated = False
                    bgm_ver_sig = ""
                    if bgm_only_subresources:
                        subj = dict(existing_bgm_raw["subject"])
                        bgm_ver_sig = compute_bangumi_subject_version_sig(subj)
                        eps = list(existing_bgm_raw.get("episodes") or [])
                        # 单补人物/角色绝不把此前未完整的集表改回完整！
                        bgm_ep_incomplete_fallback = not bool(existing_bgm_raw.get("episodes_complete", False))
                        bgm_ep_truncated = bool(existing_bgm_raw.get("episodes_truncated", False))
                    else:
                        subj = await bgm.fetch_subject(bgm_id_w, task_deadline=bgm_deadline)
                        bgm_ver_sig = compute_bangumi_subject_version_sig(subj)
                        bangumi_work_meta_verified = True
                        if media_type == "tv":
                            if _bgm_ep_accepts_v1213:
                                eps = await bgm.fetch_episodes(
                                    bgm_id_w,
                                    task_deadline=bgm_deadline,
                                    subject_version_sig=bgm_ver_sig,
                                    prior_complete_episodes=prior_complete_bgm_eps,
                                )
                                bgm_ep_meta = getattr(bgm, "last_episodes_pagination_meta", {}) or {}
                                if bgm_ep_meta.get("used_prior_complete") or bgm_ep_meta.get("complete") is False:
                                    bgm_ep_incomplete_fallback = True
                                if bgm_ep_meta.get("truncated_pending"):
                                    bgm_ep_truncated = True
                            else:
                                eps = await bgm.fetch_episodes(bgm_id_w, task_deadline=bgm_deadline)
                        else:
                            eps = []

                    bgm_ep_deg = rate_circuit_manager.get_operation_timeout_degradation("bangumi", "bangumi_episodes")
                    bgm_subj_deg = rate_circuit_manager.get_operation_timeout_degradation("bangumi", "bangumi_subject")
                    chars: list[dict[str, Any]] = []
                    persons: list[dict[str, Any]] = []
                    prev_chars = list(existing_bgm_raw.get("characters") or []) if (same_bgm_binding and isinstance(existing_bgm_raw.get("characters"), list)) else []
                    prev_persons = list(existing_bgm_raw.get("persons") or []) if (same_bgm_binding and isinstance(existing_bgm_raw.get("persons"), list)) else []
                    chars_state = "not_requested"
                    persons_state = "not_requested"

                    if (bgm_subj_deg.get("degraded") or bgm_ep_deg.get("degraded")) and not bgm_only_subresources and not force_all_seasons:
                        chars = prev_chars
                        persons = prev_persons
                        chars_state = "deferred"
                        persons_state = "deferred"
                        bangumi_subresource_gaps.extend(["characters:timeout_degraded", "persons:timeout_degraded"])
                        # v1.2.18 P0-4：同绑定且 Bangumi 有效验证未过期时，登记已有有效旧字符/人物集合供纯延期保 ready（不延长旧证据 TTL）
                        if same_bgm_binding and "bangumi" in existing_valid_sources:
                            prev_sub_st = existing_bgm_raw.get("subresource_status") if isinstance(existing_bgm_raw.get("subresource_status"), dict) else {}
                            if prev_chars or prev_sub_st.get("characters") in ("ok", "confirmed_empty"):
                                bangumi_valid_old_sub_fields.add("characters")
                            if prev_persons or prev_sub_st.get("persons") in ("ok", "confirmed_empty"):
                                bangumi_valid_old_sub_fields.add("persons")
                    else:
                        chars_res, persons_res = await asyncio.gather(
                            bgm.fetch_characters(bgm_id_w, task_deadline=bgm_deadline),
                            bgm.fetch_persons(bgm_id_w, task_deadline=bgm_deadline),
                            return_exceptions=True,
                        )
                        if isinstance(chars_res, Exception):
                            chars = prev_chars
                            chars_state = "failed"
                            bangumi_subresource_gaps.append(f"characters:{getattr(chars_res, 'error_kind', None) or type(chars_res).__name__}")
                        else:
                            chars = list(chars_res or [])
                            chars_state = "ok" if chars else "confirmed_empty"
                            bangumi_verified_sub_fields.append("characters")
                        if isinstance(persons_res, Exception):
                            persons = prev_persons
                            persons_state = "failed"
                            bangumi_subresource_gaps.append(f"persons:{getattr(persons_res, 'error_kind', None) or type(persons_res).__name__}")
                        else:
                            persons = list(persons_res or [])
                            persons_state = "ok" if persons else "confirmed_empty"
                            bangumi_verified_sub_fields.append("persons")

                    bgm_norm = bgm.normalize(subj, eps, chars, persons)
                    # 若旧快照尚未存原始 characters/persons 但已有融合 credits，在角色/人物失败时保留既有 credits 防清空
                    if same_bgm_binding and (chars_state in ("failed", "deferred") or persons_state in ("failed", "deferred")):
                        prev_norm_credits = (existing_bgm_snap.get("normalized_data") or {}).get("credits") or []
                        if prev_norm_credits and len(bgm_norm.get("credits") or []) < len(prev_norm_credits):
                            merged_cred = list(bgm_norm.get("credits") or [])
                            seen_cn = {(c.get("credit_type"), c.get("name")) for c in merged_cred if isinstance(c, dict)}
                            for pc in prev_norm_credits:
                                if isinstance(pc, dict) and (pc.get("credit_type"), pc.get("name")) not in seen_cn:
                                    merged_cred.append(dict(pc))
                                    seen_cn.add((pc.get("credit_type"), pc.get("name")))
                            bgm_norm["credits"] = merged_cred

                    # 只有本轮真正完整抓取才替换 last_complete_baseline，否则保留旧完整基线（连续中断不丢基线）
                    if not bgm_ep_incomplete_fallback and not bgm_only_subresources:
                        eff_baseline = {
                            "version_sig": bgm_ver_sig,
                            "episodes": eps[:20000],
                            "episodes_count": len(eps),
                        }
                    else:
                        eff_baseline = prior_baseline_obj

                    bgm_url = f"https://bgm.tv/subject/{bgm_id_w}"
                    pending_links.append(("bangumi", bgm_id_w, -1, bgm_url))
                    ext_map_work["bangumi"] = bgm_id_w
                    raw_bgm_store: dict[str, Any] = {
                        "subject": subj,
                        "episodes": eps[:20000],
                        "episodes_count": len(eps),
                        "episodes_complete": not bgm_ep_incomplete_fallback,
                        "episodes_truncated": bgm_ep_truncated,
                        "characters": chars[:300],
                        "persons": persons[:300],
                        "subresource_status": {"characters": chars_state, "persons": persons_state},
                        "last_attempt_meta": dict(getattr(bgm, "last_episodes_pagination_meta", {}) or {}),
                    }
                    if eff_baseline is not None:
                        raw_bgm_store["last_complete_baseline"] = eff_baseline
                    pending_snapshots.append(("bangumi", bgm_norm, raw_bgm_store, -1, bgm_id_w))
                    if media_type == "tv":
                        pending_links.append(("bangumi", bgm_id_w, 1, bgm_url))
                        ext_map_season[(1, "bangumi")] = bgm_id_w
                        pending_snapshots.append(("bangumi", bgm_norm, raw_bgm_store, 1, bgm_id_w))
                        if not bgm_ep_incomplete_fallback and not bgm_only_subresources:
                            fetched_seasons_ok.setdefault("bangumi", set()).add(1)
                    fetched_sources.append("bangumi")
                    if bgm_ep_incomplete_fallback and not bgm_only_subresources:
                        p_meta = getattr(bgm, "last_episodes_pagination_meta", {}) or {}
                        errors["bangumi"] = f"Bangumi 分集未完整，已保留基线 ({p_meta.get('reason') or 'incomplete_pages'})"
                    elif not bgm_ep_incomplete_fallback or bgm_only_subresources:
                        verified_sources.add("bangumi")
                elif bgm_skip_no_match:
                    used_lightweight_reuse = True
                    verified_sources.add("bangumi")
                    no_match_sources.add("bangumi")
                elif not bgm_skip_mapping and "bangumi" not in unmatched_candidates:
                    verified_sources.add("bangumi")
                    no_match_sources.add("bangumi")
            except CircuitOpenError as exc:
                from app.sources.douban import bump_douban_reduction_counter

                bump_douban_reduction_counter("protection_deferred_count", 1, source="bangumi")
                preserved = "bangumi" in existing_valid_sources
                if preserved:
                    bump_douban_reduction_counter("protected_ready_preserved", 1, source="bangumi")
                protection_deferred_sources["bangumi"] = {
                    "error": sanitize_exception_message(exc, max_len=240),
                    "retry_after_at": getattr(exc, "retry_after_at", None),
                    "operation": getattr(exc, "operation", ""),
                    "ready_preserved": preserved,
                }
                if getattr(exc, "retry_after_at", None):
                    error_retry_after["bangumi"] = exc.retry_after_at
            except Exception as exc:
                errors["bangumi"] = sanitize_exception_message(exc, max_len=240)
                if getattr(exc, "retry_after_at", None):
                    error_retry_after["bangumi"] = exc.retry_after_at

        bgm_scoped_seasons = (
            src_target_seasons.get("bangumi", set())
            if scope_targets
            else (explicit_seasons_scope if explicit_targeted_scope else set())
        )
        if not bgm_only_subresources:
            from app.sources.bangumi import compute_bangumi_subject_version_sig

            try:
                _bgm_s_ep_sig = inspect.signature(bgm.fetch_episodes)
                _bgm_s_ep_accepts_v1213 = (
                    "subject_version_sig" in _bgm_s_ep_sig.parameters
                    or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in _bgm_s_ep_sig.parameters.values())
                )
            except (TypeError, ValueError):
                _bgm_s_ep_accepts_v1213 = False

            for (snum, src_name), s_bgm_id in list(ext_map_season.items()):
                if src_name == "bangumi" and snum >= 2:
                    if explicit_targeted_scope and bgm_scoped_seasons and snum not in bgm_scoped_seasons:
                        continue
                    try:
                        prev_s_bgm_snap = existing_snaps_ctx.get(("bangumi", int(snum))) or {}
                        prev_s_bgm_raw = prev_s_bgm_snap.get("raw_payload") if isinstance(prev_s_bgm_snap.get("raw_payload"), dict) else {}
                        prior_s_baseline = (
                            prev_s_bgm_raw.get("last_complete_baseline")
                            if isinstance(prev_s_bgm_raw.get("last_complete_baseline"), dict)
                            else None
                        )
                        prior_s_eps: list[dict[str, Any]] | None = None
                        if str(prev_s_bgm_snap.get("external_id") or "") == str(s_bgm_id):
                            if isinstance(prior_s_baseline, dict) and isinstance(prior_s_baseline.get("episodes"), list) and prior_s_baseline.get("episodes"):
                                prior_s_eps = list(prior_s_baseline["episodes"])
                            elif (
                                isinstance(prev_s_bgm_raw.get("episodes"), list)
                                and prev_s_bgm_raw.get("episodes")
                                and prev_s_bgm_raw.get("episodes_complete", True)
                            ):
                                prior_s_eps = list(prev_s_bgm_raw["episodes"])
                                prior_s_baseline = {
                                    "version_sig": compute_bangumi_subject_version_sig(prev_s_bgm_raw.get("subject")),
                                    "episodes": list(prior_s_eps[:20000]),
                                    "episodes_count": len(prior_s_eps),
                                }

                        s_subj = await bgm.fetch_subject(s_bgm_id, task_deadline=bgm_deadline)
                        s_ver_sig = compute_bangumi_subject_version_sig(s_subj)
                        s_incomplete = False
                        s_truncated = False
                        if _bgm_s_ep_accepts_v1213:
                            s_eps = await bgm.fetch_episodes(
                                s_bgm_id,
                                task_deadline=bgm_deadline,
                                subject_version_sig=s_ver_sig,
                                prior_complete_episodes=prior_s_eps,
                            )
                            s_meta = getattr(bgm, "last_episodes_pagination_meta", {}) or {}
                            if s_meta.get("used_prior_complete") or s_meta.get("complete") is False:
                                s_incomplete = True
                            if s_meta.get("truncated_pending"):
                                s_truncated = True
                        else:
                            s_eps = await bgm.fetch_episodes(s_bgm_id, task_deadline=bgm_deadline)
                        s_norm = bgm.normalize(s_subj, s_eps)
                        eff_s_baseline = (
                            {"version_sig": s_ver_sig, "episodes": s_eps[:20000], "episodes_count": len(s_eps)}
                            if not s_incomplete
                            else prior_s_baseline
                        )
                        s_raw_store: dict[str, Any] = {
                            "subject": s_subj,
                            "episodes": s_eps[:20000],
                            "episodes_count": len(s_eps),
                            "episodes_complete": not s_incomplete,
                            "episodes_truncated": s_truncated,
                            "last_attempt_meta": dict(getattr(bgm, "last_episodes_pagination_meta", {}) or {}),
                        }
                        if eff_s_baseline is not None:
                            s_raw_store["last_complete_baseline"] = eff_s_baseline
                        pending_snapshots.append(("bangumi", s_norm, s_raw_store, snum, s_bgm_id))
                        if s_incomplete:
                            failed_seasons.setdefault("bangumi", []).append(int(snum))
                            errors.setdefault("bangumi_seasons", {})[str(snum)] = "Bangumi 单季分集断页已保留上次完整集表"
                            sc = season_completeness.setdefault(int(snum), {"complete": False, "failed_sources": []})
                            sc["complete"] = False
                            sc.setdefault("failed_sources", []).append("bangumi")
                        else:
                            fetched_seasons_ok.setdefault("bangumi", set()).add(int(snum))
                    except Exception as sexc:
                        failed_seasons.setdefault("bangumi", []).append(int(snum))
                        errors.setdefault("bangumi_seasons", {})[str(snum)] = sanitize_exception_message(sexc, max_len=240)
                        sc = season_completeness.setdefault(int(snum), {"complete": False, "failed_sources": []})
                        sc["complete"] = False
                        sc.setdefault("failed_sources", []).append("bangumi")

    # ---------------- 阶段 B4：豆瓣权威源（有绑定 ID 优先直查 + 限流槽位等待保护 + 按季/子资源精准重试） ----------------
    if "douban" in allowed and is_source_enabled(sources_cfg, "douban"):
        from app.services.gaps import extract_douban_subresource_fields
        from app.sources.douban import bump_douban_reduction_counter, record_douban_search_telemetry

        douban_id_s1 = ext_map_season.get((1, "douban")) or ext_map_work.get("douban")
        douban = DoubanClient(sources_cfg)
        douban.max_token_wait_seconds = float(sched_cfg.get("douban_max_token_wait_seconds", 25.0))
        existing_db_snap = existing_snaps_ctx.get(("douban", -1)) or existing_snaps_ctx.get(("douban", 1)) or {}
        verified_existing_db_raw = _resolve_verified_douban_raw(existing_db_snap, douban_id_s1 or "")

        db_rkinds = src_target_rkinds.get("douban") if scope_targets else (explicit_rkinds_scope if explicit_targeted_scope else None)
        db_scoped_seasons = (
            src_target_seasons.get("douban", set())
            if scope_targets
            else (explicit_seasons_scope if explicit_targeted_scope else set())
        )
        db_has_work_wide_target = any(
            t_s == "douban" and t_sn < 0 for t_s, _t_rk, t_sn in scope_targets
        )
        # v1.2.12 H4：先判定 only_later_seasons（如仅补 S2 subresources），绝不因 S1 有主快照就误走 S1！
        only_later_seasons = (
            explicit_targeted_scope
            and bool(db_scoped_seasons)
            and not db_has_work_wide_target
            and 1 not in db_scoped_seasons
        )
        is_subresources_only_mode = (
            explicit_targeted_scope
            and bool(db_rkinds)
            and db_rkinds == {"subresources"}
        )
        only_subresources = (
            is_subresources_only_mode
            and not only_later_seasons
            and bool(douban_id_s1)
            and bool(verified_existing_db_raw.get("id"))
        )
        try:
            _db_subj_sig = inspect.signature(douban.fetch_subject)
            _db_subj_has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in _db_subj_sig.parameters.values())
            _db_subj_accepts_reuse = ("reuse_subresources_from" in _db_subj_sig.parameters) or _db_subj_has_varkw
            _db_subj_accepts_per_sub_bill = ("bill_per_subrequest" in _db_subj_sig.parameters) or _db_subj_has_varkw
        except (TypeError, ValueError):
            _db_subj_accepts_reuse = False
            _db_subj_accepts_per_sub_bill = False

        try:
            _db_search_sig = inspect.signature(douban.search_subject)
            _db_search_accepts_meta = (
                "search_reason" in _db_search_sig.parameters
                or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in _db_search_sig.parameters.values())
            )
        except (TypeError, ValueError):
            _db_search_accepts_meta = False

        try:
            _db_sub_only_sig = inspect.signature(douban.fetch_subresources_only)
            _db_sub_only_accepts_budget = (
                "bill_per_subrequest" in _db_sub_only_sig.parameters
                or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in _db_sub_only_sig.parameters.values())
            )
        except (TypeError, ValueError):
            _db_sub_only_accepts_budget = False

        force_optional_now = bool(
            is_explicit_manual_call
            and raw_source_origin not in ("scheduler_patrol", "emby_auto")
        )
        s1_aged_optional = _is_subresource_gap_aged("douban", (-1, 1)) or force_optional_now

        # v1.2.14 P1-2(1)：若为自动巡检且该作品仅剩 S2+ 的豆瓣缺口（S1 主体未过期且无 S1/-1 缺口），不联动重打 S1
        has_any_s1_db_gap = any(
            g["source"] == "douban" and g["season_number"] in (-1, 1)
            for g in open_gaps_ctx
        ) or any(g["resource_kind"] == "legacy_unclassified" for g in open_gaps_ctx)
        has_later_db_gap = any(
            g["source"] == "douban" and g["season_number"] >= 2
            for g in open_gaps_ctx
        )
        s1_subj_fresh_auto = (
            not is_first_ingest
            and not force_all_seasons
            and not is_explicit_manual_call
            and not is_work_airing
            and 1 not in dispute_gap_seasons
            and bool(douban_id_s1)
            and _is_douban_subject_valid_unexpired(
                existing_raw=verified_existing_db_raw,
                existing_fetched_at=existing_db_snap.get("fetched_at"),
                existing_ext_id=str(existing_db_snap.get("external_id") or ""),
                target_douban_id=douban_id_s1 or "",
                sched_cfg=sched_cfg,
                now_utc=now_utc,
            )
        )
        if not only_later_seasons and s1_subj_fresh_auto and has_later_db_gap and not has_any_s1_db_gap:
            valid_old_s1_check = _compute_valid_unexpired_douban_subresources(
                existing_raw=verified_existing_db_raw,
                existing_fetched_at=existing_db_snap.get("fetched_at"),
                existing_ext_id=str(existing_db_snap.get("external_id") or ""),
                target_douban_id=douban_id_s1 or "",
                sched_cfg=sched_cfg,
                now_utc=now_utc,
            )
            need_r_s1 = bool((verified_existing_db_raw.get("rating") or {}).get("value"))
            req_s1_fields = {"celebrities", "desc_html"} | ({"rating"} if need_r_s1 else set())
            if req_s1_fields.issubset(valid_old_s1_check):
                only_later_seasons = True
                used_lightweight_reuse = True
                bump_douban_reduction_counter("subject_reused_saved", 1)
                bump_douban_reduction_counter("valid_old_subject_preserved", 1)

        if not only_later_seasons:
            try:
                db_skip_mapping = False
                db_skip_no_match_cache = False
                if only_subresources and douban_id_s1:
                    valid_old_s1 = _compute_valid_unexpired_douban_subresources(
                        existing_raw=verified_existing_db_raw,
                        existing_fetched_at=existing_db_snap.get("fetched_at"),
                        existing_ext_id=str(existing_db_snap.get("external_id") or ""),
                        target_douban_id=douban_id_s1,
                        sched_cfg=sched_cfg,
                        now_utc=now_utc,
                    )
                    if valid_old_s1:
                        valid_old_subresources_by_season[-1] = set(valid_old_s1)
                        if media_type == "tv":
                            valid_old_subresources_by_season[1] = set(valid_old_s1)
                    s1_gap_fields: list[str] = []
                    for g in open_gaps_ctx:
                        if g["source"] == "douban" and g["resource_kind"] == "subresources" and g["season_number"] in (-1, 1):
                            for fld in extract_douban_subresource_fields(g):
                                if fld not in s1_gap_fields:
                                    s1_gap_fields.append(fld)
                    if not s1_gap_fields:
                        s1_gap_fields = [
                            str(x).split(":", 1)[0]
                            for x in (verified_existing_db_raw.get("_subresource_gaps") or [])
                            if x and str(x).split(":", 1)[0] in ("celebrities", "desc_html", "rating")
                        ]
                    sub_only_kw: dict[str, Any] = {
                        "media_type": media_type,
                        "only_targets": s1_gap_fields or None,
                    }
                    if _db_sub_only_accepts_budget:
                        sub_only_kw.update(
                            {
                                "is_aged_optional": s1_aged_optional,
                                "force_optional": force_optional_now,
                                "bill_per_subrequest": True,
                            }
                        )
                    res_db = await douban.fetch_subresources_only(
                        douban_id_s1,
                        verified_existing_db_raw,
                        **sub_only_kw,
                    )
                else:
                    if not douban_id_s1:
                        # P2：缺本地豆瓣绑定时优先查同机 MediaFlow 只读核验映射（未命中零外查、人工锁优先、拦截循环与冲突）
                        mf_lookup = await lookup_mediaflow_douban_binding(
                            runtime_cfg,
                            media_type=media_type,
                            tmdb_id=tmdb_id,
                            season_number=1 if media_type == "tv" else -1,
                            work_titles=[work_stub.title, work_stub.original_title, work_stub.en_title],
                            work_year=work_stub.release_year,
                            local_douban_id=ext_map_work.get("douban"),
                            local_locked=bool(ext_locks_work.get("douban") or ext_locks_season.get((1, "douban"))),
                        )
                        mediaflow_mapping_result = mf_lookup
                        if mf_lookup.get("used") and mf_lookup.get("douban_id"):
                            douban_id_s1 = str(mf_lookup["douban_id"])

                    if not douban_id_s1 and _should_skip_mapping_backoff("douban"):
                        db_skip_mapping = True
                        mapping_backoff_skipped_sources.add("douban")
                        bump_douban_reduction_counter("mapping_backoff_skipped", 1)

                    if not douban_id_s1 and not db_skip_mapping and _can_reuse_confirmed_no_match("douban", work_title_year_sig):
                        db_skip_no_match_cache = True
                        no_match_cache_reused_sources.add("douban")
                        bump_douban_reduction_counter("no_match_cache_skipped", 1)
                        record_douban_search_telemetry(
                            search_reason="cached_no_match",
                            task_origin=_classify_task_origin(),
                        )

                    if not douban_id_s1 and not db_skip_mapping and not db_skip_no_match_cache and work_stub.title:
                        has_low_conf_gap = any(
                            g["source"] == "douban" and g["resource_kind"] == "mapping"
                            for g in open_gaps_ctx
                        )
                        had_prior_db_snap = bool(existing_db_snap.get("external_id"))
                        if is_first_ingest:
                            s_reason = "new_work"
                        elif has_low_conf_gap:
                            s_reason = "low_confidence"
                        elif had_prior_db_snap:
                            s_reason = "binding_invalid"
                        else:
                            s_reason = "no_binding"
                        s_origin = _classify_task_origin()
                        if _db_search_accepts_meta:
                            hits = await douban.search_subject(
                                work_stub.title,
                                media_type=media_type,
                                year=work_stub.release_year,
                                season_number=1 if media_type == "tv" else -1,
                                search_reason=s_reason,
                                task_origin=s_origin,
                            )
                        else:
                            record_douban_search_telemetry(search_reason=s_reason, task_origin=s_origin)
                            hits = await douban.search_subject(work_stub.title)
                        matched_db, low_db = _select_confident_search_hit(
                            hits,
                            work=work_stub,
                            media_type=media_type,
                            title_keys=("title", "name"),
                            year_key="year",
                            type_key="type",
                        )
                        if matched_db is not None and matched_db.get("douban_id"):
                            douban_id_s1 = str(matched_db["douban_id"])
                            record_douban_search_telemetry(outcome="matched")
                        elif low_db:
                            unmatched_candidates["douban"] = low_db
                            record_douban_search_telemetry(outcome="low_confidence")
                        else:
                            record_douban_search_telemetry(outcome="confirmed_empty")

                    if douban_id_s1:
                        verified_s1_raw = _resolve_verified_douban_raw(existing_db_snap, douban_id_s1)
                        present_sub_s1 = _extract_present_douban_subresources(verified_s1_raw)
                        if present_sub_s1:
                            existing_subresource_fields_by_season[-1] = set(present_sub_s1)
                            if media_type == "tv":
                                existing_subresource_fields_by_season[1] = set(present_sub_s1)
                        valid_old_s1 = _compute_valid_unexpired_douban_subresources(
                            existing_raw=verified_s1_raw,
                            existing_fetched_at=existing_db_snap.get("fetched_at"),
                            existing_ext_id=str(existing_db_snap.get("external_id") or ""),
                            target_douban_id=douban_id_s1,
                            sched_cfg=sched_cfg,
                            now_utc=now_utc,
                        )
                        if valid_old_s1:
                            valid_old_subresources_by_season[-1] = set(valid_old_s1)
                            if media_type == "tv":
                                valid_old_subresources_by_season[1] = set(valid_old_s1)

                        persisted_404_until_s1, persisted_404_hits_s1 = _find_persisted_douban_double_404(
                            douban_id_s1, -1, work_title_year_sig
                        )
                        if persisted_404_until_s1 is not None:
                            bump_douban_reduction_counter("subject_double_404_backoff_skipped", 1)
                            raise SourceFetchError(
                                "douban",
                                f"豆瓣条目 {douban_id_s1} 处于持久化双 404 退避期（至 {persisted_404_until_s1.isoformat()}，未解绑原绑定）",
                                status_code=404,
                                operation="douban_subject",
                                retryable=False,
                                error_kind="double_404_backoff",
                                retry_after_at=persisted_404_until_s1,
                                request_sent=False,
                            )

                        s1_open_missing_fields: set[str] = set()
                        has_s1_sub_gap = False
                        has_s1_core_db_gap = False
                        for g in open_gaps_ctx:
                            if g["source"] == "douban" and g["season_number"] in (-1, 1):
                                if g["resource_kind"] == "subresources":
                                    has_s1_sub_gap = True
                                    s1_open_missing_fields.update(extract_douban_subresource_fields(g))
                                else:
                                    has_s1_core_db_gap = True
                            elif g["resource_kind"] == "legacy_unclassified":
                                has_s1_core_db_gap = True

                        reusable_s1 = _compute_douban_reusable_subresources(
                            existing_raw=verified_s1_raw,
                            existing_fetched_at=existing_db_snap.get("fetched_at"),
                            existing_ext_id=str(existing_db_snap.get("external_id") or ""),
                            target_douban_id=douban_id_s1,
                            is_work_airing=is_work_airing,
                            force_all_seasons=force_all_seasons,
                            has_subresource_gap=has_s1_sub_gap,
                            missing_sub_fields=s1_open_missing_fields or None,
                            sched_cfg=sched_cfg,
                            now_utc=now_utc,
                        )
                        # v1.2.14 P1-2(1)：稳定非首采、非强刷、非争议自动巡检作品，若同绑定主体未过期且无主体缺口，免重抓详情仅补缺字段
                        can_reuse_s1_subj = (
                            not is_first_ingest
                            and not force_all_seasons
                            and not is_explicit_manual_call
                            and not is_work_airing
                            and not has_s1_core_db_gap
                            and 1 not in dispute_gap_seasons
                            and bool(sched_cfg.get("douban_reuse_valid_subject_enabled", True))
                            and _is_douban_subject_valid_unexpired(
                                existing_raw=verified_s1_raw,
                                existing_fetched_at=existing_db_snap.get("fetched_at"),
                                existing_ext_id=str(existing_db_snap.get("external_id") or ""),
                                target_douban_id=douban_id_s1,
                                sched_cfg=sched_cfg,
                                now_utc=now_utc,
                            )
                        )
                        if can_reuse_s1_subj:
                            need_rating_s1 = bool((verified_s1_raw.get("rating") or {}).get("value")) and not bool(
                                (verified_s1_raw.get("rating") or {}).get("stats")
                            )
                            sub_neg_map = verified_s1_raw.get("_subresource_negative_until") if isinstance(verified_s1_raw.get("_subresource_negative_until"), dict) else {}
                            all_req_s1 = ["celebrities", "desc_html"] + (["rating"] if (need_rating_s1 or "rating" in s1_open_missing_fields) else [])
                            missing_for_subj_reuse: list[str] = []
                            for rf in all_req_s1:
                                if rf in reusable_s1:
                                    continue
                                neg_dt = _parse_valid_aware_past_dt(sub_neg_map.get(rf), now_utc=now_utc, future_tolerance_seconds=172800)
                                if neg_dt is not None and neg_dt > now_utc and rf not in s1_open_missing_fields:
                                    continue
                                missing_for_subj_reuse.append(rf)
                            used_lightweight_reuse = True
                            bump_douban_reduction_counter("subject_reused_saved", 1)
                            bump_douban_reduction_counter("valid_old_subject_preserved", 1)
                            douban_work_meta_verified = True
                            if not missing_for_subj_reuse:
                                reused_raw = copy.deepcopy(verified_s1_raw)
                                reused_raw.pop("_subresource_gaps", None)
                                reused_raw["_subject_reused_only"] = True
                                if not reused_raw.get("_subject_last_success_at"):
                                    prev_fdt = _parse_valid_aware_past_dt(existing_db_snap.get("fetched_at"), now_utc=now_utc)
                                    if prev_fdt is not None:
                                        reused_raw["_subject_last_success_at"] = prev_fdt.isoformat()
                                res_db = {"channel": "reused_subject", "raw": reused_raw, "normalized": douban.normalize_frodo(reused_raw)}
                            else:
                                reused_base = copy.deepcopy(verified_s1_raw)
                                if not reused_base.get("_subject_last_success_at"):
                                    prev_fdt = _parse_valid_aware_past_dt(existing_db_snap.get("fetched_at"), now_utc=now_utc)
                                    if prev_fdt is not None:
                                        reused_base["_subject_last_success_at"] = prev_fdt.isoformat()
                                sub_kw2: dict[str, Any] = {
                                    "media_type": media_type,
                                    "only_targets": missing_for_subj_reuse,
                                }
                                if _db_sub_only_accepts_budget:
                                    sub_kw2.update(
                                        {
                                            "is_aged_optional": s1_aged_optional,
                                            "force_optional": force_optional_now,
                                            "bill_per_subrequest": True,
                                        }
                                    )
                                res_db = await douban.fetch_subresources_only(douban_id_s1, reused_base, **sub_kw2)
                        elif _db_subj_accepts_per_sub_bill:
                            res_db = await douban.fetch_subject(
                                douban_id_s1,
                                media_type=media_type,
                                reuse_subresources_from=verified_s1_raw if verified_s1_raw else None,
                                reusable_sub_targets=reusable_s1,
                                optional_budget_allowed=True,
                                is_aged_optional=s1_aged_optional,
                                force_optional=force_optional_now,
                                bill_per_subrequest=True,
                            )
                        elif _db_subj_accepts_reuse:
                            need_fetch_opt = len(reusable_s1) < 3
                            opt_budget_ok = True
                            if need_fetch_opt and not force_optional_now:
                                opt_budget_ok, _ = await rate_circuit_manager.check_optional_budget_async(
                                    "douban",
                                    is_aged_guaranteed=s1_aged_optional,
                                    consume=True,
                                )
                            res_db = await douban.fetch_subject(
                                douban_id_s1,
                                media_type=media_type,
                                reuse_subresources_from=verified_s1_raw if verified_s1_raw else None,
                                reusable_sub_targets=reusable_s1,
                                optional_budget_allowed=opt_budget_ok,
                            )
                        else:
                            res_db = await douban.fetch_subject(douban_id_s1, media_type=media_type)
                    else:
                        res_db = None

                if douban_id_s1 and res_db is not None:
                    res_channel = str(res_db.get("channel") or "")
                    is_true_subj_fetch = (not only_subresources) and res_channel in ("frodo", "web")
                    if not only_subresources:
                        douban_work_meta_verified = True
                    db_norm = res_db["normalized"]
                    db_raw = res_db["raw"]
                    if not is_true_subj_fetch and isinstance(db_raw, dict):
                        db_raw["_subject_reused_only"] = True
                    douban_season_subject_ids[-1] = douban_id_s1
                    douban_subresources_evaluated_seasons.add(-1)
                    if media_type == "tv":
                        douban_season_subject_ids[1] = douban_id_s1
                        douban_subresources_evaluated_seasons.add(1)
                    sub_gaps = list(db_norm.get("subresource_gaps") or db_raw.get("_subresource_gaps") or [])
                    # v1.2.15 P0-C：按每个操作真实成功字段集合记录，禁止仅补单字段/延期时放大为全量三字段或季完整事实
                    sub_st_map = db_raw.get("_subresource_status") if isinstance(db_raw.get("_subresource_status"), dict) else {}
                    ok_flds_s1 = {
                        str(fk).strip().lower()
                        for fk, fv in sub_st_map.items()
                        if str(fv) in ("ok", "reused", "not_found", "not_found_cached")
                    }
                    if not sub_st_map and not sub_gaps and res_channel in ("frodo", "web", "reused_subject"):
                        ok_flds_s1 = {"celebrities", "desc_html", "rating"}
                    if ok_flds_s1:
                        douban_verified_sub_fields_by_season.setdefault(-1, set()).update(ok_flds_s1)
                        if media_type == "tv":
                            douban_verified_sub_fields_by_season.setdefault(1, set()).update(ok_flds_s1)
                    if not sub_gaps and ({"celebrities", "desc_html", "rating"}.issubset(ok_flds_s1) or (not only_subresources and not sub_st_map)):
                        douban_full_sub_checked_seasons.add(-1)
                        if media_type == "tv":
                            douban_full_sub_checked_seasons.add(1)
                    if sub_gaps:
                        douban_subresource_gaps.extend(str(x) for x in sub_gaps)
                        douban_subresource_gaps_by_season[-1] = [str(x) for x in sub_gaps]
                        if media_type == "tv":
                            # TV 首季缺口同时记在 season=1 维度，防止 S1 仅补评分延期时缺口只记作品层而 S1 被误判成功
                            douban_subresource_gaps_by_season[1] = [str(x) for x in sub_gaps]
                    db_url = f"https://movie.douban.com/subject/{douban_id_s1}/"
                    pending_links.append(("douban", douban_id_s1, -1, db_url))
                    ext_map_work["douban"] = douban_id_s1
                    if (db_norm.get("external_ids") or {}).get("imdb"):
                        pending_links.append(("imdb", db_norm["external_ids"]["imdb"], -1, ""))
                    pending_snapshots.append(("douban", db_norm, db_raw, -1, douban_id_s1))
                    if media_type == "tv":
                        pending_links.append(("douban", douban_id_s1, 1, db_url))
                        pending_snapshots.append(("douban", db_norm, db_raw, 1, douban_id_s1))
                        # 仅当主体真实验证（非仅补子资源模式）时才登记 S1 季完整验证事实
                        if not only_subresources and res_channel != "frodo_subresources":
                            fetched_seasons_ok.setdefault("douban", set()).add(1)
                    fetched_sources.append("douban")
                    verified_sources.add("douban")
                elif db_skip_no_match_cache:
                    used_lightweight_reuse = True
                    verified_sources.add("douban")
                    no_match_sources.add("douban")
                elif not db_skip_mapping and "douban" not in unmatched_candidates:
                    verified_sources.add("douban")
                    no_match_sources.add("douban")
            except CircuitOpenError as exc:
                bump_douban_reduction_counter("protection_deferred_count", 1, source="douban")
                preserved = "douban" in existing_valid_sources
                if preserved:
                    bump_douban_reduction_counter("protected_ready_preserved", 1, source="douban")
                protection_deferred_sources["douban"] = {
                    "error": sanitize_exception_message(exc, max_len=240),
                    "retry_after_at": getattr(exc, "retry_after_at", None),
                    "operation": getattr(exc, "operation", ""),
                    "ready_preserved": preserved,
                }
                if getattr(exc, "retry_after_at", None):
                    error_retry_after["douban"] = exc.retry_after_at
            except Exception as exc:
                errors["douban"] = sanitize_exception_message(exc, max_len=240)
                if isinstance(exc, SourceFetchError):
                    error_kinds_by_source["douban"] = str(exc.error_kind or "")
                if getattr(exc, "retry_after_at", None):
                    error_retry_after["douban"] = exc.retry_after_at
                if isinstance(exc, SourceFetchError) and douban_id_s1:
                    if exc.error_kind == "double_404_confirmed":
                        _, prev_h_s1 = _find_persisted_douban_double_404(douban_id_s1, -1, work_title_year_sig)
                        next_h_s1 = prev_h_s1 + 1
                        backoff_h_s1 = 24 if next_h_s1 <= 1 else (72 if next_h_s1 == 2 else 168)
                        until_404_s1 = now_utc + timedelta(hours=backoff_h_s1)
                        error_retry_after["douban"] = until_404_s1
                        douban_double_404_facts.append(
                            {"season_number": -1, "douban_id": douban_id_s1, "hits": next_h_s1, "until": until_404_s1}
                        )
                    elif exc.error_kind == "double_404_backoff" and getattr(exc, "retry_after_at", None):
                        _, prev_h_s1 = _find_persisted_douban_double_404(douban_id_s1, -1, work_title_year_sig)
                        douban_double_404_facts.append(
                            {
                                "season_number": -1,
                                "douban_id": douban_id_s1,
                                "hits": max(1, prev_h_s1),
                                "until": exc.retry_after_at, "sent": False,
                            }
                        )

        # v1.2.12 H4：后续季循环（S2+）独立按季执行（含只补 S2 subresources），缺该季绑定绝不借用首季
        later_season_nums: list[int] = sorted(
            {int(snum) for (snum, src_name) in ext_map_season if src_name == "douban" and int(snum) >= 2}
        )
        if explicit_targeted_scope and db_scoped_seasons:
            later_season_nums = sorted(sn for sn in db_scoped_seasons if int(sn) >= 2)
        elif only_subresources:
            later_season_nums = []

        for snum in later_season_nums:
            s_db_id = ext_map_season.get((snum, "douban"))
            if not s_db_id:
                # 缺目标季独立绑定：绝不借用首季 douban_id_s1，保留目标季待核验映射
                if explicit_targeted_scope and snum in db_scoped_seasons:
                    failed_seasons.setdefault("douban", []).append(int(snum))
                    errors.setdefault("douban_seasons", {})[str(snum)] = f"S{snum} 缺少独立豆瓣绑定，已跳过避免借用首季"
                continue
            try:
                prev_s_snap = existing_snaps_ctx.get(("douban", snum)) or {}
                verified_prev_s_raw = _resolve_verified_douban_raw(prev_s_snap, s_db_id)
                present_sub_sn = _extract_present_douban_subresources(verified_prev_s_raw)
                if present_sub_sn:
                    existing_subresource_fields_by_season[int(snum)] = set(present_sub_sn)
                valid_old_sn = _compute_valid_unexpired_douban_subresources(
                    existing_raw=verified_prev_s_raw,
                    existing_fetched_at=prev_s_snap.get("fetched_at"),
                    existing_ext_id=str(prev_s_snap.get("external_id") or ""),
                    target_douban_id=s_db_id,
                    sched_cfg=sched_cfg,
                    now_utc=now_utc,
                )
                if valid_old_sn:
                    valid_old_subresources_by_season[int(snum)] = set(valid_old_sn)
                persisted_404_until_sn, _ = _find_persisted_douban_double_404(s_db_id, int(snum), work_title_year_sig)
                if persisted_404_until_sn is not None and not is_subresources_only_mode:
                    bump_douban_reduction_counter("subject_double_404_backoff_skipped", 1)
                    raise SourceFetchError(
                        "douban",
                        f"豆瓣 S{snum} 条目 {s_db_id} 处于持久化双 404 退避期（至 {persisted_404_until_sn.isoformat()}，未解绑原绑定）",
                        status_code=404,
                        operation="douban_subject",
                        retryable=False,
                        error_kind="double_404_backoff",
                        retry_after_at=persisted_404_until_sn,
                        request_sent=False,
                    )
                has_sn_sub_gap = any(
                    g["source"] == "douban" and g["resource_kind"] == "subresources" and g["season_number"] == snum
                    for g in open_gaps_ctx
                )
                sn_missing_fields: list[str] = []
                for g in open_gaps_ctx:
                    if g["source"] == "douban" and g["resource_kind"] == "subresources" and g["season_number"] == snum:
                        for fld in extract_douban_subresource_fields(g):
                            if fld not in sn_missing_fields:
                                sn_missing_fields.append(fld)

                sn_aged_optional = _is_subresource_gap_aged("douban", (int(snum),)) or force_optional_now
                if is_subresources_only_mode and verified_prev_s_raw.get("id"):
                    sn_sub_kw: dict[str, Any] = {
                        "media_type": media_type,
                        "only_targets": sn_missing_fields or None,
                    }
                    if _db_sub_only_accepts_budget:
                        sn_sub_kw.update(
                            {
                                "is_aged_optional": sn_aged_optional,
                                "force_optional": force_optional_now,
                                "bill_per_subrequest": True,
                            }
                        )
                    s_res = await douban.fetch_subresources_only(
                        s_db_id,
                        verified_prev_s_raw,
                        **sn_sub_kw,
                    )
                else:
                    reusable_sn = _compute_douban_reusable_subresources(
                        existing_raw=verified_prev_s_raw,
                        existing_fetched_at=prev_s_snap.get("fetched_at"),
                        existing_ext_id=str(prev_s_snap.get("external_id") or ""),
                        target_douban_id=s_db_id,
                        is_work_airing=is_work_airing,
                        force_all_seasons=force_all_seasons,
                        has_subresource_gap=has_sn_sub_gap,
                        missing_sub_fields=set(sn_missing_fields) or None,
                        sched_cfg=sched_cfg,
                        now_utc=now_utc,
                    )
                    if _db_subj_accepts_per_sub_bill:
                        s_res = await douban.fetch_subject(
                            s_db_id,
                            media_type=media_type,
                            reuse_subresources_from=verified_prev_s_raw if verified_prev_s_raw else None,
                            reusable_sub_targets=reusable_sn,
                            optional_budget_allowed=True,
                            is_aged_optional=sn_aged_optional,
                            force_optional=force_optional_now,
                            bill_per_subrequest=True,
                        )
                    elif _db_subj_accepts_reuse:
                        sn_opt_ok = True
                        if len(reusable_sn) < 3 and not force_optional_now:
                            sn_opt_ok, _ = await rate_circuit_manager.check_optional_budget_async(
                                "douban",
                                is_aged_guaranteed=sn_aged_optional,
                                consume=True,
                            )
                        s_res = await douban.fetch_subject(
                            s_db_id,
                            media_type=media_type,
                            reuse_subresources_from=verified_prev_s_raw if verified_prev_s_raw else None,
                            reusable_sub_targets=reusable_sn,
                            optional_budget_allowed=sn_opt_ok,
                        )
                    else:
                        s_res = await douban.fetch_subject(s_db_id, media_type=media_type)
                douban_season_subject_ids[int(snum)] = s_db_id
                douban_subresources_evaluated_seasons.add(int(snum))
                s_sub_gaps = list((s_res["normalized"].get("subresource_gaps") or s_res["raw"].get("_subresource_gaps") or []))
                s_res_ch = str(s_res.get("channel") or "")
                s_st_map = s_res["raw"].get("_subresource_status") if isinstance(s_res["raw"].get("_subresource_status"), dict) else {}
                ok_flds_sn = {
                    str(fk).strip().lower()
                    for fk, fv in s_st_map.items()
                    if str(fv) in ("ok", "reused", "not_found", "not_found_cached")
                }
                if not s_st_map and not s_sub_gaps and s_res_ch in ("frodo", "web"):
                    ok_flds_sn = {"celebrities", "desc_html", "rating"}
                if ok_flds_sn:
                    douban_verified_sub_fields_by_season.setdefault(int(snum), set()).update(ok_flds_sn)
                if not s_sub_gaps and ({"celebrities", "desc_html", "rating"}.issubset(ok_flds_sn) or (not is_subresources_only_mode and not s_st_map)):
                    douban_full_sub_checked_seasons.add(int(snum))
                if s_sub_gaps:
                    douban_subresource_gaps.extend(f"S{snum}:{x}" for x in s_sub_gaps)
                    douban_subresource_gaps_by_season[int(snum)] = [str(x) for x in s_sub_gaps]
                pending_snapshots.append(("douban", s_res["normalized"], s_res["raw"], snum, s_db_id))
                if not is_subresources_only_mode and s_res_ch != "frodo_subresources":
                    fetched_seasons_ok.setdefault("douban", set()).add(int(snum))
                if "douban" not in fetched_sources:
                    fetched_sources.append("douban")
                verified_sources.add("douban")
            except CircuitOpenError as sexc:
                bump_douban_reduction_counter("protection_deferred_count", 1, source="douban")
                protection_deferred_seasons.setdefault("douban", {})[int(snum)] = {
                    "error": sanitize_exception_message(sexc, max_len=240),
                    "retry_after_at": getattr(sexc, "retry_after_at", None),
                    "has_valid_season_snapshot": bool(existing_snaps_ctx.get(("douban", snum))),
                }
            except Exception as sexc:
                failed_seasons.setdefault("douban", []).append(int(snum))
                errors.setdefault("douban_seasons", {})[str(snum)] = sanitize_exception_message(sexc, max_len=240)
                if isinstance(sexc, SourceFetchError) and s_db_id:
                    if sexc.error_kind == "double_404_confirmed":
                        _, prev_h_sn = _find_persisted_douban_double_404(s_db_id, int(snum), work_title_year_sig)
                        next_h_sn = prev_h_sn + 1
                        backoff_h_sn = 24 if next_h_sn <= 1 else (72 if next_h_sn == 2 else 168)
                        until_404_sn = now_utc + timedelta(hours=backoff_h_sn)
                        douban_double_404_facts.append(
                            {"season_number": int(snum), "douban_id": s_db_id, "hits": next_h_sn, "until": until_404_sn}
                        )
                    elif sexc.error_kind == "double_404_backoff" and getattr(sexc, "retry_after_at", None):
                        _, prev_h_sn = _find_persisted_douban_double_404(s_db_id, int(snum), work_title_year_sig)
                        douban_double_404_facts.append(
                            {
                                "season_number": int(snum),
                                "douban_id": s_db_id,
                                "hits": max(1, prev_h_sn),
                                "until": sexc.retry_after_at, "sent": False,
                            }
                        )
                sc = season_completeness.setdefault(int(snum), {"complete": False, "failed_sources": []})
                sc["complete"] = False
                sc.setdefault("failed_sources", []).append("douban")

    # ---------------- 阶段 B5：写事务外按季去重预取 MediaFlow PT（显式区分未请求/未配置/复用/实时检索） ----------------
    prefetched_pt: dict[int, Any] = {}
    mf_cfg = (runtime_cfg or {}).get("mediaflow") or {}
    mf_ready = bool(mf_cfg.get("enabled") and str(mf_cfg.get("base_url") or "").strip())
    if media_type == "tv":
        merged_s_ep: dict[int, dict[str, int]] = {}
        ep_cand_srcs = ("tmdb", "douban", "bangumi", "neodb") if is_anime_flag else ("tmdb", "douban", "neodb")
        for (src_n, snum), snap_entry in existing_snaps_ctx.items():
            if snum > 0 and src_n in ep_cand_srcs:
                ep_v = (snap_entry.get("normalized_data") or {}).get("total_episodes")
                if type(ep_v) is int and ep_v > 0:
                    merged_s_ep.setdefault(snum, {})[src_n] = ep_v
        for s1_inh in ("douban", "bangumi", "neodb") if is_anime_flag else ("douban", "neodb"):
            if (1 not in merged_s_ep or s1_inh not in merged_s_ep.get(1, {})) and (s1_inh, -1) in existing_snaps_ctx:
                ep_v1 = (existing_snaps_ctx[(s1_inh, -1)].get("normalized_data") or {}).get("total_episodes")
                if type(ep_v1) is int and ep_v1 > 0:
                    merged_s_ep.setdefault(1, {})[s1_inh] = ep_v1
        for src_n, norm_d, _, snum, _ in pending_snapshots:
            if snum > 0 and src_n in ep_cand_srcs:
                ep_v = norm_d.get("total_episodes")
                if type(ep_v) is int and ep_v > 0:
                    merged_s_ep.setdefault(snum, {})[src_n] = ep_v
            elif snum == -1 and src_n == "tmdb":
                for ts_item in (norm_d.get("seasons") or []):
                    if isinstance(ts_item, dict) and int(ts_item.get("season_number") or 0) > 0:
                        ts_sn = int(ts_item["season_number"])
                        ts_ec = ts_item.get("episode_count")
                        if type(ts_ec) is int and ts_ec > 0 and "tmdb" not in merged_s_ep.get(ts_sn, {}):
                            merged_s_ep.setdefault(ts_sn, {})["tmdb"] = ts_ec

        for snum in sorted(merged_s_ep.keys()):
            cands = merged_s_ep[snum]
            if not (cands.get("tmdb") and cands.get("douban") and len(set(cands.values())) > 1):
                continue
            s_info = existing_seasons_ctx.get(snum) or {}
            if (s_info.get("field_locks") or {}).get("total_episodes"):
                continue

            season_in_pt_scope = (
                not explicit_targeted_scope
                or (
                    ("tmdb" in allowed or "douban" in allowed or "episode_dispute" in explicit_rkinds_scope)
                    and (not explicit_seasons_scope or snum in explicit_seasons_scope)
                    and not (explicit_rkinds_scope and explicit_rkinds_scope.issubset({"subresources", "accepted_pending"}))
                )
            )
            prev_pt_ev = s_info.get("pt_evidence") if isinstance(s_info.get("pt_evidence"), dict) else {}
            prev_d_ctx = prev_pt_ev.get("dispute_context") if isinstance(prev_pt_ev.get("dispute_context"), dict) else {}
            prev_cands_match = (
                prev_d_ctx.get("sources_episodes") == {k: int(v) for k, v in sorted(cands.items())}
                if isinstance(prev_d_ctx.get("sources_episodes"), dict) and prev_d_ctx.get("sources_episodes")
                else (prev_pt_ev.get("tmdb") == cands["tmdb"] and prev_pt_ev.get("douban") == cands["douban"])
            )
            can_reuse_confirmed_pt = (
                not force_all_seasons
                and s_info.get("adjudication_source") == "mediaflow_pt_verified"
                and prev_pt_ev.get("rule_version") == "v2"
                and not prev_pt_ev.get("needs_recheck")
                and prev_cands_match
                and prev_pt_ev.get("confirmed_episodes") in set(cands.values())
            )

            if not season_in_pt_scope or can_reuse_confirmed_pt:
                prefetched_pt[snum] = {"_pt_status": "not_requested"}
            elif not mf_ready:
                prefetched_pt[snum] = {"_pt_status": "not_configured"}
            else:
                prefetched_pt[snum] = await query_mediaflow_pt(
                    runtime_cfg,
                    title=work_stub.title,
                    original_title=work_stub.original_title,
                    en_title=work_stub.en_title,
                    aliases=work_stub.aliases,
                    is_anime=is_anime_flag,
                    tmdb_id=tmdb_id,
                    season_number=snum,
                    year=s_info.get("season_year") or work_stub.release_year,
                )

    # ---------------- 阶段 C：短写事务复核租约/人工锁 + 原子落库 + 缺口台账对账 ----------------
    async with factory() as session:
        work = await session.get(Work, work_id)
        if work is None:
            raise RuntimeError(f"作品记录在采集期间被移除 ({media_type}:{tmdb_id})")

        # v1.2.18 P0-2：以写事务提交边界时刻捕获日界期初与归属业务日，防止跨午夜长任务或 Worker 先到丢期初
        from app.services.gaps import capture_daily_opening_before_mutation

        commit_now = max(now_utc, utcnow())
        await capture_daily_opening_before_mutation(session, now=commit_now, captured_by="worker")

        prior_needs_recheck = bool(work.needs_recheck)
        prior_sync_status = str(work.sync_status or "")
        prior_category_group = str(work.category_group or "")
        prior_summary = str(work.adjudication_summary or "")

        for src_name, norm_data, raw_data, snum, ext_id in pending_snapshots:
            await upsert_source_snapshot(
                session,
                work.id,
                src_name,
                norm_data,
                raw_data,
                season_number=snum,
                external_id=ext_id,
                refresh_fetched_at=not (
                    isinstance(raw_data, dict)
                    and bool(raw_data.get("_subject_reused_only") or raw_data.get("_neodb_reused_only"))
                ),
            )
        for src_k, ext_v, snum, ext_url in pending_links:
            await upsert_external_link(session, work.id, src_k, ext_v, season_number=snum, external_url=ext_url)

        fusion_res = await fuse_work_from_snapshots(
            session,
            work,
            runtime_cfg=runtime_cfg,
            pt_torrents_override=prefetched_pt or None,
            season_completeness=season_completeness or None,
            allow_network_pt=False,
        )

        seasons_rows = list((await session.scalars(select(Season).where(Season.work_id == work.id))).all())
        dispute_seasons: set[int] = set()
        dispute_evidence_by_season: dict[int, dict[str, Any]] = {}
        resolved_dispute_seasons: set[int] = set()
        locked_dispute_seasons: set[int] = set()
        for s_row in seasons_rows:
            s_no = int(s_row.season_number)
            if s_no <= 0:
                continue
            # 锁定判断严格早于旧待复核来源枚举：锁定季关闭本季集数分歧并标人工处理
            if bool((s_row.field_locks or {}).get("total_episodes")):
                locked_dispute_seasons.add(s_no)
                resolved_dispute_seasons.add(s_no)
                continue
            s_pt_ev = s_row.pt_evidence if isinstance(s_row.pt_evidence, dict) else {}
            # 旧确认与取证失败并存（pt_evidence.needs_recheck=True）时，绝不误销重试缺口
            if (
                s_row.adjudication_source in ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound")
                or bool(s_pt_ev.get("needs_recheck"))
            ):
                dispute_seasons.add(s_no)
                if isinstance(s_pt_ev.get("dispute_context"), dict):
                    dispute_evidence_by_season[s_no] = dict(s_pt_ev["dispute_context"])
            elif s_row.adjudication_source in ("tmdb_douban_consensus", "mediaflow_pt_verified"):
                season_evaluated_now = (
                    not explicit_targeted_scope
                    or (
                        ("tmdb" in allowed or "douban" in allowed or "episode_dispute" in explicit_rkinds_scope)
                        and (not explicit_seasons_scope or s_no in explicit_seasons_scope)
                        and not (explicit_rkinds_scope and explicit_rkinds_scope.issubset({"subresources", "accepted_pending"}))
                    )
                )
                if season_evaluated_now:
                    resolved_dispute_seasons.add(s_no)

        if not is_first_ingest and prior_category_group and str(work.category_group or "") != prior_category_group:
            from app.services.gaps import record_work_state_event

            await record_work_state_event(
                session,
                event_type="recategorize",
                work_id=int(work.id),
                media_type=work.media_type,
                tmdb_id=int(work.tmdb_id),
                category_group=str(work.category_group or ""),
                before_category=prior_category_group,
                before_sync_status=prior_sync_status,
                after_sync_status=str(work.sync_status or ""),
                before_needs_recheck=prior_needs_recheck,
                after_needs_recheck=prior_needs_recheck,
                trigger_type=scope_trigger or plan_origin,
                reason=f"category:{prior_category_group}->{work.category_group}",
                is_demo=bool(work.is_demo),
                now=now_utc,
            )

        gap_res = await reconcile_work_gaps_after_enrich(
            session,
            work,
            sources_cfg=sources_cfg,
            is_anime=is_anime_flag,
            prior_needs_recheck=prior_needs_recheck,
            verified_sources=verified_sources,
            errors=errors,
            error_retry_after=error_retry_after,
            failed_seasons=failed_seasons,
            fetched_seasons_ok=fetched_seasons_ok,
            unmatched_candidates=unmatched_candidates,
            douban_subresource_gaps=douban_subresource_gaps,
            neodb_accepted_pending=neodb_accepted_pending,
            dispute_seasons=dispute_seasons,
            resolved_dispute_seasons=resolved_dispute_seasons,
            locked_dispute_seasons=locked_dispute_seasons,
            evaluated_resource_kinds=explicit_rkinds_scope if explicit_targeted_scope else None,
            evaluated_targets=set(scope_targets) if scope_targets else None,
            no_match_sources=no_match_sources,
            bangumi_subresource_gaps=bangumi_subresource_gaps,
            bangumi_verified_sub_fields=bangumi_verified_sub_fields,
            bangumi_valid_old_sub_fields=bangumi_valid_old_sub_fields,
            dispute_evidence_by_season=dispute_evidence_by_season,
            error_kinds_by_source=error_kinds_by_source,
            douban_subresource_gaps_by_season=douban_subresource_gaps_by_season,
            douban_subresources_evaluated_seasons=douban_subresources_evaluated_seasons,
            douban_verified_sub_fields_by_season=douban_verified_sub_fields_by_season,
            douban_season_subject_ids=douban_season_subject_ids,
            bound_external_ids=ext_map_work,
            bound_season_external_ids=ext_map_season,
            is_first_ingest=is_first_ingest,
            before_sync_status=prior_sync_status,
            trigger_type=scope_trigger or plan_origin,
            job_id=job_id,
            event_idempotency_key=event_idempotency_key,
            protection_deferred_sources=protection_deferred_sources,
            protection_deferred_seasons=protection_deferred_seasons,
            existing_valid_sources=existing_valid_sources,
            valid_old_subresources_by_season=valid_old_subresources_by_season,
            existing_subresource_fields_by_season=existing_subresource_fields_by_season,
            no_match_cache_reused_sources=no_match_cache_reused_sources,
            douban_double_404_facts=douban_double_404_facts,
            tmdb_unbroadcast_seasons=tmdb_unbroadcast_seasons,
            unbroadcast_signatures={sn: season_completeness[sn]["tmdb_overview_sig"] for sn in tmdb_unbroadcast_seasons},
            tmdb_undated_empty_seasons=tmdb_undated_empty_seasons,
            protection_defer_max_minutes=protection_defer_max_min,
            now=commit_now,
        )

        preserved_sub_fields = list(gap_res.get("preserved_subresource_fields") or [])
        if preserved_sub_fields:
            from app.sources.douban import bump_douban_reduction_counter

            bump_douban_reduction_counter("valid_old_subresource_preserved", len(preserved_sub_fields))
            preserved_set = set(preserved_sub_fields)
            douban_subresource_gaps = [g for g in douban_subresource_gaps if g not in preserved_set]
            bangumi_subresource_gaps = [g for g in bangumi_subresource_gaps if f"bangumi:{g}" not in preserved_set]
            for sn_k in list(douban_subresource_gaps_by_season.keys()):
                rem_sn_g = [
                    x
                    for x in douban_subresource_gaps_by_season[sn_k]
                    if (f"S{sn_k}:{x}" if sn_k >= 1 else x) not in preserved_set
                ]
                if rem_sn_g:
                    douban_subresource_gaps_by_season[sn_k] = rem_sn_g
                else:
                    douban_subresource_gaps_by_season.pop(sn_k, None)

        unready_prot_deferred = [
            s for s, info in protection_deferred_sources.items() if not info.get("ready_preserved")
        ]
        unready_prot_seasons = {
            s: [sn for sn, pinfo in snm.items() if not pinfo.get("has_valid_season_snapshot")]
            for s, snm in protection_deferred_seasons.items()
        }
        has_unready_prot_seasons = any(bool(v) for v in unready_prot_seasons.values())

        enrichment_complete = (
            len(errors) == 0
            and len(failed_seasons) == 0
            and len(unready_prot_deferred) == 0
            and not has_unready_prot_seasons
            and len(douban_subresource_gaps) == 0
            and len(bangumi_subresource_gaps) == 0
            and not neodb_accepted_pending
        )
        partial_notes: list[str] = []
        if "douban" in errors and "douban" in allowed and is_source_enabled(sources_cfg, "douban"):
            partial_notes.append("豆瓣通道暂忙/冷却，已排入周期自动重抓补齐")
        if douban_subresource_gaps:
            partial_notes.append(f"豆瓣可选子资源未补齐({','.join(douban_subresource_gaps[:4])})，已登记局部缺口")
        if bangumi_subresource_gaps:
            partial_notes.append(f"Bangumi 可选角色/人物未补齐({','.join(bangumi_subresource_gaps[:4])})，已保留主体并登记局部缺口")
        if neodb_accepted_pending:
            partial_notes.append("NeoDB 返回 202 处理中，已登记延后核验")
        if failed_seasons:
            fs_desc = ", ".join(
                f"{src}:S{'/S'.join(str(x) for x in sorted(set(slist)))}" for src, slist in sorted(failed_seasons.items())
            )
            partial_notes.append(f"部分季抓取失败({fs_desc})，已排入自动复核")
        elif errors and not partial_notes:
            partial_notes.append(f"部分外部源异常({','.join(sorted(errors.keys()))})，已排入自动复核")
        if unmatched_candidates:
            partial_notes.append(f"跨源匹配置信度不足({','.join(sorted(unmatched_candidates.keys()))})，已跳过盲绑待复查")
        if gap_res["paused_count"] > 0 and gap_res["open_count"] == 0:
            paused_srcs = sorted({g.source for g in gap_res["paused_gaps"]})
            partial_notes.append(f"未解决源已暂停({','.join(paused_srcs)})，保留复核记录不销账")

        work.needs_recheck = bool(gap_res["has_unresolved"])

        if prior_needs_recheck and work.needs_recheck and not partial_notes and not fetched_sources:
            cur_summary = str(work.adjudication_summary or "")
            for part in (p.strip() for p in prior_summary.split("；") if p.strip()):
                if part not in cur_summary:
                    cur_summary = f"{cur_summary}；{part}" if cur_summary else part
            work.adjudication_summary = cur_summary

        for note in partial_notes:
            if note not in (work.adjudication_summary or ""):
                work.adjudication_summary = f"{work.adjudication_summary}；{note}" if work.adjudication_summary else note

        if not enrichment_complete:
            work.sync_status = "partial"
        elif work.sync_status in ("skeleton", "enriching"):
            work.sync_status = "ready"
        elif not work.needs_recheck:
            work.sync_status = "ready"

        work.last_synced_at = utcnow()
        # v1.2.15 P0-D + v1.2.16 P0-2：由本轮实际请求执行结果产出 evaluated_gap_keys_now；
        # 若某源主体请求抛错/双 404 退避/保护延期/映射退避，其名下既有附属子资源/单季缺口同样计入已触达退避，严禁落入 ref_now 触发 5 分钟死循环！
        actually_touched_sources = (
            set(fetched_sources)
            | set(verified_sources)
            | {k for k in errors.keys() if k in ("tmdb", "douban", "bangumi", "neodb")}
            | set(protection_deferred_sources.keys())
            | set(unmatched_candidates.keys())
            | set(mapping_backoff_skipped_sources)
            | set(cooling_aux_skipped)
        )
        douban_subject_blocked_or_failed = (
            "douban" in errors
            or "douban" in protection_deferred_sources
            or "douban" in mapping_backoff_skipped_sources
            or "douban" in unmatched_candidates
            or "douban" in cooling_aux_skipped
        )
        evaluated_gap_keys_now: set[tuple[str, str, int]] = set()
        for g in gap_res["open_gaps"]:
            g_src = str(g.source)
            g_rk = str(g.resource_kind)
            g_sn = int(g.season_number)
            if g_rk == "subresources" and g_src == "douban":
                if (
                    g_sn in douban_subresources_evaluated_seasons
                    or (g_sn in (-1, 1) and douban_subject_blocked_or_failed)
                    or (
                        g_sn >= 2
                        and (
                            g_sn in (failed_seasons.get("douban") or [])
                            or g_sn in (protection_deferred_seasons.get("douban") or {})
                            or douban_subject_blocked_or_failed
                        )
                    )
                ):
                    evaluated_gap_keys_now.add((g_src, g_rk, g_sn))
            elif g_rk == "season":
                if (
                    g_sn in (fetched_seasons_ok.get(g_src) or set())
                    or g_sn in (failed_seasons.get(g_src) or [])
                    or g_sn in (protection_deferred_seasons.get(g_src) or {})
                    or g_src in errors
                    or g_src in protection_deferred_sources
                    or g_src in cooling_aux_skipped
                ):
                    evaluated_gap_keys_now.add((g_src, g_rk, g_sn))
            elif g_rk == "episode_dispute":
                if g_sn in dispute_seasons or g_sn in resolved_dispute_seasons:
                    evaluated_gap_keys_now.add((g_src, g_rk, g_sn))
            elif g_src in actually_touched_sources:
                evaluated_gap_keys_now.add((g_src, g_rk, g_sn))

        eff_next_check = compute_effective_next_check_at(
            work,
            seasons_rows,
            gap_res["open_gaps"],
            sched_cfg,
            now=now_utc,
            bound_work_sources=set(ext_map_work.keys()),
            bound_season_sources=set(ext_map_season.keys()),
            evaluated_gap_keys=evaluated_gap_keys_now,
            preserve_unevaluated_due=explicit_targeted_scope,
            op_cooling_map=op_cooling_now,
            search_ramp_throttled=search_ramp_throttled_now,
        )
        preserved_defer_dt = gap_res.get("preserved_defer_next_at")
        if preserved_defer_dt is not None and not work.needs_recheck:
            if eff_next_check is None or preserved_defer_dt < eff_next_check:
                eff_next_check = preserved_defer_dt
        if tmdb_unbroadcast_seasons or reservation_skips:
            earliest_unb = min((*tmdb_unbroadcast_seasons.values(), *reservation_skips.values()))
            if eff_next_check is None or earliest_unb < eff_next_check:
                eff_next_check = earliest_unb
        work.next_check_at = eff_next_check
        # 4.2 节：维护原计划到期时刻 first_due_at（恢复完成清空；保持待复核且未设原计划基准时登记，冷却延后不清零）
        if not work.needs_recheck and work.sync_status == "ready":
            work.first_due_at = None
        elif work.needs_recheck and work.first_due_at is None:
            work.first_due_at = work.next_check_at
        await session.flush()

        after_meta_fp = await compute_work_business_fingerprint(session, work, include_assets=False)
        metadata_changed = after_meta_fp != before_meta_fp
        if lease_guard is not None and not await lease_guard(session):
            from app.services.ingest_jobs import LeaseLostError

            await session.rollback()
            raise LeaseLostError(f"租约在提交业务数据前已失效 ({media_type}:{tmdb_id})")
        if metadata_changed:
            await sync_search_document(session, work)
            await record_work_change(
                session,
                work,
                "metadata",
                f"四源全自动补齐融合完成 ({','.join(fetched_sources) or 'cached'})",
            )
        await session.commit()
        if metadata_changed:
            await cache.delete_prefix(f"work:{media_type}:{tmdb_id}")

        work_sync_status = str(work.sync_status)
        work_data_version = int(work.data_version)
        poster_locked = bool((work.field_locks or {}).get("poster_source_url"))
        cur_poster_local_path = work.poster_local_path
        cur_poster_source_url = work.poster_source_url

        # 预读海报候选与演职员列表，关闭写事务后再做图片网络下载
        snap_rows_for_poster = list(
            (
                await session.scalars(
                    select(SourceSnapshot).where(
                        SourceSnapshot.work_id == work.id,
                        SourceSnapshot.season_number == -1,
                    )
                )
            ).all()
        )
        snap_poster_by_src = {
            s.source: str((s.normalized_data or {}).get("poster_source_url") or "").strip()
            for s in snap_rows_for_poster
        }
        person_rows = list(
            (
                await session.scalars(
                    select(Person)
                    .join(WorkCredit, WorkCredit.person_id == Person.id)
                    .where(WorkCredit.work_id == work.id)
                    .order_by(WorkCredit.display_order.asc())
                )
            ).all()
        )
        unique_person_tasks = [
            (int(p.id), p.avatar_local_path, p.avatar_source_url)
            for p in list({p.id: p for p in person_rows}.values())
        ]

    # ---------------- 阶段 D：视觉资产事务外独立下载 + 短事务落盘 ----------------
    has_valid_work_poster = False
    if cur_poster_local_path:
        try:
            has_valid_work_poster = resolve_local_poster_file(cur_poster_local_path).exists()
        except Exception:
            has_valid_work_poster = False

    new_work_poster_rel: str | None = None
    if not (poster_locked and has_valid_work_poster):
        if force_download_posters or not has_valid_work_poster:
            poster_candidates: list[str] = []
            if cur_poster_source_url and not is_douban_placeholder_image(cur_poster_source_url):
                poster_candidates.append(cur_poster_source_url)
            for fallback_src in ("tmdb", "douban", "bangumi", "neodb"):
                cand_url = snap_poster_by_src.get(fallback_src) or ""
                if cand_url and not is_douban_placeholder_image(cand_url) and cand_url not in poster_candidates:
                    poster_candidates.append(cand_url)
            for cand_url in poster_candidates:
                rel = await download_and_persist_poster(media_type, tmdb_id, cand_url, sources_cfg)
                if rel:
                    new_work_poster_rel = rel
                    break

    avatar_sem = asyncio.Semaphore(6)

    def _has_local_avatar_on_disk(local_path: str | None) -> bool:
        if not local_path:
            return False
        try:
            return resolve_local_poster_file(local_path).exists()
        except Exception:
            return False

    async def _persist_avatar(pid: int, local_path: str | None, src_url: str | None) -> tuple[int, str | None]:
        if _has_local_avatar_on_disk(local_path):
            return pid, local_path
        if not src_url or is_douban_placeholder_image(src_url):
            return pid, None
        async with avatar_sem:
            rel_p = await download_and_persist_person_avatar(pid, src_url, sources_cfg)
            return pid, rel_p

    avatar_results = await asyncio.gather(
        *[_persist_avatar(pid, lp, su) for pid, lp, su in unique_person_tasks],
        return_exceptions=True,
    )
    avatar_updates: dict[int, str] = {}
    orig_avatar_map = {pid: lp for pid, lp, _ in unique_person_tasks}
    for ares in avatar_results:
        if isinstance(ares, tuple):
            pid, rel_p = ares
            if rel_p and orig_avatar_map.get(pid) != rel_p:
                avatar_updates[pid] = rel_p

    assets_changed = bool(
        (new_work_poster_rel and new_work_poster_rel != cur_poster_local_path) or avatar_updates
    )
    if assets_changed:
        async with factory() as asset_session:
            work_a = await asset_session.get(Work, work_id)
            if work_a is not None:
                actually_changed = False
                if new_work_poster_rel and new_work_poster_rel != work_a.poster_local_path:
                    work_a.poster_local_path = new_work_poster_rel
                    actually_changed = True
                if avatar_updates:
                    p_rows = list(
                        (await asset_session.scalars(select(Person).where(Person.id.in_(list(avatar_updates.keys()))))).all()
                    )
                    for pr in p_rows:
                        new_lp = avatar_updates.get(int(pr.id))
                        if new_lp and pr.avatar_local_path != new_lp:
                            pr.avatar_local_path = new_lp
                            actually_changed = True
                if actually_changed:
                    if lease_guard is not None and not await lease_guard(asset_session):
                        from app.services.ingest_jobs import LeaseLostError

                        await asset_session.rollback()
                        raise LeaseLostError(f"租约在提交视觉资产前已失效 ({media_type}:{tmdb_id})")
                    await record_work_change(asset_session, work_a, "assets", "更新作品/演职员本地海报资产")
                    await asset_session.commit()
                    work_data_version = int(work_a.data_version)
                    await cache.delete_prefix(f"work:{media_type}:{tmdb_id}")
                else:
                    assets_changed = False

    ws_set = set(would_skip_tmdb_seasons)
    wr_set = set(would_reuse_en_seasons)
    as_set = set(actual_skipped_tmdb_seasons)
    ar_set = set(actual_reused_en_seasons)
    # v1.2.13 T7 + v1.2.18 P1-3：整季跳过（省 zh+en 2 次请求）与仅复用英文（省 en 1 次请求）按唯一执行键/季/语言拆分计量，绝不双计
    would_save_unique_tmdb_reqs = (len(ws_set) * 2) + len(wr_set - ws_set)
    actual_saved_unique_tmdb_reqs = (len(as_set) * 2) + len(ar_set - as_set)
    exec_key = f"j{job_id or 0}:{media_type}:{tmdb_id}:{hashlib.sha256(f'{event_idempotency_key}|{now_utc.timestamp()}'.encode('utf-8')).hexdigest()[:8]}"
    actual_vs_shadow_calls = [
        {
            "exec_key": exec_key,
            "source": "tmdb",
            "season": int(sn_call),
            "zh_sent": sn_call not in as_set,
            "en_sent": (sn_call not in as_set) and (sn_call not in ar_set),
            "shadow_would_skip": sn_call in ws_set,
            "shadow_would_reuse_en": sn_call in wr_set,
            "actual_skipped": sn_call in as_set,
            "actual_reused_en": sn_call in ar_set,
        }
        for sn_call in sorted(set(tmdb_all_seasons_nums) | ws_set | wr_set | as_set | ar_set)
    ]
    targeted_plan_telemetry = {
        "exec_key": exec_key,
        "reservation_skips": sorted(reservation_skips),
        "history_mode": history_mode,
        "history_eligible": history_eligible and bool(ws_set),
        "history_sample": history_sample and bool(ws_set),
        "history_percent": history_pct,
        "mode": targeted_mode,
        "effective_mode": effective_targeted_mode,
        "sample_percent": sample_percent,
        "sampled_in": sampled_in,
        "policy_version": TARGETED_POLICY_VERSION,
        "plan_origin": plan_origin,
        "stale_auto_scope_reverted": stale_auto_scope_reverted,
        "would_skip_sources": would_skip_sources,
        "would_skip_tmdb_seasons": sorted(ws_set),
        "actual_skipped_tmdb_seasons": sorted(as_set),
        "would_reuse_en_seasons": sorted(wr_set),
        "actual_reused_en_seasons": sorted(ar_set),
        "overlap_skip_and_en_seasons": sorted(ws_set & wr_set),
        "union_savable_seasons": sorted(ws_set | wr_set),
        "would_save_unique_tmdb_requests": would_save_unique_tmdb_reqs,
        "actual_saved_unique_tmdb_requests": actual_saved_unique_tmdb_reqs,
        "actual_vs_shadow_calls": actual_vs_shadow_calls,
        "season_reuse_reasons": season_reuse_reasons,
        "tmdb_season_fetch_stats": tmdb_season_fetch_stats,
        "actual_tmdb_http_requests": actual_tmdb_http_requests,
        "mediaflow_mapping": mediaflow_mapping_result,
    }
    if not prior_needs_recheck and gap_res["has_unresolved"]:
        reasons = gap_res.get("reason_groups", [])
        logger.info(
            "复核流入 work_key=%s job=%s exec_key=%s trigger=%s opened=%s reasons=%s",
            hashlib.sha256(f"work:{work_id}".encode()).hexdigest()[:16],
            job_id,
            exec_key,
            scope_trigger or plan_origin,
            gap_res["opened_gaps"],
            reasons,
        )
    if targeted_mode == "observe" and (would_skip_sources or would_skip_tmdb_seasons or would_reuse_en_seasons):
        logger.info(
            "Targeted ingest shadow sample: target=%s:%d would_skip_sources=%s would_skip_tmdb_seasons=%s would_reuse_en=%s exec_key=%s actual_skipped_seasons=%s actual_reused_en=%s actual_tmdb_sent=%d would_save_unique_tmdb=%d actual_saved_unique_tmdb=%d",
            media_type,
            tmdb_id,
            would_skip_sources,
            targeted_plan_telemetry["would_skip_tmdb_seasons"],
            targeted_plan_telemetry["would_reuse_en_seasons"],
            exec_key,
            targeted_plan_telemetry["actual_skipped_tmdb_seasons"],
            targeted_plan_telemetry["actual_reused_en_seasons"],
            actual_tmdb_http_requests,
            would_save_unique_tmdb_reqs,
            actual_saved_unique_tmdb_reqs,
        )

    # v1.2.12 H6 + v1.2.14 P0-1：仅由真实验证证据分支产出 verified_targets_out，严禁从“未记录失败”反推已验证，作品级与 S00/S01/S02 严格分离
    from app.services.gaps import make_verification_evidence

    verified_targets_out: list[dict[str, Any]] = []
    verification_evidences_out: list[dict[str, Any]] = []
    preserved_sub_set = set(preserved_sub_fields)
    full_verified_sources_set: set[str] = set()

    for vsrc in sorted(verified_sources):
        if vsrc in errors or vsrc in protection_deferred_sources or vsrc in mapping_backoff_skipped_sources:
            continue
        src_fail_sn = set(failed_seasons.get(vsrc) or []) | set((protection_deferred_seasons.get(vsrc) or {}).keys())
        src_ok_sn = sorted(sn for sn in (fetched_seasons_ok.get(vsrc) or set()) if sn not in src_fail_sn)
        is_no_m = vsrc in no_match_sources
        ev_outcome = "no_match_confirmed" if is_no_m else "verified"
        w_bound_id = "" if is_no_m else (str(tmdb_id) if vsrc == "tmdb" else str(ext_map_work.get(vsrc) or ""))

        src_rks_only = src_target_rkinds.get(vsrc) if scope_targets else (explicit_rkinds_scope if explicit_targeted_scope else None)
        is_narrow_non_meta = bool(src_rks_only and src_rks_only.issubset({"subresources", "ratings", "accepted_pending", "season"}))
        if vsrc == "douban" and not is_no_m and not douban_work_meta_verified:
            is_narrow_non_meta = True
        if vsrc == "bangumi" and not is_no_m and not bangumi_work_meta_verified:
            is_narrow_non_meta = True

        if not is_narrow_non_meta:
            verified_targets_out.append({"source": vsrc, "resource_kind": "work_meta", "season_number": -1})
            verification_evidences_out.append(
                make_verification_evidence(
                    media_type=media_type,
                    tmdb_id=tmdb_id,
                    source=vsrc,
                    resource_kind="work_meta",
                    season_number=-1,
                    bound_external_id=w_bound_id,
                    outcome=ev_outcome,
                )
            )
            if vsrc not in unmatched_candidates:
                verified_targets_out.append({"source": vsrc, "resource_kind": "mapping", "season_number": -1})
                verification_evidences_out.append(
                    make_verification_evidence(
                        media_type=media_type,
                        tmdb_id=tmdb_id,
                        source=vsrc,
                        resource_kind="mapping",
                        season_number=-1,
                        bound_external_id=w_bound_id,
                        outcome=ev_outcome,
                    )
                )

        if vsrc == "neodb" and not neodb_accepted_pending:
            verified_targets_out.append({"source": "neodb", "resource_kind": "accepted_pending", "season_number": -1})

        if vsrc == "douban":
            for ev_sn in sorted(douban_subresources_evaluated_seasons):
                has_sn_pres = any(
                    (p.startswith(f"S{ev_sn}:") if ev_sn >= 1 else not p.startswith("S"))
                    for p in preserved_sub_set
                )
                sn_ok_fields = sorted(douban_verified_sub_fields_by_season.get(int(ev_sn), set()))
                sn_full_ok = (
                    int(ev_sn) in douban_full_sub_checked_seasons
                    and ev_sn not in douban_subresource_gaps_by_season
                    and not (ev_sn == -1 and douban_subresource_gaps)
                    and not has_sn_pres
                )
                if sn_full_ok:
                    verified_targets_out.append({"source": "douban", "resource_kind": "subresources", "season_number": int(ev_sn)})
                    verification_evidences_out.append(
                        make_verification_evidence(
                            media_type=media_type,
                            tmdb_id=tmdb_id,
                            source="douban",
                            resource_kind="subresources",
                            season_number=int(ev_sn),
                            fields=sn_ok_fields or ["celebrities", "desc_html", "rating"],
                            bound_external_id=str(douban_season_subject_ids.get(ev_sn) or w_bound_id),
                            outcome="verified",
                            required_fields_complete=True,
                        )
                    )
                elif sn_ok_fields:
                    # v1.2.15 P0-C：仅补部分字段（如 S2 仅补评分）只输出真实成功字段集合并标 partial_fields=True，严禁伪造三字段全通过
                    verified_targets_out.append(
                        {
                            "source": "douban",
                            "resource_kind": "subresources",
                            "season_number": int(ev_sn),
                            "fields": sn_ok_fields,
                            "partial_fields": True,
                        }
                    )
                    verification_evidences_out.append(
                        make_verification_evidence(
                            media_type=media_type,
                            tmdb_id=tmdb_id,
                            source="douban",
                            resource_kind="subresources",
                            season_number=int(ev_sn),
                            fields=sn_ok_fields,
                            bound_external_id=str(douban_season_subject_ids.get(ev_sn) or w_bound_id),
                            outcome="verified",
                            required_fields_complete=False,
                        )
                    )

        if vsrc == "bangumi":
            if not bangumi_subresource_gaps and ("characters" in bangumi_verified_sub_fields and "persons" in bangumi_verified_sub_fields):
                verified_targets_out.append({"source": "bangumi", "resource_kind": "subresources", "season_number": -1})
                verification_evidences_out.append(
                    make_verification_evidence(
                        media_type=media_type,
                        tmdb_id=tmdb_id,
                        source="bangumi",
                        resource_kind="subresources",
                        season_number=-1,
                        fields=bangumi_verified_sub_fields,
                        bound_external_id=w_bound_id,
                        outcome="verified",
                        required_fields_complete=True,
                    )
                )
            elif bangumi_verified_sub_fields:
                verified_targets_out.append(
                    {
                        "source": "bangumi",
                        "resource_kind": "subresources",
                        "season_number": -1,
                        "fields": sorted(set(bangumi_verified_sub_fields)),
                        "partial_fields": True,
                    }
                )
                verification_evidences_out.append(
                    make_verification_evidence(
                        media_type=media_type,
                        tmdb_id=tmdb_id,
                        source="bangumi",
                        resource_kind="subresources",
                        season_number=-1,
                        fields=bangumi_verified_sub_fields,
                        bound_external_id=w_bound_id,
                        outcome="verified",
                        required_fields_complete=False,
                    )
                )

        for ok_sn in src_ok_sn:
            s_b_id = (
                f"{tmdb_id}:S{ok_sn}"
                if vsrc == "tmdb"
                else str(ext_map_season.get((int(ok_sn), vsrc)) or (w_bound_id if int(ok_sn) == 1 else ""))
            )
            verified_targets_out.append({"source": vsrc, "resource_kind": "season", "season_number": int(ok_sn)})
            verification_evidences_out.append(
                make_verification_evidence(
                    media_type=media_type,
                    tmdb_id=tmdb_id,
                    source=vsrc,
                    resource_kind="season",
                    season_number=int(ok_sn),
                    bound_external_id=s_b_id,
                    outcome="verified",
                )
            )

        # 判断该源是否满足整源全集合逐项真实验证（full_source）
        src_seasons_all_ok = True
        if media_type == "tv":
            if vsrc == "tmdb":
                if actual_skipped_tmdb_seasons or set(tmdb_all_seasons_nums) - set(src_ok_sn):
                    src_seasons_all_ok = False
            elif vsrc in ("douban", "bangumi") and not is_no_m:
                bound_sns_for_src = {int(bsn) for (bsn, bsrc) in ext_map_season if bsrc == vsrc and int(bsn) >= 1}
                if bound_sns_for_src - set(src_ok_sn):
                    src_seasons_all_ok = False
        src_subs_all_ok = True
        if vsrc == "douban" and not is_no_m and (douban_subresource_gaps or preserved_sub_set):
            src_subs_all_ok = False
        if vsrc == "bangumi" and not is_no_m and bangumi_subresource_gaps:
            src_subs_all_ok = False
        if (
            not is_narrow_non_meta
            and not src_fail_sn
            and vsrc not in unmatched_candidates
            and not (vsrc == "neodb" and neodb_accepted_pending)
            and src_seasons_all_ok
            and src_subs_all_ok
        ):
            full_verified_sources_set.add(vsrc)
            verified_targets_out.append({"source": vsrc, "resource_kind": "full_source", "season_number": -1})

    applicable_enabled_srcs = {
        s
        for s in ({"tmdb", "neodb", "douban"} | ({"bangumi"} if is_anime_flag else set()))
        if is_source_enabled(sources_cfg, s) and (s != "tmdb" or bool((sources_cfg.get("sources") or {}).get("tmdb", {}).get("api_key")))
    }
    full_scope_verified = bool(
        enrichment_complete
        and not cooling_aux_skipped
        and not used_lightweight_reuse
        and applicable_enabled_srcs.issubset(full_verified_sources_set)
    )

    return {
        "tmdb_id": tmdb_id,
        "media_type": media_type,
        "fetched_sources": fetched_sources,
        "verified_sources": sorted(verified_sources),
        "verified_targets": verified_targets_out,
        "verification_evidences": verification_evidences_out,
        "full_scope_verified": full_scope_verified,
        "used_lightweight_reuse": used_lightweight_reuse,
        "protection_deferred_sources": sorted(protection_deferred_sources.keys()),
        "mapping_backoff_skipped_sources": sorted(mapping_backoff_skipped_sources),
        "errors": errors,
        "failed_seasons": {k: sorted(set(v)) for k, v in failed_seasons.items()},
        "unbroadcast_empty_seasons": sorted(tmdb_unbroadcast_seasons.keys()),
        "unmatched_candidates": unmatched_candidates,
        "douban_subresource_gaps": douban_subresource_gaps,
        "bangumi_subresource_gaps": bangumi_subresource_gaps,
        "neodb_accepted_pending": neodb_accepted_pending,
        "enrichment_complete": enrichment_complete,
        "data_available": True,
        "metadata_changed": metadata_changed,
        "assets_changed": assets_changed,
        "sync_status": work_sync_status,
        "data_version": work_data_version,
        "gaps": {
            "open_count": gap_res["open_count"],
            "paused_count": gap_res["paused_count"],
            "opened_gaps": gap_res["opened_gaps"],
            "resolved_gaps": gap_res["resolved_gaps"],
            "work_recovered": gap_res["work_recovered"],
        },
        "targeted_plan": targeted_plan_telemetry,
        "fusion": fusion_res,
    }


async def handle_enrich_task(task: QueuedTask) -> dict[str, Any]:
    p = task.payload
    return await enrich_work_full(
        media_type=p.get("media_type", "tv"),
        tmdb_id=int(p["tmdb_id"]),
        sources_filter=p.get("sources_filter"),
        force_download_posters=bool(p.get("force_download_posters", False)),
    )


async def handle_bulk_import_item(task: QueuedTask) -> dict[str, Any]:
    """兼容旧任务类型 bulk_import_item：自动补齐持久化明细后交由统一可恢复处理器结算"""
    from app.db.models import IngestJobItem
    from app.services.ingest_jobs import _run_db_write_with_retry, process_ingest_target

    p = task.payload
    job_id = int(p["job_id"])
    tmdb_id = int(p["tmdb_id"])
    media_type = p.get("media_type", "tv")

    async def _ensure_item() -> None:
        factory = get_session_factory()
        async with factory() as session:
            existing = await session.scalar(
                select(IngestJobItem).where(
                    IngestJobItem.job_id == job_id,
                    IngestJobItem.media_type == media_type,
                    IngestJobItem.tmdb_id == tmdb_id,
                )
            )
            if existing is None:
                job = await session.get(IngestJob, job_id)
                if job is not None:
                    now = utcnow()
                    session.add(
                        IngestJobItem(
                            job_id=job_id,
                            media_type=media_type,
                            tmdb_id=tmdb_id,
                            priority=int(task.priority),
                            status="pending",
                            attempt_count=0,
                            max_attempts=3,
                            created_at=now,
                            updated_at=now,
                        )
                    )
                    await session.commit()

    await _run_db_write_with_retry(_ensure_item)
    return await process_ingest_target(media_type=media_type, tmdb_id=tmdb_id)


async def sync_trending_auto() -> dict[str, Any]:
    """
    全自动免人工审核每日热门/新番同步（统一经持久化作业明细投递，支持跨进程 worker 消费）：
    1. TMDB Trending TV + Trending Movie 持久化入队；
    2. 豆瓣热播榜 / Bangumi 新番榜中未入库作品自动调用 TMDB Search 精准匹配真实 tmdb_id 持久化入队；
       暂未建 TMDB 词条的新剧自动跳过，待后续巡检外部源就绪后自然捕获。
    """
    from app.services.ingest_jobs import enqueue_system_enrich_in_tx, wake_local_worker_if_running

    factory = get_session_factory()
    high_targets: list[tuple[str, int]] = []
    bulk_targets: list[tuple[str, int]] = []
    tv_candidates: set[int] = set()
    movie_candidates: set[int] = set()
    external_candidates: set[int] = set()

    async with factory() as read_session:
        sources_cfg, _ = await _load_configs(read_session)

    tmdb_ready = is_source_enabled(sources_cfg, "tmdb") and bool(sources_cfg["sources"]["tmdb"].get("api_key"))
    if not tmdb_ready:
        return {
            "enqueued_tv": 0,
            "enqueued_movie": 0,
            "auto_matched_external": 0,
            "persisted_count": 0,
            "job_ids": [],
            "note": "尚未配置 TMDB API Key",
        }

    tmdb = TMDBClient(sources_cfg)

    # 1. TMDB 今日热门剧集与电影（纯网络阶段不持数据库连接）
    try:
        for item in (await tmdb.fetch_trending_tv(page=1))[:20]:
            tid = item.get("id")
            if tid and int(tid) > 0:
                tv_candidates.add(int(tid))
                high_targets.append(("tv", int(tid)))
    except Exception:
        pass

    try:
        for item in (await tmdb.fetch_trending_movies(page=1))[:15]:
            tid = item.get("id")
            if tid and int(tid) > 0:
                movie_candidates.add(int(tid))
                bulk_targets.append(("movie", int(tid)))
    except Exception:
        pass

    # 2. 豆瓣热播榜自动匹配真实 TMDB ID 入库
    if is_source_enabled(sources_cfg, "douban"):
        try:
            douban = DoubanClient(sources_cfg)
            hot_items = list(await douban.fetch_hot_tv(limit=15))
            hot_dids = [str(it["douban_id"]) for it in hot_items if it.get("douban_id")]
            existing_dids: set[str] = set()
            if hot_dids:
                async with factory() as s_chk:
                    existing_dids = set(
                        (
                            await s_chk.scalars(
                                select(ExternalLink.external_id).where(
                                    ExternalLink.source == "douban",
                                    ExternalLink.external_id.in_(hot_dids),
                                )
                            )
                        ).all()
                    )
            for it in hot_items:
                did = str(it.get("douban_id") or "")
                if not did or did in existing_dids:
                    continue
                yr = int(it["year"]) if str(it.get("year") or "").isdigit() else None
                sr = await tmdb.search(it["title"], media_type="tv", year=yr)
                results = sr.get("results") or []
                if results and results[0].get("id"):
                    matched_tid = int(results[0]["id"])
                    if matched_tid > 0:
                        external_candidates.add(matched_tid)
                        high_targets.append(("tv", matched_tid))
        except Exception:
            pass

    # 3. Bangumi 新番放送榜自动匹配真实 TMDB ID 入库
    if is_source_enabled(sources_cfg, "bangumi"):
        try:
            bgm = BangumiClient(sources_cfg)
            cal_items = list((await bgm.fetch_calendar())[:20])
            cal_sids = [str(it.get("id") or "") for it in cal_items if it.get("id")]
            existing_sids: set[str] = set()
            if cal_sids:
                async with factory() as s_chk:
                    existing_sids = set(
                        (
                            await s_chk.scalars(
                                select(ExternalLink.external_id).where(
                                    ExternalLink.source == "bangumi",
                                    ExternalLink.external_id.in_(cal_sids),
                                )
                            )
                        ).all()
                    )
            for it in cal_items:
                sid = str(it.get("id") or "")
                if not sid or sid in existing_sids:
                    continue
                q_name = it.get("name_cn") or it.get("name") or ""
                if not q_name:
                    continue
                air_d = parse_date_safe(it.get("air_date"))
                sr = await tmdb.search(q_name, media_type="tv", year=air_d.year if air_d else None)
                results = sr.get("results") or []
                if results and results[0].get("id"):
                    matched_tid = int(results[0]["id"])
                    if matched_tid > 0:
                        external_candidates.add(matched_tid)
                        high_targets.append(("tv", matched_tid))
        except Exception:
            pass

    async with factory() as session:

        job_ids: list[int] = []
        persisted_total = 0
        wake_list: list[tuple[str, int, TaskPriority]] = []
        if high_targets:
            res_high = await enqueue_system_enrich_in_tx(
                session,
                items=high_targets,
                source_origin="trending_auto",
                priority="high",
                job_name=f"热门榜单同步·剧集/新番 ({len(set(high_targets))}部)",
            )
            persisted_total += int(res_high["persisted_count"])
            if res_high["job_id"] is not None:
                job_ids.append(int(res_high["job_id"]))
            wake_list.extend((mt, tid, TaskPriority.AIRING_HIGH) for mt, tid in res_high["targets"])
        if bulk_targets:
            res_bulk = await enqueue_system_enrich_in_tx(
                session,
                items=bulk_targets,
                source_origin="trending_auto",
                priority="bulk",
                job_name=f"热门榜单同步·电影 ({len(set(bulk_targets))}部)",
            )
            persisted_total += int(res_bulk["persisted_count"])
            if res_bulk["job_id"] is not None:
                job_ids.append(int(res_bulk["job_id"]))
            wake_list.extend((mt, tid, TaskPriority.BULK_IMPORT) for mt, tid in res_bulk["targets"])
        if high_targets or bulk_targets:
            await session.commit()

    woken = await wake_local_worker_if_running(wake_list) if wake_list else 0
    return {
        "enqueued_tv": len(tv_candidates),
        "enqueued_movie": len(movie_candidates),
        "auto_matched_external": len(external_candidates),
        "persisted_count": persisted_total,
        "queue_woken": woken,
        "job_ids": job_ids,
    }


async def _persist_demo_visuals(session: AsyncSession, work: Work, palette: tuple[tuple[int, int, int], tuple[int, int, int]]) -> None:
    """为演示样本写入本地真实落盘的作品海报与演职员头像"""
    raw_poster = generate_demo_card_bytes(palette[0], palette[1], width=360, height=540)
    rel_poster, _ = save_poster_bytes(work.media_type, work.tmdb_id, raw_poster)
    work.poster_local_path = rel_poster

    persons = list(
        (
            await session.scalars(
                select(Person).join(WorkCredit, WorkCredit.person_id == Person.id).where(WorkCredit.work_id == work.id)
            )
        ).all()
    )
    avatar_palettes = [
        ((51, 65, 85), (30, 41, 59)),
        ((30, 64, 175), (23, 37, 84)),
        ((15, 118, 110), (19, 78, 74)),
        ((126, 34, 206), (88, 28, 135)),
        ((180, 83, 9), (120, 53, 15)),
        ((190, 24, 93), (131, 24, 67)),
    ]
    for idx, p in enumerate(persons):
        if not p.avatar_local_path:
            pal = avatar_palettes[idx % len(avatar_palettes)]
            raw_av = generate_demo_card_bytes(pal[0], pal[1], width=240, height=320)
            rel_av, _ = save_person_avatar_bytes(p.id, raw_av)
            p.avatar_local_path = rel_av


async def load_demo_samples(session: AsyncSession) -> dict[str, Any]:
    """载入覆盖「电影 / 国产剧 / 动漫剧 / 综艺」四大子分类的演示样本（含双源一致直通、MediaFlow PT 印证、五星评分分布及本地海报）"""
    today = today_cst()
    created_ids: list[str] = []

    # 1. 电影 · 华语：《流浪地球2》(movie:842675)
    w_movie = await session.scalar(select(Work).where(Work.media_type == "movie", Work.tmdb_id == 842675))
    if w_movie is None:
        w_movie = Work(
            media_type="movie",
            tmdb_id=842675,
            category_group="movie",
            sub_category="华语",
            title="流浪地球2",
            original_title="流浪地球2",
            en_title="The Wandering Earth II",
            aliases=["The Wandering Earth 2", "流浪地球前传"],
            sort_title="liu lang di qiu 2",
            is_anime=False,
            first_air_date=date(2023, 1, 22),
            release_year=2023,
            work_status="ended",
            overview="太阳即将毁灭，人类在地球表面建造出巨大的推进器，寻找新的家园。然而宇宙之路危机四伏，为了拯救地球，流浪地球时代的年轻人再次挺身而出，展开争分夺秒的生死之战。",
            tagline="再见太阳系",
            genres=["科幻", "冒险", "灾难"],
            tags=["硬科幻", "太空", "刘慈欣"],
            origin_country=["CN"],
            original_language="zh",
            episode_run_time=173,
            community_rating=8.3,
            multi_ratings={
                "douban": {"score": 8.3, "votes": 1345000, "weights": [42.1, 38.4, 15.2, 3.1, 1.2]},
                "tmdb": {"score": 7.6, "votes": 620},
                "neodb": {"score": 8.2, "votes": 8900},
            },
            content_rating="PG-13",
            studios=["中国电影股份有限公司", "郭帆影业"],
            theatrical_date=date(2023, 1, 22),
            digital_date=date(2023, 4, 14),
            sync_status="ready",
            is_demo=True,
            last_synced_at=utcnow(),
        )
        session.add(w_movie)
        await session.flush()

        await upsert_external_link(session, w_movie.id, "imdb", "tt13527716", season_number=-1)
        await upsert_external_link(session, w_movie.id, "douban", "35267208", season_number=-1)
        movie_credits = [
            {"tmdb_person_id": 932967, "name": "郭帆", "original_name": "Frant Gwo", "role_name": "导演", "credit_type": "director", "display_order": 0},
            {"tmdb_person_id": 1460925, "name": "刘慈欣", "original_name": "Liu Cixin", "role_name": "编剧 / 原著", "credit_type": "writer", "display_order": 1},
            {"tmdb_person_id": 78871, "name": "吴京", "original_name": "Wu Jing", "role_name": "刘培强", "credit_type": "cast", "display_order": 2},
            {"tmdb_person_id": 25246, "name": "刘德华", "original_name": "Andy Lau", "role_name": "图恒宇", "credit_type": "cast", "display_order": 3},
            {"tmdb_person_id": 143554, "name": "李雪健", "original_name": "Li Xuejian", "role_name": "周喆直", "credit_type": "cast", "display_order": 4},
            {"tmdb_person_id": 1988123, "name": "沙溢", "original_name": "Sha Yi", "role_name": "张鹏", "credit_type": "cast", "display_order": 5},
        ]
        await upsert_source_snapshot(
            session, w_movie.id, "tmdb",
            {"title": "流浪地球2", "origin_country": ["CN"], "original_language": "zh", "genres": ["科幻", "冒险"], "episode_run_time": 173, "rating": {"score": 7.6, "votes": 620}, "credits": movie_credits},
            {"demo": True}, season_number=-1, external_id="842675",
        )
        await upsert_source_snapshot(
            session, w_movie.id, "douban",
            {"title": "流浪地球2", "rating": {"score": 8.3, "votes": 1345000, "weights": [42.1, 38.4, 15.2, 3.1, 1.2]}},
            {"demo": True}, season_number=-1, external_id="35267208",
        )
        await fuse_work_from_snapshots(session, w_movie)
        await _persist_demo_visuals(session, w_movie, ((15, 23, 42), (29, 78, 216)))
        await sync_search_document(session, w_movie)
        await record_work_change(session, w_movie, "ingest", "载入演示样本：电影《流浪地球2》")
        created_ids.append("movie:842675")

    # 2. 动漫剧 · 日本番剧：《鬼灭之刃》(tv:85937)
    w1 = await session.scalar(select(Work).where(Work.media_type == "tv", Work.tmdb_id == 85937))
    if w1 is None:
        w1 = Work(
            media_type="tv",
            tmdb_id=85937,
            category_group="anime",
            sub_category="日本番剧",
            title="鬼灭之刃",
            original_title="鬼滅の刃",
            en_title="Demon Slayer: Kimetsu no Yaiba",
            aliases=["鬼灭之刃 灶门炭治郎 立志篇", "鬼滅の刃", "Kimetsu no Yaiba"],
            sort_title="gui mie zhi ren",
            is_anime=True,
            first_air_date=date(2019, 4, 6),
            release_year=2019,
            work_status="returning",
            overview="大正时期，日本。心地善良的卖炭少年炭治郎，有一天他的家人被鬼杀死了。唯一幸存下来的妹妹祢豆子变成了鬼，为了寻找让妹妹变回人类的方法，炭治郎踏上了斩鬼之旅。",
            tagline="斩断悲伤的连锁之刃",
            genres=["动画", "动作", "奇幻"],
            tags=["热血", "战斗", "ufotable", "漫改"],
            origin_country=["JP"],
            original_language="ja",
            episode_run_time=24,
            community_rating=9.1,
            multi_ratings={
                "douban": {"score": 9.1, "votes": 345200, "weights": [64.5, 27.2, 6.8, 1.0, 0.5]},
                "bangumi": {"score": 8.0, "votes": 29800},
                "tmdb": {"score": 8.7, "votes": 6420},
                "neodb": {"score": 8.6, "votes": 4120},
            },
            content_rating="TV-14",
            studios=["ufotable", "Aniplex"],
            seasons_present=[1, 2],
            sync_status="ready",
            is_demo=True,
            last_synced_at=utcnow(),
        )
        session.add(w1)
        await session.flush()

        for snum, src, eid in [
            (-1, "imdb", "tt9335498"),
            (-1, "bangumi", "245665"),
            (-1, "douban", "30210221"),
            (-1, "neodb", "demo-neodb-85937-s1"),
            (1, "bangumi", "245665"),
            (1, "douban", "30210221"),
            (2, "bangumi", "328609"),
            (2, "douban", "35364601"),
        ]:
            await upsert_external_link(session, w1.id, src, eid, season_number=snum)

        anime_credits = [
            {"bangumi_person_id": 1001, "name": "外崎春雄", "original_name": "外崎春雄", "role_name": "导演", "credit_type": "director", "display_order": 0},
            {"bangumi_person_id": 1002, "name": "花江夏树", "original_name": "花江夏樹", "role_name": "灶门炭治郎", "credit_type": "cast", "display_order": 1},
            {"bangumi_person_id": 1003, "name": "鬼头明里", "original_name": "鬼頭明里", "role_name": "灶门祢豆子", "credit_type": "cast", "display_order": 2},
            {"bangumi_person_id": 1004, "name": "下野纮", "original_name": "下野紘", "role_name": "我妻善逸", "credit_type": "cast", "display_order": 3},
            {"bangumi_person_id": 1005, "name": "松冈祯丞", "original_name": "松岡禎丞", "role_name": "嘴平伊之助", "credit_type": "cast", "display_order": 4},
            {"bangumi_person_id": 1006, "name": "樱井孝宏", "original_name": "櫻井孝宏", "role_name": "富冈义勇", "credit_type": "cast", "display_order": 5},
        ]
        await upsert_source_snapshot(session, w1.id, "tmdb", {"title": "鬼灭之刃", "original_title": "鬼滅の刃", "origin_country": ["JP"], "original_language": "ja", "is_anime": True, "seasons": [{"season_number": 1, "season_name": "灶门炭治郎 立志篇", "episode_count": 26}, {"season_number": 2, "season_name": "游郭篇", "episode_count": 11}], "total_episodes": 26, "rating": {"score": 8.7, "votes": 6420}}, {"demo": True}, season_number=-1, external_id="85937")
        await upsert_source_snapshot(session, w1.id, "bangumi", {"title": "鬼灭之刃", "total_episodes": 26, "rating": {"score": 8.0, "votes": 29800}, "credits": anime_credits}, {"demo": True}, season_number=-1, external_id="245665")
        await upsert_source_snapshot(session, w1.id, "douban", {"title": "鬼灭之刃", "total_episodes": 26, "rating": {"score": 9.1, "votes": 345200, "weights": [64.5, 27.2, 6.8, 1.0, 0.5]}}, {"demo": True}, season_number=-1, external_id="30210221")
        await upsert_source_snapshot(session, w1.id, "neodb", {"title": "鬼灭之刃", "total_episodes": 26, "rating": {"score": 8.6, "votes": 4120}}, {"demo": True}, season_number=-1, external_id="demo-neodb-85937-s1")

        s1 = Season(work_id=w1.id, season_number=1, season_name="灶门炭治郎 立志篇", season_air_date=date(2019, 4, 6), season_year=2019, total_episodes=26, season_broadcast_status="finished")
        s2 = Season(work_id=w1.id, season_number=2, season_name="游郭篇", season_air_date=date(2021, 12, 5), season_year=2021, total_episodes=11, season_broadcast_status="finished")
        session.add_all([s1, s2])
        await session.flush()

        for i in range(1, 5):
            session.add(Episode(work_id=w1.id, season_number=1, episode_number=i, episode_title=f"第 {i} 话：残酷", episode_en_title=f"Episode {i}", episode_air_date=date(2019, 4, 6) + timedelta(days=7 * (i - 1)), is_regular=True, episode_type="standard", episode_overview=f"鬼灭之刃第一季第 {i} 话剧情简介。", episode_runtime=24))
        session.add(Episode(work_id=w1.id, season_number=1, episode_number=27, episode_title="第二季先导预告 PV", episode_en_title="Season 2 Teaser PV", episode_air_date=date(2019, 10, 1), is_regular=False, episode_type="trailer", episode_overview="非正片预告，自动剔除出正片总集数。"))

        await upsert_source_snapshot(session, w1.id, "tmdb", {"total_episodes": 11}, {"demo": True}, season_number=2, external_id="85937:S2")
        await upsert_source_snapshot(session, w1.id, "douban", {"total_episodes": 11}, {"demo": True}, season_number=2, external_id="35364601")

        await fuse_work_from_snapshots(session, w1)
        await _persist_demo_visuals(session, w1, ((19, 78, 74), (5, 150, 105)))
        await sync_search_document(session, w1)
        await record_work_change(session, w1, "ingest", "载入演示样本：动漫剧《鬼灭之刃》")
        created_ids.append("tv:85937")

    # 3. 电视剧 · 国产剧：《庆余年》(tv:95519) —— 演示 S1 双源一致直通 + S2 MediaFlow PT 搜索完结包智能印证采纳 36 集！
    w2 = await session.scalar(select(Work).where(Work.media_type == "tv", Work.tmdb_id == 95519))
    if w2 is None:
        w2 = Work(
            media_type="tv",
            tmdb_id=95519,
            category_group="tv",
            sub_category="国产剧",
            title="庆余年",
            original_title="庆余年",
            en_title="Joy of Life",
            aliases=["庆余年 第一季", "慶餘年", "Joy of Life"],
            sort_title="qing yu nian",
            is_anime=False,
            first_air_date=date(2019, 11, 26),
            release_year=2019,
            work_status="returning",
            overview="身世神秘的少年范闲，自小跟随奶奶生活在海边小城澹州，随着一位老师的突然造访，他看似平静的生活开始直面重重危机与考验。在神秘老师和一位蒙眼守护者的指点下，范闲熟识药性药理，修炼霸道真气并精进武艺，而后接连化解了诸多危局，赴京都历经家族、江湖、庙堂的种种锤炼。",
            genres=["剧情", "古装", "权谋"],
            tags=["古装", "权谋", "网文改编"],
            origin_country=["CN"],
            original_language="zh",
            episode_run_time=45,
            community_rating=8.0,
            multi_ratings={
                "douban": {"score": 8.0, "votes": 1085000, "weights": [31.5, 42.8, 19.6, 4.3, 1.8]},
                "tmdb": {"score": 8.2, "votes": 195},
                "neodb": {"score": 7.9, "votes": 6800},
            },
            content_rating="TV-14",
            studios=["新丽电视", "腾讯视频"],
            seasons_present=[1, 2],
            sync_status="ready",
            is_demo=True,
            last_synced_at=utcnow(),
        )
        session.add(w2)
        await session.flush()

        await upsert_external_link(session, w2.id, "imdb", "tt11306840", season_number=-1)
        await upsert_external_link(session, w2.id, "douban", "25853071", season_number=-1)
        await upsert_external_link(session, w2.id, "douban", "25853071", season_number=1)
        await upsert_external_link(session, w2.id, "douban", "34937650", season_number=2)

        qyn_credits = [
            {"tmdb_person_id": 200101, "name": "孙皓", "original_name": "Sun Hao", "role_name": "导演", "credit_type": "director", "display_order": 0},
            {"tmdb_person_id": 200102, "name": "王倦", "original_name": "Wang Juan", "role_name": "编剧", "credit_type": "writer", "display_order": 1},
            {"tmdb_person_id": 1576341, "name": "张若昀", "original_name": "Zhang Ruoyun", "role_name": "范闲", "credit_type": "cast", "display_order": 2},
            {"tmdb_person_id": 1852312, "name": "李沁", "original_name": "Li Qin", "role_name": "林婉儿", "credit_type": "cast", "display_order": 3},
            {"tmdb_person_id": 131289, "name": "陈道明", "original_name": "Chen Daoming", "role_name": "庆帝", "credit_type": "cast", "display_order": 4},
            {"tmdb_person_id": 1901231, "name": "吴刚", "original_name": "Wu Gang", "role_name": "陈萍萍", "credit_type": "cast", "display_order": 5},
        ]
        await upsert_source_snapshot(
            session, w2.id, "tmdb",
            {"title": "庆余年", "work_status": "returning", "origin_country": ["CN"], "original_language": "zh", "seasons": [{"season_number": 1, "season_name": "第一季", "episode_count": 46}, {"season_number": 2, "season_name": "第二季", "episode_count": 30}], "credits": qyn_credits},
            {"demo": True}, season_number=-1, external_id="95519",
        )
        await upsert_source_snapshot(session, w2.id, "douban", {"title": "庆余年", "total_episodes": 46, "rating": {"score": 8.0, "votes": 1085000, "weights": [31.5, 42.8, 19.6, 4.3, 1.8]}}, {"demo": True}, season_number=1, external_id="25853071")
        await upsert_source_snapshot(session, w2.id, "tmdb", {"season_name": "第一季", "total_episodes": 46}, {"demo": True}, season_number=1, external_id="95519:S1")
        # S2: TMDB 误标 30 集 vs 豆瓣 36 集 -> 演示由 MediaFlow PT 搜索结果自动智能印证为 36 集！
        await upsert_source_snapshot(session, w2.id, "douban", {"title": "庆余年 第二季", "total_episodes": 36, "rating": {"score": 7.3, "votes": 380000}}, {"demo": True}, season_number=2, external_id="34937650")
        await upsert_source_snapshot(
            session, w2.id, "tmdb",
            {"season_name": "第二季", "total_episodes": 30, "episodes": [{"episode_number": i, "episode_title": f"第 {i} 集", "episode_air_date": (today - timedelta(days=40 - i)).isoformat(), "is_regular": True} for i in range(1, 37)]},
            {"demo": True}, season_number=2, external_id="95519:S2",
        )

        s2_1 = Season(work_id=w2.id, season_number=1, season_name="第一季", season_air_date=date(2019, 11, 26), season_year=2019, total_episodes=46, season_broadcast_status="finished")
        s2_2 = Season(work_id=w2.id, season_number=2, season_name="第二季", season_air_date=date(2024, 5, 16), season_year=2024, season_broadcast_status="finished")
        session.add_all([s2_1, s2_2])
        await session.flush()

        await fuse_work_from_snapshots(
            session,
            w2,
            pt_torrents_override={
                2: [
                    "Joy.of.Life.S02.Complete.2024.2160p.WEB-DL.H265-全36集",
                    "庆余年 第二季 S02E01-E36 全集 4K高码",
                ]
            },
        )
        await _persist_demo_visuals(session, w2, ((124, 45, 18), (180, 83, 9)))
        await sync_search_document(session, w2)
        await record_work_change(session, w2, "ingest", "载入演示样本：国产剧《庆余年》（MediaFlow PT 智能印证 36 集）")
        created_ids.append("tv:95519")

    # 4. 电视剧 · 综艺：《大侦探》(tv:90001) —— 演示连载期暂未对齐自动暂定并排入延时自动复核（零人工审核）
    w3 = await session.scalar(select(Work).where(Work.media_type == "tv", Work.tmdb_id == 90001))
    if w3 is None:
        w3 = Work(
            media_type="tv",
            tmdb_id=90001,
            category_group="tv",
            sub_category="综艺",
            title="大侦探",
            original_title="大侦探",
            en_title="Who's the Murderer",
            aliases=["明星大侦探", "明侦", "大侦探 第九季"],
            sort_title="da zhen tan",
            is_anime=False,
            first_air_date=date(2024, 2, 14),
            release_year=2024,
            work_status="returning",
            overview="角色扮演推理综艺节目，每期嘉宾根据案件线索展开搜证与逻辑推理，找出隐藏在众人之中的真凶。",
            genres=["真人秀", "悬疑"],
            tags=["推理", "综艺"],
            origin_country=["CN"],
            original_language="zh",
            episode_run_time=90,
            community_rating=8.4,
            multi_ratings={
                "douban": {"score": 8.4, "votes": 92000, "weights": [45.0, 35.2, 14.8, 3.5, 1.5]},
                "tmdb": {"score": 8.0, "votes": 45},
            },
            studios=["芒果TV"],
            seasons_present=[1],
            sync_status="ready",
            is_demo=True,
            last_synced_at=utcnow(),
        )
        session.add(w3)
        await session.flush()

        await upsert_external_link(session, w3.id, "douban", "36512345", season_number=-1)
        await upsert_external_link(session, w3.id, "douban", "36512345", season_number=1)
        dzt_credits = [
            {"tmdb_person_id": 300101, "name": "晏吉", "original_name": "Yan Ji", "role_name": "导演", "credit_type": "director", "display_order": 0},
            {"tmdb_person_id": 300102, "name": "何炅", "original_name": "He Jiong", "role_name": "常驻嘉宾", "credit_type": "cast", "display_order": 1},
            {"tmdb_person_id": 1576341, "name": "张若昀", "original_name": "Zhang Ruoyun", "role_name": "常驻嘉宾", "credit_type": "cast", "display_order": 2},
            {"tmdb_person_id": 300104, "name": "大张伟", "original_name": "Wowkie Zhang", "role_name": "常驻嘉宾", "credit_type": "cast", "display_order": 3},
        ]
        await upsert_source_snapshot(session, w3.id, "tmdb", {"title": "大侦探", "origin_country": ["CN"], "genres": ["真人秀", "悬疑"], "seasons": [{"season_number": 1, "season_name": "第 1 季", "episode_count": 24}], "credits": dzt_credits}, {"demo": True}, season_number=-1, external_id="90001")
        await upsert_source_snapshot(session, w3.id, "tmdb", {"season_name": "第 1 季", "total_episodes": 24, "episodes": [{"episode_number": i, "episode_title": f"第 {i} 期", "episode_air_date": (today - timedelta(days=20 - i)).isoformat(), "is_regular": True} for i in range(1, 7)]}, {"demo": True}, season_number=1, external_id="90001:S1")
        await upsert_source_snapshot(session, w3.id, "douban", {"title": "大侦探", "total_episodes": 12, "rating": {"score": 8.4, "votes": 92000, "weights": [45.0, 35.2, 14.8, 3.5, 1.5]}}, {"demo": True}, season_number=1, external_id="36512345")

        s3 = Season(work_id=w3.id, season_number=1, season_name="第 1 季", season_air_date=today - timedelta(days=30), season_year=today.year, season_broadcast_status="airing")
        session.add(s3)
        await session.flush()

        await fuse_work_from_snapshots(
            session,
            w3,
            pt_torrents_override={1: ["Whos.the.Murderer.S01E06.1080p.WEB-DL"]},
        )
        await _persist_demo_visuals(session, w3, ((88, 28, 135), (126, 34, 206)))
        await sync_search_document(session, w3)
        await record_work_change(session, w3, "ingest", "载入演示样本：综艺《大侦探》")
        created_ids.append("tv:90001")

    await session.commit()
    await cache.clear()
    return {"created": created_ids, "message": f"已载入 {len(created_ids)} 部全品类演示样本（电影 / 动漫剧 / 国产剧 / 综艺）"}


async def clear_demo_samples(session: AsyncSession) -> int:
    demo_works = list((await session.scalars(select(Work).where(Work.is_demo.is_(True)))).all())
    count = len(demo_works)
    poster_paths = [w.poster_local_path for w in demo_works if w.poster_local_path]
    for w in demo_works:
        await record_work_deleted(session, w, summary=f"清理演示样本 {w.media_type}:{w.tmdb_id}")
        await session.delete(w)
    await session.commit()
    for rel_path in poster_paths:
        delete_local_poster(rel_path)
    await cache.clear()
    return count

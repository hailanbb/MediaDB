from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
import re
import time
from typing import Any

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.log_archiver import redact_sensitive_text, sanitize_exception_message
from app.core.text_utils import clean_main_title, to_simplified
from app.db.models import ExternalLink, Work
from app.services.gaps import is_work_in_targeted_sample

logger = logging.getLogger("mediadb.mediaflow_metadata")

MAX_LOOKUP_BATCH_SIZE = 50
VALID_LOOKUP_STATUSES = {"hit", "stale", "miss", "conflict", "unavailable"}
FUSED_OR_SUMMARY_KINDS = {"fused_summary", "summary", "tmdb_douban_fused", "local_scan"}
TRUSTED_ORIGIN_SOURCES = {"douban", "neodb", "tmdb", "bangumi", "pt", "mediaflow_binding_cache"}
VALID_MAPPING_MODES = {"off", "observe", "active"}

_MAPPING_STATS: dict[str, Any] = {
    "lookups_total": 0,
    "targets_queried": 0,
    "search_saved_hits": 0,
    "observe_would_save_hits": 0,
    "detail_saved_hits": 0,
    "summary_clue_only": 0,
    "stale_count": 0,
    "miss_count": 0,
    "conflict_count": 0,
    "rejected_cycle_count": 0,
    "rejected_mismatch_count": 0,
    "rejected_lock_count": 0,
    "unavailable_count": 0,
    "last_error": "",
    "last_lookup_at": None,
    "degraded_until_epoch": 0.0,
}


def reset_mediaflow_mapping_stats() -> None:
    for k in list(_MAPPING_STATS.keys()):
        if isinstance(_MAPPING_STATS[k], int):
            _MAPPING_STATS[k] = 0
        elif isinstance(_MAPPING_STATS[k], float):
            _MAPPING_STATS[k] = 0.0
        elif isinstance(_MAPPING_STATS[k], str):
            _MAPPING_STATS[k] = ""
        else:
            _MAPPING_STATS[k] = None


def get_mediaflow_mapping_stats(runtime_cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    mf = (runtime_cfg or {}).get("mediaflow") or {}
    mode = str(mf.get("mapping_mode") or "off").strip().lower()
    if mode not in VALID_MAPPING_MODES:
        mode = "off"
    deg_until = float(_MAPPING_STATS.get("degraded_until_epoch") or 0.0)
    now_ep = time.time()
    return {
        "mode": mode,
        "enabled": bool(mf.get("enabled") and str(mf.get("base_url") or "").strip()),
        "endpoint": str(mf.get("mapping_endpoint") or "/api/open/v1/metadata/cache/lookup").strip(),
        "sample_percent": max(0, min(100, int(mf.get("mapping_sample_percent", 5)))),
        "allow_movie": bool(mf.get("mapping_allow_movie", False)),
        "degraded": deg_until > now_ep,
        "degraded_until": datetime.fromtimestamp(deg_until, tz=timezone.utc).isoformat() if deg_until > now_ep else None,
        "lookups_total": int(_MAPPING_STATS["lookups_total"]),
        "targets_queried": int(_MAPPING_STATS["targets_queried"]),
        "search_saved_hits": int(_MAPPING_STATS["search_saved_hits"]),
        "observe_would_save_hits": int(_MAPPING_STATS["observe_would_save_hits"]),
        "detail_saved_hits": int(_MAPPING_STATS["detail_saved_hits"]),
        "summary_clue_only": int(_MAPPING_STATS["summary_clue_only"]),
        "stale_count": int(_MAPPING_STATS["stale_count"]),
        "miss_count": int(_MAPPING_STATS["miss_count"]),
        "conflict_count": int(_MAPPING_STATS["conflict_count"]),
        "rejected_cycle_count": int(_MAPPING_STATS["rejected_cycle_count"]),
        "rejected_mismatch_count": int(_MAPPING_STATS["rejected_mismatch_count"]),
        "rejected_lock_count": int(_MAPPING_STATS["rejected_lock_count"]),
        "unavailable_count": int(_MAPPING_STATS["unavailable_count"]),
        "last_error": str(_MAPPING_STATS["last_error"] or ""),
        "last_lookup_at": _MAPPING_STATS["last_lookup_at"],
    }


def is_independent_episode_evidence(meta: dict[str, Any] | None) -> bool:
    """
    集数裁决来源独立性守卫（复审 3.2 节）：
    - MediaFlow 融合结果（tmdb_douban_fused / fused_summary）或本地文件扫描不能计作集数裁决第三票；
    - 包含 mediadb 血缘循环引用的外部证据一律拒绝。
    """
    if not isinstance(meta, dict):
        return False
    origin = str(meta.get("origin_source") or "").strip().lower()
    ev_kind = str(meta.get("evidence_kind") or "").strip().lower()
    provided_by = str(meta.get("provided_by") or "").strip().lower()
    lineage = meta.get("lineage") or []
    if isinstance(lineage, (list, tuple, set)):
        if any("mediadb" in str(x).lower() for x in lineage):
            return False
    elif isinstance(lineage, str) and "mediadb" in lineage.lower():
        return False
    if origin in ("tmdb_douban_fused", "local_scan", "mediaflow_fused", ""):
        return False
    if ev_kind in FUSED_OR_SUMMARY_KINDS:
        return False
    if provided_by == "mediaflow" and origin == "douban":
        # MediaFlow 转述的同一豆瓣条目仍只有一份豆瓣证据，不能在已采豆瓣之外重复计作独立第三票
        return False
    return True


def _norm_title_cmp(raw: str | None) -> str:
    if not raw:
        return ""
    s = clean_main_title(str(raw)) or to_simplified(str(raw))
    return re.sub(r"[\W_]+", "", s.lower())


def _parse_aware_iso(raw: Any) -> datetime | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            # 契约规定：无时区时间降低可信度，不视为强时效
            return None
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def validate_mediaflow_mapping_item(
    item: dict[str, Any],
    *,
    expected_media_type: str,
    expected_tmdb_id: int,
    expected_season_number: int = -1,
    work_titles: list[str] | None = None,
    work_year: int | None = None,
    local_douban_id: str | None = None,
    local_locked: bool = False,
    now: datetime | None = None,
) -> dict[str, Any]:
    """
    按复审 3.2 节返回契约严格验证单条 MediaFlow 只读缓存映射记录：
    - 区分 hit / stale / miss / conflict / unavailable；
    - 拦截循环 lineage、影剧错配、季号错配、同名不同年、已过期记录与本地人工锁冲突；
    - 标记 can_save_search（是否可免豆瓣搜索）与 can_clear_full_gap（仅摘要/融合结果严禁清掉完整资料缺口）。
    """
    ref_now = now or datetime.now(timezone.utc)
    if not isinstance(item, dict):
        return {"status": "unavailable", "accepted": False, "reason": "invalid_item"}

    raw_status = str(item.get("status") or "miss").strip().lower()
    if raw_status not in VALID_LOOKUP_STATUSES:
        return {"status": "unavailable", "accepted": False, "reason": "unknown_status"}
    if raw_status in ("miss", "stale", "conflict", "unavailable"):
        return {"status": raw_status, "accepted": False, "reason": f"remote_{raw_status}"}

    # P2-3：冲突线索（source_total_conflict / is_conflict_clue / disputed）严禁当作绑定真值放行
    if (
        item.get("is_conflict_clue") is True
        or bool(item.get("source_total_conflict"))
        or str(item.get("conflict_status") or "").strip().lower() in ("conflict", "disputed")
    ):
        return {"status": "conflict", "accepted": False, "reason": "conflict_clue_rejected", "is_mismatch": True}

    # 1. 循环转载拦截（lineage 含 mediadb 一律拒绝）
    lineage = item.get("lineage") or []
    lineage_vals = [str(x).strip().lower() for x in lineage] if isinstance(lineage, (list, tuple, set)) else [str(lineage).strip().lower()]
    if any("mediadb" in x for x in lineage_vals if x):
        return {"status": "conflict", "accepted": False, "reason": "cycle_lineage_rejected", "is_cycle": True}

    # 2. 严格主键与影剧/季号匹配
    item_mt = str(item.get("media_type") or "").strip().lower()
    if item_mt != str(expected_media_type).strip().lower():
        return {"status": "conflict", "accepted": False, "reason": "media_type_mismatch", "is_mismatch": True}
    try:
        item_tid = int(item.get("tmdb_id"))
    except (TypeError, ValueError):
        return {"status": "conflict", "accepted": False, "reason": "tmdb_id_invalid", "is_mismatch": True}
    if item_tid != int(expected_tmdb_id):
        return {"status": "conflict", "accepted": False, "reason": "tmdb_id_mismatch", "is_mismatch": True}

    item_sn_raw = item.get("season_number", -1)
    try:
        item_sn = int(item_sn_raw) if item_sn_raw is not None else -1
    except (TypeError, ValueError):
        return {"status": "conflict", "accepted": False, "reason": "season_number_invalid", "is_mismatch": True}

    # 严格区分 S00 特别篇与正季、作品级与单季（允许作品级 -1 与 S1 对应剧集首季绑定，严禁 S0 或 S2+ 串绑）
    if expected_media_type == "movie":
        if item_sn not in (-1, 0):
            return {"status": "conflict", "accepted": False, "reason": "movie_season_mismatch", "is_mismatch": True}
    else:
        if expected_season_number == 0 and item_sn != 0:
            return {"status": "conflict", "accepted": False, "reason": "special_season_mismatch", "is_mismatch": True}
        if expected_season_number >= 2 and item_sn != expected_season_number:
            return {"status": "conflict", "accepted": False, "reason": "season_number_mismatch", "is_mismatch": True}
        if expected_season_number in (-1, 1) and item_sn not in (-1, 1):
            return {"status": "conflict", "accepted": False, "reason": "season_number_mismatch", "is_mismatch": True}

    douban_id = str(item.get("douban_id") or "").strip()
    if not douban_id or not douban_id.isdigit():
        return {"status": "miss", "accepted": False, "reason": "missing_valid_douban_id"}

    # 3. 本地人工锁定绝对优先；若已有本地绑定且不一致则报冲突不覆盖
    if local_locked:
        if local_douban_id and str(local_douban_id) != douban_id:
            return {"status": "conflict", "accepted": False, "reason": "manual_lock_conflict", "is_lock_conflict": True}
        return {"status": "conflict", "accepted": False, "reason": "manual_lock_protected", "is_lock_conflict": True}
    if local_douban_id and str(local_douban_id) != douban_id:
        return {"status": "conflict", "accepted": False, "reason": "existing_binding_conflict", "is_mismatch": True}

    # 4. v1.2.12 H8（P0-6）：严格校验布尔真 verified、合法且非未来的带时区采集时间、合法未过期 expires_at、可信原源与非摘要
    if item.get("verified") is not True:
        return {"status": "stale", "accepted": False, "reason": "not_verified"}
    observed_at = _parse_aware_iso(item.get("observed_at"))
    if observed_at is None:
        return {"status": "stale", "accepted": False, "reason": "missing_tz_observed_at"}
    if observed_at > ref_now + timedelta(seconds=60):
        return {"status": "stale", "accepted": False, "reason": "future_observed_at"}
    raw_expires = item.get("expires_at")
    expires_at: datetime | None = None
    if raw_expires not in (None, ""):
        expires_at = _parse_aware_iso(raw_expires)
        if expires_at is None:
            return {"status": "stale", "accepted": False, "reason": "invalid_expires_at"}
        if expires_at <= ref_now:
            return {"status": "stale", "accepted": False, "reason": "expired"}

    origin_source = str(item.get("origin_source") or "").strip().lower()
    if origin_source not in TRUSTED_ORIGIN_SOURCES:
        return {"status": "stale", "accepted": False, "reason": "untrusted_origin_source"}

    # 5. 同名不同年拦截
    item_year_raw = item.get("year") or item.get("release_year")
    item_year: int | None = None
    if item_year_raw is not None:
        ys = str(item_year_raw).strip()
        if ys[:4].isdigit():
            item_year = int(ys[:4])
    if work_year and item_year and abs(int(work_year) - item_year) > 1:
        return {"status": "conflict", "accepted": False, "reason": "year_mismatch", "is_mismatch": True}

    # 若返回标题且本地也有标题，做一次基础防串剧核验（至少允许完全不同译名时依赖 verified+tmdb_id，但若提供明显年份/标题双冲突则拦截）
    item_title = str(item.get("title") or "").strip()
    if item_title and work_titles and item_year is None and work_year is not None:
        norm_it = _norm_title_cmp(item_title)
        norm_refs = [_norm_title_cmp(t) for t in work_titles if t]
        if norm_it and norm_refs and not any(norm_it == r or (len(norm_it) >= 2 and (norm_it in r or r in norm_it)) for r in norm_refs):
            # 无年份且标题完全不交叠：谨慎拒绝自动绑定
            return {"status": "conflict", "accepted": False, "reason": "title_mismatch_without_year", "is_mismatch": True}

    ev_kind = str(item.get("evidence_kind") or "").strip().lower()
    if not ev_kind:
        return {"status": "stale", "accepted": False, "reason": "missing_evidence_kind"}
    is_summary_only = ev_kind in FUSED_OR_SUMMARY_KINDS
    fields_present = [str(f) for f in (item.get("fields_present") or []) if str(f).strip()]
    if is_summary_only:
        # 融合摘要仅记作候选线索，严禁进入自动命中或免搜分支
        return {
            "status": "stale",
            "accepted": False,
            "reason": "summary_only_clue",
            "douban_id": douban_id,
            "season_number": item_sn,
            "origin_source": origin_source,
            "provided_by": str(item.get("provided_by") or "mediaflow"),
            "evidence_kind": ev_kind,
            "observed_at": observed_at.isoformat(),
            "expires_at": expires_at.isoformat() if expires_at else None,
            "can_save_search": False,
            "is_summary_only": True,
            "can_clear_full_gap": False,
            "independent_episode_evidence": False,
        }

    return {
        "status": "hit",
        "accepted": True,
        "douban_id": douban_id,
        "season_number": item_sn,
        "origin_source": origin_source,
        "provided_by": str(item.get("provided_by") or "mediaflow"),
        "evidence_kind": ev_kind,
        "observed_at": observed_at.isoformat(),
        "expires_at": expires_at.isoformat() if expires_at else None,
        "revision": str(item.get("revision") or ""),
        "content_signature": str(item.get("content_signature") or ""),
        "fields_present": fields_present,
        "can_save_search": True,
        "is_summary_only": False,
        # 仅摘要或融合结果只保留 ID 线索，绝不能据此清掉完整资料缺口
        "can_clear_full_gap": False,
        "independent_episode_evidence": is_independent_episode_evidence(item),
    }


async def lookup_mediaflow_douban_binding(
    runtime_cfg: dict[str, Any] | None,
    *,
    media_type: str,
    tmdb_id: int,
    season_number: int = -1,
    work_titles: list[str] | None = None,
    work_year: int | None = None,
    local_douban_id: str | None = None,
    local_locked: bool = False,
) -> dict[str, Any]:
    """
    向同机 MediaFlow 发起只读、未命中零外查的豆瓣绑定查询（复审 3.2 & 5.1 节）：
    - mapping_mode == "off" 时直接返回跳过，零网络请求；
    - mapping_mode == "observe" 时仅只读对照统计命中/冲突率，绝不写回或免抓；
    - mapping_mode == "active" 时结合抽样比例与电影开关，高可信命中返回 douban_id 免去 douban_search；
    - MediaFlow 离线/404/超时立即降级回原调度并短时静默避让，绝不阻断采集或产生双倍请求。
    """
    mf = (runtime_cfg or {}).get("mediaflow") or {}
    mode = str(mf.get("mapping_mode") or "off").strip().lower()
    if mode not in VALID_MAPPING_MODES or mode == "off":
        return {"used": False, "mode": "off", "status": "disabled"}

    base_url = str(mf.get("base_url") or "").strip().rstrip("/")
    if not mf.get("enabled") or not base_url:
        return {"used": False, "mode": mode, "status": "not_configured"}

    allow_movie = bool(mf.get("mapping_allow_movie", False))
    if media_type == "movie" and not allow_movie:
        return {"used": False, "mode": mode, "status": "movie_disabled"}

    sample_pct = max(0, min(100, int(mf.get("mapping_sample_percent", 5))))
    sampled_in = is_work_in_targeted_sample(media_type, int(tmdb_id), sample_pct)
    if mode == "active" and not sampled_in:
        return {"used": False, "mode": mode, "status": "not_sampled", "sampled_in": False}

    now_ep = time.time()
    if float(_MAPPING_STATS.get("degraded_until_epoch") or 0.0) > now_ep:
        _MAPPING_STATS["unavailable_count"] += 1
        return {"used": False, "mode": mode, "status": "unavailable", "reason": "cooldown_degraded"}

    endpoint = str(mf.get("mapping_endpoint") or "/api/open/v1/metadata/cache/lookup").strip()
    if not endpoint.startswith("/"):
        endpoint = "/" + endpoint
    url = f"{base_url}{endpoint}"
    timeout_s = max(1.0, min(15.0, float(mf.get("mapping_timeout_seconds", 5))))
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    api_key = str(mf.get("api_key") or "").strip()
    if api_key:
        headers["X-API-Key"] = api_key
        headers["Authorization"] = f"Bearer {api_key}"

    payload = {
        "read_only": True,
        "no_upstream_fetch": True,
        "fields": ["douban_id", "verified", "binding"],
        "targets": [
            {
                "media_type": media_type,
                "tmdb_id": int(tmdb_id),
                "season_number": int(season_number),
            }
        ],
    }

    _MAPPING_STATS["lookups_total"] += 1
    _MAPPING_STATS["targets_queried"] += 1
    _MAPPING_STATS["last_lookup_at"] = datetime.now(timezone.utc).isoformat()

    try:
        async with httpx.AsyncClient(timeout=timeout_s, trust_env=False) as client:
            resp = await client.post(url, json=payload, headers=headers)
        if resp.status_code == 404:
            # v1.2.14 P2-3：区分已实现接口的目标未命中（TARGET_NOT_FOUND / status=miss / items=[]）与路由未实现 404（如 FastAPI {"detail": "Not Found"}）
            err_body: Any = None
            try:
                err_body = resp.json()
            except Exception:
                err_body = None
            err_code = ""
            if isinstance(err_body, dict):
                err_node = err_body.get("error")
                if isinstance(err_node, dict):
                    err_code = str(err_node.get("code") or "").strip().upper()
            is_target_miss_404 = isinstance(err_body, dict) and (
                err_code in ("TARGET_NOT_FOUND", "ITEM_NOT_FOUND", "CACHE_MISS")
                or str(err_body.get("status") or "").strip().lower() == "miss"
                or isinstance(err_body.get("items"), list)
                or (isinstance(err_body.get("data"), dict) and isinstance(err_body["data"].get("items"), list))
            )
            if is_target_miss_404:
                _MAPPING_STATS["miss_count"] += 1
                return {"used": False, "mode": mode, "status": "miss", "reason": "http_404_miss"}
            _MAPPING_STATS["unavailable_count"] += 1
            _MAPPING_STATS["last_error"] = "HTTP 404 (route_not_implemented)"
            _MAPPING_STATS["degraded_until_epoch"] = time.time() + 120.0
            return {"used": False, "mode": mode, "status": "unavailable", "reason": "route_not_implemented"}
        if resp.status_code >= 400:
            _MAPPING_STATS["unavailable_count"] += 1
            _MAPPING_STATS["last_error"] = f"HTTP {resp.status_code}"
            if resp.status_code >= 500:
                _MAPPING_STATS["degraded_until_epoch"] = time.time() + 120.0
            return {"used": False, "mode": mode, "status": "unavailable", "reason": f"http_{resp.status_code}"}
        body = resp.json()
    except Exception as exc:
        _MAPPING_STATS["unavailable_count"] += 1
        _MAPPING_STATS["last_error"] = sanitize_exception_message(exc, max_len=200)
        _MAPPING_STATS["degraded_until_epoch"] = time.time() + 120.0
        return {"used": False, "mode": mode, "status": "unavailable", "reason": "network_or_timeout"}

    # 兼容标准开放 API 包裹 {data: {items: [...]}} 及旧版顶层 items / 数组，并按请求键精准匹配与多候选唯一性校验
    items: Any = None
    if isinstance(body, dict):
        data_node = body.get("data")
        if isinstance(data_node, dict) and isinstance(data_node.get("items"), list):
            items = data_node.get("items")
        elif isinstance(body.get("items"), list):
            items = body.get("items")
    elif isinstance(body, list):
        items = body
    if items is None:
        _MAPPING_STATS["unavailable_count"] += 1
        _MAPPING_STATS["last_error"] = "invalid_response_contract"
        _MAPPING_STATS["degraded_until_epoch"] = time.time() + 120.0
        return {"used": False, "mode": mode, "status": "unavailable", "reason": "invalid_response_contract"}
    if not items:
        _MAPPING_STATS["miss_count"] += 1
        return {"used": False, "mode": mode, "status": "miss"}

    exp_mt_norm = str(media_type).strip().lower()
    exp_tid_int = int(tmdb_id)
    exp_sn_int = int(season_number)
    target_matched_items: list[dict[str, Any]] = []
    season_compatible_items: list[dict[str, Any]] = []
    for cand in items:
        if not isinstance(cand, dict):
            continue
        c_mt = str(cand.get("media_type") or "").strip().lower()
        try:
            c_tid = int(cand.get("tmdb_id"))
        except (TypeError, ValueError):
            continue
        if c_mt != exp_mt_norm or c_tid != exp_tid_int:
            continue
        target_matched_items.append(cand)
        try:
            c_sn = int(cand.get("season_number", -1)) if cand.get("season_number", -1) is not None else -1
        except (TypeError, ValueError):
            continue
        sn_compat = (
            (c_sn in (-1, 0))
            if exp_mt_norm == "movie"
            else (
                (c_sn == 0)
                if exp_sn_int == 0
                else ((c_sn == exp_sn_int) if exp_sn_int >= 2 else (c_sn in (-1, 1)))
            )
        )
        if sn_compat:
            season_compatible_items.append(cand)

    if not target_matched_items:
        _MAPPING_STATS["miss_count"] += 1
        return {"used": False, "mode": mode, "status": "miss", "reason": "target_not_in_items"}

    distinct_hit_douban_ids = {
        str(c.get("douban_id") or "").strip()
        for c in (season_compatible_items or target_matched_items)
        if str(c.get("douban_id") or "").strip().isdigit()
    }
    if len(season_compatible_items) >= 2 or len(distinct_hit_douban_ids) >= 2:
        _MAPPING_STATS["conflict_count"] += 1
        _MAPPING_STATS["rejected_mismatch_count"] += 1
        return {
            "used": False,
            "mode": mode,
            "status": "conflict",
            "accepted": False,
            "reason": "multiple_candidates_rejected",
            "is_mismatch": True,
        }

    matched_item = season_compatible_items[0] if season_compatible_items else target_matched_items[0]

    validated = validate_mediaflow_mapping_item(
        matched_item,
        expected_media_type=media_type,
        expected_tmdb_id=int(tmdb_id),
        expected_season_number=int(season_number),
        work_titles=work_titles,
        work_year=work_year,
        local_douban_id=local_douban_id,
        local_locked=local_locked,
    )
    st = validated["status"]
    if st == "miss":
        _MAPPING_STATS["miss_count"] += 1
        return {"used": False, "mode": mode, **validated}
    if st == "stale":
        if validated.get("is_summary_only"):
            _MAPPING_STATS["summary_clue_only"] += 1
        _MAPPING_STATS["stale_count"] += 1
        return {"used": False, "mode": mode, **validated}
    if st == "unavailable":
        _MAPPING_STATS["unavailable_count"] += 1
        return {"used": False, "mode": mode, **validated}
    if st == "conflict":
        _MAPPING_STATS["conflict_count"] += 1
        if validated.get("is_cycle"):
            _MAPPING_STATS["rejected_cycle_count"] += 1
        if validated.get("is_mismatch"):
            _MAPPING_STATS["rejected_mismatch_count"] += 1
        if validated.get("is_lock_conflict"):
            _MAPPING_STATS["rejected_lock_count"] += 1
        logger.warning(
            "MediaFlow 映射对照冲突已拦截: target=%s:%d S%d reason=%s",
            media_type,
            int(tmdb_id),
            int(season_number),
            redact_sensitive_text(str(validated.get("reason") or "")),
        )
        return {"used": False, "mode": mode, **validated}

    # 有效 hit（仅非摘要、严格验证通过的记录方可进入自动免搜）
    if not validated.get("accepted") or not validated.get("can_save_search"):
        if validated.get("is_summary_only"):
            _MAPPING_STATS["summary_clue_only"] += 1
        _MAPPING_STATS["stale_count"] += 1
        return {"used": False, "mode": mode, **validated}
    if mode == "observe":
        _MAPPING_STATS["observe_would_save_hits"] += 1
        return {"used": False, "observe_hit": True, "mode": "observe", **validated}

    _MAPPING_STATS["search_saved_hits"] += 1
    return {"used": True, "mode": "active", "sampled_in": sampled_in, **validated}


async def build_douban_search_need_summary(session: AsyncSession, *, sample_limit: int = 200) -> dict[str, Any]:
    """
    脱敏统计当前库内真正缺少豆瓣绑定、需要发起豆瓣搜索的唯一目标（P1 并行覆盖率基线工具，零外部调用）：
    - 分电影 / 电视剧 / 动漫统计缺失豆瓣绑定的作品数；
    - 输出最多 sample_limit 个最小字段目标键 (media_type, tmdb_id, category_group, release_year) 供离线与 MediaFlow 绑定清单比对。
    """
    has_douban_link = (
        select(1)
        .where(
            ExternalLink.work_id == Work.id,
            ExternalLink.source == "douban",
            ExternalLink.season_number.in_((-1, 1)),
            ExternalLink.external_id != "",
        )
        .exists()
    )
    counts_rows = (
        await session.execute(
            select(Work.category_group, func.count(Work.id))
            .where(Work.is_demo.is_(False), ~has_douban_link)
            .group_by(Work.category_group)
        )
    ).all()
    by_category = {str(cat or "tv"): int(cnt or 0) for cat, cnt in counts_rows}
    total_missing = sum(by_category.values())

    recheck_missing = int(
        await session.scalar(
            select(func.count(Work.id)).where(
                Work.is_demo.is_(False),
                Work.needs_recheck.is_(True),
                ~has_douban_link,
            )
        )
        or 0
    )

    lim = max(0, min(1000, int(sample_limit)))
    sample_targets: list[dict[str, Any]] = []
    if lim > 0:
        rows = (
            await session.execute(
                select(Work.media_type, Work.tmdb_id, Work.category_group, Work.release_year, Work.needs_recheck)
                .where(Work.is_demo.is_(False), ~has_douban_link)
                .order_by(Work.needs_recheck.desc(), Work.id.asc())
                .limit(lim)
            )
        ).all()
        sample_targets = [
            {
                "media_type": str(mt),
                "tmdb_id": int(tid),
                "category_group": str(cat or "tv"),
                "release_year": yr,
                "needs_recheck": bool(nr),
            }
            for mt, tid, cat, yr, nr in rows
        ]

    return {
        "total_works_needing_douban_search": total_missing,
        "recheck_works_needing_douban_search": recheck_missing,
        "by_category": by_category,
        "sample_count": len(sample_targets),
        "sample_targets": sample_targets,
    }

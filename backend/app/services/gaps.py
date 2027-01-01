from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app import APP_VERSION
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import redact_sensitive_text
from app.core.text_utils import today_cst
from app.db.init_db import ALLOWED_SOURCES, get_setting_value, set_setting_value
from app.db.models import (
    DailyHealingStats,
    DailyWorkRecovery,
    Season,
    Work,
    WorkRecheckGap,
    WorkStateEvent,
    WorkVerificationFact,
    utcnow,
)
from app.services.fusion import compute_next_check_at
from app.sources.base import is_source_enabled

GAP_STATUS_OPEN = "open"
GAP_STATUS_PAUSED = "paused"
GAP_STATUS_RESOLVED = "resolved"
VERIFICATION_EVIDENCE_VERSION = "v2"
TARGETED_POLICY_VERSION = "v2"
DEFAULT_VERIFICATION_TTL_HOURS = 24


def make_verification_evidence(
    *,
    media_type: str,
    tmdb_id: int,
    source: str,
    resource_kind: str,
    season_number: int = -1,
    fields: list[str] | tuple[str, ...] | set[str] | None = None,
    bound_external_id: str = "",
    evidence_version: str = VERIFICATION_EVIDENCE_VERSION,
    outcome: str = "verified",
    valid_until: datetime | str | None = None,
    required_fields_complete: bool = True,
) -> dict[str, Any]:
    """
    构造统一验证证据记录（v1.2.14 P0-1）：
    - 严格分离计划、尝试、持有旧值(held_old)、验证成功(verified)、明确无匹配(no_match_confirmed)、延后(deferred)与错误(error)；
    - -1 仅代表作品级，S00/S01/S02 独立成项，禁止从未记录失败反推成功。
    """
    sn_val = int(season_number) if isinstance(season_number, int) and not isinstance(season_number, bool) else -1
    if sn_val < -1:
        sn_val = -1
    vu_iso: str | None = None
    if isinstance(valid_until, datetime):
        vu_u = valid_until.replace(tzinfo=timezone.utc) if valid_until.tzinfo is None else valid_until.astimezone(timezone.utc)
        vu_iso = vu_u.isoformat()
    elif isinstance(valid_until, str) and valid_until.strip():
        vu_iso = valid_until.strip()
    clean_fields = sorted({str(f).strip().lower() for f in (fields or []) if str(f).strip()})
    return {
        "media_type": str(media_type or "tv").strip().lower(),
        "tmdb_id": int(tmdb_id),
        "source": str(source or "").strip().lower(),
        "resource_kind": str(resource_kind or "work_meta").strip().lower(),
        "season_number": sn_val,
        "fields": clean_fields,
        "partial_fields": not bool(required_fields_complete),
        "bound_external_id": str(bound_external_id or "").strip(),
        "evidence_version": str(evidence_version or VERIFICATION_EVIDENCE_VERSION),
        "outcome": str(outcome or "unverified").strip().lower(),
        "valid_until": vu_iso,
    }


def is_work_in_targeted_sample(media_type: str, tmdb_id: int, sample_percent: int) -> bool:
    """
    调度器与 Worker 共用的确定性作品分桶纯函数（P0-1 统一口径）：
    - sample_percent <= 0 时全不命中；
    - sample_percent >= 100 时全命中；
    - 5% -> 20% -> 100% 严格单调嵌套。
    """
    pct = max(0, min(100, int(sample_percent)))
    if pct <= 0:
        return False
    if pct >= 100:
        return True
    digest = hashlib.blake2b(f"{media_type}:{int(tmdb_id)}".encode("utf-8"), digest_size=4).digest()
    bucket = int.from_bytes(digest, "big") % 100
    return bucket < pct


def resolve_targeted_ingest_decision(
    *,
    media_type: str,
    tmdb_id: int,
    sched_cfg: dict[str, Any] | None,
    target_scope: dict[str, Any] | None,
    sources_filter: list[str] | None,
    force_all_seasons: bool,
    is_first_ingest: bool,
    is_work_airing: bool,
    open_gaps: list[dict[str, Any]],
    reusable_verified_sources: set[str],
    has_tmdb_work_snap: bool,
    has_lock_conflict: bool = False,
    has_verified_identity: bool = True,
) -> dict[str, Any]:
    """
    调度器与 Worker 共用的定向采集统一决策纯函数（P0-1）：
    - 严格区分 force_full / user_explicit / auto_patrol / legacy_unknown；
    - 自动巡检任务仅当实时模式为 active 且命中固定作品分桶时才缩减范围（active+0% 必缩减 0 部）；
    - 回切 observe 时自动重审队列中的陈旧 auto_patrol 窄范围任务；
    - 用户显式窄范围与历史未知来源旧任务绝不因回退被擅自扩成全量。
    """
    cfg = sched_cfg or {}
    targeted_mode = str(cfg.get("targeted_ingest_mode") or "observe").strip().lower()
    if cfg.get("tmdb_history_season_mode", "inherit") != "inherit" or targeted_mode not in ("observe", "active"):
        targeted_mode = "observe"
    sample_percent = max(0, min(100, int(cfg.get("targeted_ingest_sample_percent", 100))))
    sampled_in = is_work_in_targeted_sample(media_type, int(tmdb_id), sample_percent)
    effective_targeted_mode = "active" if (targeted_mode == "active" and sampled_in) else "observe"

    scope_dict = target_scope if isinstance(target_scope, dict) else {}
    raw_mode = str(scope_dict.get("mode") or "full").strip().lower()
    raw_trigger = str(scope_dict.get("trigger") or "").strip().lower()
    raw_origin = str(scope_dict.get("plan_origin") or "").strip().lower()
    has_scope_sources = raw_mode == "targeted" and bool(scope_dict.get("sources"))

    if force_all_seasons or is_first_ingest:
        plan_origin = "force_full"
    elif sources_filter is not None:
        plan_origin = "user_explicit"
    elif raw_origin in ("auto_patrol", "user_explicit", "force_full", "legacy_unknown"):
        plan_origin = raw_origin
    elif raw_trigger.startswith("patrol_"):
        plan_origin = "auto_patrol"
    elif has_scope_sources:
        # 无明确 trigger 且无 plan_origin 的历史定向任务，单列为 legacy_unknown 并保留其原授权窄范围
        plan_origin = "legacy_unknown"
    else:
        plan_origin = "user_explicit"

    # 解析精确 (source, resource_kind, season_number) 元组（非法布尔/负季号拒绝转通配 -1）
    raw_scope_targets: list[tuple[str, str, int]] = []
    if has_scope_sources and isinstance(scope_dict.get("targets"), list):
        for t_obj in scope_dict["targets"]:
            if isinstance(t_obj, dict) and t_obj.get("source"):
                t_s = str(t_obj["source"]).strip().lower()
                t_rk = str(t_obj.get("resource_kind") or "work_meta").strip().lower()
                if "season_number" in t_obj:
                    t_sn_raw = t_obj.get("season_number")
                    if isinstance(t_sn_raw, bool) or not isinstance(t_sn_raw, int) or int(t_sn_raw) < -1:
                        continue
                    t_sn = int(t_sn_raw)
                else:
                    t_sn = -1
                raw_scope_targets.append((t_s, t_rk, t_sn))

    has_dispute_or_special_gap = any(
        g.get("resource_kind") == "episode_dispute" or int(g.get("season_number", -1)) == 0
        for g in open_gaps
    )

    # 自动巡检任务需在实时配置下通过抽样门槛且无锁冲突、无特殊/争议季、身份可验才可激活定向范围（P2-1）
    auto_patrol_narrow_allowed = (
        plan_origin == "auto_patrol"
        and effective_targeted_mode == "active"
        and not force_all_seasons
        and not is_first_ingest
        and not is_work_airing
        and not has_lock_conflict
        and has_verified_identity
        and not has_dispute_or_special_gap
    )
    stale_auto_scope_reverted = bool(
        plan_origin == "auto_patrol" and has_scope_sources and not auto_patrol_narrow_allowed
    )

    explicit_targeted_scope = False
    if sources_filter is None and has_scope_sources:
        if plan_origin in ("user_explicit", "legacy_unknown"):
            explicit_targeted_scope = True
        elif plan_origin == "auto_patrol" and auto_patrol_narrow_allowed:
            explicit_targeted_scope = True

    scope_targets = raw_scope_targets if explicit_targeted_scope else []
    explicit_seasons_scope = (
        {int(x) for x in (scope_dict.get("seasons") or []) if isinstance(x, int) and not isinstance(x, bool)}
        if explicit_targeted_scope
        else set()
    )
    explicit_rkinds_scope = (
        {str(x).strip().lower() for x in (scope_dict.get("resource_kinds") or []) if str(x).strip()}
        if explicit_targeted_scope
        else set()
    )

    non_tmdb_only_gaps = (
        bool(open_gaps)
        and all(g.get("source") in ("douban", "neodb", "bangumi") for g in open_gaps)
        and not is_work_airing
        and has_tmdb_work_snap
    )
    would_skip_sources: list[str] = []
    if not force_all_seasons and not is_first_ingest and not is_work_airing:
        if non_tmdb_only_gaps:
            gap_sources = {str(g.get("source") or "") for g in open_gaps}
            for cand_src in ("tmdb", "neodb", "bangumi", "douban"):
                if cand_src not in gap_sources:
                    would_skip_sources.append(cand_src)
        elif open_gaps and reusable_verified_sources:
            for cand_src in ("tmdb", "neodb", "bangumi", "douban"):
                if cand_src in reusable_verified_sources:
                    would_skip_sources.append(cand_src)

    all_four = {"tmdb", "neodb", "bangumi", "douban"}
    if sources_filter is not None:
        allowed = {str(s).strip().lower() for s in sources_filter if str(s).strip()}
    elif explicit_targeted_scope:
        allowed = {str(s).strip().lower() for s in (scope_dict.get("sources") or []) if str(s).strip()}
    elif auto_patrol_narrow_allowed:
        # v1.2.12 H6（原 P0-2）：自动缩小范围严格限定在获准的 auto_patrol；人工全量(user_explicit)与强制全量(force_full)保持原意
        if non_tmdb_only_gaps:
            allowed = {str(g.get("source") or "") for g in open_gaps if g.get("source") in all_four}
        elif open_gaps and reusable_verified_sources:
            allowed = all_four - set(reusable_verified_sources)
        else:
            allowed = set(all_four)
        if not allowed:
            allowed = set(all_four)
    else:
        allowed = set(all_four)

    return {
        "targeted_mode": targeted_mode,
        "effective_targeted_mode": effective_targeted_mode,
        "sample_percent": sample_percent,
        "sampled_in": sampled_in,
        "policy_version": TARGETED_POLICY_VERSION,
        "plan_origin": plan_origin,
        "stale_auto_scope_reverted": stale_auto_scope_reverted,
        "explicit_targeted_scope": explicit_targeted_scope,
        "scope_targets": scope_targets,
        "explicit_seasons_scope": explicit_seasons_scope,
        "explicit_rkinds_scope": explicit_rkinds_scope,
        "would_skip_sources": would_skip_sources,
        "allowed_sources": allowed,
    }


DOUBAN_SUBRESOURCE_FIELD_TO_OP: dict[str, str] = {
    "celebrities": "douban_sub_celebrities",
    "desc_html": "douban_sub_desc_html",
    "desc": "douban_sub_desc_html",
    "rating": "douban_sub_rating",
}

MAPPING_BACKOFF_DAYS: tuple[int, ...] = (1, 3, 7, 14)


def extract_douban_subresource_fields(gap: Any) -> list[str]:
    """从缺口 evidence_json 或历史 last_error 中解析豆瓣实际缺失的子资源字段名列表"""
    ev = gap.get("evidence_json") if isinstance(gap, dict) else getattr(gap, "evidence_json", None)
    last_err = gap.get("last_error") if isinstance(gap, dict) else getattr(gap, "last_error", "")
    raw_items: list[str] = []
    if isinstance(ev, dict) and isinstance(ev.get("missing_fields"), list):
        raw_items.extend(str(x) for x in ev["missing_fields"] if str(x).strip())
    if not raw_items and last_err:
        raw_items.extend(part.strip() for part in str(last_err).split(",") if part.strip())
    fields: list[str] = []
    for item in raw_items:
        tok = item.strip()
        if tok.startswith("S") and ":" in tok and tok[1 : tok.index(":")].isdigit():
            tok = tok.split(":", 1)[1]
        field_key = tok.split(":", 1)[0].strip().lower()
        if field_key == "desc":
            field_key = "desc_html"
        if field_key in ("celebrities", "desc_html", "rating") and field_key not in fields:
            fields.append(field_key)
    return fields


def extract_douban_subresource_ops(gap: Any) -> list[str]:
    """v1.2.12 H5：将豆瓣子资源缺口解析为实际需要执行的操作集合，不再一律映射成 celebrities"""
    fields = extract_douban_subresource_fields(gap)
    if not fields:
        return ["douban_sub_celebrities", "douban_sub_desc_html", "douban_sub_rating"]
    ops: list[str] = []
    for f in fields:
        op = DOUBAN_SUBRESOURCE_FIELD_TO_OP.get(f)
        if op and op not in ops:
            ops.append(op)
    return ops or ["douban_sub_celebrities", "douban_sub_desc_html", "douban_sub_rating"]


def compute_mapping_candidate_signature(
    *,
    title: str,
    original_title: str,
    release_year: int | None,
    candidates: list[dict[str, Any]],
    source: str,
) -> tuple[str, str, list[str]]:
    """v1.2.12 H10：生成低置信映射候选稳定签名（标题+年份+候选ID集），用于无变化时逐级延后搜索"""
    title_year_sig = hashlib.sha256(
        f"{title or ''}|{original_title or ''}|{release_year or ''}".encode("utf-8")
    ).hexdigest()[:24]
    cand_ids: list[str] = []
    for c in candidates or []:
        if not isinstance(c, dict):
            continue
        cid = str(c.get("douban_id") or c.get("uuid") or c.get("id") or c.get("url") or "").strip()
        if cid and cid not in cand_ids:
            cand_ids.append(cid)
    cand_ids.sort()
    sig_raw = json.dumps(
        {"source": str(source or ""), "ty": title_year_sig, "ids": cand_ids[:20]},
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(sig_raw.encode("utf-8")).hexdigest()[:24], title_year_sig, cand_ids[:20]


def _has_gap_season_binding(
    source: str,
    season_number: int,
    bound_work_sources: set[str],
    season_bound: set[tuple[int, str]],
) -> bool:
    """
    严格按季判断外部绑定（v1.2.14 P0-4）：
    - 作品级 (-1) 与首季 (1) 可共享作品级或 S1 绑定；
    - S00 与 S2+ 必须拥有该季独立绑定 (season_number, source)，绝不把已绑 S1 误判为 S2 已绑。
    """
    if season_number >= 2 or season_number == 0:
        return (season_number, source) in season_bound
    if season_number == 1:
        return ((1, source) in season_bound) or (source in bound_work_sources)
    return (source in bound_work_sources) or ((1, source) in season_bound)


def _required_ops_for_gap(gap: Any, *, source: str, resource_kind: str, has_binding: bool) -> list[str]:
    if source == "douban":
        if resource_kind == "subresources":
            return extract_douban_subresource_ops(gap)
        return ["douban_subject"] if has_binding else ["douban_search"]
    if source == "neodb":
        return ["neodb_fetch_uuid" if has_binding else "neodb_fetch_external"]
    if source == "bangumi":
        if resource_kind == "subresources":
            return ["bangumi_characters", "bangumi_persons"]
        return ["bangumi_subject"] if has_binding else ["bangumi_search"]
    if source == "tmdb":
        return ["tmdb_season"] if resource_kind == "season" else ["tmdb_detail"]
    return []


def evaluate_work_gap_readiness(
    open_gaps: list[Any],
    *,
    bound_work_sources: set[str],
    bound_season_sources: set[tuple[int, str]] | None = None,
    cooling_sources: set[str],
    op_cooling_map: dict[tuple[str, str], bool] | None = None,
    search_ramp_throttled: bool = False,
    current_title_year_sig: str = "",
    now: datetime,
) -> tuple[list[Any], list[Any], dict[str, int]]:
    """
    调度器与 Worker 共用的“本轮可执行判断”纯函数（4.2 节 + v1.2.12 H5/H10 + v1.2.13 T2 + v1.2.14 P0-4）：
    - 严格按季识别绑定（S1 已绑但 S2 未绑时，S2 缺口走搜索/缺绑分支，绝不误借 S1 绑定）；
    - H10/T2 联动：mapping 低置信退避缺口若作品标题/年份已变更或已绑定对应季外部链接，立即解除 next_allowed_at 退避；
    - 豆瓣/Bangumi 子资源支持按可用并行操作子集派发，仅当全部所需操作均冷却时才拦截。
    """
    op_cool = dict(op_cooling_map or {})
    if search_ramp_throttled:
        op_cool[("douban", "douban_search")] = True
    season_bound = bound_season_sources or set()
    runnable: list[Any] = []
    blocked: list[Any] = []
    reasons: dict[str, int] = {}

    for g in open_gaps:
        src = str(g["source"] if isinstance(g, dict) else g.source)
        rk = str(g["resource_kind"] if isinstance(g, dict) else g.resource_kind)
        sn = int(g["season_number"] if isinstance(g, dict) else g.season_number)
        na = g.get("next_allowed_at") if isinstance(g, dict) else g.next_allowed_at
        ev = (g.get("evidence_json") if isinstance(g, dict) else getattr(g, "evidence_json", None)) or {}

        if src in cooling_sources:
            blocked.append(g)
            reasons[f"source_cooling:{src}"] = reasons.get(f"source_cooling:{src}", 0) + 1
            continue

        has_binding = _has_gap_season_binding(src, sn, bound_work_sources, season_bound)
        mapping_backoff_broken = False
        if rk == "mapping":
            if has_binding:
                mapping_backoff_broken = True
            elif current_title_year_sig and isinstance(ev, dict) and ev.get("title_year_sig") and ev.get("title_year_sig") != current_title_year_sig:
                mapping_backoff_broken = True

        if na is not None and not mapping_backoff_broken:
            na_utc = na.replace(tzinfo=timezone.utc) if na.tzinfo is None else na.astimezone(timezone.utc)
            if na_utc > now:
                blocked.append(g)
                reasons[f"next_allowed:{src}"] = reasons.get(f"next_allowed:{src}", 0) + 1
                continue

        req_ops = _required_ops_for_gap(g, source=src, resource_kind=rk, has_binding=has_binding)
        if req_ops:
            cooled_ops = [op for op in req_ops if op_cool.get((src, op))]
            if len(cooled_ops) == len(req_ops):
                blocked.append(g)
                for cop in cooled_ops:
                    reasons[f"op_cooling:{src}:{cop}"] = reasons.get(f"op_cooling:{src}:{cop}", 0) + 1
                continue
            if cooled_ops:
                for cop in cooled_ops:
                    reasons[f"partial_op_cooling:{src}:{cop}"] = reasons.get(f"partial_op_cooling:{src}:{cop}", 0) + 1

        runnable.append(g)

    return runnable, blocked, reasons


def plan_work_gap_schedule(
    open_gaps: list[Any],
    *,
    tmdb_id: int,
    bound_work_sources: set[str],
    bound_season_sources: set[tuple[int, str]] | None = None,
    cooling_sources: set[str] | None = None,
    source_cooldown_untils: dict[str, datetime] | None = None,
    op_cooling_map: dict[tuple[str, str], bool] | None = None,
    op_cooldown_untils: dict[tuple[str, str], datetime] | None = None,
    search_ramp_throttled: bool = False,
    search_ramp_until: datetime | None = None,
    current_title_year_sig: str = "",
    now: datetime,
    post_ingest_recheck_hours: int | None = None,
    is_airing_or_returning: bool = False,
    recheck_stagger_max_minutes: int = 60,
    protection_defer_max_minutes: int = 120,
    evaluated_gap_keys: set[tuple[str, str, int]] | None = None,
    preserve_unevaluated_due: bool = True,
) -> dict[str, Any]:
    """
    调度器、入队前停放、领取后检查与采集后排期四路共用的统一计划函数（v1.2.14 P0-4）：
    - 以单个缺口与必要操作为单位：取 max(自身计划, next_allowed_at, 源级保护含错峰, 操作冷却含错峰)；
    - 多个独立缺口之间取最早时刻 min(gap_ready_at)，绝不把豆瓣 7 天映射退避或 30 分钟保护强加给 20 分钟后可查的 NeoDB；
    - 采集后排期对本轮未运行的独立事项保留其既有未来 next_allowed_at，不从当前时刻重算完整周期。
    """
    ref_now = now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now.astimezone(timezone.utc)
    cool_srcs = set(cooling_sources or set())
    op_cool = dict(op_cooling_map or {})
    if search_ramp_throttled:
        op_cool[("douban", "douban_search")] = True
    season_bound = bound_season_sources or set()

    runnable_gaps, blocked_gaps, reasons = evaluate_work_gap_readiness(
        open_gaps,
        bound_work_sources=bound_work_sources,
        bound_season_sources=season_bound,
        cooling_sources=cool_srcs,
        op_cooling_map=op_cool,
        search_ramp_throttled=search_ramp_throttled,
        current_title_year_sig=current_title_year_sig,
        now=ref_now,
    )

    max_stagger_min = max(15, min(120, int(recheck_stagger_max_minutes or 60)))
    h_stagger = int.from_bytes(hashlib.blake2b(f"stagger:{int(tmdb_id or 0)}".encode("utf-8"), digest_size=2).digest(), "big")
    bucket_count = max(1, max_stagger_min // 5)
    recheck_stagger = timedelta(minutes=(h_stagger % bucket_count) * 5 + (int(tmdb_id or 0) % 5))
    short_stagger = timedelta(minutes=(int(tmdb_id or 0) * 7) % 15)

    per_gap_next_at: dict[tuple[str, str, int], datetime] = {}
    protection_caused_next_at: dict[tuple[str, str, int], datetime] = {}
    mapping_backoff_sources: set[str] = set()

    for g in open_gaps:
        src = str(g["source"] if isinstance(g, dict) else g.source)
        rk = str(g["resource_kind"] if isinstance(g, dict) else g.resource_kind)
        sn = int(g["season_number"] if isinstance(g, dict) else g.season_number)
        na = g.get("next_allowed_at") if isinstance(g, dict) else g.next_allowed_at
        ev = (g.get("evidence_json") if isinstance(g, dict) else getattr(g, "evidence_json", None)) or {}
        g_key = (src, rk, sn)

        has_binding = _has_gap_season_binding(src, sn, bound_work_sources, season_bound)
        mapping_backoff_broken = False
        if rk == "mapping":
            if has_binding:
                mapping_backoff_broken = True
            elif current_title_year_sig and isinstance(ev, dict) and ev.get("title_year_sig") and ev.get("title_year_sig") != current_title_year_sig:
                mapping_backoff_broken = True

        eff_na: datetime | None = None
        if na is not None and not mapping_backoff_broken:
            na_u = na.replace(tzinfo=timezone.utc) if na.tzinfo is None else na.astimezone(timezone.utc)
            if na_u > ref_now:
                eff_na = na_u
                if rk == "mapping" and src:
                    mapping_backoff_sources.add(src)

        cands: list[datetime] = []
        prot_cands: list[datetime] = []

        if post_ingest_recheck_hours is not None:
            was_evaluated = (evaluated_gap_keys is None) or (g_key in evaluated_gap_keys)
            if not was_evaluated:
                # v1.2.15 P0-D + v1.2.16 P0-2：
                # - 显式定向模式（preserve_unevaluated_due=True）下未执行的独立已到期项保留原到期 ref_now；
                # - 全量模式（preserve_unevaluated_due=False）下兜底最小重试下界（>= 15 分钟 + 错峰），严防未触达附属缺口触发 5 分钟热循环。
                if eff_na is not None:
                    cands.append(eff_na)
                elif preserve_unevaluated_due:
                    cands.append(ref_now)
                else:
                    cands.append(ref_now + timedelta(minutes=15) + short_stagger)
            else:
                recheck_h = max(1, int(post_ingest_recheck_hours))
                if rk == "accepted_pending":
                    base_plan = ref_now + timedelta(minutes=20)
                    stagger_td = short_stagger
                    if eff_na is not None:
                        base_plan = max(ref_now + timedelta(minutes=10), eff_na)
                else:
                    base_plan = ref_now + timedelta(hours=recheck_h)
                    stagger_td = short_stagger if is_airing_or_returning else recheck_stagger
                    if eff_na is not None:
                        base_plan = max(base_plan, eff_na)
                cands.append(base_plan + stagger_td)
        elif eff_na is not None:
            cands.append(eff_na)

        if src in cool_srcs:
            src_cd_base = (source_cooldown_untils or {}).get(src) or (
                rate_circuit_manager.get_source_cooldown_until(src) if src in ALLOWED_SOURCES else None
            )
            src_prot_dt = compute_protection_defer_until(
                int(tmdb_id or 0) + (max(0, sn) * 100 if sn >= 1 else 0),
                src,
                base_until=src_cd_base,
                now=ref_now,
                max_spread_minutes=protection_defer_max_minutes,
            )
            cands.append(src_prot_dt)
            prot_cands.append(src_prot_dt)

        req_ops = _required_ops_for_gap(g, source=src, resource_kind=rk, has_binding=has_binding)
        if req_ops:
            cooled_ops = [op for op in req_ops if op_cool.get((src, op))]
            if len(cooled_ops) == len(req_ops):
                op_dts: list[datetime] = []
                for cop in cooled_ops:
                    op_base = (op_cooldown_untils or {}).get((src, cop))
                    if op_base is None and (src, cop) == ("douban", "douban_search") and search_ramp_until is not None:
                        op_base = search_ramp_until
                    if op_base is None and src in ALLOWED_SOURCES:
                        op_base = rate_circuit_manager.get_source_cooldown_until(src, operation=cop)
                    op_prot_dt = compute_protection_defer_until(
                        int(tmdb_id or 0),
                        src,
                        base_until=op_base,
                        now=ref_now,
                        max_spread_minutes=min(30, max(15, protection_defer_max_minutes)),
                    )
                    op_dts.append(op_prot_dt)
                if op_dts:
                    # v1.2.15 P0-D：subresources 的多个独立可选字段操作可各自独立先跑，取最早可运行时间 min(op_dts)；
                    # 仅非 subresources 的联合必要前置操作取 max(op_dts)
                    eff_op_dt = min(op_dts) if rk == "subresources" else max(op_dts)
                    cands.append(eff_op_dt)
                    prot_cands.append(eff_op_dt)

        gap_ready = max(cands) if cands else ref_now
        per_gap_next_at[g_key] = gap_ready
        if prot_cands:
            protection_caused_next_at[g_key] = max(prot_cands)

    if post_ingest_recheck_hours is None and runnable_gaps:
        earliest_dt: datetime | None = ref_now
    elif per_gap_next_at:
        earliest_dt = min(per_gap_next_at.values())
    else:
        earliest_dt = None

    return {
        "has_runnable": bool(runnable_gaps),
        "runnable_gaps": runnable_gaps,
        "blocked_gaps": blocked_gaps,
        "reasons": reasons,
        "per_gap_next_at": per_gap_next_at,
        "protection_caused_next_at": protection_caused_next_at,
        "mapping_backoff_sources": mapping_backoff_sources,
        "earliest_next_at": earliest_dt,
    }


def compute_protection_defer_until(
    tmdb_id: int,
    source: str,
    *,
    base_until: datetime | None,
    now: datetime,
    max_spread_minutes: int = 120,
    estimated_backlog: int = 0,
) -> datetime:
    """
    v1.2.12 H9：保护类异常延后的 next_allowed_at 确定性打散：
    - 避免冷却结束瞬间上千部同时到期涌回豆瓣触发二次 403；
    - 在冷却截止时刻之后，按作品稳定哈希分布偏移，窗口上限可配置（默认 120 分钟）。
    """
    ref_now = now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now.astimezone(timezone.utc)
    if base_until is not None:
        base_dt = base_until.replace(tzinfo=timezone.utc) if base_until.tzinfo is None else base_until.astimezone(timezone.utc)
    else:
        src_cd = rate_circuit_manager.get_source_cooldown_until(source) if source in ALLOWED_SOURCES else None
        base_dt = src_cd if src_cd is not None else (ref_now + timedelta(minutes=10))
    floor_base = max(base_dt, ref_now + timedelta(minutes=1))

    cap_min = max(15, min(360, int(max_spread_minutes or 120)))
    pol = rate_circuit_manager._policies.get(source)
    rps = float(pol.rate_per_sec) if (pol is not None and pol.rate_per_sec > 0) else 1.0
    if estimated_backlog > 0:
        est_min = int((estimated_backlog / max(rps, 0.1)) / 60.0)
        spread_min = max(15, min(cap_min, est_min))
    elif source == "douban" or rps <= 0.5:
        spread_min = cap_min
    elif source == "neodb" or rps <= 3.5:
        spread_min = min(cap_min, 30)
    else:
        spread_min = min(cap_min, 15)

    h_bytes = hashlib.blake2b(f"prot_defer:{source}:{int(tmdb_id)}".encode("utf-8"), digest_size=4).digest()
    h_val = int.from_bytes(h_bytes[:2], "big")
    sec_jitter = int.from_bytes(h_bytes[2:], "big") % 60
    stagger_min = (h_val % max(1, spread_min)) + 1
    return floor_base + timedelta(minutes=stagger_min, seconds=sec_jitter)


def compute_cooling_defer_until(
    tmdb_id: int,
    defer_sources: set[str],
    *,
    now: datetime,
    cooldown_candidates: list[datetime] | None = None,
) -> datetime:
    """
    冷却延后按数据源令牌速率与 5 分钟预算桶平滑分批恢复（4.2 节）：
    - 取代 1–15 分钟固定错峰（避免 450 次冷却延后集中砸向 0.2 req/s 的豆瓣恢复窗口）；
    - 按最慢受限源速率动态扩展错峰跨度（豆瓣 45m / NeoDB 20m / 其他 15m），并保留 5 分钟分桶节奏。
    """
    cands: list[datetime] = []
    for dt in (cooldown_candidates or []):
        cands.append(dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc))
    if not cands:
        for ds in defer_sources:
            cd = rate_circuit_manager.get_source_cooldown_until(ds)
            if cd is not None:
                cands.append(cd.replace(tzinfo=timezone.utc) if cd.tzinfo is None else cd.astimezone(timezone.utc))
    base_defer = max(cands) if cands else (now + timedelta(minutes=10))
    floor_base = max(base_defer, now + timedelta(minutes=1))

    # 按最慢受限源的令牌速率计算摊平错峰窗口
    min_rps = 30.0
    for ds in defer_sources:
        pol = rate_circuit_manager._policies.get(ds)
        if pol is not None and pol.rate_per_sec > 0:
            min_rps = min(min_rps, float(pol.rate_per_sec))
    if "douban" in defer_sources or min_rps <= 0.5:
        spread_minutes = 45
    elif "neodb" in defer_sources or min_rps <= 3.5:
        spread_minutes = 20
    else:
        spread_minutes = 15

    # 确定性哈希分桶（避免顺序 ID 扎堆）
    h_val = int.from_bytes(hashlib.blake2b(f"defer:{int(tmdb_id)}".encode("utf-8"), digest_size=2).digest(), "big")
    stagger_min = (h_val % spread_minutes) + 1
    return floor_base + timedelta(minutes=stagger_min)


def compute_work_verification_sig(
    work: Work,
    *,
    bound_external_ids: dict[str, str] | None = None,
) -> str:
    payload = {
        "title": str(work.title or "").strip(),
        "original_title": str(work.original_title or "").strip(),
        "release_year": work.release_year,
        "seasons_present": sorted(int(x) for x in (work.seasons_present or []) if isinstance(x, int)),
        "ext": {str(k): str(v) for k, v in sorted((bound_external_ids or {}).items()) if v},
    }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


async def upsert_verification_fact(
    session: AsyncSession,
    *,
    work_id: int,
    source: str,
    resource_kind: str = "work_meta",
    season_number: int = -1,
    outcome: str,
    bound_external_id: str = "",
    content_sig: str = "",
    last_verified_at: datetime | None = None,
    valid_until: datetime | None = None,
    next_allowed_at: datetime | None = None,
    detail: str = "",
    now: datetime | None = None,
) -> WorkVerificationFact:
    ts = now or utcnow()
    src = str(source or "unknown")[:24]
    rk = str(resource_kind or "work_meta")[:32]
    sn = int(season_number)
    safe_detail = redact_sensitive_text(detail or "")[:300]

    row = await session.scalar(
        select(WorkVerificationFact).where(
            WorkVerificationFact.work_id == work_id,
            WorkVerificationFact.source == src,
            WorkVerificationFact.resource_kind == rk,
            WorkVerificationFact.season_number == sn,
        )
    )
    if row is None:
        row = WorkVerificationFact(
            work_id=work_id,
            source=src,
            resource_kind=rk,
            season_number=sn,
            outcome=str(outcome)[:32],
            evidence_version=VERIFICATION_EVIDENCE_VERSION,
            bound_external_id=str(bound_external_id or "")[:96],
            content_sig=str(content_sig or "")[:64],
            last_verified_at=last_verified_at,
            valid_until=valid_until,
            next_allowed_at=next_allowed_at,
            detail=safe_detail,
            updated_at=ts,
        )
        session.add(row)
        await session.flush()
        return row

    row.outcome = str(outcome)[:32]
    row.evidence_version = VERIFICATION_EVIDENCE_VERSION
    if bound_external_id:
        row.bound_external_id = str(bound_external_id)[:96]
    elif outcome == "no_match_confirmed":
        row.bound_external_id = ""
    if content_sig:
        row.content_sig = str(content_sig)[:64]
    if last_verified_at is not None:
        row.last_verified_at = last_verified_at
    row.valid_until = valid_until
    row.next_allowed_at = next_allowed_at
    row.detail = safe_detail
    row.updated_at = ts
    return row


async def invalidate_stale_verification_facts(
    session: AsyncSession,
    *,
    work: Work,
    bound_external_ids: dict[str, str] | None = None,
    bound_season_external_ids: dict[tuple[int, str], str] | None = None,
    now: datetime | None = None,
) -> list[tuple[str, str, int]]:
    """
    外部绑定 ID、解绑、季映射或关键内容变更时，仅精确失效受影响范围的跨轮验证事实（D1 + v1.2.14 P0-1/P0-2）：
    - 某来源绑定外部 ID 发生变化或被删除解绑 -> 仅失效该来源/该季事实，原值绝不移植到新 ID；
    - 此前为 no_match_confirmed 但作品片名/年份签名变化或新增绑定 -> 仅失效该 no_match 事实允许重搜；
    - 季列表移除或单季绑定变化 -> 仅失效对应季事实。
    """
    ts = now or utcnow()
    ext_map = {str(k): str(v) for k, v in (bound_external_ids or {}).items() if v}
    ext_map.setdefault("tmdb", str(work.tmdb_id))
    season_ext_map = {
        (int(k[0]), str(k[1])): str(v)
        for k, v in (bound_season_external_ids or {}).items()
        if isinstance(k, tuple) and len(k) == 2 and v
    }
    title_year_sig = hashlib.sha256(
        f"{work.title or ''}|{work.original_title or ''}|{work.release_year or ''}".encode("utf-8")
    ).hexdigest()[:24]
    seasons_set = {int(x) for x in (work.seasons_present or []) if isinstance(x, int)}

    facts = list(
        (await session.scalars(select(WorkVerificationFact).where(WorkVerificationFact.work_id == work.id))).all()
    )
    invalidated: list[tuple[str, str, int]] = []
    for f in facts:
        if f.outcome == "double_404_backoff":
            current_id = (ext_map.get("douban") or season_ext_map.get((1, "douban"))) if f.season_number == -1 else season_ext_map.get((f.season_number, "douban"))
            if current_id != f.bound_external_id or f.content_sig != title_year_sig:
                f.outcome = "unverified"
                f.valid_until = f.next_allowed_at = None
                f.updated_at = ts
                invalidated.append((f.source, f.resource_kind, f.season_number))
            continue
        if f.outcome not in ("verified", "no_match_confirmed"):
            continue
        cur_bound = ext_map.get(f.source, "")
        stale = False
        if f.season_number == -1:
            if f.outcome == "verified":
                if f.source in ("douban", "bangumi", "neodb"):
                    eff_w_bound = cur_bound or season_ext_map.get((1, f.source), "")
                    if f.bound_external_id and f.bound_external_id != eff_w_bound:
                        stale = True
                elif f.bound_external_id and cur_bound and f.bound_external_id != cur_bound:
                    stale = True
            elif f.outcome == "no_match_confirmed" and (
                cur_bound
                or any(s_src == f.source for (_sn, s_src) in season_ext_map)
                or (f.content_sig and f.content_sig != title_year_sig)
            ):
                stale = True
        elif f.season_number >= 0:
            if seasons_set and f.season_number not in seasons_set and f.season_number > 0:
                stale = True
            elif f.outcome == "verified" and f.source in ("douban", "bangumi", "neodb"):
                cur_s_bound = season_ext_map.get((int(f.season_number), f.source), "")
                if int(f.season_number) == 1 and not cur_s_bound:
                    cur_s_bound = cur_bound
                if not cur_s_bound or (f.bound_external_id and f.bound_external_id != cur_s_bound):
                    stale = True

        if stale:
            f.outcome = "unverified"
            f.valid_until = None
            f.detail = "invalidated_on_id_or_content_change"
            f.updated_at = ts
            invalidated.append((f.source, f.resource_kind, int(f.season_number)))
    return invalidated


def _is_source_active_for_work(sources_cfg: dict[str, Any], source: str, *, is_anime: bool) -> bool:
    if source == "unknown":
        return True
    if source == "bangumi" and not is_anime:
        return False
    if source not in ALLOWED_SOURCES:
        return True
    if not is_source_enabled(sources_cfg, source):
        return False
    if source == "tmdb" and not ((sources_cfg.get("sources") or {}).get("tmdb") or {}).get("api_key"):
        return False
    return True


async def upsert_work_gap(
    session: AsyncSession,
    *,
    work_id: int,
    source: str,
    resource_kind: str,
    season_number: int = -1,
    reason: str = "",
    status: str = GAP_STATUS_OPEN,
    next_allowed_at: datetime | None = None,
    last_error: str = "",
    evidence_json: dict[str, Any] | None = None,
    bump_attempt: bool = False,
    now: datetime | None = None,
) -> tuple[WorkRecheckGap, bool]:
    """幂等写入或重开一条结构化未解决缺口，返回 (gap_row, opened_or_reopened)"""
    ts = now or utcnow()
    src = str(source or "unknown")[:24]
    rkind = str(resource_kind or "work_meta")[:32]
    snum = int(season_number)
    safe_err = redact_sensitive_text(last_error or "")[:400]
    safe_reason = redact_sensitive_text(reason or "")[:64]

    row = await session.scalar(
        select(WorkRecheckGap).where(
            WorkRecheckGap.work_id == work_id,
            WorkRecheckGap.source == src,
            WorkRecheckGap.resource_kind == rkind,
            WorkRecheckGap.season_number == snum,
        )
    )
    if row is None:
        row = WorkRecheckGap(
            work_id=work_id,
            source=src,
            resource_kind=rkind,
            season_number=snum,
            reason=safe_reason,
            status=status,
            last_verified_at=None,
            next_allowed_at=next_allowed_at,
            attempt_count=1 if bump_attempt else 0,
            last_error=safe_err,
            evidence_json=dict(evidence_json) if isinstance(evidence_json, dict) else {},
            opened_at=ts if status == GAP_STATUS_OPEN else None,
            created_at=ts,
            updated_at=ts,
            resolved_at=None,
        )
        session.add(row)
        await session.flush()
        return row, status == GAP_STATUS_OPEN

    was_resolved = row.status == GAP_STATUS_RESOLVED
    was_not_open = row.status != GAP_STATUS_OPEN
    row.status = status
    if was_not_open and status == GAP_STATUS_OPEN:
        # v1.2.14 P0-4：重开时重置本轮打开时刻 opened_at，保留原 created_at 供历史审计（历史未知行保持原值不伪造）
        row.opened_at = ts
    if safe_reason:
        row.reason = safe_reason
    if next_allowed_at is not None:
        if row.next_allowed_at is None:
            row.next_allowed_at = next_allowed_at
        else:
            prev_dt = (
                row.next_allowed_at.replace(tzinfo=timezone.utc)
                if row.next_allowed_at.tzinfo is None
                else row.next_allowed_at.astimezone(timezone.utc)
            )
            new_dt = (
                next_allowed_at.replace(tzinfo=timezone.utc)
                if next_allowed_at.tzinfo is None
                else next_allowed_at.astimezone(timezone.utc)
            )
            row.next_allowed_at = max(prev_dt, new_dt)
    if safe_err:
        row.last_error = safe_err
    if isinstance(evidence_json, dict) and evidence_json:
        merged_ev = dict(row.evidence_json or {}) if isinstance(row.evidence_json, dict) else {}
        merged_ev.update(evidence_json)
        row.evidence_json = merged_ev
    if bump_attempt:
        row.attempt_count = int(row.attempt_count or 0) + 1
    if status != GAP_STATUS_RESOLVED:
        row.resolved_at = None
    row.updated_at = ts
    return row, (was_resolved and status == GAP_STATUS_OPEN)


async def resolve_work_gap(
    session: AsyncSession,
    *,
    work_id: int,
    source: str,
    resource_kind: str,
    season_number: int = -1,
    resolve_reason: str = "",
    now: datetime | None = None,
) -> bool:
    """仅当对应来源和资源真实执行并验证成功（或人工锁定处理）时关闭缺口；返回是否实际从 open/paused 转为 resolved"""
    ts = now or utcnow()
    row = await session.scalar(
        select(WorkRecheckGap).where(
            WorkRecheckGap.work_id == work_id,
            WorkRecheckGap.source == str(source or "unknown")[:24],
            WorkRecheckGap.resource_kind == str(resource_kind or "work_meta")[:32],
            WorkRecheckGap.season_number == int(season_number),
        )
    )
    if row is None:
        return False
    row.last_verified_at = ts
    if resolve_reason:
        row.reason = redact_sensitive_text(resolve_reason)[:64]
    if row.status == GAP_STATUS_RESOLVED:
        return False
    row.status = GAP_STATUS_RESOLVED
    row.resolved_at = ts
    row.next_allowed_at = None
    row.last_error = ""
    row.updated_at = ts
    return True


async def record_work_state_event(
    session: AsyncSession,
    *,
    event_type: str,
    work_id: int | None,
    media_type: str,
    tmdb_id: int,
    category_group: str = "tv",
    before_category: str = "",
    before_sync_status: str = "",
    after_sync_status: str = "",
    before_needs_recheck: bool = False,
    after_needs_recheck: bool = False,
    trigger_type: str = "",
    job_id: int | None = None,
    source: str = "",
    season_number: int = -1,
    fields_csv: str = "",
    reason: str = "",
    idempotency_key: str = "",
    is_demo: bool = False,
    now: datetime | None = None,
) -> bool:
    """
    在同一数据库事务内写入最小作品状态流转审计事件（v1.2.14 P1-1）：
    - 区分 first_enter / reopen / recover / scope_in / scope_out / delete / recategorize；
    - 幂等键 event_uid 防重复提交翻倍；
    - 同步原子累加 DailyHealingStats（0 额外看板查询开销）。
    """
    if is_demo:
        return False
    ts = now or utcnow()
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    from app.core.text_utils import TZ_CST

    day_key = ts.astimezone(TZ_CST).date().isoformat()
    ev_type = str(event_type or "").strip().lower()[:24]
    if not ev_type:
        return False
    # v1.2.18 P0-2：任何可改变待复核状态的事件写入前，先在 no_autoflush 下捕获独立日界期初库存
    await capture_daily_opening_before_mutation(
        session,
        day_cst=day_key,
        now=ts,
        captured_by=str(trigger_type or "event")[:32],
    )
    if idempotency_key:
        ev_uid = hashlib.sha256(f"wse:{idempotency_key}".encode("utf-8")).hexdigest()[:48]
    else:
        ev_uid = f"wse_{ts.strftime('%Y%m%d%H%M%S%f')}_{hashlib.blake2b(f'{media_type}:{tmdb_id}:{ev_type}:{ts.timestamp()}'.encode('utf-8'), digest_size=6).hexdigest()}"

    ins_fn = sqlite_insert if get_settings().is_sqlite else pg_insert
    stmt_ev = (
        ins_fn(WorkStateEvent)
        .values(
            event_uid=ev_uid,
            day_cst=day_key,
            event_type=ev_type,
            work_id=int(work_id) if work_id is not None else None,
            media_type=str(media_type or "tv")[:10],
            tmdb_id=int(tmdb_id or 0),
            category_group=str(category_group or "tv")[:16],
            before_category=str(before_category or "")[:16],
            before_sync_status=str(before_sync_status or "")[:24],
            after_sync_status=str(after_sync_status or "")[:24],
            before_needs_recheck=bool(before_needs_recheck),
            after_needs_recheck=bool(after_needs_recheck),
            trigger_type=str(trigger_type or "")[:32],
            job_id=int(job_id) if job_id is not None else None,
            source=str(source or "")[:24],
            season_number=int(season_number),
            fields_csv=redact_sensitive_text(str(fields_csv or ""))[:255],
            reason=redact_sensitive_text(str(reason or ""))[:128],
            evidence_version=VERIFICATION_EVIDENCE_VERSION,
            app_version=APP_VERSION[:24],
            created_at=ts,
        )
        .on_conflict_do_nothing(index_elements=["event_uid"])
    )
    res_ev = await session.execute(stmt_ev)
    inserted = bool(res_ev.rowcount and res_ev.rowcount > 0)
    if not inserted:
        return False

    fe_inc = 1 if ev_type == "first_enter" else 0
    ro_inc = 1 if ev_type == "reopen" else 0
    rec_ev_inc = 1 if ev_type == "recover" else 0
    sc_inc = 1 if ev_type == "scope_in" else (-1 if (ev_type in ("scope_out", "delete") and before_needs_recheck) else 0)
    if fe_inc != 0 or ro_inc != 0 or rec_ev_inc != 0 or sc_inc != 0:
        await _record_daily_state_counters(
            session,
            day_key=day_key,
            ts=ts,
            fe_inc=fe_inc,
            ro_inc=ro_inc,
            rec_ev_inc=rec_ev_inc,
            sc_inc=sc_inc,
        )
    return True


async def capture_daily_opening_before_mutation(
    session: AsyncSession,
    *,
    day_cst: str | None = None,
    current_recheck_count: int | None = None,
    now: datetime | None = None,
    captured_by: str = "system",
) -> int | None:
    """
    v1.2.18 P0-2：scheduler / worker / API 共用的日界期初捕获（早于当日首笔状态变更与自动 flush）：
    - 在 session.no_autoflush 内读取数据库提交态真实库存，确保未落盘的内存 needs_recheck 改动不污染期初；
    - PostgreSQL 使用事务级 pg_advisory_xact_lock 按北京时间自然日串行化首次捕获，SQLite 使用原子 ON CONFLICT DO NOTHING；
    - 仅当当日尚无 WorkStateEvent 或由调用方显式给出准确期初数时写入；若已发生事件且缺失期初，严格保持 NULL 绝不倒推伪造。
    """
    from app.core.text_utils import TZ_CST

    ts = now or utcnow()
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    ts_cst = ts.astimezone(TZ_CST)
    eff_day = str(day_cst or ts_cst.date().isoformat())

    with session.no_autoflush:
        row = await session.get(DailyHealingStats, eff_day)
        if row is not None and row.opening_recheck_works is not None:
            return int(row.opening_recheck_works)

        bind = session.get_bind()
        dialect_name = str(getattr(getattr(bind, "dialect", None), "name", "") or "").lower()
        is_pg = dialect_name.startswith("postgres")
        if is_pg:
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
                {"lock_key": f"mediadb:daily_opening:{eff_day}"},
            )
            row = await session.get(DailyHealingStats, eff_day, populate_existing=True)
            if row is not None and row.opening_recheck_works is not None:
                return int(row.opening_recheck_works)

        if current_recheck_count is None:
            ev_exists = int(
                await session.scalar(select(func.count(WorkStateEvent.id)).where(WorkStateEvent.day_cst == eff_day))
                or 0
            )
            if ev_exists > 0:
                return None
            opening_val = int(
                await session.scalar(
                    select(func.count(Work.id)).where(Work.is_demo.is_(False), Work.needs_recheck.is_(True))
                )
                or 0
            )
        else:
            opening_val = max(0, int(current_recheck_count))

        prev_event_cursor_id = int(
            await session.scalar(select(func.max(WorkStateEvent.id)).where(WorkStateEvent.day_cst < eff_day))
            or 0
        )

        ins_fn = pg_insert if is_pg else sqlite_insert
        stmt_init = (
            ins_fn(DailyHealingStats)
            .values(
                day_cst=eff_day,
                opening_recheck_works=opening_val,
                opening_captured_at=ts,
                opened_gaps=0,
                resolved_gaps=0,
                recovered_works_count=0,
                recovered_events_count=0,
                first_entered_works=0,
                reopened_works=0,
                scope_delta_works=0,
                stats_schema_version="v1.2.18",
                updated_at=ts,
            )
            .on_conflict_do_nothing(index_elements=["day_cst"])
        )
        res_init = await session.execute(stmt_init)
        wrote_opening = bool(res_init.rowcount and res_init.rowcount > 0)
        if not wrote_opening:
            res_upd = await session.execute(
                update(DailyHealingStats)
                .where(
                    DailyHealingStats.day_cst == eff_day,
                    DailyHealingStats.opening_recheck_works.is_(None),
                )
                .values(
                    opening_recheck_works=opening_val,
                    opening_captured_at=ts,
                    stats_schema_version="v1.2.18",
                    updated_at=ts,
                )
            )
            wrote_opening = bool(res_upd.rowcount and res_upd.rowcount > 0)

        if wrote_opening:
            iso_y, iso_w, _ = ts_cst.isocalendar()
            await set_setting_value(
                session,
                "daily_opening_audit",
                {
                    "day_cst": eff_day,
                    "iso_week": f"{iso_y:04d}-W{iso_w:02d}",
                    "opening_recheck_works": opening_val,
                    "opening_captured_at": ts.isoformat(),
                    "captured_by": str(captured_by or "system")[:32],
                    "prev_event_cursor_id": prev_event_cursor_id,
                },
            )
        refreshed = await session.get(DailyHealingStats, eff_day, populate_existing=True)
        return int(refreshed.opening_recheck_works) if (refreshed and refreshed.opening_recheck_works is not None) else opening_val


async def ensure_daily_opening_baseline(
    session: AsyncSession,
    *,
    day_cst: str | None = None,
    current_recheck_count: int | None = None,
    now: datetime | None = None,
    captured_by: str = "scheduler",
) -> int | None:
    """向后兼容封装：统一委托给 capture_daily_opening_before_mutation。"""
    return await capture_daily_opening_before_mutation(
        session,
        day_cst=day_cst,
        current_recheck_count=current_recheck_count,
        now=now,
        captured_by=captured_by,
    )


async def _record_daily_state_counters(
    session: AsyncSession,
    *,
    day_key: str,
    ts: datetime,
    fe_inc: int = 0,
    ro_inc: int = 0,
    rec_ev_inc: int = 0,
    sc_inc: int = 0,
) -> None:
    ins_fn = sqlite_insert if get_settings().is_sqlite else pg_insert
    stmt_st = (
        ins_fn(DailyHealingStats)
        .values(
            day_cst=day_key,
            opened_gaps=0,
            resolved_gaps=0,
            recovered_works_count=0,
            recovered_events_count=rec_ev_inc,
            first_entered_works=fe_inc,
            reopened_works=ro_inc,
            scope_delta_works=sc_inc,
            stats_schema_version="v1.2.15",
            updated_at=ts,
        )
        .on_conflict_do_update(
            index_elements=["day_cst"],
            set_={
                "recovered_events_count": DailyHealingStats.recovered_events_count + rec_ev_inc,
                "first_entered_works": DailyHealingStats.first_entered_works + fe_inc,
                "reopened_works": DailyHealingStats.reopened_works + ro_inc,
                "scope_delta_works": DailyHealingStats.scope_delta_works + sc_inc,
                "updated_at": ts,
            },
        )
    )
    await session.execute(stmt_st)


async def reconcile_daily_work_conservation(
    session: AsyncSession,
    *,
    day_cst: str | None = None,
    opening_recheck_count: int | None = None,
    ending_recheck_count: int | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """
    只读核对按日作品复核状态守恒恒等式（v1.2.14 P1-1）：
    期初待复核 + 首次进入 + 重开 - 恢复事件 ± 范围变动 == 期末待复核
    同时单列当日去重恢复作品数（DailyWorkRecovery），差额非零可直接追踪具体事件行。
    """
    from app.core.text_utils import TZ_CST

    ref_ts = now or utcnow()
    if ref_ts.tzinfo is None:
        ref_ts = ref_ts.replace(tzinfo=timezone.utc)
    eff_day = str(day_cst or ref_ts.astimezone(TZ_CST).date().isoformat())
    rows = (
        await session.execute(
            select(WorkStateEvent.event_type, func.count(WorkStateEvent.id))
            .where(WorkStateEvent.day_cst == eff_day)
            .group_by(WorkStateEvent.event_type)
        )
    ).all()
    by_type = {str(et): int(cnt or 0) for et, cnt in rows}
    first_enter = by_type.get("first_enter", 0)
    reopen = by_type.get("reopen", 0)
    recover_events = by_type.get("recover", 0)
    scope_in = by_type.get("scope_in", 0)
    scope_out = by_type.get("scope_out", 0)
    deleted_recheck = int(
        await session.scalar(
            select(func.count(WorkStateEvent.id)).where(
                WorkStateEvent.day_cst == eff_day,
                WorkStateEvent.event_type == "delete",
                WorkStateEvent.before_needs_recheck.is_(True),
            )
        )
        or 0
    )
    scope_delta = scope_in - scope_out - deleted_recheck
    unique_recovered = int(
        await session.scalar(select(func.count(DailyWorkRecovery.id)).where(DailyWorkRecovery.day_cst == eff_day))
        or 0
    )
    actual_ending = (
        int(ending_recheck_count)
        if ending_recheck_count is not None
        else int(
            await session.scalar(
                select(func.count(Work.id)).where(Work.is_demo.is_(False), Work.needs_recheck.is_(True))
            )
            or 0
        )
    )
    net_flow = first_enter + reopen - recover_events + scope_delta
    daily_row = await session.get(DailyHealingStats, eff_day)
    stored_opening = (
        int(daily_row.opening_recheck_works)
        if (daily_row is not None and daily_row.opening_recheck_works is not None)
        else None
    )
    opening_captured_at = (
        daily_row.opening_captured_at.isoformat()
        if (daily_row is not None and daily_row.opening_captured_at is not None)
        else None
    )

    # v1.2.15 P1-A：绝不从期末倒推伪造零差额！
    # - 优先使用调用方显式传入的独立期初，其次使用日界独立捕获的 DailyHealingStats.opening_recheck_works；
    # - 若两者均缺失，显式标记 missing_opening_baseline，返回 opening/expected/discrepancy 为 None。
    if opening_recheck_count is not None:
        eff_opening: int | None = int(opening_recheck_count)
        opening_source = "explicit"
    elif stored_opening is not None:
        eff_opening = stored_opening
        opening_source = "daily_baseline"
    else:
        eff_opening = None
        opening_source = "missing_opening_baseline"

    if eff_opening is not None:
        expected_ending: int | None = eff_opening + net_flow
        discrepancy: int | None = actual_ending - expected_ending
        recon_status = "balanced" if discrepancy == 0 else "discrepancy"
    else:
        expected_ending = None
        discrepancy = None
        recon_status = "missing_opening_baseline"

    return {
        "day_cst": eff_day,
        "reconciliation_status": recon_status,
        "opening_source": opening_source,
        "opening_captured_at": opening_captured_at,
        "stats_schema_version": str(daily_row.stats_schema_version) if (daily_row and daily_row.stats_schema_version) else "v1.2.15",
        "opening_recheck": eff_opening,
        "opening_recheck_works": eff_opening,
        "first_enter": first_enter,
        "first_entered_works": first_enter,
        "reopen": reopen,
        "reopened_works": reopen,
        "recover_events": recover_events,
        "recovered_works": recover_events,
        "unique_recovered_works": unique_recovered,
        "scope_delta": scope_delta,
        "recategorize_events": by_type.get("recategorize", 0),
        "expected_ending_recheck": expected_ending,
        "actual_ending_recheck": actual_ending,
        "closing_recheck_works": actual_ending,
        "discrepancy": discrepancy,
    }


async def _bump_daily_healing_metrics(
    session: AsyncSession,
    *,
    opened_gaps: int,
    resolved_gaps: int,
    work_recovered_id: int | None,
    work_media_type: str = "tv",
    work_tmdb_id: int = 0,
    now: datetime | None = None,
) -> None:
    """
    按北京时间自然日原子持久化净消化指标（D5）：
    - 使用 daily_healing_stats 与 daily_work_recoveries 唯一约束 (day_cst, work_id) 原子累加；
    - 彻底消除 SystemSetting JSON 读改写并发丢失与 5,000 个 ID 截断上限；
    - 同一作品同日反复重开并恢复仅计 1 次唯一恢复作品，同时累加 recovery_events_count 供对账回放。
    """
    op_inc = max(0, int(opened_gaps))
    res_inc = max(0, int(resolved_gaps))
    if op_inc <= 0 and res_inc <= 0 and work_recovered_id is None:
        return
    ts = now or utcnow()
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    from app.core.text_utils import TZ_CST

    day_key = ts.astimezone(TZ_CST).date().isoformat()
    # 先确保当日独立期初在首次写入 daily_healing_stats 前已留存，防止空 opening 行占位
    await capture_daily_opening_before_mutation(session, day_cst=day_key, now=ts, captured_by="gap_metrics")
    ins_fn = sqlite_insert if get_settings().is_sqlite else pg_insert

    newly_recovered = 0
    if work_recovered_id is not None:
        stmt_rec = (
            ins_fn(DailyWorkRecovery)
            .values(
                day_cst=day_key,
                work_id=int(work_recovered_id),
                media_type=str(work_media_type or "tv")[:10],
                tmdb_id=int(work_tmdb_id or 0),
                recovery_events_count=1,
                first_recovered_at=ts,
                last_recovered_at=ts,
            )
            .on_conflict_do_nothing(index_elements=["day_cst", "work_id"])
        )
        rec_res = await session.execute(stmt_rec)
        newly_recovered = 1 if (rec_res.rowcount and rec_res.rowcount > 0) else 0
        if newly_recovered == 0:
            await session.execute(
                update(DailyWorkRecovery)
                .where(
                    DailyWorkRecovery.day_cst == day_key,
                    DailyWorkRecovery.work_id == int(work_recovered_id),
                )
                .values(
                    recovery_events_count=DailyWorkRecovery.recovery_events_count + 1,
                    last_recovered_at=ts,
                )
            )

    stmt_stats = ins_fn(DailyHealingStats).values(
        day_cst=day_key,
        opened_gaps=op_inc,
        resolved_gaps=res_inc,
        recovered_works_count=newly_recovered,
        updated_at=ts,
    )
    stmt_stats = stmt_stats.on_conflict_do_update(
        index_elements=["day_cst"],
        set_={
            "opened_gaps": DailyHealingStats.opened_gaps + op_inc,
            "resolved_gaps": DailyHealingStats.resolved_gaps + res_inc,
            "recovered_works_count": DailyHealingStats.recovered_works_count + newly_recovered,
            "updated_at": ts,
        },
    )
    await session.execute(stmt_stats)
    await session.flush()

    # 同步刷新轻量摘要键供旧版只读兼容（必须 populate_existing=True 刷新同一 Session 内 Core UPSERT 后的 ORM 身份映射！）
    stats_row = await session.get(DailyHealingStats, day_key, populate_existing=True)
    if stats_row is not None:
        await set_setting_value(
            session,
            "healing_net_metrics",
            {
                "day_cst": day_key,
                "opened_gaps": int(stats_row.opened_gaps or 0),
                "resolved_gaps": int(stats_row.resolved_gaps or 0),
                "recovered_works_count": int(stats_row.recovered_works_count or 0),
                "updated_at": ts.isoformat(),
            },
        )


async def reconcile_work_gaps_after_enrich(
    session: AsyncSession,
    work: Work,
    *,
    sources_cfg: dict[str, Any],
    is_anime: bool,
    prior_needs_recheck: bool,
    verified_sources: set[str],
    errors: dict[str, Any],
    error_retry_after: dict[str, datetime] | None,
    failed_seasons: dict[str, list[int]],
    fetched_seasons_ok: dict[str, set[int]],
    unmatched_candidates: dict[str, list[dict[str, Any]]],
    douban_subresource_gaps: list[str],
    neodb_accepted_pending: bool,
    dispute_seasons: set[int],
    resolved_dispute_seasons: set[int],
    locked_dispute_seasons: set[int] | None = None,
    evaluated_resource_kinds: set[str] | None = None,
    evaluated_targets: set[tuple[str, str, int]] | None = None,
    no_match_sources: set[str] | None = None,
    bangumi_subresource_gaps: list[str] | None = None,
    douban_subresource_gaps_by_season: dict[int, list[str]] | None = None,
    douban_subresources_evaluated_seasons: set[int] | None = None,
    douban_verified_sub_fields_by_season: dict[int, set[str]] | None = None,
    douban_season_subject_ids: dict[int, str] | None = None,
    bound_external_ids: dict[str, str] | None = None,
    bound_season_external_ids: dict[tuple[int, str], str] | None = None,
    bangumi_verified_sub_fields: list[str] | None = None,
    bangumi_valid_old_sub_fields: set[str] | None = None,
    dispute_evidence_by_season: dict[int, dict[str, Any]] | None = None,
    error_kinds_by_source: dict[str, str] | None = None,
    is_first_ingest: bool = False,
    before_sync_status: str = "",
    trigger_type: str = "",
    job_id: int | None = None,
    event_idempotency_key: str = "",
    protection_deferred_sources: dict[str, dict[str, Any]] | None = None,
    protection_deferred_seasons: dict[str, dict[int, dict[str, Any]]] | None = None,
    existing_valid_sources: set[str] | None = None,
    valid_old_subresources_by_season: dict[int, set[str]] | None = None,
    existing_subresource_fields_by_season: dict[int, set[str]] | None = None,
    no_match_cache_reused_sources: set[str] | None = None,
    douban_double_404_facts: list[dict[str, Any]] | None = None,
    tmdb_unbroadcast_seasons: dict[int, datetime] | None = None,
    unbroadcast_signatures: dict[int, str] | None = None,
    tmdb_undated_empty_seasons: dict[int, str] | None = None,
    protection_defer_max_minutes: int = 120,
    verification_ttl_hours: int = DEFAULT_VERIFICATION_TTL_HOURS,
    now: datetime | None = None,
) -> dict[str, Any]:
    """
    核心复核缺口状态机（D1 历史标记渐进拆解 + D2 精准范围防误销 + D5 原子恢复对账）：
    1. 未启用/跳过/未验证的源绝不算作已恢复；
    2. 禁用源的遗留缺口转 paused（保留记录不销账，但调度器不占活跃复核预算）；
    3. 按 (source, resource_kind, season_number) 记录跨轮有效验证事实 WorkVerificationFact，逐步把 legacy_unclassified 拆解为具体未验证源任务；
    4. 仅本轮真实覆盖范围且真实验证通过的项才标记 resolved（局部补评分/子资源/单季绝不误销 work_meta、mapping 或其他季）。
    """
    ts = now or utcnow()
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    await capture_daily_opening_before_mutation(
        session,
        now=ts,
        captured_by=str(trigger_type or "reconcile")[:32],
    )
    retry_after_map = error_retry_after or {}
    no_match_set = set(no_match_sources or set())
    bgm_sub_gaps = list(bangumi_subresource_gaps or [])
    ext_map = {str(k): str(v) for k, v in (bound_external_ids or {}).items() if v}
    ext_map.setdefault("tmdb", str(work.tmdb_id))
    season_ext_map: dict[tuple[int, str], str] = {
        (int(k[0]), str(k[1])): str(v)
        for k, v in (bound_season_external_ids or {}).items()
        if isinstance(k, tuple) and len(k) == 2 and v
    }
    for s_db_sn, s_db_id in (douban_season_subject_ids or {}).items():
        if int(s_db_sn) >= 0 and s_db_id:
            season_ext_map.setdefault((int(s_db_sn), "douban"), str(s_db_id))
    title_year_sig = hashlib.sha256(
        f"{work.title or ''}|{work.original_title or ''}|{work.release_year or ''}".encode("utf-8")
    ).hexdigest()[:24]
    valid_until_dt = ts + timedelta(hours=max(1, int(verification_ttl_hours)))

    await invalidate_stale_verification_facts(
        session,
        work=work,
        bound_external_ids=ext_map,
        bound_season_external_ids=season_ext_map,
        now=ts,
    )

    existing_gaps = list((await session.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == work.id))).all())
    had_any_prior_gap_history = len(existing_gaps) > 0
    existing_gap_by_key: dict[tuple[str, str, int], WorkRecheckGap] = {
        (str(g.source), str(g.resource_kind), int(g.season_number)): g for g in existing_gaps
    }
    valid_srcs_set = set(existing_valid_sources or set())
    valid_old_sub_map: dict[int, set[str]] = {
        int(k): {str(x) for x in (v or set())}
        for k, v in (valid_old_subresources_by_season or {}).items()
    }
    existing_sub_map: dict[int, set[str]] = {
        int(k): {str(x) for x in (v or set())}
        for k, v in (existing_subresource_fields_by_season or {}).items()
    }
    double_404_facts_list: list[dict[str, Any]] = list(douban_double_404_facts or [])
    backoff_by_season = {
        int(item.get("season_number", -1)): item for item in double_404_facts_list
        if isinstance(item, dict) and item.get("douban_id") and isinstance(item.get("until"), datetime)
    }
    double_404_work_level_persisted = -1 in backoff_by_season
    unbroadcast_tmdb_map: dict[int, datetime] = {
        int(k): v for k, v in (tmdb_unbroadcast_seasons or {}).items() if isinstance(v, datetime)
    }
    no_match_reused_set = {str(s) for s in (no_match_cache_reused_sources or set())}
    prot_deferred_srcs = dict(protection_deferred_sources or {})
    prot_deferred_seasons = dict(protection_deferred_seasons or {})
    preserved_defer_candidates: list[datetime] = []
    preserved_subresource_fields: list[str] = []
    had_unresolved_before = bool(prior_needs_recheck) or any(g.status != GAP_STATUS_RESOLVED for g in existing_gaps)

    # 确定所有适用源（含已禁用的，用于识别老数据里是否因禁用源无法判定已全部恢复）
    applicable_sources = {"tmdb", "neodb", "douban"} | ({"bangumi"} if is_anime else set())
    enabled_applicable = {s for s in applicable_sources if _is_source_active_for_work(sources_cfg, s, is_anime=is_anime)}
    disabled_applicable = applicable_sources - enabled_applicable

    opened_cnt = 0
    resolved_cnt = 0

    # 0. 老数据保底：此前 needs_recheck=True 但还没有结构化缺口台账，保留 legacy_unclassified（来源待确认）
    if prior_needs_recheck and not existing_gaps:
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source="unknown",
            resource_kind="legacy_unclassified",
            season_number=-1,
            reason="legacy_needs_recheck",
            status=GAP_STATUS_OPEN,
            now=ts,
        )
        if opened:
            opened_cnt += 1

    # 1. 记录本轮各类失败/未解决缺口与验证事实
    for src_dis in sorted(disabled_applicable):
        await upsert_verification_fact(
            session,
            work_id=work.id,
            source=src_dis,
            resource_kind="work_meta",
            season_number=-1,
            outcome="paused_disabled",
            bound_external_id=ext_map.get(src_dis, ""),
            content_sig=title_year_sig,
            detail="source_disabled",
            now=ts,
        )

    # 1.0 v1.2.12 H9：保护类异常（熔断/操作冷却/爬坡期未发请求）绝不累加尝试次数、绝不打回已有有效快照的已完成作品，且打散 next_allowed_at
    for p_src, p_info in prot_deferred_srcs.items():
        if p_src not in ALLOWED_SOURCES or not _is_source_active_for_work(sources_cfg, p_src, is_anime=is_anime):
            continue
        p_info_d = p_info if isinstance(p_info, dict) else {}
        base_ra = p_info_d.get("retry_after_at") or retry_after_map.get(p_src) or rate_circuit_manager.get_source_cooldown_until(p_src)
        staggered_na = compute_protection_defer_until(
            int(work.tmdb_id or 0),
            p_src,
            base_until=base_ra,
            now=ts,
            max_spread_minutes=protection_defer_max_minutes,
        )
        ex_work_gap = existing_gap_by_key.get((p_src, "work_meta", -1))
        has_open_src_gap = any(
            g.source == p_src and g.status == GAP_STATUS_OPEN and g.resource_kind in ("work_meta", "mapping", "legacy_unclassified")
            for g in existing_gaps
        )
        if p_src in valid_srcs_set and not has_open_src_gap:
            # 已有有效绑定与快照且无历史缺口：仅记本轮暂缓与下次检查时间，绝不开新缺口、不打回待复核（v1.2.12 H9 + v1.2.13 T1）
            preserved_defer_candidates.append(staggered_na)
            continue
        if ex_work_gap is not None and ex_work_gap.status == GAP_STATUS_OPEN:
            prev_na = ex_work_gap.next_allowed_at
            if prev_na is not None and prev_na.tzinfo is None:
                prev_na = prev_na.replace(tzinfo=timezone.utc)
            if prev_na is None or prev_na < staggered_na:
                ex_work_gap.next_allowed_at = staggered_na
            ex_work_gap.reason = "deferred_protection"
            ex_work_gap.updated_at = ts
        else:
            _, opened = await upsert_work_gap(
                session,
                work_id=work.id,
                source=p_src,
                resource_kind="work_meta",
                season_number=-1,
                reason="deferred_protection",
                status=GAP_STATUS_OPEN,
                next_allowed_at=staggered_na,
                last_error=str(p_info_d.get("error") or "保护期内暂缓，未发出请求"),
                bump_attempt=False,
                now=ts,
            )
            if opened:
                opened_cnt += 1

    for p_src, sn_map in prot_deferred_seasons.items():
        if p_src not in ALLOWED_SOURCES or not _is_source_active_for_work(sources_cfg, p_src, is_anime=is_anime):
            continue
        for sn_v, p_info in (sn_map or {}).items():
            sn_i = int(sn_v)
            p_info_d = p_info if isinstance(p_info, dict) else {}
            base_ra = p_info_d.get("retry_after_at") or rate_circuit_manager.get_source_cooldown_until(p_src)
            staggered_na = compute_protection_defer_until(
                int(work.tmdb_id or 0) * 100 + sn_i,
                p_src,
                base_until=base_ra,
                now=ts,
                max_spread_minutes=protection_defer_max_minutes,
            )
            ex_sn_gap = existing_gap_by_key.get((p_src, "season", sn_i))
            if ex_sn_gap is not None and ex_sn_gap.status == GAP_STATUS_OPEN:
                ex_sn_gap.next_allowed_at = max(
                    staggered_na,
                    ex_sn_gap.next_allowed_at.replace(tzinfo=timezone.utc)
                    if (ex_sn_gap.next_allowed_at and ex_sn_gap.next_allowed_at.tzinfo is None)
                    else (ex_sn_gap.next_allowed_at or staggered_na),
                )
                ex_sn_gap.reason = "deferred_protection"
                ex_sn_gap.updated_at = ts
            elif not p_info_d.get("has_valid_season_snapshot"):
                _, opened = await upsert_work_gap(
                    session,
                    work_id=work.id,
                    source=p_src,
                    resource_kind="season",
                    season_number=sn_i,
                    reason="deferred_protection",
                    status=GAP_STATUS_OPEN,
                    next_allowed_at=staggered_na,
                    last_error=str(p_info_d.get("error") or "保护期内暂缓，未发出请求"),
                    bump_attempt=False,
                    now=ts,
                )
                if opened:
                    opened_cnt += 1

    for err_key, err_val in errors.items():
        if err_key.endswith("_seasons"):
            continue
        src = err_key if err_key in ALLOWED_SOURCES else "unknown"
        if not _is_source_active_for_work(sources_cfg, src, is_anime=is_anime):
            continue
        err_str = str(err_val)
        err_kind_s = str((error_kinds_by_source or {}).get(src) or "").strip().lower()
        is_identity_reject = err_kind_s in ("id_mismatch", "uuid_mismatch", "media_type_mismatch", "ownership_mismatch")
        is_prot_err = "处于冷却/熔断保护中" in err_str
        ra_at = retry_after_map.get(src) or rate_circuit_manager.get_source_cooldown_until(src)
        if is_prot_err:
            ra_at = compute_protection_defer_until(
                int(work.tmdb_id or 0),
                src,
                base_until=ra_at,
                now=ts,
                max_spread_minutes=protection_defer_max_minutes,
            )
        meta_reason = (
            "deferred_protection"
            if is_prot_err
            else ("semantic_reject_identity" if is_identity_reject else "source_error_or_cooldown")
        )
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source=src,
            resource_kind="work_meta",
            season_number=-1,
            reason=meta_reason,
            status=GAP_STATUS_OPEN,
            next_allowed_at=ra_at,
            last_error=err_str,
            evidence_json=({"error_kind": err_kind_s, "binding_preserved": True} if is_identity_reject else None),
            bump_attempt=not is_prot_err and (src != "douban" or backoff_by_season.get(-1, {}).get("sent", True)),
            now=ts,
        )
        if opened:
            opened_cnt += 1
        if not is_prot_err and not (src == "douban" and double_404_work_level_persisted):
            await upsert_verification_fact(
                session,
                work_id=work.id,
                source=src,
                resource_kind="work_meta",
                season_number=-1,
                outcome="error",
                bound_external_id=ext_map.get(src, ""),
                content_sig=title_year_sig,
                next_allowed_at=ra_at,
                detail=err_str,
                now=ts,
            )

    # v1.2.16 P1-2：持久化豆瓣双 404 阶梯退避（24h -> 72h -> 7d），重启后免重放且绝不自动解绑原绑定
    for d404 in backoff_by_season.values():
        if not isinstance(d404, dict):
            continue
        d_sn = int(d404.get("season_number", -1))
        d_did = str(d404.get("douban_id") or "").strip()
        d_until = d404.get("until")
        d_hits = max(1, int(d404.get("hits", 1)))
        if not d_did or not isinstance(d_until, datetime):
            continue
        await upsert_verification_fact(
            session,
            work_id=work.id,
            source="douban",
            resource_kind="work_meta" if d_sn == -1 else "season",
            season_number=d_sn,
            outcome="double_404_backoff",
            bound_external_id=d_did,
            content_sig=title_year_sig,
            valid_until=d_until,
            next_allowed_at=d_until,
            detail=f"double_404_hits={d_hits}",
            now=ts,
        )

    # v1.2.16 P1-2：TMDB 未播空季不作为 season_fetch_failed 故障，清理遗留故障缺口并写入待播预约事实
    for unb_sn, unb_next_dt in sorted(unbroadcast_tmdb_map.items()):
        if await resolve_work_gap(
            session,
            work_id=work.id,
            source="tmdb",
            resource_kind="season",
            season_number=unb_sn,
            resolve_reason="unbroadcast_season_pending",
            now=ts,
        ):
            resolved_cnt += 1
        await upsert_verification_fact(
            session,
            work_id=work.id,
            source="tmdb",
            resource_kind="season",
            season_number=unb_sn,
            outcome="unbroadcast_season_pending",
            bound_external_id=f"{work.tmdb_id}:S{unb_sn}",
            content_sig=title_year_sig,
            valid_until=unb_next_dt,
            next_allowed_at=unb_next_dt,
            detail="unbroadcast:" + (unbroadcast_signatures or {}).get(unb_sn, ""),
            now=ts,
        )

    for src, snums in failed_seasons.items():
        if not _is_source_active_for_work(sources_cfg, src, is_anime=is_anime):
            continue
        source_until = rate_circuit_manager.get_source_cooldown_until(src)
        undated_map = tmdb_undated_empty_seasons if (src == "tmdb" and isinstance(tmdb_undated_empty_seasons, dict)) else {}
        for sn in sorted(set(int(x) for x in snums)):
            scoped = backoff_by_season.get(sn) if src == "douban" else None
            ra_at = scoped["until"] if scoped else retry_after_map.get(src)
            if source_until is not None:
                ra_at = max(ra_at, source_until) if ra_at else source_until
            err_s = str((errors.get(f"{src}_seasons") or {}).get(str(sn)) or "")
            gap_ev_s: dict[str, Any] | None = None
            if src == "tmdb" and sn in undated_map:
                ov_sig_u = str(undated_map[sn] or "")
                ex_u_gap = existing_gap_by_key.get(("tmdb", "season", sn))
                ex_u_ev = dict(ex_u_gap.evidence_json or {}) if (ex_u_gap is not None and isinstance(ex_u_gap.evidence_json, dict)) else {}
                unchanged_u = bool(
                    ex_u_gap is not None
                    and ex_u_gap.status == GAP_STATUS_OPEN
                    and ov_sig_u
                    and ex_u_ev.get("tmdb_overview_sig") == ov_sig_u
                )
                u_hits = int(ex_u_ev.get("undated_unchanged_hits") or 0) + 1 if unchanged_u else 1
                u_backoff_h = 24 if u_hits <= 1 else 72
                u_next_at = ts + timedelta(hours=u_backoff_h)
                ra_at = max(ra_at, u_next_at) if ra_at else u_next_at
                gap_ev_s = {
                    "kind": "undated_empty_season",
                    "tmdb_overview_sig": ov_sig_u,
                    "undated_unchanged_hits": u_hits,
                    "backoff_hours": u_backoff_h,
                }
            _, opened = await upsert_work_gap(
                session,
                work_id=work.id,
                source=src,
                resource_kind="season",
                season_number=sn,
                reason="season_fetch_failed",
                status=GAP_STATUS_OPEN,
                next_allowed_at=ra_at,
                last_error=err_s,
                evidence_json=gap_ev_s,
                bump_attempt=not scoped or scoped.get("sent", True),
                now=ts,
            )
            if opened:
                opened_cnt += 1
            if scoped:
                continue  # 保留此季的双 404 次数、绑定和独立有效期
            s_bound_err = (
                f"{work.tmdb_id}:S{sn}"
                if src == "tmdb"
                else (season_ext_map.get((int(sn), src)) or (ext_map.get(src, "") if int(sn) == 1 else ""))
            )
            await upsert_verification_fact(
                session,
                work_id=work.id,
                source=src,
                resource_kind="season",
                season_number=sn,
                outcome="error",
                bound_external_id=s_bound_err,
                content_sig=title_year_sig,
                next_allowed_at=ra_at,
                detail=err_s,
                now=ts,
            )

    for src, cands in unmatched_candidates.items():
        if not _is_source_active_for_work(sources_cfg, src, is_anime=is_anime):
            continue
        # v1.2.12 H10：低置信映射记录候选签名，标题/年份/候选未变时按 1d -> 3d -> 7d -> 14d 逐级延后搜索
        m_sig, m_ty_sig, m_cand_ids = compute_mapping_candidate_signature(
            title=str(work.title or ""),
            original_title=str(work.original_title or ""),
            release_year=work.release_year,
            candidates=list(cands or []),
            source=src,
        )
        ex_map_gap = existing_gap_by_key.get((src, "mapping", -1))
        prev_ev = dict(ex_map_gap.evidence_json or {}) if (ex_map_gap is not None and isinstance(ex_map_gap.evidence_json, dict)) else {}
        if ex_map_gap is not None and ex_map_gap.status == GAP_STATUS_OPEN and prev_ev.get("mapping_sig") == m_sig:
            backoff_level = min(int(prev_ev.get("backoff_level") or 1) + 1, len(MAPPING_BACKOFF_DAYS))
        else:
            backoff_level = 1
        delay_days = MAPPING_BACKOFF_DAYS[backoff_level - 1]
        na_map = ts + timedelta(days=delay_days)
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source=src,
            resource_kind="mapping",
            season_number=-1,
            reason="low_confidence_match",
            status=GAP_STATUS_OPEN,
            next_allowed_at=na_map,
            last_error=f"候选置信度不足 ({len(cands)}项)",
            evidence_json={
                "mapping_sig": m_sig,
                "title_year_sig": m_ty_sig,
                "candidate_ids": m_cand_ids,
                "backoff_level": backoff_level,
                "backoff_days": delay_days,
            },
            bump_attempt=True,
            now=ts,
        )
        if opened:
            opened_cnt += 1
        await upsert_verification_fact(
            session,
            work_id=work.id,
            source=src,
            resource_kind="work_meta",
            season_number=-1,
            outcome="low_confidence",
            bound_external_id=ext_map.get(src, ""),
            content_sig=title_year_sig,
            next_allowed_at=na_map,
            detail=f"low_confidence_candidates={len(cands)}",
            now=ts,
        )

    if neodb_accepted_pending and _is_source_active_for_work(sources_cfg, "neodb", is_anime=is_anime):
        na_neo = ts + timedelta(minutes=15)
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source="neodb",
            resource_kind="accepted_pending",
            season_number=-1,
            reason="neodb_202_processing",
            status=GAP_STATUS_OPEN,
            next_allowed_at=na_neo,
            last_error="NeoDB 返回 202 Accepted 处理中，等待延后核验",
            bump_attempt=True,
            now=ts,
        )
        if opened:
            opened_cnt += 1
        await upsert_verification_fact(
            session,
            work_id=work.id,
            source="neodb",
            resource_kind="work_meta",
            season_number=-1,
            outcome="accepted_pending",
            bound_external_id=ext_map.get("neodb", ""),
            content_sig=title_year_sig,
            next_allowed_at=na_neo,
            detail="neodb_202_processing",
            now=ts,
        )

    # 豆瓣子资源按季独立登记与追踪（4.3 节：subject_id + season_number + missing_fields，防止补首季误销第二季子资源缺口）
    db_sub_by_season: dict[int, list[str]] = {}
    if douban_subresource_gaps_by_season:
        for sn_k, gap_list in douban_subresource_gaps_by_season.items():
            cleaned = [str(x) for x in (gap_list or []) if str(x).strip()]
            if cleaned:
                db_sub_by_season[int(sn_k)] = cleaned
    elif douban_subresource_gaps:
        for item_g in douban_subresource_gaps:
            s_item = str(item_g or "").strip()
            if not s_item:
                continue
            if s_item.startswith("S") and ":" in s_item:
                prefix, rest = s_item.split(":", 1)
                if prefix[1:].isdigit():
                    db_sub_by_season.setdefault(int(prefix[1:]), []).append(rest)
                    continue
            db_sub_by_season.setdefault(-1, []).append(s_item)

    db_subj_map = {int(k): str(v) for k, v in (douban_season_subject_ids or {}).items() if v}
    if ext_map.get("douban") and -1 not in db_subj_map:
        db_subj_map[-1] = ext_map["douban"]

    effective_db_sub_by_season: dict[int, list[str]] = {}
    if db_sub_by_season and _is_source_active_for_work(sources_cfg, "douban", is_anime=is_anime):
        ra_at = rate_circuit_manager.get_source_cooldown_until("douban")
        for sub_sn, sub_fields in sorted(db_sub_by_season.items()):
            ex_sub_gap = existing_gap_by_key.get(("douban", "subresources", sub_sn))
            had_open_sub_gap = ex_sub_gap is not None and ex_sub_gap.status == GAP_STATUS_OPEN
            valid_old_fields = valid_old_sub_map.get(int(sub_sn), set())
            existing_sub_fields = existing_sub_map.get(int(sub_sn), set())
            is_ready_airing_routine = (
                trigger_type == "patrol_airing"
                and not prior_needs_recheck
                and before_sync_status == "ready"
                and not had_open_sub_gap
            )
            filtered_sub_fields: list[str] = []
            for sf in sub_fields:
                fld_k = str(sf).split(":", 1)[0].strip()
                is_prot_or_budget_tag = any(
                    tag in sf
                    for tag in (
                        ":circuit_open",
                        ":skipped_protected",
                        ":deferred_budget",
                        ":blocked_403",
                        ":blocked_418",
                        ":blocked_risk",
                        ":429",
                    )
                )
                # v1.2.13 T1 + v1.2.16 P0-2：
                # - 同一绑定已有未过期的有效旧子资源且此前无开放缺口时，保护/预算暂缓不开新缺口；
                # - 已完成在播作品例行追更（patrol_airing）若同绑定快照已存该非空子资源，遇保护/预算暂缓同样保 ready 不打回重开，下轮健康期再自然刷新。
                if (
                    is_prot_or_budget_tag
                    and not had_open_sub_gap
                    and ((fld_k in valid_old_fields) or (is_ready_airing_routine and fld_k in existing_sub_fields))
                ):
                    preserved_subresource_fields.append(f"S{sub_sn}:{sf}" if sub_sn >= 1 else sf)
                else:
                    filtered_sub_fields.append(sf)

            if not filtered_sub_fields:
                defer_sub_dt = compute_protection_defer_until(
                    int(work.tmdb_id or 0) * 10 + max(0, sub_sn),
                    "douban",
                    base_until=ra_at,
                    now=ts,
                    max_spread_minutes=protection_defer_max_minutes,
                )
                preserved_defer_candidates.append(defer_sub_dt)
                continue

            effective_db_sub_by_season[int(sub_sn)] = filtered_sub_fields
            prev_sub_attempts = int(ex_sub_gap.attempt_count or 0) if ex_sub_gap is not None else 0
            all_prot_or_budget = bool(filtered_sub_fields) and all(
                any(tag in sf for tag in (":circuit_open", ":skipped_protected", ":deferred_budget"))
                for sf in filtered_sub_fields
            )
            has_empty_or_invalid = any(
                any(tag in sf for tag in (":empty_payload", ":invalid_payload"))
                for sf in filtered_sub_fields
            )
            sub_na = ra_at
            if all_prot_or_budget:
                sub_na = compute_protection_defer_until(
                    int(work.tmdb_id or 0) * 10 + max(0, sub_sn),
                    "douban",
                    base_until=ra_at,
                    now=ts,
                    max_spread_minutes=protection_defer_max_minutes,
                )
            elif has_empty_or_invalid:
                # v1.2.12 H3：空响应/结构异常子资源有限重试（12h -> 24h -> 7d）
                next_att = prev_sub_attempts + 1
                backoff_dt = ts + (timedelta(hours=12) if next_att == 1 else (timedelta(hours=24) if next_att == 2 else timedelta(days=7)))
                sub_na = max(sub_na, backoff_dt) if sub_na is not None else backoff_dt
            _, opened = await upsert_work_gap(
                session,
                work_id=work.id,
                source="douban",
                resource_kind="subresources",
                season_number=sub_sn,
                reason="deferred_protection" if all_prot_or_budget else "douban_subresources_incomplete",
                status=GAP_STATUS_OPEN,
                next_allowed_at=sub_na,
                last_error=",".join(filtered_sub_fields)[:300],
                evidence_json={
                    "subject_id": db_subj_map.get(sub_sn) or ext_map.get("douban", ""),
                    "season_number": sub_sn,
                    "missing_fields": filtered_sub_fields[:20],
                },
                bump_attempt=not all_prot_or_budget,
                now=ts,
            )
            if opened:
                opened_cnt += 1

    if bgm_sub_gaps and _is_source_active_for_work(sources_cfg, "bangumi", is_anime=is_anime):
        ra_bgm = rate_circuit_manager.get_source_cooldown_until("bangumi")
        ex_bgm_sub = existing_gap_by_key.get(("bangumi", "subresources", -1))
        had_open_bgm_sub = ex_bgm_sub is not None and ex_bgm_sub.status == GAP_STATUS_OPEN
        valid_old_bgm_sub = {str(x).strip().lower() for x in (bangumi_valid_old_sub_fields or set()) if str(x).strip()}
        filtered_bgm_sub: list[str] = []
        for g_item in bgm_sub_gaps:
            g_fld = str(g_item).split(":", 1)[0].strip().lower()
            is_bgm_prot = any(t in g_item for t in (":timeout_degraded", ":circuit_open", ":deferred"))
            if is_bgm_prot and not had_open_bgm_sub and g_fld in valid_old_bgm_sub:
                preserved_subresource_fields.append(f"bangumi:{g_item}")
            else:
                filtered_bgm_sub.append(g_item)
        if not filtered_bgm_sub:
            defer_bgm_dt = compute_protection_defer_until(
                int(work.tmdb_id or 0),
                "bangumi",
                base_until=ra_bgm,
                now=ts,
                max_spread_minutes=protection_defer_max_minutes,
            )
            preserved_defer_candidates.append(defer_bgm_dt)
        else:
            all_bgm_deferred = all(any(t in g for t in (":timeout_degraded", ":circuit_open", ":deferred")) for g in filtered_bgm_sub)
            _, opened = await upsert_work_gap(
                session,
                work_id=work.id,
                source="bangumi",
                resource_kind="subresources",
                season_number=-1,
                reason="deferred_protection" if all_bgm_deferred else "bangumi_subresources_incomplete",
                status=GAP_STATUS_OPEN,
                next_allowed_at=ra_bgm,
                last_error=",".join(filtered_bgm_sub)[:300],
                evidence_json={
                    "subject_id": ext_map.get("bangumi", ""),
                    "verified_fields": sorted({str(x) for x in (bangumi_verified_sub_fields or []) if str(x)}),
                    "missing_fields": filtered_bgm_sub[:20],
                },
                bump_attempt=not all_bgm_deferred,
                now=ts,
            )
            if opened:
                opened_cnt += 1

    disp_ev_map = dispute_evidence_by_season or {}
    for sn in sorted(dispute_seasons):
        sn_i = int(sn)
        d_ev = dict(disp_ev_map.get(sn_i) or {})
        d_err = ""
        if d_ev:
            src_eps = d_ev.get("sources_episodes") or {}
            prev_eps = d_ev.get("prev_sources_episodes") or {}
            cs_list = d_ev.get("conflicting_sources") or []
            d_err = f"sources={src_eps} prev={prev_eps} max_ep={d_ev.get('highest_regular_episode', 0)} conflict={','.join(cs_list)}"[:300]
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source="tmdb",
            resource_kind="episode_dispute",
            season_number=sn_i,
            reason="episode_count_dispute",
            status=GAP_STATUS_OPEN,
            last_error=d_err,
            evidence_json=d_ev or None,
            bump_attempt=bool(d_ev.get("input_changed", True)),
            now=ts,
        )
        if opened:
            opened_cnt += 1

    # 2. 按每个源实际执行的范围精确销账与登记验证事实（D2：只补评分/子资源/单季时绝不误销 work_meta、演员、其他季或映射）
    rkinds_by_src: dict[str, set[str]] = {}
    if evaluated_targets:
        for t_src, t_rk, _t_sn in evaluated_targets:
            rkinds_by_src.setdefault(t_src, set()).add(t_rk)

    def _src_evaluated_full_work_meta(src_name: str) -> bool:
        if evaluated_targets:
            src_rks = rkinds_by_src.get(src_name)
            if not src_rks:
                return False
            # 仅子资源、评分、202 核验或仅特定单季重试时，未执行作品级全量主体与映射核验
            if src_rks.issubset({"subresources", "ratings", "accepted_pending", "season"}):
                return False
            return True
        if evaluated_resource_kinds and evaluated_resource_kinds.issubset({"subresources", "ratings", "accepted_pending", "season"}):
            return False
        return True

    def _src_evaluated_rkind(src_name: str, rk_name: str) -> bool:
        if _src_evaluated_full_work_meta(src_name):
            return True
        if evaluated_targets:
            return rk_name in rkinds_by_src.get(src_name, set())
        if evaluated_resource_kinds:
            return rk_name in evaluated_resource_kinds
        return True

    for src in verified_sources:
        if src in errors:
            continue
        is_no_match = src in no_match_set
        if _src_evaluated_full_work_meta(src):
            if await resolve_work_gap(session, work_id=work.id, source=src, resource_kind="work_meta", season_number=-1, now=ts):
                resolved_cnt += 1
            if src not in unmatched_candidates:
                if await resolve_work_gap(session, work_id=work.id, source=src, resource_kind="mapping", season_number=-1, now=ts):
                    resolved_cnt += 1
            # v1.2.13 T4：命中短期无匹配负缓存免搜时保留原有 valid_until 自然到期，防止循环自动续期导致永久不重查
            if not (is_no_match and src in no_match_reused_set):
                await upsert_verification_fact(
                    session,
                    work_id=work.id,
                    source=src,
                    resource_kind="work_meta",
                    season_number=-1,
                    outcome="no_match_confirmed" if is_no_match else "verified",
                    bound_external_id="" if is_no_match else ext_map.get(src, ""),
                    content_sig=title_year_sig,
                    last_verified_at=ts,
                    valid_until=valid_until_dt,
                    detail="confirmed_no_match" if is_no_match else "verified_ok",
                    now=ts,
                )
        if src == "neodb" and not neodb_accepted_pending and _src_evaluated_rkind("neodb", "accepted_pending"):
            if await resolve_work_gap(session, work_id=work.id, source="neodb", resource_kind="accepted_pending", season_number=-1, now=ts):
                resolved_cnt += 1
        if src == "douban" and _src_evaluated_rkind("douban", "subresources"):
            # 仅销账本轮实际评估过且真实覆盖所有缺失字段的季号（补首季绝不误销第二季，仅补评分绝不误销未评估字段）
            eval_sub_seasons = (
                set(douban_subresources_evaluated_seasons)
                if douban_subresources_evaluated_seasons is not None
                else ({-1} | set(fetched_seasons_ok.get("douban") or set()))
            )
            verified_sub_map = douban_verified_sub_fields_by_season or {}
            for ev_sn in sorted(eval_sub_seasons):
                if ev_sn in effective_db_sub_by_season or (ev_sn in db_sub_by_season and preserved_subresource_fields):
                    continue
                ex_g = existing_gap_by_key.get(("douban", "subresources", int(ev_sn)))
                if ex_g is not None and ex_g.status == GAP_STATUS_OPEN and verified_sub_map:
                    req_missing = set(extract_douban_subresource_fields(ex_g))
                    got_ok = {str(x).strip().lower() for x in (verified_sub_map.get(int(ev_sn)) or set())}
                    still_missing = sorted(req_missing - got_ok)
                    if req_missing and still_missing:
                        # 部分字段已补齐但仍有未补字段：只缩小缺口字段清单，绝不提前关闭缺口
                        ev_j = dict(ex_g.evidence_json or {})
                        ev_j["missing_fields"] = still_missing
                        ex_g.evidence_json = ev_j
                        ex_g.last_error = ",".join(still_missing)[:300]
                        ex_g.updated_at = ts
                        continue
                if await resolve_work_gap(
                    session,
                    work_id=work.id,
                    source="douban",
                    resource_kind="subresources",
                    season_number=int(ev_sn),
                    now=ts,
                ):
                    resolved_cnt += 1
        if src == "bangumi" and not bgm_sub_gaps and _src_evaluated_rkind("bangumi", "subresources"):
            if await resolve_work_gap(session, work_id=work.id, source="bangumi", resource_kind="subresources", season_number=-1, now=ts):
                resolved_cnt += 1

    for src, ok_seasons in fetched_seasons_ok.items():
        failed_set = set(failed_seasons.get(src) or [])
        for sn in ok_seasons:
            if sn not in failed_set:
                sn_int = int(sn)
                s_bound_ok = (
                    f"{work.tmdb_id}:S{sn_int}"
                    if src == "tmdb"
                    else (season_ext_map.get((sn_int, src)) or (ext_map.get(src, "") if sn_int == 1 else ""))
                )
                if await resolve_work_gap(session, work_id=work.id, source=src, resource_kind="season", season_number=sn_int, now=ts):
                    resolved_cnt += 1
                await upsert_verification_fact(
                    session,
                    work_id=work.id,
                    source=src,
                    resource_kind="season",
                    season_number=sn_int,
                    outcome="verified",
                    bound_external_id=s_bound_ok,
                    content_sig=title_year_sig,
                    last_verified_at=ts,
                    valid_until=valid_until_dt,
                    detail="season_verified_ok",
                    now=ts,
                )

    locked_set = locked_dispute_seasons or set()
    for sn in resolved_dispute_seasons:
        if sn not in dispute_seasons:
            r_reason = "manual_locked" if sn in locked_set else "adjudication_resolved"
            if await resolve_work_gap(
                session,
                work_id=work.id,
                source="tmdb",
                resource_kind="episode_dispute",
                season_number=int(sn),
                resolve_reason=r_reason,
                now=ts,
            ):
                resolved_cnt += 1

    # 3. 同步未启用/非适用源缺口，并按跨轮有效事实渐进拆解 legacy_unclassified（D1：绝不直接清除 4,205 项）
    all_gaps = list((await session.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == work.id))).all())
    facts_rows = list((await session.scalars(select(WorkVerificationFact).where(WorkVerificationFact.work_id == work.id))).all())
    valid_verified_srcs: set[str] = set()
    for f_row in facts_rows:
        if f_row.season_number == -1 and f_row.resource_kind == "work_meta" and f_row.outcome in ("verified", "no_match_confirmed"):
            v_until = f_row.valid_until
            if v_until is not None and v_until.tzinfo is None:
                v_until = v_until.replace(tzinfo=timezone.utc)
            if v_until is None or v_until > ts:
                valid_verified_srcs.add(f_row.source)

    # 先对具体来源缺口同步禁用/恢复状态
    for g in all_gaps:
        if g.status == GAP_STATUS_RESOLVED or (g.source == "unknown" and g.resource_kind == "legacy_unclassified"):
            continue
        if g.source == "bangumi" and not is_anime:
            g.status = GAP_STATUS_RESOLVED
            g.last_verified_at = ts
            g.resolved_at = ts
            g.updated_at = ts
            resolved_cnt += 1
            continue
        active_src = _is_source_active_for_work(sources_cfg, g.source, is_anime=is_anime)
        if not active_src:
            if g.status != GAP_STATUS_PAUSED:
                g.status = GAP_STATUS_PAUSED
                g.updated_at = ts
        elif g.status == GAP_STATUS_PAUSED:
            g.status = GAP_STATUS_OPEN
            g.updated_at = ts

    # 再处理本作品的 legacy_unclassified：利用跨轮有效验证事实将其精确拆解为具体未验证/已禁用源缺口，避免一源受限导致已验证源无限重跑
    legacy_gaps = [
        g for g in all_gaps if g.status != GAP_STATUS_RESOLVED and g.source == "unknown" and g.resource_kind == "legacy_unclassified"
    ]
    if legacy_gaps:
        unresolved_specific_srcs = {
            g.source
            for g in all_gaps
            if g.status != GAP_STATUS_RESOLVED and g.source in applicable_sources
        }
        decomposed_remaining_srcs: set[str] = set(unresolved_specific_srcs)
        for app_src in sorted(applicable_sources):
            if app_src in disabled_applicable:
                decomposed_remaining_srcs.add(app_src)
                if app_src not in unresolved_specific_srcs:
                    new_g, _ = await upsert_work_gap(
                        session,
                        work_id=work.id,
                        source=app_src,
                        resource_kind="work_meta",
                        season_number=-1,
                        reason="decomposed_disabled_source",
                        status=GAP_STATUS_PAUSED,
                        last_error=f"历史复核拆解：{app_src} 当前已禁用，暂停保留不销账",
                        now=ts,
                    )
                    if new_g not in all_gaps:
                        all_gaps.append(new_g)
                continue
            if app_src in unresolved_specific_srcs:
                continue
            if app_src in valid_verified_srcs:
                continue
            # 该启用源既无有效期内验证事实、也尚未建独立缺口 -> 拆解建具体待验缺口，从而释放已验证源不再每轮陪跑
            decomposed_remaining_srcs.add(app_src)
            new_g, opened = await upsert_work_gap(
                session,
                work_id=work.id,
                source=app_src,
                resource_kind="work_meta",
                season_number=-1,
                reason="decomposed_from_legacy_unverified",
                status=GAP_STATUS_OPEN,
                now=ts,
            )
            if opened:
                opened_cnt += 1
            if new_g not in all_gaps:
                all_gaps.append(new_g)

        for lg in legacy_gaps:
            lg.evidence_json = {
                "evidence_version": VERIFICATION_EVIDENCE_VERSION,
                "decomposed_at": ts.isoformat(),
                "applicable_sources": sorted(applicable_sources),
                "verified_sources": sorted(valid_verified_srcs & applicable_sources),
                "remaining_gap_sources": sorted(decomposed_remaining_srcs),
            }
            lg.status = GAP_STATUS_RESOLVED
            lg.reason = "all_applicable_verified" if not decomposed_remaining_srcs else "decomposed_to_specific_gaps"
            lg.last_verified_at = ts
            lg.resolved_at = ts
            lg.next_allowed_at = None
            lg.last_error = ""
            lg.updated_at = ts
            resolved_cnt += 1

    await session.flush()
    open_gaps = [g for g in all_gaps if g.status == GAP_STATUS_OPEN]
    paused_gaps = [g for g in all_gaps if g.status == GAP_STATUS_PAUSED]
    has_any_unresolved = bool(open_gaps or paused_gaps)

    # 真实恢复判定：此前有未解决缺口/待复核，而现在所有缺口都真实解决（无 open 也无 paused）
    work_recovered = had_unresolved_before and not has_any_unresolved and resolved_cnt > 0
    await _bump_daily_healing_metrics(
        session,
        opened_gaps=opened_cnt,
        resolved_gaps=resolved_cnt,
        work_recovered_id=int(work.id) if work_recovered else None,
        work_media_type=work.media_type,
        work_tmdb_id=int(work.tmdb_id),
        now=ts,
    )

    # v1.2.14 P1-1 + v1.2.15 P1-A：同一事务内记录作品级复核生命周期流转事件（含全部关联开放缺口摘要与稳定幂等键）
    after_sync_hint = "partial" if has_any_unresolved else "ready"
    if not prior_needs_recheck and has_any_unresolved:
        ev_kind = "first_enter" if (is_first_ingest or not had_any_prior_gap_history) else "reopen"
        active_unresolved = open_gaps or paused_gaps
        top_g = active_unresolved[0] if active_unresolved else None
        all_gap_tags = ",".join(
            f"{g.source}:{g.resource_kind}:S{int(g.season_number)}" for g in active_unresolved[:6]
        )
        await record_work_state_event(
            session,
            event_type=ev_kind,
            work_id=int(work.id),
            media_type=work.media_type,
            tmdb_id=int(work.tmdb_id),
            category_group=str(work.category_group or "tv"),
            before_sync_status=before_sync_status or str(work.sync_status or ""),
            after_sync_status=after_sync_hint,
            before_needs_recheck=False,
            after_needs_recheck=True,
            trigger_type=trigger_type,
            job_id=job_id,
            source=str(top_g.source) if top_g is not None else "",
            season_number=int(top_g.season_number) if top_g is not None else -1,
            fields_csv=all_gap_tags,
            reason=str(top_g.reason) if top_g is not None else "entered_recheck",
            idempotency_key=f"{event_idempotency_key}:{ev_kind}" if event_idempotency_key else "",
            is_demo=bool(work.is_demo),
            now=ts,
        )
    elif prior_needs_recheck and not has_any_unresolved:
        await record_work_state_event(
            session,
            event_type="recover",
            work_id=int(work.id),
            media_type=work.media_type,
            tmdb_id=int(work.tmdb_id),
            category_group=str(work.category_group or "tv"),
            before_sync_status=before_sync_status or str(work.sync_status or ""),
            after_sync_status="ready",
            before_needs_recheck=True,
            after_needs_recheck=False,
            trigger_type=trigger_type,
            job_id=job_id,
            reason="all_gaps_resolved",
            idempotency_key=f"{event_idempotency_key}:recover" if event_idempotency_key else "",
            is_demo=bool(work.is_demo),
            now=ts,
        )

    preserved_defer_next_at = min(preserved_defer_candidates) if preserved_defer_candidates else None
    return {
        "open_gaps": open_gaps,
        "paused_gaps": paused_gaps,
        "reason_groups": sorted({(g.source, g.resource_kind, g.reason) for g in open_gaps + paused_gaps}),
        "open_count": len(open_gaps),
        "paused_count": len(paused_gaps),
        "has_unresolved": has_any_unresolved,
        "opened_gaps": opened_cnt,
        "resolved_gaps": resolved_cnt,
        "work_recovered": work_recovered,
        "valid_verified_sources": sorted(valid_verified_srcs & applicable_sources),
        "preserved_defer_next_at": preserved_defer_next_at,
        "preserved_subresource_fields": preserved_subresource_fields,
    }


def compute_effective_next_check_at(
    work: Work,
    seasons: list[Season],
    open_gaps: list[WorkRecheckGap],
    scheduler_cfg: dict[str, Any],
    *,
    now: datetime | None = None,
    bound_work_sources: set[str] | None = None,
    bound_season_sources: set[tuple[int, str]] | None = None,
    evaluated_gap_keys: set[tuple[str, str, int]] | None = None,
    preserve_unevaluated_due: bool = True,
    op_cooling_map: dict[tuple[str, str], bool] | None = None,
    search_ramp_throttled: bool = False,
) -> datetime:
    """
    分开排期（v1.2.14 P0-4 共用 plan_work_gap_schedule）：
    - 在播/播后 20 分钟检查、常规保鲜与每个活跃缺口独立计算；
    - 复用统一计划函数 plan_work_gap_schedule：每个缺口取自身条件最大值 + 错峰，跨独立缺口取最早时刻；
    - 未在本轮运行的独立缺口保留其既有未来 next_allowed_at，不从当前时刻重算完整周期；
    - 若作品所有缺口均已 paused 且非在播/待播，拉长到保鲜周期避免调度器反复空转。
    """
    ref_now = now or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    max_stagger_min = max(15, min(120, int(scheduler_cfg.get("recheck_stagger_max_minutes", 60))))
    prot_max_min = max(15, min(360, int(scheduler_cfg.get("protection_defer_max_minutes", 120))))
    h_stagger = int.from_bytes(hashlib.blake2b(f"stagger:{int(work.tmdb_id or 0)}".encode("utf-8"), digest_size=2).digest(), "big")
    bucket_count = max(1, max_stagger_min // 5)
    recheck_stagger = timedelta(minutes=(h_stagger % bucket_count) * 5 + (int(work.tmdb_id or 0) % 5))

    base_next = compute_next_check_at(work, seasons, scheduler_cfg)
    statuses = {s.season_broadcast_status for s in seasons if s.season_number > 0}
    is_airing_or_returning = ("airing" in statuses) or (work.work_status == "returning")

    if not open_gaps:
        if work.needs_recheck and not is_airing_or_returning:
            ended_d = max(7, int(scheduler_cfg.get("ended_refresh_days", 45)))
            return ref_now + timedelta(days=min(ended_d, 14)) + recheck_stagger
        return base_next

    recheck_h = max(1, int(scheduler_cfg.get("recheck_interval_hours", 12)))
    cooling_now = {s for s in ALLOWED_SOURCES if rate_circuit_manager.is_source_blocked_or_cooling(s)}
    w_ty_sig = hashlib.sha256(
        f"{work.title or ''}|{work.original_title or ''}|{work.release_year or ''}".encode("utf-8")
    ).hexdigest()[:24]
    plan = plan_work_gap_schedule(
        open_gaps,
        tmdb_id=int(work.tmdb_id or 0),
        bound_work_sources=bound_work_sources or set(),
        bound_season_sources=bound_season_sources or set(),
        cooling_sources=cooling_now,
        op_cooling_map=op_cooling_map,
        search_ramp_throttled=search_ramp_throttled,
        current_title_year_sig=w_ty_sig,
        now=ref_now,
        post_ingest_recheck_hours=recheck_h,
        is_airing_or_returning=is_airing_or_returning,
        recheck_stagger_max_minutes=max_stagger_min,
        protection_defer_max_minutes=prot_max_min,
        evaluated_gap_keys=evaluated_gap_keys,
        preserve_unevaluated_due=preserve_unevaluated_due,
    )
    earliest_gap_dt = plan["earliest_next_at"] or base_next
    if is_airing_or_returning:
        return min(base_next, earliest_gap_dt)
    return earliest_gap_dt


def build_target_scope_from_gaps(
    open_gaps: list[WorkRecheckGap],
    *,
    is_airing: bool = False,
    cooling_sources: set[str] | None = None,
    plan_origin: str = "auto_patrol",
    sampled_in: bool = True,
) -> dict[str, Any]:
    """
    根据当前未冷却的活跃缺口构造精准定向任务范围 target_scope（D2 + P0-1）：
    - 保存 (source, resource_kind, season_number) 精确元组列表 targets，杜绝将来源集合与季集合笛卡尔积相乘；
    - 标记 plan_origin / policy_version / sampled_in，供 Worker 在模式回退时安全重审自动计划。
    """
    if is_airing or not open_gaps:
        return {
            "mode": "full",
            "trigger": "patrol_airing" if is_airing else "patrol_recheck",
            "plan_origin": plan_origin,
            "policy_version": TARGETED_POLICY_VERSION,
        }
    cooling = cooling_sources or set()
    sources: set[str] = set()
    seasons: set[int] = set()
    resource_kinds: set[str] = set()
    targets_set: set[tuple[str, str, int]] = set()
    for g in open_gaps:
        if g.source == "unknown":
            return {
                "mode": "full",
                "trigger": "patrol_recheck",
                "plan_origin": plan_origin,
                "policy_version": TARGETED_POLICY_VERSION,
            }
        sn_i = int(g.season_number)
        if g.resource_kind == "episode_dispute":
            for disp_src in ("tmdb", "douban"):
                if disp_src in cooling:
                    continue
                sources.add(disp_src)
                resource_kinds.add("episode_dispute")
                if sn_i >= 0:
                    seasons.add(sn_i)
                targets_set.add((disp_src, "episode_dispute", sn_i))
            continue
        if g.source in cooling:
            continue
        sources.add(g.source)
        resource_kinds.add(g.resource_kind)
        if sn_i >= 0:
            seasons.add(sn_i)
        targets_set.add((g.source, g.resource_kind, sn_i))
    if not sources:
        return {
            "mode": "full",
            "trigger": "patrol_recheck",
            "plan_origin": plan_origin,
            "policy_version": TARGETED_POLICY_VERSION,
        }
    return {
        "mode": "targeted",
        "sources": sorted(sources),
        "seasons": sorted(seasons),
        "resource_kinds": sorted(resource_kinds),
        "targets": [
            {"source": s, "resource_kind": rk, "season_number": sn}
            for s, rk, sn in sorted(targets_set)
        ],
        "trigger": "patrol_recheck",
        "plan_origin": plan_origin,
        "policy_version": TARGETED_POLICY_VERSION,
        "sampled_in": bool(sampled_in),
    }

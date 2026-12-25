from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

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
    WorkVerificationFact,
    utcnow,
)
from app.services.fusion import compute_next_check_at
from app.sources.base import is_source_enabled

GAP_STATUS_OPEN = "open"
GAP_STATUS_PAUSED = "paused"
GAP_STATUS_RESOLVED = "resolved"
VERIFICATION_EVIDENCE_VERSION = "v1"
TARGETED_POLICY_VERSION = "v2"
DEFAULT_VERIFICATION_TTL_HOURS = 24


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
    if targeted_mode not in ("observe", "active"):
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

    # 解析精确 (source, resource_kind, season_number) 元组
    raw_scope_targets: list[tuple[str, str, int]] = []
    if has_scope_sources and isinstance(scope_dict.get("targets"), list):
        for t_obj in scope_dict["targets"]:
            if isinstance(t_obj, dict) and t_obj.get("source"):
                t_s = str(t_obj["source"]).strip().lower()
                t_rk = str(t_obj.get("resource_kind") or "work_meta").strip().lower()
                t_sn_raw = t_obj.get("season_number", -1)
                t_sn = int(t_sn_raw) if isinstance(t_sn_raw, int) and not isinstance(t_sn_raw, bool) else -1
                raw_scope_targets.append((t_s, t_rk, t_sn))

    # 自动巡检任务需在实时配置下通过抽样门槛才可激活定向范围；切回 observe 或未中抽样时自动退回观察策略
    auto_patrol_narrow_allowed = (
        plan_origin == "auto_patrol"
        and effective_targeted_mode == "active"
        and not force_all_seasons
        and not is_first_ingest
        and not is_work_airing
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
    调度器与 Worker 共用的“本轮可执行判断”纯函数（4.2 节 + v1.2.12 H5/H10 + v1.2.13 T2）：
    - 同时识别作品级绑定与单季级绑定（避免调度器与 Worker 判断分裂）；
    - H10/T2 联动：mapping 低置信退避缺口若作品标题/年份已变更或已绑定对应外部链接，立即解除 next_allowed_at 退避允许执行；
    - 按 (source, resource_kind, season_number) 及子资源缺失字段映射真实所需操作集合；
    - 识别豆瓣恢复爬坡期的搜索间隔退避，避免未绑定作品在搜索节流窗口内批量空跑；
    - 豆瓣子资源支持按可用操作子集派发，仅当全部所需操作均冷却时才拦截。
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

        has_binding = (src in bound_work_sources) or (sn >= 1 and (sn, src) in season_bound) or (
            sn == -1 and any(bs_src == src for _, bs_src in season_bound)
        )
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
        req_ops: list[str] = []
        if src == "douban":
            if rk == "subresources":
                req_ops = extract_douban_subresource_ops(g)
            elif not has_binding:
                req_ops = ["douban_search"]
            else:
                req_ops = ["douban_subject"]
        elif src == "neodb":
            req_ops = ["neodb_fetch_uuid" if has_binding else "neodb_fetch_external"]
        elif src == "bangumi":
            req_ops = ["bangumi_subject" if has_binding else "bangumi_search"]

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
    now: datetime | None = None,
) -> list[tuple[str, str, int]]:
    """
    外部绑定 ID、季列表或关键内容变更时，仅精确失效受影响范围的跨轮验证事实（D1）：
    - 某来源绑定外部 ID 发生变化 -> 仅失效该来源事实，不影响其他已验证来源；
    - 此前为 no_match_confirmed 但作品片名/年份签名变化 -> 仅失效该 no_match 事实允许重搜；
    - 季列表移除/变更 -> 仅失效对应季事实。
    """
    ts = now or utcnow()
    ext_map = {str(k): str(v) for k, v in (bound_external_ids or {}).items() if v}
    ext_map.setdefault("tmdb", str(work.tmdb_id))
    title_year_sig = hashlib.sha256(
        f"{work.title or ''}|{work.original_title or ''}|{work.release_year or ''}".encode("utf-8")
    ).hexdigest()[:24]
    seasons_set = {int(x) for x in (work.seasons_present or []) if isinstance(x, int)}

    facts = list(
        (await session.scalars(select(WorkVerificationFact).where(WorkVerificationFact.work_id == work.id))).all()
    )
    invalidated: list[tuple[str, str, int]] = []
    for f in facts:
        if f.outcome not in ("verified", "no_match_confirmed"):
            continue
        cur_bound = ext_map.get(f.source, "")
        stale = False
        if f.season_number == -1:
            if f.outcome == "verified" and f.bound_external_id and cur_bound and f.bound_external_id != cur_bound:
                stale = True
            elif f.outcome == "no_match_confirmed" and (cur_bound or (f.content_sig and f.content_sig != title_year_sig)):
                stale = True
        elif f.season_number >= 0 and seasons_set and f.season_number not in seasons_set:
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
            created_at=ts,
            updated_at=ts,
            resolved_at=None,
        )
        session.add(row)
        await session.flush()
        return row, status == GAP_STATUS_OPEN

    was_resolved = row.status == GAP_STATUS_RESOLVED
    row.status = status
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
    day_key = today_cst().isoformat()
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
    douban_season_subject_ids: dict[int, str] | None = None,
    bound_external_ids: dict[str, str] | None = None,
    protection_deferred_sources: dict[str, dict[str, Any]] | None = None,
    protection_deferred_seasons: dict[str, dict[int, dict[str, Any]]] | None = None,
    existing_valid_sources: set[str] | None = None,
    valid_old_subresources_by_season: dict[int, set[str]] | None = None,
    no_match_cache_reused_sources: set[str] | None = None,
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
    retry_after_map = error_retry_after or {}
    no_match_set = set(no_match_sources or set())
    bgm_sub_gaps = list(bangumi_subresource_gaps or [])
    ext_map = {str(k): str(v) for k, v in (bound_external_ids or {}).items() if v}
    ext_map.setdefault("tmdb", str(work.tmdb_id))
    title_year_sig = hashlib.sha256(
        f"{work.title or ''}|{work.original_title or ''}|{work.release_year or ''}".encode("utf-8")
    ).hexdigest()[:24]
    valid_until_dt = ts + timedelta(hours=max(1, int(verification_ttl_hours)))

    await invalidate_stale_verification_facts(session, work=work, bound_external_ids=ext_map, now=ts)

    existing_gaps = list((await session.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == work.id))).all())
    existing_gap_by_key: dict[tuple[str, str, int], WorkRecheckGap] = {
        (str(g.source), str(g.resource_kind), int(g.season_number)): g for g in existing_gaps
    }
    valid_srcs_set = set(existing_valid_sources or set())
    valid_old_sub_map: dict[int, set[str]] = {
        int(k): {str(x) for x in (v or set())}
        for k, v in (valid_old_subresources_by_season or {}).items()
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
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source=src,
            resource_kind="work_meta",
            season_number=-1,
            reason="deferred_protection" if is_prot_err else "source_error_or_cooldown",
            status=GAP_STATUS_OPEN,
            next_allowed_at=ra_at,
            last_error=err_str,
            bump_attempt=not is_prot_err,
            now=ts,
        )
        if opened:
            opened_cnt += 1
        if not is_prot_err:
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

    for src, snums in failed_seasons.items():
        if not _is_source_active_for_work(sources_cfg, src, is_anime=is_anime):
            continue
        ra_at = retry_after_map.get(src) or rate_circuit_manager.get_source_cooldown_until(src)
        for sn in sorted(set(int(x) for x in snums)):
            err_s = str((errors.get(f"{src}_seasons") or {}).get(str(sn)) or "")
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
                bump_attempt=True,
                now=ts,
            )
            if opened:
                opened_cnt += 1
            await upsert_verification_fact(
                session,
                work_id=work.id,
                source=src,
                resource_kind="season",
                season_number=sn,
                outcome="error",
                bound_external_id=ext_map.get(src, ""),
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
                # v1.2.13 T1：同一绑定已有未过期的有效旧子资源且此前无开放子资源缺口时，单次保护或预算暂缓不开新缺口，仅记录下次复验时间
                if is_prot_or_budget_tag and (fld_k in valid_old_fields) and not had_open_sub_gap:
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
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source="bangumi",
            resource_kind="subresources",
            season_number=-1,
            reason="bangumi_subresources_incomplete",
            status=GAP_STATUS_OPEN,
            next_allowed_at=ra_bgm,
            last_error=",".join(bgm_sub_gaps)[:300],
            bump_attempt=True,
            now=ts,
        )
        if opened:
            opened_cnt += 1

    for sn in sorted(dispute_seasons):
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source="tmdb",
            resource_kind="episode_dispute",
            season_number=int(sn),
            reason="episode_count_dispute",
            status=GAP_STATUS_OPEN,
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
            # 仅销账本轮实际评估过且无缺失子资源的季号（补首季绝不误销第二季子资源缺口）
            eval_sub_seasons = (
                set(douban_subresources_evaluated_seasons)
                if douban_subresources_evaluated_seasons is not None
                else ({-1} | set(fetched_seasons_ok.get("douban") or set()))
            )
            for ev_sn in sorted(eval_sub_seasons):
                if ev_sn not in effective_db_sub_by_season and not (ev_sn in db_sub_by_season and preserved_subresource_fields):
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
                if await resolve_work_gap(session, work_id=work.id, source=src, resource_kind="season", season_number=int(sn), now=ts):
                    resolved_cnt += 1
                await upsert_verification_fact(
                    session,
                    work_id=work.id,
                    source=src,
                    resource_kind="season",
                    season_number=int(sn),
                    outcome="verified",
                    bound_external_id=ext_map.get(src, ""),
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

    preserved_defer_next_at = min(preserved_defer_candidates) if preserved_defer_candidates else None
    return {
        "open_gaps": open_gaps,
        "paused_gaps": paused_gaps,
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
) -> datetime:
    """
    分开排期（3.4 节第 2 条）：
    - 在播/播后 20 分钟检查、常规保鲜与每个活跃缺口独立计算；
    - 每个活跃缺口取 max(常规复核计划时间, gap.next_allowed_at, 上游冷却截止) + 有限确定性错峰；
    - 作品取所有可执行事项的最早时刻；
    - 若作品所有缺口均已 paused 且非在播/待播，拉长到保鲜周期避免调度器反复空转。
    """
    ref_now = now or datetime.now(timezone.utc)
    # 常规低优复核支持 0–60 分钟 5 分钟分桶确定性错峰（原方案 P0-3），在播追更与 202 检查保持短错峰不推迟
    max_stagger_min = max(15, min(120, int(scheduler_cfg.get("recheck_stagger_max_minutes", 60))))
    h_stagger = int.from_bytes(hashlib.blake2b(f"stagger:{int(work.tmdb_id or 0)}".encode("utf-8"), digest_size=2).digest(), "big")
    bucket_count = max(1, max_stagger_min // 5)
    recheck_stagger = timedelta(minutes=(h_stagger % bucket_count) * 5 + (int(work.tmdb_id or 0) % 5))
    short_stagger = timedelta(minutes=(int(work.tmdb_id or 0) * 7) % 15)

    base_next = compute_next_check_at(work, seasons, scheduler_cfg)
    statuses = {s.season_broadcast_status for s in seasons if s.season_number > 0}
    is_airing_or_returning = ("airing" in statuses) or (work.work_status == "returning")

    if not open_gaps:
        if work.needs_recheck and not is_airing_or_returning:
            # 所有缺口均处于 paused（例如仅缺已禁用源）：不再按 12h 频繁到期空转，改按低频检查
            ended_d = max(7, int(scheduler_cfg.get("ended_refresh_days", 45)))
            return ref_now + timedelta(days=min(ended_d, 14)) + recheck_stagger
        return base_next

    recheck_h = max(1, int(scheduler_cfg.get("recheck_interval_hours", 12)))
    gap_candidates: list[datetime] = []
    for g in open_gaps:
        # 202 处理中与短冷却缺口按更合理的延后时间排期，其余按保守复核间隔 + 0~60m 分桶错峰
        if g.resource_kind == "accepted_pending":
            plan_dt = ref_now + timedelta(minutes=20)
            use_stagger = short_stagger
        else:
            plan_dt = ref_now + timedelta(hours=recheck_h)
            use_stagger = short_stagger if is_airing_or_returning else recheck_stagger
        earliest_allowed = plan_dt
        if g.next_allowed_at is not None:
            na_utc = (
                g.next_allowed_at.replace(tzinfo=timezone.utc)
                if g.next_allowed_at.tzinfo is None
                else g.next_allowed_at.astimezone(timezone.utc)
            )
            if g.resource_kind == "accepted_pending":
                earliest_allowed = max(ref_now + timedelta(minutes=10), na_utc)
            else:
                earliest_allowed = max(earliest_allowed, na_utc)
        src_cd = rate_circuit_manager.get_source_cooldown_until(g.source) if g.source in ALLOWED_SOURCES else None
        if src_cd is not None:
            earliest_allowed = max(earliest_allowed, src_cd)
        gap_candidates.append(earliest_allowed + use_stagger)

    earliest_gap_dt = min(gap_candidates)
    if is_airing_or_returning:
        # 在播追更或播后 20 分钟检查优先不被某个慢源阻塞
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

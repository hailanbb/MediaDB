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
DEFAULT_VERIFICATION_TTL_HOURS = 24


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
    bound_external_ids: dict[str, str] | None = None,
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

    for err_key, err_val in errors.items():
        if err_key.endswith("_seasons"):
            continue
        src = err_key if err_key in ALLOWED_SOURCES else "unknown"
        if not _is_source_active_for_work(sources_cfg, src, is_anime=is_anime):
            continue
        ra_at = retry_after_map.get(src) or rate_circuit_manager.get_source_cooldown_until(src)
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source=src,
            resource_kind="work_meta",
            season_number=-1,
            reason="source_error_or_cooldown",
            status=GAP_STATUS_OPEN,
            next_allowed_at=ra_at,
            last_error=str(err_val),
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
            outcome="error",
            bound_external_id=ext_map.get(src, ""),
            content_sig=title_year_sig,
            next_allowed_at=ra_at,
            detail=str(err_val),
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
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source=src,
            resource_kind="mapping",
            season_number=-1,
            reason="low_confidence_match",
            status=GAP_STATUS_OPEN,
            last_error=f"候选置信度不足 ({len(cands)}项)",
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

    if douban_subresource_gaps and _is_source_active_for_work(sources_cfg, "douban", is_anime=is_anime):
        ra_at = rate_circuit_manager.get_source_cooldown_until("douban")
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source="douban",
            resource_kind="subresources",
            season_number=-1,
            reason="douban_subresources_incomplete",
            status=GAP_STATUS_OPEN,
            next_allowed_at=ra_at,
            last_error=",".join(douban_subresource_gaps)[:300],
            bump_attempt=True,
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
        if src == "douban" and not douban_subresource_gaps and _src_evaluated_rkind("douban", "subresources"):
            if await resolve_work_gap(session, work_id=work.id, source="douban", resource_kind="subresources", season_number=-1, now=ts):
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
    stagger_minutes = (int(work.tmdb_id or 0) * 7) % 25
    stagger = timedelta(minutes=stagger_minutes)

    base_next = compute_next_check_at(work, seasons, scheduler_cfg)
    statuses = {s.season_broadcast_status for s in seasons if s.season_number > 0}
    is_airing_or_returning = ("airing" in statuses) or (work.work_status == "returning")

    if not open_gaps:
        if work.needs_recheck and not is_airing_or_returning:
            # 所有缺口均处于 paused（例如仅缺已禁用源）：不再按 12h 频繁到期空转，改按低频检查
            ended_d = max(7, int(scheduler_cfg.get("ended_refresh_days", 45)))
            return ref_now + timedelta(days=min(ended_d, 14)) + stagger
        return base_next

    recheck_h = max(1, int(scheduler_cfg.get("recheck_interval_hours", 12)))
    gap_candidates: list[datetime] = []
    for g in open_gaps:
        # 202 处理中与短冷却缺口按更合理的延后时间排期，其余按保守复核间隔
        if g.resource_kind == "accepted_pending":
            plan_dt = ref_now + timedelta(minutes=20)
        else:
            plan_dt = ref_now + timedelta(hours=recheck_h)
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
        gap_candidates.append(earliest_allowed + stagger)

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
) -> dict[str, Any]:
    """
    根据当前未冷却的活跃缺口构造精准定向任务范围 target_scope（D2）：
    - 保存 (source, resource_kind, season_number) 精确元组列表 targets，杜绝将来源集合与季集合笛卡尔积相乘；
    - 同时保留兼容字段 sources / seasons / resource_kinds。
    """
    if is_airing or not open_gaps:
        return {"mode": "full", "trigger": "patrol_airing" if is_airing else "patrol_recheck"}
    cooling = cooling_sources or set()
    sources: set[str] = set()
    seasons: set[int] = set()
    resource_kinds: set[str] = set()
    targets_set: set[tuple[str, str, int]] = set()
    for g in open_gaps:
        if g.source == "unknown":
            return {"mode": "full", "trigger": "patrol_recheck"}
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
        return {"mode": "full", "trigger": "patrol_recheck"}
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
    }

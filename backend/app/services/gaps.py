from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import redact_sensitive_text
from app.core.text_utils import today_cst
from app.db.init_db import ALLOWED_SOURCES, get_setting_value, set_setting_value
from app.db.models import Season, Work, WorkRecheckGap, utcnow
from app.services.fusion import compute_next_check_at
from app.sources.base import is_source_enabled

GAP_STATUS_OPEN = "open"
GAP_STATUS_PAUSED = "paused"
GAP_STATUS_RESOLVED = "resolved"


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
    now: datetime | None = None,
) -> bool:
    """仅当对应来源和资源真实执行并验证成功时关闭缺口；返回是否实际从 open/paused 转为 resolved"""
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
) -> None:
    """按北京时间自然日持久化净消化指标（新增/重开、真实关闭缺口、去重真实恢复作品，历史未知不追认）"""
    if opened_gaps <= 0 and resolved_gaps <= 0 and work_recovered_id is None:
        return
    day_key = today_cst().isoformat()
    cur = dict(await get_setting_value(session, "healing_net_metrics") or {})
    if cur.get("day_cst") != day_key:
        cur = {
            "day_cst": day_key,
            "opened_gaps": 0,
            "resolved_gaps": 0,
            "recovered_work_ids": [],
            "recovered_works_count": 0,
        }
    cur["opened_gaps"] = int(cur.get("opened_gaps") or 0) + max(0, int(opened_gaps))
    cur["resolved_gaps"] = int(cur.get("resolved_gaps") or 0) + max(0, int(resolved_gaps))
    rec_ids = [int(x) for x in (cur.get("recovered_work_ids") or [])]
    if work_recovered_id is not None and int(work_recovered_id) not in rec_ids:
        rec_ids.append(int(work_recovered_id))
        # 防列表过大，保留最近 5000 个去重 ID，计数单独维护
        if len(rec_ids) > 5000:
            rec_ids = rec_ids[-5000:]
        cur["recovered_work_ids"] = rec_ids
        cur["recovered_works_count"] = int(cur.get("recovered_works_count") or 0) + 1
    cur["updated_at"] = utcnow().isoformat()
    await set_setting_value(session, "healing_net_metrics", cur)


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
    now: datetime | None = None,
) -> dict[str, Any]:
    """
    核心复核缺口状态机（彻底消灭误清、禁用源误销账与子资源失败漏报）：
    1. 未启用/跳过/未验证的源绝不算作已恢复；
    2. 禁用源的遗留缺口转 paused（保留记录不销账，但调度器不占活跃复核预算）；
    3. 仅真实执行且验证通过的 (source, resource_kind, season_number) 才标记 resolved；
    4. 记录精确的净消化指标（新增缺口、真实关闭缺口、作品从有缺口到完全清零的唯一恢复数）。
    """
    ts = now or utcnow()
    retry_after_map = error_retry_after or {}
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

    # 1. 记录本轮各类失败/未解决缺口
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

    for src, snums in failed_seasons.items():
        if not _is_source_active_for_work(sources_cfg, src, is_anime=is_anime):
            continue
        ra_at = retry_after_map.get(src) or rate_circuit_manager.get_source_cooldown_until(src)
        for sn in sorted(set(int(x) for x in snums)):
            _, opened = await upsert_work_gap(
                session,
                work_id=work.id,
                source=src,
                resource_kind="season",
                season_number=sn,
                reason="season_fetch_failed",
                status=GAP_STATUS_OPEN,
                next_allowed_at=ra_at,
                last_error=str((errors.get(f"{src}_seasons") or {}).get(str(sn)) or ""),
                bump_attempt=True,
                now=ts,
            )
            if opened:
                opened_cnt += 1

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

    if neodb_accepted_pending and _is_source_active_for_work(sources_cfg, "neodb", is_anime=is_anime):
        _, opened = await upsert_work_gap(
            session,
            work_id=work.id,
            source="neodb",
            resource_kind="accepted_pending",
            season_number=-1,
            reason="neodb_202_processing",
            status=GAP_STATUS_OPEN,
            next_allowed_at=ts + timedelta(minutes=15),
            last_error="NeoDB 返回 202 Accepted 处理中，等待延后核验",
            bump_attempt=True,
            now=ts,
        )
        if opened:
            opened_cnt += 1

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

    # 2. 仅关闭本轮真实执行并验证通过的缺口
    for src in verified_sources:
        if src in errors:
            continue
        if await resolve_work_gap(session, work_id=work.id, source=src, resource_kind="work_meta", season_number=-1, now=ts):
            resolved_cnt += 1
        if src not in unmatched_candidates:
            if await resolve_work_gap(session, work_id=work.id, source=src, resource_kind="mapping", season_number=-1, now=ts):
                resolved_cnt += 1
        if src == "neodb" and not neodb_accepted_pending:
            if await resolve_work_gap(session, work_id=work.id, source="neodb", resource_kind="accepted_pending", season_number=-1, now=ts):
                resolved_cnt += 1
        if src == "douban" and not douban_subresource_gaps:
            if await resolve_work_gap(session, work_id=work.id, source="douban", resource_kind="subresources", season_number=-1, now=ts):
                resolved_cnt += 1

    for src, ok_seasons in fetched_seasons_ok.items():
        failed_set = set(failed_seasons.get(src) or [])
        for sn in ok_seasons:
            if sn not in failed_set:
                if await resolve_work_gap(session, work_id=work.id, source=src, resource_kind="season", season_number=int(sn), now=ts):
                    resolved_cnt += 1

    for sn in resolved_dispute_seasons:
        if sn not in dispute_seasons:
            if await resolve_work_gap(session, work_id=work.id, source="tmdb", resource_kind="episode_dispute", season_number=int(sn), now=ts):
                resolved_cnt += 1

    # 3. 同步未启用/非适用源缺口：禁用源置为 paused（绝不销账为 resolved！）；重新启用源自动恢复 open
    all_gaps = list((await session.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == work.id))).all())
    for g in all_gaps:
        if g.status == GAP_STATUS_RESOLVED:
            continue
        if g.source == "unknown" and g.resource_kind == "legacy_unclassified":
            # 只有全部适用源都启用、都已在本轮真实验证且无新增缺口时，才能关闭来源待确认的历史标记
            if disabled_applicable:
                g.status = GAP_STATUS_PAUSED
                g.last_error = f"存在已禁用源({','.join(sorted(disabled_applicable))})，历史复核标记暂停不销账"
                g.updated_at = ts
            elif enabled_applicable.issubset(verified_sources) and not errors and not failed_seasons and not unmatched_candidates and not douban_subresource_gaps and not neodb_accepted_pending and not dispute_seasons:
                g.status = GAP_STATUS_RESOLVED
                g.last_verified_at = ts
                g.resolved_at = ts
                g.next_allowed_at = None
                g.last_error = ""
                g.updated_at = ts
                resolved_cnt += 1
            else:
                g.status = GAP_STATUS_OPEN
                g.updated_at = ts
            continue

        if g.source == "bangumi" and not is_anime:
            # 非动漫作品不再适用 Bangumi，安全关闭历史 Bangumi 缺口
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
    """根据当前未冷却的活跃缺口构造定向任务范围 target_scope"""
    if is_airing or not open_gaps:
        return {"mode": "full", "trigger": "patrol_airing" if is_airing else "patrol_recheck"}
    cooling = cooling_sources or set()
    sources: set[str] = set()
    seasons: set[int] = set()
    resource_kinds: set[str] = set()
    for g in open_gaps:
        if g.source == "unknown":
            return {"mode": "full", "trigger": "patrol_recheck"}
        if g.source in cooling:
            continue
        sources.add(g.source)
        resource_kinds.add(g.resource_kind)
        if g.season_number >= 0:
            seasons.add(int(g.season_number))
        if g.resource_kind == "episode_dispute":
            sources.update({"tmdb", "douban"})
    if not sources:
        return {"mode": "full", "trigger": "patrol_recheck"}
    return {
        "mode": "targeted",
        "sources": sorted(sources),
        "seasons": sorted(seasons),
        "resource_kinds": sorted(resource_kinds),
        "trigger": "patrol_recheck",
    }

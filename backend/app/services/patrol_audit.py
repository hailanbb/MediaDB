"""按巡检周期计算审计数据。HTTP 看板只消费调度器心跳，不重新扫描明细。"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
import hashlib
from math import ceil
from typing import Any

from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    EmbyGateDecisionReceipt, IngestJobItem, SystemSetting, Work, WorkRecheckGap, WorkStateEvent,
)


def _elapsed(now: datetime, stamp: datetime) -> int:
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return max(0, int((now - stamp).total_seconds()))


async def last_batch_audit(session: AsyncSession, now: datetime) -> dict[str, Any] | None:
    r = await session.scalar(
        select(EmbyGateDecisionReceipt)
        .where(EmbyGateDecisionReceipt.enqueued_count > 0)
        .order_by(EmbyGateDecisionReceipt.consumed_at.desc()).limit(1)
    )
    if not r:
        return None
    counts: Counter[str] = Counter()
    ready = 0
    if r.job_id:
        items = await session.execute(
            select(IngestJobItem.status, Work.sync_status, Work.needs_recheck)
            .select_from(IngestJobItem)
            .outerjoin(Work, and_(Work.media_type == IngestJobItem.media_type, Work.tmdb_id == IngestJobItem.tmdb_id))
            .where(IngestJobItem.job_id == r.job_id)
        )
        for status, sync, recheck in items:
            counts[status] += 1
            ready += int(sync == "ready" and recheck is False)
    settled = sum(counts[k] for k in ("succeeded", "partial", "failed", "skipped"))
    matched = bool(r.job_id) and sum(counts.values()) == r.enqueued_count
    return {
        "decision_id": r.decision_id, "job_id": r.job_id, "enqueued": r.enqueued_count,
        "allowed": r.allowed_batch, "age_seconds": _elapsed(now, r.consumed_at),
        "counts": dict(counts), "settled": settled, "matched": matched,
        "settled_pct": round(settled * 100 / r.enqueued_count, 2) if matched else None,
        "strict_ready_now": ready if matched else None,
    }


async def collect_post_recovery_relapse(session: AsyncSession, now: datetime) -> dict[str, Any]:
    """
    v1.2.18 P0-3：独立口径计算恢复后 24h / 72h 去重作品复发率。
    - 仅将已完成完整 24h / 72h 观察窗的恢复作品计入分母；
    - 尚未满足完整观察期的作品单列为 insufficient_observation_works，严禁补零稀释。
    """
    since_72h = now - timedelta(hours=96)
    ev_rows = (
        await session.execute(
            select(
                WorkStateEvent.work_id,
                WorkStateEvent.event_type,
                WorkStateEvent.created_at,
                WorkStateEvent.category_group,
                WorkStateEvent.trigger_type,
            )
            .where(
                WorkStateEvent.work_id.is_not(None),
                WorkStateEvent.created_at >= since_72h,
                WorkStateEvent.created_at <= now,
                WorkStateEvent.event_type.in_(("recover", "reopen")),
            )
            .order_by(WorkStateEvent.created_at.asc(), WorkStateEvent.id.asc())
        )
    ).all()

    recovers_by_work: dict[int, list[tuple[datetime, str, str]]] = {}
    reopens_by_work: dict[int, list[datetime]] = {}
    for wid, etype, created_at, cat, trig in ev_rows:
        if wid is None or created_at is None:
            continue
        ts = created_at if created_at.tzinfo is not None else created_at.replace(tzinfo=timezone.utc)
        if etype == "recover":
            recovers_by_work.setdefault(int(wid), []).append((ts, str(cat or "tv"), str(trig or "")))
        elif etype == "reopen":
            reopens_by_work.setdefault(int(wid), []).append(ts)

    out: dict[str, Any] = {}
    for hours in (24, 72):
        win = timedelta(hours=hours)
        cutoff = now - win
        eligible_works = 0
        relapsed_works = 0
        insufficient_obs = 0
        by_cat: dict[str, dict[str, int]] = {}
        for wid, recs in recovers_by_work.items():
            # 取该作品最早进入完整观察窗的恢复时刻；若最近恢复未满窗口则单列观察不足
            eligible_rec = next((r for r in recs if r[0] <= cutoff), None)
            if eligible_rec is None:
                if any(r[0] > cutoff for r in recs):
                    insufficient_obs += 1
                continue
            rec_ts, cat, _trig = eligible_rec
            eligible_works += 1
            reopen_list = reopens_by_work.get(wid) or []
            did_relapse = any(rec_ts < rt <= rec_ts + win for rt in reopen_list)
            if did_relapse:
                relapsed_works += 1
            cb = by_cat.setdefault(cat, {"eligible": 0, "relapsed": 0})
            cb["eligible"] += 1
            if did_relapse:
                cb["relapsed"] += 1
        out[f"{hours}h"] = {
            "eligible_works": eligible_works,
            "relapsed_works": relapsed_works,
            "relapse_rate": round(relapsed_works / eligible_works, 4) if eligible_works > 0 else None,
            "insufficient_observation_works": insufficient_obs,
            "by_category": by_cat,
        }
    return out


async def collect_patrol_audit(session: AsyncSession, adj: dict[str, Any], now: datetime) -> dict[str, Any]:
    rows = await session.execute(
        select(
            WorkRecheckGap.work_id,
            WorkRecheckGap.source,
            WorkRecheckGap.resource_kind,
            WorkRecheckGap.reason,
            WorkRecheckGap.opened_at,
            WorkRecheckGap.created_at,
            WorkRecheckGap.next_allowed_at,
        )
        .join(Work, Work.id == WorkRecheckGap.work_id)
        .where(Work.is_demo.is_(False), WorkRecheckGap.status == "open")
    )
    ages: dict[str, list[int]] = {"subresources": [], "other": []}
    first_opened_ages: dict[str, list[int]] = {"subresources": [], "core": []}
    round_opened_ages: dict[str, list[int]] = {"subresources": [], "core": []}
    runnable_core_waits: list[int] = []
    protection_deferred_cnt = 0
    future_gated_cnt = 0
    core_work_ids: set[int] = set()
    fallback = 0
    for wid, _src, kind, reason_s, opened, created, next_allowed in rows:
        fallback += int(opened is None)
        is_sub = kind == "subresources"
        ages["subresources" if is_sub else "other"].append(_elapsed(now, opened or created))
        first_opened_ages["subresources" if is_sub else "core"].append(_elapsed(now, created))
        if opened is not None:
            round_opened_ages["subresources" if is_sub else "core"].append(_elapsed(now, opened))
        if not is_sub:
            core_work_ids.add(int(wid))
            na_u = (
                (next_allowed if next_allowed.tzinfo is not None else next_allowed.replace(tzinfo=timezone.utc))
                if next_allowed is not None
                else None
            )
            if reason_s == "deferred_protection":
                protection_deferred_cnt += 1
            elif na_u is not None and na_u > now:
                future_gated_cnt += 1
            else:
                base_ref = opened or created
                base_u = base_ref if base_ref.tzinfo is not None else base_ref.replace(tzinfo=timezone.utc)
                eff_runnable_since = max(base_u, na_u) if na_u is not None else base_u
                runnable_core_waits.append(_elapsed(now, eff_runnable_since))

    def _p95(arr: list[int]) -> int | None:
        return sorted(arr)[ceil(len(arr) * 0.95) - 1] if arr else None

    p95 = {k: _p95(v) for k, v in ages.items()}
    cohort_digest = (
        hashlib.sha256(",".join(str(x) for x in sorted(core_work_ids)).encode("utf-8")).hexdigest()[:16]
        if core_work_ids
        else ""
    )

    events = await session.execute(
        select(WorkStateEvent.trigger_type, WorkStateEvent.source, WorkStateEvent.reason, func.count())
        .where(WorkStateEvent.created_at >= now - timedelta(hours=1),
               WorkStateEvent.created_at <= now, WorkStateEvent.event_type == "reopen")
        .group_by(WorkStateEvent.trigger_type, WorkStateEvent.source, WorkStateEvent.reason)
        .order_by(func.count().desc())
    )
    groups = [{"trigger": t, "source": s, "reason": reason, "count": n} for t, s, reason, n in events]
    relapse_stats = await collect_post_recovery_relapse(session, now)
    audit = {
        "sampled_at": now.isoformat(),
        "gap_age_p95_seconds": p95,
        "age_fallbacks": fallback,
        "gap_age_breakdown": {
            "first_opened_p95_seconds": {k: _p95(v) for k, v in first_opened_ages.items()},
            "current_round_opened_p95_seconds": {k: _p95(v) for k, v in round_opened_ages.items()},
            "current_round_missing_opened_at": fallback,
            "runnable_core_wait_p95_seconds": _p95(runnable_core_waits),
            "runnable_core_gaps_count": len(runnable_core_waits),
            "protection_deferred_core_count": protection_deferred_cnt,
            "future_gated_core_count": future_gated_cnt,
            "core_cohort_works_count": len(core_work_ids),
            "core_cohort_fingerprint": cohort_digest,
        },
        "reopened_1h": sum(x["count"] for x in groups),
        "reopen_primary_reasons": groups[:12],
        "post_recovery_relapse": relapse_stats,
        "last_release": await last_batch_audit(session, now),
    }

    # 首次实测作基准，跨容器重启复用。中途升级不虚构零点库存。
    daily = adj.get("net_healing_today") or {}
    day = daily.get("day_cst")
    if not day or any(type(daily.get(k)) is not int for k in ("opened_gaps", "resolved_gaps")):
        return audit
    if not all(type(adj.get(k)) is int for k in ("open_gaps_total", "paused_gaps_total")):
        return audit
    key = "patrol_gap_baseline"
    baseline = await session.get(SystemSetting, key)
    total = adj["open_gaps_total"] + adj["paused_gaps_total"]
    if baseline is None or baseline.value.get("day") != day:
        sample = {"day": day, "at": now.isoformat(), "unresolved": total,
                  "opened": daily["opened_gaps"], "resolved": daily["resolved_gaps"]}
        if baseline is None:
            session.add(SystemSetting(key=key, value=sample))
        else:
            baseline.value = sample
        await session.flush()
        audit["gap_flow"] = {"baseline": sample, "difference": None}
    else:
        start = baseline.value
        expected = (start["unresolved"] + daily["opened_gaps"] - start["opened"]
                    - daily["resolved_gaps"] + start["resolved"])
        audit["gap_flow"] = {"baseline": start, "expected": expected, "difference": total - expected}
    return audit

"""按巡检周期计算审计数据。HTTP 看板只消费调度器心跳，不重新扫描明细。"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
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


async def collect_patrol_audit(session: AsyncSession, adj: dict[str, Any], now: datetime) -> dict[str, Any]:
    rows = await session.execute(
        select(WorkRecheckGap.resource_kind, WorkRecheckGap.opened_at, WorkRecheckGap.created_at)
        .join(Work, Work.id == WorkRecheckGap.work_id)
        .where(Work.is_demo.is_(False), WorkRecheckGap.status == "open")
    )
    ages: dict[str, list[int]] = {"subresources": [], "other": []}
    fallback = 0
    for kind, opened, created in rows:
        fallback += int(opened is None)
        ages["subresources" if kind == "subresources" else "other"].append(_elapsed(now, opened or created))
    p95 = {k: sorted(v)[ceil(len(v)*0.95)-1] if v else None for k, v in ages.items()}

    events = await session.execute(
        select(WorkStateEvent.trigger_type, WorkStateEvent.source, WorkStateEvent.reason, func.count())
        .where(WorkStateEvent.created_at >= now - timedelta(hours=1),
               WorkStateEvent.created_at <= now, WorkStateEvent.event_type == "reopen")
        .group_by(WorkStateEvent.trigger_type, WorkStateEvent.source, WorkStateEvent.reason)
        .order_by(func.count().desc())
    )
    groups = [{"trigger": t, "source": s, "reason": reason, "count": n} for t, s, reason, n in events]
    audit = {
        "sampled_at": now.isoformat(), "gap_age_p95_seconds": p95, "age_fallbacks": fallback,
        "reopened_1h": sum(x["count"] for x in groups), "reopen_primary_reasons": groups[:12],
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

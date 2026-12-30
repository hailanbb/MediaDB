from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from app.core.limiter import SourceRateAndCircuitManager, _CircuitState
from app.db.models import Base, Work, WorkRecheckGap, WorkVerificationFact, utcnow
from app.services.gaps import reconcile_work_gaps_after_enrich
from app.services.ingest import _compute_tmdb_season_overview_sig, _is_tmdb_season_stable_skippable
from app.sources.tmdb import TMDBClient


def test_stable_season_requires_current_identity_and_evidence():
    now = utcnow()
    client = object.__new__(TMDBClient)

    def overview(sid=700, day="2025-01-01"):
        return client.normalize_tv({"id": 11, "name": "x", "seasons": [
            {"id": sid, "season_number": 2, "air_date": day, "episode_count": 2}
        ]})["seasons"][0]

    comp = {"complete": True, "last_complete_sync_at": now.isoformat(),
            "tmdb_overview_sig": _compute_tmdb_season_overview_sig(overview())}

    def check(ov, evidence=comp):
        return _is_tmdb_season_stable_skippable(
            2, existing_season_info={"season_broadcast_status": "finished", "pt_evidence": {"_completeness": evidence}},
            existing_tmdb_snap_norm={"episodes": [{"episode_number": 1}, {"episode_number": 2}]},
            tmdb_overview=ov, tmdb_gap_seasons=set(), dispute_gap_seasons=set(), now_utc=now,
        )[0]

    assert check(overview())
    for changed in (overview(701), overview(day="2025-01-02"), overview(None)):
        assert not check(changed)
    assert not check(overview(), {})
    for stamp in ("", "bad", (now + timedelta(days=1)).isoformat(), (now - timedelta(days=31)).isoformat()):
        assert not check(overview(), {**comp, "last_complete_sync_at": stamp})


@pytest.mark.parametrize("order", [(2, 3), (3, 2)])
async def test_independent_season_404(order):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        now = utcnow()
        deadlines = {2: now + timedelta(hours=24), 3: now + timedelta(hours=72)}
        async with AsyncSession(engine) as db:
            work = Work(title="test", media_type="tv", tmdb_id=1)
            db.add(work)
            await db.flush()
            await reconcile_work_gaps_after_enrich(
                db, work, sources_cfg={"sources": {"douban": {"enabled": True}}},
                is_anime=False, prior_needs_recheck=False, verified_sources={"tmdb"},
                errors={}, error_retry_after={"douban": deadlines[order[0]]},
                failed_seasons={"douban": list(order)}, fetched_seasons_ok={},
                unmatched_candidates={}, douban_subresource_gaps=[], neodb_accepted_pending=False,
                dispute_seasons=set(), resolved_dispute_seasons=set(),
                douban_season_subject_ids={2: "702", 3: "703"},
                douban_double_404_facts=[dict(season_number=sn, douban_id=str(700 + sn),
                                              hits=sn-1, until=deadlines[sn]) for sn in order], now=now)
            await db.commit()
        async with AsyncSession(engine) as db:
            for cls in (WorkVerificationFact, WorkRecheckGap):
                rows = (await db.scalars(select(cls).where(cls.source == "douban", cls.resource_kind == "season"))).all()
                assert {r.season_number: r.next_allowed_at for r in rows} == deadlines
                if cls is WorkVerificationFact:
                    assert all(r.outcome == "double_404_backoff" and r.valid_until == r.next_allowed_at
                               and r.detail == f"double_404_hits={r.season_number-1}" for r in rows)
    finally:
        await engine.dispose()


def test_retry_after_is_a_lower_bound():
    m = SourceRateAndCircuitManager()
    now = utcnow()
    for seconds in (60, 600, 15):
        m.record_failure("neodb", "test", operation="neodb_fetch_uuid", status_code=429,
                         retry_after_at=now + timedelta(seconds=seconds))
    c = m._circuits["neodb"]
    assert c.operation_cooldowns["neodb_fetch_uuid"] >= now.timestamp() + 600
    assert c.op_429_ramp_until_epoch["neodb_fetch_uuid"] >= now.timestamp() + 780


def test_late_semantic_rejection_cannot_recover(monkeypatch):
    manager = SourceRateAndCircuitManager()
    op = "neodb_fetch_uuid"
    c = manager._circuits["neodb"] = _CircuitState(status="half_open", last_blocked_operation=op)
    published = []
    monkeypatch.setattr(manager, "_schedule_shared_recovery_publish", lambda *a, **k: published.append(a))
    manager.record_success("neodb", operation=op)
    manager.record_business_rejection("neodb", operation=op, reason="uuid_mismatch")
    assert not published and c.business_recoveries == 0 and c.pending_business_recovery_op == op
    assert c.operation_stats[op]["valid_ok"] == 0
    manager.record_success("neodb", operation=op)
    manager.confirm_business_success("neodb", operation=op)
    manager.confirm_business_success("neodb", operation=op)
    assert len(published) == c.business_recoveries == c.operation_stats[op]["valid_ok"] == 1


def test_undated_or_missing_count_is_not_confirmed_unbroadcast():
    for count, day, reason in [(0, None, "tmdb_empty"), (0, "not-a-date", "tmdb_empty"),
                               (None, "2030-01-01", "tmdb_empty"), (0, "2030-01-01", "tmdb_unbroadcast_empty_season")]:
        result = TMDBClient.validate_season_episodes_completeness(
            2, {}, {"episodes": []}, None, expected_episode_count=count,
            season_air_date=day, today_iso="2026-12-30")
        assert result == (False, reason)


def test_pilot_does_not_trim_sources():
    from app.services.gaps import resolve_targeted_ingest_decision

    for mode in ("pilot", "off"):
        plan = resolve_targeted_ingest_decision(
            media_type="tv", tmdb_id=1, sched_cfg={"targeted_ingest_mode": "active",
                                                 "tmdb_history_season_mode": mode},
            target_scope={"plan_origin": "auto_patrol", "mode": "targeted", "sources": ["douban"]},
            sources_filter=None, force_all_seasons=False, is_first_ingest=False, is_work_airing=False,
            open_gaps=[{"source": "douban", "resource_kind": "work_meta"}],
            reusable_verified_sources={"tmdb"}, has_tmdb_work_snap=True,
        )
        assert set(plan["allowed_sources"]) == {"tmdb", "douban", "neodb", "bangumi"}


async def test_redis_spacing_for_two_processes(monkeypatch):
    from types import SimpleNamespace
    from app.core import limiter

    class Slots:
        def __init__(self):
            self.ttl = {}

        async def get(self, key):
            return None

        async def set(self, key, value, *, nx, px):
            assert nx
            if key in self.ttl:
                return False
            self.ttl[key] = px
            return True

        async def pttl(self, key):
            return self.ttl[key]

    slots = Slots()
    monkeypatch.setattr(limiter, "get_settings", lambda: SimpleNamespace(redis_url="mock"))
    monkeypatch.setattr(limiter.cache, "_get_redis_client", lambda: slots)
    managers = [SourceRateAndCircuitManager() for _ in range(2)]
    for m in managers:
        m.update_policy("neodb", rate_per_sec=1, jitter_max_sec=0)
    await managers[0].acquire_lease("neodb", operation="neodb_fetch_uuid", defer_send_accounting=True)
    with pytest.raises(limiter.CircuitOpenError):
        await managers[1].acquire_lease("neodb", operation="neodb_fetch_uuid", max_wait_seconds=0.1)
    assert slots.ttl["mediadb:send-slot:neodb"] == 1000
    assert managers[1]._circuits["neodb"].sent_count == 0


def test_interrupted_scan_preserves_success(tmp_path, monkeypatch):
    from app.services import poster_storage as ps

    root = tmp_path / "posters"
    root.mkdir()
    monkeypatch.setattr(ps, "_posters_root", lambda: root)
    monkeypatch.setattr(ps, "_stats_persist_file", lambda: tmp_path / "snapshot.json")
    (root / "one").write_bytes(b"image")
    ps._apply_storage_delta(False, 1, 5)
    assert ps.needs_periodic_reconcile()
    assert ps.reconcile_storage_stats()["posters_count"] == 1
    before = (tmp_path / "snapshot.json").read_bytes()

    def fail(_):
        raise OSError("storage unavailable")

    with monkeypatch.context() as m:
        m.setattr(ps.os, "scandir", fail)
        partial = ps.reconcile_storage_stats()
        assert partial["read_errors"] == 1 and not partial["complete"]
        assert partial["posters_count"] == 1
    assert (tmp_path / "snapshot.json").read_bytes() == before


async def test_batch_accounting_and_restart_baseline():
    from app.db.models import EmbyGateDecisionReceipt, IngestJob, IngestJobItem
    from app.services.patrol_audit import collect_patrol_audit

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    now = utcnow()
    adj = {"net_healing_today": {"day_cst": "2026-12-30", "opened_gaps": 21, "resolved_gaps": 7},
           "open_gaps_total": 15, "paused_gaps_total": 1}
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with AsyncSession(engine) as db:
            db.add(IngestJob(id=1, job_name="test"))
            db.add(EmbyGateDecisionReceipt(decision_id="test", consumed_at=now, gate="pilot_ready",
                                           allowed_batch=2, enqueued_count=2, job_id=1))
            db.add(IngestJobItem(job_id=1, media_type="tv", tmdb_id=1, status="partial"))
            snap = await collect_patrol_audit(db, adj, now)
            from app.services.emby_sync import compute_emby_effective_release_allowance

            async def allowance():
                return await compute_emby_effective_release_allowance(
                    db, emby_cfg={"post_release_observe_hours": 0, "batch_release_limit": 5},
                    gate_decision={"decision_id": "next", "gate": "pilot_ready", "allowed_batch": 20,
                                   "sampled_at": now.isoformat(), "expires_at": (now + timedelta(minutes=10)).isoformat()},
                    eligible_count=30, gate_enforced=True, now_dt=now,
                )
            assert snap["last_release"]["settled_pct"] is None
            assert (await allowance())["allowed_count"] == 0
            assert snap["gap_flow"]["difference"] is None
            await db.commit()
        async with AsyncSession(engine) as db:
            db.add(IngestJobItem(job_id=1, media_type="tv", tmdb_id=2, status="succeeded"))
            db.add(Work(media_type="tv", tmdb_id=2, title="example", sync_status="ready"))
            adj["net_healing_today"]["resolved_gaps"] += 1
            adj["open_gaps_total"] -= 1
            snap = await collect_patrol_audit(db, adj, now)
            assert snap["last_release"]["settled_pct"] == 100
            assert (await allowance())["allowed_count"] == 5
            assert snap["last_release"]["strict_ready_now"] == 1
            assert snap["gap_flow"]["difference"] == 0
    finally:
        await engine.dispose()


def test_stale_response_does_not_confirm_recovery():
    m = SourceRateAndCircuitManager()
    op = "neodb_fetch_uuid"
    c = m._circuits["neodb"] = _CircuitState(status="half_open", last_blocked_operation=op)
    m.record_success("neodb", operation=op)
    c.generation += 1
    m.confirm_business_success("neodb", operation=op)
    assert c.business_recoveries == 0 and c.pending_business_recovery_op == op

"""v1.2.18 全量日志复盘专项优化回归测试（覆盖 P0-1 ~ P1-4 与附录 B 六组边界反例）。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from app.core import limiter
from app.core.limiter import CircuitOpenError, SourceRateAndCircuitManager, _CircuitState, rate_circuit_manager
from app.core.log_archiver import WeeklyRoleFileHandler, current_cst_week_key
from app.core.text_utils import TZ_CST
from app.db.init_db import build_default_runtime_config, build_default_sources_config
from app.db.models import (
    Base,
    DailyHealingStats,
    ExternalLink,
    Season,
    SourceSnapshot,
    SystemSetting,
    Work,
    WorkRecheckGap,
    WorkStateEvent,
    WorkVerificationFact,
    utcnow,
)
from app.services.emby_sync import EmbyClient, _upsert_staged_candidates_in_tx
from app.services.fusion import fuse_work_from_snapshots
from app.services.gaps import (
    GAP_STATUS_OPEN,
    capture_daily_opening_before_mutation,
    reconcile_daily_work_conservation,
    reconcile_work_gaps_after_enrich,
    record_work_state_event,
)
from app.services.patrol_audit import collect_patrol_audit, collect_post_recovery_relapse
from app.sources import tmdb as tmdb_mod
from app.sources.base import SourceFetchError, classify_failure_kind
from app.sources.douban import (
    DoubanClient,
    get_douban_reduction_stats,
    invalidate_douban_double_404_backoff,
    reset_douban_reduction_stats,
)
from app.sources.neodb import reset_neodb_expiry_reverify_window, try_acquire_neodb_expiry_reverify_slot
from app.sources.tmdb import TMDBClient


@pytest.mark.asyncio
async def test_p0_1_appendix_b_six_counterexamples_and_undated_backoff(monkeypatch: pytest.MonkeyPatch):
    """复现附录 B 全部 6 组季校验反例，并验证无日期空季 24h -> 72h 退避与既有基线保护。"""
    calls: list[tuple[str, str, str]] = []

    class _Probe:
        def confirm_business_success(self, source: str, *, operation: str, **_kw):
            calls.append((operation, "confirm", ""))

        def record_business_rejection(self, source: str, *, operation: str = "", reason: str = ""):
            calls.append((operation, "reject", reason))

    monkeypatch.setattr(tmdb_mod, "rate_circuit_manager", _Probe())

    async def _run_case(zh_eps: list[int], en_eps: list[int], expected: int, air_day: str | None):
        calls.clear()

        class _Client(TMDBClient):
            base_url = "https://example.invalid"

        c = object.__new__(_Client)
        c._auth_params_and_headers = lambda: ({}, {})

        async def _fixture(*_args, operation: str, **_kw):
            seq = zh_eps if operation.endswith("zh") else en_eps
            return {
                "id": 22,
                "season_number": 2,
                "air_date": air_day,
                "episodes": [{"episode_number": i, "id": 100 + i} for i in seq],
            }

        c.request_json = _fixture
        zh_r, en_r, meta = await c.fetch_tv_season_with_meta(
            10,
            2,
            expected_episode_count=expected,
            expected_season_id=22,
            season_air_date=air_day,
            today_iso="2026-12-31",
        )
        ok, reason = c.validate_season_episodes_completeness(
            2,
            c.normalize_season_episodes(2, zh_r, en_r),
            zh_r,
            en_r,
            expected_episode_count=expected,
            expected_season_id=22,
            en_fetch_status=meta["status"],
            season_air_date=air_day,
            today_iso="2026-12-31",
            zh_id_conflict=bool(meta.get("zh_id_conflict")),
            en_id_conflict=bool(meta.get("en_id_conflict")),
        )
        return list(calls), meta, (ok, reason)

    # 1. 正常对照
    c1, m1, r1 = await _run_case([1, 2], [1, 2], 2, None)
    assert r1 == (True, "ok") and m1["status"] == "fetched" and m1["en_ok"] is True
    assert ("tmdb_season_zh", "confirm", "") in c1 and ("tmdb_season_en", "confirm", "") in c1

    # 2. 中文完整、英文空表 -> 英文拒绝，绝不返回 fetched / en_ok=True / (True, ok)
    c2, m2, r2 = await _run_case([1, 2], [], 2, None)
    assert m2["status"] == "en_empty" and m2["en_ok"] is False and m2["zh_ok"] is True
    assert r2 == (False, "tmdb_en_empty")
    assert ("tmdb_season_en", "reject", "en_empty_season") in c2

    # 3. 中文完整、英文短表 -> 英文拒绝，绝不标完整
    c3, m3, r3 = await _run_case([1, 2], [1], 2, None)
    assert m3["status"] == "en_incomplete" and m3["en_ok"] is False and m3["zh_ok"] is True
    assert r3 == (False, "tmdb_en_incomplete")
    assert ("tmdb_season_en", "reject", "incomplete_season") in c3

    # 4. 中文重复集号 [1, 1] -> 必须在业务确认前拦截，严禁先 confirm_business_success
    c4, m4, r4 = await _run_case([1, 1], [1, 2], 2, None)
    assert m4["status"] == "zh_duplicate_episode_number" and m4["zh_ok"] is False
    assert r4 == (False, "tmdb_duplicate_episode_number")
    assert ("tmdb_season_zh", "confirm", "") not in c4
    assert ("tmdb_season_zh", "reject", "duplicate_episode_number") in c4

    # 5. 双空无日期预期 0 -> tmdb_empty 待核
    c5, m5, r5 = await _run_case([], [], 0, None)
    assert m5["undated_empty"] is True and m5["unbroadcast_known"] is False
    assert r5 == (False, "tmdb_empty")

    # 6. 双空未来首播预期 0 -> tmdb_unbroadcast_empty_season 预约，不误记为 incomplete_season 接口拒绝
    c6, m6, r6 = await _run_case([], [], 0, "2027-02-01")
    assert m6["unbroadcast_known"] is True and m6["status"] == "unbroadcast_empty"
    assert r6 == (False, "tmdb_unbroadcast_empty_season")
    assert not any(act == "reject" for _, act, _ in c6)

    # 7. 无日期空季 24h -> 72h 阶梯退避，且总览签名变化后重置
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        t0 = datetime(2027, 1, 1, 2, 0, tzinfo=timezone.utc)
        async with AsyncSession(engine) as db:
            w = Work(media_type="tv", tmdb_id=79166, title="Split Seasons Show")
            db.add(w)
            await db.flush()
            src_cfg = build_default_sources_config()
            src_cfg["sources"]["tmdb"]["api_key"] = "test_tmdb_key"
            # 第一次无日期空季 S4 -> 24h 退避；S1-S3 独立验证成功互不干扰
            await reconcile_work_gaps_after_enrich(
                db,
                w,
                sources_cfg=src_cfg,
                is_anime=False,
                prior_needs_recheck=False,
                verified_sources={"tmdb"},
                errors={"tmdb_seasons": {"4": "TMDB 季集表未达完整边界 (tmdb_empty;undated_empty)"}},
                error_retry_after={},
                failed_seasons={"tmdb": [4]},
                fetched_seasons_ok={"tmdb": {1, 2, 3}},
                unmatched_candidates={},
                douban_subresource_gaps=[],
                neodb_accepted_pending=False,
                dispute_seasons=set(),
                resolved_dispute_seasons=set(),
                tmdb_undated_empty_seasons={4: "sig_v1"},
                now=t0,
            )
            g4 = await db.scalar(
                select(WorkRecheckGap).where(
                    WorkRecheckGap.work_id == w.id,
                    WorkRecheckGap.source == "tmdb",
                    WorkRecheckGap.resource_kind == "season",
                    WorkRecheckGap.season_number == 4,
                )
            )
            assert g4 is not None and g4.next_allowed_at is not None
            g4_na1 = g4.next_allowed_at if g4.next_allowed_at.tzinfo else g4.next_allowed_at.replace(tzinfo=timezone.utc)
            assert abs((g4_na1 - (t0 + timedelta(hours=24))).total_seconds()) < 5
            assert g4.evidence_json.get("backoff_hours") == 24

            # S1-S3 验证事实已独立写入，不受 S4 失败牵连
            f_ok = (
                await db.scalars(
                    select(WorkVerificationFact).where(
                        WorkVerificationFact.work_id == w.id,
                        WorkVerificationFact.source == "tmdb",
                        WorkVerificationFact.resource_kind == "season",
                        WorkVerificationFact.outcome == "verified",
                    )
                )
            ).all()
            assert {f.season_number for f in f_ok} == {1, 2, 3}

            # 第二次相同签名 -> 延至 72h
            t1 = t0 + timedelta(hours=25)
            await reconcile_work_gaps_after_enrich(
                db,
                w,
                sources_cfg=src_cfg,
                is_anime=False,
                prior_needs_recheck=True,
                verified_sources={"tmdb"},
                errors={"tmdb_seasons": {"4": "TMDB 季集表未达完整边界 (tmdb_empty;undated_empty)"}},
                error_retry_after={},
                failed_seasons={"tmdb": [4]},
                fetched_seasons_ok={"tmdb": {1, 2, 3}},
                unmatched_candidates={},
                douban_subresource_gaps=[],
                neodb_accepted_pending=False,
                dispute_seasons=set(),
                resolved_dispute_seasons=set(),
                tmdb_undated_empty_seasons={4: "sig_v1"},
                now=t1,
            )
            await db.refresh(g4)
            assert g4.evidence_json.get("backoff_hours") == 72
            assert g4.evidence_json.get("undated_unchanged_hits") == 2
            await db.commit()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_p0_2_daily_opening_captured_before_first_worker_event_and_no_fabrication():
    """重放 H1152-1153 元旦跨日场景：Worker 首笔恢复早于巡检，仍必须捕获独立期初且守恒差额为 0；已有事件缺期初仍禁止倒推。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        # 2027-01-01 00:00:42+08:00 -> UTC 2026-12-31 16:00:42Z
        t_ny = datetime(2027, 1, 1, 0, 0, 42, tzinfo=TZ_CST).astimezone(timezone.utc)
        async with AsyncSession(engine, expire_on_commit=False) as db:
            works = [
                Work(media_type="tv", tmdb_id=9000 + i, title=f"W{i}", needs_recheck=(i < 5), sync_status="partial" if i < 5 else "ready")
                for i in range(8)
            ]
            db.add_all(works)
            await db.commit()
            w0_id = works[0].id

        # 模拟 Worker 在巡检之前完成首笔恢复，并在内存中先改 needs_recheck=False（测试 no_autoflush 保护！）
        async with AsyncSession(engine) as db:
            w0 = await db.get(Work, w0_id)
            assert w0 is not None
            w0.needs_recheck = False
            w0.sync_status = "ready"
            # 直接触发事件记录（不先调 scheduler）
            ok = await record_work_state_event(
                db,
                event_type="recover",
                work_id=w0.id,
                media_type=w0.media_type,
                tmdb_id=w0.tmdb_id,
                before_sync_status="partial",
                after_sync_status="ready",
                before_needs_recheck=True,
                after_needs_recheck=False,
                trigger_type="patrol_recheck",
                reason="all_gaps_resolved",
                now=t_ny,
            )
            assert ok is True
            await db.commit()

        # 调度器随后 00:01 再次调用期初捕获 -> 必须幂等返回原始 5，不可覆写为 4
        t_sched = datetime(2027, 1, 1, 0, 1, 39, tzinfo=TZ_CST).astimezone(timezone.utc)
        async with AsyncSession(engine) as db:
            op_after = await capture_daily_opening_before_mutation(db, now=t_sched, captured_by="scheduler")
            assert op_after == 5
            st = await db.get(DailyHealingStats, "2027-01-01")
            assert st is not None and st.opening_recheck_works == 5 and st.recovered_events_count == 1
            recon = await reconcile_daily_work_conservation(db, day_cst="2027-01-01", now=t_sched)
            assert recon["opening_recheck_works"] == 5
            assert recon["recover_events"] == 1
            assert recon["actual_ending_recheck"] == 4
            assert recon["discrepancy"] == 0
            audit_cfg = await db.get(SystemSetting, "daily_opening_audit")
            assert audit_cfg is not None and audit_cfg.value["day_cst"] == "2027-01-01"
            assert audit_cfg.value["iso_week"] == "2026-W53"

            # 检验防倒推底线：模拟另一天 2027-01-02 已有事件但缺失期初行 -> 必须返回 None，绝不伪造
            db.add(
                WorkStateEvent(
                    event_uid="legacy_preexisting_ev",
                    day_cst="2027-01-02",
                    event_type="recover",
                    work_id=w0_id,
                    media_type="tv",
                    tmdb_id=9000,
                    before_needs_recheck=True,
                    after_needs_recheck=False,
                    created_at=t_sched + timedelta(days=1),
                )
            )
            await db.flush()
            missing = await capture_daily_opening_before_mutation(db, day_cst="2027-01-02", now=t_sched + timedelta(days=1))
            assert missing is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_p0_3_dispute_fingerprint_no_churn_and_post_recovery_relapse():
    """验证集数争议输入指纹稳定复用、真实变化必重评，以及 24h/72h 恢复后复发率不补零。"""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        runtime_cfg = build_default_runtime_config()
        async with AsyncSession(engine) as db:
            w = Work(media_type="tv", tmdb_id=380701, title="Dispute Test Show", work_status="returning")
            db.add(w)
            await db.flush()
            db.add(ExternalLink(work_id=w.id, source="douban", external_id="123456", season_number=-1))
            db.add(
                SourceSnapshot(
                    work_id=w.id,
                    source="tmdb",
                    season_number=-1,
                    external_id="380701",
                    normalized_data={
                        "title": "Dispute Test Show",
                        "seasons_present": [1],
                        "seasons": [{"season_number": 1, "episode_count": 20, "season_air_date": "2026-01-01"}],
                    },
                )
            )
            db.add(
                SourceSnapshot(
                    work_id=w.id,
                    source="douban",
                    season_number=-1,
                    external_id="123456",
                    normalized_data={"title": "Dispute Test Show", "total_episodes": 10},
                )
            )
            await db.flush()

            # 1. PT 整季包确认 20 集
            await fuse_work_from_snapshots(
                db,
                w,
                runtime_cfg=runtime_cfg,
                pt_torrents_override={1: ["Dispute.Test.Show.S01E01-E20.Complete.全20集.1080p.WEB-DL"]},
                allow_network_pt=False,
            )
            s1 = await db.scalar(select(Season).where(Season.work_id == w.id, Season.season_number == 1))
            assert s1 is not None and s1.adjudication_source == "mediaflow_pt_verified" and w.needs_recheck is False
            ctx1 = (s1.pt_evidence or {}).get("dispute_context") or {}
            assert ctx1.get("binding_gen") and ctx1.get("input_fingerprint")
            assert ctx1.get("sources_episodes") == {"douban": 10, "tmdb": 20}
            assert ctx1.get("bookkeeping_source") == "tmdb" and ctx1.get("conflicting_sources") == ["douban", "tmdb"]

            # 2. 输入完全不变时再跑保鲜/在播（即便 PT 仅返回 inconclusive/no_results 且非显式 timeout）-> 沿用已确认值不重开
            await fuse_work_from_snapshots(
                db,
                w,
                runtime_cfg=runtime_cfg,
                pt_torrents_override={1: {"_pt_status": "no_results"}},
                allow_network_pt=False,
            )
            assert s1.adjudication_source == "mediaflow_pt_verified" and s1.total_episodes == 20 and w.needs_recheck is False

            # 3. 真实新集到达（tmdb 变为 24）-> 必须重评，绝不静默沿用旧 20
            tmdb_snap = await db.scalar(select(SourceSnapshot).where(SourceSnapshot.work_id == w.id, SourceSnapshot.source == "tmdb"))
            assert tmdb_snap is not None
            tmdb_snap.normalized_data = {
                "title": "Dispute Test Show",
                "seasons_present": [1],
                "seasons": [{"season_number": 1, "episode_count": 24, "season_air_date": "2026-01-01"}],
            }
            await fuse_work_from_snapshots(
                db,
                w,
                runtime_cfg=runtime_cfg,
                pt_torrents_override={1: {"_pt_status": "no_results"}},
                allow_network_pt=False,
            )
            assert w.needs_recheck is True and s1.adjudication_source == "auto_priority_recheck"
            ctx3 = (s1.pt_evidence or {}).get("dispute_context") or {}
            assert ctx3.get("input_changed") is True
            assert ctx3.get("prev_sources_episodes") == {"douban": 10, "tmdb": 20}
            assert ctx3.get("sources_episodes") == {"douban": 10, "tmdb": 24}

            # 4. 恢复后 24h / 72h 去重复发率：观察不足作品单列，不计入分母
            now = datetime(2027, 1, 5, 12, 0, tzinfo=timezone.utc)
            db.add_all(
                [
                    # 作品 101：30h 前恢复，10h 后重开 -> 24h 复发 (1/2)
                    WorkStateEvent(event_uid="r101", day_cst="2027-01-04", event_type="recover", work_id=101, media_type="tv", tmdb_id=101, created_at=now - timedelta(hours=30)),
                    WorkStateEvent(event_uid="o101", day_cst="2027-01-04", event_type="reopen", work_id=101, media_type="tv", tmdb_id=101, created_at=now - timedelta(hours=20)),
                    # 作品 102：30h 前恢复，未重开 -> 24h 未复发
                    WorkStateEvent(event_uid="r102", day_cst="2027-01-04", event_type="recover", work_id=102, media_type="tv", tmdb_id=102, created_at=now - timedelta(hours=30)),
                    # 作品 103：仅 5h 前恢复 -> 观察窗不足，必须单列
                    WorkStateEvent(event_uid="r103", day_cst="2027-01-05", event_type="recover", work_id=103, media_type="tv", tmdb_id=103, created_at=now - timedelta(hours=5)),
                ]
            )
            await db.flush()
            rel = await collect_post_recovery_relapse(db, now)
            assert rel["24h"]["eligible_works"] == 2
            assert rel["24h"]["relapsed_works"] == 1
            assert rel["24h"]["relapse_rate"] == 0.5
            assert rel["24h"]["insufficient_observation_works"] == 1
            assert rel["72h"]["eligible_works"] == 0
            assert rel["72h"]["relapse_rate"] is None
            assert rel["72h"]["insufficient_observation_works"] == 3
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_p0_4_pre_send_permit_cross_role_recovery_and_bangumi_defer(monkeypatch: pytest.MonkeyPatch):
    """验证发前最终许可复核零违规发包、跨角色恢复传播时延记录与 Bangumi 纯保护延期免重开。"""
    # 1. 发前复核：租约获取后发生 429 冷却 -> commit_lease_send 本地拒发，sent_count=0
    m = SourceRateAndCircuitManager()
    lease = await m.acquire_lease("neodb", operation="neodb_fetch_uuid", defer_send_accounting=True)
    m.record_failure(
        "neodb",
        "429 Too Many Requests",
        operation="neodb_fetch_uuid",
        status_code=429,
        retry_after_at=utcnow() + timedelta(seconds=60),
    )
    with pytest.raises(CircuitOpenError):
        m.commit_lease_send(lease)
    snap_neo = m.snapshot_status()["neodb"]
    assert snap_neo["sent_count"] == 0
    assert snap_neo["op_local_rejected"].get("neodb_fetch_uuid") == 1
    assert classify_failure_kind(CircuitOpenError("neodb", 60)) == "not_sent"
    assert classify_failure_kind(SourceFetchError("neodb", "mismatch", error_kind="uuid_mismatch")) == "semantic_reject"

    # 2. 跨角色恢复传播时间记录（worker 发布 -> scheduler 接收闭合）
    store: dict[str, str] = {}

    class _FakeRedis:
        async def get(self, key: str):
            return store.get(key)

        async def set(self, key: str, value: str, **_kw):
            store[key] = value
            return True

    fake_r = _FakeRedis()
    monkeypatch.setattr(limiter, "get_settings", lambda: SimpleNamespace(redis_url="redis://mock"))
    monkeypatch.setattr(limiter.cache, "_get_redis_client", lambda: fake_r)
    worker_m = SourceRateAndCircuitManager()
    sched_m = SourceRateAndCircuitManager()
    now_ep = utcnow().timestamp()
    sched_m._circuits["douban"] = _CircuitState(status="half_open", last_open_deadline_epoch=now_ep - 5.0)
    ok_pub = await worker_m._publish_shared_recovery("douban", now_ep, reset_gen=0, generation=2)
    assert ok_pub is True
    await sched_m.sync_shared_cooldown("douban", force=True)
    st_sched = sched_m.snapshot_status()["douban"]
    assert st_sched["status"] == "closed"
    assert st_sched["last_recovery_received_at"] is not None
    assert st_sched["last_recovery_propagation_ms"] is not None and st_sched["last_recovery_propagation_ms"] < 15000.0

    # 3. Bangumi 纯保护延期（characters/persons timeout_degraded）在同绑定有效旧值下不重开 ready 作品
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with AsyncSession(engine) as db:
            w = Work(media_type="tv", tmdb_id=508001, title="Anime Show", is_anime=True, category_group="anime", sync_status="ready", needs_recheck=False)
            db.add(w)
            await db.flush()
            res_keep = await reconcile_work_gaps_after_enrich(
                db,
                w,
                sources_cfg=build_default_sources_config(),
                is_anime=True,
                prior_needs_recheck=False,
                verified_sources={"tmdb", "douban", "neodb", "bangumi"},
                errors={},
                error_retry_after={},
                failed_seasons={},
                fetched_seasons_ok={},
                unmatched_candidates={},
                douban_subresource_gaps=[],
                neodb_accepted_pending=False,
                dispute_seasons=set(),
                resolved_dispute_seasons=set(),
                bangumi_subresource_gaps=["characters:timeout_degraded", "persons:timeout_degraded"],
                bangumi_valid_old_sub_fields={"characters", "persons"},
                before_sync_status="ready",
                trigger_type="patrol_airing",
            )
            assert res_keep["has_unresolved"] is False
            assert len(res_keep["preserved_subresource_fields"]) == 2

            # 若无有效旧值，则必须建缺口不静默跳过
            res_open = await reconcile_work_gaps_after_enrich(
                db,
                w,
                sources_cfg=build_default_sources_config(),
                is_anime=True,
                prior_needs_recheck=False,
                verified_sources={"tmdb", "douban", "neodb", "bangumi"},
                errors={},
                error_retry_after={},
                failed_seasons={},
                fetched_seasons_ok={},
                unmatched_candidates={},
                douban_subresource_gaps=[],
                neodb_accepted_pending=False,
                dispute_seasons=set(),
                resolved_dispute_seasons=set(),
                bangumi_subresource_gaps=["characters:timeout_degraded"],
                bangumi_valid_old_sub_fields=set(),
                before_sync_status="ready",
                trigger_type="patrol_airing",
            )
            assert res_open["has_unresolved"] is True
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_p1_2_p1_3_p1_4_douban_web404_neodb_disperse_logs_poster_emby(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """验证豆瓣单条目 Web 404 独立退避、NeoDB 到期分散、日志 event_id 一致、海报目录速率观测与 Emby 稳定分页。"""
    # 1. 豆瓣单条目 Web 404 独立退避（首轮 404 后次轮直接本地跳过不发请求，force_refresh 可穿透）
    reset_douban_reduction_stats()
    invalidate_douban_double_404_backoff()
    db_client = DoubanClient({"sources": {"douban": {"enabled": True, "enable_frodo_api": False, "enable_web_fallback": True}}})
    web_calls = 0

    async def _fake_web_404(*_a, **_kw):
        nonlocal web_calls
        web_calls += 1
        raise SourceFetchError("douban", "Not Found", status_code=404, operation="douban_web_subject")

    monkeypatch.setattr(db_client, "request_text", _fake_web_404)
    with pytest.raises(SourceFetchError):
        await db_client.fetch_subject("36999001", media_type="tv")
    assert web_calls == 1
    with pytest.raises(SourceFetchError) as exc_info:
        await db_client.fetch_subject("36999001", media_type="tv")
    assert web_calls == 1 and exc_info.value.request_sent is False
    assert get_douban_reduction_stats()["web_404_item_backoff_skipped"] == 1
    with pytest.raises(SourceFetchError):
        await db_client.fetch_subject("36999001", media_type="tv", force_refresh=True)
    assert web_calls == 2

    # 2. NeoDB 集中到期重验分散（429 爬坡期每分钟限 2 条）
    reset_neodb_expiry_reverify_window()
    assert try_acquire_neodb_expiry_reverify_slot("tv:1", in_429_ramp=True)[0] is True
    assert try_acquire_neodb_expiry_reverify_slot("tv:2", in_429_ramp=True)[0] is True
    ok3, reason3 = try_acquire_neodb_expiry_reverify_slot("tv:3", in_429_ramp=True)
    assert ok3 is False and reason3 == "ramp_dispersed"

    # 3. Worker 文本日志与 JSONL 共同 event_id 一致性
    logs_root = tmp_path / "logs"
    handler = WeeklyRoleFileHandler(logs_root=logs_root, role_label="worker")
    test_log = logging.getLogger("mediadb.test_v1218_corr")
    test_log.setLevel(logging.INFO)
    test_log.addHandler(handler)
    try:
        test_log.warning("Worker 测试关联 exec_key=j42:tv:79166:abcd1234")
    finally:
        test_log.removeHandler(handler)
        handler.close()
    wk_dir = logs_root / current_cst_week_key()
    txt_line = (wk_dir / "worker.log").read_text(encoding="utf-8").splitlines()[-1]
    j_rec = json.loads((wk_dir / "warnings-errors-worker.jsonl").read_text(encoding="utf-8").splitlines()[-1])
    assert j_rec["event_id"] in txt_line
    assert j_rec["exec_key"] == "j42:tv:79166:abcd1234"
    assert txt_line.endswith(j_rec["message"])

    # 4. 海报盘点记录目录数/速率/文件系统类型，且空盘异常不覆写基线
    from app.services import poster_storage as ps

    p_root = tmp_path / "posters"
    (p_root / "tv").mkdir(parents=True)
    (p_root / "tv" / "p1.jpg").write_bytes(b"0123456789")
    monkeypatch.setattr(ps, "_posters_root", lambda: p_root)
    monkeypatch.setattr(ps, "_stats_persist_file", lambda: tmp_path / "ps.json")
    rec1 = ps.reconcile_storage_stats()
    assert rec1["posters_count"] == 1
    st1 = ps.get_reconcile_status()
    assert st1["last_attempt"]["dirs_scanned"] >= 2
    assert st1["last_attempt"]["files_scanned"] == 1
    assert st1["last_attempt"]["read_rate_files_per_sec"] > 0
    assert st1["last_attempt"]["fs_type"]
    # 模拟空挂载盘 -> 保留基线 1 不清零
    (p_root / "tv" / "p1.jpg").unlink()
    rec_empty = ps.reconcile_storage_stats()
    assert rec_empty["unexpected_empty"] is True and rec_empty["complete"] is False
    assert rec_empty["posters_count"] == 1

    # 5. Emby 稳定排序分页参数 + 候选变更拆分
    seen_params: list[dict] = []
    emby = EmbyClient("http://emby.invalid", "k")

    async def _fake_get_json(_client, _path, params=None):
        seen_params.append(dict(params or {}))
        return {"Items": [{"Id": "e1", "Type": "Series", "Name": "Demo", "ProviderIds": {"Tmdb": "1001"}}], "TotalRecordCount": 1}

    monkeypatch.setattr(emby, "_get_json", _fake_get_json)
    items = await emby.fetch_top_level_items(parent_ids=["lib1"])
    assert len(items) == 1
    assert seen_params[0]["SortBy"] == "SortName,Id" and seen_params[0]["SortOrder"] == "Ascending"
    assert emby.last_pagination_metrics["pages_fetched"] == 1

    # 6. 候选变更拆解 + 缺口年龄拆解
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        now = utcnow()
        async with AsyncSession(engine) as db:
            d1: dict[str, int] = {}
            await _upsert_staged_candidates_in_tx(
                db,
                all_valid_items=[{"media_type": "tv", "tmdb_id": 1001, "title": "Demo", "library_ids": ["lib1"]}],
                existing_pairs=set(),
                queued_pairs=set(),
                quarantined_map={},
                scan_run_uid="run1",
                now_dt=now,
                delta_out=d1,
            )
            assert d1["newly_discovered"] == 1 and d1["refreshed_existing"] == 0
            d2: dict[str, int] = {}
            await _upsert_staged_candidates_in_tx(
                db,
                all_valid_items=[{"media_type": "tv", "tmdb_id": 1001, "title": "Demo", "library_ids": ["lib1"]}],
                existing_pairs={("tv", 1001)},
                queued_pairs=set(),
                quarantined_map={},
                scan_run_uid="run2",
                now_dt=now,
                delta_out=d2,
            )
            assert d2["refreshed_existing"] == 1 and d2["status_changed"] == 1

            w = Work(media_type="tv", tmdb_id=2002, title="Aging Work", needs_recheck=True)
            db.add(w)
            await db.flush()
            db.add(
                WorkRecheckGap(
                    work_id=w.id,
                    source="douban",
                    resource_kind="work_meta",
                    season_number=-1,
                    reason="source_error_or_cooldown",
                    status=GAP_STATUS_OPEN,
                    created_at=now - timedelta(hours=10),
                    opened_at=now - timedelta(hours=2),
                    next_allowed_at=now - timedelta(hours=1),
                )
            )
            await db.flush()
            audit = await collect_patrol_audit(
                db,
                {"net_healing_today": {"day_cst": "2027-01-01", "opened_gaps": 1, "resolved_gaps": 0}, "open_gaps_total": 1, "paused_gaps_total": 0},
                now,
            )
            bd = audit["gap_age_breakdown"]
            assert bd["first_opened_p95_seconds"]["core"] >= 35900
            assert bd["current_round_opened_p95_seconds"]["core"] >= 7100
            assert bd["runnable_core_wait_p95_seconds"] >= 3500
            assert bd["core_cohort_works_count"] == 1 and bd["core_cohort_fingerprint"]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_p1_1_freshness_independent_wait_and_cooling_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """验证 P1-1 保鲜通道按 (work, due_at) 独立追踪冷却等待与可执行等待、绝不混入复核计数且排期变化及时清理。"""
    from app.core.config import get_settings
    from app.db.init_db import init_database, set_setting_value
    from app.db.session import close_engine, get_session_factory
    from app.services.scheduler import PatrolScheduler

    db_file = tmp_path / "test_v1218_p11.db"
    for d in (tmp_path / "data", tmp_path / "logs", tmp_path / "posters"):
        d.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("MEDIADB_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(tmp_path / "posters"))
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_SEED_DEMO_DATA", "false")
    monkeypatch.setenv("MEDIADB_TMDB_API_KEY", "test_key_v1218")
    get_settings.cache_clear()
    await close_engine()
    await init_database()
    try:
        rate_circuit_manager.reset_circuit("tmdb")
        rate_circuit_manager.reset_circuit("douban")
        rate_circuit_manager.reset_circuit("neodb")
        rate_circuit_manager.reset_circuit("bangumi")
        factory = get_session_factory()
        now = utcnow()
        async with factory() as db:
            rt = build_default_runtime_config()
            rt["scheduler"]["enabled"] = True
            rt["scheduler"]["patrol_batch_limit"] = 4
            rt["scheduler"]["freshness_floor_quota"] = 1
            rt["scheduler"]["freshness_floor_min_age_seconds"] = 3600
            await set_setting_value(db, "runtime_config", rt)
            # 4 部到期在播作品占满批上限 + 1 部到期保鲜作品（逾期 10 分钟，尚未到 1 小时保底门槛）
            for i in range(4):
                db.add(
                    Work(
                        media_type="tv",
                        tmdb_id=6100 + i,
                        title=f"Airing {i}",
                        work_status="returning",
                        sync_status="ready",
                        needs_recheck=False,
                        next_check_at=now - timedelta(minutes=20 + i),
                    )
                )
            fresh_w = Work(
                media_type="movie",
                tmdb_id=6200,
                title="Freshness Target",
                work_status="ended",
                sync_status="ready",
                needs_recheck=False,
                next_check_at=now - timedelta(minutes=10),
            )
            db.add(fresh_w)
            await db.commit()
            fresh_id = fresh_w.id

        sched = PatrolScheduler()
        # 第 1 轮：豆瓣处于冷却保护中 -> 保鲜未选应记入 protection_wait_seconds，不计入 runnable_wait_seconds
        rate_circuit_manager.record_failure("douban", "403", immediate_trip=True, status_code=403, is_risk_block=True)
        await sched.run_once(include_trending=False, include_emby=False)
        f_st1 = sched._last_lane_stats["freshness"]
        assert f_st1["protection_wait_max_seconds"] >= 60
        assert f_st1["runnable_wait_max_seconds"] == 0
        assert f_st1["waiting_two_rounds"] == 0

        # 第 2 轮：冷却解除，重新构造满额在播阻塞 -> 保鲜记入 runnable_wait_seconds 且不混入 recheck
        rate_circuit_manager.reset_circuit("douban")
        async with factory() as db:
            for i in range(4):
                db.add(
                    Work(
                        media_type="tv",
                        tmdb_id=6300 + i,
                        title=f"Airing2 {i}",
                        work_status="returning",
                        sync_status="ready",
                        needs_recheck=False,
                        next_check_at=now - timedelta(minutes=20 + i),
                    )
                )
            await db.commit()
        await sched.run_once(include_trending=False, include_emby=False)
        f_st2 = sched._last_lane_stats["freshness"]
        assert f_st2["runnable_wait_max_seconds"] >= 60
        assert sched._last_lane_stats["runnable_waiting_two_rounds"] == 0

        # 第 3 轮：在积压释放前模拟旁路 catchup（空余名额 + 未选记录 -> shadow_would_add=1），然后完成已排任务释放积压并变更 due_at -> 清理旧追踪并成功派发
        await sched.run_once(include_trending=False, include_emby=False)
        assert sched._last_lane_stats["freshness"]["catchup_shadow_would_add"] == 1
        assert sched._last_lane_stats["freshness"]["catchup_applied"] == 0

        from sqlalchemy import update as sa_update
        from app.db.models import IngestJobItem

        async with factory() as db:
            await db.execute(sa_update(IngestJobItem).values(status="succeeded"))
            await db.execute(
                sa_update(Work)
                .where(Work.work_status == "returning")
                .values(next_check_at=now + timedelta(hours=6))
            )
            fw = await db.get(Work, fresh_id)
            assert fw is not None
            fw.next_check_at = now - timedelta(minutes=5)
            await db.commit()
        await sched.run_once(include_trending=False, include_emby=False)
        f_st3 = sched._last_lane_stats["freshness"]
        assert f_st3["dispatched"] == 1
        assert ("movie", 6200) not in sched._freshness_wait_tracker
    finally:
        rate_circuit_manager.reset_circuit("douban")
        await close_engine()
        get_settings.cache_clear()


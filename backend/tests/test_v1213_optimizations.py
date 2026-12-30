from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy import event, select

from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry
from app.core.config import get_settings
from app.core.limiter import CircuitOpenError, _CircuitState, _WindowRing, rate_circuit_manager
from app.core.queue import task_queue
from app.db.init_db import build_default_runtime_config, init_database, set_setting_value
from app.db.models import (
    Episode,
    ExternalLink,
    IngestJobItem,
    Season,
    SourceSnapshot,
    Work,
    WorkRecheckGap,
    WorkVerificationFact,
    utcnow,
)
from app.db.session import close_engine, get_engine, get_session_factory
from app.services.gaps import (
    ALLOWED_SOURCES,
    GAP_STATUS_OPEN,
    VERIFICATION_EVIDENCE_VERSION,
    compute_work_verification_sig,
    reconcile_work_gaps_after_enrich,
)
from app.services.ingest import _compute_douban_reusable_subresources, enrich_work_full
from app.services.ingest_jobs import (
    enqueue_system_enrich_in_tx,
    process_ingest_target,
    recover_pending_ingest_items,
)
from app.services.mediaflow_metadata import reset_mediaflow_mapping_stats
from app.services.scheduler import PatrolScheduler
from app.sources.bangumi import (
    BangumiClient,
    clear_bangumi_episode_page_cache,
    compute_bangumi_subject_version_sig,
)
from app.sources.base import SourceFetchError
from app.sources.douban import DoubanClient, get_douban_reduction_stats, reset_douban_reduction_stats
from app.sources.neodb import (
    NeoDBClient,
    clear_neodb_route_cache,
    get_neodb_reduction_stats,
    normalize_neodb_external_url,
)
from app.sources.tmdb import TMDBClient


@pytest.fixture()
async def v1213_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "test_v1213.db"
    posters_dir = tmp_path / "posters"
    backups_dir = tmp_path / "backups"
    logs_dir = tmp_path / "logs"
    posters_dir.mkdir(parents=True, exist_ok=True)
    backups_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_BACKUP_DIR", str(backups_dir))
    monkeypatch.setenv("MEDIADB_LOG_DIR", str(logs_dir))
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_SEED_DEMO_DATA", "false")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "TestPass123!")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "v1213-test-secret-key-for-regression-suite")
    monkeypatch.setenv("MEDIADB_API_KEY", "mdb_v1213_test_key")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_WORKERS", "false")
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    clear_neodb_route_cache()
    clear_bangumi_episode_page_cache()
    for s in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(s)
        rate_circuit_manager._circuits[s] = _CircuitState()
        rate_circuit_manager._windows[s] = _WindowRing()
    rate_circuit_manager.configure_search_ramp("douban", duration_seconds=600, interval_seconds=120)
    reset_douban_reduction_stats()
    reset_mediaflow_mapping_stats()

    await init_database()
    async with get_session_factory()() as db:
        await set_setting_value(
            db,
            "sources_config",
            {
                "sources": {
                    "tmdb": {"enabled": True, "api_key": "fake-tmdb-key"},
                    "douban": {"enabled": True, "enable_frodo_api": True, "enable_web_fallback": False},
                    "neodb": {"enabled": True, "base_url": "https://neodb.social"},
                    "bangumi": {"enabled": True, "base_url": "https://api.bgm.tv"},
                }
            },
        )
        await db.commit()

    yield tmp_path

    clear_neodb_route_cache()
    clear_bangumi_episode_page_cache()
    for s in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(s)
        rate_circuit_manager._circuits[s] = _CircuitState()
        rate_circuit_manager._windows[s] = _WindowRing()
    await close_engine()
    get_settings.cache_clear()


# ==================== T4：豆瓣按字段复用、无匹配负缓存、按子请求计费与整源阶梯恢复爬坡 ====================


@pytest.mark.asyncio
async def test_t4_douban_field_reuse_no_match_cache_per_subrequest_budget_and_whole_source_ramp(
    v1213_env, monkeypatch: pytest.MonkeyPatch
):
    now = utcnow()
    fresh_iso = (now - timedelta(hours=2)).isoformat()
    sample_raw = {
        "id": "3600101",
        "title": "测试电影",
        "rating": {"value": 8.4},
        "_celebrities_detail": {"actors": [{"id": "1", "name": "演员A"}], "directors": [{"id": "2", "name": "导演B"}]},
        "_desc_map": {"制片国家/地区": "中国大陆"},
        "_rating_detail": {"stats": [0.1, 0.1, 0.2, 0.3, 0.3]},
        "_subresource_fetched_at": {
            "celebrities": fresh_iso,
            "desc_html": fresh_iso,
            "rating": fresh_iso,
        },
    }

    # 1) 按字段判定：仅缺评分时绝不连坐重抓有效未过期的演职员和影片信息
    reusable_partial = _compute_douban_reusable_subresources(
        existing_raw=sample_raw,
        existing_fetched_at=now - timedelta(hours=2),
        existing_ext_id="3600101",
        target_douban_id="3600101",
        is_work_airing=False,
        force_all_seasons=False,
        has_subresource_gap=True,
        missing_sub_fields={"rating"},
        sched_cfg={"douban_subresource_reuse_days": 7, "douban_rating_reuse_hours": 24},
        now_utc=now,
    )
    assert reusable_partial == {"celebrities", "desc_html"}

    # 2) 403 恢复整源阶梯爬坡：前 5 分钟 25% 速率且暂缓可选请求，5~10 分钟 50% 速率，10 分钟后恢复 100%
    rate_circuit_manager.reset_circuit("douban")
    rate_circuit_manager.configure_search_ramp("douban", duration_seconds=600, interval_seconds=120)
    t_rec = 2_000_000_000.0
    rate_circuit_manager._circuits["douban"].recovered_from_403_at_epoch = t_rec
    assert rate_circuit_manager.get_recovery_ramp_rate_multiplier("douban", now_epoch=t_rec + 60) == 0.25
    assert rate_circuit_manager.get_recovery_ramp_rate_multiplier("douban", now_epoch=t_rec + 360) == 0.50
    assert rate_circuit_manager.get_recovery_ramp_rate_multiplier("douban", now_epoch=t_rec + 601) == 1.0

    # 保护刚恢复后的零流量绝不算空闲富余：25% 爬坡阶段直接暂缓非强制可选子请求
    rate_circuit_manager._circuits["douban"].recovered_from_403_at_epoch = datetime.now(timezone.utc).timestamp()
    allowed_ramp, _ = rate_circuit_manager.check_optional_budget("douban", is_aged_guaranteed=True, consume=True)
    assert allowed_ramp is False

    # 子请求在实际发送前遇 CircuitOpenError 时退回已预扣额度（未发送不扣实发数）
    rate_circuit_manager.reset_circuit("douban")
    ok_b, _ = await rate_circuit_manager.check_optional_budget_async("douban", consume=True)
    assert ok_b is True and len(rate_circuit_manager._circuits["douban"].optional_budget_events) == 1
    await rate_circuit_manager.refund_optional_budget_async("douban")
    assert len(rate_circuit_manager._circuits["douban"].optional_budget_events) == 0

    # 3) 可信无匹配短期负缓存：observe 模式下直接免搜且不续期 valid_until；标题变化立即失效重搜；网络错误绝不写负缓存
    factory = get_session_factory()
    orig_valid_until = now + timedelta(hours=6)
    async with factory() as db:
        w = Work(
            media_type="movie",
            tmdb_id=913001,
            category_group="movie",
            title="冷门独立短片",
            original_title="Indie Short",
            release_year=2024,
            work_status="released",
            sync_status="ready",
            needs_recheck=False,
        )
        db.add(w)
        await db.flush()
        ty_sig = f"{w.title}|{w.original_title}|{w.release_year}"
        import hashlib

        sig_24 = hashlib.sha256(ty_sig.encode("utf-8")).hexdigest()[:24]
        db.add(
            WorkVerificationFact(
                work_id=w.id,
                source="douban",
                resource_kind="work_meta",
                season_number=-1,
                outcome="no_match_confirmed",
                evidence_version=VERIFICATION_EVIDENCE_VERSION,
                bound_external_id="",
                content_sig=sig_24,
                last_verified_at=now - timedelta(hours=2),
                valid_until=orig_valid_until,
                detail="confirmed_no_match",
            )
        )
        await db.commit()
        wid = int(w.id)

    db_search_calls = 0
    search_fail_mode = False

    async def _fake_movie_detail(self, tid):
        return {
            "id": tid,
            "title": current_tmdb_title,
            "original_title": "Indie Short",
            "release_date": "2024-05-01",
            "status": "Released",
            "genres": [{"id": 18, "name": "剧情"}],
        }

    async def _fake_db_search(self, keyword, **kwargs):
        nonlocal db_search_calls
        db_search_calls += 1
        if search_fail_mode:
            raise SourceFetchError("douban", "上游超时", operation="douban_search", error_kind="timeout")
        return []

    current_tmdb_title = "冷门独立短片"
    monkeypatch.setattr(TMDBClient, "fetch_movie_detail", _fake_movie_detail)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", lambda self, *a, **kw: asyncio.sleep(0, result=None))
    monkeypatch.setattr(NeoDBClient, "search_catalog", lambda self, *a, **kw: asyncio.sleep(0, result=[]))
    monkeypatch.setattr(DoubanClient, "search_subject", _fake_db_search)

    reset_douban_reduction_stats()
    await enrich_work_full("movie", 913001)
    assert db_search_calls == 0, "有效期内可信无匹配负缓存应直接跳过豆瓣搜索"
    st = get_douban_reduction_stats()
    assert st["no_match_cache_skipped"] == 1
    assert st["search_by_reason"]["cached_no_match"] == 1

    async with factory() as db:
        vf_after = await db.scalar(
            select(WorkVerificationFact).where(WorkVerificationFact.work_id == wid, WorkVerificationFact.source == "douban")
        )
        assert vf_after is not None and vf_after.valid_until is not None
        vu = vf_after.valid_until.replace(tzinfo=timezone.utc) if vf_after.valid_until.tzinfo is None else vf_after.valid_until
        assert abs((vu - orig_valid_until).total_seconds()) < 2, "命中负缓存免搜不得自动续期 valid_until"

    # TMDB 标题更新 -> 签名变化立即失效重搜；模拟本次网络失败 -> 绝不能写成 no_match_confirmed
    current_tmdb_title = "冷门独立短片·导演剪辑版"
    search_fail_mode = True
    await enrich_work_full("movie", 913001)
    assert db_search_calls == 1
    async with factory() as db:
        vf_err = await db.scalar(
            select(WorkVerificationFact).where(WorkVerificationFact.work_id == wid, WorkVerificationFact.source == "douban")
        )
        assert vf_err is not None and vf_err.outcome == "error", "网络失败严禁缓存为无匹配"


# ==================== T1：同绑定有效旧值遇单次保护/预算延后不开新缺口 + 双算口径 ====================


@pytest.mark.asyncio
async def test_t1_valid_old_subresource_preserved_on_protection_and_dual_readiness_metrics(
    v1213_env, monkeypatch: pytest.MonkeyPatch
):
    now = utcnow()
    fresh_iso = (now - timedelta(hours=1)).isoformat()
    factory = get_session_factory()

    async with factory() as db:
        # 作品 1：在播完成剧，同一豆瓣绑定已有未过期有效 3 项子资源
        w_air = Work(
            media_type="tv",
            tmdb_id=913010,
            category_group="tv",
            title="在播有效旧值保护剧",
            work_status="returning",
            sync_status="ready",
            needs_recheck=False,
        )
        # 作品 2：仅欠可选子资源的待复核剧（用于验证 core_ready / optional_only 双算且不污染严格完成数）
        w_opt = Work(
            media_type="tv",
            tmdb_id=913011,
            category_group="tv",
            title="仅欠可选子资源剧",
            work_status="ended",
            sync_status="ready",
            needs_recheck=True,
        )
        db.add_all([w_air, w_opt])
        await db.flush()
        db.add_all(
            [
                ExternalLink(work_id=w_air.id, season_number=-1, source="douban", external_id="660001"),
                ExternalLink(work_id=w_air.id, season_number=1, source="douban", external_id="660001"),
                SourceSnapshot(
                    work_id=w_air.id,
                    season_number=-1,
                    source="douban",
                    external_id="660001",
                    fetched_at=now - timedelta(hours=1),
                    normalized_data={"title": "在播有效旧值保护剧", "total_episodes": 10},
                    raw_payload={
                        "id": "660001",
                        "title": "在播有效旧值保护剧",
                        "episodes_count": 10,
                        "rating": {"value": 8.8},
                        "_celebrities_detail": {"actors": [{"id": "10", "name": "主演甲"}]},
                        "_desc_map": {"语言": "汉语普通话"},
                        "_rating_detail": {"stats": [0.05, 0.05, 0.1, 0.3, 0.5]},
                        "_subresource_fetched_at": {
                            "celebrities": fresh_iso,
                            "desc_html": fresh_iso,
                            "rating": fresh_iso,
                        },
                    },
                ),
                WorkRecheckGap(
                    work_id=w_opt.id,
                    source="douban",
                    resource_kind="subresources",
                    season_number=-1,
                    reason="douban_subresources_incomplete",
                    status=GAP_STATUS_OPEN,
                    last_error="rating:empty_payload",
                    evidence_json={"subject_id": "660002", "season_number": -1, "missing_fields": ["rating:empty_payload"]},
                ),
            ]
        )
        await db.commit()
        wid_air = int(w_air.id)

    async def _fake_tv_detail(self, tid):
        return {
            "id": tid,
            "name": "在播有效旧值保护剧",
            "first_air_date": "2026-11-01",
            "status": "Returning Series",
            "seasons": [{"season_number": 1, "episode_count": 10, "air_date": "2026-11-01"}],
            "genres": [{"id": 18, "name": "剧情"}],
        }

    async def _fake_tv_season(self, tid, snum, **kwargs):
        zh = {
            "season_number": snum,
            "episodes": [{"episode_number": i, "name": f"第{i}集", "air_date": "2026-11-01"} for i in range(1, 11)],
        }
        return zh, zh

    # 模拟豆瓣主体 200 成功，但子资源阶段恰好触发 403 保护
    sub_err_kind = "blocked_403"

    async def _fake_db_req_json(self, method, url, **kwargs):
        if "/celebrities" in url:
            if sub_err_kind == "blocked_403":
                raise SourceFetchError("douban", "HTTP 403", status_code=403, is_blocked=True, operation="douban_sub_celebrities")
            return {}  # empty_payload
        return {"id": "660001", "title": "在播有效旧值保护剧", "episodes_count": 10, "rating": {"value": 8.8}}

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _fake_tv_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season", _fake_tv_season)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", lambda self, *a, **kw: asyncio.sleep(0, result=None))
    monkeypatch.setattr(NeoDBClient, "search_catalog", lambda self, *a, **kw: asyncio.sleep(0, result=[]))
    monkeypatch.setattr(DoubanClient, "request_json", _fake_db_req_json)

    res_p = await enrich_work_full("tv", 913010)
    assert res_p["enrichment_complete"] is True
    async with factory() as db:
        w_chk = await db.get(Work, wid_air)
        gaps_chk = list((await db.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid_air, WorkRecheckGap.status == GAP_STATUS_OPEN))).all())
        snap_chk = await db.scalar(
            select(SourceSnapshot).where(SourceSnapshot.work_id == wid_air, SourceSnapshot.source == "douban", SourceSnapshot.season_number == -1)
        )
        assert w_chk is not None
        assert w_chk.sync_status == "ready" and w_chk.needs_recheck is False, "有效未过期旧值遇单次保护不得打回待复核"
        assert len(gaps_chk) == 0
        assert snap_chk.raw_payload["_celebrities_detail"]["actors"][0]["name"] == "主演甲"

        # 核验双算口径与 <= 22 SELECT SQL 预算
        select_cnt = 0
        eng = get_engine()

        def _count_sql(_conn, _cursor, statement, _params, _ctx, _many):
            nonlocal select_cnt
            if statement.lstrip().upper().startswith("SELECT"):
                select_cnt += 1

        event.listen(eng.sync_engine, "before_cursor_execute", _count_sql)
        try:
            tele = await build_aggregated_runtime_telemetry(db, allowed_sources=ALLOWED_SOURCES)
        finally:
            event.remove(eng.sync_engine, "before_cursor_execute", _count_sql)

    assert select_cnt <= 22
    tv_dual = tele["adjudication_healing"]["work_readiness_dual"]["tv"]
    assert tv_dual["total"] == 2
    assert tv_dual["complete"] == 1  # 严格完成仅含 w_air，绝不混入仅欠可选的 w_opt
    assert tv_dual["recheck"] == 1
    assert tv_dual["optional_only"] == 1
    assert tv_dual["core_ready"] == 2  # 主体可用 = 严格完成(1) + 仅待补充(1)

    # 当子资源返回真实空载荷（empty_payload）时，必须开出 subresources 缺口并转入待复核
    sub_err_kind = "empty_payload"
    monkeypatch.setattr(DoubanClient, "request_text", lambda self, *a, **kw: asyncio.sleep(0, result=(200, "", "<table><tr><td>语言:</td><td>中文</td></tr></table>")))
    res_emp = await enrich_work_full("tv", 913010)
    assert res_emp["enrichment_complete"] is False
    async with factory() as db:
        w_chk2 = await db.get(Work, wid_air)
        gaps_chk2 = list((await db.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid_air, WorkRecheckGap.status == GAP_STATUS_OPEN))).all())
        assert w_chk2.needs_recheck is True and len(gaps_chk2) >= 1


# ==================== T2：派发与唤醒统一可执行判断、入队前留库等待与混合任务裁剪 ====================


@pytest.mark.asyncio
async def test_t2_unified_gap_readiness_prequeue_parking_and_mixed_task_execution(
    v1213_env, monkeypatch: pytest.MonkeyPatch
):
    now = utcnow()
    factory = get_session_factory()

    async with factory() as db:
        w_pure_db = Work(
            media_type="movie",
            tmdb_id=913020,
            category_group="movie",
            title="纯豆瓣冷却待办电影",
            work_status="released",
            sync_status="partial",
            needs_recheck=True,
            next_check_at=now - timedelta(minutes=10),
        )
        w_mixed = Work(
            media_type="movie",
            tmdb_id=913021,
            category_group="movie",
            title="混合缺口电影",
            work_status="released",
            sync_status="partial",
            needs_recheck=True,
            next_check_at=now - timedelta(minutes=10),
        )
        db.add_all([w_pure_db, w_mixed])
        await db.flush()
        db.add_all(
            [
                WorkRecheckGap(
                    work_id=w_pure_db.id,
                    source="douban",
                    resource_kind="work_meta",
                    season_number=-1,
                    reason="source_error_or_cooldown",
                    status=GAP_STATUS_OPEN,
                    attempt_count=2,
                ),
                WorkRecheckGap(
                    work_id=w_mixed.id,
                    source="neodb",
                    resource_kind="work_meta",
                    season_number=-1,
                    reason="source_error_or_cooldown",
                    status=GAP_STATUS_OPEN,
                    attempt_count=1,
                ),
                WorkRecheckGap(
                    work_id=w_mixed.id,
                    source="douban",
                    resource_kind="work_meta",
                    season_number=-1,
                    reason="deferred_protection",
                    status=GAP_STATUS_OPEN,
                    attempt_count=3,
                    next_allowed_at=now + timedelta(hours=2),
                ),
            ]
        )
        await enqueue_system_enrich_in_tx(
            db,
            items=[("movie", 913020)],
            source_origin="scheduler_patrol",
            priority="high",
            job_name="巡检批次测试",
            item_scopes={("movie", 913020): {"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol"}},
        )
        await db.commit()
        wid_mixed = int(w_mixed.id)

    # 1) 入队后、唤醒前豆瓣进入整源保护：recover_pending_ingest_items 必须在 DB 层延后 next_retry_at，不进本地内存队列
    monkeypatch.setattr("app.services.ingest_jobs._can_wake_local_worker", lambda: True)
    monkeypatch.setattr(task_queue, "available_capacity", lambda: 32)
    rate_circuit_manager.record_failure("douban", "HTTP 403", immediate_trip=True, status_code=403, is_risk_block=True, operation="douban_subject")

    rec_res = await recover_pending_ingest_items(wake_queue=True, batch_limit=16)
    assert rec_res["enqueued"] == 0
    assert rec_res["pools"]["fast"]["cooling_parked"] == 1

    async with factory() as db:
        it_row = await db.scalar(select(IngestJobItem).where(IngestJobItem.tmdb_id == 913020))
        assert it_row is not None
        assert it_row.status == "pending"
        assert it_row.attempt_count == 0, "入队前留库等待不得消耗重试次数"
        assert it_row.next_retry_at is not None
        nra = it_row.next_retry_at.replace(tzinfo=timezone.utc) if it_row.next_retry_at.tzinfo is None else it_row.next_retry_at
        assert nra > now

        # 2) 模拟已进本地队列被领取后才遇到豆瓣新保护：零请求改期结算不得消耗 IngestJobItem.attempt_count
        it_row.next_retry_at = None
        await db.commit()

    settle_out = await process_ingest_target("movie", 913020)
    assert settle_out["partial"] is True and settle_out["error_category"] == "source_cooling_deferred"
    async with factory() as db:
        it_row2 = await db.scalar(select(IngestJobItem).where(IngestJobItem.tmdb_id == 913020))
        assert it_row2 is not None and it_row2.attempt_count == 0, "领取后零请求冷却改期必须回退 attempt_count"

    # 3) 混合任务（NeoDB 可执行 + 豆瓣 next_allowed_at 未到）：先完成 NeoDB 并销账，豆瓣 0 请求且缺口保留原 attempt_count
    rate_circuit_manager.reset_circuit("douban")
    douban_called = False

    async def _forbid_douban(self, *args, **kwargs):
        nonlocal douban_called
        douban_called = True
        return []

    monkeypatch.setattr(
        TMDBClient,
        "fetch_movie_detail",
        lambda self, tid: asyncio.sleep(
            0,
            result={"id": tid, "title": "混合缺口电影", "release_date": "2024-01-01", "status": "Released", "genres": []},
        ),
    )
    monkeypatch.setattr(
        NeoDBClient,
        "fetch_by_external_url",
        lambda self, url: asyncio.sleep(0, result={"uuid": "neo-mix-1", "title": "混合缺口电影", "category": "movie"}),
    )
    monkeypatch.setattr(DoubanClient, "search_subject", _forbid_douban)

    await enrich_work_full(
        "movie",
        913021,
        target_scope={"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol"},
    )
    assert douban_called is False, "未到 next_allowed_at 的受阻源在混合自动任务中应被裁剪跳过"
    async with factory() as db:
        open_mix = list(
            (await db.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid_mixed, WorkRecheckGap.status == GAP_STATUS_OPEN))).all()
        )
        assert [g.source for g in open_mix] == ["douban"], "NeoDB 缺口应已销账，豆瓣缺口保留"
        assert open_mix[0].attempt_count == 3


# ==================== T3：普通保鲜保底、在播时效撤回与普通复核跨轮游标 ====================


@pytest.mark.asyncio
async def test_t3_freshness_floor_quota_sla_withdrawal_and_persistent_recheck_cursor(
    v1213_env, monkeypatch: pytest.MonkeyPatch
):
    now = utcnow()
    factory = get_session_factory()

    async with factory() as db:
        rt = build_default_runtime_config()
        rt["scheduler"].update(
            {
                "enabled": True,
                "patrol_batch_limit": 20,
                "freshness_floor_quota": 2,
                "freshness_floor_min_age_seconds": 1800,
            }
        )
        await set_setting_value(db, "runtime_config", rt)

        # 构造 370 部前序受阻的到期复核作品（仅欠 NeoDB 外链，稍后让 neodb_fetch_external 冷却，使其占满前 3 页 3*120=360）
        base_due = now - timedelta(hours=3)
        for idx in range(370):
            w_blk = Work(
                media_type="movie",
                tmdb_id=920000 + idx,
                category_group="movie",
                title=f"受阻复核片{idx}",
                work_status="released",
                sync_status="partial",
                needs_recheck=True,
                next_check_at=base_due + timedelta(seconds=idx),
                first_due_at=base_due,
            )
            db.add(w_blk)
            await db.flush()
            db.add(
                WorkRecheckGap(
                    work_id=w_blk.id,
                    source="neodb",
                    resource_kind="work_meta",
                    season_number=-1,
                    reason="source_error_or_cooldown",
                    status=GAP_STATUS_OPEN,
                )
            )

        # 队尾第 4 页放置 3 部可立即执行的豆瓣已绑定复核作品
        for idx in range(3):
            w_tail = Work(
                media_type="movie",
                tmdb_id=921000 + idx,
                category_group="movie",
                title=f"队尾可执行片{idx}",
                work_status="released",
                sync_status="partial",
                needs_recheck=True,
                next_check_at=base_due + timedelta(seconds=500 + idx),
                first_due_at=base_due,
            )
            db.add(w_tail)
            await db.flush()
            db.add_all(
                [
                    ExternalLink(work_id=w_tail.id, season_number=-1, source="douban", external_id=f"7700{idx}"),
                    WorkRecheckGap(
                        work_id=w_tail.id,
                        source="douban",
                        resource_kind="work_meta",
                        season_number=-1,
                        reason="deferred_protection",
                        status=GAP_STATUS_OPEN,
                    ),
                ]
            )

        # 放置 3 部高龄普通保鲜作品 + 25 个在途积压项（使 backlog_elevated=True）
        for idx in range(3):
            db.add(
                Work(
                    media_type="movie",
                    tmdb_id=922000 + idx,
                    category_group="movie",
                    title=f"高龄保鲜片{idx}",
                    work_status="released",
                    sync_status="ready",
                    needs_recheck=False,
                    next_check_at=now - timedelta(hours=2),
                )
            )
        await enqueue_system_enrich_in_tx(
            db,
            items=[("tv", 990000 + i) for i in range(25)],
            source_origin="scheduler_patrol",
            priority="bulk",
            job_name="模拟积压队列",
        )
        await db.commit()

    # 让 neodb_fetch_external 处于单操作冷却（TMDB 与豆瓣核心源均健康）
    rate_circuit_manager.record_operation_cooldown(
        "neodb",
        "neodb_fetch_external",
        now + timedelta(minutes=30),
        reason="429 cooldown",
    )
    sched = PatrolScheduler()

    # 第 1 轮巡检：前 3 页 (360 部) 全部受阻，未到队尾 -> 保存跨轮游标；同时核心源健康，保鲜保底派发 2 部
    await sched.run_once(include_trending=False)
    st1 = sched.status()["patrol_lane_stats"]
    assert st1["recheck_cursor_persisted"] is True and st1["recheck_cursor_work_id"] > 0
    assert st1["freshness_floor_applied"] == 2
    assert st1["freshness"]["dispatched"] == 2

    # 第 2 轮巡检：从跨轮游标直接续扫第 4 页，成功命中并派发队尾 3 部可执行复核作品，随后游标归零
    await sched.run_once(include_trending=False)
    st2 = sched.status()["patrol_lane_stats"]
    assert st2["recheck"]["dispatched"] == 3
    assert st2["recheck_cursor_persisted"] is False

    # 当豆瓣进入保护时，保鲜保底必须自动撤回
    rate_circuit_manager.record_failure("douban", "HTTP 403", immediate_trip=True, status_code=403, is_risk_block=True)
    await sched.run_once(include_trending=False)
    st3 = sched.status()["patrol_lane_stats"]
    assert st3["freshness_floor_applied"] == 0
    assert st3["freshness_floor_withdrawn_reason"] == "core_source_cooling"


# ==================== T5：NeoDB 外链规范化合并、正缓存、两路分开排期与连续 429 退避 ====================


@pytest.mark.asyncio
async def test_t5_neodb_canonical_url_positive_cache_separate_scheduling_and_consecutive_429(v1213_env):
    clear_neodb_route_cache()
    rate_circuit_manager.reset_circuit("neodb")
    rate_circuit_manager.update_policy("neodb", rate_per_sec=100.0, jitter_max_sec=0.0)
    rate_circuit_manager.configure_operation_min_interval("neodb", "neodb_fetch_external", 0.05)

    # 1) 规范化后相同的两条外链（http 无 www 带参数 vs https 带 www 尾斜杠）
    u1 = "http://themoviedb.org/tv/77889/?language=zh-CN#top"
    u2 = "https://www.themoviedb.org/tv/77889/"
    assert normalize_neodb_external_url(u1) == normalize_neodb_external_url(u2) == "https://www.themoviedb.org/tv/77889"

    ext_http_calls = 0
    uuid_http_calls = 0
    ext_mode = "200"
    ra_header: str | None = "2"

    async def _neo_handler(request: httpx.Request) -> httpx.Response:
        nonlocal ext_http_calls, uuid_http_calls
        url_s = str(request.url)
        if "/api/catalog/fetch" in url_s:
            ext_http_calls += 1
            await asyncio.sleep(0.02)
            if ext_mode == "200":
                return httpx.Response(200, json={"uuid": "neo-77889", "title": "双路排期剧", "category": "tv"})
            headers = {"Retry-After": ra_header} if ra_header is not None else {}
            return httpx.Response(429, headers=headers, json={"message": "Too Many Requests"})
        uuid_http_calls += 1
        return httpx.Response(200, json={"uuid": "neo-bound-1", "title": "已绑定剧", "category": "tv"})

    class _MockNeo(NeoDBClient):
        def _build_client(self, headers=None, follow_redirects=False):
            return httpx.AsyncClient(transport=httpx.MockTransport(_neo_handler), follow_redirects=False)

    neo = _MockNeo({"sources": {"neodb": {"enabled": True, "external_url_cache_ttl_seconds": 60}}})

    # 并发查询 u1 和 u2：单飞合并仅发 1 次 HTTP；随后再次查询命中正缓存（0 新增 HTTP）
    r_a, r_b = await asyncio.gather(neo.fetch_by_external_url(u1), neo.fetch_by_external_url(u2))
    assert ext_http_calls == 1
    assert r_a["uuid"] == r_b["uuid"] == "neo-77889"
    r_c = await neo.fetch_by_external_url(u1)
    assert r_c["uuid"] == "neo-77889" and ext_http_calls == 1
    n_stats = get_neodb_reduction_stats()
    assert n_stats["external_singleflight_merged"] == 1
    assert n_stats["external_positive_cache_hits"] == 1

    # 2) 外链连续 429（含有效头与缺失头）：独立冷却外链操作且跨任务指数延长等待，绝不缓存为查无此片，且绝不封锁已绑定 UUID 通道
    ext_mode = "429"
    ra_header = "2"
    with pytest.raises(SourceFetchError):
        await neo.fetch_by_external_url("https://www.themoviedb.org/tv/88001")
    cd1 = rate_circuit_manager.get_source_cooldown_until("neodb", operation="neodb_fetch_external")
    assert cd1 is not None

    # 已绑定 UUID 通道不受外链 429 影响，立即可执行
    assert rate_circuit_manager.is_source_blocked_or_cooling("neodb") is False
    assert rate_circuit_manager.is_source_blocked_or_cooling("neodb", operation="neodb_fetch_uuid") is False
    bound_res = await neo.fetch_by_uuid("neo-bound-1", media_type="tv")
    assert bound_res is not None and bound_res["uuid"] == "neo-bound-1" and uuid_http_calls == 1

    # 模拟第 1 次外链冷却到期后再次命中无头 429 -> 记录 local_fallback 且连续第 2 次退避延长
    rate_circuit_manager._circuits["neodb"].operation_cooldowns.pop("neodb_fetch_external", None)
    ra_header = None
    t_before_2nd = datetime.now(timezone.utc)
    with pytest.raises(SourceFetchError):
        await neo.fetch_by_external_url("https://www.themoviedb.org/tv/88001")
    snap_neo = rate_circuit_manager.snapshot_status()["neodb"]
    assert snap_neo["op_consecutive_429"]["neodb_fetch_external"] == 2
    assert snap_neo["op_retry_after_sources"]["neodb_fetch_external"] == {"header": 1, "local_fallback": 1}
    cd2 = rate_circuit_manager.get_source_cooldown_until("neodb", operation="neodb_fetch_external")
    assert cd2 is not None and (cd2 - t_before_2nd).total_seconds() >= 3.5

    # 恢复 200 后，此前 429 的 URL 未被写成负缓存，可正常取回
    rate_circuit_manager._circuits["neodb"].operation_cooldowns.pop("neodb_fetch_external", None)
    ext_mode = "200"
    rec_88001 = await neo.fetch_by_external_url("https://www.themoviedb.org/tv/88001")
    assert rec_88001 is not None and rec_88001["uuid"] == "neo-77889"
    rate_circuit_manager.configure_operation_min_interval("neodb", "neodb_fetch_external", 2.5)


# ==================== T6：Bangumi 分页已验证页复用、断页保留完整集表、版本/总数变化与重复集拦截 ====================


@pytest.mark.asyncio
async def test_t6_bangumi_episode_pagination_resume_total_change_version_switch_and_duplicate_guard(
    v1213_env, monkeypatch: pytest.MonkeyPatch
):
    clear_bangumi_episode_page_cache()
    bgm = BangumiClient({"sources": {"bangumi": {"enabled": True}}})

    def _make_ep(ep_num: int, *, ep_id: int | None = None) -> dict[str, Any]:
        return {"id": ep_id if ep_id is not None else (10000 + ep_num), "type": 0, "ep": ep_num, "sort": ep_num, "name": f"EP{ep_num}"}

    prior_240 = [_make_ep(i) for i in range(1, 241)]
    full_250 = [_make_ep(i) for i in range(1, 251)]
    fetched_offsets: list[int] = []
    fail_offset_100 = True
    reported_total = 250
    inject_dup_on_last = False

    async def _fake_bgm_req_json(self, method, url, *, params=None, **kwargs):
        off = int((params or {}).get("offset", 0))
        lim = int((params or {}).get("limit", 100))
        fetched_offsets.append(off)
        if off == 100 and fail_offset_100:
            raise SourceFetchError("bangumi", "ReadTimeout on page 1", operation="bangumi_episodes", error_kind="timeout", retryable=True)
        src_eps = [_make_ep(i) for i in range(1, reported_total + 1)]
        chunk = src_eps[off : off + lim]
        if inject_dup_on_last and off == 200 and chunk:
            chunk[0] = dict(src_eps[0])  # 注入跨页重复 episode id
        return {"total": reported_total, "limit": lim, "offset": off, "data": chunk}

    monkeypatch.setattr(BangumiClient, "request_json", _fake_bgm_req_json)

    subj_v1 = {"id": 50001, "eps": 250, "total_episodes": 250, "date": "2025-10-01"}
    sig_v1 = compute_bangumi_subject_version_sig(subj_v1)

    # 1) 第 1 次抓取：第 0 页成功，第 1 页超时 -> 保留上次完整 240 集，不清空已有集数，且第 0 页写入已验证缓存
    eps_attempt1 = await bgm.fetch_episodes(50001, limit=100, subject_version_sig=sig_v1, prior_complete_episodes=prior_240)
    assert len(eps_attempt1) == 240
    assert fetched_offsets == [0, 100]
    assert bgm.last_episodes_pagination_meta["complete"] is False
    assert bgm.last_episodes_pagination_meta["used_prior_complete"] is True
    assert bgm.last_episodes_pagination_meta["verified_pages"] == [0]

    # 2) 第 2 次抓取（相同版本）：自动复用已验证的第 0 页（0 请求），仅补抓第 1、2 页并完整发布 250 集
    fetched_offsets.clear()
    fail_offset_100 = False
    eps_attempt2 = await bgm.fetch_episodes(50001, limit=100, subject_version_sig=sig_v1, prior_complete_episodes=prior_240)
    assert len(eps_attempt2) == 250 and eps_attempt2 == full_250
    assert fetched_offsets == [100, 200], "相同版本续抓必须跳过已验证的第 0 页，仅补缺失页"
    assert bgm.last_episodes_pagination_meta["complete"] is True
    assert bgm.last_episodes_pagination_meta["pages_reused"] == 1
    assert bgm.last_episodes_pagination_meta["pages_fetched"] == 2

    # 3) 版本切换（250 -> 260）：废弃旧页从第 0 页完整重抓，严禁拼接旧页
    fetched_offsets.clear()
    reported_total = 260
    subj_v2 = {"id": 50001, "eps": 260, "total_episodes": 260, "date": "2025-10-01"}
    sig_v2 = compute_bangumi_subject_version_sig(subj_v2)
    eps_v2 = await bgm.fetch_episodes(50001, limit=100, subject_version_sig=sig_v2, prior_complete_episodes=eps_attempt2)
    assert len(eps_v2) == 260
    assert fetched_offsets == [0, 100, 200], "版本变化后严禁复用旧页拼接"

    # 4) 同版本签名下上游响应 total 突变（260 -> 262）：检测到 total 不一致时自动作废旧缓存重抓第 0 页
    clear_bangumi_episode_page_cache()
    fail_offset_100 = True
    reported_total = 260
    await bgm.fetch_episodes(50001, limit=100, subject_version_sig=sig_v2, prior_complete_episodes=prior_240)
    fetched_offsets.clear()
    fail_offset_100 = False
    reported_total = 262
    eps_total_changed = await bgm.fetch_episodes(50001, limit=100, subject_version_sig=sig_v2, prior_complete_episodes=prior_240)
    assert len(eps_total_changed) == 262
    assert 0 in fetched_offsets, "上游 total 变化时必须回退重抓第 0 页，禁止新旧页混拼"
    assert bgm.last_episodes_pagination_meta["version_reset_happened"] is True

    # 5) 跨页重复集 ID：完整性校验拦截，回退保留上次完整集表
    clear_bangumi_episode_page_cache()
    reported_total = 250
    inject_dup_on_last = True
    eps_dup_guarded = await bgm.fetch_episodes(50001, limit=100, subject_version_sig=sig_v1, prior_complete_episodes=prior_240)
    assert len(eps_dup_guarded) == 240
    assert bgm.last_episodes_pagination_meta["complete"] is False
    assert "duplicate_episode_id" in bgm.last_episodes_pagination_meta["reason"]


# ==================== T7：TMDB 稳定完结季按版本复用英文与唯一请求计量 ====================


@pytest.mark.asyncio
async def test_t7_tmdb_stable_finished_en_versioned_reuse_and_unique_request_accounting(
    v1213_env, monkeypatch: pytest.MonkeyPatch
):
    factory = get_session_factory()
    async with factory() as db:
        await set_setting_value(
            db,
            "sources_config",
            {
                "sources": {
                    "tmdb": {"enabled": True, "api_key": "fake-tmdb"},
                    "douban": {"enabled": False},
                    "neodb": {"enabled": False},
                    "bangumi": {"enabled": False},
                }
            },
        )
        rt = build_default_runtime_config()
        rt["scheduler"]["targeted_ingest_mode"] = "observe"
        await set_setting_value(db, "runtime_config", rt)
        await db.commit()

    http_log: list[str] = []
    s1_ep2_title = "第2集"

    async def _fake_tv_detail(self, tid):
        http_log.append("detail")
        return {
            "id": tid,
            "name": "多季版本复用剧",
            "original_name": "Versioned Reuse Show",
            "first_air_date": "2022-01-01",
            "status": "Returning Series",
            "genres": [{"name": "Drama"}],
            "seasons": [
                {"id": 701, "season_number": 1, "name": "S1", "air_date": "2022-01-01", "episode_count": 3, "overview": "完结季"},
                {"id": 702, "season_number": 2, "name": "S2", "air_date": "2026-12-01", "episode_count": 3, "overview": "在播季"},
            ],
        }

    async def _fake_tv_season(
        self,
        tid: int,
        season_number: int,
        *,
        existing_en_raw=None,
        existing_zh_raw=None,
        reuse_en_if_unchanged: bool = False,
    ):
        http_log.append(f"s{season_number}_zh")
        if season_number == 1:
            zh = {
                "air_date": "2022-01-01",
                "episodes": [
                    {"id": 101, "episode_number": 1, "name": "第1集", "air_date": "2022-01-01", "episode_type": "standard"},
                    {"id": 102, "episode_number": 2, "name": s1_ep2_title, "air_date": "2022-01-08", "episode_type": "finale"},
                    {"id": 103, "episode_number": 3, "name": "预告", "air_date": "2021-12-25", "episode_type": "standard"},
                ],
            }
            en = {
                "episodes": [
                    {"id": 101, "episode_number": 1, "name": "Ep 1", "air_date": "2022-01-01"},
                    {"id": 102, "episode_number": 2, "name": "Ep 2", "air_date": "2022-01-08"},
                    {"id": 103, "episode_number": 3, "name": "Official Trailer", "air_date": "2021-12-25"},
                ]
            }
        else:
            zh = {
                "air_date": "2026-12-01",
                "episodes": [
                    {"id": 201, "episode_number": 1, "name": "第1集", "air_date": "2026-12-01", "episode_type": "standard"},
                    {"id": 202, "episode_number": 2, "name": "第2集", "air_date": "2027-02-01", "episode_type": "standard"},
                    {"id": 203, "episode_number": 3, "name": "第3集", "air_date": "2027-02-08", "episode_type": "standard"},
                ],
            }
            en = {
                "episodes": [
                    {"id": 201, "episode_number": 1, "name": "S2E1", "air_date": "2026-12-01"},
                    {"id": 202, "episode_number": 2, "name": "S2E2", "air_date": "2027-02-01"},
                    {"id": 203, "episode_number": 3, "name": "S2E3", "air_date": "2027-02-08"},
                ]
            }
        if reuse_en_if_unchanged and self._can_reuse_en_season_snapshot(zh, existing_zh_raw, existing_en_raw, expected_episode_count=3):
            return zh, existing_en_raw
        http_log.append(f"s{season_number}_en")
        return zh, en

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _fake_tv_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season", _fake_tv_season)

    # 1) 首次入库：全部中英文拉取 (detail + s1_zh + s1_en + s2_zh + s2_en = 5)
    await enrich_work_full("tv", 913070)
    assert http_log == ["detail", "s1_zh", "s1_en", "s2_zh", "s2_en"]

    # 1b) observe 模式下待复核基线：完整记录唯一可省请求数（整季跳过 2 与英文复用 1 重合在 S1 时唯一可省 = 2 而非 3）
    async with factory() as db:
        w = await db.scalar(select(Work).where(Work.tmdb_id == 913070))
        w.needs_recheck = True
        await db.commit()
    res_obs_base = await enrich_work_full("tv", 913070)
    tp = res_obs_base["targeted_plan"]
    assert tp["would_skip_tmdb_seasons"] == [1]
    assert tp["would_reuse_en_seasons"] == [1]
    assert tp["would_save_unique_tmdb_requests"] == 2, "整季跳过(2)与英文复用(1)重合在 S1 时唯一可省请求数必须为 2 而非 3"

    # 开启 observe 待复核英文按版本复用开关验证实际省去 s1_en，同时在播 s2 必须重查 en
    async with factory() as db:
        w = await db.scalar(select(Work).where(Work.tmdb_id == 913070))
        w.needs_recheck = True
        rt = build_default_runtime_config()
        rt["scheduler"]["targeted_ingest_mode"] = "observe"
        rt["scheduler"]["tmdb_reuse_stable_en_in_recheck_observe"] = True
        await set_setting_value(db, "runtime_config", rt)
        await db.commit()

    http_log.clear()
    await enrich_work_full("tv", 913070)
    assert "s1_zh" in http_log and "s1_en" not in http_log, "稳定完结且版本未变的 S1 应省去英文请求"
    assert "s2_zh" in http_log and "s2_en" in http_log, "在播季 S2 必须重查中英文"

    # 校验复用英文后 S1 第 3 集 Official Trailer 仍被识别为预告（正片集数保持 2）
    async with factory() as db:
        w = await db.scalar(select(Work).where(Work.tmdb_id == 913070))
        s1_row = await db.scalar(select(Season).where(Season.work_id == w.id, Season.season_number == 1))
        assert s1_row.total_episodes == 2
        w.needs_recheck = True
        await db.commit()

    # 2) S1 中文数据版本发生变化（标题修订）-> 自动触发重抓 s1_en；强制全量 force_all_seasons 同样必须重查
    s1_ep2_title = "第2集（修订版）"
    http_log.clear()
    await enrich_work_full("tv", 913070)
    assert "s1_en" in http_log, "季数据版本变化后必须重查英文快照"

    http_log.clear()
    await enrich_work_full("tv", 913070, force_all_seasons=True)
    assert "s1_en" in http_log and "s2_en" in http_log, "人工强制全量必须重查所有季中英文"

    # 3) 模拟旧英文快照缺集（缺页）-> 即使中文未变也必须重查 s1_en
    async with factory() as db:
        w = await db.scalar(select(Work).where(Work.tmdb_id == 913070))
        w.needs_recheck = True
        snap_s1 = await db.scalar(
            select(SourceSnapshot).where(SourceSnapshot.work_id == w.id, SourceSnapshot.source == "tmdb", SourceSnapshot.season_number == 1)
        )
        broken_raw = dict(snap_s1.raw_payload)
        broken_raw["en"] = {"episodes": broken_raw["en"]["episodes"][:1]}  # 仅剩 1 集，少于 expected 3 集
        snap_s1.raw_payload = broken_raw
        await db.commit()

    http_log.clear()
    await enrich_work_full("tv", 913070)
    assert "s1_en" in http_log, "旧英文快照缺集时严禁复用，必须重查"

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import event, select

from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry, upsert_service_heartbeat
from app.core.config import get_settings
from app.core.limiter import CircuitOpenError, rate_circuit_manager
from app.core.log_archiver import current_cst_week_key
from app.core.progress import patrol_trend, query_backlog_patrol_history
from app.core.queue import TaskPriority, task_queue
from app.core.usage_buffer import usage_buffer
from app.db.init_db import (
    ALLOWED_SOURCES,
    build_default_runtime_config,
    build_default_sources_config,
    init_database,
    set_setting_value,
)
from app.db.models import (
    EmbyStagedCandidate,
    ExternalLink,
    IngestJob,
    IngestJobItem,
    SourceSnapshot,
    Work,
    WorkRecheckGap,
    utcnow,
)
from app.db.session import close_engine, get_engine, get_session_factory
from app.services.emby_sync import evaluate_emby_expansion_gate, sync_from_emby_server
from app.services.gaps import (
    GAP_STATUS_OPEN,
    GAP_STATUS_RESOLVED,
    compute_cooling_defer_until,
    evaluate_work_gap_readiness,
    is_work_in_targeted_sample,
    reconcile_work_gaps_after_enrich,
    resolve_targeted_ingest_decision,
)
from app.services.ingest import _compute_douban_reusable_subresources, enrich_work_full
from app.services.ingest_jobs import (
    create_ingest_job_in_tx,
    enqueue_system_enrich_in_tx,
    merge_claimed_scopes,
    process_ingest_target,
    recover_pending_ingest_items,
)
from app.services.mediaflow_metadata import (
    build_douban_search_need_summary,
    get_mediaflow_mapping_stats,
    is_independent_episode_evidence,
    lookup_mediaflow_douban_binding,
    reset_mediaflow_mapping_stats,
    validate_mediaflow_mapping_item,
)
from app.services.scheduler import PatrolScheduler
from app.sources.douban import DoubanClient, get_douban_reduction_stats, reset_douban_reduction_stats


@pytest_asyncio.fixture()
async def v1211_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = tmp_path / "data"
    posters_dir = tmp_path / "posters"
    logs_dir = tmp_path / "logs"
    db_file = data_dir / "v1211.db"

    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_LOG_DIR", str(logs_dir))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")
    monkeypatch.setenv("MEDIADB_RUN_EMBEDDED_WORKER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "true")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    usage_buffer.clear()
    task_queue.clear()
    rate_circuit_manager._circuits.clear()
    rate_circuit_manager._buckets.clear()
    rate_circuit_manager._windows.clear()
    reset_douban_reduction_stats()
    reset_mediaflow_mapping_stats()

    await init_database()

    async with get_session_factory()() as db:
        sc = build_default_sources_config()
        sc["sources"]["tmdb"]["api_key"] = "tmdb-v1211-test-key"
        sc["sources"]["tmdb"]["enabled"] = True
        sc["sources"]["douban"]["enabled"] = True
        sc["sources"]["neodb"]["enabled"] = True
        sc["sources"]["bangumi"]["enabled"] = False
        await set_setting_value(db, "sources_config", sc)
        rt = build_default_runtime_config()
        rt["scheduler"]["targeted_ingest_mode"] = "observe"
        rt["scheduler"]["targeted_ingest_sample_percent"] = 100
        rt["scheduler"]["patrol_batch_limit"] = 50
        await set_setting_value(db, "runtime_config", rt)
        await db.commit()

    yield tmp_path

    await task_queue.stop()
    await cache.clear()
    await close_engine()
    get_settings.cache_clear()


def test_p0_1_unified_sampling_matrix_and_origin_guards():
    """P0-1：验证 0/5/20/100% 固定分桶抽样矩阵、回切 observe 重审陈旧 auto_patrol 任务、用户显式窄范围不被扩大"""
    open_gaps = [{"source": "douban", "resource_kind": "work_meta", "season_number": -1}]

    def _run_matrix(mode: str, pct: int) -> tuple[int, int]:
        bucket_hits = 0
        douban_only_plans = 0
        for tid in range(1, 1001):
            in_b = is_work_in_targeted_sample("movie", tid, pct)
            if in_b:
                bucket_hits += 1
            # 模拟调度器构造的自动巡检任务进入 Worker 决策
            sched_scope = (
                {
                    "mode": "targeted",
                    "sources": ["douban"],
                    "targets": [{"source": "douban", "resource_kind": "work_meta", "season_number": -1}],
                    "trigger": "patrol_recheck",
                    "plan_origin": "auto_patrol",
                    "sampled_in": True,
                }
                if (mode == "active" and in_b)
                else {"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol", "sampled_in": in_b}
            )
            dec = resolve_targeted_ingest_decision(
                media_type="movie",
                tmdb_id=tid,
                sched_cfg={"targeted_ingest_mode": mode, "targeted_ingest_sample_percent": pct},
                target_scope=sched_scope,
                sources_filter=None,
                force_all_seasons=False,
                is_first_ingest=False,
                is_work_airing=False,
                open_gaps=open_gaps,
                reusable_verified_sources=set(),
                has_tmdb_work_snap=True,
            )
            if dec["allowed_sources"] == {"douban"}:
                douban_only_plans += 1
        return bucket_hits, douban_only_plans

    h_obs, p_obs = _run_matrix("observe", 5)
    assert h_obs > 0 and p_obs == 0

    h_0, p_0 = _run_matrix("active", 0)
    assert h_0 == 0 and p_0 == 0, "active + 0% 必须缩减 0 部"

    h_5, p_5 = _run_matrix("active", 5)
    assert h_5 == p_5 and 25 <= p_5 <= 75

    h_20, p_20 = _run_matrix("active", 20)
    assert h_20 == p_20 and p_20 > p_5

    h_100, p_100 = _run_matrix("active", 100)
    assert h_100 == 1000 and p_100 == 1000

    # 陈旧队列中的 auto_patrol 窄范围任务：切回 observe 后应自动重审回退到全量观察，绝不继续缩减
    stale_auto = {
        "mode": "targeted",
        "sources": ["douban"],
        "targets": [{"source": "douban", "resource_kind": "work_meta", "season_number": -1}],
        "trigger": "patrol_recheck",
        "plan_origin": "auto_patrol",
        "sampled_in": True,
    }
    dec_reverted = resolve_targeted_ingest_decision(
        media_type="movie",
        tmdb_id=101,
        sched_cfg={"targeted_ingest_mode": "observe", "targeted_ingest_sample_percent": 100},
        target_scope=stale_auto,
        sources_filter=None,
        force_all_seasons=False,
        is_first_ingest=False,
        is_work_airing=False,
        open_gaps=open_gaps,
        reusable_verified_sources=set(),
        has_tmdb_work_snap=True,
    )
    assert dec_reverted["stale_auto_scope_reverted"] is True
    assert dec_reverted["allowed_sources"] == {"tmdb", "neodb", "bangumi", "douban"}

    # 用户显式窄范围任务：即使处于 observe 模式也绝不被扩成全量
    user_narrow = {
        "mode": "targeted",
        "sources": ["douban"],
        "targets": [{"source": "douban", "resource_kind": "subresources", "season_number": -1}],
        "plan_origin": "user_explicit",
    }
    dec_user = resolve_targeted_ingest_decision(
        media_type="movie",
        tmdb_id=101,
        sched_cfg={"targeted_ingest_mode": "observe", "targeted_ingest_sample_percent": 0},
        target_scope=user_narrow,
        sources_filter=None,
        force_all_seasons=False,
        is_first_ingest=False,
        is_work_airing=False,
        open_gaps=open_gaps,
        reusable_verified_sources=set(),
        has_tmdb_work_snap=True,
    )
    assert dec_user["allowed_sources"] == {"douban"}
    assert dec_user["explicit_targeted_scope"] is True


@pytest.mark.asyncio
async def test_p0_2_cooling_defer_and_mixed_intent_settlement_guards(v1211_env, monkeypatch: pytest.MonkeyPatch):
    """P0-2：全量巡检混入用户定向请求必须清空 patrol_recheck；冷却延后与部分失败严禁共享结算后到用户全量任务"""
    # 1. merge_claimed_scopes 混批保护：full巡检 + 无trigger用户定向 -> 清空 trigger
    mixed = merge_claimed_scopes(
        [
            {"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol"},
            {"mode": "targeted", "sources": ["douban"], "targets": [{"source": "douban", "resource_kind": "work_meta", "season_number": -1}]},
        ]
    )
    assert mixed["mode"] == "full"
    assert "trigger" not in mixed
    assert mixed.get("plan_origin") != "auto_patrol"

    # 2. 冷却延后不得共享结算领取后新到达的同目标用户全量任务
    from app.services import ingest as ingest_mod

    factory = get_session_factory()
    async with factory() as db:
        await enqueue_system_enrich_in_tx(
            db,
            items=[("tv", 812110)],
            source_origin="scheduler_patrol",
            priority="high",
            job_name="巡检冷却延后测试",
            item_scopes={("tv", 812110): {"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol"}},
        )
        await db.commit()

    async def fake_deferred_enrich(media_type: str, tmdb_id: int, **kwargs):
        # 模拟在巡检抓取期间，用户提交了同一目标的手动全量请求
        async with factory() as db2:
            await create_ingest_job_in_tx(
                db2,
                job_name="用户迟到手动全量",
                source_format="text",
                items=[(media_type, tmdb_id)],
                priority="fast",
            )
            await db2.commit()
        return {
            "ok": True,
            "media_type": media_type,
            "tmdb_id": tmdb_id,
            "fetched_sources": [],
            "verified_sources": [],
            "errors": {},
            "failed_seasons": {},
            "enrichment_complete": False,
            "deferred_cooling": True,
            "deferred_sources": ["douban"],
            "deferred_until": (utcnow() + timedelta(minutes=20)).isoformat(),
            "defer_reason": "source_cooling_deferred",
        }

    monkeypatch.setattr(ingest_mod, "enrich_work_full", fake_deferred_enrich)
    res_def = await process_ingest_target("tv", 812110)
    assert res_def["settled_count"] == 1
    async with factory() as db:
        rows = list(
            (await db.scalars(select(IngestJobItem).where(IngestJobItem.tmdb_id == 812110).order_by(IngestJobItem.id.asc()))).all()
        )
    assert len(rows) == 2
    assert rows[0].status == "partial" and rows[0].error_category == "source_cooling_deferred"
    assert rows[1].status == "pending", "冷却延后严禁顺带结算后来到达的用户全量任务"

    # 3. 普通 partial（仅 TMDB 验证成功、豆瓣失败）不得结算后到的全量用户任务
    async def fake_partial_enrich(media_type: str, tmdb_id: int, **kwargs):
        async with factory() as db2:
            await create_ingest_job_in_tx(
                db2,
                job_name="用户迟到全量2",
                source_format="text",
                items=[(media_type, tmdb_id)],
                priority="fast",
            )
            await db2.commit()
        return {
            "ok": True,
            "media_type": media_type,
            "tmdb_id": tmdb_id,
            "fetched_sources": ["tmdb"],
            "verified_sources": ["tmdb"],
            "errors": {"douban": "CircuitOpenError"},
            "failed_seasons": {},
            "enrichment_complete": False,
        }

    monkeypatch.setattr(ingest_mod, "enrich_work_full", fake_partial_enrich)
    res_part = await process_ingest_target("tv", 812110)
    assert res_part["settled_count"] == 1
    async with factory() as db:
        rows2 = list(
            (await db.scalars(select(IngestJobItem).where(IngestJobItem.tmdb_id == 812110).order_by(IngestJobItem.id.asc()))).all()
        )
    assert len(rows2) == 3
    assert rows2[2].status == "pending", "部分成功（仅 TMDB）不得误结算后到的全量用户任务"


@pytest.mark.asyncio
async def test_p0_3_bounded_queue_scan_491_492_no_false_alarm_and_tail_reachable(v1211_env):
    """4.1 节复现验证：491 个全部已在本地队列时零误报；新增第 492 个队尾目标在有界轮次内必被唤醒"""
    factory = get_session_factory()
    async with factory() as db:
        job = IngestJob(job_name="491压力复现", job_kind="user_batch", media_type="tv", source_format="text", priority="high", total_count=491)
        db.add(job)
        await db.flush()
        now = utcnow()
        for i in range(1, 492):
            db.add(
                IngestJobItem(
                    job_id=job.id,
                    media_type="tv",
                    tmdb_id=700000 + i,
                    priority=int(TaskPriority.AIRING_HIGH),
                    status="pending",
                    created_at=now,
                    updated_at=now,
                )
            )
        await db.commit()

    # 让 task_queue 处于运行态（不拉起真实消费任务，用暂停处理占位模拟 491 个已在本地队列）
    task_queue._running = True
    task_queue._max_queue_size = 512
    for i in range(1, 492):
        ok = await task_queue.enqueue(
            "ingest_target",
            {"media_type": "tv", "tmdb_id": 700000 + i},
            priority=TaskPriority.AIRING_HIGH,
            dedup_key=f"ingest_target:tv:{700000 + i}",
            require_running=True,
        )
        assert ok is True

    # 连续跑 3 轮：容量剩余 21，全部 491 个已在本地，绝不可误报 zero_wake_streak
    for _ in range(3):
        rec = await recover_pending_ingest_items(reclaim_other_owners=False, wake_queue=True, check_legacy_jobs=False)
        assert rec["enqueued"] == 0
        assert rec["pools"]["fast"]["confirmed_unqueued"] == 0
        assert rec["stall_reason"] in ("scan_pending_continuation", "all_runnable_already_queued_locally")

    # 加入第 492 个队尾未入队目标，连续有界续扫必在 3 轮内精准命中唤醒
    async with factory() as db:
        j_tail = IngestJob(job_name="492队尾目标", job_kind="user_batch", media_type="tv", source_format="text", priority="high", total_count=1)
        db.add(j_tail)
        await db.flush()
        db.add(
            IngestJobItem(
                job_id=j_tail.id,
                media_type="tv",
                tmdb_id=700492,
                priority=int(TaskPriority.AIRING_HIGH),
                status="pending",
                created_at=utcnow(),
                updated_at=utcnow(),
            )
        )
        await db.commit()

    woken_492 = False
    for _ in range(4):
        rec2 = await recover_pending_ingest_items(reclaim_other_owners=False, wake_queue=True, check_legacy_jobs=False)
        if rec2["enqueued"] >= 1 and task_queue.has_inflight("ingest_target:tv:700492"):
            woken_492 = True
            break
    assert woken_492 is True, "静态队列中游标持续推进后，第 492 个队尾目标必须在有界轮次内被唤醒"
    task_queue._running = False


@pytest.mark.asyncio
async def test_p0_400_item_isolation_vs_multi_400_op_pause_vs_403_and_429(v1211_env):
    """2.3 节回归：单条 400 隔离不触发整源熔断；3 个独立条目连续 400 暂停该操作；403 触发整源保护；429 严格遵循 Retry-After"""
    rate_circuit_manager.reset_circuit("douban")

    # 1. 同一坏条目连续 2 次 HTTP 400 -> 隔离该条目，不触发整源熔断
    for _ in range(2):
        rate_circuit_manager.record_failure(
            "douban",
            "HTTP 400 (op=douban_subject)",
            status_code=400,
            operation="douban_subject",
            target_key="subject:9990001",
            error_class="item_400_isolated",
        )
    st1 = rate_circuit_manager.snapshot_status()["douban"]
    assert st1["status"] == "closed", "单条坏 ID 400 绝不应触发豆瓣整源 900s 熔断"
    assert st1["http_400_item_isolated_count"] == 2
    iso_hit, _ = rate_circuit_manager.is_item_isolated("douban", "douban_subject", "subject:9990001")
    assert iso_hit is True

    # 2. 另外 2 个独立条目也返回 400（累计 3 个独立目标）-> 仅暂停 douban_subject 操作，不影响 douban_search
    rate_circuit_manager.record_failure(
        "douban", "HTTP 400", status_code=400, operation="douban_subject", target_key="subject:9990002"
    )
    rate_circuit_manager.record_failure(
        "douban", "HTTP 400", status_code=400, operation="douban_subject", target_key="subject:9990003"
    )
    st2 = rate_circuit_manager.snapshot_status()["douban"]
    assert st2["status"] == "closed", "多条目单操作 400 仅应暂停该操作而非整源熔断"
    assert st2["http_400_op_paused_count"] == 1
    assert rate_circuit_manager.is_source_blocked_or_cooling("douban", operation="douban_subject") is True
    assert rate_circuit_manager.is_source_blocked_or_cooling("douban", operation="douban_search") is False

    # 3. 429 + Retry-After -> 严格遵循操作冷却截止时间
    ra_at = utcnow() + timedelta(seconds=90)
    rate_circuit_manager.record_failure(
        "neodb", "429", status_code=429, operation="neodb_fetch_external", retry_after_at=ra_at
    )
    with pytest.raises(CircuitOpenError):
        rate_circuit_manager.check_circuit("neodb", operation="neodb_fetch_external")
    assert rate_circuit_manager.is_source_blocked_or_cooling("neodb", operation="neodb_fetch_uuid") is False

    # 4. 403 风控 -> 立即触发整源保护
    rate_circuit_manager.record_failure(
        "douban", "HTTP 403", immediate_trip=True, status_code=403, is_risk_block=True, operation="douban_search"
    )
    st3 = rate_circuit_manager.snapshot_status()["douban"]
    assert st3["status"] == "open"
    assert st3["http_403_418_count"] == 1
    assert st3["risk_block_count"] == 1


@pytest.mark.asyncio
async def test_p0_cross_season_douban_subresources_and_first_due_at_and_telemetry(v1211_env):
    """4.3 节跨季豆瓣子资源防误销 + 4.2 节 first_due_at 保真 + 跨进程 sent_count 与到期交集对账"""
    factory = get_session_factory()
    now = utcnow()
    async with factory() as db:
        sc = build_default_sources_config()
        w = Work(
            media_type="tv",
            tmdb_id=812119,
            category_group="tv",
            title="跨季子资源测试剧",
            sync_status="partial",
            needs_recheck=True,
            first_due_at=now - timedelta(hours=3),
            next_check_at=now - timedelta(minutes=30),
        )
        db.add(w)
        await db.flush()
        # 初始同时缺 S1(-1) 与 S2(2) 的豆瓣子资源
        await reconcile_work_gaps_after_enrich(
            db,
            w,
            sources_cfg=sc,
            is_anime=False,
            prior_needs_recheck=True,
            verified_sources={"tmdb", "neodb"},
            errors={},
            error_retry_after={},
            failed_seasons={},
            fetched_seasons_ok={},
            unmatched_candidates={},
            douban_subresource_gaps=["celebrities:429", "S2:celebrities:429"],
            douban_subresource_gaps_by_season={-1: ["celebrities:429"], 2: ["celebrities:429"]},
            douban_subresources_evaluated_seasons={-1, 2},
            douban_season_subject_ids={-1: "111001", 2: "222002"},
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            now=now,
        )
        await db.flush()

        # 第二轮：仅评估并补齐了首季 (-1, 1)，未评估第二季 (2)
        await reconcile_work_gaps_after_enrich(
            db,
            w,
            sources_cfg=sc,
            is_anime=False,
            prior_needs_recheck=True,
            verified_sources={"douban"},
            errors={},
            error_retry_after={},
            failed_seasons={},
            fetched_seasons_ok={"douban": {1}},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            douban_subresource_gaps_by_season={},
            douban_subresources_evaluated_seasons={-1, 1},
            douban_season_subject_ids={-1: "111001", 1: "111001"},
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            now=now + timedelta(minutes=5),
        )
        await db.commit()

        gaps = list((await db.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == w.id, WorkRecheckGap.resource_kind == "subresources"))).all())
        by_sn = {int(g.season_number): g for g in gaps}
        assert by_sn[-1].status == GAP_STATUS_RESOLVED
        assert by_sn[2].status == GAP_STATUS_OPEN, "仅补首季绝不得误销第二季豆瓣子资源缺口"
        assert by_sn[2].evidence_json.get("subject_id") == "222002"
        assert by_sn[2].evidence_json.get("season_number") == 2

        # 验证冷却延后预算展开窗口 > 15 分钟分布能力
        defers = {
            int((compute_cooling_defer_until(tid, {"douban"}, now=now, cooldown_candidates=[now + timedelta(minutes=10)]) - (now + timedelta(minutes=10))).total_seconds() // 60)
            for tid in range(1, 200)
        }
        assert max(defers) >= 35, "豆瓣冷却延后应按低速令牌预算摊平至 45 分钟错峰窗口"

    # 验证跨进程 sent_count 不再归零，且到期交集总和恒等于 due_recheck_works
    await upsert_service_heartbeat(
        service_key="worker",
        role="worker",
        instance_id="worker-remote-test",
        status="ok",
        meta={
            "sources_health": {
                "douban": {
                    "status": "closed",
                    "sent_count": 321,
                    "total_requests": 321,
                    "sent_5m": 45,
                    "http_400_item_isolated_count": 4,
                    "operation_stats": {"douban_subject": {"sent": 200, "ok": 198, "fail": 2, "http_429": 0, "timeout": 0, "token_wait_ms_sum": 1000, "latency_ms_sum": 500}},
                }
            }
        },
    )
    async with factory() as db:
        tele = await build_aggregated_runtime_telemetry(db, ALLOWED_SOURCES)
    assert tele["sources_health"]["douban"]["sent_count"] >= 321
    assert tele["sources_health"]["douban"]["http_400_item_isolated_count"] >= 4
    adj = tele["adjudication_healing"]
    inter = adj["recheck_due_intersection"]
    assert sum(inter.values()) == adj["due_recheck_works"]
    assert adj["has_first_due_baseline"] is True
    assert adj["planned_due_works"] >= 1


@pytest.mark.asyncio
async def test_p1_douban_singleflight_field_reuse_and_emby_zero_limit_guard(v1211_env, monkeypatch: pytest.MonkeyPatch):
    """P1 豆瓣同条目并发单飞、完结作品 7 天演职员/简介 & 24h 评分复用免抓，以及 Emby batch_release_limit=0 防全量放飞护栏"""
    sc = build_default_sources_config()
    douban = DoubanClient(sc)
    http_calls: list[str] = []

    async def fake_request_json(self, method: str, url: str, **kwargs):
        http_calls.append(url)
        await asyncio.sleep(0.02)
        if url.endswith("/celebrities"):
            return {"actors": [{"id": "a1", "name": "演员甲"}], "directors": [{"id": "d1", "name": "导演乙"}]}
        if url.endswith("/rating"):
            return {"stats": [0.5, 0.3, 0.1, 0.05, 0.05]}
        return {"id": "3500001", "title": "测试完结剧", "year": "2024", "rating": {"value": 8.6, "count": 5000}}

    async def fake_request_text(self, url: str, **kwargs):
        http_calls.append(url)
        await asyncio.sleep(0.02)
        return 200, url, "<table><tr><td>导演</td><td>导演乙</td></tr></table>"

    monkeypatch.setattr(DoubanClient, "request_json", fake_request_json)
    monkeypatch.setattr(DoubanClient, "request_text", fake_request_text)

    # 1. 同条目并发 singleflight：2 协程同时查同一 subject_id，只发 1 套 HTTP 请求
    r1, r2 = await asyncio.gather(
        douban.fetch_subject("3500001", media_type="tv"),
        douban.fetch_subject("3500001", media_type="tv"),
    )
    assert len(http_calls) == 4  # 1 主体 + 3 子资源
    assert get_douban_reduction_stats()["singleflight_merged"] == 1
    assert r1["raw"]["_celebrities_detail"]["actors"][0]["name"] == "演员甲"

    # 2. 完结非在播作品在 7 天/24h 内复用子资源：仅发 1 次主体请求，3 项子资源全部免抓
    now = utcnow()
    reusable = _compute_douban_reusable_subresources(
        existing_raw=r1["raw"],
        existing_fetched_at=now - timedelta(hours=2),
        existing_ext_id="3500001",
        target_douban_id="3500001",
        is_work_airing=False,
        force_all_seasons=False,
        has_subresource_gap=False,
        sched_cfg={"douban_subresource_reuse_days": 7, "douban_rating_reuse_hours": 24},
        now_utc=now,
    )
    assert reusable == {"celebrities", "desc_html", "rating"}
    http_calls.clear()
    r3 = await douban.fetch_subject(
        "3500001",
        media_type="tv",
        reuse_subresources_from=r1["raw"],
        reusable_sub_targets=reusable,
    )
    assert len(http_calls) == 1, "完结且时效内应免发 3 次子资源 HTTP 请求"
    assert sorted(r3["raw"].get("_subresource_reused") or []) == ["celebrities", "desc_html", "rating"]
    assert get_douban_reduction_stats()["subresources_reused_saved"] == 3

    # 在播剧集不复用（保证资料时效）
    assert (
        _compute_douban_reusable_subresources(
            existing_raw=r1["raw"],
            existing_fetched_at=now - timedelta(hours=2),
            existing_ext_id="3500001",
            target_douban_id="3500001",
            is_work_airing=True,
            force_all_seasons=False,
            has_subresource_gap=False,
            sched_cfg={"douban_subresource_reuse_days": 7, "douban_rating_reuse_hours": 24},
            now_utc=now,
        )
        == set()
    )

    # 3. Emby batch_release_limit=0 护栏：严禁放出全部候选；人工暂停不可被 batch_limit_override 绕过
    factory = get_session_factory()
    async with factory() as db:
        rt = build_default_runtime_config()
        rt["emby"].update(
            {
                "enabled": True,
                "base_url": "http://emby.local:8096",
                "api_key": "k-emby",
                "staged_batch_enabled": True,
                "batch_release_limit": 0,
                "pause_new_batches": False,
            }
        )
        await set_setting_value(db, "runtime_config", rt)
        for tid in (9101, 9102, 9103):
            db.add(EmbyStagedCandidate(media_type="tv", tmdb_id=tid, title=f"待发剧{tid}", status="staged"))
        await db.commit()

        res_zero = await sync_from_emby_server(db, mode="delta", triggered_by="manual", release_staged_only=True)
        assert res_zero["ok"] is True
        assert res_zero["enqueued"] == 0
        assert res_zero["hold_reason"] == "batch_release_limit_zero_guard"
        assert res_zero["staged_remaining_count"] == 3

        # 人工暂停时，即使传入 batch_limit_override=5 也不得绕过暂停
        rt["emby"]["batch_release_limit"] = 20
        rt["emby"]["pause_new_batches"] = True
        await set_setting_value(db, "runtime_config", rt)
        await db.commit()
        res_paused = await sync_from_emby_server(
            db, mode="delta", triggered_by="manual", release_staged_only=True, batch_limit_override=5
        )
        assert res_paused["enqueued"] == 0
        assert res_paused["paused"] is True

        # 自动同步命中健康门槛 hold 时仅留存清单不放行
        rt["emby"]["pause_new_batches"] = False
        await set_setting_value(db, "runtime_config", rt)
        await db.commit()
        res_hold = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            auto_hold_reasons=["复核最老等待约 112 分钟（超过 60 分钟门槛）"],
        )
        assert res_hold["enqueued"] == 0
        assert res_hold["hold_reason"] == "health_gate_hold"


@pytest.mark.asyncio
async def test_p2_mediaflow_readonly_mapping_contracts_and_episode_independence(v1211_env, monkeypatch: pytest.MonkeyPatch):
    """P2 MediaFlow 同机只读映射契约：命中/观察/空缓存/超时降级/同名不同年/影剧冲突/跨季/人工锁/循环血缘/融合非第三票"""
    now = datetime.now(timezone.utc)
    obs = (now - timedelta(hours=2)).isoformat()
    exp = (now + timedelta(days=30)).isoformat()

    base_item = {
        "status": "hit",
        "media_type": "tv",
        "tmdb_id": 12345,
        "season_number": 1,
        "douban_id": "26600123",
        "title": "测试剧",
        "year": 2024,
        "verified": True,
        "origin_source": "douban",
        "provided_by": "mediaflow",
        "evidence_kind": "verified_binding",
        "observed_at": obs,
        "expires_at": exp,
        "lineage": ["mediaflow"],
    }

    # 1. 合法命中
    ok_v = validate_mediaflow_mapping_item(base_item, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, work_titles=["测试剧"], work_year=2024, now=now)
    assert ok_v["accepted"] is True and ok_v["douban_id"] == "26600123" and ok_v["can_clear_full_gap"] is False

    # 2. 循环 lineage 拒绝
    cyc = validate_mediaflow_mapping_item({**base_item, "lineage": ["mediadb", "mediaflow"]}, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, now=now)
    assert cyc["accepted"] is False and cyc["reason"] == "cycle_lineage_rejected"

    # 3. 同名不同年拦截
    yr_bad = validate_mediaflow_mapping_item({**base_item, "year": 2018}, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, work_year=2024, now=now)
    assert yr_bad["accepted"] is False and yr_bad["reason"] == "year_mismatch"

    # 4. 电影/剧集撞 ID 拦截
    mt_bad = validate_mediaflow_mapping_item({**base_item, "media_type": "movie"}, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, now=now)
    assert mt_bad["accepted"] is False and mt_bad["reason"] == "media_type_mismatch"

    # 5. 跨季（S2 或 S0 串 S1）拦截
    sn_bad = validate_mediaflow_mapping_item({**base_item, "season_number": 2}, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, now=now)
    assert sn_bad["accepted"] is False and sn_bad["reason"] == "season_number_mismatch"

    # 6. 人工锁优先不被覆盖
    lock_bad = validate_mediaflow_mapping_item(base_item, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, local_douban_id="99999999", local_locked=True, now=now)
    assert lock_bad["accepted"] is False and lock_bad["reason"] == "manual_lock_conflict"

    # 7. 过期与缺时区
    exp_bad = validate_mediaflow_mapping_item({**base_item, "expires_at": (now - timedelta(minutes=1)).isoformat()}, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, now=now)
    assert exp_bad["accepted"] is False and exp_bad["status"] == "stale"

    # 8. 集数裁决来源独立性：tmdb_douban_fused / fused_summary / mediaflow 转述豆瓣均不可作第三票
    assert is_independent_episode_evidence({"origin_source": "tmdb_douban_fused", "evidence_kind": "fused_summary"}) is False
    assert is_independent_episode_evidence({"origin_source": "douban", "provided_by": "mediaflow", "evidence_kind": "verified_binding"}) is False
    assert is_independent_episode_evidence({"origin_source": "pt_complete_pack", "provided_by": "mediaflow", "evidence_kind": "complete_pack_consensus"}) is True

    # 9. 在线请求契约验证（read_only=True & no_upstream_fetch=True）及离线降级
    posted_bodies: list[dict[str, Any]] = []

    class FakeResp:
        def __init__(self, status_code: int, data: Any):
            self.status_code = status_code
            self._data = data

        def json(self):
            return self._data

    async def fake_post(self, url: str, json: dict[str, Any] | None = None, headers: dict[str, str] | None = None):
        posted_bodies.append(dict(json or {}))
        return FakeResp(200, {"items": [base_item]})

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    rt_obs = {"mediaflow": {"enabled": True, "base_url": "http://127.0.0.1:18080", "mapping_mode": "observe", "mapping_sample_percent": 100}}
    r_obs = await lookup_mediaflow_douban_binding(rt_obs, media_type="tv", tmdb_id=12345, season_number=1, work_titles=["测试剧"], work_year=2024)
    assert r_obs["used"] is False and r_obs.get("observe_hit") is True
    assert posted_bodies[-1]["read_only"] is True and posted_bodies[-1]["no_upstream_fetch"] is True

    rt_act = {"mediaflow": {"enabled": True, "base_url": "http://127.0.0.1:18080", "mapping_mode": "active", "mapping_sample_percent": 100}}
    r_act = await lookup_mediaflow_douban_binding(rt_act, media_type="tv", tmdb_id=12345, season_number=1, work_titles=["测试剧"], work_year=2024)
    assert r_act["used"] is True and r_act["douban_id"] == "26600123"
    assert get_mediaflow_mapping_stats(rt_act)["search_saved_hits"] == 1

    # 对端超时/不可达 -> 快速降级不抛异常
    async def fake_post_timeout(self, url: str, **kwargs):
        raise httpx.ConnectTimeout("connect timeout")

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post_timeout)
    r_down = await lookup_mediaflow_douban_binding(rt_act, media_type="tv", tmdb_id=12345, season_number=1)
    assert r_down["used"] is False and r_down["status"] == "unavailable"
    assert get_mediaflow_mapping_stats(rt_act)["degraded"] is True

    # 离线覆盖率基线统计（零外部调用）
    async with get_session_factory()() as db:
        db.add(Work(media_type="tv", tmdb_id=55501, category_group="tv", title="缺豆瓣剧", needs_recheck=True))
        await db.commit()
        need = await build_douban_search_need_summary(db, sample_limit=20)
    assert need["total_works_needing_douban_search"] >= 1


@pytest.mark.asyncio
async def test_stress_replay_cooling_wave_and_dashboard_sql_budget(v1211_env):
    """回放 570–573 / 627–632 冷却突降场景并验证扩库防误判、巡检历史双线与总览 <= 22 SELECT 预算"""
    logs_root = get_settings().logs_dir
    now = datetime(2026, 12, 24, 8, 20, 0, tzinfo=timezone.utc)
    for idx in range(144, 0, -1):
        stamp = now - timedelta(minutes=idx * 5)
        # 构造末段 632 -> 50 队列突降且豆瓣保护中，待复核总量未同步下降
        db_q = 632 if idx == 3 else (50 if idx <= 2 else 220)
        db_st = "open" if idx <= 3 else "closed"
        p = logs_root / current_cst_week_key(stamp) / "weekly-patrol-history.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        rec = {
            "ts_cst": stamp.isoformat(),
            "recheck_works_total": 2740 + idx,
            "due_recheck_works": 723 if idx <= 6 else 520,
            "eligible_now_works": 723 if idx <= 6 else 520,
            "planned_due_works": 900 if idx <= 12 else None,
            "db_pending_unique": db_q,
            "recheck_oldest_overdue_seconds": 6738 if idx <= 3 else 4000,
            "pending_recheck_seasons": 293,
            "sources_5m": {"douban": {"status": db_st, "sent_5m": 0 if db_st == "open" else 60}},
        }
        with p.open("a", encoding="utf-8") as fp:
            fp.write(json.dumps(rec) + "\n")

    current = {
        "recheck_works_total": 2740,
        "due_recheck_works": 723,
        "oldest_overdue_recheck_seconds": 6738,
        "pending_recheck_seasons": 293,
    }
    trend = patrol_trend(logs_root, now, current)
    dp = trend["due_pressure"]
    assert dp["queue_sudden_drop_cooling"] is True, "必须识别 632 -> 50 队列突降伴随豆瓣保护，防止扩库假达标"
    assert dp["due_congested"] is True

    gate = evaluate_emby_expansion_gate(
        {
            "sources_health": {"douban": {"enabled": True, "status": "closed"}, "tmdb": {"enabled": True, "status": "closed"}},
            "adjudication_healing": current,
            "queue": {"db_pending_unique_works": 50},
            "missing_roles": [],
        },
        trend,
    )
    assert gate["gate"] == "hold"

    # 验证 backlog-history 保留历史 None 不倒推，同时返回 planned_due_works 与 eligible_now_works
    bh = query_backlog_patrol_history(logs_root, range_key="6h", now=now)
    assert bh["total_points"] > 20
    assert bh["points"][0]["planned_due_works"] is None
    assert bh["points"][-1]["planned_due_works"] == 900
    assert bh["points"][-1]["eligible_now_works"] == 723

    # 验证 build_aggregated_runtime_telemetry 不突破 dashboard <= 22 SELECT 预算
    sql_count = 0
    sync_eng = get_engine().sync_engine

    def _before_exec(conn, cursor, statement, parameters, context, executemany):
        nonlocal sql_count
        if str(statement).lstrip().upper().startswith("SELECT"):
            sql_count += 1

    event.listen(sync_eng, "before_cursor_execute", _before_exec)
    try:
        async with get_session_factory()() as db:
            await build_aggregated_runtime_telemetry(db, ALLOWED_SOURCES)
    finally:
        event.remove(sync_eng, "before_cursor_execute", _before_exec)
    assert sql_count <= 14, f"telemetry SELECT 次数 {sql_count} 超出安全子预算（dashboard 总预算 <= 22）"

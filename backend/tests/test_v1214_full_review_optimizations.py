from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any

from httpx import ASGITransport, AsyncClient
import httpx
import pytest
from sqlalchemy import event, func, select

from app import APP_VERSION
from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry
from app.core.config import PROJECT_ROOT, get_settings
from app.core.limiter import _CircuitState, _WindowRing, rate_circuit_manager
from app.core.log_archiver import (
    current_cst_week_key,
    get_shard_archiver,
    read_merged_log_shards,
    replay_log_directory_audit,
)
from app.core.progress import patrol_trend, query_backlog_patrol_history
from app.core.queue import task_queue
from app.db.init_db import ALLOWED_SOURCES, build_default_runtime_config, init_database, set_setting_value
from app.db.models import (
    EmbyGateDecisionReceipt,
    EmbyScanRun,
    EmbyStagedCandidate,
    ExternalLink,
    IngestJob,
    IngestJobItem,
    Season,
    SourceSnapshot,
    Work,
    WorkRecheckGap,
    WorkStateEvent,
    WorkVerificationFact,
    utcnow,
)
from app.db.session import close_engine, get_engine, get_session_factory
from app.main import app
from app.services.emby_sync import (
    evaluate_emby_expansion_gate,
    reevaluate_emby_staged_candidates,
    sync_from_emby_server,
)
from app.services.fusion import upsert_source_snapshot
from app.services.gaps import (
    GAP_STATUS_OPEN,
    GAP_STATUS_PAUSED,
    plan_work_gap_schedule,
    reconcile_daily_work_conservation,
    reconcile_work_gaps_after_enrich,
    resolve_targeted_ingest_decision,
    upsert_work_gap,
)
from app.services.ingest import _compute_douban_reusable_subresources, enrich_work_full
from app.services.ingest_jobs import (
    create_ingest_job_in_tx,
    enqueue_system_enrich_in_tx,
    merge_claimed_scopes,
    normalize_target_scope,
    process_ingest_target,
    scope_covers,
)
from app.services.mediaflow_metadata import (
    get_mediaflow_mapping_stats,
    lookup_mediaflow_douban_binding,
    reset_mediaflow_mapping_stats,
    validate_mediaflow_mapping_item,
)
from app.services.scheduler import PatrolScheduler
from app.sources.bangumi import (
    BangumiClient,
    clear_bangumi_episode_page_cache,
    validate_bangumi_episodes_integrity,
)
from app.sources.base import HttpJsonResult, SourceFetchError
from app.sources.douban import DoubanClient, get_douban_reduction_stats, reset_douban_reduction_stats
from app.sources.neodb import NeoDBClient, clear_neodb_route_cache, get_neodb_reduction_stats
from app.sources.tmdb import TMDBClient


@pytest.fixture()
async def v1214_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "test_v1214.db"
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
    monkeypatch.setenv("MEDIADB_ADMIN_USERNAME", "admin")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "V1214AdminPass#2026")
    monkeypatch.setenv("MEDIADB_JWT_SECRET", "v1214-jwt-secret-key-for-regression-suite-2026")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "v1214-test-secret-key-for-regression-suite")
    monkeypatch.setenv("MEDIADB_API_KEY", "mdb_v1214_test_key")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_WORKERS", "false")
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")

    get_settings.cache_clear()
    await task_queue.stop()
    task_queue.clear()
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

    await task_queue.stop()
    task_queue.clear()
    clear_neodb_route_cache()
    clear_bangumi_episode_page_cache()
    for s in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(s)
        rate_circuit_manager._circuits[s] = _CircuitState()
        rate_circuit_manager._windows[s] = _WindowRing()
    await close_engine()
    get_settings.cache_clear()


# ==================== P0-1：仅对已证明的目标销账（严禁跨季/跨字段/负通配/自动复用结算强刷） ====================


def test_p0_1_strict_scope_covers_matrix():
    assert tuple(int(p) for p in APP_VERSION.split(".")[:3]) >= (1, 2, 14)

    # 1. -1 仅表示作品级，绝不通配 S01 / S02 / S00
    done_work_level = normalize_target_scope(
        {
            "mode": "targeted",
            "sources": ["douban"],
            "seasons_by_source": {"douban": [-1]},
            "targets": [{"source": "douban", "resource_kind": "work_meta", "season_number": -1}],
        }
    )
    late_s2 = normalize_target_scope(
        {
            "mode": "targeted",
            "sources": ["douban"],
            "seasons_by_source": {"douban": [2]},
            "targets": [{"source": "douban", "resource_kind": "season", "season_number": 2}],
        }
    )
    assert scope_covers(done_work_level, late_s2) is False

    # 2. 同一来源同季 work_meta 绝不覆盖 subresources 或 mapping
    late_sub = normalize_target_scope(
        {
            "mode": "targeted",
            "sources": ["douban"],
            "targets": [{"source": "douban", "resource_kind": "subresources", "season_number": -1}],
        }
    )
    assert scope_covers(done_work_level, late_sub) is False

    # 3. 同季子集字段（仅 rating）绝不覆盖完整 subresources 或 celebrities
    done_rating_only = normalize_target_scope(
        {
            "mode": "targeted",
            "sources": ["douban"],
            "targets": [{"source": "douban", "resource_kind": "subresources", "season_number": -1, "fields": ["rating"]}],
        }
    )
    late_celeb = normalize_target_scope(
        {
            "mode": "targeted",
            "sources": ["douban"],
            "targets": [{"source": "douban", "resource_kind": "subresources", "season_number": -1, "fields": ["celebrities"]}],
        }
    )
    assert scope_covers(done_rating_only, late_sub) is False
    assert scope_covers(done_rating_only, late_celeb) is False
    assert scope_covers(
        done_rating_only,
        normalize_target_scope(
            {
                "mode": "targeted",
                "sources": ["douban"],
                "targets": [{"source": "douban", "resource_kind": "subresources", "season_number": -1, "fields": ["rating"]}],
            }
        ),
    ) is True

    # 4. 非法季号（布尔值、负数 -2、字符串乱码）默认拒绝覆盖
    bad_done = {"mode": "targeted", "sources": ["douban"], "seasons_by_source": {"douban": [True]}}
    assert scope_covers(bad_done, done_work_level) is False


@pytest.mark.asyncio
async def test_p0_1_partial_verified_and_lightweight_reuse_never_oversettles_late_or_manual_items(
    v1214_env, monkeypatch: pytest.MonkeyPatch
):
    factory = get_session_factory()
    async with factory() as db:
        # 主任务（auto_patrol）与晚到任务（要求 S2 + 人工强刷）并存
        r1 = await enqueue_system_enrich_in_tx(
            db,
            items=[("tv", 940101)],
            source_origin="scheduler_patrol",
            priority="high",
            job_name="自动巡检",
            item_scopes={
                ("tv", 940101): {
                    "mode": "full",
                    "trigger": "patrol_recheck",
                    "plan_origin": "auto_patrol",
                }
            },
        )
        # 晚到第 2 项：人工强刷 full
        j_manual = await create_ingest_job_in_tx(
            db,
            job_name="人工补抓与强刷",
            source_format="manual_admin",
            items=[("tv", 940101)],
            priority="high",
        )
        manual_row = await db.scalar(select(IngestJobItem).where(IngestJobItem.job_id == j_manual["job_id"]))
        manual_row.target_scope = {"mode": "full", "force": True, "plan_origin": "manual_refresh"}
        await db.commit()
        assert r1["persisted_count"] == 1 and j_manual["enqueued"] == 1

    import app.services.ingest as ingest_mod

    # 模拟本轮自动执行使用了轻量复用且仅实际验证了 TMDB S1（未验证 S2、且属于轻量复用）
    async def _fake_enrich(media_type: str, tmdb_id: int, **kwargs):
        mt, tid = media_type, tmdb_id
        # 在执行中途再插入一条仅要求 TMDB S2 的晚到 pending 任务（跳过入队去重直接落库模拟并发新批次）
        async with factory() as inner_db:
            j_s2 = await create_ingest_job_in_tx(
                inner_db,
                job_name="晚到补 S2",
                source_format="scheduler_patrol",
                items=[(mt, tid)],
                priority="bulk",
                job_kind="system_enrich",
            )
            s2_row = await inner_db.scalar(select(IngestJobItem).where(IngestJobItem.job_id == j_s2["job_id"]))
            s2_row.target_scope = {
                "mode": "targeted",
                "sources": ["tmdb"],
                "seasons_by_source": {"tmdb": [2]},
                "targets": [{"source": "tmdb", "resource_kind": "season", "season_number": 2}],
            }
            await inner_db.commit()
        return {
            "media_type": mt,
            "tmdb_id": tid,
            "enrichment_complete": True,
            "full_scope_verified": False,
            "used_lightweight_reuse": True,
            "fetched_sources": ["tmdb", "douban"],
            "verified_sources": ["tmdb"],
            "verified_targets": [{"source": "tmdb", "resource_kind": "season", "season_number": 1}],
        }

    # 先让人工强刷处于晚到 pending（把人工项移到非本批或测晚到插入）
    async with factory() as db:
        items_all = list(
            (await db.scalars(select(IngestJobItem).where(IngestJobItem.tmdb_id == 940101).order_by(IngestJobItem.id.asc()))).all()
        )
        # 暂时把人工项设为稍后可领（模拟执行途中晚到）
        manual_item_id = int(items_all[1].id)
        items_all[1].next_retry_at = utcnow() + timedelta(minutes=10)
        await db.commit()

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _fake_enrich)
    await process_ingest_target("tv", 940101)

    async with factory() as db:
        after_items = list(
            (await db.scalars(select(IngestJobItem).where(IngestJobItem.tmdb_id == 940101).order_by(IngestJobItem.id.asc()))).all()
        )
        by_id = {int(it.id): it for it in after_items}
        # 第 1 条主任务独立结算，但人工强刷与晚到 S2 均未被覆盖，必须保持 pending！
        assert after_items[0].status == "succeeded"
        assert by_id[manual_item_id].status == "pending", "自动轻量复用绝不能提前共享结算人工强刷任务"
        s2_item = [it for it in after_items if int(it.id) not in (int(after_items[0].id), manual_item_id)][0]
        assert s2_item.status == "pending", "仅验证 TMDB S1 绝不能覆盖晚到的 TMDB S2 任务"

    # 验证单季事实写入同季实际 bound_external_id，解绑或换绑后精准失效
    async with factory() as db:
        w = Work(media_type="tv", tmdb_id=940102, category_group="tv", title="多季独立绑定剧", sync_status="partial", needs_recheck=True)
        db.add(w)
        await db.flush()
        db.add_all(
            [
                ExternalLink(work_id=w.id, season_number=-1, source="douban", external_id="100001"),
                ExternalLink(work_id=w.id, season_number=2, source="douban", external_id="200002"),
            ]
        )
        await db.flush()
        await reconcile_work_gaps_after_enrich(
            db,
            w,
            sources_cfg={"sources": {"tmdb": {"enabled": True, "api_key": "k"}, "douban": {"enabled": True}}},
            is_anime=False,
            prior_needs_recheck=True,
            verified_sources={"douban"},
            errors={},
            error_retry_after=None,
            failed_seasons={},
            fetched_seasons_ok={"douban": {2}},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            evaluated_targets={("douban", "season", 2)},
            bound_external_ids={"douban": "100001"},
            bound_season_external_ids={(2, "douban"): "200002"},
        )
        await db.commit()
        s2_fact = await db.scalar(
            select(WorkVerificationFact).where(
                WorkVerificationFact.work_id == w.id,
                WorkVerificationFact.source == "douban",
                WorkVerificationFact.season_number == 2,
            )
        )
        assert s2_fact is not None and s2_fact.bound_external_id == "200002", "S2 验证事实必须记录 S2 实际绑定 ID 而非作品级 ID"


# ==================== P0-2 & P1-2：豆瓣身份核验、404 不续命、同值更新验证时间、按子请求预留计费 ====================


@pytest.mark.asyncio
async def test_p0_2_and_p1_2_douban_identity_404_ttl_same_value_snapshot_and_subrequest_budget(
    v1214_env, monkeypatch: pytest.MonkeyPatch
):
    db_client = DoubanClient({"sources": {"douban": {"enabled": True, "enable_frodo_api": True, "enable_web_fallback": True}}})

    # 1. 请求 111 返回 888（ID 错配）及空 HTML 必须抛语义异常，绝不当成功
    async def _mismatch_json(self, method, url, **kwargs):
        return {"id": "888", "title": "串剧条目", "type": "tv"}

    async def _empty_web_html(self, url, **kwargs):
        return 200, url, "<html><head><title>豆瓣</title></head><body><div>空壳无条目身份</div></body></html>"

    monkeypatch.setattr(DoubanClient, "request_json", _mismatch_json)
    monkeypatch.setattr(DoubanClient, "request_text", _empty_web_html)
    with pytest.raises(SourceFetchError):
        await db_client.fetch_subject("111", media_type="tv", optional_budget_allowed=False)

    # 2. 搜索返回非空 items 但候选条目全坏（无有效 id/title）必须抛语义异常而非伪装空结果写负缓存
    async def _all_bad_search(self, method, url, **kwargs):
        return {"items": [{"target": {"id": "", "title": ""}}, {"layout": "broken_node"}]}

    monkeypatch.setattr(DoubanClient, "request_json", _all_bad_search)
    with pytest.raises(SourceFetchError):
        await db_client.search_subject("测试全坏候选", media_type="tv")

    # 3. 子资源 404 保旧但绝不延长旧正值寿命；未来时间与无时区时间判无效
    now = utcnow()
    expired_pos_iso = (now - timedelta(days=15)).isoformat()
    future_iso = (now + timedelta(days=2)).isoformat()
    old_snap = {
        "id": "550011",
        "title": "时间语义核验剧",
        "_celebrities_detail": {"actors": [{"id": "1", "name": "旧演员"}]},
        "_desc_map": {"语言": "汉语普通话"},
        "_rating_detail": {"stats": [0.1, 0.1, 0.2, 0.3, 0.3]},
        "_subresource_status": {"celebrities": "http_404", "desc_html": "ok", "rating": "ok"},
        "_subresource_last_success_at": {
            "celebrities": expired_pos_iso,  # 旧正值已过期 15 天
            "desc_html": future_iso,  # 非法未来时间
            "rating": "2026-12-27T01:00:00",  # 非法无时区时间
        },
        "_subresource_attempted_at": {
            "celebrities": now.isoformat(),  # 刚刚发生过 404 尝试，绝不能用来给过期旧正值续命！
        },
    }
    reusable = _compute_douban_reusable_subresources(
        existing_raw=old_snap,
        existing_fetched_at=now - timedelta(hours=1),
        existing_ext_id="550011",
        target_douban_id="550011",
        is_work_airing=False,
        force_all_seasons=False,
        has_subresource_gap=False,
        sched_cfg=(build_default_runtime_config().get("scheduler") or {}),
        now_utc=now,
    )
    assert reusable == set(), "404 本轮尝试时间、未来时间与无时区时间均严禁让过期/非法子资源通过复用校验"

    # 4. 同值快照响应：更新 fetched_at 与 raw_payload 验证时间，且返回 False 不触发无意义业务版本变更
    factory = get_session_factory()
    async with factory() as db:
        w = Work(media_type="movie", tmdb_id=940201, category_group="movie", title="同值快照电影", data_version=3)
        db.add(w)
        await db.flush()
        old_t = now - timedelta(days=5)
        changed_1 = await upsert_source_snapshot(
            db,
            work_id=w.id,
            source="douban",
            season_number=-1,
            external_id="770011",
            raw_payload={"id": "770011", "title": "同值快照电影", "_subresource_last_success_at": {"rating": old_t.isoformat()}},
            normalized_data={"title": "同值快照电影", "rating": 8.2},
        )
        snap_row = await db.scalar(select(SourceSnapshot).where(SourceSnapshot.work_id == w.id, SourceSnapshot.source == "douban"))
        snap_row.fetched_at = old_t
        await db.commit()
        assert changed_1 is True

        new_iso = now.isoformat()
        changed_2 = await upsert_source_snapshot(
            db,
            work_id=w.id,
            source="douban",
            season_number=-1,
            external_id="770011",
            raw_payload={"id": "770011", "title": "同值快照电影", "_subresource_last_success_at": {"rating": new_iso}},
            normalized_data={"title": "同值快照电影", "rating": 8.2},
        )
        await db.commit()
        snap_after = await db.scalar(select(SourceSnapshot).where(SourceSnapshot.work_id == w.id, SourceSnapshot.source == "douban"))
        assert changed_2 is False, "同值响应不得触发业务内容变更标志"
        assert snap_after.fetched_at > old_t
        assert snap_after.raw_payload["_subresource_last_success_at"]["rating"] == new_iso

    # 5. P1-2 定向子请求 fetch_subresources_only 统一走可选预算预留：单补 rating 实发 1、记账 1，差额 0
    rate_circuit_manager.reset_circuit("douban")
    rate_circuit_manager._circuits["douban"] = _CircuitState()
    rate_circuit_manager._windows["douban"] = _WindowRing()

    async def _rating_ok_json(self, method, url, **kwargs):
        return {"stats": [0.05, 0.05, 0.1, 0.3, 0.5], "rating": {"value": 8.6}}

    monkeypatch.setattr(DoubanClient, "request_json", _rating_ok_json)
    reset_douban_reduction_stats()
    sub_res = await db_client.fetch_subresources_only(
        "770011",
        existing_raw={"id": "770011", "title": "同值快照电影", "rating": {"value": 8.6}},
        media_type="movie",
        only_targets=["rating"],
    )
    assert sub_res["raw"]["_subresource_status"]["rating"] == "ok"
    win_opt_used = len(rate_circuit_manager._circuits["douban"].optional_budget_events)
    billed_cnt = int(get_douban_reduction_stats()["optional_subrequests_billed"])
    assert win_opt_used == 1 and billed_cnt == 1, "only_targets 定向补评分必须与全量共用可选预算预留记账，实发与记账差额必须为 0"

    # 6. 连通恢复与业务操作恢复分开计数：404 或搜索成功不能伪造此前 403 主体操作的业务恢复
    rate_circuit_manager.record_failure("douban", "HTTP 403", is_risk_block=True, status_code=403, operation="douban_subject")
    c_db = rate_circuit_manager._circuits["douban"]
    c_db.status = "half_open"
    rate_circuit_manager.record_success("douban", generation=c_db.generation, operation="douban_search", is_404=False)
    snap_mid = rate_circuit_manager.snapshot_status()["douban"]
    assert snap_mid["connectivity_recoveries"] == 1
    assert snap_mid["business_recoveries"] == 0
    assert snap_mid["pending_business_recovery_op"] == "douban_subject"
    rate_circuit_manager.record_success("douban", generation=c_db.generation, operation="douban_subject", is_404=True)
    assert rate_circuit_manager.snapshot_status()["douban"]["business_recoveries"] == 0, "404 不能证明受阻主体业务恢复"
    rate_circuit_manager.record_success("douban", generation=c_db.generation, operation="douban_subject", is_404=False)
    assert rate_circuit_manager.snapshot_status()["douban"]["business_recoveries"] == 1


# ==================== P0-3 & P1-3：Bangumi / TMDB / NeoDB 完整性与低量连续超时降级 ====================


@pytest.mark.asyncio
async def test_p0_3_and_p1_3_bangumi_tmdb_neodb_integrity_and_timeout_degradation(
    v1214_env, monkeypatch: pytest.MonkeyPatch
):
    # 1. Bangumi：合成真实 total=2501 取 2500 必须标 truncated_exceeds_cap 且 complete=False；同序号不同 ID 必须判不完整
    pages_2500 = {p: [{"id": p * 100 + i + 1, "type": 0, "sort": p * 100 + i + 1, "ep": p * 100 + i + 1} for i in range(100)] for p in range(25)}
    ok_2501, rsn_2501, assembled_2500 = validate_bangumi_episodes_integrity(
        pages_2500,
        total=2501,
        limit=100,
        fetched_cap=2500,
    )
    assert ok_2501 is False and "truncated_exceeds_cap" in rsn_2501 and len(assembled_2500) == 2500

    dup_sort_pages = {
        0: [
            {"id": 101, "type": 0, "sort": 1, "ep": 1},
            {"id": 102, "type": 0, "sort": 1, "ep": 1},
        ]
    }
    ok_dup, rsn_dup, _ = validate_bangumi_episodes_integrity(dup_sort_pages, total=2, limit=100)
    assert ok_dup is False and "duplicate_episode_sort" in rsn_dup

    # Bangumi 人物/角色超时必须上抛而非静默返回 []，且断页不破坏上次完整基线
    bgm = BangumiClient({"sources": {"bangumi": {"enabled": True, "base_url": "https://api.bgm.tv"}}})

    async def _bgm_timeout(self, method, url, **kwargs):
        raise SourceFetchError("bangumi", "ReadTimeout", operation="bangumi_characters", error_kind="timeout")

    orig_bgm_req_json = BangumiClient.request_json
    monkeypatch.setattr(BangumiClient, "request_json", _bgm_timeout)
    with pytest.raises(SourceFetchError):
        await bgm.fetch_characters(12345)
    monkeypatch.setattr(BangumiClient, "request_json", orig_bgm_req_json)

    # 2. P1-3 Bangumi 低量分集连续 3 次超时触发单飞低并发降级，空窗不恢复，需两段独立非空健康窗恢复
    rate_circuit_manager.reset_circuit("bangumi")
    rate_circuit_manager._circuits["bangumi"] = _CircuitState()
    for _ in range(3):
        rate_circuit_manager.record_failure("bangumi", "timeout", is_timeout=True, operation="bangumi_episodes")
    assert rate_circuit_manager.snapshot_status()["bangumi"]["op_timeout_degraded"].get("bangumi_episodes") is True
    # 仅 1 个健康窗尚不退出降级
    rate_circuit_manager.record_success("bangumi", operation="bangumi_episodes")
    assert rate_circuit_manager.snapshot_status()["bangumi"]["op_timeout_degraded"].get("bangumi_episodes") is True

    # 令牌等待后预算耗尽必须中止发送 HTTP 请求
    import time as _time

    with pytest.raises(SourceFetchError, match="时间预算"):
        await bgm.request_json("GET", "https://api.bgm.tv/v0/subjects/99999", operation="bangumi_subject", task_deadline=_time.monotonic() - 0.01)

    # 3. TMDB 季详情：总览预期 2 集、中文返回 1 集、旧英文有 2 集 -> 复用必须拒绝（因中文 < 预期）或重取英文，且精确返回实际 HTTP 发送数
    tmdb = TMDBClient({"sources": {"tmdb": {"enabled": True, "api_key": "fake-key"}}})
    tmdb_calls: list[str] = []

    async def _fake_tmdb_req(self, method, url, *, params=None, **kwargs):
        lang = (params or {}).get("language", "")
        tmdb_calls.append(lang)
        if lang == "zh-CN":
            return {"id": 501, "season_number": 1, "episodes": [{"id": 11, "episode_number": 1, "name": "第1集", "episode_type": "standard"}]}
        return {
            "id": 501,
            "season_number": 1,
            "episodes": [
                {"id": 11, "episode_number": 1, "name": "Ep 1", "episode_type": "standard"},
                {"id": 12, "episode_number": 2, "name": "Ep 2", "episode_type": "standard"},
            ],
        }

    monkeypatch.setattr(TMDBClient, "request_json", _fake_tmdb_req)
    prev_en_2 = {
        "id": 501,
        "season_number": 1,
        "_tmdb_work_id": 8801,
        "episodes": [
            {"id": 11, "episode_number": 1, "name": "Ep 1", "episode_type": "standard"},
            {"id": 12, "episode_number": 2, "name": "Ep 2", "episode_type": "standard"},
        ],
    }
    await tmdb.fetch_tv_season(
        8801,
        1,
        existing_zh_raw=prev_en_2,
        existing_en_raw=prev_en_2,
        reuse_en_if_unchanged=True,
        expected_episode_count=2,
        expected_season_id=501,
    )
    meta_s1 = tmdb.last_season_fetch_meta[1]
    assert meta_s1["http_requests_sent"] == len(tmdb_calls) == 2
    assert meta_s1["en_reused"] is False, "中文仅 1 集低于预期 2 集时必须在请求层拒绝英文复用并实发 2 次请求"

    # 当中文也完整（2 集）且英文旧快照完整匹配时，真实只发 1 次中文请求且 http_requests_sent == 1
    tmdb_calls.clear()

    async def _fake_tmdb_req_full(self, method, url, *, params=None, **kwargs):
        lang = (params or {}).get("language", "")
        tmdb_calls.append(lang)
        return {
            "id": 501,
            "season_number": 1,
            "episodes": [
                {"id": 11, "episode_number": 1, "name": "Ep 1", "episode_type": "standard"},
                {"id": 12, "episode_number": 2, "name": "Ep 2", "episode_type": "standard"},
            ],
        }

    monkeypatch.setattr(TMDBClient, "request_json", _fake_tmdb_req_full)
    await tmdb.fetch_tv_season(
        8801,
        1,
        existing_zh_raw=prev_en_2,
        existing_en_raw=prev_en_2,
        reuse_en_if_unchanged=True,
        expected_episode_count=2,
        expected_season_id=501,
    )
    meta_s1_ok = tmdb.last_season_fetch_meta[1]
    assert len(tmdb_calls) == 1 and meta_s1_ok["http_requests_sent"] == 1 and meta_s1_ok["status"] == "reused_valid"

    # 4. NeoDB：HTTP 202 即使响应体携带 uuid，在外部链接与 UUID 两条路径上都必须返回 accepted_pending，绝不当 200 正结果落库验真
    clear_neodb_route_cache()
    neodb = NeoDBClient({"sources": {"neodb": {"enabled": True, "base_url": "https://neodb.social"}}})

    async def _neodb_202_with_uuid(self, method, url, **kwargs):
        return HttpJsonResult(
            status_code=202,
            data={"uuid": "neo-uuid-202", "title": "尚未就绪条目", "message": "Accepted"},
            final_url=url,
        )

    monkeypatch.setattr(NeoDBClient, "request_json_with_meta", _neodb_202_with_uuid)
    ext_202 = await neodb.fetch_by_external_url("https://www.themoviedb.org/tv/8801")
    uuid_202 = await neodb.fetch_by_uuid("neo-uuid-202", media_type="tv")
    assert ext_202 is not None and ext_202.get("_neodb_status") == "accepted_pending" and "uuid" not in ext_202
    assert uuid_202 is not None and uuid_202.get("_neodb_status") == "accepted_pending" and "uuid" not in uuid_202

    # 202 -> 200 转正计数验证
    async def _neodb_200_valid(self, method, url, **kwargs):
        return HttpJsonResult(
            status_code=200,
            data={"uuid": "neo-uuid-202", "title": "已就绪剧集", "category": "tv"},
            final_url="https://neodb.social/api/tv/series/neo-uuid-202",
        )

    monkeypatch.setattr(NeoDBClient, "request_json_with_meta", _neodb_200_valid)
    ext_200 = await neodb.fetch_by_external_url("https://www.themoviedb.org/tv/8801")
    assert ext_200 is not None and ext_200.get("uuid") == "neo-uuid-202"
    assert get_neodb_reduction_stats()["promoted_202_to_200"] >= 1


# ==================== P0-4：混合缺口统一计划函数（7天映射 + 20分钟NeoDB 取第20分钟）与保鲜标记保持 ====================


@pytest.mark.asyncio
async def test_p0_4_unified_mixed_gap_schedule_and_freshness_floor_preservation(v1214_env):
    now = datetime(2026, 12, 27, 1, 0, 0, tzinfo=timezone.utc)
    douban_7d = now + timedelta(days=7)
    neodb_20m = now + timedelta(minutes=20)

    g_douban = WorkRecheckGap(
        work_id=101,
        source="douban",
        resource_kind="mapping",
        season_number=2,
        reason="low_confidence_candidates",
        status=GAP_STATUS_OPEN,
        next_allowed_at=douban_7d,
    )
    g_neodb = WorkRecheckGap(
        work_id=101,
        source="neodb",
        resource_kind="accepted_pending",
        season_number=-1,
        reason="http_202_accepted",
        status=GAP_STATUS_OPEN,
        next_allowed_at=neodb_20m,
    )

    # 豆瓣整源还处于 30 分钟冷却，且仅 S1 已绑定（S2 未绑定不能误判 S2 已绑！）
    plan = plan_work_gap_schedule(
        [g_douban, g_neodb],
        tmdb_id=101,
        bound_work_sources=set(),
        bound_season_sources={(1, "douban")},
        cooling_sources={"douban"},
        source_cooldown_untils={"douban": now + timedelta(minutes=30)},
        now=now,
    )
    assert plan["runnable_gaps"] == []
    # 独立 NeoDB 事项 20 分钟后即可运行，绝不能被豆瓣 7 天或 30 分钟冷却拖到 30m/7d！
    assert plan["earliest_next_at"] == neodb_20m
    # 未被运行的豆瓣独立缺口保持自身 7 天条件不变（不回退到 30 分钟整源冷却）
    assert plan["per_gap_next_at"][("douban", "mapping", 2)] >= douban_7d

    # 验证重开缺口重置 opened_at 但保留 created_at
    factory = get_session_factory()
    async with factory() as db:
        t_old = now - timedelta(days=20)
        w = Work(media_type="tv", tmdb_id=940401, category_group="tv", title="重开年龄测试剧", needs_recheck=True)
        db.add(w)
        await db.flush()
        g_row, _ = await upsert_work_gap(
            db,
            work_id=w.id,
            source="douban",
            resource_kind="subresources",
            season_number=-1,
            reason="init_open",
            now=t_old,
        )
        g_row.created_at = t_old
        g_row.status = "resolved"
        await db.flush()
        g_reopened, newly = await upsert_work_gap(
            db,
            work_id=w.id,
            source="douban",
            resource_kind="subresources",
            season_number=-1,
            reason="reopened_now",
            now=now,
        )
        assert newly is True
        assert g_reopened.created_at == t_old
        assert g_reopened.opened_at == now

    # 验证 freshness_floor / verify_changed_only 单条规范化与同类保底合并后完整保留，混入强刷自动升级
    floor_s1 = normalize_target_scope(
        {
            "mode": "full",
            "trigger": "patrol_freshness",
            "plan_origin": "auto_patrol",
            "freshness_floor": True,
            "verify_changed_only": True,
        }
    )
    assert floor_s1.get("freshness_floor") is True and floor_s1.get("verify_changed_only") is True

    merged_pure = merge_claimed_scopes([floor_s1, dict(floor_s1)])
    assert merged_pure.get("freshness_floor") is True and merged_pure.get("verify_changed_only") is True

    merged_mixed = merge_claimed_scopes([floor_s1, {"mode": "full", "force": True, "plan_origin": "manual_refresh"}])
    assert not merged_mixed.get("freshness_floor") and not merged_mixed.get("verify_changed_only")
    assert merged_mixed.get("mode") == "full" and merged_mixed.get("plan_origin") == "user_explicit"


# ==================== P0-5 & P2-2：Emby 残缺输入严格拒绝、决策单次消费与待发清单影子复评 ====================


@pytest.mark.asyncio
async def test_p0_5_and_p2_2_emby_gate_partial_payload_rejected_single_use_decision_and_shadow_reeval(v1214_env):
    now = datetime(2026, 12, 27, 2, 0, 0, tzinfo=timezone.utc)

    # 1. 方案 P0-5 原文合成残缺对象：必须返回 hold / 0，绝不能误判 pilot_ready / 20！
    repro_payload = {
        "sources_health": {"tmdb": {}, "douban": {}},
        "adjudication_healing": {"recheck_works_total": 1373},
        "queue": {"running": False},
    }
    g_repro = evaluate_emby_expansion_gate(repro_payload, now=now)
    assert g_repro["gate"] == "hold" and g_repro["allowed_batch"] == 0

    # 2. 逐字段替换为 None、负数、字符串、布尔、恢复爬坡中、陈旧快照：全部必须返回 hold / 0
    valid_trend = {
        "status": "estimated",
        "windows": [
            {"hours": 6, "net_removed": 10, "net_per_hour": 1.7},
            {"hours": 12, "net_removed": 24, "net_per_hour": 2.0},
        ],
        "tv_strict_ready_delta_24h": 4,
    }
    valid_base = {
        "snapshot_generated_at": now.isoformat(),
        "roles_freshness": {"worker": {"alive": True, "stale": False, "age_seconds": 4}},
        "policy_sync": {"worker_alive": True, "scheduler_alive": True, "local_sync_error": "", "worker_sync_error": "", "scheduler_sync_error": ""},
        "sources_health": {
            "tmdb": {"enabled": True, "configured": True, "status": "closed", "coordination_degraded": False, "search_ramp_active": False, "ramp_rate_multiplier": 1.0},
            "douban": {"enabled": True, "status": "closed", "coordination_degraded": False, "search_ramp_active": False, "ramp_rate_multiplier": 1.0},
        },
        "adjudication_healing": {"recheck_works_total": 20, "due_recheck_works": 5, "oldest_overdue_recheck_seconds": 120},
        "queue": {"running": True, "db_pending_unique_works": 3},
        "missing_roles": [],
        "worker_online": True,
        "telemetry_incomplete": False,
    }
    g_good = evaluate_emby_expansion_gate(valid_base, valid_trend, now=now)
    assert g_good["gate"] == "pilot_ready" and g_good["allowed_batch"] == 20

    bad_mutations: list[dict[str, Any]] = [
        {**valid_base, "worker_online": None},
        {**valid_base, "worker_online": "true"},
        {**valid_base, "missing_roles": None},
        {**valid_base, "snapshot_generated_at": (now - timedelta(minutes=20)).isoformat()},
        {**valid_base, "queue": {"running": True, "db_pending_unique_works": None}},
        {**valid_base, "queue": {"running": True, "db_pending_unique_works": -1}},
        {**valid_base, "queue": {"running": True, "db_pending_unique_works": True}},
        {**valid_base, "adjudication_healing": {"due_recheck_works": "5", "oldest_overdue_recheck_seconds": 120}},
        {**valid_base, "adjudication_healing": {"due_recheck_works": 5, "oldest_overdue_recheck_seconds": None}},
        {
            **valid_base,
            "sources_health": {
                **valid_base["sources_health"],
                "douban": {**valid_base["sources_health"]["douban"], "search_ramp_active": True},
            },
        },
        {
            **valid_base,
            "sources_health": {
                **valid_base["sources_health"],
                "douban": {**valid_base["sources_health"]["douban"], "ramp_rate_multiplier": 0.5},
            },
        },
    ]
    for mut in bad_mutations:
        gm = evaluate_emby_expansion_gate(mut, valid_trend, now=now)
        assert gm["gate"] == "hold" and gm["allowed_batch"] == 0, f"非法或残缺输入必须暂缓: {mut}"

    # 3. 自动路径未传门槛时强制评估（当前测试进程 queue 未启动 -> 自动评估为 hold，放行 0）；且同一 decision_id 只能消费一次
    factory = get_session_factory()
    async with factory() as db:
        rt = build_default_runtime_config()
        rt["emby"]["batch_release_limit"] = 100
        rt["emby"]["pause_new_batches"] = False
        await set_setting_value(db, "runtime_config", rt)
        db.add(
            EmbyScanRun(
                run_uid="scan_seed_1",
                scan_only=False,
                triggered_by="scheduler",
                scope_status="ok",
                scan_complete=True,
                scanned_library_ids=["lib-1"],
                resolved_unique_total=30,
                staged_new_count=30,
                released_count=0,
                created_at=utcnow(),
                finished_at=utcnow(),
            )
        )
        for i in range(30):
            db.add(EmbyStagedCandidate(media_type="movie", tmdb_id=950000 + i, title=f"待发影片{i}", status="staged"))
        await db.commit()

    # 未传 gate_decision 且 worker 队列未运行 -> 自动路径强制评估为 hold，入队 0
    async with factory() as db:
        r_no_arg = await sync_from_emby_server(db, mode="delta", triggered_by="scheduler", release_staged_only=True)
    assert r_no_arg["enqueued"] == 0 and r_no_arg["gate"] == "hold"

    # P2-2 默认 suggest_only 影子复评：即使传入有效 pilot_ready 决策也仅生成建议，绝不实际入队
    live_now = utcnow()
    g_live = evaluate_emby_expansion_gate({**valid_base, "snapshot_generated_at": live_now.isoformat()}, valid_trend, now=live_now)
    async with factory() as db:
        r_shadow = await reevaluate_emby_staged_candidates(db, gate_decision=g_live, now=live_now)
    assert r_shadow["mode"] == "suggest_only"
    assert r_shadow["enqueued"] == 0
    assert r_shadow["recommended_batch"] == 20
    assert r_shadow["release_status"] == "suggest_only_ready"

    # 正式消费一次 g_live：放行 20 部；再次用同一 g_live 重复调用：必须返回已消费回执且本次入队 0！
    async with factory() as db:
        r_first = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            gate_decision=g_live,
            enforce_gate=True,
        )
    assert r_first["enqueued"] == 20 and r_first["staged_remaining_count"] == 10

    async with factory() as db:
        r_replay = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            gate_decision=g_live,
            enforce_gate=True,
        )
        rcpt_cnt = int(await db.scalar(select(func.count(EmbyGateDecisionReceipt.decision_id))) or 0)
    assert r_replay["idempotent_replay"] is True
    assert r_replay["decision_already_consumed"] is True
    assert r_replay["enqueued"] == 0
    assert rcpt_cnt >= 1

    # 紧接着用新决策再跑自动放行：因处于 24h 批后观察期，必须自动暂缓入队 0！
    g_live_2 = evaluate_emby_expansion_gate({**valid_base, "snapshot_generated_at": utcnow().isoformat()}, valid_trend, now=utcnow())
    async with factory() as db:
        r_obs_hold = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            gate_decision=g_live_2,
            enforce_gate=True,
        )
    assert r_obs_hold["enqueued"] == 0 and r_obs_hold["hold_reason"] == "health_gate_hold"


# ==================== P1-1：按日作品守恒、封片校验与本批 8 份日志复播（1459 帧 / 1201 记录 / 3 缺行点） ====================


@pytest.mark.asyncio
async def test_p1_1_state_event_conservation_log_shards_and_8_files_replay(v1214_env, tmp_path: Path):
    factory = get_session_factory()
    now = utcnow()

    # 1. 状态事件守恒：期初 1 部待复核 + 首次进入 1 部 + 重开 1 部 - 恢复 1 部 - 删除 1 部 = 期末 1 部，差额 0
    async with factory() as db:
        w_init = Work(
            media_type="tv",
            tmdb_id=960001,
            category_group="tv",
            title="期初待复核剧",
            needs_recheck=True,
            created_at=now - timedelta(days=2),
        )
        w_reopen = Work(
            media_type="tv",
            tmdb_id=960002,
            category_group="tv",
            title="原已完成剧",
            sync_status="ready",
            needs_recheck=False,
            created_at=now - timedelta(days=2),
        )
        w_new = Work(
            media_type="movie",
            tmdb_id=960003,
            category_group="movie",
            title="今日新入复核片",
            sync_status="partial",
            needs_recheck=False,
            created_at=now,
        )
        db.add_all([w_init, w_reopen, w_new])
        await db.flush()
        # w_init 今日解决全部缺口恢复完成
        await upsert_work_gap(db, work_id=w_init.id, source="neodb", resource_kind="work_meta", season_number=-1, reason="err", now=now - timedelta(days=2))
        await reconcile_work_gaps_after_enrich(
            db,
            w_init,
            sources_cfg={"sources": {"tmdb": {"enabled": True, "api_key": "k"}, "neodb": {"enabled": True}, "douban": {"enabled": False}}},
            is_anime=False,
            prior_needs_recheck=True,
            verified_sources={"tmdb", "neodb"},
            errors={},
            error_retry_after=None,
            failed_seasons={},
            fetched_seasons_ok={},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            now=now,
        )
        w_init.needs_recheck = False
        # w_reopen 今日先有已解决历史缺口，再因新缺口重开
        g_hist, _ = await upsert_work_gap(db, work_id=w_reopen.id, source="neodb", resource_kind="work_meta", season_number=-1, reason="old_resolved", now=now - timedelta(days=2))
        g_hist.status = "resolved"
        await db.flush()
        await reconcile_work_gaps_after_enrich(
            db,
            w_reopen,
            sources_cfg={"sources": {"tmdb": {"enabled": True, "api_key": "k"}, "douban": {"enabled": True}, "neodb": {"enabled": False}}},
            is_anime=False,
            prior_needs_recheck=False,
            verified_sources={"tmdb"},
            errors={"douban": "HTTP 500"},
            error_retry_after=None,
            failed_seasons={},
            fetched_seasons_ok={},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            is_first_ingest=False,
            now=now,
        )
        w_reopen.needs_recheck = True
        # w_new 今日首次进入待复核
        await reconcile_work_gaps_after_enrich(
            db,
            w_new,
            sources_cfg={"sources": {"tmdb": {"enabled": True, "api_key": "k"}, "douban": {"enabled": True}, "neodb": {"enabled": False}}},
            is_anime=False,
            prior_needs_recheck=False,
            verified_sources={"tmdb"},
            errors={"douban": "HTTP 500"},
            error_retry_after=None,
            failed_seasons={},
            fetched_seasons_ok={},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            is_first_ingest=True,
            now=now,
        )
        w_new.needs_recheck = True
        await db.commit()

        cons = await reconcile_daily_work_conservation(db, opening_recheck_count=1, now=now)
        ev_cnt = int(await db.scalar(select(func.count(WorkStateEvent.id))) or 0)
        assert ev_cnt == 3
        assert cons["opening_recheck_works"] == 1
        assert cons["first_entered_works"] == 1
        assert cons["reopened_works"] == 1
        assert cons["recovered_works"] == 1
        assert cons["closing_recheck_works"] == 2
        assert cons["discrepancy"] == 0, f"作品级按日守恒差额必须为 0: {cons}"

    # 2. 追加分片封片校验、尾行未写完半行跳过与冲突副本按 event_id 幂等合并
    shard_root = tmp_path / "shard_test_logs"
    arch = get_shard_archiver()
    p1 = arch.append_event(
        shard_root,
        role="worker",
        instance_id="w1",
        kind="warn_error",
        payload={"msg": "api_key=secret123 cookie=bid=abc", "count": 1},
        event_id="ev_unique_001",
        max_shard_bytes=512,
    )
    assert p1 is not None
    assert "secret123" not in p1.read_text(encoding="utf-8")
    # 触发超阈值自动封片 + 新序号分片
    p2 = arch.append_event(
        shard_root,
        role="worker",
        instance_id="w1",
        kind="warn_error",
        payload={"msg": "second event with padding " + ("x" * 350)},
        event_id="ev_unique_002",
        max_shard_bytes=512,
    )
    assert p2 is not None and p2 != p1
    assert p1.with_suffix(".manifest.json").is_file(), "封片后必须生成 .manifest.json 校验清单"
    # 模拟同步冲突副本（相同 event_id）与活动分片末尾半行截断
    conflict_copy = p2.with_name(p2.stem + "_RemoveLocalConflict.jsonl")
    conflict_copy.write_bytes(p1.read_bytes())
    with p2.open("ab") as afp:
        afp.write(b'{"event_id": "ev_partial_incomplete", "ts_cst": "2026-')

    merged_shards = read_merged_log_shards(shard_root)
    assert merged_shards["sealed_verified"] >= 1
    assert merged_shards["sealed_corrupted"] == 0
    assert merged_shards["partial_lines_skipped"] == 1
    assert merged_shards["duplicate_events_merged"] >= 1
    assert [e["event_id"] for e in merged_shards["events"]] == ["ev_unique_001", "ev_unique_002"]

    # 3. 固定脱敏合成夹具：精确验证 8 文件、1459 帧、1201 条独立 Worker 记录、3 个单侧缺行点及重复导入零翻倍
    fixture_dir = tmp_path / "fixed_8file_fixture"
    fixture_dir.mkdir(parents=True, exist_ok=True)
    base_cst = datetime(2026, 12, 22, 3, 2, 32, tzinfo=timezone(timedelta(hours=8)))
    hist_lines: list[str] = []
    sched_lines: list[str] = []
    for idx in range(1459):
        t_cur = base_cst + timedelta(minutes=5 * idx)
        ts_h = t_cur.isoformat()
        ts_s = t_cur.strftime("%Y-%m-%d %H:%M:%S.000+08:00")
        hist_lines.append(json.dumps({"ts_cst": ts_h, "recheck_works_total": 1400, "due_recheck_works": 20}, ensure_ascii=False))
        # 2 个仅在 history、1 个仅在 scheduler -> 恰好 3 个单侧缺行点
        if idx not in (100, 200):
            sched_lines.append(f"{ts_s} INFO    [scheduler:mediadb.scheduler] Patrol cycle finished: dispatched=10")
    extra_sched_t = (base_cst + timedelta(minutes=5 * 1500)).strftime("%Y-%m-%d %H:%M:%S.000+08:00")
    sched_lines.append(f"{extra_sched_t} INFO    [scheduler:mediadb.scheduler] Patrol cycle finished: dispatched=1")

    worker_log_lines: list[str] = []
    worker_jsonl_lines: list[str] = []
    for w_idx in range(1201):
        tw = (base_cst + timedelta(seconds=10 * w_idx)).strftime("%Y-%m-%d %H:%M:%S.000+08:00")
        msg = f"合成任务告警 #{w_idx}"
        if w_idx < 700:
            worker_log_lines.append(f"{tw} WARNING [worker:mediadb.worker] {msg}")
        if w_idx >= 500:
            worker_jsonl_lines.append(json.dumps({"ts": tw, "role": "worker", "level": "WARNING", "logger": "mediadb.worker", "message": msg}, ensure_ascii=False))

    (fixture_dir / "weekly-patrol-history.jsonl").write_text("\n".join(hist_lines) + "\n", encoding="utf-8")
    (fixture_dir / "scheduler.log").write_text("\n".join(sched_lines) + "\n", encoding="utf-8")
    (fixture_dir / "worker.log").write_text("\n".join(worker_log_lines) + "\n", encoding="utf-8")
    (fixture_dir / "worker_DiskStation_RemoveLocalConflict.log").write_text("\n".join(worker_log_lines[:100]) + "\n", encoding="utf-8")
    (fixture_dir / "warnings-errors-worker.jsonl").write_text("\n".join(worker_jsonl_lines) + "\n", encoding="utf-8")
    (fixture_dir / "api-blue.log").write_text(f"{extra_sched_t} WARNING [api-blue:mediadb.admin] 合成慢请求告警\n", encoding="utf-8")
    (fixture_dir / "warnings-errors-api-blue.jsonl").write_text(
        json.dumps({"ts": extra_sched_t, "role": "api-blue", "level": "WARNING", "logger": "mediadb.admin", "message": "合成慢请求告警"}, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    (fixture_dir / "weekly-diagnostic-summary.json").write_text("{}", encoding="utf-8")

    fix_once = replay_log_directory_audit(fixture_dir)
    assert fix_once["files_scanned"] == 8
    assert fix_once["patrol_frames_count"] == 1459
    assert fix_once["unique_worker_records_count"] == 1201
    assert fix_once["unique_api_records_count"] == 1
    assert fix_once["one_sided_missing_points_count"] == 3

    fix_twice = replay_log_directory_audit(fixture_dir, extra_import_paths=[fixture_dir])
    assert fix_twice["patrol_frames_count"] == 1459
    assert fix_twice["unique_worker_records_count"] == 1201
    assert fix_twice["unique_api_records_count"] == 1
    assert fix_twice["one_sided_missing_points_count"] == 3

    # 4. 实时工作区 logs/ 目录仅验不变量（不写死动态变化的文件数/帧数，重复导入绝不翻倍）
    real_logs_dir = PROJECT_ROOT / "logs"
    if (real_logs_dir / "weekly-patrol-history.jsonl").is_file() and (real_logs_dir / "scheduler.log").is_file():
        audit_once = replay_log_directory_audit(real_logs_dir)
        assert audit_once["files_scanned"] >= 2
        assert audit_once["patrol_frames_count"] >= 1
        assert audit_once["matched_patrol_pairs"] <= audit_once["patrol_frames_count"]

        audit_twice = replay_log_directory_audit(real_logs_dir, extra_import_paths=[real_logs_dir])
        assert audit_twice["patrol_frames_count"] == audit_once["patrol_frames_count"]
        assert audit_twice["unique_worker_records_count"] == audit_once["unique_worker_records_count"]
        assert audit_twice["unique_api_records_count"] == audit_once["unique_api_records_count"]
        assert audit_twice["one_sided_missing_points_count"] == audit_once["one_sided_missing_points_count"]


# ==================== P1-4：四类 partial 完成口径、多窗口波动隐藏 ETA、失败对账与 <=22 SELECT 预算 ====================


@pytest.mark.asyncio
async def test_p1_4_four_readiness_cases_volatility_eta_failure_reconcile_and_sql_budget(v1214_env, tmp_path: Path):
    factory = get_session_factory()
    now = utcnow()

    async with factory() as db:
        # 用例 1：完整主体只缺评分（sync_status='partial'，必须计入 optional_only=1 & core_ready=1，且不计入严格 complete）
        w_only_rating = Work(
            media_type="tv",
            tmdb_id=970001,
            category_group="tv",
            title="完整主体只缺评分剧",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
            first_due_at=now - timedelta(hours=10),
            next_check_at=now + timedelta(hours=2),
        )
        # 用例 2：缺主体且缺评分（必须不计入 optional_only / core_ready）
        w_missing_both = Work(
            media_type="tv",
            tmdb_id=970002,
            category_group="tv",
            title="缺主体且缺评分剧",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
        )
        # 用例 3：只有集数争议（必须不计入 optional_only / core_ready）
        w_dispute_only = Work(
            media_type="tv",
            tmdb_id=970003,
            category_group="tv",
            title="只有争议剧",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
        )
        # 用例 4：暂停核心来源（必须不计入 optional_only / core_ready）
        w_paused_core = Work(
            media_type="movie",
            tmdb_id=970004,
            category_group="movie",
            title="暂停核心来源片",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
        )
        db.add_all([w_only_rating, w_missing_both, w_dispute_only, w_paused_core])
        await db.flush()

        db.add_all(
            [
                # 用例 1 快照 + 正片季 + 仅 subresources 缺口
                SourceSnapshot(work_id=w_only_rating.id, source="tmdb", season_number=-1, external_id="970001", raw_payload={"id": 970001}, normalized_data={"title": "完整主体只缺评分剧"}),
                SourceSnapshot(work_id=w_only_rating.id, source="douban", season_number=-1, external_id="3001", raw_payload={"id": "3001"}, normalized_data={"title": "完整主体只缺评分剧"}),
                Season(work_id=w_only_rating.id, season_number=1, total_episodes=12, adjudication_source="tmdb_douban_consensus"),
                WorkRecheckGap(work_id=w_only_rating.id, source="douban", resource_kind="subresources", season_number=-1, reason="rating_deferred", status=GAP_STATUS_OPEN, opened_at=now - timedelta(hours=2)),
                # 用例 2：既有 work_meta 又有 subresources
                SourceSnapshot(work_id=w_missing_both.id, source="tmdb", season_number=-1, external_id="970002", raw_payload={"id": 970002}, normalized_data={"title": "缺主体且缺评分剧"}),
                Season(work_id=w_missing_both.id, season_number=1, total_episodes=10, adjudication_source="single_tmdb"),
                WorkRecheckGap(work_id=w_missing_both.id, source="douban", resource_kind="work_meta", season_number=-1, reason="http_403", status=GAP_STATUS_OPEN),
                WorkRecheckGap(work_id=w_missing_both.id, source="douban", resource_kind="subresources", season_number=-1, reason="rating_missing", status=GAP_STATUS_OPEN),
                # 用例 3：只有未锁争议季
                SourceSnapshot(work_id=w_dispute_only.id, source="tmdb", season_number=-1, external_id="970003", raw_payload={"id": 970003}, normalized_data={"title": "只有争议剧"}),
                Season(work_id=w_dispute_only.id, season_number=1, total_episodes=12, adjudication_source="auto_priority_recheck"),
                WorkRecheckGap(work_id=w_dispute_only.id, source="tmdb", resource_kind="episode_dispute", season_number=1, reason="dispute", status=GAP_STATUS_OPEN, opened_at=now - timedelta(hours=80)),
                # 用例 4：核心源已暂停
                SourceSnapshot(work_id=w_paused_core.id, source="tmdb", season_number=-1, external_id="970004", raw_payload={"id": 970004}, normalized_data={"title": "暂停核心来源片"}),
                WorkRecheckGap(work_id=w_paused_core.id, source="douban", resource_kind="subresources", season_number=-1, reason="source_disabled", status=GAP_STATUS_PAUSED),
            ]
        )
        # 写入两条历史失败明细（一条后续已入库待复核，一条 internal 异常）验证只读对账
        job = IngestJob(job_name="历史批次", source_format="emby_auto", job_kind="user_batch", status="completed", total_count=2, failed_count=2)
        db.add(job)
        await db.flush()
        db.add_all(
            [
                IngestJobItem(
                    job_id=job.id,
                    media_type="tv",
                    tmdb_id=970001,
                    status="failed",
                    error_category="not_found",
                    attempt_count=1,
                    result_summary={"error_source": "tmdb", "http_status": 404},
                    finished_at=now - timedelta(days=1),
                ),
                IngestJobItem(
                    job_id=job.id,
                    media_type="movie",
                    tmdb_id=979999,
                    status="failed",
                    error_category="internal",
                    attempt_count=3,
                    result_summary={"error_source": "douban", "stage": "parse_subject", "app_version": "1.2.13"},
                    finished_at=now - timedelta(hours=5),
                ),
            ]
        )
        await db.commit()

    # 测试 /api/admin/dashboard SQL 预算 <= 22 SELECT，且四类作品 readiness 与 gap-breakdown / failed 对账精确匹配
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        r_login = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "V1214AdminPass#2026"})
        assert r_login.status_code == 200
        headers = {"Authorization": f"Bearer {r_login.json()['access_token']}"}

        sql_cnt = 0
        eng = get_engine()

        def _cnt_select(_c, _cur, stmt, _p, _ctx, _m):
            nonlocal sql_cnt
            if stmt.lstrip().upper().startswith("SELECT"):
                sql_cnt += 1

        event.listen(eng.sync_engine, "before_cursor_execute", _cnt_select)
        try:
            r_dash = await client.get("/api/admin/dashboard?refresh=1", headers=headers)
        finally:
            event.remove(eng.sync_engine, "before_cursor_execute", _cnt_select)

        assert r_dash.status_code == 200
        assert sql_cnt <= 22, f"/api/admin/dashboard 单次 SELECT 预算必须 <= 22，实测 {sql_cnt}"
        dash = r_dash.json()
        adj = dash["adjudication_healing"]
        assert set(adj["tv_progress"].keys()) == {"total", "complete", "recheck", "other"}
        tv_d = adj["work_readiness_dual"]["tv"]
        mv_d = adj["work_readiness_dual"]["movie"]
        assert tv_d["total"] == 3 and tv_d["complete"] == 0 and tv_d["optional_only"] == 1 and tv_d["core_ready"] == 1
        assert mv_d["total"] == 1 and mv_d["optional_only"] == 0 and mv_d["core_ready"] == 0
        assert adj["first_due_plan_matrix"]["planned_due_and_current_future"] == 1

        # 验证按需钻取 gap-breakdown 与历史失败对账接口
        r_gb = await client.get("/api/admin/dashboard/gap-breakdown", headers=headers)
        assert r_gb.status_code == 200
        gb = r_gb.json()
        assert gb["age_summary"]["regular"]["buckets"]["0_6h"] >= 1
        assert gb["age_summary"]["dispute"]["buckets"]["gt_72h"] == 1
        assert len(gb["planned_due_deferred_samples"]) == 1

        r_failed = await client.get("/api/admin/dashboard/items?kind=failed", headers=headers)
        assert r_failed.status_code == 200
        f_body = r_failed.json()
        assert f_body["bulk_retry_allowed"] is False
        by_tid = {it["tmdb_id"]: it for it in f_body["items"]}
        assert by_tid[970001]["reconcile_state"] == "in_db_rechecking"
        assert by_tid[979999]["reconcile_state"] == "isolated_pending_diagnose"
        assert "internal:douban:-:parse_subject" in by_tid[979999]["error_fingerprint"]

    # 验证 patrol_trend 1h/3h/6h/12h 短窗反增或速率差 >2 倍时触发 volatility_detected 并输出“速度波动，暂不估算”
    vol_logs = tmp_path / "vol_logs"
    ref_t = datetime(2026, 12, 27, 6, 12, 0, tzinfo=timezone.utc)
    for idx in range(150, 0, -1):
        st_t = ref_t - timedelta(minutes=idx * 5)
        # 前 6~12h 快速下降，近 1h 反增 5 部（复现 v1.2.13 真实末段波动）
        if idx <= 12:
            tot_v = 1368 + (12 - idx) // 3
        else:
            tot_v = 1373 + (idx - 12) * 3
        p = vol_logs / current_cst_week_key(st_t) / "weekly-patrol-history.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a", encoding="utf-8") as fp:
            fp.write(
                json.dumps(
                    {
                        "ts_cst": st_t.isoformat(),
                        "recheck_works_total": tot_v,
                        "due_recheck_works": 12,
                        "runnable_now_works": 8 if idx <= 6 else None,
                        "pending_recheck_seasons": 351,
                    }
                )
                + "\n"
            )
    tr_vol = patrol_trend(vol_logs, ref_t, {"recheck_works_total": 1373, "due_recheck_works": 12, "pending_recheck_seasons": 351})
    assert tr_vol["eta_guard"]["hide_primary_eta"] is True
    assert tr_vol["eta_guard"]["display_text"] == "速度波动，暂不估算"

    bh = query_backlog_patrol_history(vol_logs, range_key="6h", now=ref_t)
    assert bh["points"][0]["runnable_now_works"] is None, "历史缺字段帧必须保留 None（前端显示未知），严禁伪造为 0"
    assert bh["points"][-1]["runnable_now_works"] == 8


# ==================== P2-1 & P2-3：定向采集资格门卫与 MediaFlow 路由404 / 多候选 / 冲突线索拦截 ====================


@pytest.mark.asyncio
async def test_p2_1_and_p2_3_targeted_eligibility_and_mediaflow_route_404_multi_candidate_guards(
    v1214_env, monkeypatch: pytest.MonkeyPatch
):
    # 1. P2-1：存在锁冲突、无已验证身份、非 auto_patrol、在播或含 S00/episode_dispute 均不得缩减
    active_sched = {"targeted_ingest_mode": "active", "targeted_ingest_sample_percent": 100}
    s00_scope = {
        "mode": "targeted",
        "plan_origin": "auto_patrol",
        "sources": ["douban"],
        "targets": [{"source": "douban", "resource_kind": "season", "season_number": 0}],
    }
    dec_s00 = resolve_targeted_ingest_decision(
        media_type="tv",
        tmdb_id=12345,
        sched_cfg=active_sched,
        target_scope=s00_scope,
        sources_filter=None,
        force_all_seasons=False,
        is_first_ingest=False,
        is_work_airing=False,
        open_gaps=[{"source": "douban", "resource_kind": "season", "season_number": 0}],
        reusable_verified_sources={"tmdb", "neodb"},
        has_tmdb_work_snap=True,
        has_lock_conflict=False,
        has_verified_identity=True,
    )
    assert dec_s00["allowed_sources"] == {"tmdb", "neodb", "bangumi", "douban"}

    valid_aux_scope = {
        "mode": "targeted",
        "plan_origin": "auto_patrol",
        "sources": ["neodb"],
        "targets": [{"source": "neodb", "resource_kind": "work_meta", "season_number": -1}],
    }
    dec_lock = resolve_targeted_ingest_decision(
        media_type="tv",
        tmdb_id=12345,
        sched_cfg=active_sched,
        target_scope=valid_aux_scope,
        sources_filter=None,
        force_all_seasons=False,
        is_first_ingest=False,
        is_work_airing=False,
        open_gaps=[{"source": "neodb", "resource_kind": "work_meta", "season_number": -1}],
        reusable_verified_sources={"tmdb", "douban"},
        has_tmdb_work_snap=True,
        has_lock_conflict=True,
        has_verified_identity=True,
    )
    assert dec_lock["allowed_sources"] == {"tmdb", "neodb", "bangumi", "douban"}
    assert dec_lock["stale_auto_scope_reverted"] is True

    dec_no_id = resolve_targeted_ingest_decision(
        media_type="tv",
        tmdb_id=12345,
        sched_cfg=active_sched,
        target_scope=valid_aux_scope,
        sources_filter=None,
        force_all_seasons=False,
        is_first_ingest=False,
        is_work_airing=False,
        open_gaps=[{"source": "neodb", "resource_kind": "work_meta", "season_number": -1}],
        reusable_verified_sources={"tmdb", "douban"},
        has_tmdb_work_snap=True,
        has_lock_conflict=False,
        has_verified_identity=False,
    )
    assert dec_no_id["allowed_sources"] == {"tmdb", "neodb", "bangumi", "douban"}
    assert dec_no_id["stale_auto_scope_reverted"] is True

    # 2. P2-3：区分 FastAPI 路由未实现 404（{"detail": "Not Found"} -> unavailable + 降级避让）与真实缓存未命中 404（TARGET_NOT_FOUND -> miss）
    reset_mediaflow_mapping_stats()
    rt_mf = {"mediaflow": {"enabled": True, "base_url": "http://127.0.0.1:18080", "mapping_mode": "observe", "mapping_sample_percent": 100}}

    async def _route_404(self, url, **kwargs):
        return httpx.Response(404, json={"detail": "Not Found"})

    monkeypatch.setattr(httpx.AsyncClient, "post", _route_404)
    r_unimpl = await lookup_mediaflow_douban_binding(rt_mf, media_type="tv", tmdb_id=8801, season_number=1)
    assert r_unimpl["status"] == "unavailable" and r_unimpl["reason"] == "route_not_implemented"
    assert get_mediaflow_mapping_stats(rt_mf)["degraded"] is True

    # 重置冷却后验证多候选歧义与冲突线索（source_total_conflict）均被拒绝
    reset_mediaflow_mapping_stats()
    now = utcnow()
    base_cand = {
        "status": "hit",
        "media_type": "tv",
        "tmdb_id": 8801,
        "season_number": 1,
        "douban_id": "26600111",
        "verified": True,
        "origin_source": "douban",
        "evidence_kind": "verified_binding",
        "observed_at": (now - timedelta(minutes=5)).isoformat(),
        "expires_at": (now + timedelta(days=7)).isoformat(),
    }
    assert validate_mediaflow_mapping_item(
        {**base_cand, "source_total_conflict": True},
        expected_media_type="tv",
        expected_tmdb_id=8801,
        expected_season_number=1,
        now=now,
    )["accepted"] is False

    async def _multi_cand_200(self, url, **kwargs):
        return httpx.Response(200, json={"items": [base_cand, {**base_cand, "douban_id": "26600222"}]})

    monkeypatch.setattr(httpx.AsyncClient, "post", _multi_cand_200)
    r_multi = await lookup_mediaflow_douban_binding(rt_mf, media_type="tv", tmdb_id=8801, season_number=1)
    assert r_multi["used"] is False and r_multi["status"] == "conflict" and r_multi["reason"] == "multiple_candidates_rejected"

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import io
import time
from pathlib import Path
from typing import Any

import httpx
from PIL import Image
import pytest
import pytest_asyncio
from sqlalchemy import select

from app import APP_VERSION
from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry
from app.core.config import get_settings
from app.core.limiter import CircuitOpenError, _CircuitState, _WindowRing, rate_circuit_manager
from app.core.queue import task_queue
from app.db.init_db import ALLOWED_SOURCES, build_default_runtime_config, init_database, set_setting_value
from app.db.models import (
    EmbyStagedCandidate,
    ExternalLink,
    IngestJob,
    IngestJobItem,
    Season,
    SourceSnapshot,
    Work,
    WorkRecheckGap,
    utcnow,
)
from app.db.session import close_engine, get_session_factory
from app.services.emby_sync import (
    evaluate_emby_expansion_gate,
    is_emby_gate_decision_valid_for_auto_release,
    make_emby_gate_hold_decision,
    sync_from_emby_server,
)
from app.services.gaps import (
    GAP_STATUS_OPEN,
    compute_protection_defer_until,
    evaluate_work_gap_readiness,
    reconcile_work_gaps_after_enrich,
    resolve_targeted_ingest_decision,
)
from app.services.ingest import enrich_work_full
from app.services.ingest_jobs import (
    create_and_enqueue_ingest_job,
    enqueue_system_enrich_in_tx,
    process_ingest_target,
    scope_covers,
)
from app.services.mediaflow_metadata import (
    get_mediaflow_mapping_stats,
    lookup_mediaflow_douban_binding,
    reset_mediaflow_mapping_stats,
    validate_mediaflow_mapping_item,
)
from app.services.poster_storage import (
    get_last_reconcile_duration_ms,
    reconcile_storage_stats,
    save_poster_bytes,
    trigger_background_reconcile_async,
)
from app.services.scheduler import PatrolScheduler
from app.sources.base import SourceFetchError
from app.sources.douban import (
    DoubanClient,
    get_douban_reduction_stats,
    reset_douban_reduction_stats,
)


def _sample_jpeg_bytes() -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (64, 96), color=(30, 80, 140)).save(buf, format="JPEG")
    return buf.getvalue()


@pytest_asyncio.fixture
async def v1212_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "mediadb_v1212.db"
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_DATA_DIR", (tmp_path / "data").as_posix())
    monkeypatch.setenv("MEDIADB_POSTER_DIR", (tmp_path / "posters").as_posix())
    monkeypatch.setenv("MEDIADB_LOG_DIR", (tmp_path / "logs").as_posix())
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_WORKERS", "false")
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    for s in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(s)
        rate_circuit_manager._circuits[s] = _CircuitState()
        rate_circuit_manager._windows[s] = _WindowRing()
    rate_circuit_manager.configure_search_ramp("douban", duration_seconds=600, interval_seconds=120)
    reset_douban_reduction_stats()
    reset_mediaflow_mapping_stats()

    await init_database()
    yield tmp_path

    for s in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(s)
        rate_circuit_manager._circuits[s] = _CircuitState()
        rate_circuit_manager._windows[s] = _WindowRing()
    await close_engine()
    get_settings.cache_clear()


# ==================== H1：Emby 门槛默认拒绝、不可变决策、扫描后重算与快照一致 ====================

@pytest.mark.asyncio
async def test_h1_emby_gate_fail_closed_and_recheck_before_release(v1212_env, monkeypatch: pytest.MonkeyPatch):
    now = datetime(2026, 12, 25, 6, 0, 0, tzinfo=timezone.utc)

    # 1) 空输入、缺关键块、缺核心源、仅 worker_online=False 均必须返回 hold 且 allowed_batch == 0
    g_none = evaluate_emby_expansion_gate(None, now=now)
    assert g_none["gate"] == "hold" and g_none["allowed_batch"] == 0 and g_none["decision_id"]

    g_empty = evaluate_emby_expansion_gate({}, now=now)
    assert g_empty["gate"] == "hold" and g_empty["allowed_batch"] == 0

    g_missing_q = evaluate_emby_expansion_gate(
        {
            "sources_health": {"tmdb": {"enabled": True, "status": "closed"}, "douban": {"enabled": True, "status": "closed"}},
            "adjudication_healing": {"due_recheck_works": 0, "oldest_overdue_recheck_seconds": 0},
        },
        now=now,
    )
    assert g_missing_q["gate"] == "hold" and any("queue" in r for r in g_missing_q["reasons"])

    g_worker_off = evaluate_emby_expansion_gate(
        {
            "sources_health": {"tmdb": {"enabled": True, "status": "closed"}, "douban": {"enabled": True, "status": "closed"}},
            "adjudication_healing": {"due_recheck_works": 0, "oldest_overdue_recheck_seconds": 0},
            "queue": {"db_pending_unique_works": 0},
            "missing_roles": [],
            "worker_online": False,
        },
        now=now,
    )
    assert g_worker_off["gate"] == "hold" and g_worker_off["allowed_batch"] == 0

    # 2) caution 状态 allowed_batch 必须为 0
    _full_trend_ok = {
        "status": "estimated",
        "windows": [{"hours": 6, "net_removed": 12, "net_per_hour": 2.0}, {"hours": 12, "net_removed": 24, "net_per_hour": 2.0}],
        "tv_strict_ready_delta_24h": 5,
    }
    _full_base_ctx = {
        "snapshot_generated_at": now.isoformat(),
        "roles_freshness": {"worker": {"alive": True, "stale": False, "age_seconds": 3}},
        "policy_sync": {"worker_alive": True, "scheduler_alive": True, "local_sync_error": "", "worker_sync_error": "", "scheduler_sync_error": ""},
    }
    g_caution = evaluate_emby_expansion_gate(
        {
            **_full_base_ctx,
            "sources_health": {"tmdb": {"enabled": True, "configured": True, "status": "closed"}, "douban": {"enabled": True, "status": "closed"}},
            "adjudication_healing": {"due_recheck_works": 150, "oldest_overdue_recheck_seconds": 1800},
            "queue": {"running": True, "db_pending_unique_works": 50},
            "missing_roles": [],
            "worker_online": True,
        },
        _full_trend_ok,
        now=now,
    )
    assert g_caution["gate"] == "caution" and g_caution["allowed_batch"] == 0
    ok_c, _, cap_c = is_emby_gate_decision_valid_for_auto_release(g_caution, now=now)
    assert ok_c is False and cap_c == 0

    # 3) pilot_ready 默认允许 20 且 10 分钟后过期失效
    g_pilot = evaluate_emby_expansion_gate(
        {
            **_full_base_ctx,
            "sources_health": {"tmdb": {"enabled": True, "configured": True, "status": "closed"}, "douban": {"enabled": True, "status": "closed"}},
            "adjudication_healing": {"due_recheck_works": 10, "oldest_overdue_recheck_seconds": 120},
            "queue": {"running": True, "db_pending_unique_works": 5},
            "missing_roles": [],
            "worker_online": True,
        },
        _full_trend_ok,
        now=now,
    )
    assert g_pilot["gate"] == "pilot_ready" and g_pilot["allowed_batch"] == 20
    assert is_emby_gate_decision_valid_for_auto_release(g_pilot, now=now + timedelta(minutes=5))[0] is True
    assert is_emby_gate_decision_valid_for_auto_release(g_pilot, now=now + timedelta(minutes=11))[0] is False

    # 4) 独立 scheduler 角色下无 worker 心跳时，cluster_state 必须标出 missing_roles=['worker'] 并使门槛 hold
    monkeypatch.setenv("MEDIADB_APP_ROLE", "scheduler")
    get_settings.cache_clear()
    async with get_session_factory()() as db:
        tele_sched = await build_aggregated_runtime_telemetry(db, ALLOWED_SOURCES)
    assert "worker" in tele_sched["missing_roles"]
    assert tele_sched["worker_online"] is False
    assert tele_sched["emby_expansion_gate"]["gate"] == "hold"
    assert tele_sched["emby_expansion_gate"]["decision_id"] == tele_sched["scheduler"]["emby_expansion_gate"]["decision_id"]
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")
    get_settings.cache_clear()

    # 5) 写入 35 个待发候选，验证 caution / 过期 / 长扫描中途转保护 / 人工暂停 均放行 0；pilot_ready 严格截断至 20
    async with get_session_factory()() as db:
        rt = build_default_runtime_config()
        rt["emby"]["batch_release_limit"] = 100
        rt["emby"]["pause_new_batches"] = False
        await set_setting_value(db, "runtime_config", rt)
        for idx in range(35):
            db.add(
                EmbyStagedCandidate(
                    media_type="tv",
                    tmdb_id=880000 + idx,
                    title=f"候选剧{idx}",
                    status="staged",
                )
            )
        await db.commit()

    # 5a) caution 强制拦截 -> 0
    async with get_session_factory()() as db:
        r_caut = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            gate_decision=g_caution,
            enforce_gate=True,
        )
    assert r_caut["enqueued"] == 0 and r_caut["decision_id"] == g_caution["decision_id"]

    # 5b) 过期决策 -> 0
    g_expired = {**g_pilot, "expires_at": (utcnow() - timedelta(minutes=1)).isoformat()}
    async with get_session_factory()() as db:
        r_exp = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            gate_decision=g_expired,
            enforce_gate=True,
        )
    assert r_exp["enqueued"] == 0

    # 5c) 长扫描途中转入保护（gate_reevaluator 返回 hold）-> 0
    async def _reeval_hold(_sess):
        return make_emby_gate_hold_decision(["长扫描途中豆瓣进入保护"])

    async with get_session_factory()() as db:
        r_mid_hold = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            gate_decision=g_pilot,
            gate_reevaluator=_reeval_hold,
            enforce_gate=True,
        )
    assert r_mid_hold["enqueued"] == 0 and r_mid_hold["gate"] == "hold"

    # 5d) pilot_ready 且未过期 -> 即使配置为 100，首批试点不得超过 20，且回执与决策同 decision_id
    now_live_g = utcnow()
    g_pilot_live = evaluate_emby_expansion_gate(
        {
            "snapshot_generated_at": now_live_g.isoformat(),
            "roles_freshness": {"worker": {"alive": True, "stale": False, "age_seconds": 2}},
            "policy_sync": {"worker_alive": True, "scheduler_alive": True},
            "sources_health": {"tmdb": {"enabled": True, "configured": True, "status": "closed"}, "douban": {"enabled": True, "status": "closed"}},
            "adjudication_healing": {"due_recheck_works": 5, "oldest_overdue_recheck_seconds": 60},
            "queue": {"running": True, "db_pending_unique_works": 3},
            "missing_roles": [],
            "worker_online": True,
        },
        _full_trend_ok,
        now=now_live_g,
    )
    async with get_session_factory()() as db:
        r_ok = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            gate_decision=g_pilot_live,
            enforce_gate=True,
        )
    assert r_ok["enqueued"] == 20 and r_ok["staged_remaining_count"] == 15
    assert r_ok["decision_id"] == g_pilot_live["decision_id"]

    # 5e) 人工暂停绝对优先于 pilot_ready -> 放行 0
    async with get_session_factory()() as db:
        rt_p = build_default_runtime_config()
        rt_p["emby"]["pause_new_batches"] = True
        await set_setting_value(db, "runtime_config", rt_p)
        await db.commit()
    async with get_session_factory()() as db:
        r_paused = await sync_from_emby_server(
            db,
            mode="delta",
            triggered_by="scheduler",
            release_staged_only=True,
            gate_decision=g_pilot_live,
            enforce_gate=True,
        )
    assert r_paused["enqueued"] == 0 and r_paused["paused"] is True

    # 5f) 诊断阶段抛异常 -> PatrolScheduler 必须 fail-closed 传 hold 决策，放行 0
    async with get_session_factory()() as db:
        rt_emby = build_default_runtime_config()
        rt_emby["scheduler"]["enabled"] = True
        rt_emby["emby"].update(
            {
                "enabled": True,
                "base_url": "http://127.0.0.1:8096",
                "api_key": "fake_emby_key",
                "auto_sync_enabled": True,
                "pause_new_batches": False,
                "batch_release_limit": 100,
            }
        )
        await set_setting_value(db, "runtime_config", rt_emby)
        await set_setting_value(db, "emby_auto_sync_state", {})
        await db.commit()

    from app.services import scheduler as sched_mod

    async def _boom_telemetry(*args, **kwargs):
        raise RuntimeError("synthetic diag failure")

    captured_emby_kwargs: list[dict[str, Any]] = []

    async def _spy_emby_sync(session, **kwargs):
        captured_emby_kwargs.append(kwargs)
        return {"ok": True, "enqueued": 0, "gate": (kwargs.get("gate_decision") or {}).get("gate")}

    monkeypatch.setattr(sched_mod, "build_aggregated_runtime_telemetry", _boom_telemetry)
    monkeypatch.setattr(sched_mod, "sync_from_emby_server", _spy_emby_sync)
    sched_diag = PatrolScheduler()
    sched_diag._last_emby_sync_at = None
    await sched_diag.run_once(include_trending=False, include_emby=True)
    assert len(captured_emby_kwargs) == 1
    assert captured_emby_kwargs[0]["enforce_gate"] is True
    assert captured_emby_kwargs[0]["gate_decision"]["gate"] == "hold"
    assert captured_emby_kwargs[0]["gate_decision"]["allowed_batch"] == 0


# ==================== H3 + H4：豆瓣子资源语义校验、跨条目隔离、只补 S2 不走 S1 ====================

@pytest.mark.asyncio
async def test_h3_h4_douban_subresource_semantic_and_cross_season_isolation(v1212_env, monkeypatch: pytest.MonkeyPatch):
    db_client = DoubanClient({"sources": {"douban": {"enabled": True}}})

    # 1) H3：演员空 dict、影片信息无表格 HTML、评分空 dict 均不得标 ok，且保留未请求字段旧时间戳
    async def _fake_req_json(self, method, url, **kwargs):
        return {}

    async def _fake_req_text(self, url, **kwargs):
        return 200, url, "<html><body>no table here</body></html>"

    monkeypatch.setattr(DoubanClient, "request_json", _fake_req_json)
    monkeypatch.setattr(DoubanClient, "request_text", _fake_req_text)

    old_raw_same = {
        "id": "10001",
        "rating": {"value": 8.5},
        "_celebrities_detail": {"actors": [{"id": "a1", "name": "张三"}]},
        "_desc_map": {"制片国家/地区": "中国大陆"},
        "_rating_detail": {"stats": [0.1, 0.1, 0.2, 0.3, 0.3]},
        "_subresource_fetched_at": {
            "celebrities": "2026-12-20T00:00:00+00:00",
            "desc_html": "2026-12-20T00:00:00+00:00",
            "rating": "2026-12-21T00:00:00+00:00",
        },
    }
    res_sub = await db_client.fetch_subresources_only(
        "10001",
        old_raw_same,
        media_type="tv",
        only_targets=["celebrities", "desc_html"],
    )
    raw_out = res_sub["raw"]
    assert raw_out["_subresource_status"]["celebrities"] == "empty_payload"
    assert raw_out["_subresource_status"]["desc_html"] == "empty_payload"
    assert "celebrities:empty_payload" in raw_out["_subresource_gaps"]
    assert "desc_html:empty_payload" in raw_out["_subresource_gaps"]
    # 未请求的 rating 时间戳必须完整保留，未覆盖
    assert raw_out["_subresource_fetched_at"]["rating"] == "2026-12-21T00:00:00+00:00"
    # 同绑定有效旧值在空响应时保留
    assert raw_out["_celebrities_detail"]["actors"][0]["name"] == "张三"

    # 2) H4：绑定从旧 A(10001) 变为新 B(20002)，即使误传 old_raw_same 且预算不足，B 绝不得复制 A 的任何字段与时间戳
    new_data_b: dict[str, Any] = {"id": "20002", "rating": {"value": 7.8}}
    await db_client._enrich_frodo_subresources(
        "tv",
        "20002",
        new_data_b,
        reuse_from=old_raw_same,
        reusable_targets={"celebrities", "desc_html", "rating"},
        optional_budget_allowed=False,
    )
    assert "_celebrities_detail" not in new_data_b
    assert "_desc_map" not in new_data_b
    assert "_rating_detail" not in new_data_b
    assert new_data_b["_subresource_fetched_at"] == {}

    # 3) H4：只补 S2 subresources 时绝不走 S1，只请求 S2 对应豆瓣 ID 并精准销账 S2 缺口
    async with get_session_factory()() as db:
        w = Work(media_type="tv", tmdb_id=9121201, category_group="tv", title="双季测试剧", sync_status="partial", needs_recheck=True)
        db.add(w)
        await db.flush()
        db.add_all(
            [
                Season(work_id=w.id, season_number=1, total_episodes=12, season_broadcast_status="ended"),
                Season(work_id=w.id, season_number=2, total_episodes=12, season_broadcast_status="ended"),
                ExternalLink(work_id=w.id, season_number=-1, source="douban", external_id="10001"),
                ExternalLink(work_id=w.id, season_number=1, source="douban", external_id="10001"),
                ExternalLink(work_id=w.id, season_number=2, source="douban", external_id="20002"),
                SourceSnapshot(
                    work_id=w.id,
                    season_number=-1,
                    source="douban",
                    external_id="10001",
                    normalized_data={"title": "双季测试剧"},
                    raw_payload={"id": "10001", "_subresource_gaps": ["celebrities:blocked_403"]},
                ),
                SourceSnapshot(
                    work_id=w.id,
                    season_number=2,
                    source="douban",
                    external_id="20002",
                    normalized_data={"title": "双季测试剧 第二季"},
                    raw_payload={"id": "20002", "rating": {"value": 8.0}},
                ),
                WorkRecheckGap(
                    work_id=w.id,
                    source="douban",
                    resource_kind="subresources",
                    season_number=1,
                    reason="douban_subresources_incomplete",
                    status=GAP_STATUS_OPEN,
                    evidence_json={"subject_id": "10001", "season_number": 1, "missing_fields": ["celebrities:blocked_403"]},
                ),
                WorkRecheckGap(
                    work_id=w.id,
                    source="douban",
                    resource_kind="subresources",
                    season_number=2,
                    reason="douban_subresources_incomplete",
                    status=GAP_STATUS_OPEN,
                    evidence_json={"subject_id": "20002", "season_number": 2, "missing_fields": ["rating:deferred_budget"]},
                ),
            ]
        )
        await db.commit()
        wid = int(w.id)

    called_sub_ids: list[tuple[str, list[str] | None]] = []

    async def _fake_fetch_sub_only(self, douban_id, existing_raw, *, media_type="tv", only_targets=None):
        called_sub_ids.append((str(douban_id), list(only_targets) if only_targets else None))
        return {
            "channel": "frodo_subresources",
            "raw": {"id": str(douban_id), "_rating_detail": {"stats": [0.1, 0.1, 0.2, 0.3, 0.3]}},
            "normalized": {"title": "双季测试剧 第二季", "subresource_gaps": []},
        }

    monkeypatch.setattr(DoubanClient, "fetch_subresources_only", _fake_fetch_sub_only)
    await enrich_work_full(
        media_type="tv",
        tmdb_id=9121201,
        target_scope={
            "mode": "targeted",
            "sources": ["douban"],
            "seasons": [2],
            "resource_kinds": ["subresources"],
            "targets": [{"source": "douban", "resource_kind": "subresources", "season_number": 2}],
            "plan_origin": "user_explicit",
        },
    )
    assert called_sub_ids == [("20002", ["rating"])], f"应只请求 S2(20002) 的 rating，实际={called_sub_ids}"
    async with get_session_factory()() as db:
        g1 = await db.scalar(
            select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid, WorkRecheckGap.season_number == 1)
        )
        g2 = await db.scalar(
            select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid, WorkRecheckGap.season_number == 2)
        )
    assert g1 is not None and g1.status == GAP_STATUS_OPEN, "未评估的 S1 缺口不得误销"
    assert g2 is not None and g2.status == "resolved", "已验证的 S2 缺口必须精确销账"


# ==================== H5：按实际执行操作判断豆瓣子资源冷却 ====================

def test_h5_douban_subresource_op_cooldown_precision():
    now = datetime(2026, 12, 25, 6, 0, 0, tzinfo=timezone.utc)
    gap_rating_only = {
        "source": "douban",
        "resource_kind": "subresources",
        "season_number": -1,
        "next_allowed_at": None,
        "evidence_json": {"missing_fields": ["rating:deferred_budget"]},
        "last_error": "rating:deferred_budget",
    }
    gap_celeb_and_rating = {
        "source": "douban",
        "resource_kind": "subresources",
        "season_number": -1,
        "next_allowed_at": None,
        "evidence_json": {"missing_fields": ["celebrities:blocked_403", "rating:deferred_budget"]},
        "last_error": "celebrities:blocked_403,rating:deferred_budget",
    }

    # 1) 仅缺评分，演员冷却 -> 放行
    run1, blk1, _ = evaluate_work_gap_readiness(
        [gap_rating_only],
        bound_work_sources={"douban"},
        cooling_sources=set(),
        op_cooling_map={("douban", "douban_sub_celebrities"): True},
        now=now,
    )
    assert len(run1) == 1 and len(blk1) == 0

    # 2) 仅缺评分，评分冷却 -> 拦截
    run2, blk2, reasons2 = evaluate_work_gap_readiness(
        [gap_rating_only],
        bound_work_sources={"douban"},
        cooling_sources=set(),
        op_cooling_map={("douban", "douban_sub_rating"): True},
        now=now,
    )
    assert len(run2) == 0 and len(blk2) == 1
    assert "op_cooling:douban:douban_sub_rating" in reasons2

    # 3) 缺演员+评分，仅演员冷却 -> 可用子集放行；两者都冷却 -> 拦截
    run3, blk3, _ = evaluate_work_gap_readiness(
        [gap_celeb_and_rating],
        bound_work_sources={"douban"},
        cooling_sources=set(),
        op_cooling_map={("douban", "douban_sub_celebrities"): True},
        now=now,
    )
    assert len(run3) == 1 and len(blk3) == 0

    run4, blk4, _ = evaluate_work_gap_readiness(
        [gap_celeb_and_rating],
        bound_work_sources={"douban"},
        cooling_sources=set(),
        op_cooling_map={("douban", "douban_sub_celebrities"): True, ("douban", "douban_sub_rating"): True},
        now=now,
    )
    assert len(run4) == 0 and len(blk4) == 1


# ==================== H6：按 (source, season) 组合结算、空验证禁止共享、人工全量不被收窄 ====================

@pytest.mark.asyncio
async def test_h6_settlement_tuple_coverage_and_no_empty_shared_settlement(v1212_env, monkeypatch: pytest.MonkeyPatch):
    # 1) active 100% 下，user_explicit / force_full 不得被自动收窄；auto_patrol 允许收窄
    sched_active = {"targeted_ingest_mode": "active", "targeted_ingest_sample_percent": 100}
    open_db_only = [{"source": "douban", "resource_kind": "work_meta", "season_number": -1}]

    dec_user = resolve_targeted_ingest_decision(
        media_type="tv",
        tmdb_id=1001,
        sched_cfg=sched_active,
        target_scope={"mode": "full", "plan_origin": "user_explicit"},
        sources_filter=None,
        force_all_seasons=False,
        is_first_ingest=False,
        is_work_airing=False,
        has_tmdb_work_snap=True,
        open_gaps=open_db_only,
        reusable_verified_sources={"tmdb", "neodb"},
    )
    assert dec_user["allowed_sources"] == {"tmdb", "neodb", "bangumi", "douban"}

    dec_force = resolve_targeted_ingest_decision(
        media_type="tv",
        tmdb_id=1001,
        sched_cfg=sched_active,
        target_scope={"mode": "full", "plan_origin": "force_full"},
        sources_filter=None,
        force_all_seasons=False,
        is_first_ingest=False,
        is_work_airing=False,
        has_tmdb_work_snap=True,
        open_gaps=open_db_only,
        reusable_verified_sources={"tmdb", "neodb"},
    )
    assert dec_force["allowed_sources"] == {"tmdb", "neodb", "bangumi", "douban"}

    dec_patrol = resolve_targeted_ingest_decision(
        media_type="tv",
        tmdb_id=1001,
        sched_cfg=sched_active,
        target_scope={"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol"},
        sources_filter=None,
        force_all_seasons=False,
        is_first_ingest=False,
        is_work_airing=False,
        has_tmdb_work_snap=True,
        open_gaps=open_db_only,
        reusable_verified_sources={"tmdb", "neodb"},
    )
    assert dec_patrol["allowed_sources"] == {"douban"}

    # 2) scope_covers 严禁拆散来源与季组合
    verified_db_s1 = {
        "mode": "targeted",
        "sources": ["douban"],
        "targets": [{"source": "douban", "resource_kind": "season", "season_number": 1}],
    }
    cand_db_s2 = {
        "mode": "targeted",
        "sources": ["douban"],
        "seasons": [2],
        "targets": [{"source": "douban", "resource_kind": "season", "season_number": 2}],
    }
    cand_db_s2_no_targets = {"mode": "targeted", "sources": ["douban"], "seasons": [2], "resource_kinds": ["season"]}
    assert scope_covers(verified_db_s1, cand_db_s2) is False
    assert scope_covers(verified_db_s1, cand_db_s2_no_targets) is False

    # 3) process_ingest_target：计划 douban S1 + tmdb S2，豆瓣 S1 成功、TMDB S2 失败 -> 后到 douban S2 必须保留 pending
    from app.services import ingest as ingest_mod

    async with get_session_factory()() as db:
        await enqueue_system_enrich_in_tx(
            db,
            items=[("tv", 9121202)],
            source_origin="manual",
            priority="high",
            job_name="混合计划S1S2",
            item_scopes={
                ("tv", 9121202): {
                    "mode": "targeted",
                    "sources": ["douban", "tmdb"],
                    "seasons": [1, 2],
                    "targets": [
                        {"source": "douban", "resource_kind": "season", "season_number": 1},
                        {"source": "tmdb", "resource_kind": "season", "season_number": 2},
                    ],
                }
            },
        )
        await db.commit()

    async def _fake_partial_s1_only(**kwargs):
        # 模拟执行中后到一条 douban S2 任务
        async with get_session_factory()() as inner_db:
            await enqueue_system_enrich_in_tx(
                inner_db,
                items=[("tv", 9121202)],
                source_origin="manual",
                priority="high",
                job_name="后到豆瓣S2",
                item_scopes={
                    ("tv", 9121202): {
                        "mode": "targeted",
                        "sources": ["douban"],
                        "seasons": [2],
                        "targets": [{"source": "douban", "resource_kind": "season", "season_number": 2}],
                    }
                },
            )
            await inner_db.commit()
        return {
            "ok": True,
            "fetched_sources": ["douban"],
            "verified_sources": ["douban"],
            "verified_targets": [{"source": "douban", "resource_kind": "season", "season_number": 1}],
            "errors": {"tmdb_seasons": {"2": "timeout"}},
            "failed_seasons": {"tmdb": [2]},
            "enrichment_complete": False,
            "data_available": True,
        }

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _fake_partial_s1_only)
    await process_ingest_target("tv", 9121202)
    async with get_session_factory()() as db:
        late_items = list(
            (
                await db.scalars(
                    select(IngestJobItem).where(
                        IngestJobItem.tmdb_id == 9121202,
                        IngestJobItem.status == "pending",
                    )
                )
            ).all()
        )
    assert len(late_items) == 1, "后到 douban S2 不得被 douban S1 误共享结算"

    # 4) full 成功标志为真、data_available=True，但实际抓取与验证均为空 -> 禁止共享结算后到任务
    async with get_session_factory()() as db:
        await create_and_enqueue_ingest_job(
            db,
            job_name="主任务空覆盖",
            source_format="manual",
            items=[("tv", 9121203)],
            wake_queue=False,
        )

    async def _fake_empty_verified(**kwargs):
        async with get_session_factory()() as inner_db:
            await create_and_enqueue_ingest_job(
                inner_db,
                job_name="后到全量任务",
                source_format="manual",
                items=[("tv", 9121203)],
                wake_queue=False,
            )
        return {
            "ok": True,
            "fetched_sources": [],
            "verified_sources": [],
            "verified_targets": [],
            "errors": {},
            "failed_seasons": {},
            "enrichment_complete": True,
            "data_available": True,
        }

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _fake_empty_verified)
    await process_ingest_target("tv", 9121203)
    async with get_session_factory()() as db:
        late_empty = list(
            (
                await db.scalars(
                    select(IngestJobItem).where(
                        IngestJobItem.tmdb_id == 9121203,
                        IngestJobItem.status == "pending",
                    )
                )
            ).all()
        )
    assert len(late_empty) == 1, "空验证覆盖严禁共享结算后到任务"


# ==================== H7：海报对账非阻塞后台单飞 + os.scandir + 单调时钟节拍 ====================

@pytest.mark.asyncio
async def test_h7_poster_reconcile_nonblocking_and_monotonic_loop(v1212_env, monkeypatch: pytest.MonkeyPatch):
    # 1) os.scandir 对账准确性与耗时记录
    save_poster_bytes("tv", 9121204, _sample_jpeg_bytes())
    rec = reconcile_storage_stats()
    assert rec["work_posters_count"] == 1
    assert get_last_reconcile_duration_ms() is not None and get_last_reconcile_duration_ms() >= 0.0

    # 2) 模拟慢对账：异步触发必须立即返回且并发第二次被单飞拦截
    gate_ev = asyncio.Event()
    entered_ev = asyncio.Event()
    import threading

    stop_slow = threading.Event()
    started_slow = threading.Event()

    def _slow_reconcile():
        started_slow.set()
        stop_slow.wait(timeout=3.0)
        return {"work_posters_count": 1}

    from app.services import poster_storage as ps_mod

    monkeypatch.setattr(ps_mod, "reconcile_storage_stats", _slow_reconcile)
    t0 = time.perf_counter()
    first_started = await trigger_background_reconcile_async()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert first_started is True and elapsed_ms < 200.0, f"后台触发不得阻塞主循环，实际耗时 {elapsed_ms}ms"
    started_slow.wait(timeout=1.0)
    second_started = await trigger_background_reconcile_async()
    assert second_started is False, "同一实例对账进行中时不得重复启动第二个对账任务"
    stop_slow.set()
    await asyncio.sleep(0.05)

    # 3) PatrolScheduler 单调时钟对齐：错过节拍跳至下一对齐点，绝不并发补跑
    sched = PatrolScheduler()
    sched._patrol_interval_seconds = 0.05
    sched._running = True
    run_calls = 0
    slept_vals: list[float] = []

    orig_sleep = asyncio.sleep

    async def _fake_run_once(**kwargs):
        nonlocal run_calls
        run_calls += 1
        if run_calls == 1:
            # 模拟本轮耗时 0.12s（超过 0.05s 节拍两倍），使用 orig_sleep 避免混入循环节拍 sleep 记录
            await orig_sleep(0.12)
        if run_calls >= 2:
            sched._running = False
        return {}

    async def _spy_sleep(sec):
        slept_vals.append(float(sec))
        if sec >= 10:
            return
        await orig_sleep(min(sec, 0.02))

    monkeypatch.setattr(sched, "run_once", _fake_run_once)
    monkeypatch.setattr(asyncio, "sleep", _spy_sleep)
    await sched._loop()
    assert run_calls == 2
    # 第 1 次 sleep 是初始 15s，第 2 次是对齐到下个 0.05s 节拍的正剩余时间（<= 0.05s）
    assert len(slept_vals) >= 2 and 0.0 < slept_vals[1] <= 0.055


# ==================== H8 + H11：豆瓣搜索单飞、403 恢复爬坡、异常响应拦截、MediaFlow 严格校验 ====================

@pytest.mark.asyncio
async def test_h8_h11_douban_search_singleflight_ramp_invalid_payload_and_mediaflow_strict(
    v1212_env, monkeypatch: pytest.MonkeyPatch
):
    db_client = DoubanClient({"sources": {"douban": {"enabled": True}}})

    # 1) H8 搜索单飞合并：5 路并发同名搜索只发 1 次底层请求
    req_calls = 0

    async def _slow_search_json(self, method, url, **kwargs):
        nonlocal req_calls
        req_calls += 1
        await asyncio.sleep(0.05)
        return {"items": [{"target": {"id": "334455", "title": "测试剧集", "year": "2024", "type": "tv"}}]}

    monkeypatch.setattr(DoubanClient, "request_json", _slow_search_json)
    results = await asyncio.gather(
        *[
            db_client.search_subject(
                "测试剧集",
                media_type="tv",
                year=2024,
                season_number=1,
                search_reason="no_binding",
                task_origin="patrol_recheck",
            )
            for _ in range(5)
        ]
    )
    assert req_calls == 1
    assert all(r[0]["douban_id"] == "334455" for r in results)
    st_red = get_douban_reduction_stats()
    assert st_red["search_singleflight_merged"] == 4
    assert st_red["search_by_reason"]["no_binding"] == 1
    assert st_red["search_by_origin"]["patrol_recheck"] == 1

    # 2) H11 搜索异常响应不得返回空列表误判“确认无匹配”
    for bad_payload in ({"msg": "anti-bot"}, None, ["not-a-dict"], {"items": "not-a-list"}):
        async def _bad_json(self, method, url, _p=bad_payload, **kwargs):
            return _p

        monkeypatch.setattr(DoubanClient, "request_json", _bad_json)
        with pytest.raises(SourceFetchError) as exc_info:
            await db_client.search_subject("异常测试剧")
        assert exc_info.value.error_kind == "invalid_payload"

    # 合法空数组仍正常返回 []
    async def _empty_ok(self, method, url, **kwargs):
        return {"items": []}

    monkeypatch.setattr(DoubanClient, "request_json", _empty_ok)
    assert await db_client.search_subject("确实无收录剧") == []

    # 3) H8 403/418 恢复爬坡：半开恢复后搜索受间隔节流，详情不受爬坡拦截
    rate_circuit_manager.reset_circuit("douban")
    rate_circuit_manager.configure_search_ramp("douban", duration_seconds=600, interval_seconds=120)
    rate_circuit_manager.record_failure("douban", "HTTP 403", immediate_trip=True, status_code=403, is_risk_block=True, operation="douban_search")
    # 模拟冷却到期进入半开并探测成功恢复
    rate_circuit_manager._circuits["douban"].status = "half_open"
    rate_circuit_manager.record_success("douban", operation="douban_subject")
    ramp_on, ramp_rem = rate_circuit_manager.is_search_ramp_up_active("douban")
    assert ramp_on is True and ramp_rem > 500

    # 第 1 次搜索放行并登记爬坡时间
    l1 = await rate_circuit_manager.acquire_lease("douban", operation="douban_search")
    assert l1.operation == "douban_search"
    # 紧接着第 2 次搜索必须被爬坡节流拦截
    with pytest.raises(CircuitOpenError) as ramp_exc:
        await rate_circuit_manager.acquire_lease("douban", operation="douban_search")
    assert "恢复爬坡期" in str(ramp_exc.value)
    # 已绑定详情操作不受搜索爬坡拦截
    rate_circuit_manager.check_circuit("douban", operation="douban_subject")
    rate_circuit_manager.reset_circuit("douban")

    # 4) H8（原 P0-6）MediaFlow 严格校验与 404 不降级
    now = datetime(2026, 12, 25, 6, 0, 0, tzinfo=timezone.utc)
    good = {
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
        "observed_at": (now - timedelta(hours=1)).isoformat(),
        "expires_at": (now + timedelta(days=7)).isoformat(),
        "lineage": ["mediaflow"],
    }
    assert validate_mediaflow_mapping_item(good, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, now=now)["accepted"] is True

    bad_cases = [
        {k: v for k, v in good.items() if k != "verified"},  # 缺少 verified
        {**good, "verified": "false"},  # 字符串 false
        {**good, "verified": "true"},  # 非布尔真
        {**good, "verified": 1},  # 非布尔真
        {**good, "observed_at": (now + timedelta(hours=2)).isoformat()},  # 未来时间
        {**good, "expires_at": "not-a-date"},  # 非法到期时间
        {**good, "origin_source": "unknown_bot"},  # 不可信来源
        {**good, "evidence_kind": "fused_summary"},  # 融合摘要禁止自动采用
    ]
    for bc in bad_cases:
        res_v = validate_mediaflow_mapping_item(bc, expected_media_type="tv", expected_tmdb_id=12345, expected_season_number=1, now=now)
        assert res_v["accepted"] is False, f"应拒绝反例: {bc}"
        assert res_v.get("can_save_search", False) is False

    # 5) 404 返回 miss 且不触发 300s 降级；兼容 data.items 包裹格式
    reset_mediaflow_mapping_stats()
    rt_act = {"mediaflow": {"enabled": True, "base_url": "http://127.0.0.1:18080", "mapping_mode": "active", "mapping_sample_percent": 100}}

    async def _post_404(self, url, **kwargs):
        return httpx.Response(404, json={"error": {"code": "TARGET_NOT_FOUND"}})

    monkeypatch.setattr(httpx.AsyncClient, "post", _post_404)
    r404 = await lookup_mediaflow_douban_binding(rt_act, media_type="tv", tmdb_id=12345, season_number=1)
    assert r404["status"] == "miss" and r404["used"] is False
    assert get_mediaflow_mapping_stats(rt_act)["degraded"] is False

    async def _post_wrapped(self, url, **kwargs):
        return httpx.Response(200, json={"data": {"items": [{**good, "observed_at": (utcnow() - timedelta(minutes=10)).isoformat(), "expires_at": (utcnow() + timedelta(days=7)).isoformat()}]}})

    monkeypatch.setattr(httpx.AsyncClient, "post", _post_wrapped)
    r_wrap = await lookup_mediaflow_douban_binding(rt_act, media_type="tv", tmdb_id=12345, season_number=1)
    assert r_wrap["used"] is True and r_wrap["douban_id"] == "26600123"


# ==================== H9 + H10：保护类不回退不虚增、允许时间打散、已绑定优先、低置信映射逐级退避 ====================

@pytest.mark.asyncio
async def test_h9_h10_protection_defer_no_regression_stagger_bound_first_and_mapping_backoff(
    v1212_env, monkeypatch: pytest.MonkeyPatch
):
    from app.sources.neodb import NeoDBClient
    from app.sources.tmdb import TMDBClient

    now = utcnow()

    # 1) H9 保护类打散：不同作品的 next_allowed_at 分布在不同分钟，不全挤在冷却结束同一刻
    base_cd = now + timedelta(minutes=15)
    deferred_mins = {
        int((compute_protection_defer_until(700000 + i, "douban", base_until=base_cd, now=now, max_spread_minutes=120) - base_cd).total_seconds() // 60)
        for i in range(20)
    }
    assert len(deferred_mins) >= 8, f"20 部作品保护延后应充分打散，实际分钟集合={deferred_mins}"

    # 2) H9：已完成作品（已有豆瓣绑定和快照）在采集中途遇到 CircuitOpenError -> 不开新缺口、不打回待复核
    async with get_session_factory()() as db:
        w_ready = Work(
            media_type="tv",
            tmdb_id=9121210,
            category_group="tv",
            title="已完结保护测试剧",
            work_status="ended",
            sync_status="ready",
            needs_recheck=False,
        )
        w_open = Work(
            media_type="tv",
            tmdb_id=9121211,
            category_group="tv",
            title="已有缺口保护测试剧",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
        )
        db.add_all([w_ready, w_open])
        await db.flush()
        db.add_all(
            [
                ExternalLink(work_id=w_ready.id, season_number=-1, source="douban", external_id="550001"),
                SourceSnapshot(
                    work_id=w_ready.id,
                    season_number=-1,
                    source="douban",
                    external_id="550001",
                    normalized_data={"title": "已完结保护测试剧", "rating": {"score": 8.6, "votes": 500}},
                    raw_payload={"id": "550001"},
                ),
                ExternalLink(work_id=w_open.id, season_number=-1, source="douban", external_id="550002"),
                WorkRecheckGap(
                    work_id=w_open.id,
                    source="douban",
                    resource_kind="work_meta",
                    season_number=-1,
                    reason="source_error_or_cooldown",
                    status=GAP_STATUS_OPEN,
                    attempt_count=5,
                ),
            ]
        )
        await db.commit()
        wid_ready, wid_open = int(w_ready.id), int(w_open.id)

    async def _fake_tmdb_detail(self, tmdb_id):
        return {
            "id": tmdb_id,
            "name": "测试剧",
            "original_name": "Test Show",
            "first_air_date": "2023-01-01",
            "status": "Ended",
            "seasons": [{"season_number": 1, "episode_count": 10, "air_date": "2023-01-01"}],
            "genres": [{"id": 18, "name": "剧情"}],
        }

    async def _fake_tmdb_season(self, tmdb_id, season_number, **kwargs):
        return {
            "season_number": season_number,
            "air_date": "2023-01-01",
            "episodes": [{"episode_number": i, "name": f"E{i}", "air_date": "2023-01-01"} for i in range(1, 11)],
        }

    async def _fake_neodb_none(self, *args, **kwargs):
        return None

    async def _fake_db_circuit_open(self, *args, **kwargs):
        raise CircuitOpenError("douban", 600, "403 保护中", operation="douban_subject")

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _fake_tmdb_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season", _fake_tmdb_season)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", _fake_neodb_none)
    monkeypatch.setattr(NeoDBClient, "search_catalog", lambda self, *a, **kw: asyncio.sleep(0, result=[]))
    monkeypatch.setattr(DoubanClient, "fetch_subject", _fake_db_circuit_open)

    # 2a) 已完成作品遇保护 -> 维持 ready 且 needs_recheck=False、零新缺口
    res_ready = await enrich_work_full(media_type="tv", tmdb_id=9121210)
    assert "douban" in res_ready["protection_deferred_sources"]
    async with get_session_factory()() as db:
        wr = await db.get(Work, wid_ready)
        wr_gaps = list((await db.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid_ready))).all())
    assert wr.sync_status == "ready" and wr.needs_recheck is False
    assert len(wr_gaps) == 0

    # 2b) 已有开放缺口作品遇保护 -> attempt_count 维持 5 不累加，reason 变为 deferred_protection，next_allowed_at 在未来
    await enrich_work_full(media_type="tv", tmdb_id=9121211)
    async with get_session_factory()() as db:
        g_open = await db.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == wid_open,
                WorkRecheckGap.source == "douban",
                WorkRecheckGap.resource_kind == "work_meta",
            )
        )
    assert g_open is not None and g_open.attempt_count == 5
    assert g_open.reason == "deferred_protection"
    assert g_open.next_allowed_at is not None
    na_u = g_open.next_allowed_at.replace(tzinfo=timezone.utc) if g_open.next_allowed_at.tzinfo is None else g_open.next_allowed_at
    assert na_u > now + timedelta(minutes=1)

    # 2c) 真实 403 失败 -> 必须累加 attempt_count 且保持 source_error_or_cooldown
    async def _fake_db_403(self, *args, **kwargs):
        raise SourceFetchError("douban", "HTTP 403", status_code=403, is_blocked=True, operation="douban_subject")

    monkeypatch.setattr(DoubanClient, "fetch_subject", _fake_db_403)
    await enrich_work_full(media_type="tv", tmdb_id=9121211)
    async with get_session_factory()() as db:
        g_open2 = await db.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == wid_open,
                WorkRecheckGap.source == "douban",
                WorkRecheckGap.resource_kind == "work_meta",
            )
        )
    assert g_open2.attempt_count == 6 and g_open2.reason == "source_error_or_cooldown"

    # 3) H10：低置信映射签名不变逐级延后（1d -> 3d -> 7d -> 14d），退避期内自动巡检跳过豆瓣搜索；标题变化立即允许重搜
    async with get_session_factory()() as db:
        w_map = Work(
            media_type="tv",
            tmdb_id=9121212,
            category_group="tv",
            title="同名争议剧",
            release_year=2024,
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
        )
        db.add(w_map)
        await db.commit()
        wid_map = int(w_map.id)

    low_cands = [{"douban_id": "77001", "title": "同名争议剧A", "year": "2019", "type": "tv"}]
    expected_days = (1, 3, 7, 14)
    t_sim = datetime(2026, 12, 25, 6, 0, 0, tzinfo=timezone.utc)
    for exp_d in expected_days:
        async with get_session_factory()() as db:
            wm = await db.get(Work, wid_map)
            await reconcile_work_gaps_after_enrich(
                db,
                wm,
                sources_cfg={"sources": {"tmdb": {"enabled": True}, "douban": {"enabled": True}, "neodb": {"enabled": False}, "bangumi": {"enabled": False}}},
                is_anime=False,
                prior_needs_recheck=True,
                verified_sources={"tmdb"},
                errors={},
                error_retry_after={},
                failed_seasons={},
                fetched_seasons_ok={},
                unmatched_candidates={"douban": low_cands},
                douban_subresource_gaps=[],
                neodb_accepted_pending=False,
                dispute_seasons=set(),
                resolved_dispute_seasons=set(),
                now=t_sim,
            )
            await db.commit()
            gm = await db.scalar(
                select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid_map, WorkRecheckGap.resource_kind == "mapping")
            )
            assert gm is not None and gm.evidence_json["backoff_days"] == exp_d
            na_m = gm.next_allowed_at.replace(tzinfo=timezone.utc) if gm.next_allowed_at.tzinfo is None else gm.next_allowed_at
            assert abs((na_m - (t_sim + timedelta(days=exp_d))).total_seconds()) < 5

    # 设置未来退避时间后，自动巡检必须跳过豆瓣搜索并保留 mapping 缺口
    async with get_session_factory()() as db:
        gm = await db.scalar(
            select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid_map, WorkRecheckGap.resource_kind == "mapping")
        )
        gm.next_allowed_at = utcnow() + timedelta(days=7)
        await db.commit()

    search_invocations = 0

    async def _spy_db_search(self, keyword, *args, **kwargs):
        nonlocal search_invocations
        search_invocations += 1
        return []

    monkeypatch.setattr(DoubanClient, "search_subject", _spy_db_search)
    res_skip = await enrich_work_full(
        media_type="tv",
        tmdb_id=9121212,
        target_scope={"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol"},
    )
    assert search_invocations == 0
    assert "douban" in res_skip["mapping_backoff_skipped_sources"]
    async with get_session_factory()() as db:
        gm_still = await db.scalar(
            select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid_map, WorkRecheckGap.resource_kind == "mapping")
        )
        assert gm_still is not None and gm_still.status == GAP_STATUS_OPEN, "退避跳过不得误销 mapping 缺口"

        # 标题变化后立即解除退避允许重搜
        wm_ch = await db.get(Work, wid_map)
        wm_ch.title = "同名争议剧·更正新标题"
        await db.commit()

    await enrich_work_full(
        media_type="tv",
        tmdb_id=9121212,
        target_scope={"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol"},
    )
    assert search_invocations == 1, "标题变更后必须立即允许重搜"

    # 4) H9 恢复后已绑定作品优先派发（即使未绑定作品更老）
    async with get_session_factory()() as db:
        # 清理前序待复核避免干扰排序测试
        prev_works = list((await db.scalars(select(Work))).all())
        for pw in prev_works:
            pw.needs_recheck = False
            pw.next_check_at = utcnow() + timedelta(days=30)

        w_unbound_old = Work(
            media_type="tv",
            tmdb_id=9121220,
            category_group="tv",
            title="未绑定最老剧",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
            first_due_at=now - timedelta(hours=10),
            next_check_at=now - timedelta(hours=10),
        )
        w_bound_newer = Work(
            media_type="tv",
            tmdb_id=9121221,
            category_group="tv",
            title="已绑定较新剧",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
            first_due_at=now - timedelta(hours=2),
            next_check_at=now - timedelta(hours=2),
        )
        db.add_all([w_unbound_old, w_bound_newer])
        await db.flush()
        db.add_all(
            [
                WorkRecheckGap(work_id=w_unbound_old.id, source="douban", resource_kind="work_meta", season_number=-1, status=GAP_STATUS_OPEN),
                WorkRecheckGap(work_id=w_bound_newer.id, source="douban", resource_kind="work_meta", season_number=-1, status=GAP_STATUS_OPEN),
                ExternalLink(work_id=w_bound_newer.id, season_number=-1, source="douban", external_id="660099"),
            ]
        )
        rt_cfg = build_default_runtime_config()
        rt_cfg["scheduler"]["enabled"] = True
        rt_cfg["scheduler"]["patrol_batch_limit"] = 1
        await set_setting_value(db, "runtime_config", rt_cfg)
        await db.commit()

    sched = PatrolScheduler()
    await sched.run_once(include_trending=False, include_emby=False)
    async with get_session_factory()() as db:
        dispatched_items = list(
            (
                await db.scalars(
                    select(IngestJobItem).where(IngestJobItem.tmdb_id.in_((9121220, 9121221)))
                )
            ).all()
        )
    assert [int(it.tmdb_id) for it in dispatched_items] == [9121221], "已绑定作品必须优先于未绑定作品派发"


def test_app_version_bumped_to_1_2_12():
    parts = tuple(int(x) for x in APP_VERSION.split(".")[:3])
    assert parts >= (1, 2, 12)

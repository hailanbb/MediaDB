from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import time
from typing import Any

from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import select

from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry, upsert_service_heartbeat
from app.core.config import get_settings
from app.core.limiter import SourceRateAndCircuitManager, rate_circuit_manager
from app.core.log_archiver import replay_log_directory_audit
from app.core.queue import task_queue
from app.db.init_db import ALLOWED_SOURCES, build_default_sources_config, init_database
from app.db.models import (
    ExternalLink,
    Season,
    ServiceHeartbeat,
    SourceSnapshot,
    Work,
    WorkRecheckGap,
    WorkStateEvent,
    WorkVerificationFact,
    utcnow,
)
from app.db.session import close_engine, get_session_factory
from app.main import _UNAUTH_EMPTY_401_AGG, app
from app.services.gaps import (
    GAP_STATUS_OPEN,
    GAP_STATUS_RESOLVED,
    plan_work_gap_schedule,
)
from app.services.ingest import enrich_work_full
from app.services.poster_storage import (
    _STORAGE_STATS_CACHE,
    get_reconcile_status,
    needs_periodic_reconcile,
    reconcile_storage_stats,
)
from app.services.scheduler import patrol_scheduler
from app.sources.bangumi import clear_bangumi_episode_page_cache
from app.sources.base import HttpJsonResult, SourceFetchError
from app.sources.douban import (
    DoubanClient,
    get_douban_reduction_stats,
    invalidate_douban_double_404_backoff,
    reset_douban_reduction_stats,
)
from app.sources.neodb import (
    NeoDBClient,
    clear_neodb_route_cache,
    get_neodb_reduction_stats,
    reset_neodb_reduction_stats,
)
from app.sources.tmdb import TMDBClient


class _FakeRedisV1216:
    """支持原子 MAX 写入（cooldown/recovered）、get/set/delete 的进程内共享模拟 Redis"""

    def __init__(self) -> None:
        self.store: dict[str, tuple[str, float | None]] = {}
        self.write_count: int = 0

    def _alive(self, key: str) -> str | None:
        item = self.store.get(key)
        if not item:
            return None
        val, exp = item
        if exp is not None and exp <= time.time():
            self.store.pop(key, None)
            return None
        return val

    async def get(self, key: str) -> str | None:
        return self._alive(key)

    async def set(self, key: str, value: str, ex: int | None = None, nx: bool = False) -> bool:
        if nx and self._alive(key) is not None:
            return False
        exp = (time.time() + ex) if ex is not None else None
        self.store[key] = (str(value), exp)
        self.write_count += 1
        return True

    async def delete(self, key: str) -> int:
        return 1 if self.store.pop(key, None) is not None else 0

    async def eval(
        self,
        _script: str,
        _numkeys: int,
        key: str,
        *args: Any,
    ) -> int:
        # 兼容单探测锁释放（1 arg）与 4-arg 原子 MAX 写入
        if len(args) == 1:
            if self._alive(key) == str(args[0]):
                self.store.pop(key, None)
                return 1
            return 0
        new_t = float(args[0])
        new_g = int(args[1])
        payload = str(args[2])
        ttl_sec = int(args[3])
        cur = self._alive(key)
        if cur is not None:
            parts = cur.split("|")
            old_t = float(parts[0])
            old_g = 0
            if ":recovered:" in key and len(parts) >= 2:
                old_g = int(parts[1])
            elif len(parts) >= 3:
                old_g = int(parts[2])
            if new_g < old_g or (new_g == old_g and new_t <= old_t):
                return 0
        self.store[key] = (payload, time.time() + ttl_sec)
        self.write_count += 1
        return 1


@pytest.fixture()
async def v1216_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "test_v1216.db"
    posters_dir = tmp_path / "posters"
    backups_dir = tmp_path / "backups"
    logs_dir = tmp_path / "logs"
    data_dir = tmp_path / "data"
    for d in (posters_dir, backups_dir, logs_dir, data_dir):
        d.mkdir(parents=True, exist_ok=True)

    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_BACKUP_DIR", str(backups_dir))
    monkeypatch.setenv("MEDIADB_LOG_DIR", str(logs_dir))
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_SEED_DEMO_DATA", "false")
    monkeypatch.setenv("MEDIADB_ADMIN_USERNAME", "admin")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "V1216AdminPass#2026")
    monkeypatch.setenv("MEDIADB_JWT_SECRET", "v1216-jwt-secret-key-for-regression-suite-2026")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "v1216-test-secret-key-for-regression-suite")
    monkeypatch.setenv("MEDIADB_API_KEY", "mdb_v1216_test_key")
    monkeypatch.setenv("MEDIADB_TMDB_API_KEY", "tmdb_v1216_test_key")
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
    reset_douban_reduction_stats()
    reset_neodb_reduction_stats()
    invalidate_douban_double_404_backoff()
    _STORAGE_STATS_CACHE.clear()
    _UNAUTH_EMPTY_401_AGG.clear()
    for s in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(s)

    await init_database()
    try:
        yield {
            "tmp_path": tmp_path,
            "data_dir": data_dir,
            "posters_dir": posters_dir,
            "logs_dir": logs_dir,
        }
    finally:
        await task_queue.stop()
        task_queue.clear()
        await cache.clear()
        await close_engine()
        get_settings.cache_clear()


# ==================== P0-1：跨进程熔断闭合同步与多角色状态合并 ====================


@pytest.mark.asyncio
async def test_p0_1_cross_process_recovery_closure_and_cluster_merge(v1216_env, monkeypatch: pytest.MonkeyPatch):
    fake_redis = _FakeRedisV1216()
    monkeypatch.setattr(cache, "_get_redis_client", lambda: fake_redis)
    monkeypatch.setenv("MEDIADB_REDIS_URL", "redis://127.0.0.1:6379/0")
    get_settings.cache_clear()

    try:
        worker_mgr = SourceRateAndCircuitManager()
        sched_mgr = SourceRateAndCircuitManager()
        worker_mgr.update_policy("douban", rate_per_sec=0.2, cooldown_seconds=2)
        sched_mgr.update_policy("douban", rate_per_sec=0.2, cooldown_seconds=2)

        # 1. Worker 触发无头 403 -> 写入共享冷却；Scheduler 同步后进入 open
        worker_mgr.record_failure(
            "douban",
            "HTTP 403 Forbidden",
            status_code=403,
            immediate_trip=True,
            is_risk_block=True,
            operation="douban_subject",
        )
        assert await worker_mgr.flush_pending_shared_writes(timeout=3.0)
        assert worker_mgr.snapshot_status()["douban"]["shared_publish_ok_count"] >= 1

        await sched_mgr.sync_shared_cooldown("douban", force=True)
        assert sched_mgr.snapshot_status()["douban"]["status"] == "open"

        # 2. 模拟冷却期满：零发包 Scheduler 在本地转为 half_open，Worker 完成有效业务恢复并广播 closed
        expired_ep = time.time() - 5.0
        for mgr in (worker_mgr, sched_mgr):
            c = mgr._circuits["douban"]
            c.opened_until_epoch = expired_ep
            c.opened_until_mono = time.monotonic() - 5.0
            c.last_open_deadline_epoch = expired_ep
        fake_redis.store["mediadb:cooldown:src:douban"] = (f"{expired_ep:.3f}|403|0", expired_ep)

        # Scheduler 不发包，仅检查本地状态 -> 变为 half_open
        sched_mgr._check_circuit_detail("douban", operation="", count_skip=False, claim_probe=False)
        assert sched_mgr._circuits["douban"].status == "half_open"

        # Worker 完成半开探测且有效业务恢复 -> 原子写入 mediadb:recovered:src:douban
        lease = await worker_mgr.acquire_lease("douban", operation="douban_subject", defer_send_accounting=True)
        assert lease.is_probe is True
        worker_mgr.commit_lease_send(lease)
        worker_mgr.record_success("douban", latency_ms=120.0, operation="douban_subject", business_valid=True, lease=lease)
        assert await worker_mgr.flush_pending_shared_writes(timeout=3.0)
        assert await fake_redis.get("mediadb:recovered:src:douban") is not None
        assert worker_mgr.snapshot_status()["douban"]["status"] == "closed"

        # Scheduler 下一次同步冷却时必须立即闭合回 closed，绝不再永久滞留 half_open！
        await sched_mgr.sync_shared_cooldown("douban", force=True)
        assert sched_mgr._circuits["douban"].status == "closed"
        assert sched_mgr.snapshot_status()["douban"]["status"] == "closed"

        # 3. 集群聚合防僵尸 half_open 覆盖 + shared_publish_ok_count 跨角色汇总
        monkeypatch.setenv("MEDIADB_APP_ROLE", "scheduler")
        get_settings.cache_clear()
        rate_circuit_manager.reset_circuit("douban")
        # 故意把本地零发包 scheduler 状态设为僵尸 half_open
        rate_circuit_manager._circuits["douban"].status = "half_open"
        rate_circuit_manager._circuits["douban"].sent_count = 0
        rate_circuit_manager._circuits["douban"].total_requests = 0

        # 写入远端独立容器的存活 worker 心跳（已发包且恢复 closed，shared_publish_ok_count=18）
        worker_sh = worker_mgr.snapshot_status()
        worker_sh["douban"]["shared_publish_ok_count"] = 18
        async with get_session_factory()() as db:
            db.add(
                ServiceHeartbeat(
                    service_key="worker",
                    role="worker",
                    instance_id="worker-remote-container-1",
                    status="ok",
                    meta_json={"sources_health": worker_sh, "queue": {"running": True}},
                    updated_at=utcnow(),
                )
            )
            await db.commit()
        async with get_session_factory()() as db:
            tele = await build_aggregated_runtime_telemetry(db, ALLOWED_SOURCES)
        db_health = tele["sources_health"]["douban"]
        assert db_health["status"] == "closed", f"零发包 scheduler 僵尸 half_open 不得覆盖存活 worker 的 closed: {db_health}"
        assert db_health["shared_publish_ok_count"] >= 18
    finally:
        monkeypatch.setenv("MEDIADB_REDIS_URL", "")
        monkeypatch.setenv("MEDIADB_APP_ROLE", "all")
        get_settings.cache_clear()


# ==================== P0-2：防 5 分钟死循环热转 + 在播冷却期免无效重开 ====================


@pytest.mark.asyncio
async def test_p0_2_subresource_gap_no_hot_loop_and_airing_cooling_no_reopen(
    v1216_env, monkeypatch: pytest.MonkeyPatch
):
    now = utcnow()
    factory = get_session_factory()

    # 1. plan_work_gap_schedule 在 preserve_unevaluated_due=False（mode=full）下必须施加 >=15m 安全下界
    g_due = WorkRecheckGap(
        work_id=1,
        source="douban",
        season_number=-1,
        resource_kind="subresources",
        status=GAP_STATUS_OPEN,
        reason="douban_subresources_incomplete",
        next_allowed_at=None,
        attempt_count=2,
    )
    sched_full = plan_work_gap_schedule(
        [g_due],
        tmdb_id=330471,
        bound_work_sources={"douban"},
        now=now,
        post_ingest_recheck_hours=12,
        evaluated_gap_keys=set(),
        preserve_unevaluated_due=False,
    )
    assert sched_full["earliest_next_at"] >= now + timedelta(minutes=15)

    # 2. 精确复现 tv:330471：已有到期的 douban:subresources 缺口 + 豆瓣主体双 404 抛错，
    #    采集后 work.next_check_at 绝不可设为 ref_now 导致每 5 分钟热循环！
    async with factory() as db:
        w_hot = Work(
            media_type="tv",
            tmdb_id=330471,
            category_group="tv",
            title="热循环回归剧",
            work_status="returning",
            sync_status="partial",
            needs_recheck=True,
            next_check_at=now - timedelta(minutes=5),
        )
        # 在播已完成剧（带旧豆瓣子资源与无匹配 NeoDB），在豆瓣冷却期追更不得被打回 reopen
        w_ready = Work(
            media_type="tv",
            tmdb_id=330472,
            category_group="tv",
            title="在播完成防重开剧",
            work_status="returning",
            sync_status="ready",
            needs_recheck=False,
            next_check_at=now - timedelta(minutes=5),
        )
        # 在播但刚同步 30 分钟（未到 6h 播期），因豆瓣缺口提前到期 -> 豆瓣冷却期调度器必须跳过
        w_early = Work(
            media_type="tv",
            tmdb_id=330473,
            category_group="tv",
            title="在播早到冷却跳过剧",
            work_status="returning",
            sync_status="partial",
            needs_recheck=True,
            last_synced_at=now - timedelta(minutes=30),
            next_check_at=now - timedelta(minutes=2),
        )
        db.add_all([w_hot, w_ready, w_early])
        await db.flush()
        db.add_all(
            [
                ExternalLink(work_id=w_hot.id, season_number=-1, source="douban", external_id="399330471"),
                WorkRecheckGap(
                    work_id=w_hot.id,
                    source="douban",
                    season_number=-1,
                    resource_kind="subresources",
                    status=GAP_STATUS_OPEN,
                    reason="douban_subresources_incomplete",
                    next_allowed_at=None,
                    attempt_count=1,
                ),
                ExternalLink(work_id=w_ready.id, season_number=-1, source="douban", external_id="399330472"),
                ExternalLink(work_id=w_ready.id, season_number=1, source="douban", external_id="399330472"),
                SourceSnapshot(
                    work_id=w_ready.id,
                    season_number=-1,
                    source="douban",
                    external_id="399330472",
                    fetched_at=now - timedelta(days=10),
                    normalized_data={"title": "在播完成防重开剧", "total_episodes": 1},
                    raw_payload={
                        "id": "399330472",
                        "title": "在播完成防重开剧",
                        "episodes_count": 1,
                        "rating": {"value": 8.2},
                        "_celebrities_detail": {"actors": [{"id": "1", "name": "主演甲"}]},
                        "_desc_map": {"语言": "汉语普通话"},
                        "_rating_detail": {"stats": [0.1, 0.1, 0.2, 0.3, 0.3]},
                    },
                ),
                WorkVerificationFact(
                    work_id=w_ready.id,
                    source="neodb",
                    resource_kind="work_meta",
                    season_number=-1,
                    outcome="no_match_confirmed",
                    bound_external_id="",
                    content_sig="",
                    valid_until=now + timedelta(days=3),
                ),
                ExternalLink(work_id=w_early.id, season_number=-1, source="douban", external_id="399330473"),
                WorkRecheckGap(
                    work_id=w_early.id,
                    source="douban",
                    season_number=-1,
                    resource_kind="work_meta",
                    status=GAP_STATUS_OPEN,
                    reason="deferred_protection",
                    next_allowed_at=now - timedelta(minutes=2),
                ),
            ]
        )
        await db.commit()
        wid_hot, wid_ready, wid_early = int(w_hot.id), int(w_ready.id), int(w_early.id)

    async def _fake_tv_detail(self, tid: int):
        return {
            "id": tid,
            "name": f"剧集{tid}",
            "first_air_date": "2026-11-01",
            "status": "Returning Series",
            "seasons": [{"id": tid * 10 + 1, "season_number": 1, "episode_count": 1, "air_date": "2026-11-01"}],
            "genres": [{"id": 18, "name": "剧情"}],
        }

    async def _fake_tv_season(self, tid: int, sn: int, **_kw):
        zh = {"id": tid * 10 + sn, "season_number": sn, "episodes": [{"id": tid * 100 + 1, "episode_number": 1, "name": "第1集", "air_date": "2026-11-01"}]}
        en = {"id": tid * 10 + sn, "season_number": sn, "episodes": [{"id": tid * 100 + 1, "episode_number": 1, "name": "Ep 1", "air_date": "2026-11-01"}]}
        return zh, en, {"status": "fetched", "sent_requests": 2, "zh_id_conflict": False, "en_id_conflict": False}

    async def _fake_neodb_none(self, *_a, **_kw):
        return None

    async def _fake_db_404(self, did: str, **_kw):
        raise SourceFetchError("douban", "double 404", status_code=404, operation="douban_subject", error_kind="double_404_confirmed")

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _fake_tv_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season_with_meta", _fake_tv_season)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", _fake_neodb_none)
    monkeypatch.setattr(NeoDBClient, "search_catalog", lambda self, *_a, **_kw: _async_empty_list())
    monkeypatch.setattr(DoubanClient, "fetch_subject", _fake_db_404)

    await enrich_work_full(
        "tv",
        330471,
        target_scope={"mode": "full", "trigger": "patrol_airing", "plan_origin": "auto_patrol"},
    )
    async with factory() as db:
        w_after = await db.get(Work, wid_hot)
        assert w_after is not None and w_after.next_check_at is not None
        nc = w_after.next_check_at.replace(tzinfo=timezone.utc) if w_after.next_check_at.tzinfo is None else w_after.next_check_at
        assert nc >= now + timedelta(minutes=15), f"tv:330471 仍回退 ref_now 导致热循环: next_check_at={nc}, now={now}"

    # 3. 已完成在播剧遇豆瓣冷却与 NeoDB 冷却追更：TMDB 正常更新、作品保持 ready / needs_recheck=False、零 reopen 事件
    async def _fake_db_sub_budget_defer(self, did: str, **_kw):
        return {
            "channel": "frodo",
            "raw": {
                "id": did,
                "title": "在播完成防重开剧",
                "episodes_count": 1,
                "_subresource_gaps": ["celebrities:deferred_budget", "desc_html:deferred_budget"],
                "_subresource_status": {"celebrities": "deferred", "desc_html": "deferred", "rating": "reused"},
            },
            "normalized": {"title": "在播完成防重开剧", "total_episodes": 1, "subresource_gaps": ["celebrities:deferred_budget", "desc_html:deferred_budget"]},
        }

    async def _fake_neodb_circuit_open(self, *_a, **_kw):
        raise SourceFetchError("neodb", "skip") if False else _raise_circuit_open("neodb")

    monkeypatch.setattr(DoubanClient, "fetch_subject", _fake_db_sub_budget_defer)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", _fake_neodb_circuit_open)
    await enrich_work_full(
        "tv",
        330472,
        target_scope={"mode": "full", "trigger": "patrol_airing", "plan_origin": "auto_patrol"},
    )
    async with factory() as db:
        w_r_after = await db.get(Work, wid_ready)
        assert w_r_after is not None
        assert w_r_after.sync_status == "ready"
        assert w_r_after.needs_recheck is False
        reopens = list(
            (await db.scalars(select(WorkStateEvent).where(WorkStateEvent.work_id == wid_ready, WorkStateEvent.event_type == "reopen"))).all()
        )
        assert len(reopens) == 0

    # 4. 调度器在播早到缺口冷却预检：w_early 刚同步 30m 且唯一缺口豆瓣冷却中 -> 不应盲派入队
    from app.db.init_db import build_default_runtime_config, set_setting_value

    async with factory() as db:
        rt_cfg = build_default_runtime_config()
        rt_cfg["scheduler"]["enabled"] = True
        await set_setting_value(db, "runtime_config", rt_cfg)
        # 仅保留 w_early 到期
        w_h = await db.get(Work, wid_hot)
        w_r = await db.get(Work, wid_ready)
        if w_h:
            w_h.next_check_at = now + timedelta(hours=6)
        if w_r:
            w_r.next_check_at = now + timedelta(hours=6)
        await db.commit()
    rate_circuit_manager.record_failure(
        "douban",
        "HTTP 403",
        status_code=403,
        immediate_trip=True,
        is_risk_block=True,
        operation="douban_subject",
    )
    patrol_res = await patrol_scheduler.run_once()
    assert patrol_res["dispatched"] == 0
    assert patrol_res["skipped_cooling"] >= 1
    lanes = patrol_scheduler.status()["patrol_lane_stats"]
    assert lanes["airing"]["parked"] >= 1
    assert lanes["airing"]["blocked_reasons"]["source_cooling:douban"] >= 1
    assert lanes["recheck"]["skipped_cooling"] == 0
    assert lanes["oldest_targets"][0]["state"] == "blocked"
    assert (await patrol_scheduler.run_once())["skipped_cooling"] == 0


async def _async_empty_list() -> list[Any]:
    return []


def _raise_circuit_open(source: str) -> Any:
    from app.core.limiter import CircuitOpenError

    raise CircuitOpenError(source, 60, "test circuit open")


# ==================== P1-1：NeoDB UUID 24h 周期复用与 429 防突发爬坡 ====================


@pytest.mark.asyncio
async def test_p1_1_neodb_24h_reuse_and_429_recovery_ramp(v1216_env, monkeypatch: pytest.MonkeyPatch):
    now = utcnow()
    factory = get_session_factory()

    async with factory() as db:
        w = Work(
            media_type="tv",
            tmdb_id=916101,
            category_group="tv",
            title="NeoDB复用测试剧",
            work_status="returning",
            sync_status="ready",
            needs_recheck=False,
        )
        db.add(w)
        await db.flush()
        db.add(Season(work_id=w.id, season_number=1, total_episodes=10, season_broadcast_status="airing"))
        db.add(ExternalLink(work_id=w.id, season_number=-1, source="neodb", external_id="neo-uuid-916101"))
        old_fetched = now - timedelta(hours=2)
        db.add(
            SourceSnapshot(
                work_id=w.id,
                season_number=-1,
                source="neodb",
                external_id="neo-uuid-916101",
                fetched_at=old_fetched,
                normalized_data={"neodb_uuid": "neo-uuid-916101", "title": "NeoDB复用测试剧", "resource_kind": "tv", "external_ids": {"neodb": "neo-uuid-916101"}},
                raw_payload={"uuid": "neo-uuid-916101", "category": "tv", "title": "NeoDB复用测试剧", "_neodb_last_success_at": old_fetched.isoformat()},
            )
        )
        await db.commit()
        wid = int(w.id)

    neodb_calls = 0

    async def _fake_neo_uuid(self, uuid_str: str, **_kw):
        nonlocal neodb_calls
        neodb_calls += 1
        return {"uuid": uuid_str, "category": "tv", "title": "NeoDB复用测试剧", "external_resources": []}

    async def _fake_tmdb_detail(self, tid: int):
        return {
            "id": tid,
            "name": "NeoDB复用测试剧",
            "status": "Returning Series",
            "seasons": [{"id": 1001, "season_number": 1, "episode_count": 1, "air_date": "2026-11-01"}],
            "genres": [{"id": 18, "name": "剧情"}],
        }

    async def _fake_tmdb_season(self, tid: int, sn: int, **_kw):
        zh = {"id": 1001, "season_number": sn, "episodes": [{"id": 1, "episode_number": 1, "name": "E1", "air_date": "2026-11-01"}]}
        en = {"id": 1001, "season_number": sn, "episodes": [{"id": 1, "episode_number": 1, "name": "E1", "air_date": "2026-11-01"}]}
        return zh, en, {"status": "fetched", "sent_requests": 2, "zh_id_conflict": False, "en_id_conflict": False}

    monkeypatch.setattr(NeoDBClient, "fetch_by_uuid", _fake_neo_uuid)
    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _fake_tmdb_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season_with_meta", _fake_tmdb_season)
    monkeypatch.setattr(DoubanClient, "search_subject", lambda self, *_a, **_kw: _async_empty_list())

    # 1. 24h 内自动巡检：应 0 次请求 NeoDB，且 fetched_at 不虚续期
    reset_neodb_reduction_stats()
    await enrich_work_full("tv", 916101, target_scope={"mode": "full", "trigger": "patrol_airing", "plan_origin": "auto_patrol"})
    assert neodb_calls == 0
    assert get_neodb_reduction_stats()["uuid_snapshot_reused_saved"] == 1
    async with factory() as db:
        snap = await db.scalar(select(SourceSnapshot).where(SourceSnapshot.work_id == wid, SourceSnapshot.source == "neodb"))
        assert snap is not None and snap.fetched_at is not None
        snap_f = snap.fetched_at.replace(tzinfo=timezone.utc) if snap.fetched_at.tzinfo is None else snap.fetched_at
        assert abs((snap_f - old_fetched).total_seconds()) < 5.0

    # 2. 满 24h（25h 前）：必须自动重抓 NeoDB
    async with factory() as db:
        snap = await db.scalar(select(SourceSnapshot).where(SourceSnapshot.work_id == wid, SourceSnapshot.source == "neodb"))
        assert snap is not None
        expired_ts = now - timedelta(hours=25)
        snap.fetched_at = expired_ts
        snap.raw_payload = {**dict(snap.raw_payload or {}), "_neodb_last_success_at": expired_ts.isoformat()}
        await db.commit()
    await enrich_work_full("tv", 916101, target_scope={"mode": "full", "trigger": "patrol_airing", "plan_origin": "auto_patrol"})
    assert neodb_calls == 1

    # 3. 限流器 NeoDB 429 后 180 秒 0.5x 恢复爬坡校验
    mgr = SourceRateAndCircuitManager()
    mgr.update_policy("neodb", rate_per_sec=1.0, jitter_max_sec=0.0)
    ra_at = datetime.now(timezone.utc) + timedelta(seconds=60)
    mgr.record_failure(
        "neodb",
        "HTTP 429",
        status_code=429,
        operation="neodb_fetch_uuid",
        retry_after_at=ra_at,
        retry_after_source="header",
    )
    after_cd = ra_at.timestamp() + 10.0
    assert mgr.get_recovery_ramp_rate_multiplier("neodb", operation="neodb_fetch_uuid", now_epoch=after_cd) == 0.5
    assert mgr.get_recovery_ramp_rate_multiplier("neodb", operation="neodb_fetch_uuid", now_epoch=ra_at.timestamp() + 185.0) == 1.0


# ==================== P1-2：豆瓣双 404 持久化退避 + TMDB 未播空季分流 ====================


@pytest.mark.asyncio
async def test_p1_2_douban_double_404_persistent_backoff_and_tmdb_unbroadcast_split(
    v1216_env, monkeypatch: pytest.MonkeyPatch
):
    now = utcnow()
    factory = get_session_factory()

    async with factory() as db:
        w = Work(
            media_type="tv",
            tmdb_id=916201,
            category_group="tv",
            title="双404与未播季测试剧",
            release_year=2026,
            work_status="returning",
            sync_status="partial",
            needs_recheck=True,
        )
        db.add(w)
        await db.flush()
        db.add(ExternalLink(work_id=w.id, season_number=-1, source="douban", external_id="399916201"))
        # 遗留 S2 season_fetch_failed 缺口，应因未播空季自动分流销账
        db.add(
            WorkRecheckGap(
                work_id=w.id,
                source="tmdb",
                season_number=2,
                resource_kind="season",
                status=GAP_STATUS_OPEN,
                reason="season_fetch_failed",
                last_error="TMDB 季集表未达完整边界 (tmdb_unbroadcast_empty_season)",
            )
        )
        await db.commit()
        wid = int(w.id)

    frodo_calls = 0

    async def _fake_frodo_404(self, method, url, **_kw):
        nonlocal frodo_calls
        frodo_calls += 1
        raise SourceFetchError("douban", "HTTP 404", status_code=404, error_kind="not_found", request_sent=True)

    async def _fake_web_404(self, url, **_kw):
        raise SourceFetchError("douban", "HTTP 404", status_code=404, error_kind="not_found", request_sent=True)

    async def _fake_tmdb_detail(self, tid: int):
        return {
            "id": tid,
            "name": "双404与未播季测试剧",
            "first_air_date": "2026-01-01",
            "status": "Returning Series",
            "seasons": [
                {"id": 2001, "season_number": 1, "episode_count": 1, "air_date": "2026-01-01"},
                {"id": 2002, "season_number": 2, "episode_count": 0, "air_date": "2028-06-01"},
            ],
            "genres": [{"id": 18, "name": "剧情"}],
        }

    async def _fake_tmdb_season(self, tid: int, sn: int, **_kw):
        if sn == 1:
            zh = {"id": 2001, "season_number": 1, "episodes": [{"id": 11, "episode_number": 1, "name": "E1", "air_date": "2026-01-01"}]}
            en = {"id": 2001, "season_number": 1, "episodes": [{"id": 11, "episode_number": 1, "name": "E1", "air_date": "2026-01-01"}]}
            return zh, en, {"status": "fetched", "sent_requests": 2, "zh_id_conflict": False, "en_id_conflict": False}
        zh2 = {"id": 2002, "season_number": 2, "air_date": "2028-06-01", "episodes": []}
        en2 = {"id": 2002, "season_number": 2, "air_date": "2028-06-01", "episodes": []}
        return zh2, en2, {"status": "fetched", "sent_requests": 2, "zh_id_conflict": False, "en_id_conflict": False}

    monkeypatch.setattr(DoubanClient, "request_json_with_meta", _fake_frodo_404)
    monkeypatch.setattr(DoubanClient, "request_text", _fake_web_404)
    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _fake_tmdb_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season_with_meta", _fake_tmdb_season)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", lambda self, *_a, **_kw: _async_none())
    monkeypatch.setattr(NeoDBClient, "search_catalog", lambda self, *_a, **_kw: _async_empty_list())

    # 首轮：确认双 404 落库 WorkVerificationFact（24h 退避），且 S2 未播空季不进入 failed_seasons
    res1 = await enrich_work_full("tv", 916201, target_scope={"mode": "full", "trigger": "patrol_recheck", "plan_origin": "auto_patrol"})
    assert frodo_calls >= 2
    assert "tmdb" not in (res1.get("failed_seasons") or {})
    assert 2 in (res1.get("unbroadcast_empty_seasons") or [])

    async with factory() as db:
        vf_db = await db.scalar(
            select(WorkVerificationFact).where(
                WorkVerificationFact.work_id == wid,
                WorkVerificationFact.source == "douban",
                WorkVerificationFact.outcome == "double_404_backoff",
            )
        )
        assert vf_db is not None and vf_db.bound_external_id == "399916201"
        assert "double_404_hits=1" in (vf_db.detail or "")
        # 原绑定绝对不被解绑
        link_db = await db.scalar(select(ExternalLink).where(ExternalLink.work_id == wid, ExternalLink.source == "douban"))
        assert link_db is not None and link_db.external_id == "399916201"
        # S2 遗留 season_fetch_failed 缺口已分流关闭，写入 unbroadcast_season_pending
        g_s2 = await db.scalar(select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid, WorkRecheckGap.source == "tmdb", WorkRecheckGap.season_number == 2))
        assert g_s2 is not None and g_s2.status == GAP_STATUS_RESOLVED
        vf_s2 = await db.scalar(
            select(WorkVerificationFact).where(
                WorkVerificationFact.work_id == wid,
                WorkVerificationFact.source == "tmdb",
                WorkVerificationFact.season_number == 2,
                WorkVerificationFact.outcome == "unbroadcast_season_pending",
            )
        )
        assert vf_s2 is not None

    # 模拟容器重启：清空进程内存双 404 字典，且即使缺口 next_allowed_at 被重置/提前唤醒，
    # 仍必须在 Stage B4 命中数据库持久化 WorkVerificationFact(double_404_backoff)，零新增 Frodo 请求！
    invalidate_douban_double_404_backoff()
    async with factory() as db:
        g_db = await db.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == wid,
                WorkRecheckGap.source == "douban",
                WorkRecheckGap.resource_kind == "work_meta",
            )
        )
        if g_db is not None:
            g_db.next_allowed_at = None
        await db.commit()
    calls_before_restart = frodo_calls
    repeated = await enrich_work_full("tv", 916201, target_scope={"mode": "full", "trigger": "patrol_airing", "plan_origin": "auto_patrol"})
    assert repeated["targeted_plan"]["reservation_skips"] == [2]
    assert frodo_calls == calls_before_restart
    assert get_douban_reduction_stats()["subject_double_404_backoff_skipped"] >= 1

    # 人工强刷（force_all_seasons=True）或更换绑定 ID 必须立即穿透退避重查
    await enrich_work_full("tv", 916201, force_all_seasons=True)
    assert frodo_calls > calls_before_restart


async def _async_none() -> None:
    return None


# ==================== P1-3：空凭据 401 审计降噪 vs 无效 Token 告警保留 ====================


@pytest.mark.asyncio
async def test_p1_3_empty_credential_401_audit_noise_reduction(v1216_env, caplog: pytest.LogCaptureFixture):
    _UNAUTH_EMPTY_401_AGG.clear()
    with caplog.at_level(logging.INFO, logger="mediadb"):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            for _ in range(3):
                r_empty = await client.get("/api/admin/dashboard")
                assert r_empty.status_code == 401
            warn_after_empty = [rec for rec in caplog.records if rec.name == "mediadb" and rec.levelno >= logging.WARNING]
            assert len(warn_after_empty) == 0, f"无凭据 401 不得刷屏 WARNING: {warn_after_empty}"

            r_bad_tok = await client.get("/api/admin/dashboard", headers={"Authorization": "Bearer invalid-fake-token"})
            assert r_bad_tok.status_code == 401
            warn_after_bad = [rec for rec in caplog.records if rec.name == "mediadb" and rec.levelno >= logging.WARNING]
            assert len(warn_after_bad) == 1


# ==================== P1-4：全模式冲突日志识别与冷启动免全盘 stat 海报统计 ====================


def test_p1_4_conflict_log_variants_and_poster_incremental_reconcile(v1216_env):
    logs_dir: Path = v1216_env["logs_dir"]
    posters_dir: Path = v1216_env["posters_dir"]

    # 1. 全系列冲突副本文件名识别（RemoveLocalConflict / DownloadConflict / UploadConflict）
    sample_line = "2026-12-29 09:00:00.123+08:00 INFO    [worker:mediadb.ingest] Targeted ingest shadow sample: target=tv:100 would_skip_sources=[]\n"
    (logs_dir / "worker_DiskStation_Dec-29-0457-2026_RemoveLocalConflict.log").write_text(sample_line, encoding="utf-8")
    (logs_dir / "worker_DiskStation_Dec-29-0912-2026_DownloadConflict.log").write_text(
        sample_line.replace("09:00:00", "09:01:00"), encoding="utf-8"
    )
    (logs_dir / "worker_DiskStation_Dec-29-0920-2026_UploadConflict.log").write_text(
        sample_line.replace("09:00:00", "09:02:00"), encoding="utf-8"
    )
    audit = replay_log_directory_audit(logs_dir)
    assert audit["conflict_files_detected"] == 3
    assert audit["unique_worker_records_count"] == 3

    # 2. 持久化快照 <24h 时冷启动免全盘扫描，满 24h 后触发校准
    (posters_dir / "tv").mkdir(parents=True, exist_ok=True)
    (posters_dir / "tv" / "sample.jpg").write_bytes(b"\xff\xd8\xff" + b"0" * 128)
    reconcile_storage_stats()
    _STORAGE_STATS_CACHE.clear()
    assert needs_periodic_reconcile(max_age_seconds=86400) is False
    st = get_reconcile_status()
    assert st["last_reconciled_at"] is not None

    # 将持久化快照 last_reconciled_at 回拨至 25 小时前 -> 必须需要重新校准
    stats_file = v1216_env["data_dir"] / ".poster_storage_stats.json"
    raw_st = json.loads(stats_file.read_text(encoding="utf-8"))
    raw_st["last_reconciled_at"] = int(time.time()) - 90000
    raw_st["checked_at"] = int(time.time()) - 90000
    stats_file.write_text(json.dumps(raw_st), encoding="utf-8")
    _STORAGE_STATS_CACHE.clear()
    assert needs_periodic_reconcile(max_age_seconds=86400) is True

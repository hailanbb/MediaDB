from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import httpx
import pytest
from sqlalchemy import delete, func, select

from app.core.cache import MemoryTTLCache, cache
from app.core.cluster_state import read_cluster_health, upsert_service_heartbeat
from app.core.config import PROJECT_ROOT, Settings, get_settings
from app.core.queue import task_queue
from app.core.text_utils import TZ_CST, today_cst
from app.core.usage_buffer import usage_buffer
from app.db.init_db import (
    CURRENT_SCHEMA_VERSION,
    apply_non_destructive_schema_upgrade,
    init_database,
    set_setting_value,
)
from app.db.maintenance import (
    create_online_sqlite_backup,
    diff_sqlite_backup_vs_current,
    inspect_effective_config,
    verify_sqlite_backup_self,
)
from app.db.models import (
    ApiKey,
    Episode,
    IngestJob,
    IngestJobItem,
    SchemaMigration,
    Season,
    ServiceHeartbeat,
    SystemSetting,
    Work,
    WorkChangeLog,
    utcnow,
)
from app.db.session import close_engine, configure_database, get_session_factory
from app.main import app
from app.services import fusion as fusion_mod
from app.services import ingest as ingest_mod
from app.services import search as search_mod
from app.services.ingest_jobs import (
    _claim_items_tx,
    _settle_items_tx,
    create_and_enqueue_ingest_job,
    process_ingest_target,
    reconcile_orphaned_enriching_works,
    recover_pending_ingest_items,
)
from app.services.poster_storage import (
    _POSTER_VERSIONS,
    build_local_poster_url,
    generate_demo_card_bytes,
    get_storage_stats,
    invalidate_storage_stats_cache,
    save_poster_bytes,
)
from app.services.scheduler import PatrolScheduler

API_KEY = "md_dev_mediaflow_key_2026"
BACKEND_DIR = str((PROJECT_ROOT / "backend").resolve())


@pytest.fixture
async def review_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "review_test.db"
    data_dir = tmp_path / "data"
    backup_dir = tmp_path / "custom_backups"
    db_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"

    monkeypatch.setenv("MEDIADB_DATABASE_URL", db_url)
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_BACKUP_DIR", str(backup_dir))
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_MEILISEARCH_URL", "")
    get_settings.cache_clear()

    await task_queue.stop()
    task_queue.clear()
    await cache.clear()
    usage_buffer.clear()
    await close_engine()
    configure_database(db_url)
    await init_database()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client, tmp_path, db_file, db_url

    await task_queue.stop()
    task_queue.clear()
    await cache.clear()
    usage_buffer.clear()
    await close_engine()
    get_settings.cache_clear()


async def _login_admin(client: httpx.AsyncClient) -> dict[str, str]:
    r = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "mediadb-admin"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def _run_py_role_subprocess(code: str, env_extra: dict[str, str]) -> dict:
    env = dict(os.environ)
    env["PYTHONPATH"] = BACKEND_DIR
    env.update(env_extra)
    proc = subprocess.run(
        [sys.executable, "-c", code],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f"subprocess failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]
    return json.loads(lines[-1])


# ==================== R1：三角色独立进程持久化任务传递 & 孤儿对账 ====================

@pytest.mark.asyncio
async def test_r1_cross_process_three_roles_task_delivery_and_orphan_reconcile(review_env):
    client, tmp_path, db_file, db_url = review_env
    data_dir = str(tmp_path / "data")
    base_env = {
        "MEDIADB_DATABASE_URL": db_url,
        "MEDIADB_DATA_DIR": data_dir,
        "MEDIADB_REDIS_URL": "",
    }

    # 预先写入一部已到期需要巡检的作品 + 一部长期孤儿 enriching 作品 + TMDB Key
    factory = get_session_factory()
    async with factory() as s:
        await set_setting_value(
            s,
            "sources_config",
            {
                "sources": {
                    "tmdb": {"enabled": True, "api_key": "synthetic_tmdb_key"},
                    "douban": {"enabled": False},
                    "bangumi": {"enabled": False},
                    "neodb": {"enabled": False},
                }
            },
        )
        s.add(
            Work(
                media_type="tv",
                tmdb_id=710002,
                title="待巡检剧集",
                work_status="returning",
                sync_status="ready",
                next_check_at=utcnow() - timedelta(hours=2),
                is_demo=False,
            )
        )
        s.add(
            Work(
                media_type="movie",
                tmdb_id=710099,
                title="长期孤儿电影",
                work_status="ended",
                sync_status="enriching",
                next_check_at=None,
                last_synced_at=utcnow() - timedelta(hours=1),
                is_demo=False,
            )
        )
        await s.commit()
    await close_engine()

    # 1. 独立 API 进程：首次请求建档 + 批量导入，本地内存队列必须保持 0（绝不泄漏堆积）
    api_code = """
import asyncio, json
from app.core.queue import task_queue
from app.db.session import get_session_factory, close_engine
from app.services.ingest import fast_fetch_tmdb_skeleton
from app.services.ingest_jobs import create_and_enqueue_ingest_job
from app.sources.tmdb import TMDBClient

async def _fake_movie(self, tid):
    return {"id": tid, "title": f"合成电影{tid}", "original_title": f"Synth {tid}", "release_date": "2026-01-01", "status": "Released", "genres": [], "origin_country": ["US"], "original_language": "en"}
TMDBClient.fetch_movie_detail = _fake_movie

async def main():
    async with get_session_factory()() as s:
        w = await fast_fetch_tmdb_skeleton(s, "movie", 710001, enqueue_enrich=True)
        b = await create_and_enqueue_ingest_job(s, job_name="跨进程批量", source_format="text", items=[("movie", 710004)])
    qst = task_queue.status()
    await close_engine()
    print(json.dumps({"work_status": w.sync_status, "batch_job_id": b["job_id"], "api_fast_q": qst["fast_queue_size"], "api_bulk_q": qst["bulk_queue_size"], "api_queue_woken": b["queue_woken"]}))
asyncio.run(main())
"""
    api_out = _run_py_role_subprocess(api_code, {**base_env, "MEDIADB_APP_ROLE": "api"})
    assert api_out["work_status"] == "enriching"
    assert api_out["api_fast_q"] == 0 and api_out["api_bulk_q"] == 0 and api_out["api_queue_woken"] == 0

    # 2. 独立 scheduler 进程：巡检到期作品 + 热门榜单同步，本地队列必须保持 0
    sched_code = """
import asyncio, json
from app.core.queue import task_queue
from app.db.session import close_engine
from app.services.ingest import sync_trending_auto
from app.services.scheduler import PatrolScheduler
from app.sources.tmdb import TMDBClient

async def _fake_tr_tv(self, page=1):
    return [{"id": 710003}]
async def _fake_tr_mv(self, page=1):
    return []
TMDBClient.fetch_trending_tv = _fake_tr_tv
TMDBClient.fetch_trending_movies = _fake_tr_mv

async def main():
    sched = PatrolScheduler()
    r1 = await sched.run_once(include_trending=False, include_emby=False)
    r2 = await sync_trending_auto()
    qst = task_queue.status()
    await close_engine()
    print(json.dumps({"dispatched": r1["dispatched"], "trending_persisted": r2["persisted_count"], "sched_fast_q": qst["fast_queue_size"], "sched_bulk_q": qst["bulk_queue_size"]}))
asyncio.run(main())
"""
    sched_out = _run_py_role_subprocess(sched_code, {**base_env, "MEDIADB_APP_ROLE": "scheduler"})
    assert sched_out["dispatched"] == 1
    assert sched_out["trending_persisted"] == 1
    assert sched_out["sched_fast_q"] == 0 and sched_out["sched_bulk_q"] == 0

    # 3. 此时 API 与 scheduler 进程均已退出（模拟生产者立即重启），独立 worker 冷启动轮询同一库消费全部 4 项任务
    worker_code = """
import asyncio, json
from sqlalchemy import select
from app.core.queue import task_queue
from app.db.models import IngestJobItem, Work
from app.db.session import get_session_factory, close_engine
from app.services import ingest as ingest_mod
from app.services.ingest_jobs import recover_pending_ingest_items
from app.services.scheduler import patrol_scheduler

seen = []
async def _mock_enrich(media_type, tmdb_id, **kwargs):
    seen.append(f"{media_type}:{tmdb_id}")
    async with get_session_factory()() as s:
        w = await s.scalar(select(Work).where(Work.media_type == media_type, Work.tmdb_id == tmdb_id))
        if w is None:
            w = Work(media_type=media_type, tmdb_id=tmdb_id, title=f"已补齐{tmdb_id}", sync_status="ready", is_demo=False)
            s.add(w)
        else:
            w.sync_status = "ready"
        await s.commit()
    return {"tmdb_id": tmdb_id, "media_type": media_type, "fetched_sources": ["tmdb"], "errors": {}, "failed_seasons": {}, "enrichment_complete": True, "sync_status": "ready", "data_version": 2}

ingest_mod.enrich_work_full = _mock_enrich

async def main():
    patrol_scheduler.register_queue_handlers()
    await task_queue.start(fast_workers=2, bulk_workers=2)
    rec = await recover_pending_ingest_items(reclaim_other_owners=False, wake_queue=True, batch_limit=32)
    for _ in range(80):
        async with get_session_factory()() as s:
            rem = len((await s.scalars(select(IngestJobItem.id).where(IngestJobItem.status.in_(("pending", "claimed"))))).all())
        if rem == 0:
            break
        await asyncio.sleep(0.05)
    await task_queue.stop()
    async with get_session_factory()() as s:
        items = list((await s.scalars(select(IngestJobItem))).all())
        statuses = {f"{it.media_type}:{it.tmdb_id}": it.status for it in items}
    await close_engine()
    print(json.dumps({"pending_found": rec["pending_targets"], "enqueued": rec["enqueued"], "seen": sorted(seen), "statuses": statuses}))
asyncio.run(main())
"""
    worker_out = _run_py_role_subprocess(worker_code, {**base_env, "MEDIADB_APP_ROLE": "worker"})
    assert worker_out["pending_found"] == 4
    assert worker_out["enqueued"] == 4
    assert worker_out["seen"] == ["movie:710001", "movie:710004", "tv:710002", "tv:710003"]
    assert all(v == "succeeded" for v in worker_out["statuses"].values())

    # 4. 确认系统自动补齐任务不污染管理后台默认用户导入列表 + 只读孤儿对账与去重补投
    configure_database(db_url)
    headers = await _login_admin(client)
    user_jobs = (await client.get("/api/admin/imports/jobs", headers=headers)).json()
    assert len(user_jobs) == 1 and user_jobs[0]["job_kind"] == "user_batch"
    all_jobs = (await client.get("/api/admin/imports/jobs?include_system=true", headers=headers)).json()
    assert len(all_jobs) >= 4

    async with get_session_factory()() as s:
        ro = await reconcile_orphaned_enriching_works(s, min_age_seconds=60, enqueue=False)
        assert ro["orphan_count"] == 1 and ro["orphans"][0]["tmdb_id"] == 710099 and ro["applied"] is False
        applied = await reconcile_orphaned_enriching_works(s, min_age_seconds=60, enqueue=True)
        assert applied["applied"] is True and applied["persisted_count"] == 1
        ro_again = await reconcile_orphaned_enriching_works(s, min_age_seconds=60, enqueue=False)
        assert ro_again["orphan_count"] == 0


# ==================== R2：过期租约四种时序保护 & 双独立进程并发抢锁 ====================

@pytest.mark.asyncio
async def test_r2_expired_lease_four_orders_and_dual_process_race(review_env, monkeypatch: pytest.MonkeyPatch):
    _client, tmp_path, _db_file, db_url = review_env
    factory = get_session_factory()

    # 准备一部作品用于验证 A 过期后不会改写作品或提升 data_version
    async with factory() as s:
        s.add(Work(media_type="tv", tmdb_id=720001, title="原作品名", data_version=5, sync_status="ready", is_demo=False))
        await s.commit()

    # 场景 1 & 4：A 领取 -> 租约过期（含尚未回收 & 已回收）+ 同目标新作业到达 -> A 迟到结算必须影响 0 项
    async with factory() as s:
        j1 = await create_and_enqueue_ingest_job(s, job_name="J1", source_format="text", items=[("tv", 720001)], wake_queue=False)
    claimed_a = await _claim_items_tx("tv", 720001, lease_owner="worker-A", lease_seconds=60)
    assert len(claimed_a) == 1 and claimed_a[0]["lease_generation"] == 1
    item_a_id = claimed_a[0]["id"]

    # 强制 A 租约过期（尚未回收前）
    async with factory() as s:
        it = await s.get(IngestJobItem, item_a_id)
        assert it is not None
        it.lease_expires_at = utcnow() - timedelta(seconds=5)
        await s.commit()

    # 1a. 过期未回收前 A 试图直接结算 -> 必须返回 settled_count=0, lease_lost=True
    res_1a = await _settle_items_tx(
        [item_a_id],
        media_type="tv",
        tmdb_id=720001,
        lease_owner="worker-A",
        lease_generations={item_a_id: 1},
        claimed_at=claimed_a[0]["claimed_at"],
        outcome="succeeded",
    )
    assert res_1a["settled_count"] == 0 and res_1a["lease_lost"] is True

    # 1b. 恢复回收成 pending，同时同目标新作业 C 到达 -> A 试图结算必须影响 0 项，J1 与 C 均保持 pending！
    rec = await recover_pending_ingest_items(reclaim_other_owners=False, wake_queue=False)
    assert rec["reclaimed_leases"] == 1
    async with factory() as s:
        j_new = await create_and_enqueue_ingest_job(s, job_name="J-New", source_format="text", items=[("tv", 720001)], wake_queue=False)
    res_1b = await _settle_items_tx(
        [item_a_id],
        media_type="tv",
        tmdb_id=720001,
        lease_owner="worker-A",
        lease_generations={item_a_id: 1},
        claimed_at=claimed_a[0]["claimed_at"],
        outcome="succeeded",
    )
    assert res_1b["settled_count"] == 0 and res_1b["lease_lost"] is True
    async with factory() as s:
        it1 = await s.get(IngestJobItem, item_a_id)
        it_new = await s.scalar(select(IngestJobItem).where(IngestJobItem.job_id == j_new["job_id"]))
        assert it1 is not None and it1.status == "pending" and it1.attempt_count == 1
        assert it_new is not None and it_new.status == "pending" and it_new.attempt_count == 0

    # 场景 2：B 重领（代次升为 2）-> A 迟到结算影响 0 项，B 的租约和状态完好
    claimed_b = await _claim_items_tx("tv", 720001, lease_owner="worker-B", lease_seconds=60)
    assert len(claimed_b) == 2
    assert any(c["id"] == item_a_id and c["lease_generation"] == 2 for c in claimed_b)
    res_2 = await _settle_items_tx(
        [item_a_id],
        media_type="tv",
        tmdb_id=720001,
        lease_owner="worker-A",
        lease_generations={item_a_id: 1},
        outcome="succeeded",
    )
    assert res_2["settled_count"] == 0 and res_2["lease_lost"] is True

    # 场景 3：B 结算完成 -> A 再次迟到结算影响 0 项
    res_b_ok = await _settle_items_tx(
        [c["id"] for c in claimed_b],
        media_type="tv",
        tmdb_id=720001,
        lease_owner="worker-B",
        lease_generations={c["id"]: c["lease_generation"] for c in claimed_b},
        claimed_at=claimed_b[0]["claimed_at"],
        outcome="succeeded",
    )
    assert res_b_ok["settled_count"] == 2 and res_b_ok["lease_lost"] is False
    res_3 = await _settle_items_tx(
        [item_a_id],
        media_type="tv",
        tmdb_id=720001,
        lease_owner="worker-A",
        lease_generations={item_a_id: 1},
        outcome="failed",
        error_message="late failure",
    )
    assert res_3["settled_count"] == 0 and res_3["lease_lost"] is True

    # 验证 process_ingest_target 中 lease_guard 阻断过期 worker 改写作品与 data_version
    async with factory() as s:
        await create_and_enqueue_ingest_job(s, job_name="J-Guard", source_format="text", items=[("tv", 720001)], wake_queue=False)

    async def _slow_enrich_that_expires_lease(media_type, tmdb_id, lease_guard=None, **kwargs):
        async with factory() as s:
            rows = list((await s.scalars(select(IngestJobItem).where(IngestJobItem.tmdb_id == tmdb_id, IngestJobItem.status == "claimed"))).all())
            for r in rows:
                r.lease_expires_at = utcnow() - timedelta(seconds=10)
            await s.commit()
        async with factory() as s:
            w = await s.scalar(select(Work).where(Work.media_type == media_type, Work.tmdb_id == tmdb_id))
            assert w is not None
            w.title = "过期A试图篡改的标题"
            w.data_version = 999
            if lease_guard is not None and not await lease_guard(s):
                from app.services.ingest_jobs import LeaseLostError

                await s.rollback()
                raise LeaseLostError("lease expired before commit")
            await s.commit()
        return {"enrichment_complete": True}

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _slow_enrich_that_expires_lease)
    proc_res = await process_ingest_target("tv", 720001, lease_owner="worker-stale-A", lease_seconds=60)
    assert proc_res["ok"] is False and proc_res.get("lease_lost") is True and proc_res["settled_count"] == 0
    async with factory() as s:
        w_after = await s.scalar(select(Work).where(Work.media_type == "tv", Work.tmdb_id == 720001))
        assert w_after is not None and w_after.title == "原作品名" and w_after.data_version == 5

    # 双独立进程并发抢同一项：只有一个进程拿到租约并执行外部抓取
    async with factory() as s:
        await create_and_enqueue_ingest_job(s, job_name="J-Race", source_format="text", items=[("tv", 720099)], wake_queue=False)
    await close_engine()

    barrier_file = tmp_path / "race_go.flag"
    race_code = f"""
import asyncio, json, pathlib, time
from app.services import ingest as ingest_mod
from app.services.ingest_jobs import process_ingest_target
from app.db.session import close_engine

fetched = 0
async def _mock_fetch(media_type, tmdb_id, **kwargs):
    global fetched
    fetched += 1
    await asyncio.sleep(0.25)
    return {{"tmdb_id": tmdb_id, "media_type": media_type, "fetched_sources": ["tmdb"], "errors": {{}}, "failed_seasons": {{}}, "enrichment_complete": True}}

ingest_mod.enrich_work_full = _mock_fetch

async def main():
    flag = pathlib.Path(r"{barrier_file}")
    while not flag.exists():
        time.sleep(0.01)
    res = await process_ingest_target("tv", 720099)
    await close_engine()
    print(json.dumps({{"fetched": fetched, "skipped": bool(res.get("skipped")), "settled": int(res.get("settled_count", 0))}}))
asyncio.run(main())
"""
    env_race = {
        **os.environ,
        "PYTHONPATH": BACKEND_DIR,
        "MEDIADB_DATABASE_URL": db_url,
        "MEDIADB_DATA_DIR": str(tmp_path / "data"),
        "MEDIADB_APP_ROLE": "worker",
    }
    p1 = subprocess.Popen([sys.executable, "-c", race_code], env=env_race, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    p2 = subprocess.Popen([sys.executable, "-c", race_code], env=env_race, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    await asyncio.sleep(0.35)
    barrier_file.write_text("go", encoding="utf-8")
    out1, err1 = p1.communicate(timeout=30)
    out2, err2 = p2.communicate(timeout=30)
    assert p1.returncode == 0, err1
    assert p2.returncode == 0, err2
    r1 = json.loads([ln for ln in out1.splitlines() if ln.strip()][-1])
    r2 = json.loads([ln for ln in out2.splitlines() if ln.strip()][-1])
    assert r1["fetched"] + r2["fetched"] == 1
    assert r1["settled"] + r2["settled"] == 1
    assert (r1["skipped"] ^ r2["skipped"]) is True


# ==================== R3：人工改期与精确时间戳联动 + 锁保护 + 解锁恢复 ====================

@pytest.mark.asyncio
async def test_r3_manual_air_date_schedule_unity_and_lock_protection(review_env, monkeypatch: pytest.MonkeyPatch):
    client, _tmp, _db, _url = review_env
    headers = await _login_admin(client)
    fixed_today = date(2026, 12, 20)
    fixed_now = datetime(2026, 12, 20, 15, 0, 0, tzinfo=TZ_CST)
    monkeypatch.setattr(fusion_mod, "today_cst", lambda: fixed_today)
    monkeypatch.setattr(fusion_mod, "now_cst", lambda: fixed_now)

    factory = get_session_factory()
    orig_ts = datetime(2026, 12, 13, 20, 30, 0, tzinfo=TZ_CST)
    async with factory() as s:
        w = Work(media_type="tv", tmdb_id=730001, title="播期测试剧", work_status="returning", sync_status="ready", is_demo=False)
        s.add(w)
        await s.flush()
        sea = Season(
            work_id=w.id,
            season_number=1,
            season_name="第1季",
            total_episodes=1,
            regular_episode_count=1,
            aired_regular_count=1,
            dated_regular_count=1,
            season_broadcast_status="finished",
            season_air_date=date(2026, 12, 13),
        )
        s.add(sea)
        s.add(
            Episode(
                work_id=w.id,
                season_number=1,
                episode_number=1,
                episode_title="第一集",
                episode_air_date=date(2026, 12, 13),
                episode_air_timestamp=orig_ts,
                episode_air_time_precision="exact",
                is_regular=True,
                episode_type="standard",
            )
        )
        await s.commit()
        wid = int(w.id)

    # 1. 人工延后至未来 12-27（默认不保留时分）-> 旧时间戳清除、已播=0、不得完结、变更流/摘要/详情一致
    p1 = await client.patch(
        f"/api/admin/works/{wid}/episodes/1/1",
        headers=headers,
        json={"updates": {"episode_air_date": "2026-12-27"}, "lock_updated_fields": True},
    )
    assert p1.status_code == 200, p1.text
    b1 = p1.json()
    assert b1["episode"]["episode_air_date"] == "2026-12-27"
    assert b1["episode"]["episode_air_timestamp"] is None
    assert b1["episode"]["episode_air_time_precision"] == "date"
    assert b1["season"]["aired_regular_count"] == 0
    assert b1["season"]["season_broadcast_status"] != "finished"
    assert b1["next_check_at"] is not None

    # 一致性核对：作品详情、单季详情、批量摘要、变更流
    w_det = (await client.get(f"/api/v1/works/tv/730001?include=seasons,episodes&api_key={API_KEY}")).json()
    s_det = (await client.get(f"/api/v1/works/tv/730001/seasons/1?api_key={API_KEY}")).json()
    b_sum = (await client.post(f"/api/v1/works/batch-summary?api_key={API_KEY}", json={"media_type": "tv", "tmdb_ids": [730001]})).json()
    chgs = (await client.get(f"/api/v1/changes?since_seq=0&api_key={API_KEY}")).json()
    assert w_det["seasons"][0]["aired_regular_count"] == 0 and w_det["seasons"][0]["season_broadcast_status"] != "finished"
    assert s_det["aired_regular_count"] == 0 and s_det["episodes"][0]["episode_air_timestamp"] is None
    assert b_sum["items"]["730001"]["seasons"][0]["aired_regular_count"] == 0
    assert any(it["tmdb_id"] == 730001 and it["data_version"] == b1["data_version"] for it in chgs["changes"])

    # 2. 锁定状态下上游重抓（含作品级 + 季级旧 12-13 20:30 时间戳）-> 日期锁阻止旧时间写回
    async with factory() as s:
        w = await s.get(Work, wid)
        assert w is not None
        await fusion_mod.upsert_source_snapshot(
            s,
            w.id,
            "tmdb",
            {
                "title": "播期测试剧",
                "work_status": "returning",
                "first_air_date": "2026-12-13",
                "seasons": [{"season_number": 1, "season_name": "第1季", "episode_count": 1}],
            },
            {},
            season_number=-1,
            external_id="730001",
        )
        await fusion_mod.upsert_source_snapshot(
            s,
            w.id,
            "tmdb",
            {
                "episodes": [
                    {
                        "episode_number": 1,
                        "episode_title": "第一集",
                        "episode_air_date": "2026-12-13",
                        "episode_air_timestamp": orig_ts.isoformat(),
                        "is_regular": True,
                        "episode_type": "standard",
                    }
                ]
            },
            {},
            season_number=1,
            external_id="730001",
        )
        await fusion_mod.fuse_work_from_snapshots(s, w)
        await s.commit()
        ep_locked = await s.scalar(select(Episode).where(Episode.work_id == wid, Episode.season_number == 1, Episode.episode_number == 1))
        sea_locked = await s.scalar(select(Season).where(Season.work_id == wid, Season.season_number == 1))
        assert ep_locked is not None and ep_locked.episode_air_date == date(2026, 12, 27)
        assert ep_locked.episode_air_timestamp is None
        assert sea_locked is not None and sea_locked.aired_regular_count == 0 and sea_locked.season_broadcast_status != "finished"

    # 3. 显式设置精确时间 + 跨日保留时分（preserve_time_of_day=True）+ 提前至过去（12-12 -> finished）
    p_exact = await client.patch(
        f"/api/admin/works/{wid}/episodes/1/1",
        headers=headers,
        json={"updates": {"episode_air_timestamp": "2026-12-27T21:15:00+08:00"}, "lock_updated_fields": True},
    )
    assert p_exact.status_code == 200 and p_exact.json()["episode"]["episode_air_time_precision"] == "exact"

    p_preserve = await client.patch(
        f"/api/admin/works/{wid}/episodes/1/1",
        headers=headers,
        json={"updates": {"episode_air_date": "2026-12-12"}, "lock_updated_fields": True, "preserve_time_of_day": True},
    )
    assert p_preserve.status_code == 200
    assert p_preserve.json()["episode"]["episode_air_timestamp"].startswith("2026-12-12T21:15:00+08:00")
    assert p_preserve.json()["season"]["aired_regular_count"] == 1
    assert p_preserve.json()["season"]["season_broadcast_status"] == "finished"

    # 4. 清空播出日期 -> 同步清空时间戳且已播归 0
    p_clear = await client.patch(
        f"/api/admin/works/{wid}/episodes/1/1",
        headers=headers,
        json={"updates": {"episode_air_date": ""}, "lock_updated_fields": True},
    )
    assert p_clear.status_code == 200
    assert p_clear.json()["episode"]["episode_air_date"] is None
    assert p_clear.json()["episode"]["episode_air_timestamp"] is None
    assert p_clear.json()["episode"]["episode_air_time_precision"] == "none"
    assert p_clear.json()["season"]["aired_regular_count"] == 0

    # 5. 解锁 episode_air_date 后重抓 -> 完整恢复上游日期与精确时间
    p_unlock = await client.patch(
        f"/api/admin/works/{wid}/episodes/1/1",
        headers=headers,
        json={"updates": {}, "lock_updated_fields": False, "unlock_fields": ["episode_air_date"]},
    )
    assert p_unlock.status_code == 200
    async with factory() as s:
        w = await s.get(Work, wid)
        assert w is not None
        await fusion_mod.fuse_work_from_snapshots(s, w)
        await s.commit()
        ep_restored = await s.scalar(select(Episode).where(Episode.work_id == wid, Episode.season_number == 1, Episode.episode_number == 1))
        assert ep_restored is not None and ep_restored.episode_air_date == date(2026, 12, 13)
        assert ep_restored.episode_air_timestamp is not None
        assert ep_restored.episode_air_time_precision == "exact"


# ==================== R4：PostgreSQL DDL 布尔/整数分离、candidate 只读与构建清单身份 ====================

@pytest.mark.asyncio
async def test_r4_pg_ddl_boolean_vs_int_and_candidate_readonly(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # 1. 捕获 PostgreSQL 方言下生成的全部 ALTER TABLE DDL，验证整数列绝不用 DEFAULT FALSE
    executed_sqls: list[str] = []

    class _FakeScalarRes:
        def __init__(self, val=0):
            self._val = val

        def scalar(self):
            return self._val

        def fetchone(self):
            return None

        def fetchall(self):
            return []

    class _FakePGConn:
        async def run_sync(self, fn):
            return None

        async def execute(self, stmt, params=None):
            sql = str(stmt)
            executed_sqls.append(sql)
            # 验证日期参数全部是 datetime 对象而非 ISO 字符串（兼容 asyncpg）
            if params and "ts" in params:
                assert isinstance(params["ts"], datetime) and params["ts"].tzinfo is not None
            if "to_regclass" in sql:
                return _FakeScalarRes("schema_migrations")
            return _FakeScalarRes(0)

    await apply_non_destructive_schema_upgrade(_FakePGConn(), is_sqlite=False)
    int_alters = [s for s in executed_sqls if "INTEGER NOT NULL" in s]
    bool_alters = [s for s in executed_sqls if "BOOLEAN NOT NULL" in s]
    assert int_alters and all("DEFAULT 0" in s and "DEFAULT FALSE" not in s for s in int_alters), int_alters
    assert bool_alters and all("DEFAULT FALSE" in s for s in bool_alters), bool_alters

    # 2. candidate 角色严格只读初始化（不写默认账号或配置）
    db_file = tmp_path / "cand_test.db"
    db_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"
    monkeypatch.setenv("MEDIADB_DATABASE_URL", db_url)
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(tmp_path / "data"))
    get_settings.cache_clear()
    await close_engine()
    configure_database(db_url)
    # 先只执行 schema 迁移但不写默认种子
    from app.db.session import get_engine
    async with get_engine().begin() as conn:
        await apply_non_destructive_schema_upgrade(conn, is_sqlite=True)

    monkeypatch.setenv("MEDIADB_APP_ROLE", "candidate")
    get_settings.cache_clear()
    cand_res = await init_database(read_only_check=True)
    assert cand_res["read_only_check"] is True
    assert cand_res["seeded"] == [] and cand_res["schema_actions"] == []
    await close_engine()

    # 3. 槽位身份 > 只读 build-manifest.json > 共享 .env
    manifest_file = tmp_path / "build-manifest.json"
    manifest_file.write_text(json.dumps({"release_tag": "v1.2.0-manifest", "build_commit": "abc123manifest"}), encoding="utf-8")
    s_manifest = Settings(release_tag="v1.2.0-old-env", build_commit="oldenv", build_manifest_path=str(manifest_file))
    assert s_manifest.effective_build_identity()["release_tag"] == "v1.2.0-manifest"
    s_slot = Settings(
        release_tag="v1.2.0-old-env",
        slot_name="green",
        slot_release_tag="v1.2.0-slot-green",
        slot_build_commit="slotgreen999",
        build_manifest_path=str(manifest_file),
    )
    assert s_slot.effective_build_identity()["release_tag"] == "v1.2.0-slot-green"
    assert s_slot.effective_build_identity()["slot"] == "green"


# ==================== R6：备份自检 vs 历史回滚差异（100 vs 103）与 CLI 非零退出码 ====================

@pytest.mark.asyncio
async def test_r6_backup_self_check_vs_rollback_diff_and_cli_exit_codes(review_env):
    _client, tmp_path, db_file, db_url = review_env
    factory = get_session_factory()

    # 写入 10 部初始作品模拟历史快照（评审 100 vs 103 等价场景）
    async with factory() as s:
        for i in range(1, 11):
            w = Work(media_type="movie", tmdb_id=760000 + i, title=f"历史作品{i}", data_version=1, is_demo=False)
            s.add(w)
            await s.flush()
            await fusion_mod.record_work_change(s, w, "ingest", "init")
        await s.commit()

    bkp_file = tmp_path / "custom_backups" / "hist_backup.db"
    bkp_res = create_online_sqlite_backup(source_db_path=db_file, backup_path=bkp_file, note="history-point")
    assert bkp_res["ok"] is True and bkp_res["counts"]["works"] == 10

    # 备份后线上新增 3 部作品（10 -> 13）
    async with factory() as s:
        for i in range(11, 14):
            w = Work(media_type="movie", tmdb_id=760000 + i, title=f"后续新增{i}", data_version=2, is_demo=False)
            s.add(w)
            await s.flush()
            await fusion_mod.record_work_change(s, w, "ingest", "after-backup")
        await s.commit()

    # 1. 历史备份自检（verify-backup）：即使线上已新增 3 部，仍应返回 ok=True 且 CLI 退出码=0
    self_ok = verify_sqlite_backup_self(bkp_file)
    assert self_ok["ok"] is True and self_ok["counts"]["works"] == 10 and self_ok["sha256_ok"] is True

    env_cli = {
        **os.environ,
        "PYTHONPATH": BACKEND_DIR,
        "MEDIADB_DATABASE_URL": db_url,
        "MEDIADB_DATA_DIR": str(tmp_path / "data"),
        "MEDIADB_BACKUP_DIR": str(tmp_path / "custom_backups"),
    }
    p_self = subprocess.run(
        [sys.executable, "-m", "app.db.maintenance", "verify-backup", str(bkp_file)],
        env=env_cli,
        capture_output=True,
        text=True,
    )
    assert p_self.returncode == 0 and json.loads(p_self.stdout)["ok"] is True

    # 2. 回滚差异（diff-backup）：ok=True 且明确提示差异 +3 部及游标回退
    diff_res = diff_sqlite_backup_vs_current(bkp_file, source_db_path=db_file)
    assert diff_res["ok"] is True and diff_res["backup_valid"] is True and diff_res["schema_compatible"] is True
    assert diff_res["delta"]["works"] == 3
    assert diff_res["delta"]["backup_works"] == 10 and diff_res["delta"]["current_works"] == 13
    assert diff_res["mediaflow_full_resync_required"] is True

    # 3. verify-restore 面对 10 vs 13 差异时 CLI 必须返回非零退出码（不再误报 0）
    p_ver = subprocess.run(
        [sys.executable, "-m", "app.db.maintenance", "verify-restore", str(bkp_file)],
        env=env_cli,
        capture_output=True,
        text=True,
    )
    assert p_ver.returncode != 0 and json.loads(p_ver.stdout)["ok"] is False

    # 4. 篡改备份文件字节 -> verify-backup 必须失败且返回非零退出码
    corrupt_file = tmp_path / "custom_backups" / "corrupt_backup.db"
    corrupt_file.write_bytes(bkp_file.read_bytes()[:-16] + b"CORRUPTED_BYTES!")
    Path(str(corrupt_file) + ".manifest.json").write_text(
        Path(str(bkp_file) + ".manifest.json").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    p_corrupt = subprocess.run(
        [sys.executable, "-m", "app.db.maintenance", "verify-backup", str(corrupt_file)],
        env=env_cli,
        capture_output=True,
        text=True,
    )
    assert p_corrupt.returncode != 0 and json.loads(p_corrupt.stdout)["ok"] is False


# ==================== P1：密钥脱敏、预览防漂移、/readyz 503、集群心跳、海报/缓存持久化、Meilisearch 异步确认 ====================

@pytest.mark.asyncio
async def test_p1_api_key_masking_import_preview_drift_and_split_consistency(review_env, monkeypatch: pytest.MonkeyPatch):
    client, tmp_path, _db_file, _db_url = review_env
    headers = await _login_admin(client)
    factory = get_session_factory()

    # 1. API Key 列表脱敏（绝不返回明文 key_value），创建时一次性返回明文
    cr = await client.post("/api/admin/api-keys", headers=headers, json={"name": "SynthClient", "scopes": ["v1"]})
    assert cr.status_code == 200
    created_plain = cr.json()["key_value"]
    assert created_plain.startswith("md_live_") and cr.json()["one_time_plaintext"] is True

    lst = (await client.get("/api/admin/api-keys", headers=headers)).json()
    assert len(lst) >= 2
    for row in lst:
        assert "key_value" not in row
        assert "****" in row["key_masked"]
        assert created_plain not in json.dumps(row)

    # 2. 导入预览与提交防类型漂移（129 预览为 tv，改 movie 带旧摘要提交 -> 409）
    prev_tv = await client.post(
        "/api/admin/imports/preview",
        headers=headers,
        files={"file": ("ids.txt", b"129\n", "text/plain")},
        data={"default_media_type": "tv"},
    )
    assert prev_tv.status_code == 200
    pv = prev_tv.json()
    assert pv["tv_count"] == 1 and pv["preview_digest"]

    drift = await client.post(
        "/api/admin/imports/upload",
        headers=headers,
        files={"file": ("ids.txt", b"129\n", "text/plain")},
        data={
            "default_media_type": "movie",
            "expected_preview_digest": pv["preview_digest"],
            "expected_media_type": pv["default_media_type"],
            "expected_parser_version": pv["parser_version"],
        },
    )
    assert drift.status_code == 409

    # 重新按 movie 预览后携带一致摘要提交 -> 200
    prev_mv = (
        await client.post(
            "/api/admin/imports/preview",
            headers=headers,
            files={"file": ("ids.txt", b"129\n", "text/plain")},
            data={"default_media_type": "movie"},
        )
    ).json()
    ok_up = await client.post(
        "/api/admin/imports/upload",
        headers=headers,
        files={"file": ("ids.txt", b"129\n", "text/plain")},
        data={
            "default_media_type": "movie",
            "expected_preview_digest": prev_mv["preview_digest"],
            "expected_media_type": prev_mv["default_media_type"],
            "expected_parser_version": prev_mv["parser_version"],
        },
    )
    assert ok_up.status_code == 200 and ok_up.json()["movie_count"] == 1

    # 3. /readyz 移除迁移标记后必须返回 503（修复原 200 误报）
    assert (await client.get("/readyz")).status_code == 200
    async with factory() as s:
        await s.execute(delete(SchemaMigration))
        await s.commit()
    r_503 = await client.get("/readyz")
    assert r_503.status_code == 503
    assert r_503.json()["checks"]["database"]["schema_ok"] is False
    # 恢复迁移标记
    async with factory() as s:
        s.add(SchemaMigration(version=CURRENT_SCHEMA_VERSION, description="restore", applied_at=utcnow()))
        await s.commit()
    assert (await client.get("/readyz")).status_code == 200

    # 4. 集群心跳与停滞检测（/cluster-health）
    async with factory() as s:
        s.add(
            ServiceHeartbeat(
                service_key="worker",
                role="worker",
                instance_id="worker-dead",
                status="ok",
                updated_at=utcnow() - timedelta(minutes=5),
            )
        )
        await s.commit()
    ch_stale = (await client.get("/cluster-health")).json()
    assert ch_stale["worker_alive"] is False and ch_stale["worker_stalled"] is True and ch_stale["status"] == "degraded"

    await upsert_service_heartbeat(service_key="worker", role="worker", status="ok", mark_success=True)
    ch_ok = (await client.get("/cluster-health")).json()
    assert ch_ok["worker_alive"] is True and ch_ok["worker_stalled"] is False

    # 5. 跨进程共享缓存 epoch 失效 + 海报持久化 ?v= 与持久化统计零 os.walk
    c_api = MemoryTTLCache()
    c_worker = MemoryTTLCache()
    await c_api.set("work:tv:888", {"v": 1}, ttl_seconds=120)
    assert await c_api.get("work:tv:888") == {"v": 1}
    await c_worker.delete_prefix("work:tv:888")  # 另一实例更新后 bump 共享 .cache_epoch
    assert await c_api.get("work:tv:888") is None

    img1 = generate_demo_card_bytes((10, 20, 30), (40, 50, 60))
    img2 = generate_demo_card_bytes((90, 20, 30), (40, 120, 60))
    rel1, _ = save_poster_bytes("movie", 780001, img1)
    _POSTER_VERSIONS.clear()  # 模拟进程重启后清空内存字典
    url1 = build_local_poster_url("http://x", rel1)
    assert url1 is not None and "?v=" in url1
    rel2, _ = save_poster_bytes("movie", 780001, img2)
    _POSTER_VERSIONS.clear()
    url2 = build_local_poster_url("http://x", rel2)
    assert url2 is not None and url2 != url1
    invalidate_storage_stats_cache()
    # 持久化统计文件 .poster_storage_stats.json 已落盘，冷读不再触发 os.walk
    def _ban_walk(*_a, **_kw):
        raise AssertionError("从持久化快照读取统计时不应触发 os.walk")
    monkeypatch.setattr(os, "walk", _ban_walk)
    st_persisted = get_storage_stats()
    assert st_persisted["work_posters_count"] >= 1

    # 6. Meilisearch 异步 taskUid 确认：pending 不推游标 -> failed 不推游标 -> succeeded 推进游标
    monkeypatch.setenv("MEDIADB_MEILISEARCH_URL", "http://meili.test:7700")
    get_settings.cache_clear()
    async with factory() as s:
        w = Work(media_type="movie", tmdb_id=780009, title="索引测试片", is_demo=False)
        s.add(w)
        await s.flush()
        await fusion_mod.record_work_change(s, w, "ingest", "index-test")
        await s.commit()

    task_state = {"status": "processing"}

    class _MeiliResp:
        def __init__(self, payload):
            self._p = payload
            self.content = json.dumps(payload).encode("utf-8")

        def raise_for_status(self):
            return None

        def json(self):
            return self._p

    class _MeiliClient:
        def __init__(self, *a, **kw):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def post(self, url, headers=None, json=None):
            return _MeiliResp({"taskUid": 501})

        async def get(self, url, headers=None):
            return _MeiliResp({"uid": 501, "status": task_state["status"], "error": {"message": "disk full"} if task_state["status"] == "failed" else None})

    monkeypatch.setattr(search_mod.httpx, "AsyncClient", _MeiliClient)
    async with factory() as s:
        r_pend = await search_mod.sync_meilisearch_from_changelog(s, confirm_poll_attempts=1)
        assert r_pend["status"] == "pending" and r_pend["confirmed_seq"] == 0 and r_pend["pending_tasks"] == [501]
        task_state["status"] = "failed"
        r_fail = await search_mod.sync_meilisearch_from_changelog(s, confirm_poll_attempts=1)
        assert r_fail["status"] == "failed" and r_fail["confirmed_seq"] == 0
        task_state["status"] = "succeeded"
        r_ok = await search_mod.sync_meilisearch_from_changelog(s, confirm_poll_attempts=1)
        assert r_ok["status"] == "succeeded" and r_ok["confirmed_seq"] > 0

    # 7. 调度器锁服务异常时 fail-closed 跳过巡检（绝不盲目执行脑裂）
    monkeypatch.setenv("MEDIADB_REDIS_URL", "redis://127.0.0.1:1/0")
    get_settings.cache_clear()
    sched = PatrolScheduler()
    res_lock_err = await sched.run_once()
    assert res_lock_err["skipped"] is True and res_lock_err["reason"] == "leader_lock_error"
    assert sched.status()["last_error"] != ""

    # 8. inspect-config 代理认证段脱敏校验
    monkeypatch.setenv("MEDIADB_GLOBAL_PROXY", "http://user1:secretpass@proxy.local:7890")
    get_settings.cache_clear()
    eff = await inspect_effective_config()
    assert "secretpass" not in json.dumps(eff)
    assert "***:***@proxy.local:7890" in eff["items"]["MEDIADB_GLOBAL_PROXY"]["env"]


# ==================== R5 / H6 编排、网关脱敏与运维脚本关键修复核验 ====================

def test_r5_r6_infra_and_mediadb_sh_review_fixes():
    compose = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    sh_text = (PROJECT_ROOT / "mediadb.sh").read_text(encoding="utf-8")
    readme = (PROJECT_ROOT / "README.md").read_text(encoding="utf-8")
    pyproject = (PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8")

    # R4: pyproject 声明 build-system 与 packages.find
    assert "[build-system]" in pyproject and 'where = ["backend"]' in pyproject
    # 直连部署只有主应用发布端口，候选仅在容器内预热。
    prod = (PROJECT_ROOT / "docker-compose.prod.yml").read_text(encoding="utf-8")
    assert "nginx" not in (compose + prod).lower()
    assert "nginx" not in "\n".join(line for line in sh_text.splitlines() if "compose_cmd" in line)
    assert "${MEDIADB_PORT:-5217}:8000" in compose.split("  app-blue:", 1)[1].split("  app-green:", 1)[0]
    assert "ports:" not in compose.split("  app-green:", 1)[1]
    assert "--no-proxy-headers" in compose and "--no-access-log" in compose
    assert "MEDIADB_BLUE_RELEASE_TAG" in compose and "MEDIADB_GREEN_RELEASE_TAG" in compose
    assert "MEDIADB_POSTER_DIR:-/mnt/nasvideo/MediaDB/posters}:/app/posters" in compose
    assert "MEDIADB_LOG_DIR:-/mnt/nasvideo/MediaDB/logs}:/app/logs" in compose
    assert "MEDIADB_BACKUP_DIR:-/mnt/nasvideo/MediaDB/backups}:/app/backups" in compose
    # R6 & 菜单修复：移除 your-org 伪默认、消除 /app/data/backups 硬编码、接入 verify-backup / diff-backup / cluster-health
    assert "https://github.com/your-org/mediadb.git" not in sh_text
    assert "/app/data/backups" not in sh_text
    assert "verify-backup" in sh_text and "diff-backup" in sh_text and "pg-backup" in sh_text
    assert "/cluster-health" in sh_text and "mask_proxy_val" in sh_text and "partial_stop" in sh_text
    # README 修正 500 部与生产入口
    assert "千剧批量速查" not in readme and "500" in readme and "mediadb.sh" in readme


@pytest.mark.asyncio
async def test_admin_poster_urls_are_same_origin_relative_while_v1_uses_public_base(review_env):
    """回归：当 public_base_url 为内网 IP（如 192.168.x.x:5217）时，管理台返回相对 /posters/... 永不裂图，v1 保留绝对地址"""
    from app.db.init_db import build_default_runtime_config, get_setting_value, set_setting_value
    from app.db.models import Work
    from app.services.poster_storage import generate_demo_card_bytes, save_poster_bytes

    async with get_session_factory()() as db:
        rt = dict(await get_setting_value(db, "runtime_config") or build_default_runtime_config())
        rt["public_base_url"] = "http://192.168.66.184:5217"
        await set_setting_value(db, "runtime_config", rt)

        rel, _ = save_poster_bytes("tv", 9066184, generate_demo_card_bytes((15, 23, 42), (30, 64, 175)))
        w = Work(
            media_type="tv",
            tmdb_id=9066184,
            category_group="tv",
            sub_category="国产剧",
            title="相对路径海报回归剧",
            poster_local_path=rel,
            sync_status="ready",
        )
        db.add(w)
        await db.commit()
        wid = int(w.id)

    client, _, _, _ = review_env
    headers = await _login_admin(client)
    r_list = await client.get("/api/admin/works", params={"q": "相对路径海报回归剧"}, headers=headers)
    assert r_list.status_code == 200
    item = next(x for x in r_list.json()["items"] if x["id"] == wid)
    assert item["poster_url"].startswith("/posters/")
    assert "192.168.66.184" not in item["poster_url"]

    r_det = await client.get(f"/api/admin/works/{wid}", headers=headers)
    assert r_det.status_code == 200
    det_url = r_det.json()["poster_url"]
    assert det_url.startswith("/posters/") and "192.168.66.184" not in det_url

    # 直接按管理台返回的相对路径请求图片可正常 200
    r_img = await client.get(det_url)
    assert r_img.status_code == 200 and len(r_img.content) > 64

    # 下游 MediaFlow v1 接口继续返回完整绝对 URL（含 public_base_url）
    r_v1 = await client.get(
        "/api/v1/works/tv/9066184",
        params={"api_key": get_settings().default_api_key},
    )
    assert r_v1.status_code == 200
    assert r_v1.json()["poster_url"].startswith("http://192.168.66.184:5217/posters/")


@pytest.mark.asyncio
async def test_cross_process_dashboard_telemetry_and_emby_queue_dedup(review_env, monkeypatch: pytest.MonkeyPatch):
    """
    回归：
    1. 拆分部署下独立 worker 心跳上报的四大源请求/失败/熔断/错误与队列状态可在 /api/admin/dashboard 正常聚合展示，且跨进程重置熔断信号生效；
    2. Emby 差量扫描自动排除已在持久化队列（pending/claimed）的作品，杜绝定时任务重复创建数万条重叠批次；
    3. 已产生的跨任务重复排队项可通过 /api/admin/imports/jobs/deduplicate 一键安全去重归档。
    """
    from app.core.cluster_state import apply_pending_circuit_resets, increment_source_daily_usage, upsert_service_heartbeat
    from app.core.limiter import rate_circuit_manager
    from app.services import emby_sync as emby_mod
    from app.services.ingest_jobs import create_and_enqueue_ingest_job

    client, _, _, _ = review_env
    headers = await _login_admin(client)

    # 1. 模拟独立 worker 容器（不同 instance_id）上报请求、失败、最近错误与熔断态
    await increment_source_daily_usage("tmdb", 1580)
    await increment_source_daily_usage("douban", 210)
    await upsert_service_heartbeat(
        service_key="worker",
        role="worker",
        instance_id="worker-999999",
        status="ok",
        queue_backlog=120,
        in_flight_count=4,
        meta={
            "queue_status": {
                "running": True,
                "worker_count": 5,
                "fast_queue_size": 0,
                "bulk_queue_size": 32,
                "in_flight_count": 4,
                "stats": {"completed": 380, "failed": 7},
            },
            "sources_health": {
                "tmdb": {
                    "status": "closed",
                    "consecutive_failures": 0,
                    "total_requests": 1580,
                    "total_failures": 3,
                    "cooldown_triggers": 0,
                    "retry_after_seconds": 0,
                    "last_error": "",
                },
                "douban": {
                    "status": "open",
                    "consecutive_failures": 2,
                    "total_requests": 210,
                    "total_failures": 12,
                    "cooldown_triggers": 1,
                    "retry_after_seconds": 750,
                    "last_error": "触发豆瓣风控拦截 (418)",
                },
            },
        },
        mark_success=True,
    )

    r_dash = await client.get("/api/admin/dashboard", headers=headers)
    assert r_dash.status_code == 200
    d_body = r_dash.json()
    assert d_body["sources_health"]["tmdb"]["total_requests"] >= 1580
    assert d_body["sources_health"]["tmdb"]["total_failures"] >= 3
    assert d_body["sources_health"]["douban"]["status"] == "open"
    assert d_body["sources_health"]["douban"]["retry_after_seconds"] == 750
    assert "418" in d_body["sources_health"]["douban"]["last_error"]

    # 触发跨进程重置熔断：管理端立即显示恢复，独立进程轮询后消费重置信号
    rate_circuit_manager.record_failure("douban", "local trip", immediate_trip=True)
    r_rst = await client.post("/api/admin/sources/douban/reset-circuit", headers=headers)
    assert r_rst.status_code == 200
    assert r_rst.json()["status"]["status"] == "closed"
    applied_map: dict[str, float] = {}
    reset_list = await apply_pending_circuit_resets(applied_map)
    assert "douban" in reset_list

    # 2. 创建第一个 Emby 批次（3 部 pending），随后再次扫描同样 3 部 Emby 存量应识别为 already_queued_count=3, new_count=0
    async with get_session_factory()() as db:
        j1 = await create_and_enqueue_ingest_job(
            db,
            job_name="Emby 定时差量同步 #1",
            source_format="emby_auto",
            items=[("tv", 710001), ("tv", 710002), ("movie", 710003)],
            wake_queue=False,
        )
        # 模拟旧版遗留的重复任务 #2（包含 2 部重叠 + 1 部新剧）与 #3（全部重叠）
        j2 = await create_and_enqueue_ingest_job(
            db,
            job_name="Emby 定时差量同步 #2",
            source_format="emby_auto",
            items=[("tv", 710001), ("tv", 710002), ("tv", 710004)],
            wake_queue=False,
        )
        j3 = await create_and_enqueue_ingest_job(
            db,
            job_name="Emby 定时差量同步 #3",
            source_format="emby_auto",
            items=[("tv", 710001), ("tv", 710002)],
            wake_queue=False,
        )

    async def _fake_fetch_libs(self):
        return [{"id": "lib1", "name": "剧集", "collection_type": "tvshows", "locations": [], "recommended": True}]

    async def _fake_fetch_items(self, parent_ids=None, page_size=500):
        return [
            {"Id": "e1", "Type": "Series", "Name": "S1", "ProviderIds": {"Tmdb": "710001"}},
            {"Id": "e2", "Type": "Series", "Name": "S2", "ProviderIds": {"Tmdb": "710002"}},
            {"Id": "e3", "Type": "Movie", "Name": "M3", "ProviderIds": {"Tmdb": "710003"}},
            {"Id": "e4", "Type": "Series", "Name": "S4", "ProviderIds": {"Tmdb": "710004"}},
        ]

    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_libraries", _fake_fetch_libs)
    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_top_level_items", _fake_fetch_items)

    async with get_session_factory()() as db:
        scan = await emby_mod.scan_emby_inventory_delta(
            db,
            emby_cfg={"base_url": "http://127.0.0.1:8096", "api_key": "fake"},
        )
    assert scan["already_queued_count"] == 4
    assert scan["new_count"] == 0

    # 3. 执行跨任务重复排队清理：#2 移除 2 条重叠保留 1 条，#3 全部重叠直接归档为 completed
    r_dedup = await client.post("/api/admin/imports/jobs/deduplicate", headers=headers)
    assert r_dedup.status_code == 200
    assert r_dedup.json()["removed_pending_items"] == 4

    r_j1 = (await client.get(f"/api/admin/imports/jobs/{j1['job_id']}", headers=headers)).json()
    r_j2 = (await client.get(f"/api/admin/imports/jobs/{j2['job_id']}", headers=headers)).json()
    r_j3 = (await client.get(f"/api/admin/imports/jobs/{j3['job_id']}", headers=headers)).json()
    assert r_j1["pending_count"] == 3
    assert r_j2["pending_count"] == 1 and r_j2["duplicate_count"] == 2
    assert r_j3["pending_count"] == 0 and r_j3["status"] == "completed"

    # 4. 取消 #2 剩余排队项
    r_cancel = await client.post(f"/api/admin/imports/jobs/{j2['job_id']}/cancel", headers=headers)
    assert r_cancel.status_code == 200
    assert r_cancel.json()["cancelled_pending_items"] == 1 and r_cancel.json()["status"] == "completed"


@pytest.mark.asyncio
async def test_weekly_log_archiver_redaction_nas_poster_dir_and_adjudication_progress(
    review_env,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """
    回归：
    1. 按周脱敏日志归档自动落盘到 YYYY-Www/<role>.log 与 warnings-errors-<role>.jsonl，敏感凭据（api_key/Bearer/PG密码/代理账密）全部脱敏，且自动清理过期周目录；
    2. MEDIADB_POSTER_DIR 与 MEDIADB_LOG_DIR 可独立指向 NAS 共享路径，与本机 MEDIADB_DATA_DIR 解耦；
    3. /api/admin/dashboard 返回全自动裁决与周期自愈实时进度（adjudication_healing）及本周日志归档标识。
    """
    from datetime import timedelta
    import logging

    from app.core.config import Settings
    from app.core.log_archiver import (
        WeeklyRoleFileHandler,
        current_cst_week_key,
        list_weekly_log_archives,
        prune_expired_week_dirs,
        write_weekly_diagnostic_summary,
    )
    from app.db.models import Season, Work, utcnow

    # 1. 验证 MEDIADB_POSTER_DIR / MEDIADB_LOG_DIR 独立路径解析
    nas_posters = tmp_path / "nas_mount" / "posters"
    nas_logs = tmp_path / "nas_mount" / "logs"
    local_data = tmp_path / "local_ssd_data"
    s_nas = Settings(
        data_dir=str(local_data),
        poster_dir=str(nas_posters),
        log_dir=str(nas_logs),
        log_retention_weeks=4,
    )
    s_nas.ensure_dirs()
    assert s_nas.posters_dir == nas_posters.resolve()
    assert s_nas.logs_dir == nas_logs.resolve()
    assert s_nas.resolved_data_dir == local_data.resolve()

    # 2. 验证按周日志写入、敏感字段全脱敏、JSONL 告警流与过期周目录清理
    old_week_dir = nas_logs / "2025-W01"
    old_week_dir.mkdir(parents=True, exist_ok=True)
    (old_week_dir / "worker.log").write_text("legacy week log\n", encoding="utf-8")

    test_logger = logging.getLogger("mediadb.test_weekly_nas")
    test_logger.setLevel(logging.INFO)
    handler = WeeklyRoleFileHandler(logs_root=nas_logs, role_label="worker", retention_weeks=4)
    test_logger.addHandler(handler)
    try:
        test_logger.info("Worker connected db=postgresql+asyncpg://mediadb:SuperSecretPg99@postgres:5432/mediadb")
        test_logger.warning(
            "Upstream failed url=https://api.themoviedb.org/3/tv/1?api_key=TMDB_SECRET_12345 "
            "Authorization: Bearer JWT_SECRET_TOKEN_999 proxy=http://nasuser:NasPass888@192.168.66.1:7890"
        )
    finally:
        test_logger.removeHandler(handler)
        handler.close()

    assert not old_week_dir.exists(), "超过保留周数的历史目录应自动清理"
    wk = current_cst_week_key()
    wk_dir = nas_logs / wk
    log_text = (wk_dir / "worker.log").read_text(encoding="utf-8")
    jsonl_text = (wk_dir / "warnings-errors-worker.jsonl").read_text(encoding="utf-8")
    for secret_str in ("SuperSecretPg99", "TMDB_SECRET_12345", "JWT_SECRET_TOKEN_999", "NasPass888"):
        assert secret_str not in log_text
        assert secret_str not in jsonl_text
    assert "***REDACTED***" in log_text and "***REDACTED***" in jsonl_text

    diag_path = write_weekly_diagnostic_summary(
        {"sample_note": "api_key=SHOULD_HIDE_777", "works": 1411},
        logs_root=nas_logs,
    )
    assert diag_path is not None and diag_path.exists()
    assert "SHOULD_HIDE_777" not in diag_path.read_text(encoding="utf-8")

    listing = list_weekly_log_archives(nas_logs)
    assert listing["current_week"] == wk
    assert any(w["week"] == wk for w in listing["weeks"])
    assert prune_expired_week_dirs(nas_logs, 4) == []

    # 3. 验证 /api/admin/dashboard 中的 adjudication_healing 与 /api/admin/logs/weekly
    client, _, _, _ = review_env
    headers = await _login_admin(client)
    now_utc = utcnow()
    async with get_session_factory()() as db:
        w_heal = Work(
            media_type="tv",
            tmdb_id=9088123,
            category_group="tv",
            sub_category="国产剧",
            title="周期自愈进度验证剧",
            needs_recheck=True,
            next_check_at=now_utc - timedelta(minutes=10),
            sync_status="partial",
        )
        db.add(w_heal)
        await db.flush()
        db.add_all(
            [
                Season(work_id=w_heal.id, season_number=1, total_episodes=24, adjudication_source="tmdb_douban_consensus"),
                Season(work_id=w_heal.id, season_number=2, total_episodes=12, adjudication_source="mediaflow_pt_verified"),
                Season(work_id=w_heal.id, season_number=3, total_episodes=16, adjudication_source="auto_priority_recheck"),
            ]
        )
        await db.commit()

    r_dash = await client.get("/api/admin/dashboard", headers=headers)
    assert r_dash.status_code == 200
    ah = r_dash.json()["adjudication_healing"]
    assert ah["dual_consensus_seasons"] >= 1
    assert ah["pt_verified_seasons"] >= 1
    assert ah["pending_recheck_seasons"] >= 1
    assert ah["recheck_works_total"] >= 1
    assert ah["due_recheck_works"] >= 1
    assert r_dash.json()["weekly_logs"]["current_week"] == wk

    r_logs = await client.get("/api/admin/logs/weekly", headers=headers)
    assert r_logs.status_code == 200
    assert r_logs.json()["current_week"] == wk

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import select

from app.core.cache import cache
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import current_cst_week_key
from app.core.progress import patrol_trend
from app.core.queue import task_queue
from app.core.usage_buffer import usage_buffer
from app.db.init_db import build_default_runtime_config, build_default_sources_config, init_database, set_setting_value
from app.db.models import IngestJobItem, SourceSnapshot, Work, WorkRecheckGap, utcnow
from app.db.session import close_engine, get_session_factory
from app.services.ingest_jobs import enqueue_system_enrich_in_tx, merge_claimed_scopes, process_ingest_target
from app.services.scheduler import PatrolScheduler


@pytest_asyncio.fixture()
async def v1210_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = tmp_path / "data"
    posters_dir = tmp_path / "posters"
    logs_dir = tmp_path / "logs"
    db_file = data_dir / "v1210.db"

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

    await init_database()

    async with get_session_factory()() as db:
        sc = build_default_sources_config()
        sc["sources"]["tmdb"]["api_key"] = "tmdb-v1210-test-key"
        sc["sources"]["tmdb"]["enabled"] = True
        sc["sources"]["douban"]["enabled"] = True
        sc["sources"]["neodb"]["enabled"] = True
        sc["sources"]["bangumi"]["enabled"] = False
        await set_setting_value(db, "sources_config", sc)
        rt = build_default_runtime_config()
        rt["scheduler"]["targeted_ingest_mode"] = "observe"
        rt["scheduler"]["patrol_batch_limit"] = 20
        await set_setting_value(db, "runtime_config", rt)
        await db.commit()

    yield tmp_path

    await task_queue.stop()
    await cache.clear()
    await close_engine()
    get_settings.cache_clear()


@pytest.mark.asyncio
async def test_v1210_airing_patrol_does_not_regress_ready_work_during_douban_cooldown(v1210_env, monkeypatch: pytest.MonkeyPatch):
    """复现 2026-12-23 线上故障：已完成剧集在豆瓣熔断期间执行在播追更，不得打回 needs_recheck=True 且 TMDB 播期仍正常更新"""
    from app.sources.douban import DoubanClient
    from app.sources.neodb import NeoDBClient
    from app.sources.tmdb import TMDBClient

    calls = {"tmdb": 0, "douban": 0, "neodb": 0}

    async def fake_tmdb_tv(self, tid: int):
        calls["tmdb"] += 1
        return {
            "id": tid,
            "name": "测试连载剧",
            "original_name": "Test Airing Show",
            "first_air_date": "2026-11-01",
            "status": "Returning Series",
            "genres": [{"id": 18, "name": "剧情"}],
            "origin_country": ["US"],
            "seasons": [{"season_number": 1, "episode_count": 10, "air_date": "2026-11-01"}],
            "external_ids": {"imdb_id": "tt9912101"},
        }

    async def fake_tmdb_season(self, tid: int, snum: int, **kwargs):
        zh = {
            "season_number": snum,
            "name": "第 1 季",
            "air_date": "2026-11-01",
            "episodes": [
                {"episode_number": i, "name": f"第{i}集", "air_date": f"2026-11-{i:02d}"}
                for i in range(1, 11)
            ],
        }
        return zh, None

    async def fake_neodb_fetch(self, *args, **kwargs):
        calls["neodb"] += 1
        return None

    async def fake_douban_search(self, *args, **kwargs):
        calls["douban"] += 1
        raise AssertionError("豆瓣熔断期间，已完成剧集的在播追更不应发起豆瓣请求")

    async def fake_douban_fetch(self, *args, **kwargs):
        calls["douban"] += 1
        raise AssertionError("豆瓣熔断期间，已完成剧集的在播追更不应发起豆瓣请求")

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", fake_tmdb_tv)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season", fake_tmdb_season)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", fake_neodb_fetch)
    monkeypatch.setattr(NeoDBClient, "search_catalog", fake_neodb_fetch)
    monkeypatch.setattr(DoubanClient, "search_subject", fake_douban_search)
    monkeypatch.setattr(DoubanClient, "fetch_subject", fake_douban_fetch)

    factory = get_session_factory()
    async with factory() as db:
        w = Work(
            media_type="tv",
            tmdb_id=912101,
            title="测试连载剧",
            category_group="tv",
            work_status="returning",
            sync_status="ready",
            needs_recheck=False,
            community_rating=8.4,
            multi_ratings={"douban": {"value": 8.4, "count": 1200}},
            next_check_at=utcnow() - timedelta(minutes=10),
        )
        db.add(w)
        await db.flush()
        db.add(
            SourceSnapshot(
                work_id=w.id,
                source="douban",
                season_number=-1,
                external_id="36000001",
                normalized_data={"title": "测试连载剧", "rating": {"value": 8.4, "count": 1200}, "total_episodes": 10},
                raw_payload={"id": "36000001"},
            )
        )
        db.add(
            SourceSnapshot(
                work_id=w.id,
                source="douban",
                season_number=1,
                external_id="36000001",
                normalized_data={"total_episodes": 10},
                raw_payload={"id": "36000001"},
            )
        )
        await enqueue_system_enrich_in_tx(
            db,
            items=[("tv", 912101)],
            source_origin="scheduler_patrol",
            priority="high",
            item_scopes={("tv", 912101): {"mode": "full", "trigger": "patrol_airing"}},
        )
        await db.commit()

    # 触发豆瓣 15 分钟熔断
    rate_circuit_manager.record_failure("douban", "403 豆瓣风控", immediate_trip=True, status_code=403, is_risk_block=True)

    res = await process_ingest_target("tv", 912101)
    assert res["ok"] is True
    assert calls["tmdb"] == 1, "在播追更仍应正常刷新 TMDB 播期"
    assert calls["douban"] == 0, "豆瓣熔断期间已完成剧集在播追更必须跳过豆瓣"

    async with factory() as db:
        w_after = await db.scalar(select(Work).where(Work.media_type == "tv", Work.tmdb_id == 912101))
        gaps_after = list((await db.scalars(select(WorkRecheckGap).where(WorkRecheckGap.work_id == w_after.id))).all())
    assert w_after is not None
    assert len(gaps_after) == 0, f"不应新增缺口: {[(g.source, g.resource_kind, g.reason) for g in gaps_after]}"
    assert w_after.needs_recheck is False, "已完成剧集不得因豆瓣熔断被打回待复核"
    assert w_after.sync_status == "ready"
    douban_r = (w_after.multi_ratings or {}).get("douban")
    douban_val = douban_r.get("value") if isinstance(douban_r, dict) else douban_r
    assert douban_val == 8.4, "已有豆瓣快照评分必须保留"


@pytest.mark.asyncio
async def test_v1210_queued_patrol_recheck_and_freshness_short_circuit_during_douban_cooldown(v1210_env, monkeypatch: pytest.MonkeyPatch):
    """验证豆瓣熔断后，已排队的纯豆瓣复核任务与常规保鲜任务零外网请求短路延后，且调度器停止新派发保鲜任务"""
    from app.sources.douban import DoubanClient
    from app.sources.neodb import NeoDBClient
    from app.sources.tmdb import TMDBClient

    http_calls = {"tmdb": 0, "neodb": 0, "douban": 0}

    async def fail_tmdb(self, *args, **kwargs):
        http_calls["tmdb"] += 1
        raise AssertionError("冷却空跑短路期间不应调用 TMDB")

    async def fail_neodb(self, *args, **kwargs):
        http_calls["neodb"] += 1
        raise AssertionError("冷却空跑短路期间不应调用 NeoDB")

    async def fail_douban(self, *args, **kwargs):
        http_calls["douban"] += 1
        raise AssertionError("冷却空跑短路期间不应调用豆瓣")

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", fail_tmdb)
    monkeypatch.setattr(TMDBClient, "fetch_movie_detail", fail_tmdb)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", fail_neodb)
    monkeypatch.setattr(NeoDBClient, "search_catalog", fail_neodb)
    monkeypatch.setattr(DoubanClient, "search_subject", fail_douban)
    monkeypatch.setattr(DoubanClient, "fetch_subject", fail_douban)

    factory = get_session_factory()
    now = utcnow()
    async with factory() as db:
        # 1) 已排队的纯豆瓣缺口复核作品（observe 模式下默认 mode=full, trigger=patrol_recheck）
        w_rec = Work(
            media_type="movie",
            tmdb_id=912102,
            title="纯豆瓣复核片",
            category_group="movie",
            work_status="released",
            sync_status="partial",
            needs_recheck=True,
            next_check_at=now - timedelta(hours=1),
        )
        # 2) 已排队的常规保鲜作品（已完成）
        w_fresh_q = Work(
            media_type="movie",
            tmdb_id=912103,
            title="已排队保鲜片",
            category_group="movie",
            work_status="released",
            sync_status="ready",
            needs_recheck=False,
            next_check_at=now - timedelta(hours=1),
        )
        # 3) 未排队的到期常规保鲜作品（测调度器在豆瓣冷却时暂停派发 freshness）
        w_fresh_due = Work(
            media_type="movie",
            tmdb_id=912104,
            title="待调度保鲜片",
            category_group="movie",
            work_status="released",
            sync_status="ready",
            needs_recheck=False,
            next_check_at=now - timedelta(hours=2),
        )
        db.add_all([w_rec, w_fresh_q, w_fresh_due])
        await db.flush()
        db.add(
            WorkRecheckGap(
                work_id=w_rec.id,
                source="douban",
                resource_kind="work_meta",
                season_number=-1,
                status="open",
                attempt_count=2,
            )
        )
        await enqueue_system_enrich_in_tx(
            db,
            items=[("movie", 912102)],
            source_origin="scheduler_patrol",
            priority="high",
            item_scopes={("movie", 912102): {"mode": "full", "trigger": "patrol_recheck"}},
        )
        await enqueue_system_enrich_in_tx(
            db,
            items=[("movie", 912103)],
            source_origin="scheduler_patrol",
            priority="bulk",
            item_scopes={("movie", 912103): {"mode": "full", "trigger": "patrol_freshness"}},
        )
        await db.commit()

    # 触发豆瓣熔断
    rate_circuit_manager.record_failure("douban", "403 冷却", immediate_trip=True, status_code=403, is_risk_block=True)

    # 执行已排队的 patrol_recheck 与 patrol_freshness：零外网请求、直接延后排期
    res_rec = await process_ingest_target("movie", 912102)
    assert res_rec["ok"] is True and res_rec["partial"] is True
    assert res_rec["error_category"] == "source_cooling_deferred"

    res_fresh = await process_ingest_target("movie", 912103)
    assert res_fresh["ok"] is True and res_fresh["error_category"] == "source_cooling_deferred"

    assert http_calls == {"tmdb": 0, "neodb": 0, "douban": 0}

    async with factory() as db:
        w_rec_after = await db.scalar(select(Work).where(Work.tmdb_id == 912102))
        gap_after = await db.scalar(select(WorkRecheckGap).where(WorkRecheckGap.work_id == w_rec_after.id))
        w_fresh_after = await db.scalar(select(Work).where(Work.tmdb_id == 912103))
    assert w_rec_after.next_check_at.replace(tzinfo=timezone.utc) > now
    assert gap_after.attempt_count == 2, "冷却短路延后不应虚增缺口尝试次数"
    assert w_fresh_after.needs_recheck is False and w_fresh_after.sync_status == "ready"

    # 调度器在豆瓣冷却期不得派发低价值 freshness_due_rows (912104)
    sched = PatrolScheduler()
    sched_res = await sched.run_once(include_trending=False, include_emby=False)
    assert sched_res["dispatched"] == 0
    async with factory() as db:
        fresh_items = list((await db.scalars(select(IngestJobItem).where(IngestJobItem.tmdb_id == 912104))).all())
    assert len(fresh_items) == 0


def test_v1210_merge_claimed_scopes_trigger_and_stalled_trend_windows(tmp_path: Path):
    """验证 merge_claimed_scopes 保留巡检触发源（混入用户导入即清空），且 patrol_trend 滞涨时保留 3h/6h/12h 实际变化"""
    assert merge_claimed_scopes([{"mode": "full", "trigger": "patrol_airing"}]) == {
        "mode": "full",
        "trigger": "patrol_airing",
    }
    assert merge_claimed_scopes(
        [{"mode": "full", "trigger": "patrol_airing"}, {"mode": "full"}]
    ) == {"mode": "full"}

    # 复现 2026-12-23 17:40 现场曲线：12h/6h 整体下降，唯独近 3h 倒涨 +100 部
    now = datetime(2026, 12, 23, 17, 40, 0, tzinfo=timezone.utc)
    for idx in range(144, 0, -1):
        stamp = now - timedelta(minutes=idx * 5)
        # 12h 前 4082 -> 6h 前 3516 -> 3h 前 3343 -> 当前 3443
        if idx > 72:
            tot = 3516 + round((idx - 72) * (4082 - 3516) / 72)
        elif idx > 36:
            tot = 3343 + round((idx - 36) * (3516 - 3343) / 36)
        else:
            tot = 3443 - round(idx * 100 / 36)
        p = tmp_path / current_cst_week_key(stamp) / "weekly-patrol-history.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a", encoding="utf-8") as fp:
            fp.write(
                json.dumps(
                    {
                        "ts_cst": stamp.isoformat(),
                        "recheck_works_total": tot,
                        "due_recheck_works": 180 if idx == 72 else 100,
                        "pending_recheck_seasons": 150,
                    }
                )
                + "\n"
            )

    trend = patrol_trend(
        tmp_path,
        now,
        {"recheck_works_total": 3443, "due_recheck_works": 44, "pending_recheck_seasons": 206},
    )
    assert trend["status"] == "stalled"
    by_h = {w["hours"]: w for w in trend["windows"]}
    assert sorted(by_h.keys()) == [3, 6, 12], "即使 3h 滞涨也应保留 3h/6h/12h 实际变化供看板说明原因"
    assert by_h[3]["net_removed"] == -100
    assert by_h[6]["net_removed"] == 73
    assert by_h[6]["due_change"] == -136
    assert all("projected_hours" not in w for w in trend["windows"]), "stalled 状态不得输出误导性估算小时数"

from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
import io
import os
from pathlib import Path
import time
import zipfile

import httpx
from PIL import Image
import pytest
from sqlalchemy import event, select

from app.core.cache import cache
from app.core.config import get_settings
from app.core.limiter import SourceRateAndCircuitManager, rate_circuit_manager
from app.core.queue import TaskPriority, task_queue
from app.core.text_utils import TZ_CST, parse_datetime_cst, to_cst_datetime, today_cst
from app.core.usage_buffer import usage_buffer
from app.db.init_db import init_database, set_setting_value
from app.db.models import (
    ApiKey,
    Episode,
    ExternalLink,
    IngestJob,
    Season,
    SystemSetting,
    Work,
    WorkChangeLog,
    utcnow,
)
from app.db.session import close_engine, configure_database, get_engine, get_session_factory
from app.main import app
from app.services import emby_sync as emby_mod
from app.services import ingest as ingest_mod
from app.services import search as search_mod
from app.services.bulk_parser import (
    parse_single_tmdb_input,
    parse_smart_text_report,
    parse_uploaded_import_report,
)
from app.services.fusion import recalculate_season_aggregates, record_work_change, record_work_deleted
from app.services.mediaflow_pt import analyze_pt_torrents_for_episodes
from app.services.poster_storage import (
    bucket_work_dir,
    build_local_poster_url,
    delete_local_poster,
    get_storage_stats,
    invalidate_storage_stats_cache,
    person_avatar_rel_path,
    resolve_local_poster_file,
    save_poster_bytes,
)
from app.services.scheduler import PatrolScheduler

API_KEY = "md_dev_mediaflow_key_2026"


@pytest.fixture()
async def p1_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "p1_test.db"
    db_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", db_url)
    get_settings.cache_clear()
    usage_buffer.clear()
    invalidate_storage_stats_cache()
    await cache.clear()
    await task_queue.stop()
    task_queue.clear()
    await close_engine()
    configure_database(db_url)
    await init_database()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as ac:
        yield ac, tmp_path

    usage_buffer.clear()
    invalidate_storage_stats_cache()
    await task_queue.stop()
    task_queue.clear()
    await close_engine()
    get_settings.cache_clear()


async def _login_admin(client: httpx.AsyncClient) -> dict[str, str]:
    resp = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "mediadb-admin"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


def _make_png_bytes(color: tuple[int, int, int] = (20, 90, 180), size: tuple[int, int] = (120, 180)) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", size, color=color).save(buf, format="PNG")
    return buf.getvalue()


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


# ==================== E1：精确播映时刻、并行 PT 证据、高置信度匹配 ====================

@pytest.mark.asyncio
async def test_p1_e1_air_timestamp_cst_roundtrip_and_not_prematurely_finished(p1_env):
    assert parse_datetime_cst("2026-12-20") is None
    parsed_dt = parse_datetime_cst("2026-12-20T23:59:59+08:00")
    assert parsed_dt is not None and to_cst_datetime(parsed_dt).hour == 23

    today = today_cst()
    future_today_cst = datetime(today.year, today.month, today.day, 23, 59, 59, tzinfo=TZ_CST)

    factory = get_session_factory()
    async with factory() as session:
        work = Work(
            media_type="tv",
            tmdb_id=700001,
            category_group="anime",
            sub_category="日本番剧",
            title="时刻测试番",
            is_anime=True,
            first_air_date=today,
            release_year=today.year,
            work_status="returning",
        )
        session.add(work)
        await session.flush()

        season = Season(
            work_id=work.id,
            season_number=1,
            season_name="第 1 季",
            season_air_date=today,
            total_episodes=1,
            season_broadcast_status="upcoming",
        )
        session.add(season)
        await session.flush()

        ep = Episode(
            work_id=work.id,
            season_number=1,
            episode_number=1,
            episode_title="第一集",
            episode_air_date=today,
            episode_air_timestamp=future_today_cst,
            is_regular=True,
            episode_type="standard",
        )
        session.add(ep)
        await session.commit()

    # 重新读取校验 TZDateTime 往返保持 aware UTC
    async with factory() as session:
        ep_loaded = await session.scalar(select(Episode).where(Episode.season_number == 1, Episode.episode_number == 1))
        assert ep_loaded is not None and ep_loaded.episode_air_timestamp is not None
        assert ep_loaded.episode_air_timestamp.tzinfo is not None
        assert to_cst_datetime(ep_loaded.episode_air_timestamp).hour == 23

        work = await session.scalar(select(Work).where(Work.tmdb_id == 700001))
        season = await session.scalar(select(Season).where(Season.work_id == work.id, Season.season_number == 1))
        await recalculate_season_aggregates(session, work, season)
        assert season.aired_regular_count == 0
        assert season.season_broadcast_status != "finished"
        assert season.next_episode_air_date is not None


def test_p1_e1_pt_parallel_evidence_and_statuses():
    # 仅观测到第 13 集（12 vs 24 集候选）：保留旧 verified_episodes=24，但标记 tentative + needs_recheck
    ev_lb = analyze_pt_torrents_for_episodes(
        {
            "arbiter_summary": {
                "max_observed_episode": 13,
                "total_verified_items": 2,
                "complete_pack_consensus": None,
            }
        },
        season_number=1,
        tmdb_episodes=12,
        douban_episodes=24,
    )
    assert ev_lb["verified_episodes"] == 24
    assert ev_lb["confirmed_episodes"] is None
    assert ev_lb["tentative_episodes"] == 24
    assert ev_lb["observed_max_episode"] == 13
    assert ev_lb["evidence_lower_bound"] == 13
    assert ev_lb["needs_recheck"] is True
    assert ev_lb["pt_status"] == "observed_lower_bound"

    # 202 未完成与超时状态单独记录
    ev_202 = analyze_pt_torrents_for_episodes({"_pt_status": "pending_202"}, season_number=1, tmdb_episodes=12, douban_episodes=24)
    assert ev_202["pt_status"] == "pending_202" and ev_202["needs_recheck"] is True
    ev_to = analyze_pt_torrents_for_episodes({"_pt_status": "timeout"}, season_number=1, tmdb_episodes=12, douban_episodes=24)
    assert ev_to["pt_status"] == "timeout" and ev_to["needs_recheck"] is True


def test_p1_e1_confident_search_hit_rejects_ambiguous_mismatch():
    work = Work(
        media_type="tv",
        tmdb_id=95519,
        category_group="tv",
        sub_category="国产剧",
        title="庆余年",
        original_title="庆余年",
        release_year=2019,
    )
    bad_hits = [
        {"title": "无关电影", "year": 2019, "media_type": "movie"},
        {"title": "庆余年", "year": 2024, "media_type": "tv"},
        {"title": "庆余年外传", "media_type": "tv"},
    ]
    chosen, low_conf = ingest_mod._select_confident_search_hit(
        bad_hits,
        work=work,
        media_type="tv",
        title_keys=("title",),
        year_key="year",
        type_key="media_type",
    )
    assert chosen is None
    assert isinstance(low_conf, list)

    good_hits = [
        {"title": "庆余年", "year": 2024, "media_type": "tv"},
        {"title": "庆余年", "year": 2019, "media_type": "tv"},
    ]
    chosen_ok, _ = ingest_mod._select_confident_search_hit(
        good_hits,
        work=work,
        media_type="tv",
        title_keys=("title",),
        year_key="year",
        type_key="media_type",
    )
    assert chosen_ok is not None and chosen_ok["year"] == 2019


# ==================== E2：严格批量解析、413/zip-bomb、预览接口、Emby 范围与 IMDb 游标 ====================

@pytest.mark.asyncio
async def test_p1_e2_strict_parser_preview_limits_and_emby_cursor(p1_env, monkeypatch: pytest.MonkeyPatch):
    client, _ = p1_env
    headers = await _login_admin(client)

    # 自然语言含年份与季号不再被误解析为 ID；同行多显式前缀完整提取；纯 4 位 ID 仍可用
    assert parse_single_tmdb_input("庆余年 2019 第 2 季") is None
    assert parse_single_tmdb_input("1399") == ("auto", 1399)

    rep = parse_smart_text_report("庆余年 2019 第 2 季\nmovie:129 tv:85937\n1399\ntv:85937\n", default_media_type="tv")
    assert ("movie", 129) in rep["items"]
    assert ("tv", 85937) in rep["items"]
    assert ("tv", 1399) in rep["items"]
    assert rep["duplicate_count"] == 1
    assert rep["rejected_count"] == 1

    # 批量 API 拒绝 0 / 负数
    r_bad_sum = await client.post("/api/v1/works/batch-summary", json={"media_type": "tv", "tmdb_ids": [1, 0, -5]}, headers={"X-API-Key": API_KEY})
    assert r_bad_sum.status_code == 422
    r_bad_ing = await client.post("/api/v1/ingest/batch", json={"media_type": "tv", "tmdb_ids": [0]}, headers={"X-API-Key": API_KEY})
    assert r_bad_ing.status_code == 422

    # 预览接口不创建任务；上传接口将 rejected_count 计入 skipped_count
    mixed_txt = "movie:129 tv:85937\n庆余年 2019 第 2 季\nmovie:129\n".encode("utf-8")
    r_prev = await client.post(
        "/api/admin/imports/preview",
        headers=headers,
        data={"default_media_type": "tv"},
        files={"file": ("list.txt", mixed_txt, "text/plain")},
    )
    assert r_prev.status_code == 200, r_prev.text
    pj = r_prev.json()
    assert pj["valid_count"] == 2 and pj["duplicate_count"] == 1 and pj["rejected_count"] == 1

    jobs_before = (await client.get("/api/admin/imports/jobs", headers=headers)).json()
    assert len(jobs_before) == 0

    await task_queue.stop()
    r_up = await client.post(
        "/api/admin/imports/upload",
        headers=headers,
        data={"default_media_type": "tv", "job_name": "E2计数测试"},
        files={"file": ("list.txt", mixed_txt, "text/plain")},
    )
    assert r_up.status_code == 200, r_up.text
    uj = r_up.json()
    assert uj["parsed_count"] == 2
    assert uj["duplicate_count"] == 1
    assert uj["rejected_count"] == 1
    assert uj["skipped_count"] == 1
    assert uj["submitted_count"] == 4

    # 超大上传返回 HTTP 413
    monkeypatch.setenv("MEDIADB_MAX_IMPORT_UPLOAD_BYTES", "256")
    get_settings.cache_clear()
    r_413 = await client.post(
        "/api/admin/imports/upload",
        headers=headers,
        data={"default_media_type": "tv"},
        files={"file": ("big.txt", b"1\n" * 300, "text/plain")},
    )
    assert r_413.status_code == 413

    # ZIP-bomb 展开超限 XLSX 返回 400
    monkeypatch.setenv("MEDIADB_MAX_IMPORT_UPLOAD_BYTES", str(10 * 1024 * 1024))
    monkeypatch.setenv("MEDIADB_MAX_IMPORT_XLSX_UNCOMPRESSED_BYTES", "512")
    get_settings.cache_clear()
    zbuf = io.BytesIO()
    with zipfile.ZipFile(zbuf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/worksheets/sheet1.xml", "<worksheet>" + ("A" * 4096) + "</worksheet>")
    with pytest.raises(ValueError, match="解压后体积"):
        parse_uploaded_import_report("bomb.xlsx", zbuf.getvalue(), max_xlsx_uncompressed_bytes=512)

    # Emby 推荐库为空时不得扩大到全部库
    async def _fake_libs(self):
        return [{"id": "music-1", "name": "Music", "collection_type": "music", "locations": [], "recommended": False}]

    async def _fail_fetch_items(self, *args, **kwargs):
        raise AssertionError("推荐影视库为空时不应扫描全部库")

    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_libraries", _fake_libs)
    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_top_level_items", _fail_fetch_items)
    factory = get_session_factory()
    async with factory() as session:
        await set_setting_value(
            session,
            "runtime_config",
            {"emby": {"enabled": True, "base_url": "http://emby.local:8096", "api_key": "k", "library_ids": []}},
        )
        await session.commit()
        scan_empty = await emby_mod.scan_emby_inventory_delta(session)
        assert scan_empty["empty_scope_reason"]
        assert scan_empty["resolved_unique_total"] == 0

    # Emby 251 条 IMDb 轮转游标：第 1 轮处理 250 条，第 2 轮处理第 251 条
    items_251 = [
        {"Id": f"e{i}", "Type": "Series", "Name": f"Show{i}", "ProviderIds": {"Imdb": f"tt{1000000 + i}"}, "Path": ""}
        for i in range(1, 252)
    ]

    async def _fake_libs_ok(self):
        return [{"id": "tv-1", "name": "TV", "collection_type": "tvshows", "locations": [], "recommended": True}]

    async def _fake_items_251(self, parent_ids=None, page_size=500):
        return items_251

    seen_imdb: list[str] = []

    async def _fake_find_imdb(self, imdb_code: str, preferred_media_type: str = "tv"):
        seen_imdb.append(imdb_code)
        num = int(imdb_code[2:]) - 1000000
        return ("tv", 500000 + num)

    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_libraries", _fake_libs_ok)
    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_top_level_items", _fake_items_251)
    monkeypatch.setattr(emby_mod.TMDBClient, "find_by_imdb_id", _fake_find_imdb)

    async with factory() as session:
        await set_setting_value(
            session,
            "sources_config",
            {"sources": {"tmdb": {"enabled": True, "api_key": "fake-key"}}},
        )
        await set_setting_value(
            session,
            "runtime_config",
            {
                "emby": {
                    "enabled": True,
                    "base_url": "http://emby.local:8096",
                    "api_key": "k",
                    "library_ids": ["tv-1"],
                    "resolve_imdb_fallback": True,
                    "imdb_batch_limit": 250,
                }
            },
        )
        await session.commit()
        scan1 = await emby_mod.scan_emby_inventory_delta(session)
        assert scan1["extraction_stats"]["via_imdb_lookup"] == 250
        assert "tt1000251" not in seen_imdb

        scan2 = await emby_mod.scan_emby_inventory_delta(session)
        assert "tt1000251" in seen_imdb
        assert scan2["extraction_stats"]["via_imdb_cache"] == 250
        assert scan2["extraction_stats"]["via_imdb_lookup"] == 1


# ==================== F1：SQL 计数回归 & 500 作品 batch-summary P95 < 50ms 基准 ====================

@pytest.mark.asyncio
async def test_p1_f1_query_counts_and_500_batch_summary_benchmark(p1_env):
    client, _ = p1_env
    headers = await _login_admin(client)
    factory = get_session_factory()
    base_ts = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    long_overview = "影" * 800

    async with factory() as session:
        works: list[Work] = []
        for idx in range(1, 501):
            w = Work(
                media_type="tv",
                tmdb_id=900000 + idx,
                category_group="tv",
                sub_category="国产剧",
                title=f"基准剧集{idx:03d}",
                original_title=f"Bench Show {idx:03d}",
                release_year=2026,
                first_air_date=date(2026, 1, 1),
                work_status="returning" if idx % 3 == 0 else "ended",
                overview=long_overview,
                seasons_present=[1, 2, 3],
                data_version=idx,
                updated_at=base_ts,
                created_at=base_ts,
            )
            works.append(w)
        session.add_all(works)
        await session.flush()

        seasons: list[Season] = []
        links: list[ExternalLink] = []
        for w in works:
            links.append(ExternalLink(work_id=w.id, season_number=-1, source="douban", external_id=str(100000 + w.tmdb_id)))
            for s_num in (1, 2, 3):
                seasons.append(
                    Season(
                        work_id=w.id,
                        season_number=s_num,
                        season_name=f"第 {s_num} 季",
                        total_episodes=12,
                        regular_episode_count=12,
                        aired_regular_count=12 if s_num < 3 else 6,
                        dated_regular_count=12,
                        season_broadcast_status="finished" if s_num < 3 else "airing",
                    )
                )
        session.add_all(links)
        session.add_all(seasons)
        await session.commit()

    # SQL 计数事件钩子
    sql_statements: list[str] = []

    def _count_sql(conn, cursor, statement, parameters, context, executemany):
        st = statement.lstrip().upper()
        if st.startswith("SELECT"):
            sql_statements.append(st)

    sync_engine = get_engine().sync_engine
    event.listen(sync_engine, "before_cursor_execute", _count_sql)
    try:
        # 后台 24 条列表 SELECT <= 6（注意不含鉴权 admin 查询，预扣鉴权 SELECT）
        sql_statements.clear()
        r_admin_list = await client.get("/api/admin/works?page=1&page_size=24", headers=headers)
        assert r_admin_list.status_code == 200
        # 扣去 require_admin 的 1 次 SELECT admin_users
        admin_handler_selects = max(0, len(sql_statements) - 1)
        assert len(r_admin_list.json()["items"]) == 24
        # 验证同 updated_at 下按 Work.id.desc() 确定性排序
        ids = [it["id"] for it in r_admin_list.json()["items"]]
        assert ids == sorted(ids, reverse=True)
        assert admin_handler_selects <= 6, f"admin list selects={admin_handler_selects}, total={len(sql_statements)}"

        # 下游检索 24 条 SELECT <= 4
        sql_statements.clear()
        r_search = await client.get(f"/api/v1/search?page=1&page_size=24&api_key={API_KEY}")
        assert r_search.status_code == 200
        # 扣去 require_api_key 的 1 次 SELECT api_keys
        search_handler_selects = max(0, len(sql_statements) - 1)
        assert len(r_search.json()["items"]) == 24
        assert search_handler_selects <= 4, f"v1 search selects={search_handler_selects}, total={len(sql_statements)}"
    finally:
        event.remove(sync_engine, "before_cursor_execute", _count_sql)

    # 同一批输入的完整和精简结果保持顺序、去重、空缺及日期语义。
    full, compact = [
        (await client.post("/api/v1/works/batch-summary",
                           json={"tmdb_ids": [900002, 900001, 900002, 999999], "compact": mode},
                           headers={"X-API-Key": API_KEY})).json()
        for mode in (False, True)
    ]
    assert full["missing_tmdb_ids"] == compact["missing_tmdb_ids"] == [999999]
    assert list(full["items"]) == list(compact["items"]) == ["900002", "900001"]
    detail = full["items"]["900002"]
    assert detail["first_air_date"] == "2026-01-01" and detail["original_title"] == "Bench Show 002"
    assert detail["category_group"] == "tv" and detail["sub_category"] == "国产剧"
    brief = compact["items"]["900002"]
    assert brief["data_version"] == 2 and brief["title"] == "基准剧集002" and "genres" not in brief
    assert brief == {k: detail[k] for k in brief}

    # 500 作品 batch-summary 预热 5 次 + 实测 100 次
    payload = {"media_type": "tv", "tmdb_ids": [900000 + i for i in range(1, 501)]}
    for _ in range(5):
        rw = await client.post("/api/v1/works/batch-summary", json=payload, headers={"X-API-Key": API_KEY})
        assert rw.status_code == 200 and rw.json()["found_count"] == 500

    timings_ms: list[float] = []
    for _ in range(100):
        t0 = time.perf_counter()
        rb = await client.post("/api/v1/works/batch-summary", json=payload, headers={"X-API-Key": API_KEY})
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert rb.status_code == 200 and rb.json()["found_count"] == 500
        timings_ms.append(elapsed_ms)

    timings_ms.sort()
    p50 = _percentile(timings_ms, 50)
    p95 = _percentile(timings_ms, 95)
    p99 = _percentile(timings_ms, 99)
    max_ms = timings_ms[-1]
    over_50 = sum(1 for v in timings_ms if v >= 50.0)
    print(
        f"\n[P1 F1 BENCH] 500 works batch-summary: min={timings_ms[0]:.2f}ms "
        f"P50={p50:.2f}ms P95={p95:.2f}ms P99={p99:.2f}ms max={max_ms:.2f}ms >=50ms={over_50}/100"
    )
    assert p95 < 50.0, f"batch-summary P95={p95:.2f}ms 未达 < 50ms 目标"


# ==================== F2：热点读隔离、海报缓存/版本/三级分桶、懒加载、Meilisearch 变更流同步 ====================

@pytest.mark.asyncio
async def test_p1_f2_hot_read_poster_cache_lazy_detail_and_meili_sync(p1_env, monkeypatch: pytest.MonkeyPatch):
    client, _ = p1_env
    headers = await _login_admin(client)
    assert (await client.post("/api/admin/demo/load", headers=headers)).status_code == 200

    factory = get_session_factory()
    async with factory() as session:
        w = await session.scalar(select(Work).where(Work.media_type == "tv", Work.tmdb_id == 85937))
        assert w is not None
        work_id = w.id
        orig_updated_at = w.updated_at

    # 1. 连续未命中缓存读不修改 Work.updated_at，且缓冲统计在 flush 后落库
    for _ in range(3):
        await cache.clear()
        rv = await client.get(f"/api/v1/works/tv/85937?api_key={API_KEY}")
        assert rv.status_code == 200
    await usage_buffer.flush()
    async with factory() as session:
        w_after = await session.get(Work, work_id)
        assert w_after.updated_at == orig_updated_at
        assert w_after.last_accessed_at is not None
        key_row = await session.scalar(select(ApiKey).where(ApiKey.key_value == API_KEY))
        assert key_row.request_count >= 3

    # 2. 仪表盘预热后零 os.walk；替换海报产生新版本戳 ?v=；删除作品同步删海报并扣减缓存
    d1 = (await client.get("/api/admin/dashboard", headers=headers)).json()
    before_work_posters = d1["storage"]["work_posters_count"]

    real_walk = os.walk

    def _forbid_walk(*args, **kwargs):
        raise AssertionError("仪表盘常规请求不应调用 os.walk")

    monkeypatch.setattr(os, "walk", _forbid_walk)
    d2 = (await client.get("/api/admin/dashboard", headers=headers)).json()
    assert d2["storage"]["work_posters_count"] == before_work_posters

    up1 = await client.post(
        f"/api/admin/works/{work_id}/poster",
        headers=headers,
        files={"file": ("p1.png", _make_png_bytes((10, 20, 30)), "image/png")},
    )
    up2 = await client.post(
        f"/api/admin/works/{work_id}/poster",
        headers=headers,
        files={"file": ("p2.png", _make_png_bytes((30, 40, 50)), "image/png")},
    )
    assert up1.status_code == 200 and up2.status_code == 200
    assert "?v=" in up1.json()["poster_url"]
    assert up1.json()["poster_url"] != up2.json()["poster_url"]
    poster_rel = up2.json()["local_path"]

    # 3. 懒加载详情：仅加载第 1 季分集且不含 snapshots；按需拉取第 2 季和快照
    async with factory() as session:
        s2 = await session.scalar(select(Season).where(Season.work_id == work_id, Season.season_number == 2))
        if s2 is None:
            s2 = Season(work_id=work_id, season_number=2, season_name="第 2 季", total_episodes=1)
            session.add(s2)
            await session.flush()
        ep_s2 = await session.scalar(select(Episode).where(Episode.work_id == work_id, Episode.season_number == 2, Episode.episode_number == 1))
        if ep_s2 is None:
            session.add(
                Episode(
                    work_id=work_id,
                    season_number=2,
                    episode_number=1,
                    episode_title="S2E1",
                    is_regular=True,
                    episode_type="standard",
                )
            )
            await session.commit()

    det = (await client.get(f"/api/admin/works/{work_id}?include_episodes=current&include_snapshots=false", headers=headers)).json()
    assert det["source_snapshots_loaded"] is False
    assert "source_snapshots" not in det
    s_map = {s["season_number"]: s for s in det["seasons"]}
    assert "episodes" in s_map[1]
    assert "episodes" not in s_map[2]

    s2_eps = (await client.get(f"/api/admin/works/{work_id}/seasons/2/episodes", headers=headers)).json()
    assert len(s2_eps["episodes"]) >= 1
    snaps = (await client.get(f"/api/admin/works/{work_id}/snapshots", headers=headers)).json()
    assert isinstance(snaps["source_snapshots"], list)

    # 删除作品同步清理本地海报文件且缓存计数递减
    assert resolve_local_poster_file(poster_rel).exists()
    r_del = await client.delete(f"/api/admin/works/{work_id}", headers=headers)
    assert r_del.status_code == 200
    assert not resolve_local_poster_file(poster_rel).exists()
    d3 = (await client.get("/api/admin/dashboard", headers=headers)).json()
    assert d3["storage"]["work_posters_count"] == before_work_posters - 1
    monkeypatch.setattr(os, "walk", real_walk)

    # 4. 三级分桶路径兼容与读回
    monkeypatch.setenv("MEDIADB_POSTER_BUCKET_DEPTH", "3")
    get_settings.cache_clear()
    rel_3 = (bucket_work_dir("movie", 123456) / "poster.png").as_posix()
    assert rel_3.count("/") == 5 and "/b3_" in rel_3
    av_3 = person_avatar_rel_path(12345, ext="jpg")
    assert "/b3_" in av_3
    saved_3, _ = save_poster_bytes("movie", 123456, _make_png_bytes((5, 5, 5)))
    assert resolve_local_poster_file(saved_3).exists()
    assert delete_local_poster(saved_3) is True
    assert build_local_poster_url("http://x", "movie/b1_08/b2_42/842675/poster.jpg").startswith(
        "http://x/posters/movie/b1_08/b2_42/842675/poster.jpg"
    )
    assert build_local_poster_url("http://x", "movie/b1_99/b2_99/9999999/poster.jpg") == (
        "http://x/posters/movie/b1_99/b2_99/9999999/poster.jpg"
    )

    # 5. Meilisearch 基于 WorkChangeLog 事务外增量同步（增删分离并推进游标）
    monkeypatch.setenv("MEDIADB_MEILISEARCH_URL", "http://meili.local:7700")
    get_settings.cache_clear()
    calls: list[tuple[str, object]] = []

    class _FakeResp:
        def raise_for_status(self):
            return None

    class _FakeAsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def post(self, url, headers=None, json=None):
            calls.append((url, json))
            return _FakeResp()

    monkeypatch.setattr(search_mod.httpx, "AsyncClient", _FakeAsyncClient)
    async with factory() as session:
        res_meili = await search_mod.sync_meilisearch_from_changelog(session)
        assert res_meili["enabled"] is True
        assert any(url.endswith("/documents") for url, _ in calls)
        assert any(url.endswith("/documents/delete-batch") for url, _ in calls)
        st = await session.get(SystemSetting, "meilisearch_sync_state")
        assert st is not None and int(st.value["last_seq"]) > 0


@pytest.mark.asyncio
async def test_p1_f2_no_duplicate_tmdb_detail_fetch_on_new_ingest(p1_env, monkeypatch: pytest.MonkeyPatch):
    factory = get_session_factory()
    async with factory() as session:
        await set_setting_value(
            session,
            "sources_config",
            {
                "sources": {
                    "tmdb": {"enabled": True, "api_key": "fake-tmdb"},
                    "douban": {"enabled": False},
                    "bangumi": {"enabled": False},
                    "neodb": {"enabled": False},
                }
            },
        )
        await session.commit()

    detail_calls = 0
    season_calls: list[int] = []

    async def _fake_fetch_tv_detail(self, tmdb_id: int):
        nonlocal detail_calls
        detail_calls += 1
        return {
            "id": tmdb_id,
            "name": "去重抓取测试剧",
            "original_name": "Dedup Show",
            "first_air_date": "2024-01-01",
            "last_air_date": "2024-01-01",
            "status": "Ended",
            "origin_country": ["CN"],
            "genres": [{"id": 18, "name": "剧情"}],
            "external_ids": {},
            "credits": {"cast": [], "crew": []},
            "seasons": [
                {"id": 701, "season_number": 1, "name": "第 1 季", "air_date": "2024-01-01", "episode_count": 1},
            ],
        }

    async def _fake_fetch_tv_season(self, tmdb_id: int, season_number: int):
        season_calls.append(season_number)
        return (
            {
                "season_number": season_number,
                "name": f"第 {season_number} 季",
                "air_date": "2024-01-01",
                "episodes": [
                    {
                        "episode_number": 1,
                        "name": "第一集",
                        "air_date": "2024-01-01",
                        "episode_type": "standard",
                    }
                ],
            },
            None,
        )

    monkeypatch.setattr(ingest_mod.TMDBClient, "fetch_tv_detail", _fake_fetch_tv_detail)
    monkeypatch.setattr(ingest_mod.TMDBClient, "fetch_tv_season", _fake_fetch_tv_season)

    # 首次新作品入库：复用骨架详情，fetch_tv_detail 必须只调用 1 次！
    res1 = await ingest_mod.enrich_work_full("tv", 777001, sources_filter=["tmdb"])
    assert res1["data_available"] is True
    assert detail_calls == 1
    assert season_calls == [1]

    # 再次补齐：已完结历史季（season_broadcast_status == finished 且集数未变）默认跳过重复抓季！
    season_calls.clear()
    res2 = await ingest_mod.enrich_work_full("tv", 777001, sources_filter=["tmdb"])
    assert res2["data_available"] is True
    assert detail_calls == 2
    assert season_calls == []


# ==================== F3：限流器 cooldown_triggers / 跨 loop 锁 & 调度器播映刷新与预算 ====================

@pytest.mark.asyncio
async def test_p1_f3_limiter_and_scheduler_airtime_budget_metrics(p1_env):
    # 1. 跨事件循环锁 & cooldown_triggers 计数
    mgr = SourceRateAndCircuitManager()
    mgr.update_policy("douban", rate_per_sec=1000.0, jitter_max_sec=0.0, cooldown_seconds=60)
    await mgr.acquire("douban")
    mgr.record_failure("douban", "429", immediate_trip=True)
    mgr.record_failure("douban", "429", immediate_trip=True)  # 已打开状态不重复计数
    snap = mgr.snapshot_status()["douban"]
    assert snap["status"] == "open"
    assert snap["cooldown_triggers"] == 1

    # 不同 loop 可安全获取锁
    def _run_other_loop():
        async def _inner():
            mgr.reset_circuit("douban")
            await mgr.acquire("douban")
        asyncio.run(_inner())

    await asyncio.to_thread(_run_other_loop)

    # 2. 调度器：到点重算写变更流、优先级 + 跳过 in-flight、预算阻断、指标暴露
    factory = get_session_factory()
    past_air = datetime.now(timezone.utc) - timedelta(minutes=5)
    overdue_old = datetime.now(timezone.utc) - timedelta(hours=2)
    overdue_new = datetime.now(timezone.utc) - timedelta(minutes=30)

    async with factory() as session:
        w_air = Work(
            media_type="tv",
            tmdb_id=800001,
            category_group="tv",
            sub_category="国产剧",
            title="到点刷新剧",
            first_air_date=today_cst() - timedelta(days=1),
            release_year=today_cst().year,
            work_status="returning",
            is_demo=False,
            needs_recheck=True,
            next_check_at=overdue_new,
        )
        w_ended = Work(
            media_type="tv",
            tmdb_id=800002,
            category_group="tv",
            sub_category="国产剧",
            title="完结积压剧",
            first_air_date=date(2020, 1, 1),
            release_year=2020,
            work_status="ended",
            is_demo=False,
            needs_recheck=False,
            next_check_at=overdue_old,
        )
        session.add_all([w_air, w_ended])
        await session.flush()

        s_air = Season(
            work_id=w_air.id,
            season_number=1,
            season_name="第 1 季",
            season_air_date=today_cst() - timedelta(days=1),
            total_episodes=1,
            aired_regular_count=0,
            regular_episode_count=1,
            dated_regular_count=1,
            season_broadcast_status="upcoming",
            next_episode_air_date=past_air,
        )
        session.add(s_air)
        await session.flush()
        session.add(
            Episode(
                work_id=w_air.id,
                season_number=1,
                episode_number=1,
                episode_title="第一集",
                episode_air_date=today_cst(),
                episode_air_timestamp=past_air,
                is_regular=True,
                episode_type="standard",
            )
        )
        await set_setting_value(
            session,
            "runtime_config",
            {
                "scheduler": {
                    "enabled": True,
                    "patrol_batch_limit": 1,
                    "source_daily_budgets": {"tmdb": 100000},
                }
            },
        )
        await session.commit()

    # 预先把 w_air 置为 in-flight，验证跳过并按批限额派发 w_ended
    sched = PatrolScheduler()
    await task_queue.enqueue("enrich_work", {"media_type": "tv", "tmdb_id": 800001}, priority=TaskPriority.AIRING_HIGH, dedup_key="enrich:tv:800001")
    usage_buffer.record_work_access(1)

    res = await sched.run_once(include_trending=False, include_emby=False)
    assert res["airtime_refreshed"] == 1
    assert res["airtime_changed"] == 1
    assert res["dispatched"] == 1
    assert res["oldest_overdue_seconds"] >= 3600

    st = sched.status()
    assert st["oldest_overdue_seconds"] >= 3600
    assert st["effective_changes_total"] >= 1
    assert "effective_changes_per_1k_requests" in st
    assert "tmdb" in st["sources_health"] and "cooldown_triggers" in st["sources_health"]["tmdb"]

    async with factory() as session:
        s_after = await session.scalar(select(Season).where(Season.season_number == 1))
        assert s_after.aired_regular_count == 1
        assert s_after.season_broadcast_status == "finished"
        chg = await session.scalar(select(WorkChangeLog).where(WorkChangeLog.tmdb_id == 800001))
        assert chg is not None and chg.change_scope == "episodes"

    # 验证每日预算耗尽时暂停派发
    cur_tmdb_used = rate_circuit_manager.snapshot_status()["tmdb"]["total_requests"]
    sched._budget_baseline["tmdb"] = cur_tmdb_used - 5
    async with factory() as session:
        await set_setting_value(
            session,
            "runtime_config",
            {"scheduler": {"enabled": True, "patrol_batch_limit": 5, "source_daily_budgets": {"tmdb": 5}}},
        )
        await session.commit()
    res_budget = await sched.run_once(include_trending=False, include_emby=False)
    assert res_budget["dispatched"] == 0
    assert "tmdb" in res_budget["budget_exhausted_sources"]

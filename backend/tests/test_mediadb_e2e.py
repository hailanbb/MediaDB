from __future__ import annotations

import io
from pathlib import Path

import httpx
from PIL import Image
import pytest
from sqlalchemy import select

from app.core.cache import cache
from app.core.config import get_settings
from app.db.init_db import init_database
from app.db.models import Season, SourceSnapshot, Work
from app.db.session import close_engine, configure_database, get_session_factory
from app.main import app
from app.services.fusion import fuse_work_from_snapshots
from app.services.mediaflow_pt import analyze_pt_torrents_for_episodes


@pytest.fixture()
async def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from app.core.queue import task_queue

    db_file = tmp_path / "test_mediadb.db"
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    get_settings.cache_clear()
    await cache.clear()
    await task_queue.stop()
    task_queue.clear()
    await close_engine()
    configure_database(f"sqlite+aiosqlite:///{db_file.as_posix()}")
    await init_database()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as ac:
        yield ac

    await close_engine()
    get_settings.cache_clear()


async def _login_admin(client: httpx.AsyncClient) -> dict[str, str]:
    resp = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "mediadb-admin"})
    assert resp.status_code == 200, resp.text
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.asyncio
async def test_full_mediadb_pipeline(client: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch):
    api_key = "md_dev_mediaflow_key_2026"
    admin_headers = await _login_admin(client)

    # 1. 健康检查与未授权拦截
    h = await client.get("/health")
    assert h.status_code == 200 and h.json()["status"] == "ok"

    unauth = await client.get("/api/v1/works/tv/85937")
    assert unauth.status_code == 401

    # 2. 验证已按架构要求移除 Emby NFO / TMDB v3 兼容层 / 远程图片代理网关 / 人工冲突审核台
    for removed_path in (
        f"/api/v1/nfo/tv/85937/tvshow.nfo?api_key={api_key}",
        f"/tmdb/3/configuration?api_key={api_key}",
        "/img/tk_old/proxy?url=https://example.com/a.jpg",
        "/api/admin/conflicts",
    ):
        r_del = await client.get(removed_path, headers=admin_headers)
        assert r_del.status_code == 404, f"Expected 404 for {removed_path}, got {r_del.status_code}"

    # 3. 载入全品类演示样本（电影·华语《流浪地球2》、动漫·日本番剧《鬼灭之刃》、电视剧·国产剧《庆余年》、电视剧·综艺《大侦探》）
    load_res = await client.post("/api/admin/demo/load", headers=admin_headers)
    assert load_res.status_code == 200, load_res.text
    assert set(load_res.json()["created"]) == {"movie:842675", "tv:85937", "tv:95519", "tv:90001"}

    # 4. 验证平台运行总览：电影 / 电视剧 / 动漫剧三大类及二级子分类精确统计
    dash = (await client.get("/api/admin/dashboard", headers=admin_headers)).json()
    assert dash["counts"]["works_total"] == 4
    assert dash["counts"]["movie_count"] == 1
    assert dash["counts"]["tv_count"] == 2
    assert dash["counts"]["anime_count"] == 1
    assert set(dash["sources_health"].keys()) == {"tmdb", "douban", "bangumi", "neodb"}

    bd = dash["category_breakdown"]
    assert next(x["count"] for x in bd["movie"]["sub_categories"] if x["name"] == "华语") == 1
    assert next(x["count"] for x in bd["tv"]["sub_categories"] if x["name"] == "国产剧") == 1
    assert next(x["count"] for x in bd["tv"]["sub_categories"] if x["name"] == "综艺") == 1
    assert next(x["count"] for x in bd["anime"]["sub_categories"] if x["name"] == "日本番剧") == 1
    assert dash["storage"]["work_posters_count"] == 4
    assert dash["storage"]["people_posters_count"] >= 10

    # 5. 验证豆瓣风详情字段、演职员本地持久化头像及只保留作品海报+演职员海报
    m_resp = await client.get(
        "/api/v1/works/movie/842675?include=cast",
        headers={"Authorization": f"Bearer {api_key}"},
    )
    assert m_resp.status_code == 200
    m_data = m_resp.json()
    assert m_data["category_group"] == "movie" and m_data["sub_category"] == "华语"
    assert m_data["countries_zh"] == ["中国大陆"]
    assert m_data["language_zh"] == "汉语普通话"
    assert m_data["multi_ratings"]["douban"]["weights"] == [42.1, 38.4, 15.2, 3.1, 1.2]
    assert "backdrop_url" not in m_data and "clearlogo_url" not in m_data and "landscape_url" not in m_data
    assert m_data["poster_local"] is True and "/posters/movie/" in m_data["poster_url"]
    assert len(m_data["directors"]) >= 1 and m_data["directors"][0]["name"] == "郭帆"
    assert m_data["cast"][0]["avatar_local"] is True and "/posters/people/" in m_data["cast"][0]["avatar_url"]

    # 直接通过静态路径拉取本地作品海报与演职员海报
    poster_rel = m_data["poster_url"].split("/posters/")[1]
    p_img = await client.get(f"/posters/{poster_rel}")
    assert p_img.status_code == 200 and p_img.headers["content-type"].startswith("image/")

    av_rel = m_data["cast"][0]["avatar_url"].split("/posters/")[1]
    av_img = await client.get(f"/posters/{av_rel}")
    assert av_img.status_code == 200 and av_img.headers["content-type"].startswith("image/")

    # 6. 验证全自动免人工审核三级裁决引擎：
    # 6a) TMDB == 豆瓣一致直通（庆余年 S1 = 46）
    # 6b) TMDB != 豆瓣时由 MediaFlow PT 搜索结果智能印证采纳（庆余年 S2: TMDB=30 vs 豆瓣=36 -> PT 全36集印证采纳 36！）
    qyn = (await client.get(f"/api/v1/works/tv/95519?include=seasons&api_key={api_key}")).json()
    s1_qyn = next(s for s in qyn["seasons"] if s["season_number"] == 1)
    s2_qyn = next(s for s in qyn["seasons"] if s["season_number"] == 2)
    assert s1_qyn["total_episodes"] == 46 and s1_qyn["adjudication_source"] == "tmdb_douban_consensus"
    assert s2_qyn["total_episodes"] == 36 and s2_qyn["adjudication_source"] == "mediaflow_pt_verified"
    assert qyn["needs_recheck"] is False

    # 6c) 单独验证 MediaFlow Open API v1 标准 data-meta 信封（含 arbiter_summary 整季包共识与最高观测集号）
    open_v1_envelope = {
        "data": {
            "snapshot_id": "snap_01JFXA2K9M8N7P6Q",
            "arbiter_summary": {
                "complete_pack_consensus": {
                    "has_consensus": True,
                    "count": 23,
                    "unit": "集",
                    "sites": ["天空", "观众"],
                    "matched_torrents": 4,
                    "sample": "无职转生 第一季 全23集 Complete 1080p BDRip",
                    "conflict": None,
                },
                "max_observed_episode": 23,
                "stats": {"total_verified": 18},
            },
            "items": [],
        },
        "meta": {"request_id": "req_test_01"},
    }
    pt_env_res = analyze_pt_torrents_for_episodes(
        open_v1_envelope,
        season_number=1,
        tmdb_episodes=24,
        douban_episodes=23,
    )
    assert pt_env_res["verified_episodes"] == 23
    assert "天空,观众" in pt_env_res["reason"]

    pt_res = analyze_pt_torrents_for_episodes(
        ["Some.Drama.S01E32.1080p.WEB-DL", "Some.Drama.S01E33.1080p.WEB-DL"],
        season_number=1,
        tmdb_episodes=30,
        douban_episodes=36,
    )
    assert pt_res["verified_episodes"] == 36

    # 6d) 连载前期 PT 未决 -> 自动暂定并标记 needs_recheck=True -> 过段时间 PT 出完结包后重跑自动自愈对齐！
    dzt = (await client.get(f"/api/v1/works/tv/90001?include=seasons&api_key={api_key}")).json()
    assert dzt["needs_recheck"] is True
    assert dzt["seasons"][0]["total_episodes"] == 12
    assert dzt["seasons"][0]["adjudication_source"] == "auto_priority_recheck"

    factory = get_session_factory()
    async with factory() as session:
        w3 = await session.scalar(select(Work).where(Work.tmdb_id == 90001))
        assert w3 is not None
        await fuse_work_from_snapshots(
            session,
            w3,
            pt_torrents_override={1: ["Whos.the.Murderer.S01E01-E24.Complete.WEB-DL"]},
        )
        await session.commit()
        s3 = await session.scalar(select(Season).where(Season.work_id == w3.id, Season.season_number == 1))
        assert s3 is not None and s3.total_episodes == 24 and s3.adjudication_source == "mediaflow_pt_verified"
        assert w3.needs_recheck is False

    # 7. 验证多维筛选、演职员姓名检索、拼音/繁体检索与默认更新时间排序
    by_actor = await client.get("/api/admin/works?q=吴京", headers=admin_headers)
    assert by_actor.status_code == 200 and any(x["tmdb_id"] == 842675 for x in by_actor.json()["items"])

    by_sub = await client.get("/api/admin/works?category_group=tv&sub_category=国产剧", headers=admin_headers)
    assert by_sub.json()["total"] == 1 and by_sub.json()["items"][0]["tmdb_id"] == 95519

    s_py = await client.get(f"/api/v1/search?q=gmzr&api_key={api_key}")
    assert any(it["tmdb_id"] == 85937 for it in s_py.json()["items"])

    # 验证单季 regular_only 自动剔除预告片
    s1_reg = await client.get(f"/api/v1/works/tv/85937/seasons/1?regular_only=true&api_key={api_key}")
    assert len(s1_reg.json()["episodes"]) == 4

    # 8. 验证手动上传替换作品海报与演职员海报
    buf = io.BytesIO()
    Image.new("RGB", (200, 300), color=(29, 78, 216)).save(buf, format="PNG")
    up_work = await client.post(
        f"/api/admin/works/{m_data['id']}/poster",
        headers=admin_headers,
        files={"file": ("poster.png", buf.getvalue(), "image/png")},
    )
    assert up_work.status_code == 200 and up_work.json()["local_path"] == "movie/b1_08/b2_42/842675/poster.png"

    person_id = m_data["directors"][0]["person_id"]
    up_person = await client.post(
        f"/api/admin/people/{person_id}/avatar",
        headers=admin_headers,
        files={"file": ("avatar.png", buf.getvalue(), "image/png")},
    )
    assert up_person.status_code == 200 and f"/{person_id}.png" in up_person.json()["local_path"]

    # 9. 验证四合一批量导入（下载标准 Excel .xlsx 模板 -> 原样上传解析 + JSON 上传 + 混合 TMDB URL 粘贴）
    from app.core.queue import task_queue
    await task_queue.stop()  # 暂停后台消费以便离线校验解析计数

    tpl_xlsx = await client.get("/api/admin/imports/template?fmt=xlsx", headers=admin_headers)
    assert tpl_xlsx.status_code == 200 and len(tpl_xlsx.content) > 500

    up_xlsx = await client.post(
        "/api/admin/imports/upload",
        headers=admin_headers,
        data={"job_name": "Excel模板回传测试", "default_media_type": "tv"},
        files={"file": ("template.xlsx", tpl_xlsx.content, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")},
    )
    assert up_xlsx.status_code == 200, up_xlsx.text
    xlsx_res = up_xlsx.json()
    assert xlsx_res["source_format"] == "xlsx"
    assert xlsx_res["parsed_count"] == 4
    assert xlsx_res["tv_count"] == 2 and xlsx_res["movie_count"] == 2

    tpl_json = await client.get("/api/admin/imports/template?fmt=json", headers=admin_headers)
    up_json = await client.post(
        "/api/admin/imports/upload",
        headers=admin_headers,
        data={"default_media_type": "tv"},
        files={"file": ("list.json", tpl_json.content, "application/json")},
    )
    assert up_json.status_code == 200 and up_json.json()["parsed_count"] == 3

    smart_txt = await client.post(
        "/api/admin/imports/tmdb-ids",
        headers=admin_headers,
        json={
            "job_name": "智能混合链接导入",
            "media_type": "tv",
            "raw_text": "https://www.themoviedb.org/movie/27205\nhttps://www.themoviedb.org/tv/1399\n{tmdb-66732}",
        },
    )
    assert smart_txt.status_code == 200
    assert smart_txt.json()["movie_count"] == 1 and smart_txt.json()["tv_count"] == 2

    # 10. 验证 Emby 服务器 API 存量扫描、三级 ID 提纯、库内差量去重与定时自动差量同步
    from app.services.emby_sync import EmbyClient
    from app.services.scheduler import patrol_scheduler

    async def _mock_sys_info(self: EmbyClient):
        return {"server_name": "HomeEmby", "version": "4.8.10.0", "id": "emby_01", "operating_system": "Linux"}

    async def _mock_libs(self: EmbyClient):
        return [
            {"id": "lib_movies", "name": "电影", "collection_type": "movies", "locations": ["/media/movies"], "recommended": True},
            {"id": "lib_tv", "name": "剧集与动漫", "collection_type": "tvshows", "locations": ["/media/tv"], "recommended": True},
            {"id": "lib_music", "name": "无损音乐", "collection_type": "music", "locations": ["/media/music"], "recommended": False},
        ]

    async def _mock_items(self: EmbyClient, parent_ids=None, page_size=500):
        # 确认默认自动排除了 music 非影视媒体库
        assert parent_ids == ["lib_movies", "lib_tv"]
        return [
            # 已存在于 MediaDB 的作品 -> 应自动归入 already_in_db_count 跳过
            {"Id": "e1", "Name": "流浪地球2", "Type": "Movie", "ProductionYear": 2023, "ProviderIds": {"Tmdb": "842675"}},
            {"Id": "e2", "Name": "鬼灭之刃", "Type": "Series", "ProductionYear": 2019, "ProviderIds": {"tmdb": "85937"}},
            # 新增作品 1：直接通过 ProviderIds.Tmdb 提取
            {"Id": "e3", "Name": "寄生虫", "Type": "Movie", "ProductionYear": 2019, "ProviderIds": {"Tmdb": "496243"}},
            # 新增作品 2：ProviderIds 缺失，通过物理目录路径 [tmdbid=...] 二级提纯
            {
                "Id": "e4",
                "Name": "葬送的芙莉莲",
                "Type": "Series",
                "ProductionYear": 2023,
                "ProviderIds": {},
                "Path": "/115/nas/动漫/葬送的芙莉莲 (2023) [tmdbid=209867]",
            },
            # 无任何外部 ID 的家庭自拍视频 -> 自动跳过不报错不需人工审核
            {"Id": "e5", "Name": "家庭聚会录像", "Type": "Movie", "ProviderIds": {}, "Path": "/nas/home/party.mp4"},
        ]

    monkeypatch.setattr(EmbyClient, "fetch_system_info", _mock_sys_info)
    monkeypatch.setattr(EmbyClient, "fetch_libraries", _mock_libs)
    monkeypatch.setattr(EmbyClient, "fetch_top_level_items", _mock_items)

    # 保存 Emby 连接并开启定时自动差量同步
    cur_settings = (await client.get("/api/admin/settings", headers=admin_headers)).json()
    rt_cfg = cur_settings["runtime_config"]
    rt_cfg["emby"] = {
        "enabled": True,
        "base_url": "http://192.168.1.100:8096/web/index.html",
        "api_key": "emby_test_token_123",
        "selected_library_ids": [],
        "resolve_imdb_fallback": True,
        "auto_sync_enabled": True,
        "auto_sync_interval_hours": 12,
    }
    save_rt = await client.put("/api/admin/settings/runtime", headers=admin_headers, json=rt_cfg)
    assert save_rt.status_code == 200

    emby_test = await client.post("/api/admin/emby/test", headers=admin_headers)
    assert emby_test.status_code == 200 and emby_test.json()["ok"] is True
    assert len(emby_test.json()["libraries"]) == 3

    # 扫描差量：4 部有效（2 部已在库跳过，2 部新增：1 电影 + 1 剧集，1 部无 ID 跳过）
    emby_scan = await client.post("/api/admin/imports/emby/scan", headers=admin_headers)
    assert emby_scan.status_code == 200, emby_scan.text
    s_json = emby_scan.json()
    assert s_json["resolved_unique_total"] == 4
    assert s_json["already_in_db_count"] == 2
    assert s_json["new_count"] == 2 and s_json["new_movie_count"] == 1 and s_json["new_tv_count"] == 1
    assert s_json["skipped_no_id_count"] == 1
    assert s_json["extraction_stats"]["via_path_regex"] == 1

    # 验证定时调度器自动差量同步 Emby 新增作品（P0-5 要求 TMDB 已配置且 Worker 队列处于在线运行态才允许自动放行）
    cur_src_settings = (await client.get("/api/admin/settings", headers=admin_headers)).json()
    tmdb_src_cfg = ((cur_src_settings.get("sources_config") or {}).get("sources") or {}).get("tmdb") or {}
    tmdb_src_cfg["enabled"] = True
    tmdb_src_cfg["api_key"] = "e2e_tmdb_test_key_2026"
    save_tmdb = await client.patch(
        "/api/admin/settings/sources/tmdb",
        headers=admin_headers,
        json={"source_config": tmdb_src_cfg},
    )
    assert save_tmdb.status_code == 200

    patrol_scheduler._last_emby_sync_at = None
    task_queue._running = True
    try:
        sched_res = await patrol_scheduler.run_once(include_trending=False, include_emby=True)
    finally:
        task_queue._running = False
    assert sched_res["emby_sync"]["ok"] is True
    assert sched_res["emby_sync"]["enqueued"] == 2

    jobs_list = (await client.get("/api/admin/imports/jobs", headers=admin_headers)).json()
    assert any(j["source_format"] == "emby_auto" and j["total_count"] == 2 for j in jobs_list)

    # 11. 验证演职员跨作品全局复用（不重复建档、不重复下载保存头像）与非动漫严格屏蔽 Bangumi
    works_all = (await client.get("/api/admin/works", headers=admin_headers)).json()["items"]
    qyn_item = next(w for w in works_all if w["tmdb_id"] == 95519)
    dzt_item = next(w for w in works_all if w["tmdb_id"] == 90001)
    gm_item = next(w for w in works_all if w["tmdb_id"] == 85937)

    qyn_detail = (await client.get(f"/api/admin/works/{qyn_item['id']}", headers=admin_headers)).json()
    dzt_detail = (await client.get(f"/api/admin/works/{dzt_item['id']}", headers=admin_headers)).json()
    gm_detail = (await client.get(f"/api/admin/works/{gm_item['id']}", headers=admin_headers)).json()

    # 11a) 庆余年与大侦探共同演职员「张若昀」复用同一 person_id 与同一本地头像文件
    qyn_zry = next(c for c in qyn_detail["cast"] if c["name"] == "张若昀")
    dzt_zry = next(c for c in dzt_detail["cast"] if c["name"] == "张若昀")
    assert qyn_zry["person_id"] == dzt_zry["person_id"]
    assert qyn_zry["avatar_url"] == dzt_zry["avatar_url"] and qyn_zry["avatar_local"] is True

    # 11b) 非动漫（庆余年）不含任何 Bangumi ID / 评分 / 快照，且禁止绑定或单源重抓 Bangumi；动漫（鬼灭之刃）正常保留 Bangumi
    assert "bangumi_id" not in qyn_detail["external_ids"]
    assert "bangumi" not in qyn_detail["multi_ratings"]
    assert all(sn["source"] != "bangumi" for sn in qyn_detail["source_snapshots"])
    forbid_bind = await client.post(
        f"/api/admin/works/{qyn_item['id']}/external-links",
        headers=admin_headers,
        json={"season_number": -1, "source": "bangumi", "external_id": "999999", "lock": True},
    )
    assert forbid_bind.status_code == 400
    forbid_refresh = await client.post(
        f"/api/admin/works/{qyn_item['id']}/refresh",
        headers=admin_headers,
        json={"sources": ["bangumi"]},
    )
    assert forbid_refresh.status_code == 400
    assert gm_detail["external_ids"].get("bangumi_id") == "245665"
    assert any(sn["source"] == "bangumi" for sn in gm_detail["source_snapshots"])

    # 11c) 验证非动漫即时抓取入库：即使 NeoDB 返回了 bgm.tv 三次元链接，也不抓取、不保存、不展示任何 Bangumi 数据；且已有本地头像的演职员零重复下载
    from app.sources.bangumi import BangumiClient
    from app.sources.douban import DoubanClient
    from app.sources.neodb import NeoDBClient
    from app.sources.tmdb import TMDBClient
    import app.services.ingest as ingest_mod

    bgm_called = False
    avatar_download_pids: list[int] = []

    async def _fail_if_bgm_called(*args, **kwargs):
        nonlocal bgm_called
        bgm_called = True
        raise AssertionError("BangumiClient should never be called for non-anime works")

    orig_dl_avatar = ingest_mod.download_and_persist_person_avatar
    orig_dl_poster = ingest_mod.download_and_persist_poster

    async def _track_dl_avatar(person_id: int, source_url: str, sources_config: dict):
        avatar_download_pids.append(person_id)
        buf = io.BytesIO()
        Image.new("RGB", (120, 160), (40, 80, 160)).save(buf, format="JPEG")
        from app.services.poster_storage import save_person_avatar_bytes
        rel, _ = save_person_avatar_bytes(person_id, buf.getvalue())
        return rel

    async def _mock_dl_poster(media_type: str, tmdb_id: int, source_url: str, sources_config: dict):
        buf = io.BytesIO()
        Image.new("RGB", (200, 300), (20, 50, 100)).save(buf, format="JPEG")
        from app.services.poster_storage import save_poster_bytes
        rel, _ = save_poster_bytes(media_type, tmdb_id, buf.getvalue())
        return rel

    async def _mock_tmdb_tv(self: TMDBClient, tmdb_id: int):
        return {
            "id": tmdb_id,
            "name": "雪中悍刀行",
            "original_name": "雪中悍刀行",
            "first_air_date": "2021-12-15",
            "status": "Ended",
            "overview": "为逃避做隋珠公主的驸马，北椋世子徐凤年游历江湖。",
            "genres": [{"id": 18, "name": "剧情"}],
            "origin_country": ["CN"],
            "original_language": "zh",
            "episode_run_time": [45],
            "vote_average": 7.8,
            "vote_count": 88,
            "poster_path": "/xzhd.jpg",
            "seasons": [{"season_number": 1, "name": "第 1 季", "air_date": "2021-12-15", "episode_count": 38}],
            "external_ids": {"imdb_id": "tt15480110"},
            "networks": [{"name": "Tencent Video"}],
            "production_companies": [{"name": "New Classics Media"}],
            "alternative_titles": {
                "results": [
                    {"iso_3166_1": "CN", "title": "刀行天下"},
                    {"iso_3166_1": "VN", "title": "Tuyết Trung Hãn Đao Hành"},
                ]
            },
            "translations": {
                "translations": [
                    {"iso_639_1": "en", "iso_3166_1": "US", "data": {"name": "Sword Snow Stride"}},
                    {"iso_639_1": "th", "iso_3166_1": "TH", "data": {"name": "ดาบพิฆาตกลางหิมะ"}},
                    {"iso_639_1": "ja", "iso_3166_1": "JP", "data": {"name": "雪中悍刀行〜士子の剣〜"}},
                ]
            },
            "credits": {
                "crew": [
                    {"id": 5001, "name": "宋晓飞", "job": "Director", "profile_path": "/sxf.jpg"},
                    # TMDB 录入为英文倒装拼音 Juan Wang -> 应与豆瓣中文编剧「王倦」自动对齐合并为中文名并继承 tmdb_person_id
                    {"id": 200102, "name": "Juan Wang", "original_name": "Juan Wang", "job": "Screenplay", "profile_path": "/wj.jpg"},
                ],
                "cast": [
                    # 张若昀已在《庆余年》落盘本地头像，且 TMDB 为拼音角色名 Xu Fengnian -> 应采纳豆瓣中文角色「徐凤年」并复用头像
                    {"id": 1576341, "name": "张若昀", "original_name": "Zhang Ruoyun", "character": "Xu Fengnian", "profile_path": "/zry.jpg"},
                    {"id": 5002, "name": "李庚希", "original_name": "Teresa Li", "character": "Jiang Ni", "profile_path": "/lgx.jpg"},
                ],
            },
        }

    async def _mock_tmdb_season(self: TMDBClient, tmdb_id: int, season_number: int):
        return (
            {
                "season_number": 1,
                "name": "第 1 季",
                "air_date": "2021-12-15",
                "episodes": [{"episode_number": i, "name": f"第 {i} 集", "air_date": "2021-12-15", "episode_type": "standard"} for i in range(1, 39)],
            },
            None,
        )

    async def _mock_neodb_ext(self: NeoDBClient, external_url: str):
        # 模拟 NeoDB 返回了 Bangumi 三次元链接与豆瓣链接
        return {
            "uuid": "neo-xzhd-uuid",
            "title": "雪中悍刀行",
            "external_resources": [
                {"url": "https://movie.douban.com/subject/34941508/"},
                {"url": "https://bgm.tv/subject/362999"},
            ],
        }

    async def _mock_douban_subj(self: DoubanClient, douban_id: str, media_type: str = "tv"):
        raw_frodo = {
            "id": douban_id,
            "title": "雪中悍刀行",
            "episodes_count": 38,
            "durations": ["45分钟"],
            "genres": ["剧情", "武侠", "古装"],
            "countries": ["中国大陆"],
            "languages": ["汉语普通话"],
            "rating": {"value": 5.8, "count": 210000},
            "_rating_detail": {"stats": [0.122, 0.235, 0.420, 0.142, 0.081]},
            "_desc_map": {
                "导演": "宋晓飞",
                "编剧": "王倦",
                "播出": "腾讯视频",
                "IMDb": "tt15480110",
            },
            "_celebrities_detail": {
                "directors": [
                    {"id": "db_sxf", "name": "宋晓飞", "latin_name": "Xiaofei Song", "roles": ["摄影", "导演"], "avatar": {"large": "https://img3.doubanio.com/sxf.jpg"}},
                ],
                "actors": [
                    # 模拟演员李庚希生涯 roles 含有「导演」，绝不能被误判为本剧导演！
                    {"id": "db_zry", "name": "张若昀", "latin_name": "Ruoyun Zhang", "character": "饰 徐凤年", "roles": ["演员"], "avatar": {"large": "https://img3.doubanio.com/zry.jpg"}},
                    {"id": "db_lgx", "name": "李庚希", "latin_name": "Gengxi Li", "character": "饰 姜泥", "roles": ["演员", "导演"], "avatar": {"large": "https://img3.doubanio.com/lgx.jpg"}},
                ],
            },
        }
        return {
            "channel": "frodo",
            "raw": raw_frodo,
            "normalized": self.normalize_frodo(raw_frodo),
        }

    cur_src_cfg = (await client.get("/api/admin/settings", headers=admin_headers)).json()["sources_config"]
    cur_src_cfg["sources"]["tmdb"]["api_key"] = "mock_tmdb_key_for_test"
    await client.put("/api/admin/settings/sources", headers=admin_headers, json=cur_src_cfg)

    async def _mock_probe_candidates(self: TMDBClient, tmdb_id: int):
        if tmdb_id == 114621:
            return [
                {
                    "media_type": "tv",
                    "tmdb_id": 114621,
                    "title": "雪中悍刀行",
                    "original_title": "雪中悍刀行",
                    "year": "2021",
                    "scale": "1季 · 38集",
                    "overview": "为逃避做隋珠公主的驸马，北椋世子徐凤年游历江湖。",
                    "vote_average": 7.8,
                    "vote_count": 88,
                    "popularity": 42.5,
                    "poster_url": "https://image.tmdb.org/t/p/w185/xzhd.jpg",
                }
            ]
        if tmdb_id == 129:
            return [
                {
                    "media_type": "movie",
                    "tmdb_id": 129,
                    "title": "千与千寻",
                    "original_title": "千と千尋の神隠し",
                    "year": "2001",
                    "scale": "125分钟",
                    "overview": "千寻意外来到神灵世界。",
                    "vote_average": 8.5,
                    "vote_count": 16500,
                    "popularity": 115.0,
                    "poster_url": "https://image.tmdb.org/t/p/w185/qyx.jpg",
                },
                {
                    "media_type": "tv",
                    "tmdb_id": 129,
                    "title": "某同名编号老剧",
                    "original_title": "Some Classic Series",
                    "year": "1995",
                    "scale": "1季 · 12集",
                    "overview": "经典老剧简介。",
                    "vote_average": 7.1,
                    "vote_count": 25,
                    "popularity": 8.0,
                    "poster_url": "https://image.tmdb.org/t/p/w185/tv129.jpg",
                },
            ]
        return []

    monkeypatch.setattr(BangumiClient, "fetch_subject", _fail_if_bgm_called)
    monkeypatch.setattr(BangumiClient, "search_anime", _fail_if_bgm_called)
    monkeypatch.setattr(TMDBClient, "probe_media_candidates", _mock_probe_candidates)
    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _mock_tmdb_tv)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season", _mock_tmdb_season)
    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", _mock_neodb_ext)
    monkeypatch.setattr(DoubanClient, "fetch_subject", _mock_douban_subj)
    monkeypatch.setattr(ingest_mod, "download_and_persist_person_avatar", _track_dl_avatar)
    monkeypatch.setattr(ingest_mod, "download_and_persist_poster", _mock_dl_poster)

    # 无需传 media_type（默认 auto）：纯数字 ID 单命中时自动识别为 tv 并直通建档
    fetch_resp = await client.post(
        "/api/admin/works/fetch",
        headers=admin_headers,
        json={"raw_input": "114621", "wait_full": True},
    )
    assert fetch_resp.status_code == 200, fetch_resp.text
    assert fetch_resp.json()["ok"] is True and fetch_resp.json()["media_type"] == "tv"

    # 纯数字 ID 同时命中电影与剧集两个真实词条时，返回一键消歧候选列表
    ambig_resp = await client.post(
        "/api/admin/works/fetch",
        headers=admin_headers,
        json={"raw_input": "129", "wait_full": True},
    )
    assert ambig_resp.status_code == 200
    assert ambig_resp.json()["ambiguous"] is True and len(ambig_resp.json()["candidates"]) == 2

    # 粘贴 TMDB 官方链接无需探测，直接识别类型入库
    url_fetch_resp = await client.post(
        "/api/admin/works/fetch",
        headers=admin_headers,
        json={"raw_input": "https://www.themoviedb.org/tv/114621-sword-snow-stride", "wait_full": True},
    )
    assert url_fetch_resp.status_code == 200 and url_fetch_resp.json()["ok"] is True
    assert bgm_called is False
    xz_wid = fetch_resp.json()["work_id"]
    xz_detail = (await client.get(f"/api/admin/works/{xz_wid}", headers=admin_headers)).json()
    assert xz_detail["category_group"] == "tv" and xz_detail["sub_category"] == "国产剧"
    assert "bangumi_id" not in xz_detail["external_ids"]
    assert all(sn["source"] != "bangumi" for sn in xz_detail["source_snapshots"])
    # 验证导演绝不混入生涯带「导演」标签的演员李庚希，编剧自动合并中文名「王倦」，角色名为中文而非拼音，小语种翻译不混入又名，平台名完成中文化去重
    assert [d["name"] for d in xz_detail["directors"]] == ["宋晓飞"]
    assert [w["name"] for w in xz_detail["writers"]] == ["王倦"]
    assert xz_detail["studios"] == ["腾讯视频", "新丽电视"]
    assert "刀行天下" in xz_detail["aliases"]
    assert all(noise not in xz_detail["aliases"] for noise in ("Tuyết Trung Hãn Đao Hành", "ดาบพิฆาตกลางหิมะ", "雪中悍刀行〜士子の剣〜"))
    xz_zry = next(c for c in xz_detail["cast"] if c["name"] == "张若昀")
    xz_lgx = next(c for c in xz_detail["cast"] if c["name"] == "李庚希")
    assert xz_zry["role"] == "徐凤年" and xz_lgx["role"] == "姜泥"
    assert xz_zry["person_id"] == qyn_zry["person_id"]
    assert qyn_zry["person_id"] not in avatar_download_pids  # 已存在的演职员绝不重复下载保存头像！

    monkeypatch.setattr(ingest_mod, "download_and_persist_person_avatar", orig_dl_avatar)
    monkeypatch.setattr(ingest_mod, "download_and_persist_poster", orig_dl_poster)

    # 12. 验证管理员修改登录密码闭环（校验错误旧密码拦截、新旧密码相同拦截、修改成功后新密码登录生效）
    bad_old = await client.post(
        "/api/admin/auth/change-password",
        headers=admin_headers,
        json={"old_password": "wrong-password", "new_password": "new-secret-2026"},
    )
    assert bad_old.status_code == 400

    same_pwd = await client.post(
        "/api/admin/auth/change-password",
        headers=admin_headers,
        json={"old_password": "mediadb-admin", "new_password": "mediadb-admin"},
    )
    assert same_pwd.status_code == 400

    ok_pwd = await client.post(
        "/api/admin/auth/change-password",
        headers=admin_headers,
        json={"old_password": "mediadb-admin", "new_password": "new-secret-2026"},
    )
    assert ok_pwd.status_code == 200 and ok_pwd.json()["ok"] is True and ok_pwd.json().get("access_token")

    old_login = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "mediadb-admin"})
    assert old_login.status_code == 401

    new_login = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "new-secret-2026"})
    assert new_login.status_code == 200

    # 13. 清理演示样本
    clr = await client.delete("/api/admin/demo/clear", headers=admin_headers)
    assert clr.status_code == 200 and clr.json()["removed"] == 4

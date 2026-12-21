from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from app.core.cache import cache
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.queue import task_queue
from app.core.usage_buffer import usage_buffer
from app.db.init_db import init_database
from app.db.models import Episode, Person, Season, SourceSnapshot, Work, WorkCredit
from app.db.session import close_engine, configure_database, get_session_factory
from app.main import app
from app.services import fusion as fusion_mod
from app.services.search import sync_search_document


@pytest.fixture
async def v125_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "v125_test.db"
    data_dir = tmp_path / "data"
    db_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"

    monkeypatch.setenv("MEDIADB_DATABASE_URL", db_url)
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_MEILISEARCH_URL", "")
    get_settings.cache_clear()

    for src in ("tmdb", "douban", "bangumi", "neodb"):
        rate_circuit_manager.reset_circuit(src)

    await task_queue.stop()
    task_queue.clear()
    await cache.clear()
    usage_buffer.clear()
    await close_engine()
    configure_database(db_url)
    await init_database()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client, tmp_path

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


async def test_v125_credits_edit_lock_search_and_shared_person_isolation(v125_env):
    """
    验证「基础资料修改」演职员编目：
    1. 支持增删改导演、编剧、主演与饰演角色，并自动锁定 credits；
    2. 修改多作品共享影人行姓名时自动隔离，绝不污染其他作品的演员表；
    3. 修改后自动同步本地检索索引（按新导演/新演员/新角色名可搜到）；
    4. 无变更重提不空转 data_version，锁定后防重抓覆盖，解锁后恢复上游融合。
    """
    client, _ = v125_env
    headers = await _login_admin(client)

    async with get_session_factory()() as session:
        shared_actor = Person(name="胡歌", original_name="Hu Ge", tmdb_person_id=88001)
        session.add(shared_actor)
        await session.flush()

        w_a = Work(media_type="movie", tmdb_id=925001, title="繁花电影版")
        w_b = Work(media_type="movie", tmdb_id=925002, title="琅琊榜电影版")
        session.add_all([w_a, w_b])
        await session.flush()

        session.add_all(
            [
                WorkCredit(work_id=w_a.id, person_id=shared_actor.id, credit_type="cast", role_name="饰 阿宝", display_order=0),
                WorkCredit(work_id=w_b.id, person_id=shared_actor.id, credit_type="cast", role_name="饰 梅长苏", display_order=0),
                SourceSnapshot(
                    work_id=w_a.id,
                    season_number=-1,
                    source="tmdb",
                    external_id="925001",
                    normalized_data={
                        "title": "繁花电影版",
                        "credits": [
                            {"credit_type": "cast", "name": "胡歌", "original_name": "Hu Ge", "role_name": "阿宝", "tmdb_person_id": 88001, "display_order": 0}
                        ],
                    },
                ),
            ]
        )
        await sync_search_document(session, w_a)
        await sync_search_document(session, w_b)
        await session.commit()
        work_a_id, work_b_id, shared_pid = w_a.id, w_b.id, shared_actor.id

    # 空姓名校验 -> 422
    r_invalid = await client.patch(
        f"/api/admin/works/{work_a_id}",
        headers=headers,
        json={"updates": {"credits": [{"credit_type": "director", "name": "   ", "role_name": "导演"}]}},
    )
    assert r_invalid.status_code == 422

    # 在作品 A 中把共享演员行改为“游本昌”，并新增导演“王家卫”与编剧“秦雯”
    credits_payload = [
        {"person_id": None, "credit_type": "director", "name": "王家卫", "original_name": "Wong Kar-wai", "role_name": "导演"},
        {"person_id": None, "credit_type": "writer", "name": "秦雯", "original_name": "", "role_name": "编剧"},
        {"person_id": shared_pid, "credit_type": "cast", "name": "游本昌", "original_name": "You Benchang", "role_name": "饰 爷叔"},
    ]
    r_patch = await client.patch(
        f"/api/admin/works/{work_a_id}",
        headers=headers,
        json={"updates": {"credits": credits_payload}},
    )
    assert r_patch.status_code == 200, r_patch.text
    assert "credits" in r_patch.json()["changed_fields"]
    assert r_patch.json()["field_locks"].get("credits") is True
    ver_after_edit = r_patch.json()["data_version"]

    # 核验作品 A 新演职员已生效，且作品 B 的共享演员“胡歌”完全不受污染
    detail_a = (await client.get(f"/api/admin/works/{work_a_id}", headers=headers)).json()
    assert [d["name"] for d in detail_a["directors"]] == ["王家卫"]
    assert [w["name"] for w in detail_a["writers"]] == ["秦雯"]
    assert [(c["name"], c["role"]) for c in detail_a["cast"]] == [("游本昌", "饰 爷叔")]

    detail_b = (await client.get(f"/api/admin/works/{work_b_id}", headers=headers)).json()
    assert [(c["name"], c["role"]) for c in detail_b["cast"]] == [("胡歌", "饰 梅长苏")]

    # 本地搜索索引已同步新演职员与角色名
    for kw in ("王家卫", "游本昌", "爷叔"):
        r_search = await client.get(f"/api/admin/works?q={kw}", headers=headers)
        assert r_search.status_code == 200
        assert any(it["id"] == work_a_id for it in r_search.json()["items"]), f"搜索 {kw} 应命中作品 A"

    # 相同演职员重复提交不空转递增 data_version
    r_noop = await client.patch(
        f"/api/admin/works/{work_a_id}",
        headers=headers,
        json={"updates": {"credits": credits_payload}},
    )
    assert r_noop.status_code == 200
    assert r_noop.json()["changed_fields"] == []
    assert r_noop.json()["data_version"] == ver_after_edit

    # 锁定期间重跑多源融合不会覆盖人工演职员
    async with get_session_factory()() as session:
        w_obj = await session.get(Work, work_a_id)
        await fusion_mod.fuse_work_from_snapshots(session, w_obj)
        await session.commit()

    detail_a_locked = (await client.get(f"/api/admin/works/{work_a_id}", headers=headers)).json()
    assert [c["name"] for c in detail_a_locked["cast"]] == ["游本昌"]

    # 解锁 credits 后重跑融合，自动恢复上游演职员
    r_unlock = await client.patch(
        f"/api/admin/works/{work_a_id}",
        headers=headers,
        json={"updates": {}, "lock_updated_fields": False, "unlock_fields": ["credits"]},
    )
    assert r_unlock.status_code == 200
    assert not r_unlock.json()["field_locks"].get("credits")

    async with get_session_factory()() as session:
        w_obj = await session.get(Work, work_a_id)
        await fusion_mod.fuse_work_from_snapshots(session, w_obj)
        await session.commit()

    detail_a_restored = (await client.get(f"/api/admin/works/{work_a_id}", headers=headers)).json()
    assert [c["name"] for c in detail_a_restored["cast"]] == ["胡歌"]


async def test_v125_standalone_release_year_episode_exact_time_and_raw_snapshots(v125_env):
    """
    验证：
    1. 无具体首播月日时可独立编辑并锁定 release_year，且锁定后修改 first_air_date 不误覆盖年份；
    2. 分集支持直接写入东八区 HH:mm 精确播出时刻（episode_air_timestamp）及清空降级为日期精度；
    3. 快照接口默认轻量返回规范化全字段，传 include_raw=true 按需返回完整 raw_payload。
    """
    client, _ = v125_env
    headers = await _login_admin(client)

    async with get_session_factory()() as session:
        w = Work(media_type="tv", tmdb_id=925010, title="未定月日新番")
        session.add(w)
        await session.flush()
        s1 = Season(work_id=w.id, season_number=1, season_name="第1季", total_episodes=12)
        session.add(s1)
        session.add(Episode(work_id=w.id, season_number=1, episode_number=1, episode_title="第1话", is_regular=True))
        session.add(
            SourceSnapshot(
                work_id=w.id,
                season_number=-1,
                source="douban",
                external_id="36000001",
                normalized_data={"title": "未定月日新番", "year": 2026},
                raw_payload={"id": "36000001", "raw_vendor_field": "douban_raw_ok"},
            )
        )
        await session.commit()
        work_id = w.id

    # 1. 独立编辑 release_year
    r_bad_yr = await client.patch(
        f"/api/admin/works/{work_id}",
        headers=headers,
        json={"updates": {"release_year": 9999}},
    )
    assert r_bad_yr.status_code == 422

    r_yr = await client.patch(
        f"/api/admin/works/{work_id}",
        headers=headers,
        json={"updates": {"release_year": 2026}},
    )
    assert r_yr.status_code == 200
    assert r_yr.json()["field_locks"].get("release_year") is True

    # release_year 已锁定时，单独修改 first_air_date 不会强行篡改已锁年份
    r_date = await client.patch(
        f"/api/admin/works/{work_id}",
        headers=headers,
        json={"updates": {"first_air_date": "2025-10-01"}},
    )
    assert r_date.status_code == 200
    detail = (await client.get(f"/api/admin/works/{work_id}", headers=headers)).json()
    assert detail["release_year"] == 2026
    assert detail["first_air_date"] == "2025-10-01"

    # 2. 分集精确播出时刻 HH:mm 写入与清空
    r_ep_ts = await client.patch(
        f"/api/admin/works/{work_id}/episodes/1/1",
        headers=headers,
        json={
            "updates": {
                "episode_air_date": "2026-12-25",
                "episode_air_timestamp": "2026-12-25T20:30:00+08:00",
            }
        },
    )
    assert r_ep_ts.status_code == 200, r_ep_ts.text
    ep_data = r_ep_ts.json()["episode"]
    assert ep_data["episode_air_date"] == "2026-12-25"
    assert ep_data["episode_air_time_precision"] == "exact"
    assert ep_data["episode_air_timestamp"].startswith("2026-12-25T20:30:00+08:00")
    assert ep_data["field_locks"].get("episode_air_timestamp") is True

    r_ep_clear_ts = await client.patch(
        f"/api/admin/works/{work_id}/episodes/1/1",
        headers=headers,
        json={"updates": {"episode_air_timestamp": None}},
    )
    assert r_ep_clear_ts.status_code == 200
    assert r_ep_clear_ts.json()["episode"]["episode_air_timestamp"] is None
    assert r_ep_clear_ts.json()["episode"]["episode_air_time_precision"] == "date"

    # 3. 快照默认不含 raw_payload，include_raw=true 按需返回完整 raw_payload
    r_snap_light = await client.get(f"/api/admin/works/{work_id}/snapshots", headers=headers)
    assert r_snap_light.status_code == 200
    sn0 = r_snap_light.json()["source_snapshots"][0]
    assert sn0["has_raw_payload"] is True
    assert "raw_payload" not in sn0

    r_snap_raw = await client.get(f"/api/admin/works/{work_id}/snapshots?include_raw=true", headers=headers)
    assert r_snap_raw.status_code == 200
    sn_raw = r_snap_raw.json()["source_snapshots"][0]
    assert sn_raw["raw_payload"]["raw_vendor_field"] == "douban_raw_ok"

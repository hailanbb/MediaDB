from __future__ import annotations

import asyncio
import builtins
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import symtable
import threading

import httpx
from PIL import Image
import pytest
from sqlalchemy import event, select, text

from app.core.cache import cache
from app.core.config import PROJECT_ROOT, get_settings
from app.core.queue import PriorityTaskQueue, TaskPriority, task_queue
from app.db.init_db import CURRENT_SCHEMA_VERSION, init_database
from app.db.maintenance import (
    backfill_work_categories,
    cleanup_legacy_data,
    create_online_sqlite_backup,
    merge_duplicate_people,
    verify_backup_restore,
)
from app.db.models import (
    Episode,
    IngestJob,
    IngestJobItem,
    Person,
    Season,
    Work,
    WorkChangeLog,
    WorkCredit,
    utcnow,
)
from app.db.session import close_engine, configure_database, get_engine, get_session_factory
from app.main import app
from app.services import fusion as fusion_mod
from app.services import ingest as ingest_mod
from app.services.fusion import fuse_work_from_snapshots, prune_change_log, record_work_change, upsert_source_snapshot
from app.services.ingest_jobs import (
    _claim_items_tx,
    _settle_items_tx,
    process_ingest_target,
    recover_pending_ingest_items,
)
from app.services.scheduler import patrol_scheduler

API_KEY = "md_dev_mediaflow_key_2026"


@pytest.fixture()
async def env_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "p0_test.db"
    db_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", db_url)
    get_settings.cache_clear()
    await cache.clear()
    await task_queue.stop()
    task_queue.clear()
    await close_engine()
    configure_database(db_url)
    await init_database()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as ac:
        yield ac, db_file, db_url

    await task_queue.stop()
    task_queue.clear()
    await close_engine()
    get_settings.cache_clear()


async def _login_admin(client: httpx.AsyncClient) -> dict[str, str]:
    resp = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "mediadb-admin"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


# ==================== 静态检查：杜绝未定义名称 ====================

def test_p0_a_no_undefined_names_in_backend():
    allowed_builtins = set(dir(builtins)) | {
        "__name__", "__file__", "__doc__", "__package__", "__spec__",
        "__annotations__", "__builtins__", "__class__",
    }

    def _scan_table(tbl: symtable.SymbolTable, outer_bound: set[str], path: Path) -> list[tuple[str, str, int, str]]:
        local_bound = set(outer_bound)
        for sym in tbl.get_symbols():
            if sym.is_assigned() or sym.is_imported() or sym.is_parameter() or sym.is_namespace():
                local_bound.add(sym.get_name())
        issues: list[tuple[str, str, int, str]] = []
        for sym in tbl.get_symbols():
            if sym.is_referenced() and not (
                sym.is_assigned() or sym.is_imported() or sym.is_parameter() or sym.is_namespace()
            ):
                name = sym.get_name()
                if name not in local_bound and name not in allowed_builtins:
                    issues.append((str(path), tbl.get_name(), tbl.get_lineno(), name))
        for child in tbl.get_children():
            issues.extend(_scan_table(child, local_bound, path))
        return issues

    all_issues: list[tuple[str, str, int, str]] = []
    for py_file in sorted((PROJECT_ROOT / "backend" / "app").rglob("*.py")):
        src = py_file.read_text(encoding="utf-8")
        st = symtable.symtable(src, str(py_file), "exec")
        all_issues.extend(_scan_table(st, set(), py_file))

    assert all_issues == [], f"发现未定义名称: {all_issues}"


# ==================== 工作包 A：四类编辑恢复与字段锁双向保护 ====================

@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("media_type", "tmdb_id", "new_title"),
    [
        ("movie", 842675, "流浪地球2·修订版"),
        ("tv", 95519, "庆余年·修订版"),
        ("tv", 90001, "大侦探·修订版"),
        ("tv", 85937, "鬼灭之刃·修订版"),
    ],
)
async def test_p0_a_edit_title_all_four_categories(env_client, media_type: str, tmdb_id: int, new_title: str):
    client, _, _ = env_client
    headers = await _login_admin(client)
    load_resp = await client.post("/api/admin/demo/load", headers=headers)
    assert load_resp.status_code == 200

    # 先预热 v1 缓存，确保编辑后缓存失效
    pre_v1 = await client.get(f"/api/v1/works/{media_type}/{tmdb_id}?api_key={API_KEY}")
    assert pre_v1.status_code == 200
    old_ver = pre_v1.json()["data_version"]

    works = (await client.get("/api/admin/works", headers=headers)).json()["items"]
    target = next(w for w in works if w["media_type"] == media_type and w["tmdb_id"] == tmdb_id)

    patch_resp = await client.patch(
        f"/api/admin/works/{target['id']}",
        headers=headers,
        json={"updates": {"title": new_title}, "lock_updated_fields": True},
    )
    assert patch_resp.status_code == 200, patch_resp.text
    pj = patch_resp.json()
    assert pj["ok"] is True
    assert pj["field_locks"] == {"title": True}
    assert pj["data_version"] > old_ver

    # 回读管理端详情与 v1 接口（缓存已刷新）
    detail = (await client.get(f"/api/admin/works/{target['id']}", headers=headers)).json()
    assert detail["title"] == new_title
    assert detail["field_locks"] == {"title": True}

    post_v1 = (await client.get(f"/api/v1/works/{media_type}/{tmdb_id}?api_key={API_KEY}")).json()
    assert post_v1["title"] == new_title
    assert post_v1["data_version"] == pj["data_version"]

    # 搜索索引同步更新
    search_resp = (await client.get(f"/api/v1/search?q={new_title}&api_key={API_KEY}")).json()
    assert any(it["tmdb_id"] == tmdb_id and it["title"] == new_title for it in search_resp["items"])


@pytest.mark.asyncio
async def test_p0_a_category_and_episode_locks_survive_fusion_restart_and_unlock(env_client):
    client, _, _ = env_client
    headers = await _login_admin(client)
    await client.post("/api/admin/demo/load", headers=headers)

    works = (await client.get("/api/admin/works", headers=headers)).json()["items"]
    qyn = next(w for w in works if w["tmdb_id"] == 95519)
    gm = next(w for w in works if w["tmdb_id"] == 85937)

    # 1. 将国产剧《庆余年》的 sub_category 锁为“纪录片”
    lock_sub = await client.patch(
        f"/api/admin/works/{qyn['id']}",
        headers=headers,
        json={"updates": {"sub_category": "纪录片"}, "lock_updated_fields": True},
    )
    assert lock_sub.status_code == 200
    assert lock_sub.json()["field_locks"] == {"sub_category": True}

    # 仅改片名时，不应改写已锁定的 sub_category
    edit_title = await client.patch(
        f"/api/admin/works/{qyn['id']}",
        headers=headers,
        json={"updates": {"title": "庆余年（精校）"}, "lock_updated_fields": True},
    )
    assert edit_title.status_code == 200

    # 重启初始化与重抓融合均不得覆写已锁定的 sub_category
    await init_database()
    factory = get_session_factory()
    async with factory() as session:
        w_qyn = await session.get(Work, qyn["id"])
        assert w_qyn is not None
        await fuse_work_from_snapshots(session, w_qyn)
        await session.commit()
        assert w_qyn.sub_category == "纪录片"
        assert w_qyn.field_locks.get("sub_category") is True

    # 单独解锁 sub_category 不应空转版本号；再次融合后恢复“国产剧”
    ver_before_unlock = (await client.get(f"/api/admin/works/{qyn['id']}", headers=headers)).json()["data_version"]
    unlock_resp = await client.patch(
        f"/api/admin/works/{qyn['id']}",
        headers=headers,
        json={"updates": {}, "lock_updated_fields": False, "unlock_fields": ["sub_category"]},
    )
    assert unlock_resp.status_code == 200
    assert "sub_category" not in unlock_resp.json()["field_locks"]
    assert unlock_resp.json()["data_version"] == ver_before_unlock

    async with factory() as session:
        w_qyn = await session.get(Work, qyn["id"])
        assert w_qyn is not None
        await fuse_work_from_snapshots(session, w_qyn)
        await session.commit()
        assert w_qyn.sub_category == "国产剧"

    # 2. 只改季名仅锁 season_name，不锁 total_episodes；后续快照更新总集数可自动生效
    patch_season = await client.patch(
        f"/api/admin/works/{qyn['id']}/seasons/1",
        headers=headers,
        json={"updates": {"season_name": "第一季·范闲入京"}, "lock_updated_fields": True},
    )
    assert patch_season.status_code == 200
    assert patch_season.json()["field_locks"] == {"season_name": True}

    async with factory() as session:
        w_qyn = await session.get(Work, qyn["id"])
        assert w_qyn is not None
        await upsert_source_snapshot(
            session, w_qyn.id, "tmdb", {"season_name": "上游改名", "total_episodes": 48}, {"test": True}, season_number=1
        )
        await upsert_source_snapshot(
            session, w_qyn.id, "douban", {"season_name": "上游改名", "total_episodes": 48}, {"test": True}, season_number=1
        )
        await fuse_work_from_snapshots(session, w_qyn)
        await session.commit()
        s1_after = await session.scalar(select(Season).where(Season.work_id == w_qyn.id, Season.season_number == 1))
        assert s1_after is not None
        assert s1_after.season_name == "第一季·范闲入京"  # 已锁季名保持
        assert s1_after.total_episodes == 48  # 未锁总集数成功自动更新

    # 3. 单独将分集 episode_type 锁为 finale，写入含 standard 的 S1 快照后融合，必须保持 finale 不被重置
    async with factory() as session:
        await upsert_source_snapshot(
            session,
            gm["id"],
            "tmdb",
            {
                "season_name": "灶门炭治郎 立志篇",
                "total_episodes": 26,
                "episodes": [
                    {"episode_number": 1, "episode_title": "第 1 话：残酷", "is_regular": True, "episode_type": "standard"}
                ],
            },
            {"test": True},
            season_number=1,
            external_id="85937:S1",
        )
        await session.commit()

    patch_ep = await client.patch(
        f"/api/admin/works/{gm['id']}/episodes/1/1",
        headers=headers,
        json={"updates": {"episode_type": "finale"}, "lock_updated_fields": True},
    )
    assert patch_ep.status_code == 200
    assert patch_ep.json()["field_locks"] == {"episode_type": True}

    async with factory() as session:
        w_gm = await session.get(Work, gm["id"])
        assert w_gm is not None
        await fuse_work_from_snapshots(session, w_gm)
        await session.commit()
        ep1 = await session.scalar(
            select(Episode).where(Episode.work_id == gm["id"], Episode.season_number == 1, Episode.episode_number == 1)
        )
        assert ep1 is not None
        assert ep1.episode_type == "finale"
        assert ep1.is_regular is True
        assert ep1.field_locks.get("episode_type") is True

    # 矛盾组合（is_regular=False + episode_type=finale）或与已锁字段冲突均返回 422 且不增版本
    ver_gm = (await client.get(f"/api/admin/works/{gm['id']}", headers=headers)).json()["data_version"]
    bad_combo = await client.patch(
        f"/api/admin/works/{gm['id']}/episodes/1/2",
        headers=headers,
        json={"updates": {"is_regular": False, "episode_type": "finale"}, "lock_updated_fields": True},
    )
    assert bad_combo.status_code == 422

    conflict_with_lock = await client.patch(
        f"/api/admin/works/{gm['id']}/episodes/1/1",
        headers=headers,
        json={"updates": {"is_regular": False}, "lock_updated_fields": True},
    )
    assert conflict_with_lock.status_code == 422

    # 解锁 episode_type 后再次融合，恢复 standard
    await client.patch(
        f"/api/admin/works/{gm['id']}/episodes/1/1",
        headers=headers,
        json={"updates": {}, "lock_updated_fields": False, "unlock_fields": ["episode_type"]},
    )
    assert (await client.get(f"/api/admin/works/{gm['id']}", headers=headers)).json()["data_version"] == ver_gm

    async with factory() as session:
        w_gm = await session.get(Work, gm["id"])
        assert w_gm is not None
        await fuse_work_from_snapshots(session, w_gm)
        await session.commit()
        ep1 = await session.scalar(
            select(Episode).where(Episode.work_id == gm["id"], Episode.season_number == 1, Episode.episode_number == 1)
        )
        assert ep1 is not None and ep1.episode_type == "standard"


@pytest.mark.asyncio
async def test_p0_a_invalid_inputs_rejected_without_version_bump(env_client):
    client, _, _ = env_client
    headers = await _login_admin(client)
    await client.post("/api/admin/demo/load", headers=headers)

    works = (await client.get("/api/admin/works", headers=headers)).json()["items"]
    qyn = next(w for w in works if w["tmdb_id"] == 95519)
    before = (await client.get(f"/api/admin/works/{qyn['id']}", headers=headers)).json()

    invalid_payloads = [
        {"updates": {"title": "   "}},
        {"updates": {"first_air_date": "not-a-date"}},
        {"updates": {"community_rating": 12.5}},
        {"updates": {"category_group": "tv", "sub_category": "日本番剧"}},
        {"updates": {"category_group": "anime", "is_anime": False}},
        {"updates": {"unknown_col": "abc"}},
    ]
    for payload in invalid_payloads:
        r = await client.patch(f"/api/admin/works/{qyn['id']}", headers=headers, json=payload)
        assert r.status_code == 422, f"Expected 422 for {payload}, got {r.status_code}: {r.text}"

    bad_season = await client.patch(
        f"/api/admin/works/{qyn['id']}/seasons/1",
        headers=headers,
        json={"updates": {"total_episodes": -5}},
    )
    assert bad_season.status_code == 422

    after = (await client.get(f"/api/admin/works/{qyn['id']}", headers=headers)).json()
    assert after["data_version"] == before["data_version"]
    assert after["title"] == before["title"]


# ==================== 工作包 B：可靠变更流、游标过期、原子发布与防空转 ====================

@pytest.mark.asyncio
async def test_p0_b_delete_replay_pagination_and_cursor_expired(env_client):
    client, _, _ = env_client
    headers = await _login_admin(client)
    factory = get_session_factory()

    async def _create_work(mt: str, tid: int, title: str) -> int:
        async with factory() as session:
            w = Work(media_type=mt, tmdb_id=tid, title=title, sync_status="ready")
            session.add(w)
            await session.flush()
            await record_work_change(session, w, "ingest", f"create {mt}:{tid}")
            await session.commit()
            return int(w.id)

    w1_id = await _create_work("tv", 10001, "作品一")
    w2_id = await _create_work("tv", 10002, "作品二")

    c1 = (await client.get(f"/api/v1/changes?since_seq=0&api_key={API_KEY}")).json()
    assert c1["latest_seq"] == 2 and c1["next_seq"] == 2 and c1["cursor_expired"] is False
    assert [x["seq"] for x in c1["changes"]] == [1, 2]

    # 删除最新项（作品二）：游标严禁回退，必须写入 deleted 事件
    del_latest = await client.delete(f"/api/admin/works/{w2_id}", headers=headers)
    assert del_latest.status_code == 200 and del_latest.json()["deleted_seq"] == 3

    # 新增作品三：不得复用 seq=2，必须分配 seq=4
    w3_id = await _create_work("tv", 10003, "作品三")
    assert w3_id > 0

    c2 = (await client.get(f"/api/v1/changes?since_seq=2&api_key={API_KEY}")).json()
    assert c2["latest_seq"] == 4 and c2["next_seq"] == 4 and c2["cursor_expired"] is False
    assert [(x["seq"], x["action"], x["tmdb_id"]) for x in c2["changes"]] == [
        (3, "deleted", 10002),
        (4, "upsert", 10003),
    ]

    # 删除中间/较早项（作品一）并重建作品二
    del_mid = await client.delete(f"/api/admin/works/{w1_id}", headers=headers)
    assert del_mid.status_code == 200 and del_mid.json()["deleted_seq"] == 5
    await _create_work("tv", 10002, "作品二·重建")

    # 按 limit=2 分页重放全量变更流，核对与全库快照集合+版本号 100% 一致
    cursor = 0
    replayed: dict[tuple[str, int], int] = {}
    pages = 0
    while True:
        page = (await client.get(f"/api/v1/changes?since_seq={cursor}&limit=2&api_key={API_KEY}")).json()
        assert page["cursor_expired"] is False
        pages += 1
        for ev in page["changes"]:
            key = (ev["media_type"], int(ev["tmdb_id"]))
            if ev["action"] == "deleted":
                replayed.pop(key, None)
            else:
                replayed[key] = int(ev["data_version"])
        cursor = page["next_seq"]
        if not page["has_more"]:
            break
    assert pages >= 3 and cursor == 6

    async with factory() as session:
        db_active = {
            (w.media_type, int(w.tmdb_id)): int(w.data_version)
            for w in (await session.scalars(select(Work))).all()
        }
    assert replayed == db_active

    # 清理前 3 条日志 -> 测试游标早于保留窗口与游标超前
    async with factory() as session:
        pruned = await prune_change_log(session, 3)
        await session.commit()
    assert pruned == 3

    behind = (await client.get(f"/api/v1/changes?since_seq=1&api_key={API_KEY}")).json()
    assert behind["cursor_expired"] is True
    assert behind["cursor_expired_reason"] == "cursor_behind_retention"
    assert behind["earliest_available_seq"] == 4

    exact_edge = (await client.get(f"/api/v1/changes?since_seq=3&api_key={API_KEY}")).json()
    assert exact_edge["cursor_expired"] is False
    assert [x["seq"] for x in exact_edge["changes"]] == [4, 5, 6]

    ahead = (await client.get(f"/api/v1/changes?since_seq=999&api_key={API_KEY}")).json()
    assert ahead["cursor_expired"] is True
    assert ahead["cursor_expired_reason"] == "cursor_ahead_of_latest"


@pytest.mark.asyncio
async def test_p0_b_no_noop_version_bump_cross_day_and_atomic_assets(env_client, monkeypatch: pytest.MonkeyPatch):
    client, _, _ = env_client
    headers = await _login_admin(client)
    await client.post("/api/admin/demo/load", headers=headers)

    factory = get_session_factory()
    async with factory() as session:
        w = await session.scalar(select(Work).where(Work.tmdb_id == 90001))
        assert w is not None
        # 为测试跨日已播数变化，插入一集未来 2 天播出的正片
        future_day = date.today() + timedelta(days=2)
        session.add(
            Episode(
                work_id=w.id,
                season_number=1,
                episode_number=9,
                episode_title="第 9 期",
                episode_air_date=future_day,
                is_regular=True,
                episode_type="standard",
            )
        )
        await session.commit()

    # 首次补齐（无匹配来源）：写入新集统计变化后稳定
    res1 = await ingest_mod.enrich_work_full("tv", 90001, sources_filter=[])
    ver_after_1 = res1["data_version"]

    # 连续两次同日重复补齐（无新源、无业务字段变化）：版本绝不空转！
    res2 = await ingest_mod.enrich_work_full("tv", 90001, sources_filter=[])
    res3 = await ingest_mod.enrich_work_full("tv", 90001, sources_filter=[])
    assert res2["metadata_changed"] is False and res2["data_version"] == ver_after_1
    assert res3["metadata_changed"] is False and res3["data_version"] == ver_after_1

    # 模拟跨日（东八区日期推进到未来 3 天后）：已播正片数增加，必须触发版本递增与变更事件！
    monkeypatch.setattr(fusion_mod, "today_cst", lambda: future_day + timedelta(days=1))
    res4 = await ingest_mod.enrich_work_full("tv", 90001, sources_filter=[])
    assert res4["metadata_changed"] is True
    assert res4["data_version"] > ver_after_1

    # 验证元数据与版本原子提交早于海报下载，且海报替换独立发出 assets 事件
    observed_mid_download: dict[str, int | str] = {}

    async def _slow_poster_download(media_type: str, tmdb_id: int, source_url: str, sources_config: dict):
        # 此时海报尚未落盘，但元数据融合、sync_status 与 data_version 必须已经原子可见
        async with factory() as read_sess:
            rw = await read_sess.scalar(select(Work).where(Work.media_type == media_type, Work.tmdb_id == tmdb_id))
            assert rw is not None
            latest_log = await read_sess.scalar(
                select(WorkChangeLog)
                .where(WorkChangeLog.media_type == media_type, WorkChangeLog.tmdb_id == tmdb_id)
                .order_by(WorkChangeLog.seq.desc())
                .limit(1)
            )
            observed_mid_download["sync_status"] = rw.sync_status
            observed_mid_download["work_ver"] = int(rw.data_version)
            observed_mid_download["log_seq"] = int(latest_log.seq) if latest_log else 0
        buf = io.BytesIO()
        Image.new("RGB", (180, 260), color=(30, 64, 175)).save(buf, format="PNG")
        from app.services.poster_storage import save_poster_bytes
        rel, _ = save_poster_bytes(media_type, tmdb_id, buf.getvalue())
        return rel

    async with factory() as session:
        w = await session.scalar(select(Work).where(Work.tmdb_id == 90001))
        assert w is not None
        w.sync_status = "enriching"
        w.poster_source_url = "https://example.com/new_poster.png"
        w.poster_local_path = None
        await session.commit()

    monkeypatch.setattr(ingest_mod, "download_and_persist_poster", _slow_poster_download)
    res5 = await ingest_mod.enrich_work_full("tv", 90001, sources_filter=[], force_download_posters=True)
    assert observed_mid_download["sync_status"] == "ready"
    assert observed_mid_download["work_ver"] == observed_mid_download["log_seq"]
    assert res5["assets_changed"] is True
    assert res5["data_version"] > int(observed_mid_download["work_ver"])


@pytest.mark.asyncio
async def test_p0_b_concurrent_reverse_order_commits_never_skip_events(env_client):
    client, _, _ = env_client
    factory = get_session_factory()

    async with factory() as s:
        w1 = Work(media_type="tv", tmdb_id=20001, title="并发甲", sync_status="ready")
        w2 = Work(media_type="tv", tmdb_id=20002, title="并发乙", sync_status="ready")
        s.add_all([w1, w2])
        await s.commit()
        id1, id2 = int(w1.id), int(w2.id)

    tx1_started = asyncio.Event()
    tx2_committed = asyncio.Event()

    async def _tx1_slow():
        # tx1 先开始读事务，等待 tx2 提交后再写入并分配变更序号提交（逆序提交）
        async with factory() as s1:
            w = await s1.get(Work, id1)
            assert w is not None
            tx1_started.set()
            await tx2_committed.wait()
            w.title = "并发甲·更新"
            await record_work_change(s1, w, "manual_edit", "tx1")
            await s1.commit()

    async def _tx2_fast():
        await tx1_started.wait()
        async with factory() as s2:
            w = await s2.get(Work, id2)
            assert w is not None
            w.title = "并发乙·更新"
            await record_work_change(s2, w, "manual_edit", "tx2")
            await s2.commit()
            tx2_committed.set()

    seen_ids: list[int] = []
    seen_seqs: list[int] = []
    cursor = 0

    async def _poll_once():
        nonlocal cursor
        resp = (await client.get(f"/api/v1/changes?since_seq={cursor}&api_key={API_KEY}")).json()
        for ev in resp["changes"]:
            seen_seqs.append(int(ev["seq"]))
            seen_ids.append(int(ev["tmdb_id"]))
        cursor = int(resp["next_seq"])

    async def _consumer():
        for _ in range(15):
            await _poll_once()
            await asyncio.sleep(0.01)

    await asyncio.gather(_tx1_slow(), _tx2_fast(), _consumer())
    await _poll_once()

    assert seen_seqs == [1, 2]
    assert set(seen_ids) == {20001, 20002}
    assert seen_ids[0] == 20002 and seen_ids[1] == 20001


# ==================== 工作包 C：导入持久化、崩溃恢复、并发精确计数与部分成功 ====================

@pytest.mark.asyncio
async def test_p0_c_crash_recovery_before_and_after_claim_and_idempotent_settle(env_client, monkeypatch: pytest.MonkeyPatch):
    client, _, db_url = env_client
    fetched_calls: list[tuple[str, int]] = []

    async def _mock_enrich(media_type: str, tmdb_id: int, **kwargs):
        fetched_calls.append((media_type, tmdb_id))
        return {
            "tmdb_id": tmdb_id,
            "media_type": media_type,
            "fetched_sources": ["tmdb"],
            "errors": {},
            "failed_seasons": {},
            "enrichment_complete": True,
            "data_available": True,
            "sync_status": "ready",
            "data_version": 1,
        }

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _mock_enrich)

    # 1. 投递 2 项任务但未启动消费即模拟进程崩溃退出（内存队列清空 + 引擎重启）
    post = await client.post(
        f"/api/v1/ingest/batch?api_key={API_KEY}",
        json={"media_type": "tv", "tmdb_ids": [30001, 30002], "priority": "bulk"},
    )
    assert post.status_code == 200, post.text
    job_id = post.json()["job_id"]

    await task_queue.stop()
    task_queue.clear()
    await close_engine()

    # 模拟新进程重新连接同一数据库、初始化、恢复并启动工作队列
    configure_database(db_url)
    await init_database()
    patrol_scheduler.register_queue_handlers()
    await task_queue.start(fast_workers=2, bulk_workers=2)
    rec = await recover_pending_ingest_items(reclaim_other_owners=True, wake_queue=True)
    assert rec["pending_targets"] == 2 and rec["enqueued"] == 2

    for _ in range(50):
        st = (await client.get(f"/api/v1/ingest/jobs/{job_id}?include_items=true&api_key={API_KEY}")).json()
        if st["status"] == "completed":
            break
        await asyncio.sleep(0.05)

    assert st["status"] == "completed"
    assert st["total_count"] == 2
    assert st["processed_count"] == 2
    assert st["success_count"] == 2
    assert st["failed_count"] == 0
    assert len(st["items"]) == 2

    # 2. 模拟「领取后、提交前」崩溃（旧 lease 已超时）+ 旧租约过期后重复结算应被忽略
    await task_queue.stop()
    task_queue.clear()
    post2 = await client.post(
        f"/api/v1/ingest/batch?api_key={API_KEY}",
        json={"media_type": "tv", "tmdb_ids": [30003], "priority": "high"},
    )
    job2_id = post2.json()["job_id"]

    claimed = await _claim_items_tx("tv", 30003, lease_owner="dead-worker-1", lease_seconds=60)
    assert len(claimed) == 1
    claimed_id = claimed[0]["id"]

    # 强制把租约设为已过期，模拟 worker 崩溃
    factory = get_session_factory()
    async with factory() as s:
        it = await s.get(IngestJobItem, claimed_id)
        assert it is not None
        it.lease_expires_at = utcnow() - timedelta(seconds=10)
        await s.commit()

    # 恢复重领并完成
    rec2 = await recover_pending_ingest_items(reclaim_other_owners=False, wake_queue=False)
    assert rec2["reclaimed_leases"] == 1
    res_proc = await process_ingest_target("tv", 30003, lease_owner="alive-worker-2")
    assert res_proc["ok"] is True and res_proc["settled_count"] == 1

    # 旧 dead-worker-1 延迟苏醒试图重复结算 -> 必须被原子忽略，计数保持 1/1
    dup_settle = await _settle_items_tx(
        [claimed_id],
        media_type="tv",
        tmdb_id=30003,
        lease_owner="dead-worker-1",
        outcome="succeeded",
    )
    assert dup_settle["settled_count"] == 0

    j2 = (await client.get(f"/api/v1/ingest/jobs/{job2_id}?api_key={API_KEY}")).json()
    assert j2["processed_count"] == 1 and j2["success_count"] == 1 and j2["status"] == "completed"


@pytest.mark.asyncio
async def test_p0_c_20_concurrent_items_shared_fetch_partial_and_legacy_reconcile(env_client, monkeypatch: pytest.MonkeyPatch):
    client, _, _ = env_client
    call_counts: dict[int, int] = {}

    async def _mock_enrich(media_type: str, tmdb_id: int, **kwargs):
        call_counts[tmdb_id] = call_counts.get(tmdb_id, 0) + 1
        await asyncio.sleep(0.01)
        if tmdb_id == 49999:
            return {
                "tmdb_id": tmdb_id,
                "media_type": media_type,
                "fetched_sources": ["tmdb"],
                "errors": {"tmdb_seasons": {"2": "timeout"}},
                "failed_seasons": {"tmdb": [2]},
                "enrichment_complete": False,
                "data_available": True,
                "sync_status": "partial",
                "data_version": 1,
            }
        return {
            "tmdb_id": tmdb_id,
            "media_type": media_type,
            "fetched_sources": ["tmdb"],
            "errors": {},
            "failed_seasons": {},
            "enrichment_complete": True,
            "data_available": True,
            "sync_status": "ready",
            "data_version": 1,
        }

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _mock_enrich)

    # 1. 20 项批量作业，每轮并发 2 个跑 10 轮 -> 必须精确 20/20 completed
    ids_20 = list(range(40001, 40021))
    r20 = await client.post(
        f"/api/v1/ingest/batch?api_key={API_KEY}",
        json={"media_type": "tv", "tmdb_ids": ids_20, "priority": "bulk"},
    )
    assert r20.status_code == 200
    job20_id = r20.json()["job_id"]

    for i in range(0, 20, 2):
        await asyncio.gather(
            process_ingest_target("tv", ids_20[i]),
            process_ingest_target("tv", ids_20[i + 1]),
        )

    j20 = (await client.get(f"/api/v1/ingest/jobs/{job20_id}?api_key={API_KEY}")).json()
    assert j20["total_count"] == 20
    assert j20["processed_count"] == 20
    assert j20["success_count"] == 20
    assert j20["failed_count"] == 0
    assert j20["status"] == "completed"

    # 2. 两个作业共享同目标 45001（且作业 B 内含重复 ID）：仅抓 1 次，两边均独立记账 2/2
    ra = await client.post(
        f"/api/v1/ingest/batch?api_key={API_KEY}",
        json={"media_type": "tv", "tmdb_ids": [45001, 45002], "priority": "bulk"},
    )
    rb = await client.post(
        f"/api/v1/ingest/batch?api_key={API_KEY}",
        json={"media_type": "tv", "tmdb_ids": [45001, 45001, 49999], "priority": "bulk"},
    )
    assert rb.json()["submitted_count"] == 3
    assert rb.json()["duplicate_count"] == 1
    assert rb.json()["total"] == 2

    await process_ingest_target("tv", 45001)
    await process_ingest_target("tv", 45002)
    await process_ingest_target("tv", 49999)

    assert call_counts[45001] == 1
    ja = (await client.get(f"/api/v1/ingest/jobs/{ra.json()['job_id']}?api_key={API_KEY}")).json()
    jb = (await client.get(f"/api/v1/ingest/jobs/{rb.json()['job_id']}?include_items=true&api_key={API_KEY}")).json()
    assert ja["status"] == "completed" and ja["success_count"] == 2
    assert jb["status"] == "completed" and jb["success_count"] == 1 and jb["partial_count"] == 1
    partial_item = next(x for x in jb["items"] if x["tmdb_id"] == 49999)
    assert partial_item["status"] == "partial"
    assert partial_item["failed_seasons_by_source"] == {"tmdb": [2]}

    # 3. 验证队列统计：处理器返回 ok=False 必须计入 failed 而非 completed
    local_q = PriorityTaskQueue()

    async def _fail_return(_task):
        return {"ok": False, "error": "upstream boom"}

    local_q.register_handler("t_fail", _fail_return)
    await local_q.start(fast_workers=1, bulk_workers=1)
    await local_q.enqueue("t_fail", {"x": 1}, priority=TaskPriority.REALTIME_FAST)
    for _ in range(30):
        if local_q.status()["stats"]["failed"] == 1:
            break
        await asyncio.sleep(0.02)
    st_q = local_q.status()
    await local_q.stop()
    assert st_q["stats"]["failed"] == 1 and st_q["stats"]["completed"] == 0

    # 4. 缺少明细的旧悬挂作业必须标记 needs_reconciliation
    factory = get_session_factory()
    async with factory() as s:
        legacy_job = IngestJob(
            job_name="历史无明细旧作业",
            media_type="tv",
            source_format="text",
            total_count=5,
            processed_count=1,
            success_count=1,
            status="running",
        )
        s.add(legacy_job)
        await s.commit()
        legacy_id = int(legacy_job.id)

    rec = await recover_pending_ingest_items(reclaim_other_owners=False, wake_queue=False)
    assert rec["reconciled_legacy_jobs"] == 1
    j_legacy = (await client.get(f"/api/v1/ingest/jobs/{legacy_id}?api_key={API_KEY}")).json()
    assert j_legacy["needs_reconciliation"] is True and j_legacy["status"] == "needs_reconciliation"


# ==================== 工作包 D：分离启动、保守维护、备份演练与启动脚本防误杀 ====================

@pytest.mark.asyncio
async def test_p0_d_two_startups_zero_business_writes_and_maintenance_tools(env_client, tmp_path: Path):
    client, db_file, _ = env_client
    headers = await _login_admin(client)
    await client.post("/api/admin/demo/load", headers=headers)

    factory = get_session_factory()
    async with factory() as s:
        # 1. 创建旧表，验证日常启动绝不擅自 DROP TABLE
        await s.execute(text("CREATE TABLE IF NOT EXISTS conflict_tickets (id INTEGER PRIMARY KEY)"))
        # 2. 创建两位同名异人（无共同参演作品，缺乏可靠跨源关联）
        p_a = Person(tmdb_person_id=None, douban_person_id="db_homonym_1", name="李明")
        p_b = Person(tmdb_person_id=990001, douban_person_id=None, name="李明")
        # 3. 创建两位确凿重复人物（同作品同职责 + 互补平台 ID）
        w_demo = await s.scalar(select(Work).where(Work.tmdb_id == 95519))
        assert w_demo is not None
        p_dup1 = Person(tmdb_person_id=990002, douban_person_id=None, name="王测试")
        p_dup2 = Person(tmdb_person_id=None, douban_person_id="db_dup_2", name="王测试")
        s.add_all([p_a, p_b, p_dup1, p_dup2])
        await s.flush()
        s.add_all(
            [
                WorkCredit(work_id=w_demo.id, person_id=p_dup1.id, credit_type="cast", role_name="角色甲", display_order=90),
                WorkCredit(work_id=w_demo.id, person_id=p_dup2.id, credit_type="cast", role_name="角色甲", display_order=91),
            ]
        )
        # 4. 锁定分类字段
        w_demo.sub_category = "纪录片"
        w_demo.field_locks = {"sub_category": True}
        await s.commit()

    # 连续两次普通启动：第二次启动不得有任何写语句或 DDL！
    first_init = await init_database()
    assert first_init["schema_version"] == CURRENT_SCHEMA_VERSION

    write_stmts: list[str] = []
    engine = get_engine()

    def _capture_writes(_conn, _cursor, statement, _params, _ctx, _execmany):
        upper = statement.lstrip().upper()
        if upper.startswith(("INSERT", "UPDATE", "DELETE", "ALTER", "DROP", "CREATE")):
            write_stmts.append(statement.strip())

    event.listen(engine.sync_engine, "before_cursor_execute", _capture_writes)
    try:
        second_init = await init_database()
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _capture_writes)

    assert write_stmts == [], f"二次普通启动出现了非预期写入/DDL: {write_stmts}"
    assert second_init["schema_actions"] == [] and second_init["seeded"] == []

    # 核对旧表、锁值与同名异人均未被日常启动破坏
    async with factory() as s:
        tbl = (await s.execute(text("SELECT name FROM sqlite_master WHERE type='table' AND name='conflict_tickets'"))).fetchone()
        assert tbl is not None
        w_check = await s.scalar(select(Work).where(Work.tmdb_id == 95519))
        assert w_check is not None and w_check.sub_category == "纪录片"
        homonyms = list((await s.scalars(select(Person).where(Person.name == "李明"))).all())
        assert len(homonyms) == 2

    # 演练在线备份与独立副本恢复对账
    bkp = create_online_sqlite_backup(
        source_db_path=db_file,
        backup_path=tmp_path / "backup_test.db",
        posters_dir=get_settings().posters_dir,
        note="p0-verify",
    )
    assert bkp["integrity_ok"] is True
    ver = verify_backup_restore(
        Path(bkp["backup_file"]),
        source_db_path=db_file,
        posters_dir=get_settings().posters_dir,
    )
    assert ver["ok"] is True and ver["diffs"] == {}
    assert ver["restored_counts"]["works"] == 4
    assert ver["restored_counts"]["work_field_locks"] >= 1
    assert ver["restored_counts"]["poster_files"] >= 4

    # 独立分类回填预览/应用均尊重字段锁
    cat_preview = await backfill_work_categories(apply=False)
    assert cat_preview["mode"] == "dry_run"
    async with factory() as s:
        w_check = await s.scalar(select(Work).where(Work.tmdb_id == 95519))
        assert w_check is not None and w_check.sub_category == "纪录片"

    # 保守人物归并：合并同作品互补 ID 的“王测试”，保留无关联的同名异人“李明”
    merge_preview = await merge_duplicate_people(apply=False)
    assert merge_preview["merged_count"] == 1
    assert any(x["name"] == "李明" for x in merge_preview["skipped_ambiguous"])

    merge_apply = await merge_duplicate_people(apply=True)
    assert merge_apply["merged_count"] == 1
    async with factory() as s:
        assert len(list((await s.scalars(select(Person).where(Person.name == "李明"))).all())) == 2
        assert len(list((await s.scalars(select(Person).where(Person.name == "王测试"))).all())) == 1

    # 旧数据清理未经单独审批必须拒绝，审批后才清理旧表
    with pytest.raises(PermissionError):
        await cleanup_legacy_data(apply=True, approve_destructive=False)

    cln_preview = await cleanup_legacy_data(apply=False)
    assert "conflict_tickets" in cln_preview["legacy_tables"]

    cln_apply = await cleanup_legacy_data(apply=True, approve_destructive=True)
    assert "conflict_tickets" in cln_apply["legacy_tables"]
    async with factory() as s:
        tbl = (await s.execute(text("SELECT name FROM sqlite_master WHERE type='table' AND name='conflict_tickets'"))).fetchone()
        assert tbl is None


@pytest.mark.asyncio
async def test_p0_d_legacy_sqlite_schema_upgrades_losslessly(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """验证旧版含外键级联 work_change_log 与旧版 ingest_jobs 的 SQLite 库可无损升级并保留历史变更"""
    import sqlite3

    db_file = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_file))
    try:
        conn.executescript(
            """
            CREATE TABLE works (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                media_type VARCHAR(10) NOT NULL DEFAULT 'tv',
                tmdb_id INTEGER NOT NULL,
                title TEXT NOT NULL DEFAULT '',
                original_title TEXT NOT NULL DEFAULT '',
                en_title TEXT NOT NULL DEFAULT '',
                aliases JSON NOT NULL DEFAULT '[]',
                sort_title TEXT NOT NULL DEFAULT '',
                is_anime BOOLEAN NOT NULL DEFAULT 0,
                first_air_date DATE,
                release_year SMALLINT,
                work_status VARCHAR(20) NOT NULL DEFAULT 'unknown',
                end_date DATE,
                overview TEXT NOT NULL DEFAULT '',
                tagline TEXT NOT NULL DEFAULT '',
                genres JSON NOT NULL DEFAULT '[]',
                tags JSON NOT NULL DEFAULT '[]',
                origin_country JSON NOT NULL DEFAULT '[]',
                original_language VARCHAR(16) NOT NULL DEFAULT '',
                episode_run_time SMALLINT,
                community_rating FLOAT,
                multi_ratings JSON NOT NULL DEFAULT '{}',
                content_rating VARCHAR(32) NOT NULL DEFAULT '',
                studios JSON NOT NULL DEFAULT '[]',
                poster_local_path TEXT,
                poster_source_url TEXT,
                seasons_present JSON NOT NULL DEFAULT '[]',
                theatrical_date DATE,
                digital_date DATE,
                physical_date DATE,
                sync_status VARCHAR(24) NOT NULL DEFAULT 'ready',
                field_locks JSON NOT NULL DEFAULT '{}',
                data_version BIGINT NOT NULL DEFAULT 1,
                is_demo BOOLEAN NOT NULL DEFAULT 0,
                last_accessed_at DATETIME,
                last_synced_at DATETIME,
                next_check_at DATETIME,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE work_change_log (
                seq INTEGER PRIMARY KEY,
                work_id INTEGER NOT NULL REFERENCES works(id) ON DELETE CASCADE,
                media_type VARCHAR(10) NOT NULL,
                tmdb_id INTEGER NOT NULL,
                change_scope VARCHAR(32) NOT NULL DEFAULT 'metadata',
                summary TEXT NOT NULL DEFAULT '',
                changed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE ingest_jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_name VARCHAR(128) NOT NULL,
                media_type VARCHAR(16) NOT NULL DEFAULT 'tv',
                total_count INTEGER NOT NULL DEFAULT 0,
                processed_count INTEGER NOT NULL DEFAULT 0,
                success_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                status VARCHAR(20) NOT NULL DEFAULT 'queued',
                failed_items JSON NOT NULL DEFAULT '[]',
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                finished_at DATETIME
            );
            INSERT INTO works (id, media_type, tmdb_id, title, data_version) VALUES (1, 'tv', 50001, '老剧一', 1);
            INSERT INTO works (id, media_type, tmdb_id, title, data_version) VALUES (2, 'tv', 50002, '老剧二', 2);
            INSERT INTO work_change_log (seq, work_id, media_type, tmdb_id, change_scope, summary) VALUES (1, 1, 'tv', 50001, 'ingest', 'old 1');
            INSERT INTO work_change_log (seq, work_id, media_type, tmdb_id, change_scope, summary) VALUES (2, 2, 'tv', 50002, 'ingest', 'old 2');
            """
        )
        conn.commit()
    finally:
        conn.close()

    db_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", db_url)
    get_settings.cache_clear()
    await close_engine()
    configure_database(db_url)
    try:
        res = await init_database()
        assert any("REBUILD work_change_log" in a for a in res["schema_actions"])
        factory = get_session_factory()
        async with factory() as s:
            logs = list((await s.scalars(select(WorkChangeLog).order_by(WorkChangeLog.seq.asc()))).all())
            assert [(l.seq, l.tmdb_id, l.action) for l in logs] == [
                (1, 50001, "upsert"),
                (2, 50002, "upsert"),
            ]
            # 删除老剧二后，原有 seq=2 绝不级联丢失，且新 deleted 事件拿到 seq=3
            w2 = await s.get(Work, 2)
            assert w2 is not None
            from app.services.fusion import record_work_deleted
            del_seq = await record_work_deleted(s, w2)
            await s.delete(w2)
            await s.commit()
            assert del_seq == 3

            logs_after = list((await s.scalars(select(WorkChangeLog).order_by(WorkChangeLog.seq.asc()))).all())
            assert [(l.seq, l.tmdb_id, l.action) for l in logs_after] == [
                (1, 50001, "upsert"),
                (2, 50002, "upsert"),
                (3, 50002, "deleted"),
            ]
    finally:
        await close_engine()
        get_settings.cache_clear()


def test_p0_d_start_scripts_never_kill_occupying_process():
    # 启动一个临时占位 HTTP 服务模拟被其他程序占用的端口
    class _ForeignHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"service": "other-app", "ok": True}).encode("utf-8"))

        def log_message(self, format, *args):
            return

    server = HTTPServer(("127.0.0.1", 0), _ForeignHandler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()

    try:
        # 1. 测试 start.ps1 遇到他程序占用端口：退出码非 0、提示参数，且占位服务与连接完全不受影响
        ps_res = subprocess.run(
            [
                "powershell",
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(PROJECT_ROOT / "start.ps1"),
                "-BindHost",
                "127.0.0.1",
                "-Port",
                str(port),
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=20,
            cwd=str(PROJECT_ROOT),
        )
        assert ps_res.returncode != 0
        assert "-Port" in ((ps_res.stdout or "") + (ps_res.stderr or ""))

        # 验证占位进程仍然存活且正常响应
        resp1 = httpx.get(f"http://127.0.0.1:{port}/health", timeout=3.0)
        assert resp1.status_code == 200 and resp1.json()["service"] == "other-app"

        # 2. 测试 start.bat 遇到他程序占用端口（传入 MEDIADB_NO_PAUSE=1）
        bat_env = dict(os.environ)
        bat_env["MEDIADB_NO_PAUSE"] = "1"
        bat_res = subprocess.run(
            ["cmd.exe", "/c", str(PROJECT_ROOT / "start.bat"), str(port), "127.0.0.1"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=20,
            cwd=str(PROJECT_ROOT),
            env=bat_env,
        )
        assert bat_res.returncode != 0

        resp2 = httpx.get(f"http://127.0.0.1:{port}/health", timeout=3.0)
        assert resp2.status_code == 200 and resp2.json()["service"] == "other-app"
    finally:
        server.shutdown()
        server.server_close()

    # 3. 测试当端口上已运行 MediaDB 时，start.ps1 正常提示访问地址并以 0 退出且不终止服务
    class _MediaDBHealthHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"service": "mediadb", "status": "ok"}).encode("utf-8"))

        def log_message(self, format, *args):
            return

    md_server = HTTPServer(("127.0.0.1", 0), _MediaDBHealthHandler)
    md_port = md_server.server_address[1]
    t2 = threading.Thread(target=md_server.serve_forever, daemon=True)
    t2.start()
    try:
        ps_ok = subprocess.run(
            [
                "powershell",
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(PROJECT_ROOT / "start.ps1"),
                "-BindHost",
                "127.0.0.1",
                "-Port",
                str(md_port),
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=20,
            cwd=str(PROJECT_ROOT),
        )
        assert ps_ok.returncode == 0
        assert f"127.0.0.1:{md_port}" in (ps_ok.stdout or "")
        resp3 = httpx.get(f"http://127.0.0.1:{md_port}/health", timeout=3.0)
        assert resp3.status_code == 200 and resp3.json()["service"] == "mediadb"
    finally:
        md_server.shutdown()
        md_server.server_close()

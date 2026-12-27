from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any

from httpx import ASGITransport, AsyncClient
import pytest
import pytest_asyncio
from sqlalchemy import func, select

from app.core.cache import cache
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.queue import task_queue
from app.db.init_db import ALLOWED_SOURCES, build_default_runtime_config, build_default_sources_config, init_database, set_setting_value
from app.db.models import EmbyStagedCandidate, IngestJob, IngestJobItem, Work, utcnow
from app.db.session import close_engine, get_session_factory
from app.main import app
import app.services.emby_sync as emby_mod
from app.services.emby_sync import EmbyClient, sync_from_emby_server
import app.services.ingest_jobs as jobs_mod


@pytest_asyncio.fixture()
async def task_e_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = tmp_path / "data"
    posters_dir = tmp_path / "posters"
    db_file = data_dir / "task_e.db"

    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_ADMIN_USERNAME", "admin")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "TaskETestPass#2026")
    monkeypatch.setenv("MEDIADB_JWT_SECRET", "task-e-jwt-secret-key-2026-mediadb")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "task-e-fernet-secret-key-2026-mediadb")
    monkeypatch.setenv("MEDIADB_API_KEY_PEPPER", "task-e-pepper-2026")
    monkeypatch.setenv("MEDIADB_RUN_EMBEDDED_WORKER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    task_queue.clear()
    for src in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(src)

    await init_database()

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        r = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "TaskETestPass#2026"})
        assert r.status_code == 200
        headers = {"Authorization": f"Bearer {r.json()['access_token']}"}
        yield client, headers

    await task_queue.stop()
    task_queue.clear()
    await cache.clear()
    await close_engine()
    get_settings.cache_clear()


@pytest.mark.asyncio
async def test_e01_260_overlap_30_staged_batches_100_100_60_pause_idempotency_and_crash_recovery(
    task_e_env, monkeypatch: pytest.MonkeyPatch
):
    """
    严格覆盖任务书第 6 节验收基准：
    - 两库重叠 30 部、去重后可导入 260 部（库 A 150 部新增，库 B 140 部新增，其中 30 部重叠 -> 150+140-30=260），
      另含无 ID 4 条、已入库 5 部、既有活跃任务 3 部、失败隔离 2 部（全局唯一有效 270 部）；
    - 只读预览不推进正式状态、不建待发候选、不自动建任务，逐库明细与全局唯一精确对账；
    - 单次上限 100 时依次放行 100 / 100 / 60；暂停期间（含回退旧模式保留暂停时）自动与手动均新增 0；
    - 重复提交幂等键、手动与定时交替、提交前崩溃回滚恢复均零重复投递。
    """
    client, headers = task_e_env
    now = utcnow()
    factory = get_session_factory()

    async with factory() as s:
        rt = build_default_runtime_config()
        rt["emby"].update(
            {
                "enabled": True,
                "base_url": "http://emby.local:8096",
                "api_key": "emby-secret-key",
                "selected_library_ids": ["lib-a", "lib-b"],
                "staged_batch_enabled": True,
                "batch_release_limit": 100,
                "pause_new_batches": False,
                "auto_sync_enabled": True,
            }
        )
        scfg = build_default_sources_config()
        scfg["sources"]["tmdb"]["api_key"] = "tmdb-test-key"
        await set_setting_value(s, "runtime_config", rt)
        await set_setting_value(s, "sources_config", scfg)

        # 5 部已入库作品 (movie: 80001..80005)
        for tid in range(80001, 80006):
            s.add(Work(media_type="movie", tmdb_id=tid, title=f"Existing-{tid}", sync_status="ready", is_demo=False))

        # 3 部在途活跃任务 (movie: 81001..81003) + 2 部失败隔离 (movie: 82001 为 TMDB 404，movie: 82002 为近期失败)
        j_seed = IngestJob(job_name="seed-active-and-failed", media_type="movie", source_format="emby_api", total_count=5, status="running")
        s.add(j_seed)
        await s.flush()
        for tid in range(81001, 81004):
            s.add(IngestJobItem(job_id=j_seed.id, media_type="movie", tmdb_id=tid, priority=2, status="pending"))
        s.add(
            IngestJobItem(
                job_id=j_seed.id,
                media_type="movie",
                tmdb_id=82001,
                priority=2,
                status="failed",
                error_category="not_found",
                result_summary={"error_source": "tmdb", "http_status": 404},
                finished_at=now - timedelta(days=2),
            )
        )
        s.add(
            IngestJobItem(
                job_id=j_seed.id,
                media_type="movie",
                tmdb_id=82002,
                priority=2,
                status="failed",
                error_category="upstream_5xx",
                result_summary={"error_source": "tmdb", "http_status": 502},
                finished_at=now - timedelta(hours=2),
            )
        )
        await s.commit()

    async def _fake_libs(self):
        return [
            {"id": "lib-a", "name": "电影主库A", "collection_type": "movies", "recommended": True},
            {"id": "lib-b", "name": "精选院线B", "collection_type": "movies", "recommended": True},
        ]

    # 构造固定样本：
    # - 新增可导入 260 部：70001..70260
    #   其中 lib-a 含 70001..70150 (150 部)，lib-b 含 70121..70260 (140 部) -> 70121..70150 共 30 部跨库重叠！
    # - 已在库 5 部 (80001..80005) 放在 lib-a
    # - 在途 3 部 (81001..81003) 放在 lib-b
    # - 失败隔离 2 部 (82001..82002) 放在 lib-a
    # - 无有效 ID 4 条：lib-a 2 条、lib-b 2 条
    async def _fake_items(self, parent_ids=None, page_size=500):
        self.last_library_fetch_meta = {
            "lib-a": {"library_id": "lib-a", "complete": True, "raw_items": 159, "error": ""},
            "lib-b": {"library_id": "lib-b", "complete": True, "raw_items": 145, "error": ""},
        }
        items: list[dict[str, Any]] = []
        # 70001..70120 仅 lib-a
        for tid in range(70001, 70121):
            items.append({"Id": f"m-{tid}", "Type": "Movie", "Name": f"New-{tid}", "ProductionYear": 2025, "ProviderIds": {"Tmdb": str(tid)}, "_emby_library_ids": ["lib-a"]})
        # 70121..70150 两库重叠 30 部
        for tid in range(70121, 70151):
            items.append({"Id": f"m-{tid}", "Type": "Movie", "Name": f"Overlap-{tid}", "ProductionYear": 2025, "ProviderIds": {"Tmdb": str(tid)}, "_emby_library_ids": ["lib-a", "lib-b"]})
        # 70151..70260 仅 lib-b
        for tid in range(70151, 70261):
            items.append({"Id": f"m-{tid}", "Type": "Movie", "Name": f"New-{tid}", "ProductionYear": 2025, "ProviderIds": {"Tmdb": str(tid)}, "_emby_library_ids": ["lib-b"]})
        # 5 部已入库 + 2 部隔离在 lib-a；3 部在途在 lib-b
        for tid in range(80001, 80006):
            items.append({"Id": f"ex-{tid}", "Type": "Movie", "Name": f"Ex-{tid}", "ProviderIds": {"Tmdb": str(tid)}, "_emby_library_ids": ["lib-a"]})
        for tid in (82001, 82002):
            items.append({"Id": f"qr-{tid}", "Type": "Movie", "Name": f"Qr-{tid}", "ProviderIds": {"Tmdb": str(tid)}, "_emby_library_ids": ["lib-a"]})
        for tid in range(81001, 81004):
            items.append({"Id": f"qu-{tid}", "Type": "Movie", "Name": f"Qu-{tid}", "ProviderIds": {"Tmdb": str(tid)}, "_emby_library_ids": ["lib-b"]})
        # 4 条无 ID
        for k in range(2):
            items.append({"Id": f"noid-a-{k}", "Type": "Movie", "Name": f"NoIdA-{k}", "ProviderIds": {}, "_emby_library_ids": ["lib-a"]})
            items.append({"Id": f"noid-b-{k}", "Type": "Movie", "Name": f"NoIdB-{k}", "ProviderIds": {}, "_emby_library_ids": ["lib-b"]})
        return items

    monkeypatch.setattr(EmbyClient, "fetch_libraries", _fake_libs)
    monkeypatch.setattr(EmbyClient, "fetch_top_level_items", _fake_items)

    # 1. 只读扫描预览：核对按库明细、跨库重叠 30 部、不建候选不建批次
    r_prev = await client.post("/api/admin/imports/emby/scan", json={"library_ids": ["lib-a", "lib-b"]}, headers=headers)
    assert r_prev.status_code == 200
    prev = r_prev.json()
    assert prev["scan_complete"] is True
    assert prev["cross_library_overlap_count"] == 30
    assert prev["resolved_unique_total"] == 270
    assert prev["already_in_db_count"] == 5
    assert prev["already_queued_count"] == 3
    assert prev["quarantined_failed_count"] == 2
    assert prev["skipped_no_id_count"] == 4
    assert prev["new_count"] == 260
    by_lib = {x["library_id"]: x for x in prev["per_library_stats"]}
    assert by_lib["lib-a"]["resolved_unique_total"] == 157 and by_lib["lib-a"]["new_count"] == 150 and by_lib["lib-a"]["skipped_no_id_count"] == 2
    assert by_lib["lib-b"]["resolved_unique_total"] == 143 and by_lib["lib-b"]["new_count"] == 140 and by_lib["lib-b"]["skipped_no_id_count"] == 2
    assert prev["per_library_sum_unique"] == 300  # 157 + 143 = 300，全局唯一 270，重叠 30

    async with factory() as s:
        assert (await s.scalar(select(func.count(EmbyStagedCandidate.id)))) == 0, "只读预览不得写入正式待发候选表"

    # 2. 第 1 批放行（上限 100）：应投递 100 部，剩余 160 部待发；重复提交同一 idempotency_key 幂等零重投
    b1 = (
        await client.post(
            "/api/admin/imports/emby/sync",
            json={"mode": "delta", "library_ids": ["lib-a", "lib-b"], "idempotency_key": "idem-batch-1"},
            headers=headers,
        )
    ).json()
    assert b1["ok"] is True and b1["enqueued"] == 100 and b1["staged_remaining_count"] == 160
    job1_id = b1["job_id"]

    b1_dup = (
        await client.post(
            "/api/admin/imports/emby/sync",
            json={"mode": "delta", "library_ids": ["lib-a", "lib-b"], "idempotency_key": "idem-batch-1"},
            headers=headers,
        )
    ).json()
    assert b1_dup["idempotent_replay"] is True and b1_dup["job_id"] == job1_id

    # 3. 暂停后续新批次：手动放行与定时自动同步均新增 0，回退旧模式（staged_batch_enabled=False）期间仍保留暂停不泄洪
    p_res = (await client.post("/api/admin/imports/emby/pause", json={"paused": True}, headers=headers)).json()
    assert p_res["paused"] is True and p_res["staged_pending_count"] == 160

    b_paused_manual = (
        await client.post(
            "/api/admin/imports/emby/sync",
            json={"mode": "delta", "release_staged_only": True, "idempotency_key": "idem-while-paused"},
            headers=headers,
        )
    ).json()
    assert b_paused_manual["enqueued"] == 0 and b_paused_manual["paused"] is True and b_paused_manual["staged_remaining_count"] == 160

    async with factory() as s:
        b_paused_auto = await sync_from_emby_server(s, mode="delta", triggered_by="scheduler")
        assert b_paused_auto["enqueued"] == 0 and b_paused_auto["paused"] is True and b_paused_auto["staged_remaining_count"] == 160

        # 模拟回退 staged_batch_enabled=False，确认暂停态不丢失、不会一次性放出剩余 160 部
        rt_rb = await emby_mod.get_setting_value(s, "runtime_config")
        rt_rb["emby"]["staged_batch_enabled"] = False
        await set_setting_value(s, "runtime_config", rt_rb)
        await s.commit()
        b_rb_paused = await sync_from_emby_server(s, mode="delta", triggered_by="scheduler")
        assert b_rb_paused["enqueued"] == 0 and b_rb_paused["paused"] is True
        rt_rb["emby"]["staged_batch_enabled"] = True
        await set_setting_value(s, "runtime_config", rt_rb)
        await s.commit()

    # 4. 恢复放行 -> 定时任务在已批准 100 部阶段门槛下放行第 2 批 100 部（余 60 部）
    await client.post("/api/admin/imports/emby/pause", json={"paused": False}, headers=headers)
    async with factory() as s:
        rt_cap = await emby_mod.get_setting_value(s, "runtime_config")
        rt_cap["emby"]["approved_pilot_stage_cap"] = 100
        rt_cap["emby"]["daily_release_cap"] = 300
        await set_setting_value(s, "runtime_config", rt_cap)
        await s.commit()
        now_g = utcnow()
        b2_auto = await sync_from_emby_server(
            s,
            mode="delta",
            triggered_by="scheduler",
            gate_decision={
                "decision_id": "gate_task_e_stage100",
                "sampled_at": now_g.isoformat(),
                "expires_at": (now_g + timedelta(minutes=10)).isoformat(),
                "gate": "pilot_ready",
                "allowed_batch": 100,
                "reasons": ["approved_100_stage_test"],
            },
        )
    assert b2_auto["enqueued"] == 100 and b2_auto["staged_remaining_count"] == 60

    # 5. 模拟第 3 批创建任务中途异常崩溃回滚 -> 待发仍保持 60 部，恢复正常后放行最后 60 部（余 0 部）
    orig_create_in_tx = jobs_mod.create_ingest_job_in_tx
    fail_once = True

    async def _flaky_create_in_tx(*args: Any, **kwargs: Any):
        nonlocal fail_once
        if fail_once:
            fail_once = False
            raise RuntimeError("simulated_mid_tx_crash")
        return await orig_create_in_tx(*args, **kwargs)

    monkeypatch.setattr(jobs_mod, "create_ingest_job_in_tx", _flaky_create_in_tx)
    r_crash = await client.post(
        "/api/admin/imports/emby/sync",
        json={"mode": "delta", "release_staged_only": True, "idempotency_key": "idem-crash"},
        headers=headers,
    )
    assert r_crash.status_code == 400

    async with factory() as s:
        rem_after_crash = await s.scalar(select(func.count(EmbyStagedCandidate.id)).where(EmbyStagedCandidate.status == "staged"))
        assert rem_after_crash == 60, "事务异常中断必须完整回滚候选状态，不得丢失或提前扣减待发清单"

    b3 = (
        await client.post(
            "/api/admin/imports/emby/sync",
            json={"mode": "delta", "release_staged_only": True, "idempotency_key": "idem-batch-3"},
            headers=headers,
        )
    ).json()
    assert b3["ok"] is True and b3["enqueued"] == 60 and b3["staged_remaining_count"] == 0

    # 再点一次 -> 0 部新增，且回执清楚列出已入库/在途/无ID/隔离计数
    b4_empty = (
        await client.post(
            "/api/admin/imports/emby/sync",
            json={"mode": "delta", "idempotency_key": "idem-batch-4"},
            headers=headers,
        )
    ).json()
    assert b4_empty["enqueued"] == 0
    assert "在途" in b4_empty["message"] and "无有效 ID" in b4_empty["message"]

    # 6. 全局对账：3 个批次合计 100 + 100 + 60 = 260 条明细，0 重复，重叠的 30 部均完整保留双库归属
    async with factory() as s:
        new_items = list(
            (await s.scalars(select(IngestJobItem).where(IngestJobItem.tmdb_id.between(70001, 70260)))).all()
        )
        assert len(new_items) == 260
        assert len({(it.media_type, it.tmdb_id) for it in new_items}) == 260
        overlap_cands = list(
            (await s.scalars(select(EmbyStagedCandidate).where(EmbyStagedCandidate.tmdb_id.between(70121, 70150)))).all()
        )
        assert len(overlap_cands) == 30
        assert all(sorted(c.library_ids) == ["lib-a", "lib-b"] for c in overlap_cands)


@pytest.mark.asyncio
async def test_e02_incomplete_scan_safety_and_first_ingest_progress_eta(
    task_e_env, monkeypatch: pytest.MonkeyPatch
):
    """
    覆盖 E.3 / E.4：
    - 部分媒体库扫描超时/不完整时标明 scan_complete=False，绝不清库或删在库作品；
    - /api/admin/imports/emby/status 分别统计已扫描、待发放、已入队、首次可检索、资料完成、有待补项、失败待处理，
      并在样本充足 + Worker 在线时按近 2 小时首次入库实测速率给出分组估时，样本不足或离线时明确解释原因。
    """
    client, headers = task_e_env
    factory = get_session_factory()

    async def _fake_libs(self):
        return [
            {"id": "lib-ok", "name": "正常库", "collection_type": "tvshows", "recommended": True},
            {"id": "lib-timeout", "name": "超时库", "collection_type": "movies", "recommended": True},
        ]

    async def _partial_items(self, parent_ids=None, page_size=500):
        self.last_library_fetch_meta = {
            "lib-ok": {"library_id": "lib-ok", "complete": True, "raw_items": 4, "error": ""},
            "lib-timeout": {"library_id": "lib-timeout", "complete": False, "raw_items": 0, "error": "ReadTimeout"},
        }
        return [
            {"Id": f"tv-{i}", "Type": "Series", "Name": f"TV-{i}", "ProviderIds": {"Tmdb": str(91000 + i)}, "_emby_library_ids": ["lib-ok"]}
            for i in range(4)
        ]

    monkeypatch.setattr(EmbyClient, "fetch_libraries", _fake_libs)
    monkeypatch.setattr(EmbyClient, "fetch_top_level_items", _partial_items)

    async with factory() as s:
        rt = build_default_runtime_config()
        rt["emby"].update({"enabled": True, "base_url": "http://emby.local:8096", "api_key": "k", "batch_release_limit": 2})
        scfg = build_default_sources_config()
        scfg["sources"]["tmdb"]["api_key"] = "tmdb-key"
        await set_setting_value(s, "runtime_config", rt)
        await set_setting_value(s, "sources_config", scfg)
        # 预置一部不在本次返回中的既有在库作品，验证部分扫描超时绝不删除它
        s.add(Work(media_type="movie", tmdb_id=99999, title="ProtectedExisting", sync_status="ready", is_demo=False))
        await s.commit()

    sync_res = (await client.post("/api/admin/imports/emby/sync", json={"mode": "delta"}, headers=headers)).json()
    assert sync_res["scan"]["scan_complete"] is False
    assert sync_res["enqueued"] == 2 and sync_res["staged_remaining_count"] == 2

    # 此时 task_queue 未启动 -> ETA 明确解释 worker_offline
    st_offline = (await client.get("/api/admin/imports/emby/status", headers=headers)).json()["staged_progress"]
    assert st_offline["last_scan_complete"] is False
    assert st_offline["staged_pending_count"] == 2
    assert st_offline["eta"]["estimable"] is False
    assert st_offline["eta"]["reason_code"] == "worker_offline"

    # 模拟 4 部候选中有 1 部首次可检索（skeleton）、1 部资料完成（ready & !needs_recheck）、1 部有待补项（partial & needs_recheck），且 Worker 在线
    now = utcnow()
    async with factory() as s:
        assert (await s.scalar(select(Work).where(Work.tmdb_id == 99999))) is not None
        # 补入第 3 部已发放候选以便满足 >=3 部近 2 小时首次入库样本（含普通单季剧、多季剧）
        c3 = await s.scalar(select(EmbyStagedCandidate).where(EmbyStagedCandidate.tmdb_id == 91002))
        assert c3 is not None
        c3.status = "enqueued"
        c3.released_at = now - timedelta(minutes=20)
        s.add_all(
            [
                Work(media_type="tv", tmdb_id=91000, title="TV-0", sync_status="skeleton", needs_recheck=False, seasons_present=[1], created_at=now - timedelta(minutes=30), is_demo=False),
                Work(media_type="tv", tmdb_id=91001, title="TV-1", sync_status="ready", needs_recheck=False, seasons_present=[1, 2, 3], created_at=now - timedelta(minutes=25), is_demo=False),
                Work(media_type="tv", tmdb_id=91002, title="TV-2", sync_status="partial", needs_recheck=True, seasons_present=[1], created_at=now - timedelta(minutes=15), is_demo=False),
            ]
        )
        await s.commit()

    task_queue._running = True
    try:
        st_online = (await client.get("/api/admin/imports/emby/status", headers=headers)).json()["staged_progress"]
        assert st_online["first_searchable_count"] == 3
        assert st_online["complete_ready_count"] == 1
        assert st_online["needs_recheck_count"] == 1
        assert st_online["eta"]["estimable"] is True
        assert st_online["eta"]["first_ingest_per_hour"] == 1.5
        assert st_online["eta"]["by_profile"]["standard_tv"]["recent_count"] == 2
        assert st_online["eta"]["by_profile"]["multi_season_tv"]["recent_count"] == 1
    finally:
        task_queue._running = False

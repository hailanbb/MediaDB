from __future__ import annotations

import asyncio
from datetime import date, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import httpx
import pytest
from sqlalchemy import func, select

from app.core.cache import cache
from app.core.config import PROJECT_ROOT, get_settings
from app.core.limiter import CircuitOpenError, SourceRateAndCircuitManager, rate_circuit_manager
from app.core.queue import task_queue
from app.core.usage_buffer import usage_buffer
from app.db.init_db import get_setting_value, init_database, set_setting_value
from app.db.models import (
    Episode,
    IngestJob,
    IngestJobItem,
    Season,
    ServiceHeartbeat,
    SourceSnapshot,
    Work,
    WorkChangeLog,
    utcnow,
)
from app.db.session import close_engine, configure_database, get_session_factory
from app.main import app
from app.services import emby_sync as emby_mod
from app.services import fusion as fusion_mod
from app.services import ingest as ingest_mod
from app.services import ingest_jobs as ingest_jobs_mod
from app.sources.base import SourceFetchError
from app.sources.douban import DoubanClient
from app.sources.tmdb import TMDBClient

BACKEND_DIR = str((PROJECT_ROOT / "backend").resolve())


@pytest.fixture
async def v124_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "v124_test.db"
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
        c_state = rate_circuit_manager._circuits.get(src)
        if c_state is not None:
            c_state.last_risk_error = ""
            c_state.last_risk_at = None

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


# ---------------------------------------------------------------------------
# E01: /docs 关闭语义与健康接口/仪表盘 docs_enabled 一致性
# ---------------------------------------------------------------------------
async def test_e01_docs_disabled_and_health_flag(v124_env, monkeypatch: pytest.MonkeyPatch):
    client, tmp_path = v124_env
    headers = await _login_admin(client)

    monkeypatch.setenv("MEDIADB_ENABLE_DOCS", "false")
    get_settings.cache_clear()
    r_health = await client.get("/health")
    assert r_health.status_code == 200
    assert r_health.json()["docs_enabled"] is False

    r_dash = await client.get("/api/admin/dashboard", headers=headers)
    assert r_dash.status_code == 200
    assert r_dash.json()["docs_enabled"] is False

    # 独立进程以 MEDIADB_ENABLE_DOCS=false 冷启动 FastAPI，确认 /docs /redoc /openapi.json 全返回 404
    code = """
import asyncio, json, httpx
from app.main import app
async def run():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        res = {
            "docs": (await c.get("/docs")).status_code,
            "redoc": (await c.get("/redoc")).status_code,
            "openapi": (await c.get("/openapi.json")).status_code,
            "health_docs_enabled": (await c.get("/health")).json()["docs_enabled"],
        }
        print(json.dumps(res))
asyncio.run(run())
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = BACKEND_DIR
    env["MEDIADB_ENABLE_DOCS"] = "false"
    env["MEDIADB_DATA_DIR"] = str(tmp_path / "sub_data")
    env["MEDIADB_DATABASE_URL"] = f"sqlite+aiosqlite:///{(tmp_path / 'sub.db').as_posix()}"
    proc = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stderr

    out = json.loads(proc.stdout.strip().splitlines()[-1])
    assert out["docs"] == 404
    assert out["redoc"] == 404
    assert out["openapi"] == 404
    assert out["health_docs_enabled"] is False


# ---------------------------------------------------------------------------
# E02 + E16: Docker PID-1 跨容器心跳聚合不误过滤 + /cluster-health 脱敏
# ---------------------------------------------------------------------------
async def test_e02_pid1_worker_telemetry_and_e16_cluster_health_privacy(v124_env):
    client, _ = v124_env
    headers = await _login_admin(client)

    now = utcnow()
    async with get_session_factory()() as session:
        session.add(
            ServiceHeartbeat(
                service_key="worker-main",
                role="worker",
                # 故意使用与当前 API 进程完全一致的 PID（模拟 Docker 容器均为 PID 1）
                instance_id=f"worker-{os.getpid()}",
                status="ok",
                updated_at=now,
                last_success_at=now,
                last_error="internal secret stack trace should never leak publicly",
                meta_json={
                    "sources_health": {
                        "douban": {
                            "status": "open",
                            "consecutive_failures": 4,
                            "total_requests": 42,
                            "total_failures": 5,
                            "cooldown_triggers": 3,
                            "blocked_skips": 7,
                            "http_403_418_count": 2,
                            "http_429_count": 1,
                            "timeout_count": 2,
                            "retry_after_seconds": 900,
                            "last_error": "HTTP 403 Forbidden",
                            "last_risk_error": "豆瓣触发风控验证码",
                            "last_risk_at": (now + timedelta(seconds=10)).isoformat(),
                            "channel_stats": {"frodo_ok": 10, "web_fallback_ok": 2},
                            "sent_1m": 18,
                            "sent_5m": 60,
                            "completed_5m": 50,
                            "latency_sum_5m": 12500.0,
                        }
                    }
                },
            )
        )
        await session.commit()

    r_dash = await client.get("/api/admin/dashboard", headers=headers)
    assert r_dash.status_code == 200, r_dash.text
    douban = r_dash.json()["sources_health"]["douban"]
    assert douban["status"] == "open"
    assert douban["cooldown_triggers"] >= 3
    assert douban["total_failures"] >= 5
    assert douban["blocked_skips"] >= 7
    assert douban["http_403_418_count"] >= 2
    assert douban["actual_rps_1m"] == pytest.approx(0.3, abs=0.01)
    assert douban["avg_latency_ms"] == pytest.approx(250.0, abs=0.5)
    assert douban["last_risk_error"] == "豆瓣触发风控验证码"
    assert douban["channel_stats"].get("frodo_ok", 0) >= 10

    # E16: 匿名 /cluster-health 禁止泄露 meta 与 last_error
    r_pub = await client.get("/cluster-health")
    assert r_pub.status_code == 200
    pub_services = r_pub.json()["services"]
    assert "worker-main" in pub_services
    for svc in pub_services.values():
        assert "meta" not in svc
        assert "last_error" not in svc

    # 管理员 /api/admin/cluster-health 可查看完整细节
    r_priv = await client.get("/api/admin/cluster-health", headers=headers)
    assert r_priv.status_code == 200
    worker_priv = r_priv.json()["services"]["worker-main"]
    assert "meta" in worker_priv
    assert "internal secret" in worker_priv.get("last_error", "")


# ---------------------------------------------------------------------------
# E03 + 第7项正片/S00口径拆分（零破坏性历史改写）
# ---------------------------------------------------------------------------
async def test_e03_tentative_pt_and_recheck_stages_and_season_display_split(v124_env):
    client, _ = v124_env
    headers = await _login_admin(client)

    now = utcnow()
    async with get_session_factory()() as session:
        w1 = Work(
            media_type="tv",
            tmdb_id=903001,
            title="待复核剧集一",
            sync_status="partial",
            needs_recheck=True,
            next_check_at=now - timedelta(hours=2),
            adjudication_summary="豆瓣熔断待补齐；第1季分歧暂采纳",
            is_demo=False,
        )
        w2 = Work(
            media_type="tv",
            tmdb_id=903002,
            title="未来计划复核剧集二",
            sync_status="ready",
            needs_recheck=True,
            next_check_at=now + timedelta(hours=5),
            adjudication_summary="总集数不一致，已排期复核",
            is_demo=False,
        )
        w_demo = Work(
            media_type="tv",
            tmdb_id=903003,
            title="演示剧集",
            sync_status="ready",
            needs_recheck=True,
            next_check_at=now - timedelta(hours=1),
            is_demo=True,
        )
        session.add_all([w1, w2, w_demo])
        await session.flush()

        s0 = Season(work_id=w1.id, season_number=0, season_name="特别篇", season_broadcast_status="airing", adjudication_source="single_authority")
        s1 = Season(work_id=w1.id, season_number=1, season_name="第1季", season_broadcast_status="airing", adjudication_source="mediaflow_pt_tentative_lower_bound")
        s2 = Season(work_id=w1.id, season_number=2, season_name="第2季", season_broadcast_status="finished", adjudication_source="mediaflow_pt_verified")
        s_demo = Season(work_id=w_demo.id, season_number=1, season_name="演示季", season_broadcast_status="airing", adjudication_source="mediaflow_pt_verified")
        session.add_all([s0, s1, s2, s_demo])
        await session.flush()

        eps = [
            Episode(work_id=w1.id, season_number=0, episode_number=1, is_regular=False),
            Episode(work_id=w1.id, season_number=0, episode_number=2, is_regular=False),
            Episode(work_id=w1.id, season_number=1, episode_number=1, is_regular=True),
            Episode(work_id=w1.id, season_number=1, episode_number=2, is_regular=True),
            Episode(work_id=w1.id, season_number=1, episode_number=3, is_regular=True),
            Episode(work_id=w1.id, season_number=2, episode_number=1, is_regular=True),
            Episode(work_id=w1.id, season_number=2, episode_number=2, is_regular=True),
            Episode(work_id=w1.id, season_number=2, episode_number=99, is_regular=False),
        ]
        session.add_all(eps)
        await session.commit()
        changelog_before = int(await session.scalar(select(func.count(WorkChangeLog.seq))) or 0)

    r_dash = await client.get("/api/admin/dashboard", headers=headers)
    assert r_dash.status_code == 200
    data = r_dash.json()
    st = data["counts"]
    assert st["regular_seasons_total"] == 2
    assert st["special_seasons_total"] == 1
    assert st["airing_regular_seasons"] == 1
    assert st["airing_special_seasons"] == 1
    assert st["regular_episodes_total"] == 5
    assert st["non_regular_episodes_total"] == 3

    adj = data["adjudication_healing"]
    assert adj["pt_verified_seasons"] == 1
    assert adj["pending_recheck_seasons"] == 1
    assert adj["recheck_works_total"] == 2
    stages = adj["recheck_stages"]
    assert sum(stages.values()) == adj["recheck_works_total"] == 2
    assert stages["due"] == 1
    assert stages["future"] == 1
    assert adj["oldest_overdue_recheck_at"] is not None
    assert adj["next_future_recheck_at"] is not None

    # 筛选器校验
    r_due = await client.get("/api/admin/works?recheck_filter=overdue", headers=headers)
    assert r_due.status_code == 200 and r_due.json()["total"] == 1
    r_part = await client.get("/api/admin/works?recheck_filter=partial", headers=headers)
    assert r_part.status_code == 200 and r_part.json()["total"] == 1
    r_all_rc = await client.get("/api/admin/works?recheck_filter=needs_recheck", headers=headers)
    assert r_all_rc.status_code == 200 and r_all_rc.json()["total"] == 2

    # 确认没有静默改写数据库状态或产生变更日志
    async with get_session_factory()() as session:
        changelog_after = int(await session.scalar(select(func.count(WorkChangeLog.seq))) or 0)
        assert changelog_after == changelog_before


# ---------------------------------------------------------------------------
# E05: end_date/release_year 独立字段锁 + 电影作品级外部 ID 绑定/解锁/解绑 + 乐观锁
# ---------------------------------------------------------------------------
async def test_e05_end_date_lock_and_movie_external_links(v124_env):
    client, _ = v124_env
    headers = await _login_admin(client)

    async with get_session_factory()() as session:
        w = Work(
            media_type="movie",
            tmdb_id=905001,
            title="锁字段测试电影",
            release_year=2021,
            end_date=date(2021, 1, 1),
            work_status="ended",
            field_locks={"end_date": True, "release_year": True},
        )
        session.add(w)
        await session.flush()
        session.add(
            SourceSnapshot(
                work_id=w.id,
                season_number=-1,
                source="tmdb",
                external_id="905001",
                normalized_data={
                    "title": "锁字段测试电影",
                    "release_date": "2025-12-12",
                    "release_year": 2025,
                    "end_date": "2025-12-12",
                    "status": "Released",
                    "overview": "新简介",
                },
            )
        )
        await session.commit()
        work_id = w.id

    async with get_session_factory()() as session:
        w = await session.get(Work, work_id)
        await fusion_mod.fuse_work_from_snapshots(session, w)
        await session.commit()
        assert w.end_date == date(2021, 1, 1)
        assert w.release_year == 2021

    # 乐观锁 409 校验
    r_conflict = await client.patch(
        f"/api/admin/works/{work_id}",
        headers=headers,
        json={"updates": {"tagline": "冲突写入"}, "expected_data_version": 9999},
    )
    assert r_conflict.status_code == 409

    # 合法版本更新扩展字段
    r_get = await client.get(f"/api/admin/works/{work_id}", headers=headers)
    cur_ver = r_get.json()["data_version"]
    r_ok = await client.patch(
        f"/api/admin/works/{work_id}",
        headers=headers,
        json={
            "updates": {
                "tagline": "权威副标题",
                "content_rating": "PG-13",
                "tags": ["科幻", "精选"],
                "theatrical_date": "2021-02-01",
            },
            "expected_data_version": cur_ver,
        },
    )
    assert r_ok.status_code == 200
    assert r_ok.json()["ok"] is True
    assert set(r_ok.json()["changed_fields"]) >= {"tagline", "content_rating", "tags", "theatrical_date"}
    r_after = await client.get(f"/api/admin/works/{work_id}", headers=headers)
    assert r_after.status_code == 200
    assert r_after.json()["tagline"] == "权威副标题"
    assert r_after.json()["tags"] == ["科幻", "精选"]
    assert r_after.json()["content_rating"] == "PG-13"
    assert r_after.json()["theatrical_date"] == "2021-02-01"

    # 外部 ID 校验：空白拒绝 422、电影传季号拒绝 422
    r_blank = await client.post(
        f"/api/admin/works/{work_id}/external-links",
        headers=headers,
        json={"source": "douban", "external_id": "   ", "season_number": -1, "lock": True},
    )
    assert r_blank.status_code == 422

    r_bad_season = await client.post(
        f"/api/admin/works/{work_id}/external-links",
        headers=headers,
        json={"source": "douban", "external_id": "1234567", "season_number": 1, "lock": True},
    )
    assert r_bad_season.status_code == 422

    # 绑定并锁定 -> 写入旧快照 -> 重绑并解锁 -> 确认旧快照已清理 -> 解绑
    r_bind = await client.post(
        f"/api/admin/works/{work_id}/external-links",
        headers=headers,
        json={"source": "douban", "external_id": "1234567", "season_number": -1, "lock": True},
    )
    assert r_bind.status_code == 200 and r_bind.json()["is_locked"] is True

    async with get_session_factory()() as session:
        session.add(
            SourceSnapshot(
                work_id=work_id,
                season_number=-1,
                source="douban",
                external_id="1234567",
                normalized_data={"title": "旧豆瓣对象"},
            )
        )
        await session.commit()

    r_rebind = await client.post(
        f"/api/admin/works/{work_id}/external-links",
        headers=headers,
        json={"source": "douban", "external_id": "7654321", "season_number": -1, "lock": False, "allow_unlock": True},
    )
    assert r_rebind.status_code == 200 and r_rebind.json()["is_locked"] is False

    async with get_session_factory()() as session:
        old_snap = await session.scalar(
            select(SourceSnapshot).where(
                SourceSnapshot.work_id == work_id,
                SourceSnapshot.source == "douban",
                SourceSnapshot.external_id == "1234567",
            )
        )
        assert old_snap is None

    r_del = await client.delete(
        f"/api/admin/works/{work_id}/external-links?source=douban&season_number=-1",
        headers=headers,
    )
    assert r_del.status_code == 200 and r_del.json()["removed"] is True


# ---------------------------------------------------------------------------
# E06: 205 条失败项游标分页全量可见 + 幂等重试不重复建批
# ---------------------------------------------------------------------------
async def test_e06_paginated_job_items_over_200_and_idempotent_retry(v124_env):
    client, _ = v124_env
    headers = await _login_admin(client)

    async with get_session_factory()() as session:
        job = IngestJob(
            job_name="大规模导入回归测试",
            source_format="emby_auto",
            media_type="movie",
            status="completed",
            total_count=205,
            processed_count=205,
            failed_count=205,
            finished_at=utcnow(),
        )
        session.add(job)
        await session.flush()
        items = []
        for idx in range(205):
            is_404 = idx < 2
            items.append(
                IngestJobItem(
                    job_id=job.id,
                    media_type="movie",
                    tmdb_id=906000 + idx,
                    status="failed",
                    error_category="not_found" if is_404 else "network",
                    error_message="TMDB 404" if is_404 else "连接超时",
                    result_summary=(
                        {"error_source": "tmdb", "error_operation": "tmdb_detail", "http_status": 404, "retryable": False}
                        if is_404
                        else {"error_source": "tmdb", "http_status": 502, "retryable": True}
                    ),
                    finished_at=utcnow(),
                )
            )
        session.add_all(items)
        await session.commit()
        job_id = job.id

    # 游标分页拉取全部 205 条，确认第 201-205 条完全可达
    collected_ids: list[int] = []
    after_id = 0
    pages = 0
    while True:
        r_page = await client.get(
            f"/api/admin/imports/jobs/{job_id}/items?status=failed&limit=50&after_id={after_id}",
            headers=headers,
        )
        assert r_page.status_code == 200
        body = r_page.json()
        assert body["total_matching"] == 205
        collected_ids.extend(it["id"] for it in body["items"])
        pages += 1
        if not body["has_more"]:
            break
        after_id = body["next_after_id"]
    assert len(set(collected_ids)) == 205
    assert pages == 5

    # 预览应跳过 2 条已确认 TMDB 404，保留 203 条可重试
    r_prev = await client.post(
        f"/api/admin/imports/jobs/{job_id}/retry-failed",
        headers=headers,
        json={"statuses": ["failed", "partial"], "apply": False},
    )
    assert r_prev.status_code == 200
    prev = r_prev.json()["preview"]
    assert prev["confirmed_404_skipped_count"] == 2
    assert prev["retryable_count"] == 203

    # 携带同一 idempotency_key 连续调用 20 次，只能产生 1 个新任务
    new_job_ids = set()
    replays = 0
    for _ in range(20):
        r_try = await client.post(
            f"/api/admin/imports/jobs/{job_id}/retry-failed",
            headers=headers,
            json={
                "statuses": ["failed", "partial"],
                "apply": True,
                "idempotency_key": "idem-e06-retry-once",
            },
        )
        assert r_try.status_code == 200
        payload = r_try.json()
        new_job_ids.add(payload["new_job_id"])
        if payload.get("idempotent_replay"):
            replays += 1
    assert len(new_job_ids) == 1
    assert replays == 19

    async with get_session_factory()() as session:
        total_jobs = int(await session.scalar(select(func.count(IngestJob.id))) or 0)
        assert total_jobs == 2


# ---------------------------------------------------------------------------
# E07: Emby 严格范围校验（禁止降级全服） + 失败隔离机制
# ---------------------------------------------------------------------------
async def test_e07_emby_strict_scope_and_failure_quarantine(v124_env, monkeypatch: pytest.MonkeyPatch):
    _, _ = v124_env

    async with get_session_factory()() as session:
        await set_setting_value(
            session,
            "runtime_config",
            {"emby": {"base_url": "http://emby.local:8096", "api_key": "k-test", "selected_library_ids": []}},
        )
        await session.commit()

    # Case A: fetch_libraries 为空 -> empty_scope，绝不能调用 fetch_top_level_items
    async def _empty_libs(self):
        return []

    async def _forbid_fetch(self, parent_ids=None):
        raise AssertionError(f"范围异常时禁止扫描媒体库！parent_ids={parent_ids}")

    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_libraries", _empty_libs)
    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_top_level_items", _forbid_fetch)
    async with get_session_factory()() as session:
        res_a = await emby_mod.scan_emby_inventory_delta(session, persist_imdb_state=False)
        assert res_a["scope_status"] == "empty_scope"
        assert res_a["new_count"] == 0

    # Case B: 勾选媒体库 ID 无效 -> invalid_scope
    async def _one_lib(self):
        return [{"id": "lib-real", "name": "电影", "collection_type": "movies"}]

    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_libraries", _one_lib)
    async with get_session_factory()() as session:
        res_b = await emby_mod.scan_emby_inventory_delta(
            session, library_ids_override=["lib-deleted"], persist_imdb_state=False
        )
        assert res_b["scope_status"] == "invalid_scope"

    # Case C: 终态失败隔离（movie:907001 确认 TMDB 404 隔离；movie:907002 曾失败后已成功，不隔离）
    async def _two_items(self, parent_ids=None):
        assert parent_ids == ["lib-real"]
        return [
            {"Type": "Movie", "Name": "坏条目404", "ProductionYear": 2024, "ProviderIds": {"Tmdb": "907001"}},
            {"Type": "Movie", "Name": "已恢复条目", "ProductionYear": 2024, "ProviderIds": {"Tmdb": "907002"}},
        ]

    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_top_level_items", _two_items)
    now = utcnow()
    async with get_session_factory()() as session:
        j1 = IngestJob(job_name="历史批次1", source_format="emby_auto", media_type="movie", status="completed")
        j2 = IngestJob(job_name="历史批次2", source_format="emby_auto", media_type="movie", status="completed")
        session.add_all([j1, j2])
        await session.flush()
        session.add_all(
            [
                IngestJobItem(
                    job_id=j1.id,
                    media_type="movie",
                    tmdb_id=907001,
                    status="failed",
                    error_category="not_found",
                    result_summary={"error_source": "tmdb", "http_status": 404},
                    finished_at=now - timedelta(days=1),
                ),
                IngestJobItem(
                    job_id=j1.id,
                    media_type="movie",
                    tmdb_id=907002,
                    status="failed",
                    error_category="network",
                    finished_at=now - timedelta(hours=5),
                ),
                IngestJobItem(
                    job_id=j2.id,
                    media_type="movie",
                    tmdb_id=907002,
                    status="succeeded",
                    finished_at=now - timedelta(hours=1),
                ),
            ]
        )
        await session.commit()

    async with get_session_factory()() as session:
        res_c = await emby_mod.scan_emby_inventory_delta(
            session, library_ids_override=["lib-real"], persist_imdb_state=False
        )
        assert res_c["scope_status"] == "ok"
        assert res_c["quarantined_failed_count"] == 1
        new_tids = [it["tmdb_id"] for it in res_c["_new_items"]]
        assert 907001 not in new_tids
        assert 907002 in new_tids


# ---------------------------------------------------------------------------
# E08: Emby 定时同步原子落库与失败回滚（入队异常绝不推进回执，重跑零重复建批）
# ---------------------------------------------------------------------------
async def test_e08_emby_sync_atomic_rollback_and_dedup(v124_env, monkeypatch: pytest.MonkeyPatch):
    _, _ = v124_env

    async with get_session_factory()() as session:
        await set_setting_value(
            session,
            "runtime_config",
            {"emby": {"base_url": "http://emby.local:8096", "api_key": "k-test", "selected_library_ids": ["lib-1"]}},
        )
        await session.commit()

    async def _libs(self):
        return [{"id": "lib-1", "name": "电影", "collection_type": "movies"}]

    async def _items(self, parent_ids=None):
        return [{"Type": "Movie", "Name": "原子同步影片", "ProductionYear": 2025, "ProviderIds": {"Tmdb": "908001"}}]

    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_libraries", _libs)
    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_top_level_items", _items)

    orig_create = ingest_jobs_mod.create_ingest_job_in_tx

    async def _boom(*args, **kwargs):
        raise RuntimeError("injected failure inside create_ingest_job_in_tx")

    def _mk_test_gate(tag: str) -> dict:
        now_g = utcnow()
        return {
            "decision_id": f"gate_e08_{tag}",
            "sampled_at": now_g.isoformat(),
            "expires_at": (now_g + timedelta(minutes=10)).isoformat(),
            "gate": "pilot_ready",
            "allowed_batch": 20,
            "reasons": ["e08_test_gate"],
        }

    monkeypatch.setattr(ingest_jobs_mod, "create_ingest_job_in_tx", _boom)
    async with get_session_factory()() as session:
        with pytest.raises(RuntimeError, match="injected failure"):
            await emby_mod.sync_from_emby_server(session, triggered_by="scheduler", gate_decision=_mk_test_gate("fail"))

    async with get_session_factory()() as session:
        assert await get_setting_value(session, "emby_auto_sync_state") is None
        assert int(await session.scalar(select(func.count(IngestJob.id))) or 0) == 0

    # 恢复后连跑两次，仅建 1 个批次且第二次零重复入队
    monkeypatch.setattr(ingest_jobs_mod, "create_ingest_job_in_tx", orig_create)
    async with get_session_factory()() as session:
        r1 = await emby_mod.sync_from_emby_server(session, triggered_by="scheduler", gate_decision=_mk_test_gate("ok1"))
        assert r1["enqueued"] == 1
        assert r1["job_id"] is not None

    async with get_session_factory()() as session:
        r2 = await emby_mod.sync_from_emby_server(session, triggered_by="scheduler", gate_decision=_mk_test_gate("ok2"))
        assert r2["enqueued"] == 0
        assert r2["job_id"] is None
        assert int(await session.scalar(select(func.count(IngestJob.id))) or 0) == 1
        receipt = await get_setting_value(session, "emby_auto_sync_state")
        assert receipt is not None and receipt.get("last_status") == "ok" and receipt.get("enqueued") == 0


# ---------------------------------------------------------------------------
# E09: 豆瓣搜索不得吞掉风控与熔断异常
# ---------------------------------------------------------------------------
async def test_e09_douban_search_propagates_circuit_and_risk_errors(monkeypatch: pytest.MonkeyPatch):
    rate_circuit_manager.reset_circuit("douban")
    client = DoubanClient({"sources": {"douban": {"enabled": True}}})

    # 强制熔断开启 -> search_subject 必须上抛 CircuitOpenError
    rate_circuit_manager.record_failure("douban", "403", is_risk_block=True, status_code=403)
    with pytest.raises(CircuitOpenError):
        await client.search_subject("繁花")

    rate_circuit_manager.reset_circuit("douban")

    async def _raise_403(*args, **kwargs):
        raise SourceFetchError("douban", "403 风控", status_code=403, is_blocked=True)

    monkeypatch.setattr(client, "request_json", _raise_403)
    with pytest.raises(SourceFetchError) as exc_info:
        await client.search_subject("繁花")
    assert exc_info.value.is_blocked is True
    rate_circuit_manager.reset_circuit("douban")


# ---------------------------------------------------------------------------
# E10: 局部源刷新（sources_filter）不得误清 partial/needs_recheck
# ---------------------------------------------------------------------------
async def test_e10_partial_sources_filter_preserves_needs_recheck(v124_env):
    _, _ = v124_env

    async with get_session_factory()() as session:
        w = Work(
            media_type="tv",
            tmdb_id=910001,
            title="豆瓣缺失待复核剧",
            sync_status="partial",
            needs_recheck=True,
            adjudication_summary="豆瓣熔断待补齐",
        )
        session.add(w)
        await session.commit()

    await ingest_mod.enrich_work_full(
        "tv",
        910001,
        sources_filter=[],
        force_download_posters=False,
    )
    async with get_session_factory()() as session:
        w2 = await session.scalar(select(Work).where(Work.tmdb_id == 910001))
        assert w2 is not None
        assert w2.needs_recheck is True
        assert w2.sync_status == "partial"
        assert "豆瓣熔断待补齐" in (w2.adjudication_summary or "")


# ---------------------------------------------------------------------------
# E11 + E15: IMDb 解析不把限流记成负缓存、公平轮转不饿死后续项、类型冲突不互切
# ---------------------------------------------------------------------------
async def test_e11_e15_imdb_ttl_fair_rotation_and_type_conflict(v124_env, monkeypatch: pytest.MonkeyPatch):
    _, _ = v124_env

    # E15-a: TMDBClient.find_by_imdb_id 遇到 429 必须抛出，遇到跨类型冲突不自动互切并记录 needs_review
    tmdb = TMDBClient({"sources": {"tmdb": {"api_key": "fake-key", "enabled": True}}})

    async def _raise_429(*args, **kwargs):
        raise SourceFetchError("tmdb", "429 too many", status_code=429, retryable=True)

    monkeypatch.setattr(tmdb, "request_json", _raise_429)
    with pytest.raises(SourceFetchError):
        await tmdb.find_by_imdb_id("tt9990001", preferred_media_type="tv")

    async def _cross_type(*args, **kwargs):
        return {"movie_results": [{"id": 888001}], "tv_results": []}

    monkeypatch.setattr(tmdb, "request_json", _cross_type)
    found = await tmdb.find_by_imdb_id("tt9990002", preferred_media_type="tv")
    assert found is None
    assert tmdb._imdb_lookup_details["tt9990002"]["status"] == "needs_review"

    # E11: 5 个仅含 IMDb ID 的 Emby 条目，imdb_batch_limit=2，前 2 条持续 429 限流 -> 后续轮次必须公平推进到第 3、4、5 条！
    # 同时验证过期 >7d 的 not_found 负缓存（tt0000005）会自动重查恢复
    async with get_session_factory()() as session:
        await set_setting_value(
            session,
            "runtime_config",
            {
                "emby": {
                    "base_url": "http://emby.local:8096",
                    "api_key": "k-test",
                    "selected_library_ids": ["lib-tv"],
                    "imdb_batch_limit": 2,
                }
            },
        )
        await set_setting_value(
            session,
            "sources_config",
            {"sources": {"tmdb": {"api_key": "fake-tmdb-key", "enabled": True}}},
        )
        await set_setting_value(
            session,
            "emby_imdb_state",
            {
                "cache": {
                    "tv:tt0000005": {
                        "not_found": True,
                        "checked_at": (utcnow() - timedelta(days=9)).isoformat(),
                    }
                },
                "retries": {},
            },
        )
        await session.commit()

    async def _libs(self):
        return [{"id": "lib-tv", "name": "剧集", "collection_type": "tvshows"}]

    async def _emby_items(self, parent_ids=None):
        return [
            {"Type": "Series", "Name": "剧1", "ProductionYear": 2024, "ProviderIds": {"Imdb": "tt0000001"}},
            {"Type": "Series", "Name": "剧2", "ProductionYear": 2024, "ProviderIds": {"Imdb": "tt0000002"}},
            {"Type": "Series", "Name": "剧3", "ProductionYear": 2024, "ProviderIds": {"Imdb": "tt0000003"}},
            {"Type": "Series", "Name": "剧4", "ProductionYear": 2024, "ProviderIds": {"Imdb": "tt0000004"}},
            {"Type": "Series", "Name": "过期负缓存恢复", "ProductionYear": 2024, "ProviderIds": {"Imdb": "tt0000005"}},
        ]

    async def _mock_find(self, imdb_id: str, preferred_media_type: str = "tv"):
        if imdb_id in ("tt0000001", "tt0000002"):
            raise SourceFetchError("tmdb", "429", status_code=429, retryable=True)
        return ("tv", 911000 + int(imdb_id[-1]))

    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_libraries", _libs)
    monkeypatch.setattr(emby_mod.EmbyClient, "fetch_top_level_items", _emby_items)
    monkeypatch.setattr(emby_mod.TMDBClient, "find_by_imdb_id", _mock_find)

    # 第 1 轮：尝试前 2 条（均 429），绝不写入 not_found=True
    async with get_session_factory()() as session:
        await emby_mod.scan_emby_inventory_delta(session, persist_imdb_state=True)
        st_after_r1 = await get_setting_value(session, "emby_imdb_state") or {}
        cache_r1 = st_after_r1.get("cache") or {}
        for bad_id in ("tv:tt0000001", "tv:tt0000002"):
            assert not (cache_r1.get(bad_id) or {}).get("not_found")

    # 第 2 轮 & 第 3 轮：后续条目必须被公平轮转到并成功解析（包括过期的 tt0000005）
    async with get_session_factory()() as session:
        await emby_mod.scan_emby_inventory_delta(session, persist_imdb_state=True)
    async with get_session_factory()() as session:
        r3 = await emby_mod.scan_emby_inventory_delta(session, persist_imdb_state=True)
        resolved_tids = {it["tmdb_id"] for it in r3["_new_items"]}
        assert {911003, 911004, 911005}.issubset(resolved_tids)


# ---------------------------------------------------------------------------
# E13: 分区保存 scheduler 配置绝不清空 emby / mediaflow 凭据
# ---------------------------------------------------------------------------
async def test_e13_partial_runtime_save_preserves_other_sections(v124_env):
    client, _ = v124_env
    headers = await _login_admin(client)

    r1 = await client.put(
        "/api/admin/settings/runtime",
        headers=headers,
        json={
            "emby": {"base_url": "http://192.168.1.10:8096", "api_key": "emby-secret-xyz", "auto_sync_enabled": True},
            "mediaflow": {"base_url": "http://192.168.1.20:8000", "api_key": "mf-secret-abc"},
        },
    )
    assert r1.status_code == 200

    # 仅提交 scheduler 分区
    r2 = await client.put(
        "/api/admin/settings/runtime",
        headers=headers,
        json={"scheduler": {"airing_interval_hours": 8, "recheck_interval_hours": 16, "patrol_batch_size": 80}},
    )
    assert r2.status_code == 200

    async with get_session_factory()() as session:
        cfg = await get_setting_value(session, "runtime_config") or {}
        assert cfg["emby"]["base_url"] == "http://192.168.1.10:8096"
        assert cfg["emby"]["api_key"] == "emby-secret-xyz"
        assert cfg["mediaflow"]["base_url"] == "http://192.168.1.20:8000"
        assert cfg["mediaflow"]["api_key"] == "mf-secret-abc"
        assert cfg["scheduler"]["airing_interval_hours"] == 8
        assert cfg["scheduler"]["recheck_interval_hours"] == 16


# ---------------------------------------------------------------------------
# E14: enrich_work_full 内部抛出 TypeError 绝不绕过 lease_guard 重试
# ---------------------------------------------------------------------------
async def test_e14_process_ingest_target_no_lease_guard_bypass(v124_env, monkeypatch: pytest.MonkeyPatch):
    _, _ = v124_env
    call_count = 0

    async def _buggy_enrich(media_type, tmdb_id, *, lease_guard=None):
        nonlocal call_count
        call_count += 1
        assert lease_guard is not None
        raise TypeError("unexpected internal type mismatch")

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _buggy_enrich)

    async with get_session_factory()() as session:
        job = IngestJob(job_name="E14测试", source_format="text", media_type="movie", status="running", total_count=1)
        session.add(job)
        await session.flush()
        item = IngestJobItem(job_id=job.id, media_type="movie", tmdb_id=914001, status="pending")
        session.add(item)
        await session.commit()

    res = await ingest_jobs_mod.process_ingest_target("movie", 914001)
    assert call_count == 1
    assert res["ok"] is False
    assert res["error_category"] == "internal"


# ---------------------------------------------------------------------------
# E17: 限流器 sleep 后复检、open 不被成功关闭、half_open 单探针、滑动窗口速率
# ---------------------------------------------------------------------------
async def test_e17_limiter_state_machine_and_sliding_window():
    mgr = SourceRateAndCircuitManager()
    mgr.update_policy("douban", rate_per_sec=5.0, jitter_max_sec=0.0, cooldown_seconds=1)
    mgr._policies["douban"].failure_threshold = 1

    # 1. open 状态下旧代 record_success 不可关闭熔断，且不清空风控历史
    gen0 = mgr.check_circuit("douban")
    mgr.record_failure("douban", "403 风控拦截", is_risk_block=True, status_code=403)
    snap1 = mgr.snapshot_status()["douban"]
    assert snap1["status"] == "open"
    assert snap1["last_risk_error"] == "403 风控拦截"

    mgr.record_success("douban", generation=gen0, latency_ms=100.0)
    snap2 = mgr.snapshot_status()["douban"]
    assert snap2["status"] == "open"
    assert snap2["last_risk_error"] == "403 风控拦截"

    # 2. 冷却到期 -> half_open 仅放行 1 个探测，第二个并发立即被拦截
    mgr._circuits["douban"].opened_at = time.monotonic() - 5.0
    probe_gen = mgr.check_circuit("douban", claim_probe=True)
    assert mgr._circuits["douban"].status == "half_open"
    with pytest.raises(CircuitOpenError):
        mgr.check_circuit("douban", claim_probe=True)
    assert mgr.snapshot_status()["douban"]["blocked_skips"] >= 1

    mgr.record_success("douban", generation=probe_gen, latency_ms=120.0)
    snap3 = mgr.snapshot_status()["douban"]
    assert snap3["status"] == "closed"
    assert snap3["last_risk_error"] == "403 风控拦截"
    assert snap3["completed_5m"] >= 1
    assert snap3["avg_latency_ms"] is not None

    # 3. sleep 期间熔断触发 -> 醒来复检直接拒绝，不计入 total_requests
    mgr.reset_circuit("douban")
    before_req = mgr.snapshot_status()["douban"]["total_requests"]
    before_skips = mgr.snapshot_status()["douban"]["blocked_skips"]
    mgr._buckets["douban"].tokens = 0.0
    mgr._buckets["douban"].last_refill = time.monotonic()

    async def _trip_during_sleep():
        await asyncio.sleep(0.05)
        mgr.record_failure("douban", "418 风控", is_risk_block=True, status_code=418)

    trip_task = asyncio.create_task(_trip_during_sleep())
    with pytest.raises(CircuitOpenError):
        await mgr.acquire("douban")
    await trip_task
    snap4 = mgr.snapshot_status()["douban"]
    assert snap4["total_requests"] == before_req
    assert snap4["blocked_skips"] > before_skips


# ---------------------------------------------------------------------------
# 阻断项校验: mediadb.sh 独立 NAS 海报备份/回滚与升级 compose 原子回滚保护
# ---------------------------------------------------------------------------
def test_mediadb_sh_nas_poster_backup_and_upgrade_guards():
    script = (PROJECT_ROOT / "mediadb.sh").read_text(encoding="utf-8")
    # 必须为纯 LF
    assert "\r\n" not in script

    # 备份必须从 $(poster_root_dir) 读取并验证 tar 完整性
    assert 'posters_dir="$(poster_root_dir)"' in script
    assert "tar -tzf" in script
    assert '"posters_source_dir"' in script
    assert '"posters_archive_layout"' in script

    # 回滚必须恢复到 $(poster_root_dir) 且含路径穿越/软链拦截
    assert "海报归档存在路径穿越风险" in script
    assert "海报归档包含不安全链接项" in script

    # 升级必须读取目标源码 __init__.py 版本并在失败时回滚 compose 覆盖
    assert "target_app_ver" in script
    assert "restore_compose_backup" in script

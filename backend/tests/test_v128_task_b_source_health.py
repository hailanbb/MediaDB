from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from httpx import ASGITransport, AsyncClient
import pytest
import pytest_asyncio
from sqlalchemy import select

from app.core.cache import cache
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import CST_TZ, current_cst_week_key
from app.core.progress import query_source_patrol_history
from app.core.queue import task_queue
from app.core.text_utils import today_cst
from app.core.usage_buffer import usage_buffer
from app.db.init_db import ALLOWED_SOURCES, init_database, set_setting_value
from app.db.models import ServiceHeartbeat, SourceDailyUsage, Work, WorkRecheckGap, utcnow
from app.db.session import close_engine, get_session_factory
from app.main import app


@pytest_asyncio.fixture()
async def task_b_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = tmp_path / "data"
    posters_dir = tmp_path / "posters"
    logs_dir = tmp_path / "logs"
    db_file = data_dir / "task_b.db"

    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_LOG_DIR", str(logs_dir))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_APP_ROLE", "api")
    monkeypatch.setenv("MEDIADB_ADMIN_USERNAME", "admin")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "TaskBTestPass#2026")
    monkeypatch.setenv("MEDIADB_JWT_SECRET", "task-b-jwt-secret-key-2026-mediadb")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "task-b-fernet-secret-key-2026-mediadb")
    monkeypatch.setenv("MEDIADB_API_KEY_PEPPER", "task-b-pepper-2026")
    monkeypatch.setenv("MEDIADB_RUN_EMBEDDED_WORKER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    usage_buffer.clear()
    task_queue.clear()
    rate_circuit_manager._circuits.clear()
    rate_circuit_manager._buckets.clear()
    rate_circuit_manager._windows.clear()

    await init_database()

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client, logs_dir

    await usage_buffer.flush()
    await task_queue.stop()
    await cache.clear()
    await close_engine()
    get_settings.cache_clear()


async def _admin_headers(client: AsyncClient) -> dict[str, str]:
    r = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "TaskBTestPass#2026"})
    assert r.status_code == 200
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


# ==================== B3-1: 快照数学口径、跨进程操作冷却合并、实例去重、心跳缺失与复位同步 ====================

@pytest.mark.asyncio
async def test_b3_snapshot_rates_op_cooldowns_dedup_and_reset_sync(task_b_env):
    client, _logs_dir = task_b_env
    headers = await _admin_headers(client)
    factory = get_session_factory()
    now = utcnow()
    today_str = today_cst().isoformat()

    op_until_early = (now + timedelta(seconds=120)).isoformat()
    op_until_late = (now + timedelta(seconds=360)).isoformat()

    async with factory() as db:
        # 四源当日合计 64,786: TMDB 44480 + 豆瓣 7804 + Bangumi 1099 + NeoDB 11403
        for src, cnt in (("tmdb", 44480), ("douban", 7804), ("bangumi", 1099), ("neodb", 11403)):
            db.add(SourceDailyUsage(day_cst=today_str, source=src, request_count=cnt, updated_at=now))

        # 写入未知历史缺项与豆瓣缺项：确认 unknown 单列不摊给豆瓣
        w1 = Work(media_type="tv", tmdb_id=910001, title="Gap Split Test", category_group="tv", sync_status="partial", needs_recheck=True)
        db.add(w1)
        await db.flush()
        db.add_all(
            [
                WorkRecheckGap(work_id=w1.id, source="douban", resource_kind="work_meta", season_number=-1, status="open"),
                WorkRecheckGap(work_id=w1.id, source="unknown", resource_kind="legacy_unclassified", season_number=-1, status="open"),
            ]
        )

        # 模拟两个共享相同 instance_id 的心跳行（验证去重仅采纳较新一行）+ 另一独立存活 scheduler 实例
        worker_sh = {
            "tmdb": {
                "status": "closed",
                "sent_1m": 3,
                "sent_5m": 29,
                "completed_5m": 29,
                "errors_5m": 0,
                "latency_sum_5m": 29 * 273.2,
                "p50_latency_ms_5m": 248.5,
                "p95_latency_ms_5m": 396.9,
                "total_requests": 44480,
                "total_failures": 0,
            },
            "douban": {
                "status": "closed",
                "sent_1m": 12,
                "sent_5m": 60,
                "completed_5m": 60,
                "errors_5m": 0,
                "latency_sum_5m": 60 * 382.0,
                "p50_latency_ms_5m": 265.4,
                "p95_latency_ms_5m": 1340.0,
                "total_requests": 7804,
                "total_failures": 0,
                "http_403_418_count": 2,
                "risk_block_count": 1,
                "channel_stats": {"frodo_ok": 29, "web_fallback_ok": 3},
                "last_error": "HTTP 403 via http://user:secret_pass@10.0.0.2:7890?api_key=MY_SECRET_TOKEN",
            },
            "bangumi": {
                "status": "closed",
                "sent_1m": 0,
                "sent_5m": 0,
                "completed_5m": 0,
                "errors_5m": 0,
                "latency_sum_5m": 0.0,
                "p50_latency_ms_5m": None,
                "p95_latency_ms_5m": None,
            },
            "neodb": {
                "status": "closed",
                "sent_1m": 3,
                "sent_5m": 16,
                "completed_5m": 16,
                "errors_5m": 0,
                "latency_sum_5m": 16 * 272.6,
                "p50_latency_ms_5m": 252.6,
                "p95_latency_ms_5m": 371.3,
                "http_429_count": 5,
                "operation_cooldowns": {"lookup_by_url": op_until_late},
                "operation_stats": {"lookup_by_url": {"sent": 10, "ok": 5, "fail": 5, "http_429": 5, "timeout": 0}},
            },
        }
        stale_dup_sh = {
            "douban": {"status": "closed", "sent_1m": 999, "sent_5m": 999},
        }
        sched_sh = {
            "neodb": {
                "status": "closed",
                "sent_1m": 0,
                "sent_5m": 0,
                "completed_5m": 0,
                "errors_5m": 0,
                "operation_cooldowns": {"lookup_by_url": op_until_early},
            }
        }
        db.add_all(
            [
                ServiceHeartbeat(
                    service_key="worker-old-slot",
                    role="worker",
                    instance_id="worker-inst-same",
                    status="ok",
                    version="1.2.8",
                    build_commit="0312c99",
                    meta_json={"sources_health": stale_dup_sh, "applied_sources_revision": 1},
                    updated_at=now - timedelta(seconds=20),
                ),
                ServiceHeartbeat(
                    service_key="worker",
                    role="worker",
                    instance_id="worker-inst-same",
                    status="ok",
                    version="1.2.8",
                    build_commit="0312c99",
                    meta_json={"sources_health": worker_sh, "applied_sources_revision": 1},
                    updated_at=now - timedelta(seconds=3),
                ),
                ServiceHeartbeat(
                    service_key="scheduler",
                    role="scheduler",
                    instance_id="sched-inst-1",
                    status="ok",
                    version="1.2.8",
                    build_commit="0312c99",
                    meta_json={"sources_health": sched_sh, "applied_sources_revision": 1},
                    updated_at=now - timedelta(seconds=5),
                ),
            ]
        )
        await db.commit()

    # 权限校验：未授权访问总览与历史均拒绝
    assert (await client.get("/api/admin/dashboard")).status_code in (401, 403)
    assert (await client.get("/api/admin/dashboard/source-history?source=douban&range=6h")).status_code in (401, 403)

    dash = (await client.get("/api/admin/dashboard", headers=headers)).json()
    sh = dash["sources_health"]

    # 1. 复现 B3 四源快照数值与比例
    assert sh["douban"]["sent_5m"] == 60 and sh["douban"]["actual_rpm_5m"] == 12.0
    assert sh["douban"]["rate_per_sec"] == 0.2
    assert (sh["douban"]["sent_5m"] / (5 * 60 * sh["douban"]["rate_per_sec"])) == 1.0  # 100%
    assert sh["douban"]["status"] == "closed"  # 达到速率上限不等于收到 429 或整源暂停！
    assert sh["douban"]["http_403_418_count"] == 2 and sh["douban"]["risk_block_count"] == 1

    assert sh["tmdb"]["actual_rpm_5m"] == 5.8 and sh["tmdb"]["actual_rpm_1m"] == 3.0
    assert sh["neodb"]["actual_rpm_5m"] == 3.2
    assert sh["bangumi"]["sent_5m"] == 0 and sh["bangumi"]["avg_latency_ms"] is None

    today_sum = sum(sh[k]["today_requests"] for k in ALLOWED_SOURCES)
    assert today_sum == 64786

    # 2. 未知历史标记单列，绝不摊给豆瓣
    gaps_by_src = dash["adjudication_healing"]["gaps_by_source"]
    assert gaps_by_src["douban"]["open"] == 1
    assert gaps_by_src["unknown"]["open"] == 1

    # 3. 单操作冷却合并：取最晚截止时间，且不会把单操作 429 扩大成整源 open
    assert sh["neodb"]["status"] == "closed"
    assert sh["neodb"]["operation_cooldowns"]["lookup_by_url"] == op_until_late

    # 4. 脱敏核验：代理密码与 URL 中的 api_key 绝不回传前端
    assert "secret_pass" not in json.dumps(sh, ensure_ascii=False)
    assert "MY_SECRET_TOKEN" not in json.dumps(sh, ensure_ascii=False)

    # 5. 心跳过期但存在未过期的已知整源暂停时，保留暂停提示；且手动重置在 worker 未同步前返回 reset_synced=False
    future_cd = (now + timedelta(seconds=500)).isoformat()
    async with factory() as db:
        hb_w = await db.get(ServiceHeartbeat, "worker")
        hb_old = await db.get(ServiceHeartbeat, "worker-old-slot")
        assert hb_w is not None and hb_old is not None
        await db.delete(hb_old)
        hb_w.updated_at = now - timedelta(seconds=120)  # worker 心跳过期 -> telemetry_incomplete=True
        hb_w.meta_json = {
            "sources_health": {
                "douban": {
                    "status": "open",
                    "retry_after_seconds": 500,
                    "cooldown_until": future_cd,
                }
            }
        }
        await db.commit()

    dash_stale = (await client.get("/api/admin/dashboard?refresh=1", headers=headers)).json()
    assert dash_stale["sources_health"]["douban"]["telemetry_incomplete"] is True
    assert dash_stale["sources_health"]["douban"]["status"] == "open", "存在已知未到期暂停时即使采样不全也必须保留暂停状态"

    # 非法来源拒绝
    bad_reset = await client.post("/api/admin/sources/invalid_src/reset-circuit", headers=headers)
    assert bad_reset.status_code == 422

    # worker 离线或未消费复位信号时，reset_synced 必须为 False，不得谎报全部恢复
    ok_reset = await client.post("/api/admin/sources/douban/reset-circuit", headers=headers)
    assert ok_reset.status_code == 200
    assert ok_reset.json()["reset_synced"] is False


# ==================== B3-2: 历史巡检曲线（113/91/18 分布、NeoDB 236->0 重计、跨周、断采、2000 点截断） ====================

@pytest.mark.asyncio
async def test_b3_source_history_counts_counter_reset_gaps_and_truncation(task_b_env):
    client, logs_dir = task_b_env
    headers = await _admin_headers(client)

    # 非法参数拒绝
    assert (await client.get("/api/admin/dashboard/source-history?source=bad&range=6h", headers=headers)).status_code == 422
    assert (await client.get("/api/admin/dashboard/source-history?source=douban&range=99d", headers=headers)).status_code == 422

    # 构造复现 222 个时间点：豆瓣 113 次 closed、91 次 open、18 次 half_open；
    # NeoDB 在第 218 点 http_429=236，第 219 点重启变为 http_429=0；中间插入一次 25 分钟断采跨周。
    base_end = datetime(2026, 12, 22, 21, 28, 25, tzinfo=CST_TZ)
    douban_statuses = (["closed"] * 113) + (["open"] * 91) + (["half_open"] * 18)
    assert len(douban_statuses) == 222

    stamps: list[datetime] = []
    cur_t = base_end
    for idx in range(222):
        stamps.append(cur_t)
        # 在倒数第 50 点制造 25 分钟断采（> 15 分钟阈值 -> gap_before=True）
        step_min = 25 if idx == 50 else 5
        cur_t = cur_t - timedelta(minutes=step_min)
    stamps.reverse()

    for idx, ts in enumerate(stamps):
        wk = current_cst_week_key(ts)
        p = logs_dir / wk / "weekly-patrol-history.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        neodb_429 = 236 if idx <= 216 else 0
        rec = {
            "ts_cst": ts.isoformat(),
            "recheck_works_total": 4500,
            "due_recheck_works": 800,
            "sources_5m": {
                "douban": {
                    "status": douban_statuses[idx],
                    "sent_5m": 60 if douban_statuses[idx] == "closed" else 0,
                    "avg_latency_ms": 382.0 if douban_statuses[idx] == "closed" else None,
                    "http_429": 0,
                    "risk_blocks": idx // 15,
                },
                "neodb": {
                    "status": "closed",
                    "sent_5m": 16,
                    "avg_latency_ms": 272.6,
                    "http_429": neodb_429,
                    "risk_blocks": 0,
                },
            },
        }
        with p.open("a", encoding="utf-8") as fp:
            fp.write(json.dumps(rec, ensure_ascii=False) + "\n")
            if idx == 100:
                # 写入重复时间戳验证去重
                fp.write(json.dumps(rec, ensure_ascii=False) + "\n")

    # 追加半截损坏尾行验证容错
    last_file = logs_dir / current_cst_week_key(base_end) / "weekly-patrol-history.jsonl"
    with last_file.open("a", encoding="utf-8") as fp:
        fp.write('{"ts_cst": "2026-12-22T21:33')

    db_hist = query_source_patrol_history(logs_dir, source="douban", range_key="available", now=base_end)
    assert db_hist["total_points"] == 222
    assert db_hist["status_counts"] == {"closed": 113, "open": 91, "half_open": 18}
    assert any(pt["gap_before"] is True for pt in db_hist["points"]), "超过 15 分钟断采必须标记 gap_before=True"
    # 旧记录缺少新采样字段时必须返回 None (JSON null)
    assert db_hist["points"][0]["operation_cooldowns"] is None
    assert db_hist["points"][0]["sampled_roles"] is None

    neo_hist = query_source_patrol_history(logs_dir, source="neodb", range_key="available", now=base_end)
    assert neo_hist["total_points"] == 222
    assert neo_hist["counter_resets"] == 1
    reset_pts = [pt for pt in neo_hist["points"] if pt["restart_reset"]]
    assert len(reset_pts) == 1 and reset_pts[0]["http_429"] == 0

    # 通过 HTTP 接口验证返回结构、真实点数与 2000 点截断上限
    api_hist = await client.get("/api/admin/dashboard/source-history?source=douban&range=available", headers=headers)
    assert api_hist.status_code == 200
    body = api_hist.json()
    assert body["source"] == "douban" and len(body["points"]) == 222 and body["truncated"] is False

    # 验证超过 2000 点时自动有界截断并标记 truncated=True
    big_dir = logs_dir.parent / "logs_big"
    big_week_file = big_dir / current_cst_week_key(base_end) / "weekly-patrol-history.jsonl"
    big_week_file.parent.mkdir(parents=True, exist_ok=True)
    with big_week_file.open("w", encoding="utf-8") as fp:
        for i in range(2150):
            ts = base_end - timedelta(minutes=(2150 - i))
            fp.write(
                json.dumps(
                    {
                        "ts_cst": ts.isoformat(),
                        "sources_5m": {"tmdb": {"status": "closed", "sent_5m": 20, "http_429": 0, "risk_blocks": 0}},
                    }
                )
                + "\n"
            )
    trunc_hist = query_source_patrol_history(big_dir, source="tmdb", range_key="available", now=base_end)
    assert trunc_hist["truncated"] is True
    assert trunc_hist["total_points"] == 2000


@pytest.mark.asyncio
async def test_b05_backlog_history_api_and_efficiency_metrics(task_b_env):
    """验证全库积压三线历史接口（6h/24h/available、长断点断线、缺字段不插零）与总览效率指标"""
    from app.core.progress import query_backlog_patrol_history

    client, logs_dir = task_b_env
    headers = await _admin_headers(client)

    assert (await client.get("/api/admin/dashboard/backlog-history?range=24h")).status_code == 401
    assert (await client.get("/api/admin/dashboard/backlog-history?range=99d", headers=headers)).status_code == 422

    base_end = datetime(2026, 12, 22, 21, 28, 25, tzinfo=CST_TZ)
    wk = current_cst_week_key(base_end)
    p = logs_dir / wk / "weekly-patrol-history.jsonl"
    p.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        {"ts_cst": (base_end - timedelta(hours=8)).isoformat(), "recheck_works_total": 5200, "due_recheck_works": 400},
        {"ts_cst": (base_end - timedelta(minutes=30)).isoformat(), "recheck_works_total": 4600, "due_recheck_works": 700, "db_pending_unique": 520, "dispatched": 50, "oldest_overdue_seconds": 3600},
        {"ts_cst": base_end.isoformat(), "recheck_works_total": 4483, "due_recheck_works": 869, "db_pending_unique": 676, "dispatched": 50, "oldest_overdue_seconds": 7637},
    ]
    with p.open("w", encoding="utf-8") as fp:
        for r in rows:
            fp.write(json.dumps(r, ensure_ascii=False) + "\n")

    hist_all = query_backlog_patrol_history(logs_dir, range_key="available", now=base_end)
    assert hist_all["total_points"] == 3
    assert hist_all["points"][0]["db_pending_unique"] is None
    assert hist_all["points"][1]["gap_before"] is True
    assert hist_all["points"][2]["gap_before"] is True
    assert hist_all["delta"] == {"recheck_works_total": -717, "due_recheck_works": 469}

    hist_6h = query_backlog_patrol_history(logs_dir, range_key="6h", now=base_end)
    assert hist_6h["total_points"] == 2

    api_res = await client.get("/api/admin/dashboard/backlog-history?range=available", headers=headers)
    assert api_res.status_code == 200
    body = api_res.json()
    assert body["range"] == "available" and len(body["points"]) == 3

    dash_res = await client.get("/api/admin/dashboard", headers=headers)
    assert dash_res.status_code == 200
    dash = dash_res.json()
    eff = dash.get("efficiency_metrics")
    assert isinstance(eff, dict)
    for k in (
        "today_four_sources_requests",
        "today_resolved_gaps",
        "resolved_gaps_per_100_requests",
        "duplicate_wake_rate_pct",
        "fast_queue_size",
        "bulk_queue_size",
    ):
        assert k in eff

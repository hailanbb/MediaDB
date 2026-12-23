from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
import sqlite3
import time

from httpx import ASGITransport, AsyncClient
import pytest
import pytest_asyncio
from sqlalchemy import event, text

from app.core.cache import cache
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.queue import task_queue
from app.db.init_db import ALLOWED_SOURCES, CURRENT_SCHEMA_VERSION, init_database
from app.db.models import IngestJob, IngestJobItem, utcnow
from app.db.session import close_engine, get_engine, get_session_factory
from app.main import app
from app.services.ingest_jobs import _claim_items_tx, _run_db_write_with_retry, _settle_items_tx


def _seed_6000_works_7537_seasons_10201_gaps(db_path: Path) -> dict[str, int]:
    """
    按任务书第 7 节与复盘第 6 节构造精确的本地规模对账数据集（绝不触碰任何真实生产数据）：
    - 6,000 部非演示作品（其中电视剧 category_group='tv' 4,800 部，电影 900 部，动漫 300 部）；
    - 7,537 季（含 48 季 mediaflow_pt_verified、86 季待确认 [50 auto_priority_recheck + 36 mediaflow_pt_tentative_lower_bound]）；
    - 10,201 个结构化缺项（分布于 4,483 部 needs_recheck=True 作品，其中 869 部已到期 due）；
    - 44 条历史失败明细（分布在 2 个批次与多种原因，其中部分作品后续已恢复 ready）+ 双优先级 pending/claimed 队列样本。
    """
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=OFF")

    now = utcnow()
    now_s = now.replace(tzinfo=None).isoformat(sep=" ")
    due_s = (now - timedelta(minutes=25)).replace(tzinfo=None).isoformat(sep=" ")
    fut_s = (now + timedelta(hours=6)).replace(tzinfo=None).isoformat(sep=" ")

    works_rows = []
    search_rows = []
    for wid in range(1, 6001):
        tmdb_id = 2_000_000 + wid
        if wid <= 4800:
            mt, cg, sub = "tv", "tv", "欧美剧"
        elif wid <= 5100:
            mt, cg, sub = "tv", "anime", "日本番剧"
        else:
            mt, cg, sub = "movie", "movie", "欧美"

        # 精确 4,483 部待复核作品（wid 1..4483），其中前 869 部到期 due，其余排期在未来
        needs_rec = 1 if wid <= 4483 else 0
        if needs_rec:
            sync_st = "partial" if (wid % 3 != 0) else "ready"
            next_chk = due_s if wid <= 869 else fut_s
        else:
            sync_st = "enriching" if (wid > 4483 and wid <= 4520) else "ready"
            next_chk = fut_s

        works_rows.append(
            (
                wid, mt, tmdb_id, cg, sub, f"规模样本{wid}", f"Orig {wid}", f"En {wid}", f"guimo{wid}",
                "[]", 1 if cg == "anime" else 0, "2024-01-01", 2024, "ended", None,
                "规模基准测试简介", "", '["剧情"]', "[]", '["US"]', "en", 45, 8.0,
                '{"tmdb":{"score":8.0,"votes":100}}', "TV-14", '["Studio"]', None, None,
                "[1]" if mt == "tv" else "[]", None, None, None,
                sync_st, needs_rec, "", "{}", 1, 0, now_s, next_chk, now_s, now_s, now_s,
            )
        )
        search_rows.append(
            (wid, mt, tmdb_id, 2024, "US", f"规模样本{wid}", f"规模样本{wid}", f"gui mo {wid}", "", now_s)
        )

    conn.executemany(
        """
        INSERT INTO works (
            id, media_type, tmdb_id, category_group, sub_category, title, original_title, en_title, sort_title,
            aliases, is_anime, first_air_date, release_year, work_status, end_date,
            overview, tagline, genres, tags, origin_country, original_language, episode_run_time, community_rating,
            multi_ratings, content_rating, studios, poster_local_path, poster_source_url,
            seasons_present, theatrical_date, digital_date, physical_date,
            sync_status, needs_recheck, adjudication_summary, field_locks, data_version, is_demo,
            last_synced_at, next_check_at, last_accessed_at, created_at, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        works_rows,
    )
    conn.executemany(
        """
        INSERT INTO search_documents (
            work_id, media_type, tmdb_id, release_year, origin_country_csv,
            title_norm, all_titles_text, pinyin_text, credits_text, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?)
        """,
        search_rows,
    )

    # 精确生成 7,537 季：5,100 部剧集各 1 季 (5,100) + 前 2,437 部剧集各补第 2 季 (2,437) = 7,537 季
    # 其中：wid 1..48 S1 为 mediaflow_pt_verified (48 季)；wid 49..98 S1 为 auto_priority_recheck (50 季)；
    # wid 99..134 S1 为 mediaflow_pt_tentative_lower_bound (36 季) -> 待确认合计 86 季！
    seasons_rows = []
    for wid in range(1, 5101):
        if wid <= 48:
            adj = "mediaflow_pt_verified"
        elif wid <= 98:
            adj = "auto_priority_recheck"
        elif wid <= 134:
            adj = "mediaflow_pt_tentative_lower_bound"
        else:
            adj = "tmdb_douban_consensus"
        seasons_rows.append(
            (wid, 1, "第 1 季", "", "2024-01-01", 2024, 12, "finished", 0, adj, "{}", 12, 12, 12, "2024-03-01", None, "{}", now_s)
        )
    for wid in range(1, 2438):
        seasons_rows.append(
            (wid, 2, "第 2 季", "", "2025-01-01", 2025, 10, "finished", 0, "tmdb_douban_consensus", "{}", 10, 10, 10, "2025-03-01", None, "{}", now_s)
        )
    assert len(seasons_rows) == 7537

    conn.executemany(
        """
        INSERT INTO seasons (
            work_id, season_number, season_name, season_overview, season_air_date, season_year,
            total_episodes, season_broadcast_status, continuing_announcement, adjudication_source,
            pt_evidence, regular_episode_count, aired_regular_count, dated_regular_count,
            last_episode_air_date, next_episode_air_date, field_locks, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        seasons_rows,
    )

    # 精确生成 10,201 条未解决缺口（覆盖全部 4,483 部待复核作品：4,483 * 2 + 1,235 = 10,201）
    gaps_rows = []
    for wid in range(1, 4484):
        gaps_rows.append((wid, "douban", "work_meta", -1, "source_error_or_cooldown", "open", None, None, 1, "403", "{}", now_s, now_s, None))
        gaps_rows.append((wid, "neodb", "work_meta", -1, "source_error_or_cooldown", "open", None, None, 1, "429", "{}", now_s, now_s, None))
    for wid in range(1, 1236):
        src = "unknown" if wid <= 600 else "tmdb"
        rk = "legacy_unclassified" if src == "unknown" else "season"
        sn = -1 if src == "unknown" else 1
        gaps_rows.append((wid, src, rk, sn, "extra_gap", "open", None, None, 1, "", "{}", now_s, now_s, None))
    assert len(gaps_rows) == 10201

    conn.executemany(
        """
        INSERT INTO work_recheck_gaps (
            work_id, source, resource_kind, season_number, reason, status,
            last_verified_at, next_allowed_at, attempt_count, last_error, evidence_json,
            created_at, updated_at, resolved_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        gaps_rows,
    )

    # 构造 44 条失败明细（Job #1: 30 条 not_found，Job #2: 14 条 rate_limited，其中 6 条对应已 ready 作品）+ 20 条 pending/claimed
    conn.execute(
        """
        INSERT INTO ingest_jobs (
            id, job_name, job_kind, media_type, source_format, priority,
            submitted_count, duplicate_count, skipped_count, total_count,
            processed_count, success_count, partial_count, failed_count,
            status, needs_reconciliation, failed_items, created_at, updated_at, finished_at
        ) VALUES
            (1, '模拟批次1', 'user_batch', 'tv', 'emby_api', 'bulk', 30, 0, 0, 30, 30, 0, 0, 30, 'failed', 0, '[]', ?, ?, ?),
            (2, '模拟批次2', 'user_batch', 'tv', 'emby_auto', 'bulk', 34, 0, 0, 34, 14, 0, 0, 14, 'running', 0, '[]', ?, ?, NULL)
        """,
        (now_s, now_s, now_s, now_s, now_s),
    )
    items_rows = []
    for k in range(30):
        # 不存在的 tmdb_id 9_900_000 + k -> 模拟 404 未建档失败
        items_rows.append((1, "tv", 9_900_000 + k, 2, "failed", 3, 3, None, None, 0, None, None, "emby_api", "{}", "not_found", "404", "{}", "{}", now_s, now_s, now_s))
    for k in range(14):
        # 前 6 条对应 wid 4601..4606（已是 ready 且 needs_recheck=0），其余 8 条未建档
        tid = (2_000_000 + 4601 + k) if k < 6 else (9_910_000 + k)
        items_rows.append((2, "tv", tid, 2, "failed", 3, 3, None, None, 0, None, None, "emby_auto", "{}", "rate_limited", "429", "{}", "{}", now_s, now_s, now_s))
    for k in range(10):
        items_rows.append((2, "tv", 9_920_000 + k, 1, "pending", 0, 3, None, None, 0, None, None, "scheduler_patrol", "{}", "", "", "{}", "{}", now_s, now_s, None))
    for k in range(10):
        items_rows.append((2, "tv", 9_930_000 + k, 2, "pending", 0, 3, None, None, 0, None, None, "emby_auto", "{}", "", "", "{}", "{}", now_s, now_s, None))

    conn.executemany(
        """
        INSERT INTO ingest_job_items (
            job_id, media_type, tmdb_id, priority, status, attempt_count, max_attempts,
            next_retry_at, lease_owner, lease_generation, claimed_at, lease_expires_at,
            source_origin, target_scope, error_category, error_message,
            failed_seasons_by_source, result_summary, created_at, updated_at, finished_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        items_rows,
    )

    conn.commit()
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.close()
    return {"works": 6000, "seasons": 7537, "gaps": 10201, "failed": 44}


@pytest_asyncio.fixture()
async def task_f_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = tmp_path / "data"
    posters_dir = tmp_path / "posters"
    db_file = data_dir / "task_f_scale.db"

    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_ADMIN_USERNAME", "admin")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "TaskFTestPass#2026")
    monkeypatch.setenv("MEDIADB_JWT_SECRET", "task-f-jwt-secret-key-2026-mediadb")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "task-f-fernet-secret-key-2026-mediadb")
    monkeypatch.setenv("MEDIADB_API_KEY_PEPPER", "task-f-pepper-2026")
    monkeypatch.setenv("MEDIADB_RUN_EMBEDDED_WORKER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    task_queue.clear()
    for src in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(src)

    await init_database()
    await close_engine()
    _seed_6000_works_7537_seasons_10201_gaps(db_file)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        r = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "TaskFTestPass#2026"})
        assert r.status_code == 200
        headers = {"Authorization": f"Bearer {r.json()['access_token']}"}
        yield client, headers, db_file

    await task_queue.stop()
    task_queue.clear()
    await cache.clear()
    await close_engine()
    get_settings.cache_clear()


@pytest.mark.asyncio
async def test_f01_scale_6000_works_7537_seasons_10201_gaps_sql_budget_and_three_reconcile_sqls(task_f_env):
    """
    验证第 7 节规模与对账基线：
    1. 6,000 部作品、7,537 季、10,201 个缺项下，总览 GET /api/admin/dashboard 查询恒定 <= 22 条 SELECT（零按作品/按季循环 N+1）；
    2. 复盘第 6 节三条只读对账 SQL 结果与总览 API、分页明细（待确认 86、已确认 48、失败 44）精确一致；
    3. 连续再次调用 init_database() 零迁移重写。
    """
    client, headers, _ = task_f_env

    # 验证再次普通启动 schema 已达标、零 DDL
    second_init = await init_database()
    assert second_init["schema_version"] == CURRENT_SCHEMA_VERSION
    assert second_init["schema_actions"] == []

    engine = get_engine()
    select_queries: list[str] = []

    def _on_exec(conn, cursor, statement, parameters, context, executemany):
        st = statement.lstrip().upper()
        if st.startswith("SELECT"):
            select_queries.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", _on_exec)
    try:
        await cache.clear()
        t0 = time.perf_counter()
        resp = await client.get("/api/admin/dashboard", headers=headers)
        cold_ms = (time.perf_counter() - t0) * 1000.0
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _on_exec)

    assert resp.status_code == 200
    assert len(select_queries) <= 22, f"总览 SELECT 查询数超限 ({len(select_queries)} > 22)，疑似存在循环查询"
    assert cold_ms < 2500.0

    t1 = time.perf_counter()
    resp_warm = await client.get("/api/admin/dashboard", headers=headers)
    warm_ms = (time.perf_counter() - t1) * 1000.0
    assert resp_warm.status_code == 200
    print(f"\n[SCALE_6K_DASHBOARD] cold_ms={cold_ms:.2f} cold_selects={len(select_queries)} warm_ms={warm_ms:.2f}")

    dash = resp.json()
    ah = dash["adjudication_healing"]
    assert ah["recheck_works_total"] == 4483
    assert ah["due_recheck_works"] == 869
    assert ah["open_gaps_total"] == 10201
    assert ah["pt_verified_seasons"] == 48
    assert ah["pending_recheck_seasons"] == 86

    # 执行复盘第 6 节三条只读对账 SQL 并与总览 API 比对
    factory = get_session_factory()
    async with factory() as s:
        # SQL 1：电视剧三类互斥计数
        tv_sql = (
            await s.execute(
                text(
                    """
                    SELECT COUNT(*) AS tv_total,
                           COUNT(CASE WHEN sync_status = 'ready' AND NOT needs_recheck THEN 1 END) AS complete,
                           COUNT(CASE WHEN needs_recheck THEN 1 END) AS recheck,
                           COUNT(CASE WHEN sync_status <> 'ready' AND NOT needs_recheck THEN 1 END) AS other_incomplete
                    FROM works
                    WHERE NOT is_demo AND category_group = 'tv'
                    """
                )
            )
        ).mappings().one()
        assert tv_sql["tv_total"] == 4800
        assert tv_sql["complete"] + tv_sql["recheck"] + tv_sql["other_incomplete"] == tv_sql["tv_total"]
        assert ah["tv_progress"] == {
            "total": tv_sql["tv_total"],
            "complete": tv_sql["complete"],
            "recheck": tv_sql["recheck"],
            "other": tv_sql["other_incomplete"],
        }

        # SQL 2：失败按原批次和原因分组，保留无法建档记录
        fail_sql = (
            await s.execute(
                text(
                    """
                    SELECT i.job_id, j.job_kind, j.source_format, COALESCE(NULLIF(i.error_category, ''), 'unknown') AS reason,
                           COUNT(*) AS failed_items,
                           COUNT(CASE WHEN w.sync_status = 'ready' AND NOT w.needs_recheck THEN 1 END) AS now_ready,
                           MAX(i.finished_at) AS last_failure
                    FROM ingest_job_items i
                    JOIN ingest_jobs j ON j.id = i.job_id
                    LEFT JOIN works w ON w.media_type = i.media_type AND w.tmdb_id = i.tmdb_id
                    WHERE i.status = 'failed'
                    GROUP BY i.job_id, j.job_kind, j.source_format, i.error_category
                    ORDER BY last_failure DESC
                    """
                )
            )
        ).mappings().all()
        assert sum(int(r["failed_items"]) for r in fail_sql) == 44
        assert sum(int(r["now_ready"]) for r in fail_sql) == 6

        # SQL 3：查看两类队列待处理分组
        q_sql = (
            await s.execute(
                text(
                    """
                    SELECT priority, status, COUNT(*) AS task_rows, MIN(created_at) AS oldest_created,
                           MIN(next_retry_at) AS earliest_retry
                    FROM ingest_job_items
                    WHERE status IN ('pending', 'claimed')
                    GROUP BY priority, status
                    ORDER BY priority, status
                    """
                )
            )
        ).mappings().all()
        by_prio = {(int(r["priority"]), str(r["status"])): int(r["task_rows"]) for r in q_sql}
        assert by_prio == {(1, "pending"): 10, (2, "pending"): 10}

    # 分页完整读取待确认 86、已确认 48、失败 44 条明细并与预设总数对账
    for kind, expected_total in (("pending", 86), ("verified", 48), ("failed", 44)):
        collected = []
        page = 1
        while True:
            r_it = await client.get(
                f"/api/admin/dashboard/items?kind={kind}&page={page}&page_size=30",
                headers=headers,
            )
            assert r_it.status_code == 200
            body = r_it.json()
            chunk = body["items"]
            collected.extend(chunk)
            if not body["has_more"] or not chunk:
                break
            page += 1
        assert len(collected) == expected_total


@pytest.mark.asyncio
async def test_f02_dual_consumer_exclusive_claim_and_stale_generation_rejection(task_f_env):
    """
    验证多消费者并发排他领取与旧租约代次防回写：
    - 两个消费者并发抢领同一目标，严格只有 1 个成功领取；
    - 租约失效被新消费者重领后，旧消费者的旧 lease_generation 结算被严格拒绝（settled_count == 0）。
    """
    _, _, _ = task_f_env
    factory = get_session_factory()
    async with factory() as s:
        j = IngestJob(job_name="f02-race", media_type="tv", source_format="json", total_count=1, status="queued")
        s.add(j)
        await s.flush()
        it = IngestJobItem(job_id=j.id, media_type="tv", tmdb_id=888777, priority=1, status="pending")
        s.add(it)
        await s.commit()
        item_id = int(it.id)

    c1, c2 = await asyncio.gather(
        _run_db_write_with_retry(_claim_items_tx, "tv", 888777, lease_owner="worker-alpha", lease_seconds=60),
        _run_db_write_with_retry(_claim_items_tx, "tv", 888777, lease_owner="worker-beta", lease_seconds=60),
    )
    winners = [c for c in (c1, c2) if c]
    assert len(winners) == 1, "并发抢领同一目标只能有唯一胜出者"
    win_claim = winners[0][0]
    first_owner = "worker-alpha" if c1 else "worker-beta"
    first_gen = int(win_claim["lease_generation"])

    # 模拟租约过期后被第二个消费者接管（代次递增）
    async with factory() as s:
        row = await s.get(IngestJobItem, item_id)
        assert row is not None
        row.status = "pending"
        row.lease_owner = None
        row.lease_expires_at = None
        await s.commit()

    c_new = await _claim_items_tx("tv", 888777, lease_owner="worker-gamma", lease_seconds=60)
    assert len(c_new) == 1
    new_gen = int(c_new[0]["lease_generation"])
    assert new_gen > first_gen

    # 旧消费者携带旧代次尝试延迟结算 -> 必须被拒绝
    stale_settle = await _settle_items_tx(
        [item_id],
        media_type="tv",
        tmdb_id=888777,
        lease_owner=first_owner,
        lease_generations={item_id: first_gen},
        outcome="succeeded",
    )
    assert stale_settle["settled_count"] == 0

    # 新消费者正常结算 -> 成功落盘
    valid_settle = await _settle_items_tx(
        [item_id],
        media_type="tv",
        tmdb_id=888777,
        lease_owner="worker-gamma",
        lease_generations={item_id: new_gen},
        outcome="succeeded",
    )
    assert valid_settle["settled_count"] == 1

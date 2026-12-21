from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import random
import sqlite3
import statistics
import sys
import tempfile
import time

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "backend"))

import httpx  # noqa: E402
from sqlalchemy import func, select  # noqa: E402

from app.core.cache import cache  # noqa: E402
from app.core.config import get_settings  # noqa: E402
from app.core.usage_buffer import usage_buffer  # noqa: E402
from app.db.init_db import init_database  # noqa: E402
from app.db.models import IngestJobItem  # noqa: E402
from app.db.session import close_engine, configure_database, get_session_factory  # noqa: E402
from app.main import app  # noqa: E402

API_KEY = "md_dev_mediaflow_key_2026"


def _seed_sqlite_bulk_works(db_path: Path, total_works: int, seasons_per_work: int = 3) -> float:
    """使用原生 sqlite3 批量写入 N 部作品 + N*3 季 + SearchDocument，快速构造真实大规模只读/并发数据集"""
    t0 = time.perf_counter()
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=OFF")
    conn.execute("PRAGMA temp_store=MEMORY")

    overview_text = "大型跨平台影视资料库并发性能压测简介样本。" * 25
    now_str = "2026-12-20 12:00:00"
    works_batch: list[tuple] = []
    seasons_batch: list[tuple] = []
    search_batch: list[tuple] = []

    for idx in range(1, total_works + 1):
        wid = idx
        tmdb_id = 1_000_000 + idx
        mt = "tv" if (idx % 4 != 0) else "movie"
        cg = "movie" if mt == "movie" else ("anime" if idx % 5 == 0 else "tv")
        sub = "华语" if cg == "movie" else ("日本番剧" if cg == "anime" else "国产剧")
        status = "returning" if idx % 3 == 0 else "ended"
        title = f"压测样本作品{idx}"
        works_batch.append(
            (
                wid, mt, tmdb_id, cg, sub, title, f"Orig {idx}", f"Title {idx}", f"yace{idx}",
                "[]", 1 if cg == "anime" else 0, "2024-01-01", 2024, status, None,
                overview_text, "", '["剧情"]', '[]', '["CN"]', "zh", 45, 8.2,
                '{"tmdb":{"score":8.2,"votes":1200}}', "TV-14", '["StudioA"]', None, None,
                "[1,2,3]" if mt == "tv" else "[]", None, None, None,
                "ready", 0, "", "{}", 1, 0, now_str, None, now_str, now_str, now_str,
            )
        )
        search_batch.append(
            (
                wid, mt, tmdb_id, 2024, "CN", title.lower(), f"{title.lower()} | title {idx}",
                f"ya ce yang ben {idx}", f"actor{idx}", now_str,
            )
        )
        if mt == "tv":
            for sn in range(1, seasons_per_work + 1):
                seasons_batch.append(
                    (
                        wid, sn, f"第 {sn} 季", "", "2024-01-01", 2024, 12,
                        "airing" if (status == "returning" and sn == seasons_per_work) else "finished",
                        0, "tmdb_douban_consensus", "{}", 12, 10 if status == "returning" else 12,
                        12, "2026-12-10", None, "{}", now_str,
                    )
                )

        if len(works_batch) >= 2000:
            _flush_batches(conn, works_batch, seasons_batch, search_batch)

    if works_batch:
        _flush_batches(conn, works_batch, seasons_batch, search_batch)

    conn.commit()
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.close()
    return round(time.perf_counter() - t0, 2)


def _flush_batches(conn: sqlite3.Connection, works_batch: list, seasons_batch: list, search_batch: list) -> None:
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
        ) VALUES (
            ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
        )
        """,
        works_batch,
    )
    if seasons_batch:
        conn.executemany(
            """
            INSERT INTO seasons (
                work_id, season_number, season_name, season_overview, season_air_date, season_year,
                total_episodes, season_broadcast_status, continuing_announcement, adjudication_source,
                pt_evidence, regular_episode_count, aired_regular_count, dated_regular_count,
                last_episode_air_date, next_episode_air_date, field_locks, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            seasons_batch,
        )
    conn.executemany(
        """
        INSERT INTO search_documents (
            work_id, media_type, tmdb_id, release_year, origin_country_csv,
            title_norm, all_titles_text, pinyin_text, credits_text, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?)
        """,
        search_batch,
    )
    works_batch.clear()
    seasons_batch.clear()
    search_batch.clear()


def _percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((len(sorted_vals) - 1) * p))))
    return round(sorted_vals[idx], 2)


async def _run_scenario(
    client: httpx.AsyncClient,
    *,
    name: str,
    total_works: int,
    concurrency: int,
    requests_per_worker: int,
    warm_cache: bool,
    with_background_import: bool,
) -> dict:
    await cache.clear()
    sample_tv_ids = [1_000_000 + i for i in range(1, total_works + 1) if (i % 4 != 0)][:500]
    if warm_cache:
        await client.post(f"/api/v1/works/batch-summary?api_key={API_KEY}", json={"media_type": "tv", "tmdb_ids": sample_tv_ids})
        await client.get(f"/api/v1/works/tv/1000001?api_key={API_KEY}")

    stop_bg = asyncio.Event()
    bg_task: asyncio.Task | None = None
    bg_writes = 0

    if with_background_import:
        async def _bg_importer() -> None:
            nonlocal bg_writes
            base_id = 9_000_000
            while not stop_bg.is_set():
                base_id += 10
                ids = list(range(base_id, base_id + 10))
                r = await client.post(
                    f"/api/v1/ingest/batch?api_key={API_KEY}",
                    json={"media_type": "tv", "tmdb_ids": ids, "priority": "bulk"},
                )
                if r.status_code == 200:
                    bg_writes += 1
                await asyncio.sleep(0.05)

        bg_task = asyncio.create_task(_bg_importer())

    latencies_ms: list[float] = []
    errors = 0

    async def _worker(w_idx: int) -> None:
        nonlocal errors
        for r_idx in range(requests_per_worker):
            if not warm_cache:
                await cache.clear()
            t0 = time.perf_counter()
            try:
                if (w_idx + r_idx) % 4 == 0:
                    resp = await client.post(
                        f"/api/v1/works/batch-summary?api_key={API_KEY}",
                        json={"media_type": "tv", "tmdb_ids": sample_tv_ids},
                    )
                elif (w_idx + r_idx) % 4 == 1:
                    q_num = ((w_idx * 17 + r_idx * 13) % total_works) + 1
                    resp = await client.get(f"/api/v1/search?q=压测样本作品{q_num}&page_size=24&api_key={API_KEY}")
                else:
                    tid = 1_000_000 + (1 if warm_cache else (((w_idx * 31 + r_idx * 7) % total_works) + 1))
                    mt = "tv" if ((tid - 1_000_000) % 4 != 0) else "movie"
                    resp = await client.get(f"/api/v1/works/{mt}/{tid}?auto_fetch=false&api_key={API_KEY}")
                if resp.status_code != 200:
                    errors += 1
            except Exception:
                errors += 1
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)

    wall_t0 = time.perf_counter()
    await asyncio.gather(*[_worker(i) for i in range(concurrency)])
    wall_s = round(time.perf_counter() - wall_t0, 3)

    if bg_task is not None:
        stop_bg.set()
        bg_task.cancel()
        try:
            await bg_task
        except asyncio.CancelledError:
            pass

    pending_cnt = 0
    oldest_wait_s = 0.0
    async with get_session_factory()() as s:
        pending_cnt = int(await s.scalar(select(func.count(IngestJobItem.id)).where(IngestJobItem.status == "pending")) or 0)
        oldest = await s.scalar(select(func.min(IngestJobItem.created_at)).where(IngestJobItem.status == "pending"))
        if oldest is not None:
            from datetime import datetime, timezone

            if oldest.tzinfo is None:
                oldest = oldest.replace(tzinfo=timezone.utc)
            oldest_wait_s = round(max(0.0, (datetime.now(timezone.utc) - oldest).total_seconds()), 2)

    latencies_ms.sort()
    total_reqs = len(latencies_ms)
    return {
        "scenario": name,
        "total_works": total_works,
        "concurrency": concurrency,
        "total_requests": total_reqs,
        "warm_cache": warm_cache,
        "bg_import": with_background_import,
        "bg_batches_submitted": bg_writes,
        "error_count": errors,
        "error_rate_pct": round(errors * 100.0 / max(1, total_reqs), 2),
        "wall_seconds": wall_s,
        "rps": round(total_reqs / max(0.001, wall_s), 1),
        "p50_ms": _percentile(latencies_ms, 0.50),
        "p95_ms": _percentile(latencies_ms, 0.95),
        "p99_ms": _percentile(latencies_ms, 0.99),
        "max_ms": round(max(latencies_ms) if latencies_ms else 0.0, 2),
        "mean_ms": round(statistics.mean(latencies_ms) if latencies_ms else 0.0, 2),
        "pending_ingest_items": pending_cnt,
        "oldest_pending_wait_sec": oldest_wait_s,
    }


async def main() -> None:
    parser = argparse.ArgumentParser(description="MediaDB 规模化并发压力测试脚本（隔离临时 SQLite 库，不触碰生产数据）")
    parser.add_argument("--works", type=int, default=10_000, help="作品总量（默认 10000，可选 100000）")
    parser.add_argument("--concurrencies", default="1,10,30", help="并发档位逗号分隔，默认 1,10,30")
    parser.add_argument("--reqs-per-worker", type=int, default=6, help="每并发工作协程请求数")
    args = parser.parse_args()

    concs = [int(x.strip()) for x in args.concurrencies.split(",") if x.strip()]

    with tempfile.TemporaryDirectory(prefix="mediadb_scale_bench_") as td:
        tdir = Path(td)
        db_file = tdir / "scale_bench.db"
        db_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"

        import os

        os.environ["MEDIADB_DATABASE_URL"] = db_url
        os.environ["MEDIADB_DATA_DIR"] = str(tdir / "data")
        os.environ["MEDIADB_APP_ROLE"] = "api"
        get_settings.cache_clear()

        configure_database(db_url)
        await init_database()
        await close_engine()

        seed_sec = _seed_sqlite_bulk_works(db_file, total_works=args.works, seasons_per_work=3)
        configure_database(db_url)

        results = []
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://benchserver") as client:
            for c in concs:
                results.append(
                    await _run_scenario(
                        client,
                        name=f"c{c}_cold_no_import",
                        total_works=args.works,
                        concurrency=c,
                        requests_per_worker=args.reqs_per_worker,
                        warm_cache=False,
                        with_background_import=False,
                    )
                )
                results.append(
                    await _run_scenario(
                        client,
                        name=f"c{c}_warm_no_import",
                        total_works=args.works,
                        concurrency=c,
                        requests_per_worker=args.reqs_per_worker,
                        warm_cache=True,
                        with_background_import=False,
                    )
                )
                results.append(
                    await _run_scenario(
                        client,
                        name=f"c{c}_warm_with_import",
                        total_works=args.works,
                        concurrency=c,
                        requests_per_worker=args.reqs_per_worker,
                        warm_cache=True,
                        with_background_import=True,
                    )
                )

        await usage_buffer.flush()
        await close_engine()

        report = {
            "total_works": args.works,
            "seasons_approx": int(args.works * 0.75 * 3),
            "seed_seconds": seed_sec,
            "db_size_mb": round(db_file.stat().st_size / (1024 * 1024), 2),
            "scenarios": results,
        }
        print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import select

from app.core.cache import cache
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.queue import PriorityTaskQueue, TaskPriority, task_queue
from app.db.init_db import build_default_runtime_config, init_database, set_setting_value
from app.db.models import IngestJob, IngestJobItem, Work, utcnow
from app.db.session import close_engine, get_session_factory
import app.services.ingest as ingest_mod
from app.services.ingest_jobs import (
    _claim_items_tx,
    _RECOVERY_STATE,
    recover_pending_ingest_items,
    wake_local_worker_if_running,
)
from app.services.scheduler import patrol_scheduler


@pytest_asyncio.fixture()
async def task_c_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = tmp_path / "data"
    posters_dir = tmp_path / "posters"
    db_file = data_dir / "task_c.db"

    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")
    monkeypatch.setenv("MEDIADB_RUN_EMBEDDED_WORKER", "true")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    task_queue.clear()
    rate_circuit_manager._circuits.clear()
    rate_circuit_manager._buckets.clear()

    await init_database()

    yield db_file

    await task_queue.stop()
    task_queue.clear()
    await cache.clear()
    await close_engine()
    get_settings.cache_clear()


@pytest.mark.asyncio
async def test_c01_three_polls_100_high_20_bulk_without_consumers_and_rollback_flag(task_c_env):
    """
    验收基准：100 条 high + 20 条 bulk，均为不同目标，未开始消费，轮询三次。
    - 新策略（默认开启）：第 1 轮总唤醒 <= 64 且批量 >= 16（48 fast + 16 bulk），第 2 轮把剩余 4 条批量 + 52 条高优全部送入队列，
      第 3 轮无重复入队（deduplicated == 0）。
    - 回退开关 queue_fair_wake_enabled=False：复现旧版 [64, 0, 0] 全局前 64 阻塞。
    """
    factory = get_session_factory()
    async with factory() as s:
        job = IngestJob(job_name="c01-mixed", media_type="tv", source_format="json", total_count=120, status="queued")
        s.add(job)
        await s.flush()
        for i in range(100):
            s.add(IngestJobItem(job_id=job.id, media_type="tv", tmdb_id=1000 + i, priority=1, status="pending"))
        for i in range(20):
            s.add(IngestJobItem(job_id=job.id, media_type="tv", tmdb_id=5000 + i, priority=2, status="pending"))
        await s.commit()

    # 1. 验证回退开关
    task_queue.clear()
    task_queue._running = True
    leg1 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64, fair_wake_override=False)
    leg2 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64, fair_wake_override=False)
    leg3 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64, fair_wake_override=False)
    st_leg = task_queue.status()
    assert [leg1["enqueued"], leg2["enqueued"], leg3["enqueued"]] == [64, 0, 0]
    assert st_leg["fast_queue_size"] == 64
    assert st_leg["bulk_queue_size"] == 0
    assert st_leg["stats"]["deduplicated"] == 128

    # 2. 验证新公平双池有界游标唤醒
    task_queue._running = False
    task_queue.clear()
    task_queue._running = True

    r1 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64)
    r2 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64)
    r3 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64)
    st = task_queue.status()

    assert r1["enqueued"] <= 64 and r1["enqueued"] == 64
    assert r1["enqueued_by_pool"]["bulk"] >= 16
    assert r1["enqueued_by_pool"] == {"fast": 48, "bulk": 16}
    assert r2["enqueued_by_pool"] == {"fast": 52, "bulk": 4}
    assert r3["enqueued"] == 0
    assert r3["stall_reason"] == "all_runnable_already_queued_locally"
    assert st["fast_queue_size"] == 100
    assert st["bulk_queue_size"] == 20
    assert st["stats"]["deduplicated"] == 0

    task_queue._running = False
    task_queue.clear()


@pytest.mark.asyncio
async def test_c02_active_consumers_with_continuous_high_arrival_completes_all_bulk(
    task_c_env, monkeypatch: pytest.MonkeyPatch
):
    """
    实际有消费者 + 高优先级连续新增：同时核验领取与完成（不能只验入队）。
    即使高优任务持续涌入且处理较慢，批量池消费者也能持续领取并完成全部 20 个 bulk 目标。
    """
    factory = get_session_factory()
    async with factory() as s:
        j_high = IngestJob(job_name="c02-high", media_type="tv", source_format="json", total_count=40, status="queued")
        j_bulk = IngestJob(job_name="c02-bulk", media_type="tv", source_format="json", total_count=20, status="queued")
        s.add_all([j_high, j_bulk])
        await s.flush()
        high_job_id = int(j_high.id)
        for i in range(40):
            s.add(IngestJobItem(job_id=high_job_id, media_type="tv", tmdb_id=2000 + i, priority=1, status="pending"))
        for i in range(20):
            s.add(IngestJobItem(job_id=j_bulk.id, media_type="tv", tmdb_id=6000 + i, priority=2, status="pending"))
        await s.commit()

    completed_targets: list[tuple[str, int]] = []

    async def _fake_enrich(media_type: str, tmdb_id: int, **kwargs: Any) -> dict[str, Any]:
        # 模拟高优目标耗时略长，验证批量池不会被拖死
        if tmdb_id < 5000:
            await asyncio.sleep(0.015)
        else:
            await asyncio.sleep(0.004)
        async with factory() as s:
            w = await s.scalar(select(Work).where(Work.media_type == media_type, Work.tmdb_id == tmdb_id))
            if w is None:
                s.add(Work(media_type=media_type, tmdb_id=tmdb_id, title=f"C02-{tmdb_id}", sync_status="ready", is_demo=False))
                await s.commit()
        completed_targets.append((media_type, int(tmdb_id)))
        return {
            "tmdb_id": tmdb_id,
            "media_type": media_type,
            "fetched_sources": ["tmdb"],
            "errors": {},
            "failed_seasons": {},
            "enrichment_complete": True,
            "sync_status": "ready",
            "data_version": 1,
        }

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _fake_enrich)
    patrol_scheduler.register_queue_handlers()
    await task_queue.start(fast_workers=2, bulk_workers=2)

    # 连续多轮追加新的 high 目标并轮询唤醒
    for wave in range(3):
        await recover_pending_ingest_items(wake_queue=True, batch_limit=20)
        async with factory() as s:
            j_more = IngestJob(
                job_name=f"c02-wave-{wave}",
                media_type="tv",
                source_format="json",
                total_count=10,
                status="queued",
            )
            s.add(j_more)
            await s.flush()
            for k in range(10):
                s.add(
                    IngestJobItem(
                        job_id=j_more.id,
                        media_type="tv",
                        tmdb_id=3000 + wave * 100 + k,
                        priority=1,
                        status="pending",
                    )
                )
            await s.commit()
        await asyncio.sleep(0.06)

    # 持续轮询直至 20 个 bulk 全部落库 succeeded
    for _ in range(80):
        await recover_pending_ingest_items(wake_queue=True, batch_limit=32)
        async with factory() as s:
            bulk_rem = len(
                (
                    await s.scalars(
                        select(IngestJobItem.id).where(
                            IngestJobItem.priority == 2,
                            IngestJobItem.status != "succeeded",
                        )
                    )
                ).all()
            )
        if bulk_rem == 0:
            break
        await asyncio.sleep(0.05)

    async with factory() as s:
        bulk_done = len(
            (
                await s.scalars(
                    select(IngestJobItem.id).where(
                        IngestJobItem.priority == 2,
                        IngestJobItem.status == "succeeded",
                    )
                )
            ).all()
        )
    qst = task_queue.status()
    assert bulk_done == 20
    assert qst["pool_stats"]["bulk"]["completed"] >= 20
    assert qst["pool_stats"]["fast"]["completed"] > 0


@pytest.mark.asyncio
async def test_c03_single_pool_borrowing_cross_pool_target_merge_and_scope_union(
    task_c_env, monkeypatch: pytest.MonkeyPatch
):
    """
    覆盖：
    1. 仅一池有任务（全额借用预算 B）；
    2. 同一 (media_type, tmdb_id) 同时出现在 high（定向窄请求）与 bulk（全量宽请求）：
       合并按最高优先级入 fast 池且只占 1 个队列槽位，领取与结算时宽窄合并为 full 执行并一次性共享结算两条明细。
    """
    factory = get_session_factory()

    # 1. 仅 bulk 池有 30 条任务时，单轮预算 24 全额借给 bulk
    async with factory() as s:
        jb = IngestJob(job_name="c03-only-bulk", media_type="movie", source_format="json", total_count=30, status="queued")
        s.add(jb)
        await s.flush()
        for i in range(30):
            s.add(IngestJobItem(job_id=jb.id, media_type="movie", tmdb_id=7000 + i, priority=2, status="pending"))
        await s.commit()

    task_queue.clear()
    task_queue._running = True
    rec_only_bulk = await recover_pending_ingest_items(wake_queue=True, batch_limit=24)
    assert rec_only_bulk["enqueued"] == 24
    assert rec_only_bulk["enqueued_by_pool"] == {"fast": 0, "bulk": 24}
    task_queue._running = False
    task_queue.clear()

    # 清掉前一步数据，构造同目标跨池 + 宽窄范围合并
    async with factory() as s:
        for it in (await s.scalars(select(IngestJobItem))).all():
            await s.delete(it)
        j1 = IngestJob(job_name="c03-narrow-high", media_type="tv", source_format="json", total_count=1, status="queued")
        j2 = IngestJob(job_name="c03-wide-bulk", media_type="tv", source_format="json", total_count=1, status="queued")
        s.add_all([j1, j2])
        await s.flush()
        s.add(
            IngestJobItem(
                job_id=j1.id,
                media_type="tv",
                tmdb_id=88001,
                priority=1,
                status="pending",
                target_scope={"mode": "targeted", "sources": ["douban"], "resource_kinds": ["ratings"]},
            )
        )
        s.add(
            IngestJobItem(
                job_id=j2.id,
                media_type="tv",
                tmdb_id=88001,
                priority=2,
                status="pending",
                target_scope={"mode": "full"},
            )
        )
        await s.commit()

    observed_scopes: list[dict[str, Any] | None] = []

    async def _spy_enrich(media_type: str, tmdb_id: int, **kwargs: Any) -> dict[str, Any]:
        observed_scopes.append(kwargs.get("target_scope"))
        async with factory() as s:
            s.add(Work(media_type=media_type, tmdb_id=tmdb_id, title="Merged88001", sync_status="ready", is_demo=False))
            await s.commit()
        return {
            "tmdb_id": tmdb_id,
            "media_type": media_type,
            "fetched_sources": ["tmdb", "douban"],
            "errors": {},
            "failed_seasons": {},
            "enrichment_complete": True,
            "sync_status": "ready",
            "data_version": 1,
        }

    monkeypatch.setattr(ingest_mod, "enrich_work_full", _spy_enrich)
    patrol_scheduler.register_queue_handlers()

    # 先验证不启动 worker 时仅占 fast 池 1 个名额，bulk 池 0 个名额
    task_queue._running = True
    rec_merged = await recover_pending_ingest_items(wake_queue=True, batch_limit=10)
    assert rec_merged["runnable_targets_total"] == 1
    assert rec_merged["enqueued"] == 1
    assert rec_merged["enqueued_by_pool"] == {"fast": 1, "bulk": 0}
    assert task_queue.status()["fast_queue_size"] == 1
    assert task_queue.status()["bulk_queue_size"] == 0

    # 启动 worker 实际消费并验证宽窄合并为 full 且两条明细同时 succeeded
    task_queue._running = False
    await task_queue.start(fast_workers=1, bulk_workers=1)
    for _ in range(40):
        async with factory() as s:
            items = list((await s.scalars(select(IngestJobItem).where(IngestJobItem.tmdb_id == 88001))).all())
        if all(x.status == "succeeded" for x in items):
            break
        await asyncio.sleep(0.03)

    assert len(observed_scopes) == 1
    assert (observed_scopes[0] or {}).get("mode", "full") == "full"
    assert all(x.status == "succeeded" for x in items)


@pytest.mark.asyncio
async def test_c04_capacity_zero_and_one_leases_backoff_and_zero_wake_diagnostic(
    task_c_env, monkeypatch: pytest.MonkeyPatch
):
    """
    覆盖：
    - 容量 0（满队列）与容量 1（单槽交替分配，防止任一池饿死）；
    - 有效领取（claimed 未过期）与退避未到（next_retry_at > now）被跳过且分池计数准确；
    - 旧租约超期与重启恢复回收；
    - 连续两轮存在可执行候选与容量却零新增唤醒时记录 stall_reason 告警。
    """
    now = utcnow()
    factory = get_session_factory()
    async with factory() as s:
        job = IngestJob(job_name="c04-edge", media_type="tv", source_format="json", total_count=8, status="queued")
        s.add(job)
        await s.flush()
        # 2 个可执行 fast，2 个可执行 bulk
        s.add(IngestJobItem(job_id=job.id, media_type="tv", tmdb_id=9101, priority=1, status="pending"))
        s.add(IngestJobItem(job_id=job.id, media_type="tv", tmdb_id=9102, priority=1, status="pending"))
        s.add(IngestJobItem(job_id=job.id, media_type="tv", tmdb_id=9201, priority=2, status="pending"))
        s.add(IngestJobItem(job_id=job.id, media_type="tv", tmdb_id=9202, priority=2, status="pending"))
        # 1 个有效领取（不应唤醒）
        s.add(
            IngestJobItem(
                job_id=job.id,
                media_type="tv",
                tmdb_id=9301,
                priority=1,
                status="claimed",
                lease_owner="alive-other-worker",
                lease_expires_at=now + timedelta(minutes=5),
            )
        )
        # 1 个退避未到（不应唤醒）
        s.add(
            IngestJobItem(
                job_id=job.id,
                media_type="tv",
                tmdb_id=9401,
                priority=2,
                status="pending",
                next_retry_at=now + timedelta(minutes=10),
            )
        )
        # 1 个过期租约（应被回收并变为可执行）
        s.add(
            IngestJobItem(
                job_id=job.id,
                media_type="tv",
                tmdb_id=9501,
                priority=2,
                status="claimed",
                attempt_count=1,
                max_attempts=4,
                lease_owner="crashed-worker",
                lease_expires_at=now - timedelta(seconds=30),
            )
        )
        await s.commit()

    # 1. 测试容量为 1 时的交替唤醒（通过临时缩小 _max_queue_size 精确测试 budget=1 与 budget=0）
    orig_max = task_queue._max_queue_size
    try:
        task_queue.clear()
        task_queue._max_queue_size = 1
        task_queue._running = True
        w1 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64)
        assert w1["reclaimed_leases"] == 1
        assert w1["pools"]["fast"]["claimed_targets"] == 1
        assert w1["pools"]["bulk"]["retry_backoff_targets"] == 1
        assert w1["enqueued"] == 1
        assert w1["enqueued_by_pool"] == {"fast": 1, "bulk": 0}

        # 此时容量为 0（队列已有 1 条，max_queue_size=1）
        w_full = await recover_pending_ingest_items(wake_queue=True, batch_limit=64)
        assert w_full["enqueued"] == 0
        assert w_full["stall_reason"] == "local_queue_capacity_full"

        # 扩大容量至 2（使每次仅剩 1 个空槽），验证第 2 次单槽自动轮换到 bulk！
        task_queue._max_queue_size = 2
        w2 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64)
        assert w2["enqueued"] == 1
        assert w2["enqueued_by_pool"] == {"fast": 0, "bulk": 1}

        # 再扩 1 槽 -> 轮换回 fast
        task_queue._max_queue_size = 3
        w3 = await recover_pending_ingest_items(wake_queue=True, batch_limit=64)
        assert w3["enqueued_by_pool"] == {"fast": 1, "bulk": 0}

        # 2. 验证 wake_local_worker_if_running 的双池公平预算与同目标合并
        task_queue.clear()
        task_queue._max_queue_size = 8
        task_queue._running = True
        woken_direct = await wake_local_worker_if_running(
            [
                ("tv", 9901, TaskPriority.AIRING_HIGH),
                ("tv", 9902, TaskPriority.AIRING_HIGH),
                ("tv", 9903, TaskPriority.AIRING_HIGH),
                ("tv", 9904, TaskPriority.AIRING_HIGH),
                ("tv", 9901, TaskPriority.BULK_IMPORT),  # 同目标跨池重复，应合并到 fast
                ("tv", 9951, TaskPriority.BULK_IMPORT),
                ("tv", 9952, TaskPriority.BULK_IMPORT),
            ],
            max_wake=4,
        )
        assert woken_direct == 4
        assert task_queue.status()["fast_queue_size"] == 3
        assert task_queue.status()["bulk_queue_size"] == 1

        # 3. 模拟 enqueue 异常拒收导致连续两轮有候选+有容量却 0 唤醒，验证 stall_reason 诊断记录
        task_queue.clear()
        task_queue._max_queue_size = 64
        task_queue._running = True

        async def _reject_enqueue(*args: Any, **kwargs: Any) -> bool:
            return False

        monkeypatch.setattr(task_queue, "enqueue", _reject_enqueue)
        z1 = await recover_pending_ingest_items(wake_queue=True, batch_limit=16)
        z2 = await recover_pending_ingest_items(wake_queue=True, batch_limit=16)
        assert z1["enqueued"] == 0
        assert z2["enqueued"] == 0
        assert z2["stall_reason"] == "runnable_candidates_and_capacity_present_but_zero_woken"
        assert _RECOVERY_STATE["zero_wake_streak"] >= 2
    finally:
        task_queue._max_queue_size = orig_max
        task_queue._running = False
        task_queue.clear()


@pytest.mark.asyncio
async def test_c05_scheduler_backlog_cuts_freshness_preserves_recheck_and_promotes_overdue(task_c_env):
    """
    覆盖 C.3 巡检派发节流：
    当数据库积压 >= patrol_batch_limit 时：
    - 低价值整库保鲜（freshness）削减为 0；
    - 在播追更（airing）保留 35% 份额，普通复核（recheck）保留至少 25% 份额；
    - 等待超过阈值（默认 1800s）的普通复核自动提权至 high，刚到期的普通复核走 bulk。
    """
    now = utcnow()
    factory = get_session_factory()
    async with factory() as s:
        rt = build_default_runtime_config()
        rt["scheduler"]["enabled"] = True
        rt["scheduler"]["patrol_batch_limit"] = 10
        rt["scheduler"]["recheck_promote_overdue_seconds"] = 1800
        await set_setting_value(s, "runtime_config", rt)

        # 制造 12 条既有 pending 明细（使 db_backlog_items=12 >= patrol_batch_limit=10）
        bg_job = IngestJob(job_name="c05-backlog", media_type="movie", source_format="json", total_count=12, status="queued")
        s.add(bg_job)
        await s.flush()
        for i in range(12):
            s.add(IngestJobItem(job_id=bg_job.id, media_type="movie", tmdb_id=50000 + i, priority=2, status="pending"))

        # 6 部在播到期、6 部普通复核到期（其中 2 部逾期 1 小时应提权 high，4 部刚到期 30 秒应走 bulk）、5 部保鲜到期（应被削减为 0）
        for i in range(6):
            s.add(
                Work(
                    media_type="tv",
                    tmdb_id=61000 + i,
                    title=f"Airing-{i}",
                    work_status="returning",
                    sync_status="ready",
                    needs_recheck=False,
                    next_check_at=now - timedelta(minutes=5),
                    is_demo=False,
                )
            )
        for i in range(6):
            overdue_delta = timedelta(hours=1) if i < 2 else timedelta(seconds=30)
            s.add(
                Work(
                    media_type="tv",
                    tmdb_id=62000 + i,
                    title=f"Recheck-{i}",
                    work_status="ended",
                    sync_status="partial",
                    needs_recheck=True,
                    next_check_at=now - overdue_delta,
                    is_demo=False,
                )
            )
        for i in range(5):
            s.add(
                Work(
                    media_type="movie",
                    tmdb_id=63000 + i,
                    title=f"Fresh-{i}",
                    work_status="released",
                    sync_status="ready",
                    needs_recheck=False,
                    next_check_at=now - timedelta(minutes=10),
                    is_demo=False,
                )
            )
        await s.commit()

    res = await patrol_scheduler.run_once(include_trending=False, include_emby=False)
    assert res["dispatched"] == 10

    async with factory() as s:
        patrol_items = list(
            (
                await s.scalars(
                    select(IngestJobItem).where(IngestJobItem.tmdb_id >= 60000).order_by(IngestJobItem.tmdb_id.asc())
                )
            ).all()
        )

    airing_dispatched = [it for it in patrol_items if 61000 <= it.tmdb_id < 62000]
    recheck_dispatched = [it for it in patrol_items if 62000 <= it.tmdb_id < 63000]
    fresh_dispatched = [it for it in patrol_items if it.tmdb_id >= 63000]

    assert len(fresh_dispatched) == 0, "积压期整库保鲜应被优先削减为 0"
    assert len(airing_dispatched) == 6
    assert len(recheck_dispatched) == 4
    # 前 2 部逾期 1 小时 -> priority=1(high)，后 2 部刚到期 30s -> priority=2(bulk)
    by_tid = {it.tmdb_id: it.priority for it in recheck_dispatched}
    assert by_tid[62000] == 1 and by_tid[62001] == 1
    assert by_tid[62002] == 2 and by_tid[62003] == 2

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import os
import secrets
from typing import Any

from sqlalchemy import case, exists, func, select, text

from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry, get_shared_source_daily_usage, upsert_service_heartbeat
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import write_weekly_diagnostic_summary
from app.core.queue import TaskPriority, task_queue
from app.core.text_utils import today_cst
from app.core.usage_buffer import usage_buffer
from app.db.init_db import ALLOWED_SOURCES, build_default_runtime_config, get_setting_value
from app.db.models import IngestJobItem, Season, Work, WorkChangeLog
from app.db.session import get_engine, get_session_factory
from app.services.emby_sync import sync_from_emby_server
from app.services.fusion import recalculate_season_aggregates, record_work_change
from app.services.ingest import handle_bulk_import_item, handle_enrich_task, sync_trending_auto
from app.services.ingest_jobs import (
    enqueue_system_enrich_in_tx,
    handle_ingest_target_task,
    recover_pending_ingest_items,
    wake_local_worker_if_running,
)
from app.services.poster_storage import reconcile_storage_stats
from app.services.search import sync_meilisearch_from_changelog

logger = logging.getLogger("mediadb.scheduler")


class PatrolScheduler:
    """全自动追更、播映时刻刷新、延时分歧自愈复核、Emby 定时差量同步与每日热门榜单调度器"""

    def __init__(self) -> None:
        self._task: asyncio.Task[None] | None = None
        self._running = False
        self._last_patrol_at: str | None = None
        self._last_trending_at: datetime | None = None
        self._last_emby_sync_at: datetime | None = None
        self._last_emby_enqueued: int = 0
        self._dispatched_total = 0
        self._oldest_overdue_seconds = 0
        self._effective_changes_total = 0
        self._last_airtime_refreshed = 0
        self._budget_day = ""
        self._budget_baseline: dict[str, int] = {}
        self._source_daily_used: dict[str, int] = {}
        self._budget_exhausted_sources: list[str] = []
        self._last_error: str = ""
        self._last_error_at: str | None = None
        self._last_poster_reconcile_at: datetime | None = None

    def register_queue_handlers(self) -> None:
        task_queue.register_handler("enrich_work", handle_enrich_task)
        task_queue.register_handler("bulk_import_item", handle_bulk_import_item)
        task_queue.register_handler("ingest_target", handle_ingest_target_task)

    async def start(self) -> None:
        self.register_queue_handlers()
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self) -> None:
        await asyncio.sleep(15)
        while self._running:
            try:
                await self.run_once(include_trending=True, include_emby=True)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._last_error = str(exc)[:400]
                self._last_error_at = datetime.now(timezone.utc).isoformat()
                logger.exception("巡检主循环发生异常: %s", exc)
                await upsert_service_heartbeat(
                    service_key="scheduler",
                    role="scheduler",
                    status="error",
                    last_error=self._last_error,
                    mark_success=False,
                )
            await asyncio.sleep(300)

    def _refresh_source_daily_budget_state(
        self,
        source_daily_budgets: dict[str, Any],
        shared_daily_usage: dict[str, int] | None = None,
    ) -> list[str]:
        day_str = today_cst().isoformat()
        snap = rate_circuit_manager.snapshot_status()
        if self._budget_day != day_str:
            self._budget_day = day_str
            self._budget_baseline = {
                src: int((snap.get(src) or {}).get("total_requests") or 0) for src in ALLOWED_SOURCES
            }
        used: dict[str, int] = {}
        exhausted: list[str] = []
        shared_map = shared_daily_usage or {}
        for src in ALLOWED_SOURCES:
            cur_total = int((snap.get(src) or {}).get("total_requests") or 0)
            base = self._budget_baseline.get(src, 0)
            local_used = max(0, cur_total - base)
            used_val = max(local_used, int(shared_map.get(src, 0) or 0))
            used[src] = used_val
            raw_limit = source_daily_budgets.get(src)
            if raw_limit is not None:
                try:
                    limit_val = int(raw_limit)
                    if limit_val > 0 and used_val >= limit_val:
                        exhausted.append(src)
                except (TypeError, ValueError):
                    pass
        self._source_daily_used = used
        self._budget_exhausted_sources = exhausted
        return exhausted

    async def _try_acquire_leader_lock(self, _session: Any = None) -> tuple[bool, str, str, Any]:
        """
        多实例/蓝绿交接保护（同一时刻仅允许一个调度者执行巡检）：
        - PostgreSQL 使用独立专用连接持有会话级 pg_try_advisory_lock(20261220)，不受业务 session.commit() 干扰；
        - Redis 使用 SET NX EX，并在锁服务异常时 fail-closed 跳过巡检并告警，绝不静默放行脑裂。
        """
        settings = get_settings()
        token = f"{os.getpid()}:{secrets.token_hex(6)}"
        if not settings.is_sqlite:
            lock_conn = None
            try:
                engine = get_engine()
                lock_conn = await engine.connect()
                got = bool(await lock_conn.scalar(text("SELECT pg_try_advisory_lock(20261220)")))
                if not got:
                    await lock_conn.close()
                    return False, "pg_advisory", token, None
                return True, "pg_advisory", token, lock_conn
            except Exception as exc:
                if lock_conn is not None:
                    try:
                        await lock_conn.close()
                    except Exception:
                        pass
                self._last_error = f"PG 调度锁服务异常，已跳过本轮巡检: {exc}"[:400]
                self._last_error_at = datetime.now(timezone.utc).isoformat()
                logger.warning("%s", self._last_error)
                return False, "lock_error", token, None
        if (settings.redis_url or "").strip():
            client = cache._get_redis_client()
            if client is None:
                self._last_error = "已配置 MEDIADB_REDIS_URL 但未安装 redis 客户端，跳过本轮巡检"
                self._last_error_at = datetime.now(timezone.utc).isoformat()
                logger.warning("%s", self._last_error)
                return False, "lock_error", token, None
            try:
                got = bool(await client.set("mediadb:scheduler:leader", token, nx=True, ex=180))
                return got, "redis", token, None
            except Exception as exc:
                self._last_error = f"Redis 调度锁服务异常，已跳过本轮巡检: {exc}"[:400]
                self._last_error_at = datetime.now(timezone.utc).isoformat()
                logger.warning("%s", self._last_error)
                return False, "lock_error", token, None
        return True, "none", token, None

    async def _release_leader_lock(self, lock_kind: str, token: str, lock_conn: Any) -> None:
        if lock_kind == "pg_advisory" and lock_conn is not None:
            try:
                await lock_conn.execute(text("SELECT pg_advisory_unlock(20261220)"))
            except Exception as exc:
                logger.warning("释放 PG 调度锁失败: %s", exc)
            finally:
                try:
                    await lock_conn.close()
                except Exception:
                    pass
        elif lock_kind == "redis":
            client = cache._get_redis_client()
            if client is not None:
                try:
                    lua = (
                        "if redis.call('get', KEYS[1]) == ARGV[1] then "
                        "return redis.call('del', KEYS[1]) else return 0 end"
                    )
                    await client.eval(lua, 1, "mediadb:scheduler:leader", token)
                except Exception as exc:
                    logger.warning("释放 Redis 调度锁失败: %s", exc)

    async def run_once(self, include_trending: bool = False, include_emby: bool = False) -> dict[str, Any]:
        factory = get_session_factory()
        now = datetime.now(timezone.utc)
        usage_flushed = await usage_buffer.flush()

        lock_res = await self._try_acquire_leader_lock(None)
        if len(lock_res) == 4:
            acquired, lock_kind, lock_token, lock_conn = lock_res
        else:
            acquired, lock_kind, lock_token = lock_res
            lock_conn = None
        if not acquired:
            reason = "leader_lock_error" if lock_kind == "lock_error" else "leader_lock_held"
            if reason == "leader_lock_error":
                await upsert_service_heartbeat(
                    service_key="scheduler",
                    role="scheduler",
                    status="error",
                    last_error=self._last_error,
                    mark_success=False,
                )
            return {"skipped": True, "reason": reason, "error": self._last_error if reason == "leader_lock_error" else "", "usage_flushed": usage_flushed}

        renew_stop = asyncio.Event()
        renew_task: asyncio.Task[None] | None = None
        if lock_kind == "redis":
            async def _renew_redis_lock() -> None:
                while not renew_stop.is_set():
                    try:
                        await asyncio.wait_for(renew_stop.wait(), timeout=60.0)
                        return
                    except asyncio.TimeoutError:
                        pass
                    client = cache._get_redis_client()
                    if client is not None:
                        try:
                            lua = (
                                "if redis.call('get', KEYS[1]) == ARGV[1] then "
                                "return redis.call('expire', KEYS[1], 180) else return 0 end"
                            )
                            await client.eval(lua, 1, "mediadb:scheduler:leader", lock_token)
                        except Exception:
                            return

            renew_task = asyncio.create_task(_renew_redis_lock())

        try:
            async with factory() as session:
                res = await self._run_once_locked(
                    session,
                    now=now,
                    usage_flushed=usage_flushed,
                    include_trending=include_trending,
                    include_emby=include_emby,
                )
            # 巡检会话已释放后再执行 Emby 外部 HTTP 差量同步，避免长外部请求占用巡检数据库事务
            if res.pop("_run_emby_sync", False):
                try:
                    async with factory() as emby_session:
                        emby_res = await sync_from_emby_server(emby_session, mode="delta", triggered_by="scheduler")
                    if emby_res.get("ok"):
                        self._last_emby_sync_at = now
                        self._last_emby_enqueued = int(emby_res.get("enqueued") or 0)
                    res["emby_sync"] = emby_res
                except Exception as exc:
                    res["emby_sync"] = {"ok": False, "error": str(exc)}
            self._last_error = ""
            st_full = self.status()
            await upsert_service_heartbeat(
                service_key="scheduler",
                role="scheduler",
                status="ok",
                last_error="",
                meta={
                    "dispatched": res.get("dispatched", 0),
                    "last_patrol_at": st_full.get("last_patrol_at"),
                    "oldest_overdue_seconds": res.get("oldest_overdue_seconds", 0),
                    "lock_kind": lock_kind,
                    "scheduler_status": st_full,
                    "sources_health": rate_circuit_manager.snapshot_status(),
                },
                mark_success=True,
            )
            return res
        except Exception as exc:
            self._last_error = str(exc)[:400]
            self._last_error_at = datetime.now(timezone.utc).isoformat()
            logger.exception("巡检执行失败: %s", exc)
            await upsert_service_heartbeat(
                service_key="scheduler",
                role="scheduler",
                status="error",
                last_error=self._last_error,
                mark_success=False,
            )
            raise
        finally:
            renew_stop.set()
            if renew_task is not None:
                renew_task.cancel()
                try:
                    await renew_task
                except asyncio.CancelledError:
                    pass
            await self._release_leader_lock(lock_kind, lock_token, lock_conn)

    async def _run_once_locked(
        self,
        session: Any,
        *,
        now: datetime,
        usage_flushed: dict[str, int],
        include_trending: bool,
        include_emby: bool,
    ) -> dict[str, Any]:
        dispatched = 0
        airtime_refreshed = 0
        airtime_changed = 0
        trending_res: dict[str, Any] | None = None
        emby_res: dict[str, Any] | None = None
        meili_res: dict[str, Any] | None = None
        changed_cache_prefixes: set[str] = set()

        if True:
            runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
            sched_cfg = runtime_cfg.get("scheduler") or {}
            if not sched_cfg.get("enabled", True):
                return {"skipped": True, "reason": "scheduler_disabled", "usage_flushed": usage_flushed}

            patrol_batch_limit = max(1, int(sched_cfg.get("patrol_batch_limit", 50)))
            source_daily_budgets = sched_cfg.get("source_daily_budgets") or {}
            shared_usage = await get_shared_source_daily_usage()
            exhausted_sources = self._refresh_source_daily_budget_state(
                source_daily_budgets if isinstance(source_daily_budgets, dict) else {},
                shared_daily_usage=shared_usage,
            )

            # 1. 播映时刻到达时精准重算单季已播集数与完结状态，有对外字段变化才写变更流
            due_seasons_rows = (
                await session.execute(
                    select(Season, Work)
                    .join(Work, Work.id == Season.work_id)
                    .where(
                        Season.next_episode_air_date.is_not(None),
                        Season.next_episode_air_date <= now,
                    )
                    .order_by(Season.next_episode_air_date.asc())
                    .limit(100)
                )
            ).all()
            if due_seasons_rows:
                for season, work in due_seasons_rows:
                    prev_state = (
                        season.aired_regular_count,
                        season.season_broadcast_status,
                        season.last_episode_air_date,
                    )
                    await recalculate_season_aggregates(session, work, season)
                    airtime_refreshed += 1
                    new_state = (
                        season.aired_regular_count,
                        season.season_broadcast_status,
                        season.last_episode_air_date,
                    )
                    if new_state != prev_state:
                        await record_work_change(
                            session,
                            work,
                            "episodes",
                            f"S{season.season_number} 播映时刻到达自动刷新",
                        )
                        airtime_changed += 1
                        changed_cache_prefixes.add(f"work:{work.media_type}:{work.tmdb_id}")
                await session.commit()
                self._last_airtime_refreshed = airtime_refreshed

            # 2. 若配置了外部 Meilisearch，在写事务之外按 WorkChangeLog 增量同步
            if get_settings().meilisearch_url:
                meili_res = await sync_meilisearch_from_changelog(session)

            # 3. 统计最老逾期时长
            min_due = await session.scalar(
                select(func.min(Work.next_check_at)).where(
                    Work.is_demo.is_(False),
                    Work.next_check_at.is_not(None),
                    Work.next_check_at <= now,
                )
            )
            if min_due is not None:
                if min_due.tzinfo is None:
                    min_due = min_due.replace(tzinfo=timezone.utc)
                self._oldest_overdue_seconds = max(0, int((now - min_due).total_seconds()))
            else:
                self._oldest_overdue_seconds = 0

            # 4. 优先级（needs_recheck / 在播 / 待开播优先）+ 每源预算 + 跨进程持久化派发（跳过活跃/in-flight）
            tmdb_budget_exhausted = "tmdb" in exhausted_sources
            all_sources_exhausted = bool(exhausted_sources) and len(exhausted_sources) >= len(ALLOWED_SOURCES)
            patrol_wake_targets: list[tuple[str, int, TaskPriority]] = []
            if not tmdb_budget_exhausted and not all_sources_exhausted:
                scan_limit = min(500, patrol_batch_limit * 3)
                prio_rank = case((Work.work_status.in_(("returning", "upcoming")), 0), else_=1)
                # 先在 SQL 层排除已在持久化队列（pending/claimed）的条目，杜绝队首在途项阻塞后续到期作品
                active_item_exists = exists(
                    select(1).where(
                        IngestJobItem.media_type == Work.media_type,
                        IngestJobItem.tmdb_id == Work.tmdb_id,
                        IngestJobItem.status.in_(("pending", "claimed")),
                    )
                )
                due_works = list(
                    (
                        await session.scalars(
                            select(Work)
                            .where(
                                Work.is_demo.is_(False),
                                Work.next_check_at.is_not(None),
                                Work.next_check_at <= now,
                                ~active_item_exists,
                            )
                            .order_by(Work.needs_recheck.desc(), prio_rank.asc(), Work.next_check_at.asc())
                            .limit(scan_limit)
                        )
                    ).all()
                )

                high_patrol: list[tuple[str, int]] = []
                bulk_patrol: list[tuple[str, int]] = []
                for w in due_works:
                    if len(high_patrol) + len(bulk_patrol) >= patrol_batch_limit:
                        break
                    tkey = (w.media_type, int(w.tmdb_id))
                    if (
                        task_queue.has_inflight(f"enrich:{w.media_type}:{w.tmdb_id}")
                        or task_queue.has_inflight(f"ingest_target:{w.media_type}:{w.tmdb_id}")
                    ):
                        continue
                    if w.work_status in ("returning", "upcoming") or w.needs_recheck:
                        high_patrol.append(tkey)
                    else:
                        bulk_patrol.append(tkey)

                if high_patrol:
                    res_h = await enqueue_system_enrich_in_tx(
                        session,
                        items=high_patrol,
                        source_origin="scheduler_patrol",
                        priority="high",
                        job_name=f"定时追更巡检·高优 ({len(high_patrol)}部)",
                    )
                    dispatched += int(res_h["persisted_count"])
                    self._dispatched_total += int(res_h["persisted_count"])
                    patrol_wake_targets.extend((mt, tid, TaskPriority.AIRING_HIGH) for mt, tid in res_h["targets"])
                if bulk_patrol:
                    res_b = await enqueue_system_enrich_in_tx(
                        session,
                        items=bulk_patrol,
                        source_origin="scheduler_patrol",
                        priority="bulk",
                        job_name=f"定时保鲜巡检·常规 ({len(bulk_patrol)}部)",
                    )
                    dispatched += int(res_b["persisted_count"])
                    self._dispatched_total += int(res_b["persisted_count"])
                    patrol_wake_targets.extend((mt, tid, TaskPriority.BULK_IMPORT) for mt, tid in res_b["targets"])
                if high_patrol or bulk_patrol:
                    await session.commit()

            # 5. 刷新有效变更总量口径
            self._effective_changes_total = int(await session.scalar(select(func.count(WorkChangeLog.seq))) or 0)

            trending_hours = int(sched_cfg.get("trending_interval_hours", 12))
            should_trending = (
                include_trending
                and bool(sched_cfg.get("auto_trending_enabled", False))
                and (self._last_trending_at is None or (now - self._last_trending_at) >= timedelta(hours=max(1, trending_hours)))
            )

            emby_cfg = runtime_cfg.get("emby") or {}
            emby_ready = bool(
                emby_cfg.get("enabled")
                and emby_cfg.get("auto_sync_enabled")
                and emby_cfg.get("base_url")
                and emby_cfg.get("api_key")
            )
            emby_hours = max(1, int(emby_cfg.get("auto_sync_interval_hours", 12)))
            if include_emby and emby_ready and self._last_emby_sync_at is None:
                # 从数据库恢复上次 Emby 自动同步时间戳，避免 scheduler 容器重启或升级后立即重复触发扫描
                persisted_emby = await get_setting_value(session, "emby_auto_sync_state")
                if isinstance(persisted_emby, dict) and persisted_emby.get("last_sync_at"):
                    try:
                        parsed_dt = datetime.fromisoformat(str(persisted_emby["last_sync_at"]))
                        if parsed_dt.tzinfo is None:
                            parsed_dt = parsed_dt.replace(tzinfo=timezone.utc)
                        self._last_emby_sync_at = parsed_dt
                    except ValueError:
                        pass
            should_emby = include_emby and emby_ready and (
                self._last_emby_sync_at is None or (now - self._last_emby_sync_at) >= timedelta(hours=emby_hours)
            )

        for prefix in changed_cache_prefixes:
            await cache.delete_prefix(prefix)

        if patrol_wake_targets:
            await wake_local_worker_if_running(patrol_wake_targets)

        # 顺带回收租约超时的持久化明细；仅消费进程才唤醒本地队列（独立 scheduler 不塞本地内存队列）
        recovery_res = await recover_pending_ingest_items(
            reclaim_other_owners=False,
            wake_queue=get_settings().effective_enable_workers and task_queue.is_running,
            check_legacy_jobs=False,
        )

        if should_trending:
            trending_res = await sync_trending_auto()
            self._last_trending_at = now

        # 定期后台校对海报磁盘统计持久化快照（每 60 分钟最多 1 次，避免日常读取阻塞）
        if self._last_poster_reconcile_at is None or (now - self._last_poster_reconcile_at) >= timedelta(minutes=60):
            try:
                await asyncio.to_thread(reconcile_storage_stats)
                self._last_poster_reconcile_at = now
            except Exception:
                pass

        self._last_patrol_at = now.isoformat()
        logger.info(
            "Patrol cycle finished: dispatched=%d, airtime_refreshed=%d, airtime_changed=%d, oldest_overdue=%ds",
            dispatched,
            airtime_refreshed,
            airtime_changed,
            self._oldest_overdue_seconds,
        )
        try:
            async with get_session_factory()() as diag_session:
                tele = await build_aggregated_runtime_telemetry(
                    diag_session,
                    ALLOWED_SOURCES,
                    local_scheduler_status=self.status(),
                )
            write_weekly_diagnostic_summary(
                {
                    "last_patrol_result": {
                        "dispatched": dispatched,
                        "airtime_refreshed": airtime_refreshed,
                        "airtime_changed": airtime_changed,
                        "oldest_overdue_seconds": self._oldest_overdue_seconds,
                        "budget_exhausted_sources": list(exhausted_sources),
                    },
                    "adjudication_healing": tele["adjudication_healing"],
                    "queue": tele["queue"],
                    "sources_health": tele["sources_health"],
                    "scheduler": tele["scheduler"],
                }
            )
        except Exception as diag_exc:
            logger.warning("Failed to refresh weekly diagnostic summary: %s", diag_exc)

        return {
            "dispatched": dispatched,
            "airtime_refreshed": airtime_refreshed,
            "airtime_changed": airtime_changed,
            "usage_flushed": usage_flushed,
            "meilisearch_sync": meili_res,
            "oldest_overdue_seconds": self._oldest_overdue_seconds,
            "budget_exhausted_sources": list(exhausted_sources),
            "recovered_ingest": recovery_res,
            "trending": trending_res,
            "emby_sync": emby_res,
            "_run_emby_sync": should_emby,
        }

    def status(self) -> dict[str, Any]:
        all_health = rate_circuit_manager.snapshot_status()
        filtered_health = {k: all_health[k] for k in ALLOWED_SOURCES if k in all_health}
        total_requests = sum(int(v.get("total_requests") or 0) for v in filtered_health.values())
        eff_per_1k = round(self._effective_changes_total * 1000.0 / total_requests, 2) if total_requests > 0 else 0.0
        return {
            "running": self._running,
            "last_patrol_at": self._last_patrol_at,
            "last_trending_at": self._last_trending_at.isoformat() if self._last_trending_at else None,
            "last_emby_sync_at": self._last_emby_sync_at.isoformat() if self._last_emby_sync_at else None,
            "last_emby_enqueued": self._last_emby_enqueued,
            "dispatched_total": self._dispatched_total,
            "last_airtime_refreshed": self._last_airtime_refreshed,
            "oldest_overdue_seconds": self._oldest_overdue_seconds,
            "effective_changes_total": self._effective_changes_total,
            "effective_changes_per_1k_requests": eff_per_1k,
            "source_daily_used": dict(self._source_daily_used),
            "budget_exhausted_sources": list(self._budget_exhausted_sources),
            "last_error": self._last_error,
            "last_error_at": self._last_error_at,
            "sources_health": filtered_health,
        }


patrol_scheduler = PatrolScheduler()

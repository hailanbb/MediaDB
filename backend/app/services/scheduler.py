from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import os
import secrets
from typing import Any

from sqlalchemy import case, exists, func, select, text

from app.core.cache import cache
from app.core.cluster_state import (
    build_aggregated_runtime_telemetry,
    get_process_instance_id,
    get_shared_source_daily_usage,
    upsert_service_heartbeat,
)
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import write_weekly_diagnostic_summary
from app.core.progress import patrol_trend
from app.core.queue import TaskPriority, task_queue
from app.core.text_utils import TZ_CST, today_cst
from app.core.usage_buffer import usage_buffer
from app.db.init_db import ALLOWED_SOURCES, build_default_runtime_config, get_setting_value
from app.db.models import DailyHealingStats, ExternalLink, IngestJobItem, Season, Work, WorkChangeLog, WorkRecheckGap
from app.db.session import get_engine, get_session_factory
from app.services.emby_sync import sync_from_emby_server
from app.services.fusion import recalculate_season_aggregates, record_work_change
from app.services.gaps import GAP_STATUS_OPEN, GAP_STATUS_PAUSED, build_target_scope_from_gaps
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
        self._recheck_trend: dict[str, Any] = {}
        self._last_trending_at: datetime | None = None
        self._last_emby_sync_at: datetime | None = None
        self._last_emby_enqueued: int = 0
        self._dispatched_total = 0
        self._oldest_overdue_seconds = 0
        self._effective_changes_total = 0
        self._effective_changes_today = 0
        self._effective_changes_per_1k_requests: float | None = None
        self._gaps_resolved_today = 0
        self._gaps_resolved_per_100_requests: float | None = None
        self._last_skipped_cooling = 0
        self._last_skipped_paused = 0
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

            # 4. 冷却感知 + 全暂停跳过 + 保追更份额（防饥饿）+ 跨进程持久化派发
            tmdb_budget_exhausted = "tmdb" in exhausted_sources
            all_sources_exhausted = bool(exhausted_sources) and len(exhausted_sources) >= len(ALLOWED_SOURCES)
            targeted_mode = str(sched_cfg.get("targeted_ingest_mode") or "observe").strip().lower()
            patrol_wake_targets: list[tuple[str, int, TaskPriority]] = []
            skipped_cooling = 0
            skipped_paused = 0

            # 汇总当前冷却/受限源（共享冷却 + 预算耗尽）
            cooling_sources: set[str] = set(exhausted_sources)
            for src in ALLOWED_SOURCES:
                await rate_circuit_manager.sync_shared_cooldown(src)
                if rate_circuit_manager.is_source_blocked_or_cooling(src):
                    cooling_sources.add(src)
            if rate_circuit_manager.coordination_degraded:
                # 共享协调异常时暂缓受限敏感源自动复核派发，避免多实例盲冲
                cooling_sources.add("douban")

            if not tmdb_budget_exhausted and not all_sources_exhausted:
                scan_limit = min(600, max(120, patrol_batch_limit * 6))
                active_item_exists = exists(
                    select(1).where(
                        IngestJobItem.media_type == Work.media_type,
                        IngestJobItem.tmdb_id == Work.tmdb_id,
                        IngestJobItem.status.in_(("pending", "claimed")),
                    )
                )
                # 分别读取在播/待播追更与普通/待复核到期作品，确保追更份额不被海量复核积压饿死
                airing_due_rows = list(
                    (
                        await session.scalars(
                            select(Work)
                            .where(
                                Work.is_demo.is_(False),
                                Work.next_check_at.is_not(None),
                                Work.next_check_at <= now,
                                Work.work_status.in_(("returning", "upcoming")),
                                ~active_item_exists,
                            )
                            .order_by(Work.next_check_at.asc())
                            .limit(scan_limit)
                        )
                    ).all()
                )
                recheck_due_rows = list(
                    (
                        await session.scalars(
                            select(Work)
                            .where(
                                Work.is_demo.is_(False),
                                Work.next_check_at.is_not(None),
                                Work.next_check_at <= now,
                                Work.needs_recheck.is_(True),
                                ~Work.work_status.in_(("returning", "upcoming")),
                                ~active_item_exists,
                            )
                            .order_by(Work.next_check_at.asc())
                            .limit(scan_limit)
                        )
                    ).all()
                )
                freshness_due_rows = list(
                    (
                        await session.scalars(
                            select(Work)
                            .where(
                                Work.is_demo.is_(False),
                                Work.next_check_at.is_not(None),
                                Work.next_check_at <= now,
                                Work.needs_recheck.is_(False),
                                ~Work.work_status.in_(("returning", "upcoming")),
                                ~active_item_exists,
                            )
                            .order_by(Work.next_check_at.asc())
                            .limit(patrol_batch_limit)
                        )
                    ).all()
                )

                cand_work_ids = [int(w.id) for w in (airing_due_rows + recheck_due_rows)]
                gaps_by_work: dict[int, list[WorkRecheckGap]] = {}
                bound_srcs_by_work: dict[int, set[str]] = {}
                if cand_work_ids:
                    g_rows = list(
                        (
                            await session.scalars(
                                select(WorkRecheckGap).where(
                                    WorkRecheckGap.work_id.in_(cand_work_ids),
                                    WorkRecheckGap.status.in_((GAP_STATUS_OPEN, GAP_STATUS_PAUSED)),
                                )
                            )
                        ).all()
                    )
                    for g in g_rows:
                        gaps_by_work.setdefault(int(g.work_id), []).append(g)

                    ext_rows = (
                        await session.execute(
                            select(ExternalLink.work_id, ExternalLink.source).where(
                                ExternalLink.work_id.in_(cand_work_ids),
                                ExternalLink.season_number == -1,
                                ExternalLink.source.in_(("neodb", "douban")),
                            )
                        )
                    ).all()
                    for wid_v, src_v in ext_rows:
                        bound_srcs_by_work.setdefault(int(wid_v), set()).add(str(src_v))

                neodb_ext_op_cooling = rate_circuit_manager.is_source_blocked_or_cooling(
                    "neodb", operation="neodb_fetch_external"
                )
                douban_search_op_cooling = rate_circuit_manager.is_source_blocked_or_cooling(
                    "douban", operation="douban_search"
                )

                def _not_inflight(w: Work) -> bool:
                    return not (
                        task_queue.has_inflight(f"enrich:{w.media_type}:{w.tmdb_id}")
                        or task_queue.has_inflight(f"ingest_target:{w.media_type}:{w.tmdb_id}")
                    )

                def _evaluate_recheck_work(w: Work) -> tuple[bool, dict[str, Any]]:
                    nonlocal skipped_cooling, skipped_paused
                    w_gaps = gaps_by_work.get(int(w.id)) or []
                    if not w_gaps:
                        return True, {"mode": "full", "trigger": "patrol_recheck"}
                    open_g = [g for g in w_gaps if g.status == GAP_STATUS_OPEN]
                    if not open_g:
                        # 所有未解决缺口均为 paused（例如仅缺已禁用源）：跳过不占活跃预算
                        skipped_paused += 1
                        return False, {}
                    work_bound_srcs = bound_srcs_by_work.get(int(w.id)) or set()
                    eff_cooling_for_work: set[str] = set(cooling_sources)
                    if neodb_ext_op_cooling and "neodb" not in work_bound_srcs:
                        eff_cooling_for_work.add("neodb")
                    if douban_search_op_cooling and "douban" not in work_bound_srcs:
                        eff_cooling_for_work.add("douban")

                    runnable_g: list[WorkRecheckGap] = []
                    for g in open_g:
                        if g.source in eff_cooling_for_work:
                            continue
                        if g.next_allowed_at is not None:
                            na_utc = (
                                g.next_allowed_at.replace(tzinfo=timezone.utc)
                                if g.next_allowed_at.tzinfo is None
                                else g.next_allowed_at.astimezone(timezone.utc)
                            )
                            if na_utc > now:
                                continue
                        runnable_g.append(g)
                    if not runnable_g:
                        skipped_cooling += 1
                        return False, {}
                    if targeted_mode == "active":
                        return True, build_target_scope_from_gaps(
                            runnable_g,
                            is_airing=False,
                            cooling_sources=eff_cooling_for_work,
                        )
                    return True, {"mode": "full", "trigger": "patrol_recheck"}

                db_backlog_items = int(
                    await session.scalar(
                        select(func.count(IngestJobItem.id)).where(IngestJobItem.status.in_(("pending", "claimed")))
                    )
                    or 0
                )
                promote_overdue_sec = max(300, int(sched_cfg.get("recheck_promote_overdue_seconds", 1800)))

                eligible_airing: list[tuple[str, int, dict[str, Any]]] = []
                for w in airing_due_rows:
                    if not _not_inflight(w):
                        continue
                    eligible_airing.append((w.media_type, int(w.tmdb_id), {"mode": "full", "trigger": "patrol_airing"}))

                eligible_recheck: list[tuple[str, int, dict[str, Any], int]] = []
                for w in recheck_due_rows:
                    if not _not_inflight(w):
                        continue
                    ok_run, scope = _evaluate_recheck_work(w)
                    if ok_run:
                        nc_dt = w.next_check_at
                        if nc_dt is not None and nc_dt.tzinfo is None:
                            nc_dt = nc_dt.replace(tzinfo=timezone.utc)
                        wait_s = max(0, int((now - nc_dt).total_seconds())) if nc_dt is not None else 0
                        eligible_recheck.append((w.media_type, int(w.tmdb_id), scope, wait_s))

                eligible_fresh: list[tuple[str, int, dict[str, Any]]] = []
                for w in freshness_due_rows:
                    if not _not_inflight(w):
                        continue
                    eligible_fresh.append((w.media_type, int(w.tmdb_id), {"mode": "full", "trigger": "patrol_freshness"}))

                # 可借用份额配额（C.3）：保留在播 35% 预留与普通复核最低 25% 份额；数据库积压达到单轮上限时优先削减低价值整库保鲜
                reserved_airing = max(1, int(patrol_batch_limit * 0.35))
                reserved_recheck = max(1, int(patrol_batch_limit * 0.25))
                take_airing = min(len(eligible_airing), reserved_airing)
                take_recheck = min(len(eligible_recheck), max(0, min(reserved_recheck, patrol_batch_limit - take_airing)))
                rem_budget = patrol_batch_limit - take_airing - take_recheck

                if rem_budget > 0 and len(eligible_airing) > take_airing:
                    extra_air = min(len(eligible_airing) - take_airing, rem_budget)
                    take_airing += extra_air
                    rem_budget -= extra_air
                if rem_budget > 0 and len(eligible_recheck) > take_recheck:
                    extra_rec = min(len(eligible_recheck) - take_recheck, rem_budget)
                    take_recheck += extra_rec
                    rem_budget -= extra_rec

                backlog_elevated = db_backlog_items >= patrol_batch_limit
                aux_core_cooling = bool(cooling_sources & {"tmdb", "douban"})
                take_fresh = 0 if (backlog_elevated or aux_core_cooling) else min(len(eligible_fresh), rem_budget)

                recheck_chosen = eligible_recheck[:take_recheck]
                recheck_high: list[tuple[str, int, dict[str, Any]]] = []
                recheck_bulk: list[tuple[str, int, dict[str, Any]]] = []
                for mt, tid, sc, wait_s in recheck_chosen:
                    # 无显著积压或等待时长已达提权阈值时进入高优池，积压期新到期普通复核走批量池给实时/追更留余量
                    if (not backlog_elevated) or wait_s >= promote_overdue_sec:
                        recheck_high.append((mt, tid, sc))
                    else:
                        recheck_bulk.append((mt, tid, sc))

                high_selected = eligible_airing[:take_airing] + recheck_high
                bulk_selected = recheck_bulk + eligible_fresh[:take_fresh]

                high_patrol = [(mt, tid) for mt, tid, _ in high_selected]
                high_scopes = {(mt, tid): sc for mt, tid, sc in high_selected}
                bulk_patrol = [(mt, tid) for mt, tid, _ in bulk_selected]
                bulk_scopes = {(mt, tid): sc for mt, tid, sc in bulk_selected}

                if high_patrol:
                    res_h = await enqueue_system_enrich_in_tx(
                        session,
                        items=high_patrol,
                        source_origin="scheduler_patrol",
                        priority="high",
                        job_name=f"定时追更巡检·高优 ({len(high_patrol)}部)",
                        item_scopes=high_scopes,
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
                        item_scopes=bulk_scopes,
                    )
                    dispatched += int(res_b["persisted_count"])
                    self._dispatched_total += int(res_b["persisted_count"])
                    patrol_wake_targets.extend((mt, tid, TaskPriority.BULK_IMPORT) for mt, tid in res_b["targets"])
                if high_patrol or bulk_patrol:
                    await session.commit()

            self._last_skipped_cooling = skipped_cooling
            self._last_skipped_paused = skipped_paused

            # 5. 同窗口对齐的有效采集变更率与缺口解决率（按北京时间今日窗口去重统计，无法对齐返回 None）
            self._effective_changes_total = int(await session.scalar(select(func.count(WorkChangeLog.seq))) or 0)
            today_cst_start = datetime.combine(today_cst(), datetime.min.time(), tzinfo=TZ_CST).astimezone(timezone.utc)
            eff_today_subq = (
                select(WorkChangeLog.media_type, WorkChangeLog.tmdb_id, WorkChangeLog.data_version)
                .where(
                    WorkChangeLog.changed_at >= today_cst_start,
                    WorkChangeLog.action == "upsert",
                    WorkChangeLog.change_scope.in_(("metadata", "episodes", "assets")),
                    ~WorkChangeLog.summary.like("%人工%"),
                    ~WorkChangeLog.summary.like("%手动%"),
                )
                .distinct()
                .subquery()
            )
            self._effective_changes_today = int(await session.scalar(select(func.count()).select_from(eff_today_subq)) or 0)
            total_today_requests = sum(int(v or 0) for v in self._source_daily_used.values())
            if total_today_requests > 0:
                self._effective_changes_per_1k_requests = round(self._effective_changes_today * 1000.0 / total_today_requests, 2)
            else:
                self._effective_changes_per_1k_requests = None

            today_str_cst = today_cst().isoformat()
            daily_heal_row = await session.get(DailyHealingStats, today_str_cst)
            if daily_heal_row is not None:
                self._gaps_resolved_today = int(daily_heal_row.resolved_gaps or 0)
            else:
                healing_net = await get_setting_value(session, "healing_net_metrics")
                if isinstance(healing_net, dict) and healing_net.get("day_cst") == today_str_cst:
                    self._gaps_resolved_today = int(healing_net.get("resolved_gaps") or 0)
                else:
                    self._gaps_resolved_today = 0
            if total_today_requests > 0:
                self._gaps_resolved_per_100_requests = round(self._gaps_resolved_today * 100.0 / total_today_requests, 2)
            else:
                self._gaps_resolved_per_100_requests = None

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
            "Patrol cycle finished: dispatched=%d, skipped_cooling=%d, skipped_paused=%d, airtime_refreshed=%d, airtime_changed=%d, oldest_overdue=%ds",
            dispatched,
            skipped_cooling,
            skipped_paused,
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
            self._recheck_trend = await asyncio.to_thread(
                patrol_trend, get_settings().logs_dir,
                datetime.fromisoformat(tele["snapshot_generated_at"]), tele["adjudication_healing"],
            )
            tele["scheduler"]["recheck_trend"] = self._recheck_trend
            write_weekly_diagnostic_summary(
                {
                    "last_patrol_result": {
                        "dispatched": dispatched,
                        "skipped_cooling": skipped_cooling,
                        "skipped_paused": skipped_paused,
                        "airtime_refreshed": airtime_refreshed,
                        "airtime_changed": airtime_changed,
                        "oldest_overdue_seconds": self._oldest_overdue_seconds,
                        "budget_exhausted_sources": list(exhausted_sources),
                    },
                    "adjudication_healing": tele["adjudication_healing"],
                    "queue": tele["queue"],
                    "sources_health": tele["sources_health"],
                    "scheduler": tele["scheduler"],
                },
                instance_id=get_process_instance_id("scheduler"),
            )
        except Exception as diag_exc:
            logger.warning("Failed to refresh weekly diagnostic summary: %s", diag_exc)

        return {
            "dispatched": dispatched,
            "skipped_cooling": skipped_cooling,
            "skipped_paused": skipped_paused,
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
        applied_rev, sync_err = rate_circuit_manager.get_applied_sources_revision()
        return {
            "running": self._running,
            "last_patrol_at": self._last_patrol_at,
            "recheck_trend": self._recheck_trend,
            "last_trending_at": self._last_trending_at.isoformat() if self._last_trending_at else None,
            "last_emby_sync_at": self._last_emby_sync_at.isoformat() if self._last_emby_sync_at else None,
            "last_emby_enqueued": self._last_emby_enqueued,
            "dispatched_total": self._dispatched_total,
            "last_skipped_cooling": self._last_skipped_cooling,
            "last_skipped_paused": self._last_skipped_paused,
            "last_airtime_refreshed": self._last_airtime_refreshed,
            "oldest_overdue_seconds": self._oldest_overdue_seconds,
            "effective_changes_total": self._effective_changes_total,
            "effective_changes_today": self._effective_changes_today,
            "effective_changes_per_1k_requests": self._effective_changes_per_1k_requests,
            "gaps_resolved_today": self._gaps_resolved_today,
            "gaps_resolved_per_100_requests": self._gaps_resolved_per_100_requests,
            "source_daily_used": dict(self._source_daily_used),
            "budget_exhausted_sources": list(self._budget_exhausted_sources),
            "applied_sources_revision": applied_rev,
            "policy_sync_error": sync_err,
            "last_error": self._last_error,
            "last_error_at": self._last_error_at,
            "sources_health": filtered_health,
        }


patrol_scheduler = PatrolScheduler()

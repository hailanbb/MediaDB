from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import logging
import os
import secrets
import time
from typing import Any

from sqlalchemy import and_, case, exists, func, or_, select, text

from app import APP_VERSION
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
from app.services.emby_sync import (
    evaluate_emby_expansion_gate,
    make_emby_gate_hold_decision,
    reevaluate_emby_staged_candidates,
    sync_from_emby_server,
)
from app.services.fusion import recalculate_season_aggregates, record_work_change
from app.services.gaps import (
    GAP_STATUS_OPEN,
    GAP_STATUS_PAUSED,
    TARGETED_POLICY_VERSION,
    build_target_scope_from_gaps,
    plan_work_gap_schedule,
    is_work_in_targeted_sample,
)
from app.services.ingest import handle_bulk_import_item, handle_enrich_task, sync_trending_auto
from app.services.ingest_jobs import (
    enqueue_system_enrich_in_tx,
    handle_ingest_target_task,
    recover_pending_ingest_items,
    wake_local_worker_if_running,
)
from app.services.patrol_audit import collect_patrol_audit
from app.services.poster_storage import (
    get_last_reconcile_duration_ms,
    get_reconcile_status,
    needs_periodic_reconcile,
    reconcile_storage_stats,
    trigger_background_reconcile_async,
)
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
        self._oldest_overdue_kind: str = ""
        self._recheck_oldest_overdue_seconds = 0
        self._started_at: str = datetime.now(timezone.utc).isoformat()
        self._last_cycle_timings_ms: dict[str, float] = {}
        self._last_cooldown_sync_diag: dict[str, Any] = {}
        self._prev_op_counters: dict[str, dict[str, dict[str, int]]] = {}
        self._last_operation_deltas: dict[str, dict[str, dict[str, int]]] = {}
        self._last_emby_gate: dict[str, Any] = {}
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
        self._patrol_interval_seconds: float = 300.0
        self._last_emby_receipt: dict[str, Any] = {}
        self._last_staged_reeval_at: datetime | None = None
        self._last_staged_reeval_receipt: dict[str, Any] = {}
        self._prev_sampled_instance_sig: str = ""
        self._prev_cycle_total_ms: float = 0.0
        # v1.2.13 T3：普通复核跨轮续扫游标 (next_check_at, work_id) 与各通道等待/保底遥测
        self._recheck_scan_cursor: tuple[datetime | None, int] = (None, 0)
        self._last_lane_stats: dict[str, Any] = {}
        self._patrol_audit: dict[str, Any] = {}
        self._unassigned_rounds: dict[tuple[str, int], int] = {}
        # v1.2.18 P1-1：保鲜通道独立等待追踪（按 (media_type, tmdb_id) + due_at 隔离，绝不混入复核计数）
        self._freshness_wait_tracker: dict[tuple[str, int], dict[str, Any]] = {}
        self._freshness_floor_debt_count: int = 0
        self._freshness_floor_debt_expires_at: datetime | None = None
        self._last_healthy_frame: datetime | None = None
        self._release_under_review: str | None = None
        self._healthy_frames = 0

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
        """v1.2.12 H7：按单调时钟严格对齐 300 秒节拍，错过节拍直接跳到下一次，绝不并发补跑"""
        await asyncio.sleep(15)
        interval = max(0.01, float(self._patrol_interval_seconds or 300.0))
        next_tick = time.monotonic()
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
            now_m = time.monotonic()
            while next_tick <= now_m:
                next_tick += interval
            sleep_s = max(0.0, next_tick - now_m)
            if sleep_s > 0:
                await asyncio.sleep(sleep_s)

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

        t_cycle0 = time.perf_counter()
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
            emby_ms: float | None = None
            if res.pop("_run_emby_sync", False):
                emby_gate_decision = res.pop("_emby_gate_decision", None) or make_emby_gate_hold_decision(
                    ["巡检未生成有效门槛决策，默认拒绝自动放行"]
                )
                emby_gate_hold = res.pop("_emby_auto_hold_reasons", [])

                async def _reeval_emby_gate(emby_sess: Any) -> dict[str, Any]:
                    tele_fresh = await build_aggregated_runtime_telemetry(
                        emby_sess,
                        ALLOWED_SOURCES,
                        local_scheduler_status=self.status(),
                    )
                    trend_fresh = await asyncio.to_thread(
                        patrol_trend,
                        get_settings().logs_dir,
                        datetime.fromisoformat(tele_fresh["snapshot_generated_at"]),
                        tele_fresh["adjudication_healing"],
                    )
                    gate_fresh = evaluate_emby_expansion_gate(tele_fresh, trend_fresh)
                    self._last_emby_gate = gate_fresh
                    return gate_fresh

                t_emby0 = time.perf_counter()
                try:
                    async with factory() as emby_session:
                        emby_res = await sync_from_emby_server(
                            emby_session,
                            mode="delta",
                            triggered_by="scheduler",
                            auto_hold_reasons=emby_gate_hold if emby_gate_hold else None,
                            gate_decision=emby_gate_decision,
                            gate_reevaluator=_reeval_emby_gate,
                            enforce_gate=True,
                        )
                    if emby_res.get("ok"):
                        self._last_emby_sync_at = now
                        self._last_emby_enqueued = int(emby_res.get("enqueued") or 0)
                        self._last_emby_receipt = {
                            "run_id": emby_res.get("run_id"),
                            "job_id": emby_res.get("job_id"),
                            "scan_run_id": emby_res.get("scan_run_id"),
                            "allowed_batch": emby_res.get("allowed_batch"),
                            "decision_id": emby_res.get("decision_id"),
                            "gate": emby_res.get("gate"),
                            "enqueued": int(emby_res.get("enqueued") or 0),
                            "hold_reason": emby_res.get("hold_reason") or "",
                            "staged_remaining_count": int(emby_res.get("staged_remaining_count") or 0),
                        }
                    res["emby_sync"] = emby_res
                except Exception as exc:
                    res["emby_sync"] = {"ok": False, "error": str(exc)}
                finally:
                    emby_ms = round((time.perf_counter() - t_emby0) * 1000.0, 1)
            else:
                emby_gate_for_reeval = res.pop("_emby_gate_decision", None)
                res.pop("_emby_auto_hold_reasons", None)
                if res.pop("_run_emby_staged_reeval", False):
                    try:
                        async with factory() as reeval_session:
                            reeval_res = await reevaluate_emby_staged_candidates(
                                reeval_session,
                                gate_decision=emby_gate_for_reeval if isinstance(emby_gate_for_reeval, dict) else None,
                                now=now,
                            )
                        self._last_staged_reeval_at = now
                        self._last_staged_reeval_receipt = dict(reeval_res)
                        res["emby_staged_reeval"] = reeval_res
                    except Exception as reeval_exc:
                        res["emby_staged_reeval"] = {"ok": False, "error": str(reeval_exc)}

            cycle_total_ms = round((time.perf_counter() - t_cycle0) * 1000.0, 1)
            self._prev_cycle_total_ms = cycle_total_ms
            self._last_cycle_timings_ms["emby_ms"] = emby_ms if emby_ms is not None else 0.0
            self._last_cycle_timings_ms["poster_reconcile_ms"] = get_last_reconcile_duration_ms()
            self._last_cycle_timings_ms["cycle_total_ms"] = cycle_total_ms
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

            # 3. 分列统计全库最老逾期（含最早类别归因）与待复核最老逾期（1.3 节修复口径混淆）
            t_patrol_sel0 = time.perf_counter()
            oldest_any_row = (
                await session.execute(
                    select(Work.next_check_at, Work.needs_recheck, Work.work_status, Work.id, Work.first_due_at, Work.media_type, Work.tmdb_id)
                    .where(
                        Work.is_demo.is_(False),
                        Work.next_check_at.is_not(None),
                        Work.next_check_at <= now,
                    )
                    .order_by(Work.next_check_at.asc(), Work.id.asc())
                    .limit(1)
                )
            ).first()
            if oldest_any_row is not None and oldest_any_row[0] is not None:
                min_due = oldest_any_row[0]
                if min_due.tzinfo is None:
                    min_due = min_due.replace(tzinfo=timezone.utc)
                self._oldest_overdue_seconds = max(0, int((now - min_due).total_seconds()))
                if str(oldest_any_row[2] or "") in ("returning", "upcoming"):
                    self._oldest_overdue_kind = "patrol_airing"
                elif bool(oldest_any_row[1]):
                    self._oldest_overdue_kind = "patrol_recheck"
                else:
                    self._oldest_overdue_kind = "patrol_freshness"
            else:
                self._oldest_overdue_seconds = 0
                self._oldest_overdue_kind = ""

            oldest_recheck = (await session.execute(
                select(Work.next_check_at, Work.needs_recheck, Work.work_status, Work.id, Work.first_due_at, Work.media_type, Work.tmdb_id).where(
                    Work.is_demo.is_(False),
                    Work.needs_recheck.is_(True),
                    Work.next_check_at.is_not(None),
                    Work.next_check_at <= now,
                ).order_by(Work.next_check_at, Work.id).limit(1)
            )).first()
            min_recheck_due = oldest_recheck[0] if oldest_recheck else None
            if min_recheck_due is not None:
                if min_recheck_due.tzinfo is None:
                    min_recheck_due = min_recheck_due.replace(tzinfo=timezone.utc)
                self._recheck_oldest_overdue_seconds = max(0, int((now - min_recheck_due).total_seconds()))
            else:
                self._recheck_oldest_overdue_seconds = 0

            # 在共享源状态同步前结束本地事务，空巡检也保留独立期初。
            from app.services.gaps import ensure_daily_opening_baseline

            await ensure_daily_opening_baseline(session, now=now, captured_by="scheduler")
            await session.commit()

            # 4. 冷却感知 + 关键操作冷却批量同步 + 统一抽样与单季绑定 + 有界续扫 + 跨进程持久化派发
            tmdb_budget_exhausted = "tmdb" in exhausted_sources
            all_sources_exhausted = bool(exhausted_sources) and len(exhausted_sources) >= len(ALLOWED_SOURCES)
            targeted_mode = str(sched_cfg.get("targeted_ingest_mode") or "observe").strip().lower()
            if sched_cfg.get("tmdb_history_season_mode", "inherit") != "inherit" or targeted_mode not in ("observe", "active"):
                targeted_mode = "observe"
            sample_percent = max(0, min(100, int(sched_cfg.get("targeted_ingest_sample_percent", 100))))
            patrol_wake_targets: list[tuple[str, int, TaskPriority]] = []
            skipped_cooling = 0
            skipped_paused = 0
            skipped_inflight = 0

            # v1.2.12 H5/H8：同步豆瓣恢复爬坡参数，并补齐评分与影片信息子资源操作的跨进程冷却同步
            rate_circuit_manager.configure_search_ramp(
                "douban",
                duration_seconds=int(sched_cfg.get("douban_search_ramp_duration_seconds", 600)),
                interval_seconds=int(sched_cfg.get("douban_search_ramp_interval_seconds", 120)),
            )
            ops_to_sync: dict[str, tuple[str, ...]] = {
                "tmdb": ("tmdb_detail", "tmdb_season"),
                "douban": (
                    "douban_search",
                    "douban_subject",
                    "douban_sub_celebrities",
                    "douban_sub_desc_html",
                    "douban_sub_rating",
                ),
                "neodb": ("neodb_fetch_external", "neodb_fetch_uuid"),
                "bangumi": ("bangumi_subject", "bangumi_search"),
            }
            cooling_sources: set[str] = set(exhausted_sources)
            op_cooling_map: dict[tuple[str, str], bool] = {}
            sync_diag: dict[str, Any] = {}
            for src in ALLOWED_SOURCES:
                s_info = await rate_circuit_manager.sync_shared_cooldown_batch(
                    src, ops_to_sync.get(src, ()), force=True
                )
                sync_diag[src] = s_info
                if rate_circuit_manager.is_source_blocked_or_cooling(src):
                    cooling_sources.add(src)
                for op_name in ops_to_sync.get(src, ()):
                    if rate_circuit_manager.is_source_blocked_or_cooling(src, operation=op_name):
                        op_cooling_map[(src, op_name)] = True
            if rate_circuit_manager.coordination_degraded:
                cooling_sources.add("douban")
            search_ramp_throttled, _ = rate_circuit_manager.is_search_ramp_throttled("douban")
            if search_ramp_throttled:
                op_cooling_map[("douban", "douban_search")] = True
            self._last_cooldown_sync_diag = sync_diag

            lane_stats: dict[str, Any] = {
                "airing": {
                    "candidates": 0,
                    "dispatched": 0,
                    "oldest_wait_seconds": 0,
                    "p95_wait_seconds": 0,
                    "first_due_oldest_wait_seconds": 0,
                    "first_due_p95_wait_seconds": 0,
                },
                "recheck": {
                    "candidates": 0,
                    "skipped_cooling": 0,
                    "dispatched": 0,
                    "oldest_wait_seconds": 0,
                    "p95_wait_seconds": 0,
                    "first_due_oldest_wait_seconds": 0,
                    "first_due_p95_wait_seconds": 0,
                },
                "freshness": {
                    "candidates": 0,
                    "dispatched": 0,
                    "oldest_wait_seconds": 0,
                    "p95_wait_seconds": 0,
                    "first_due_oldest_wait_seconds": 0,
                    "first_due_p95_wait_seconds": 0,
                },
                "freshness_floor_applied": 0,
                "freshness_floor_withdrawn_reason": "",
                "recheck_cursor_persisted": False,
                "recheck_cursor_work_id": 0,
            }

            # 只跟踪全库与复核最老目标，不写入片名、外部 ID 或任意异常文本。
            tracked: dict[tuple[str, int], dict[str, Any]] = {}
            for row in (oldest_any_row, oldest_recheck):
                if row:
                    tracked[(row[5], row[6])] = {
                        "work_key": hashlib.sha256(f"work:{row[3]}".encode()).hexdigest()[:16],
                        "due_at": (row[0] if row[0].tzinfo else row[0].replace(tzinfo=timezone.utc)).isoformat(),
                        "first_due_at": row[4].isoformat() if row[4] else None,
                        "lane": "airing" if row[2] in ("returning", "upcoming") else ("recheck" if row[1] else "freshness"),
                        "state": "not_selected",
                    }
            lane_stats["oldest_targets"] = list(tracked.values())
            for lane in ("airing", "recheck"):
                lane_stats[lane].update(skipped_cooling=0, skipped_paused=0, blocked_reasons={})

            def _blocked(lane: str, work: Work, plan: dict[str, Any]) -> None:
                stats = lane_stats[lane]
                stats["skipped_cooling"] += 1
                for reason, count in plan["reasons"].items():
                    reasons = stats["blocked_reasons"]
                    reasons[reason] = reasons.get(reason, 0) + count
                sample = tracked.get((work.media_type, work.tmdb_id))
                if sample is not None:
                    next_dt = plan["earliest_next_at"]
                    sample.update(state="blocked", reasons=plan["reasons"],
                                  next_gap_at=next_dt.isoformat() if next_dt else None)

            def _calc_current_overdue_sec(w_obj: Work) -> int:
                ref_t = w_obj.next_check_at
                if ref_t is None:
                    return 0
                if ref_t.tzinfo is None:
                    ref_t = ref_t.replace(tzinfo=timezone.utc)
                return max(0, int((now - ref_t).total_seconds()))

            def _calc_first_due_wait_sec(w_obj: Work) -> int:
                ref_t = w_obj.first_due_at or w_obj.next_check_at
                if ref_t is None:
                    return 0
                if ref_t.tzinfo is None:
                    ref_t = ref_t.replace(tzinfo=timezone.utc)
                return max(0, int((now - ref_t).total_seconds()))

            def _p95_int(vals: list[int]) -> int:
                if not vals:
                    return 0
                s_vals = sorted(vals)
                idx = min(len(s_vals) - 1, int(len(s_vals) * 0.95))
                return int(s_vals[idx])

            if not tmdb_budget_exhausted and not all_sources_exhausted:
                scan_limit = min(600, max(120, patrol_batch_limit * 6))
                active_item_exists = exists(
                    select(1).where(
                        IngestJobItem.media_type == Work.media_type,
                        IngestJobItem.tmdb_id == Work.tmdb_id,
                        IngestJobItem.status.in_(("pending", "claimed")),
                    )
                )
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
                            .order_by(Work.next_check_at.asc(), Work.id.asc())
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
                            .order_by(Work.next_check_at.asc(), Work.id.asc())
                            .limit(patrol_batch_limit)
                        )
                    ).all()
                )

                def _not_inflight(w: Work) -> bool:
                    return not (
                        task_queue.has_inflight(f"enrich:{w.media_type}:{w.tmdb_id}")
                        or task_queue.has_inflight(f"ingest_target:{w.media_type}:{w.tmdb_id}")
                    )

                db_backlog_items = int(
                    await session.scalar(
                        select(func.count(IngestJobItem.id)).where(IngestJobItem.status.in_(("pending", "claimed")))
                    )
                    or 0
                )
                promote_overdue_sec = max(300, int(sched_cfg.get("recheck_promote_overdue_seconds", 1800)))

                eligible_airing: list[tuple[str, int, dict[str, Any]]] = []
                airing_cur_waits: list[int] = []
                airing_first_waits: list[int] = []

                # v1.2.16 P0-2：对 returning/upcoming 作品区分“播期追更到期”与“因开放缺口提前到期”：
                # 若作品距离上次同步未满播期追更周期且无新集刚到播映窗口，说明是缺口提前唤醒，必须走冷却就绪预检防盲派！
                airing_h_cfg = max(1, int(sched_cfg.get("airing_interval_hours", 6)))
                upcoming_h_cfg = max(2, int(sched_cfg.get("upcoming_interval_hours", 12)))
                next_airing: dict[int, datetime] = {}
                early_gap_airing_wids: set[int] = set()
                for w in airing_due_rows:
                    if bool(w.needs_recheck) and w.last_synced_at is not None:
                        ls_dt = w.last_synced_at
                        if ls_dt.tzinfo is None:
                            ls_dt = ls_dt.replace(tzinfo=timezone.utc)
                        min_interval = timedelta(hours=airing_h_cfg if w.work_status == "returning" else upcoming_h_cfg)
                        if (now - ls_dt) < min_interval:
                            early_gap_airing_wids.add(int(w.id))
                            next_airing[int(w.id)] = ls_dt + min_interval

                early_airing_episode_due_wids: set[int] = set()
                early_airing_gaps_by_work: dict[int, list[WorkRecheckGap]] = {}
                early_airing_bound_work: dict[int, set[str]] = {}
                early_airing_bound_season: dict[int, set[tuple[int, str]]] = {}
                if early_gap_airing_wids:
                    ls_map = {
                        int(w.id): (
                            w.last_synced_at.replace(tzinfo=timezone.utc)
                            if w.last_synced_at.tzinfo is None
                            else w.last_synced_at.astimezone(timezone.utc)
                        )
                        for w in airing_due_rows
                        if int(w.id) in early_gap_airing_wids and w.last_synced_at is not None
                    }
                    air_s_rows = (
                        await session.execute(
                            select(Season.work_id, Season.next_episode_air_date).where(
                                Season.work_id.in_(early_gap_airing_wids),
                                Season.season_number >= 1,
                                Season.next_episode_air_date.is_not(None),
                            )
                        )
                    ).all()
                    for swid, next_ep_dt in air_s_rows:
                        if next_ep_dt is None:
                            continue
                        ep_u = next_ep_dt.replace(tzinfo=timezone.utc) if next_ep_dt.tzinfo is None else next_ep_dt.astimezone(timezone.utc)
                        after_ep = ep_u + timedelta(minutes=20)
                        ls_u = ls_map.get(int(swid))
                        if ls_u is not None and ls_u < after_ep <= now:
                            early_airing_episode_due_wids.add(int(swid))
                        elif after_ep > now:
                            next_airing[int(swid)] = min(next_airing[int(swid)], after_ep)

                    need_gap_check_wids = [wid for wid in early_gap_airing_wids if wid not in early_airing_episode_due_wids]
                    if need_gap_check_wids:
                        ag_rows = list(
                            (
                                await session.scalars(
                                    select(WorkRecheckGap).where(
                                        WorkRecheckGap.work_id.in_(need_gap_check_wids),
                                        WorkRecheckGap.status.in_((GAP_STATUS_OPEN, GAP_STATUS_PAUSED)),
                                    )
                                )
                            ).all()
                        )
                        for ag in ag_rows:
                            early_airing_gaps_by_work.setdefault(int(ag.work_id), []).append(ag)
                        aext_rows = (
                            await session.execute(
                                select(ExternalLink.work_id, ExternalLink.season_number, ExternalLink.source).where(
                                    ExternalLink.work_id.in_(need_gap_check_wids),
                                    ExternalLink.source.in_(("neodb", "douban", "bangumi")),
                                )
                            )
                        ).all()
                        for awid, asn, asrc in aext_rows:
                            if int(asn) == -1:
                                early_airing_bound_work.setdefault(int(awid), set()).add(str(asrc))
                            elif int(asn) >= 0:
                                early_airing_bound_season.setdefault(int(awid), set()).add((int(asn), str(asrc)))

                parked: list[tuple[Work, datetime]] = []
                early_gap_check_set = early_gap_airing_wids - early_airing_episode_due_wids
                for w in airing_due_rows:
                    if not _not_inflight(w):
                        skipped_inflight += 1
                        continue
                    wid_i = int(w.id)
                    if wid_i in early_gap_check_set:
                        aw_gaps = early_airing_gaps_by_work.get(wid_i) or []
                        if aw_gaps:
                            aw_open = [g for g in aw_gaps if g.status == GAP_STATUS_OPEN]
                            if not aw_open:
                                lane_stats["airing"]["skipped_paused"] += 1
                                skipped_paused += 1
                                continue
                            aw_ty_sig = hashlib.sha256(
                                f"{w.title or ''}|{w.original_title or ''}|{w.release_year or ''}".encode("utf-8")
                            ).hexdigest()[:24]
                            air_plan = plan_work_gap_schedule(
                                aw_open, tmdb_id=int(w.tmdb_id),
                                bound_work_sources=early_airing_bound_work.get(wid_i) or set(),
                                bound_season_sources=early_airing_bound_season.get(wid_i) or set(),
                                cooling_sources=cooling_sources,
                                op_cooling_map=op_cooling_map,
                                search_ramp_throttled=search_ramp_throttled,
                                current_title_year_sig=aw_ty_sig,
                                now=now,
                            )
                            if not air_plan["has_runnable"]:
                                _blocked("airing", w, air_plan)
                                # 只推迟确实受约束的提前唤醒，不能越过下一播期或新集。
                                permissible = air_plan["earliest_next_at"]
                                if permissible and permissible > now:
                                    retry = min(permissible, next_airing[wid_i])
                                    parked.append((w, retry))
                                skipped_cooling += 1
                                continue
                    airing_cur_waits.append(_calc_current_overdue_sec(w))
                    airing_first_waits.append(_calc_first_due_wait_sec(w))
                    eligible_airing.append(
                        (
                            w.media_type,
                            int(w.tmdb_id),
                            {
                                "mode": "full",
                                "trigger": "patrol_airing",
                                "plan_origin": "auto_patrol",
                                "policy_version": TARGETED_POLICY_VERSION,
                            },
                        )
                    )
                lane_stats["airing"]["candidates"] = len(eligible_airing)
                lane_stats["airing"]["oldest_wait_seconds"] = max(airing_cur_waits) if airing_cur_waits else 0
                lane_stats["airing"]["p95_wait_seconds"] = _p95_int(airing_cur_waits)
                lane_stats["airing"]["first_due_oldest_wait_seconds"] = max(airing_first_waits) if airing_first_waits else 0
                lane_stats["airing"]["first_due_p95_wait_seconds"] = _p95_int(airing_first_waits)

                # 原方案 P0-3 + v1.2.12 H9 + v1.2.13 T3 + v1.2.14 P0-4：分离当前排期 SLA 与原计划长期积压年龄
                eligible_recheck: list[tuple[str, int, dict[str, Any], int, bool, int]] = []
                recheck_cur_waits: list[int] = []
                recheck_first_waits: list[int] = []
                seen_recheck_keys: set[tuple[str, int]] = set()
                start_cursor_nc, start_cursor_id = self._recheck_scan_cursor
                if start_cursor_nc is not None and start_cursor_nc.tzinfo is None:
                    start_cursor_nc = start_cursor_nc.replace(tzinfo=timezone.utc)
                cursor_nc: datetime | None = start_cursor_nc
                cursor_id: int = int(start_cursor_id or 0)
                wrapped_to_head = cursor_nc is None
                reached_tail_end = False

                base_rec_conds = [
                    Work.is_demo.is_(False),
                    Work.next_check_at.is_not(None),
                    Work.next_check_at <= now,
                    Work.needs_recheck.is_(True),
                    ~Work.work_status.in_(("returning", "upcoming")),
                    ~active_item_exists,
                ]

                # 若跨轮游标处于中后段，先穿插拉取一小批队首最老到期项（≤ patrol_batch_limit），保证刚解除冷却的最老作品不被游标跳过
                head_interleave_rows: list[Work] = []
                if cursor_nc is not None:
                    head_interleave_rows = list(
                        (
                            await session.scalars(
                                select(Work)
                                .where(*base_rec_conds)
                                .order_by(Work.next_check_at.asc(), Work.id.asc())
                                .limit(min(60, max(10, patrol_batch_limit)))
                            )
                        ).all()
                    )

                for _scan_page in range(3):
                    rec_conds = list(base_rec_conds)
                    if cursor_nc is not None:
                        rec_conds.append(
                            or_(
                                Work.next_check_at > cursor_nc,
                                and_(Work.next_check_at == cursor_nc, Work.id > cursor_id),
                            )
                        )
                    page_fetched_rows = list(
                        (
                            await session.scalars(
                                select(Work)
                                .where(*rec_conds)
                                .order_by(Work.next_check_at.asc(), Work.id.asc())
                                .limit(scan_limit)
                            )
                        ).all()
                    )
                    if not page_fetched_rows:
                        reached_tail_end = True
                        if not wrapped_to_head:
                            wrapped_to_head = True
                            cursor_nc = None
                            cursor_id = 0
                            if head_interleave_rows:
                                page_fetched_rows = []
                            else:
                                continue
                        if not head_interleave_rows:
                            break

                    if page_fetched_rows:
                        last_w = page_fetched_rows[-1]
                        cursor_nc = last_w.next_check_at
                        cursor_id = int(last_w.id)
                        if len(page_fetched_rows) < scan_limit:
                            reached_tail_end = True

                    recheck_page_rows: list[Work] = []
                    if _scan_page == 0 and head_interleave_rows:
                        recheck_page_rows.extend(head_interleave_rows)
                        head_interleave_rows = []
                    recheck_page_rows.extend(page_fetched_rows)
                    if not recheck_page_rows:
                        break

                    dedup_page_rows: list[Work] = []
                    for rw in recheck_page_rows:
                        rkey = (str(rw.media_type), int(rw.tmdb_id))
                        if rkey not in seen_recheck_keys:
                            seen_recheck_keys.add(rkey)
                            dedup_page_rows.append(rw)
                    recheck_page_rows = dedup_page_rows
                    if not recheck_page_rows:
                        if reached_tail_end:
                            break
                        continue

                    page_wids = [int(w.id) for w in recheck_page_rows]
                    gaps_by_work: dict[int, list[WorkRecheckGap]] = {}
                    bound_work_srcs: dict[int, set[str]] = {}
                    bound_season_srcs: dict[int, set[tuple[int, str]]] = {}
                    if page_wids:
                        g_rows = list(
                            (
                                await session.scalars(
                                    select(WorkRecheckGap).where(
                                        WorkRecheckGap.work_id.in_(page_wids),
                                        WorkRecheckGap.status.in_((GAP_STATUS_OPEN, GAP_STATUS_PAUSED)),
                                    )
                                )
                            ).all()
                        )
                        for g in g_rows:
                            gaps_by_work.setdefault(int(g.work_id), []).append(g)

                        # 4.2 节：同时读取作品级与单季级绑定，与 Worker 保持一致
                        ext_rows = (
                            await session.execute(
                                select(ExternalLink.work_id, ExternalLink.season_number, ExternalLink.source).where(
                                    ExternalLink.work_id.in_(page_wids),
                                    ExternalLink.source.in_(("neodb", "douban", "bangumi")),
                                )
                            )
                        ).all()
                        for wid_v, sn_v, src_v in ext_rows:
                            if int(sn_v) == -1:
                                bound_work_srcs.setdefault(int(wid_v), set()).add(str(src_v))
                            elif int(sn_v) >= 0:
                                bound_season_srcs.setdefault(int(wid_v), set()).add((int(sn_v), str(src_v)))

                    for w in recheck_page_rows:
                        if not _not_inflight(w):
                            skipped_inflight += 1
                            continue
                        w_gaps = gaps_by_work.get(int(w.id)) or []
                        if not w_gaps:
                            ok_run = True
                            scope: dict[str, Any] = {
                                "mode": "full",
                                "trigger": "patrol_recheck",
                                "plan_origin": "auto_patrol",
                                "policy_version": TARGETED_POLICY_VERSION,
                            }
                        else:
                            open_g = [g for g in w_gaps if g.status == GAP_STATUS_OPEN]
                            if not open_g:
                                skipped_paused += 1
                                continue
                            w_ty_sig = hashlib.sha256(
                                f"{w.title or ''}|{w.original_title or ''}|{w.release_year or ''}".encode("utf-8")
                            ).hexdigest()[:24]
                            gap_plan = plan_work_gap_schedule(
                                open_g, tmdb_id=int(w.tmdb_id),
                                bound_work_sources=bound_work_srcs.get(int(w.id)) or set(),
                                bound_season_sources=bound_season_srcs.get(int(w.id)) or set(),
                                cooling_sources=cooling_sources,
                                op_cooling_map=op_cooling_map,
                                search_ramp_throttled=search_ramp_throttled,
                                current_title_year_sig=w_ty_sig,
                                now=now,
                            )
                            runnable_g = gap_plan["runnable_gaps"]
                            if not runnable_g:
                                _blocked("recheck", w, gap_plan)
                                skipped_cooling += 1
                                continue
                            # P0-1 关键修复：与 Worker 共用同一确定性分桶函数，active + 0% 必缩减 0 部
                            sampled_in = is_work_in_targeted_sample(w.media_type, int(w.tmdb_id), sample_percent)
                            if targeted_mode == "active" and sampled_in:
                                scope = build_target_scope_from_gaps(
                                    runnable_g,
                                    is_airing=False,
                                    cooling_sources=cooling_sources,
                                    plan_origin="auto_patrol",
                                    sampled_in=True,
                                )
                            else:
                                scope = {
                                    "mode": "full",
                                    "trigger": "patrol_recheck",
                                    "plan_origin": "auto_patrol",
                                    "policy_version": TARGETED_POLICY_VERSION,
                                    "sampled_in": sampled_in,
                                }
                            ok_run = True

                        if ok_run:
                            cur_wait_s = _calc_current_overdue_sec(w)
                            first_wait_s = _calc_first_due_wait_sec(w)
                            w_bound_srcs = bound_work_srcs.get(int(w.id)) or set()
                            w_bound_s = bound_season_srcs.get(int(w.id)) or set()
                            needs_db_search = False
                            for g in w_gaps:
                                if g.status == GAP_STATUS_OPEN and g.source == "douban":
                                    g_sn = int(g.season_number)
                                    if g_sn >= 2 or g_sn == 0:
                                        s_has_b = (g_sn, "douban") in w_bound_s
                                    else:
                                        s_has_b = ("douban" in w_bound_srcs) or ((1, "douban") in w_bound_s)
                                    if not s_has_b:
                                        needs_db_search = True
                                        break
                            is_bound_first = not needs_db_search
                            recheck_cur_waits.append(cur_wait_s)
                            recheck_first_waits.append(first_wait_s)
                            eligible_recheck.append((w.media_type, int(w.tmdb_id), scope, first_wait_s, is_bound_first, cur_wait_s))

                    if len(eligible_recheck) >= patrol_batch_limit or reached_tail_end:
                        break

                # v1.2.13 T3：若三页扫完仍未覆盖队尾且可执行项未满单轮上限，跨轮保留游标以便下轮直接续扫未覆盖尾项；否则归零
                if (not reached_tail_end) and cursor_nc is not None and len(eligible_recheck) < patrol_batch_limit:
                    self._recheck_scan_cursor = (cursor_nc, cursor_id)
                    lane_stats["recheck_cursor_persisted"] = True
                    lane_stats["recheck_cursor_work_id"] = cursor_id
                else:
                    self._recheck_scan_cursor = (None, 0)

                lane_stats["recheck"]["candidates"] = len(eligible_recheck)
                lane_stats["recheck"]["pre_dispatch_candidates"] = len(eligible_recheck)
                lane_stats["recheck"]["scanned_unassigned"] = len(seen_recheck_keys)
                lane_stats["recheck"]["scan_exhaustive"] = bool(reached_tail_end and start_cursor_nc is None)
                lane_stats["recheck"]["scan_time"] = now.isoformat()
                lane_stats["recheck"]["skipped_paused"] = skipped_paused - lane_stats["airing"]["skipped_paused"]
                lane_stats["recheck"]["oldest_wait_seconds"] = max(recheck_cur_waits) if recheck_cur_waits else 0
                lane_stats["recheck"]["p95_wait_seconds"] = _p95_int(recheck_cur_waits)
                lane_stats["recheck"]["first_due_oldest_wait_seconds"] = max(recheck_first_waits) if recheck_first_waits else 0
                lane_stats["recheck"]["first_due_p95_wait_seconds"] = _p95_int(recheck_first_waits)

                # v1.2.14 P1-2：为未绑定目标设置最长等待防饿死上限（默认 12 小时，或显式限定仅恢复期 bound_first_only_during_ramp），防止未绑定目标长期排在后面
                douban_ramp_active, _ = rate_circuit_manager.is_search_ramp_up_active("douban")
                unbound_wait_cap_s = max(600, int(sched_cfg.get("unbound_max_wait_cap_seconds", 43200)))
                bound_first_enabled = (
                    douban_ramp_active if bool(sched_cfg.get("bound_first_only_during_ramp", False)) else True
                )
                if eligible_recheck:
                    if bound_first_enabled:
                        eligible_recheck.sort(
                            key=lambda item: (0 if (item[4] or item[5] >= unbound_wait_cap_s) else 1, -item[5], -item[3])
                        )
                    else:
                        eligible_recheck.sort(key=lambda item: (-item[5], -item[3]))

                eligible_fresh: list[tuple[str, int, dict[str, Any], int, str, str]] = []
                fresh_cur_waits: list[int] = []
                fresh_first_waits: list[int] = []
                active_fresh_due_map: dict[tuple[str, int], tuple[str, str, int]] = {}
                for w in freshness_due_rows:
                    if not _not_inflight(w):
                        skipped_inflight += 1
                        continue
                    fw_cur_s = _calc_current_overdue_sec(w)
                    fw_first_s = _calc_first_due_wait_sec(w)
                    fresh_cur_waits.append(fw_cur_s)
                    fresh_first_waits.append(fw_first_s)
                    w_due_iso = (
                        (w.next_check_at if w.next_check_at.tzinfo else w.next_check_at.replace(tzinfo=timezone.utc)).isoformat()
                        if w.next_check_at is not None
                        else ""
                    )
                    w_anon = hashlib.sha256(f"work:{w.id}".encode()).hexdigest()[:16]
                    active_fresh_due_map[(w.media_type, int(w.tmdb_id))] = (w_anon, w_due_iso, fw_cur_s)
                    eligible_fresh.append(
                        (
                            w.media_type,
                            int(w.tmdb_id),
                            {
                                "mode": "full",
                                "trigger": "patrol_freshness",
                                "plan_origin": "auto_patrol",
                                "policy_version": TARGETED_POLICY_VERSION,
                            },
                            fw_cur_s,
                            w_anon,
                            w_due_iso,
                        )
                    )
                # 清理已离队、已撤销或排期变化（due_at 变动）的旧保鲜等待条目
                for fk_old in list(self._freshness_wait_tracker.keys()):
                    cur_f_info = active_fresh_due_map.get(fk_old)
                    if cur_f_info is None or self._freshness_wait_tracker[fk_old].get("due_at") != cur_f_info[1]:
                        self._freshness_wait_tracker.pop(fk_old, None)
                # 优先将连续可执行未选轮数高、可执行等待久的保鲜项排在前面（确保有空余名额时两轮内消化）
                if eligible_fresh:
                    eligible_fresh.sort(
                        key=lambda item: (
                            -(self._freshness_wait_tracker.get((item[0], item[1]), {}).get("unselected_rounds", 0)),
                            -(self._freshness_wait_tracker.get((item[0], item[1]), {}).get("runnable_wait_seconds", 0)),
                            -item[3],
                        )
                    )

                lane_stats["freshness"]["candidates"] = len(eligible_fresh)
                lane_stats["freshness"]["oldest_wait_seconds"] = max(fresh_cur_waits) if fresh_cur_waits else 0
                lane_stats["freshness"]["p95_wait_seconds"] = _p95_int(fresh_cur_waits)
                lane_stats["freshness"]["first_due_oldest_wait_seconds"] = max(fresh_first_waits) if fresh_first_waits else 0
                lane_stats["freshness"]["first_due_p95_wait_seconds"] = _p95_int(fresh_first_waits)

                # v1.2.13 T3 + v1.2.18 P1-1：普通保鲜保底 + 有界欠额衰减 + 冷却期绝不补发 + 恢复后先空余名额/旁路模拟最多补 1 项
                reserved_airing = max(1, int(patrol_batch_limit * 0.35))
                reserved_recheck = max(1, int(patrol_batch_limit * 0.25))
                backlog_elevated = db_backlog_items >= patrol_batch_limit
                aux_core_cooling = bool(cooling_sources & {"tmdb", "douban"})
                cfg_floor_quota = max(0, min(5, int(sched_cfg.get("freshness_floor_quota", 2 if patrol_batch_limit >= 25 else 1))))
                floor_min_age_s = max(60, int(sched_cfg.get("freshness_floor_min_age_seconds", 1800)))
                airing_sla_s = max(300, int(sched_cfg.get("airing_sla_guard_seconds", 1800)))
                recheck_sla_s = max(600, int(sched_cfg.get("recheck_sla_guard_seconds", 7200)))
                freshness_debt_cap = max(1, min(3, cfg_floor_quota or 1))
                freshness_catchup_mode = str(sched_cfg.get("freshness_catchup_mode") or "shadow").strip().lower()
                if not eligible_fresh or (
                    self._freshness_floor_debt_expires_at is not None and now >= self._freshness_floor_debt_expires_at
                ):
                    self._freshness_floor_debt_count = 0
                    self._freshness_floor_debt_expires_at = None

                floor_fresh = 0
                if cfg_floor_quota > 0 and eligible_fresh and patrol_batch_limit >= 4:
                    if aux_core_cooling:
                        lane_stats["freshness_floor_withdrawn_reason"] = "core_source_cooling"
                    elif len(eligible_airing) > (patrol_batch_limit - cfg_floor_quota) or lane_stats["airing"]["oldest_wait_seconds"] > airing_sla_s:
                        lane_stats["freshness_floor_withdrawn_reason"] = "airing_sla_degraded"
                    elif lane_stats["recheck"]["oldest_wait_seconds"] > recheck_sla_s:
                        lane_stats["freshness_floor_withdrawn_reason"] = "recheck_wait_exceeded"
                    elif lane_stats["freshness"]["oldest_wait_seconds"] < floor_min_age_s:
                        lane_stats["freshness_floor_withdrawn_reason"] = "freshness_not_aged"
                    else:
                        floor_fresh = min(len(eligible_fresh), cfg_floor_quota, max(0, patrol_batch_limit - len(eligible_airing)))

                eff_cap_after_floor = max(0, patrol_batch_limit - floor_fresh)
                take_airing = min(len(eligible_airing), min(reserved_airing, eff_cap_after_floor))
                take_recheck = min(len(eligible_recheck), max(0, min(reserved_recheck, eff_cap_after_floor - take_airing)))
                rem_budget = eff_cap_after_floor - take_airing - take_recheck

                if rem_budget > 0 and len(eligible_airing) > take_airing:
                    extra_air = min(len(eligible_airing) - take_airing, rem_budget)
                    take_airing += extra_air
                    rem_budget -= extra_air
                if rem_budget > 0 and len(eligible_recheck) > take_recheck:
                    extra_rec = min(len(eligible_recheck) - take_recheck, rem_budget)
                    take_recheck += extra_rec
                    rem_budget -= extra_rec

                extra_fresh = 0 if (backlog_elevated or aux_core_cooling) else min(max(0, len(eligible_fresh) - floor_fresh), rem_budget)
                # 冷却结束后优先使用空余名额；若存在有界欠额且有空余名额，旁路模拟最多补 1 项（active 模式下最多实补 1 项且绝不超批上限）
                freshness_catchup_shadow = 0
                freshness_catchup_applied = 0
                rem_fresh_unassigned = max(0, len(eligible_fresh) - floor_fresh - extra_fresh)
                rem_after_extra = max(0, rem_budget - extra_fresh)
                if (not aux_core_cooling) and rem_fresh_unassigned > 0 and rem_after_extra > 0 and (
                    self._freshness_floor_debt_count > 0
                    or any(
                        (self._freshness_wait_tracker.get((f[0], f[1]), {}).get("unselected_rounds", 0) >= 1)
                        for f in eligible_fresh[floor_fresh + extra_fresh :]
                    )
                ):
                    freshness_catchup_shadow = 1
                    if freshness_catchup_mode == "active":
                        freshness_catchup_applied = 1
                        extra_fresh += 1
                take_fresh = floor_fresh + extra_fresh
                lane_stats["freshness_floor_applied"] = floor_fresh
                lane_stats["freshness"]["catchup_mode"] = freshness_catchup_mode
                lane_stats["freshness"]["catchup_shadow_would_add"] = freshness_catchup_shadow
                lane_stats["freshness"]["catchup_applied"] = freshness_catchup_applied

                # 受保护或已入队的作品不会出现在本轮可运行集合中。
                for candidates in (eligible_airing, eligible_recheck):
                    candidates.sort(key=lambda x: self._unassigned_rounds.get(x[:2], 0) < 2)
                recheck_chosen = eligible_recheck[:take_recheck]
                recheck_high: list[tuple[str, int, dict[str, Any]]] = []
                recheck_bulk: list[tuple[str, int, dict[str, Any]]] = []
                # 原方案 P0-3：积压期按等待年龄提权但限制单轮提权份额（≤ 50%），避免复核把高优池全部占满
                max_promote_high = max(1, (len(recheck_chosen) + 1) // 2)
                promoted_high_cnt = 0
                for mt, tid, sc, wait_s, _bound_first, _cur_wait_s in recheck_chosen:
                    if not backlog_elevated:
                        recheck_high.append((mt, tid, sc))
                    elif wait_s >= promote_overdue_sec and promoted_high_cnt < max_promote_high:
                        recheck_high.append((mt, tid, sc))
                        promoted_high_cnt += 1
                    else:
                        recheck_bulk.append((mt, tid, sc))

                fresh_chosen: list[tuple[str, int, dict[str, Any]]] = []
                fresh_chosen_keys: set[tuple[str, int]] = set()
                for idx_f, (mt_f, tid_f, sc_f, _fw_s, _fanon, _fdue) in enumerate(eligible_fresh[:take_fresh]):
                    if idx_f < floor_fresh:
                        sc_f = {**sc_f, "freshness_floor": True, "verify_changed_only": True}
                    fresh_chosen.append((mt_f, tid_f, sc_f))
                    fresh_chosen_keys.add((mt_f, tid_f))
                    self._freshness_wait_tracker.pop((mt_f, tid_f), None)

                # 更新保鲜未选目标独立等待统计（区分冷却保护等待与真实可执行等待）
                cycle_step_s = max(60, int(round(self._patrol_interval_seconds or 300.0)))
                withdraw_reason = str(lane_stats.get("freshness_floor_withdrawn_reason") or "")
                for mt_f, tid_f, _sc_f, fw_cur_s, f_anon, f_due in eligible_fresh[take_fresh:]:
                    fk = (mt_f, tid_f)
                    tr = self._freshness_wait_tracker.get(fk)
                    if tr is None or tr.get("due_at") != f_due:
                        tr = {
                            "work_key": f_anon,
                            "due_at": f_due,
                            "unselected_rounds": 0,
                            "protection_wait_seconds": 0,
                            "runnable_wait_seconds": 0,
                            "last_reason": "",
                        }
                        self._freshness_wait_tracker[fk] = tr
                    if aux_core_cooling:
                        tr["protection_wait_seconds"] = int(tr["protection_wait_seconds"]) + cycle_step_s
                        tr["last_reason"] = "core_source_cooling"
                    else:
                        tr["unselected_rounds"] = int(tr["unselected_rounds"]) + 1
                        tr["runnable_wait_seconds"] = min(
                            max(int(tr["runnable_wait_seconds"]) + cycle_step_s, cycle_step_s),
                            max(fw_cur_s, int(tr["runnable_wait_seconds"]) + cycle_step_s),
                        )
                        tr["last_reason"] = withdraw_reason or ("backlog_elevated" if backlog_elevated else "batch_cap")

                lane_stats["airing"]["dispatched"] = take_airing
                lane_stats["recheck"]["dispatched"] = len(recheck_chosen)
                lane_stats["freshness"]["dispatched"] = len(fresh_chosen)
                # v1.2.15 P0-D：派发后剩余未派可运行数必须从同一候选集扣除本轮已派发数，杜绝派发前候选与派发后 queued 重复相加越界！
                post_disp_runnable_unassigned = max(0, len(eligible_recheck) - len(recheck_chosen))
                lane_stats["recheck"]["runnable_unassigned_lower_bound"] = post_disp_runnable_unassigned
                lane_stats["recheck"]["runnable_unassigned"] = (
                    post_disp_runnable_unassigned if lane_stats["recheck"]["scan_exhaustive"] else None
                )
                if withdraw_reason and eligible_fresh[take_fresh:]:
                    self._freshness_floor_debt_count = min(
                        freshness_debt_cap,
                        self._freshness_floor_debt_count + min(len(eligible_fresh[take_fresh:]), cfg_floor_quota or 1),
                    )
                    self._freshness_floor_debt_expires_at = now + timedelta(minutes=30)
                elif take_fresh > 0 and self._freshness_floor_debt_count > 0:
                    self._freshness_floor_debt_count = max(0, self._freshness_floor_debt_count - take_fresh)
                    if self._freshness_floor_debt_count == 0:
                        self._freshness_floor_debt_expires_at = None
                lane_stats["freshness_floor_debt"] = self._freshness_floor_debt_count
                lane_stats["freshness"]["floor_debt_cap"] = freshness_debt_cap
                lane_stats["freshness"]["floor_debt_expires_at"] = (
                    self._freshness_floor_debt_expires_at.isoformat() if self._freshness_floor_debt_expires_at else None
                )
                fresh_tracked_vals = list(self._freshness_wait_tracker.values())
                lane_stats["freshness"]["waiting_two_rounds"] = sum(
                    1 for v in fresh_tracked_vals if int(v.get("unselected_rounds", 0)) >= 2
                )
                lane_stats["freshness"]["runnable_wait_max_seconds"] = max(
                    (int(v.get("runnable_wait_seconds", 0)) for v in fresh_tracked_vals), default=0
                )
                lane_stats["freshness"]["protection_wait_max_seconds"] = max(
                    (int(v.get("protection_wait_seconds", 0)) for v in fresh_tracked_vals), default=0
                )
                lane_stats["freshness"]["alert_over_30m_count"] = sum(
                    1 for v in fresh_tracked_vals if int(v.get("runnable_wait_seconds", 0)) >= 1800
                )
                lane_stats["freshness"]["audit_over_45m_count"] = sum(
                    1 for v in fresh_tracked_vals if int(v.get("runnable_wait_seconds", 0)) >= 2700
                )
                lane_stats["freshness"]["tracked_samples"] = sorted(
                    fresh_tracked_vals,
                    key=lambda v: (-int(v.get("runnable_wait_seconds", 0)), -int(v.get("protection_wait_seconds", 0))),
                )[:5]

                left = eligible_airing[take_airing:] + eligible_recheck[take_recheck:]
                self._unassigned_rounds = {
                    x[:2]: self._unassigned_rounds.get(x[:2], 0) + 1 for x in left
                }
                lane_stats["runnable_waiting_two_rounds"] = sum(n >= 2 for n in self._unassigned_rounds.values())
                for key, rounds in self._unassigned_rounds.items():
                    if key in tracked:
                        tracked[key].update(state="runnable_unassigned", waiting_rounds=rounds)
                high_selected = eligible_airing[:take_airing] + recheck_high
                bulk_selected = recheck_bulk + fresh_chosen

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
                if parked:
                    from sqlalchemy import update

                    for work, retry in parked:
                        result = await session.execute(update(Work).where(
                            Work.id == work.id, Work.next_check_at == work.next_check_at,
                            Work.updated_at == work.updated_at, ~active_item_exists,
                        ).values(first_due_at=func.coalesce(Work.first_due_at, Work.next_check_at),
                                 next_check_at=retry, updated_at=Work.updated_at)
                          .execution_options(synchronize_session=False))
                        if result.rowcount:
                            stats = lane_stats["airing"]
                            stats["parked"] = stats.get("parked", 0) + 1
                            sample = tracked.get((work.media_type, work.tmdb_id))
                            if sample is not None:
                                sample["rescheduled_at"] = retry.isoformat()
                if high_patrol or bulk_patrol or parked:
                    await session.commit()
                for key, sample in tracked.items():
                    item = (await session.execute(select(
                        IngestJobItem.status, IngestJobItem.job_id, IngestJobItem.next_retry_at,
                        IngestJobItem.lease_expires_at,
                    ).where(IngestJobItem.media_type == key[0], IngestJobItem.tmdb_id == key[1],
                            IngestJobItem.status.in_(("pending", "claimed")))
                      .order_by(IngestJobItem.id).limit(1))).first()
                    if item:
                        sample.update(state=item.status, job_id=item.job_id,
                                      retry_at=item.next_retry_at.isoformat() if item.next_retry_at else None,
                                      lease_until=item.lease_expires_at.isoformat() if item.lease_expires_at else None)
                    elif sample["state"] == "not_selected":
                        sample["state"] = "inflight" if task_queue.has_inflight(f"ingest_target:{key[0]}:{key[1]}") else "not_selected"

            patrol_select_ms = round((time.perf_counter() - t_patrol_sel0) * 1000.0, 1)
            self._last_skipped_cooling = skipped_cooling
            self._last_skipped_paused = skipped_paused
            if tmdb_budget_exhausted or all_sources_exhausted:
                self._unassigned_rounds.clear()
                for sample in tracked.values():
                    sample["state"] = "budget_exhausted"
            self._last_lane_stats = lane_stats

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
            reeval_min = max(5, min(360, int(emby_cfg.get("staged_reeval_interval_minutes", 30) or 30)))
            reeval_mode = str(emby_cfg.get("staged_reeval_mode") or "suggest_only").strip().lower()
            should_emby_staged_reeval = (
                include_emby
                and emby_ready
                and not should_emby
                and reeval_mode in ("suggest_only", "authorized_pilot")
                and (self._last_staged_reeval_at is None or (now - self._last_staged_reeval_at) >= timedelta(minutes=reeval_min))
            )

        for prefix in changed_cache_prefixes:
            await cache.delete_prefix(prefix)

        if patrol_wake_targets:
            await wake_local_worker_if_running(patrol_wake_targets)

        # 顺带回收租约超时的持久化明细；仅消费进程才唤醒本地队列（独立 scheduler 不塞本地内存队列）
        t_rec0 = time.perf_counter()
        recovery_res = await recover_pending_ingest_items(
            reclaim_other_owners=False,
            wake_queue=get_settings().effective_enable_workers and task_queue.is_running,
            check_legacy_jobs=False,
        )
        recovery_ms = round((time.perf_counter() - t_rec0) * 1000.0, 1)

        if should_trending:
            trending_res = await sync_trending_auto()
            self._last_trending_at = now

        # v1.2.12 H7 + v1.2.16 P1-4：海报磁盘全盘校准改为 24h 低频异步触发，冷启动有新鲜持久化快照时免 10 分钟全盘 stat
        poster_reconcile_ran_this_cycle = False
        reconcile_interval_h = max(6, int(sched_cfg.get("poster_reconcile_interval_hours", 24)))
        last_attempt = get_reconcile_status().get("last_attempt") or {}
        retry_partial = last_attempt.get("complete") is False
        if needs_periodic_reconcile(max_age_seconds=reconcile_interval_h * 3600) and (
            (retry_partial and now.timestamp() - last_attempt.get("at", 0) >= 1800)
            or self._last_poster_reconcile_at is None
            or (now - self._last_poster_reconcile_at) >= timedelta(hours=reconcile_interval_h)
        ):
            try:
                started_rec = await trigger_background_reconcile_async()
                if started_rec:
                    self._last_poster_reconcile_at = now
                    poster_reconcile_ran_this_cycle = True
            except Exception:
                pass

        t_diag0 = time.perf_counter()
        # v1.2.12 H1：默认初始化为 fail-closed 暂缓决策，确保诊断抛异常时绝不误放行新批次
        emby_gate_decision: dict[str, Any] = make_emby_gate_hold_decision(["本轮诊断评估异常，默认拒绝自动放行"])
        emby_auto_hold_reasons: list[str] = list(emby_gate_decision["reasons"])
        self._last_patrol_at = now.isoformat()
        logger.info(
            "Patrol cycle finished: dispatched=%d, skipped_cooling=%d, skipped_paused=%d, skipped_inflight=%d, airtime_refreshed=%d, airtime_changed=%d, oldest_overdue=%ds(%s), recheck_oldest=%ds",
            dispatched,
            skipped_cooling,
            skipped_paused,
            skipped_inflight,
            airtime_refreshed,
            airtime_changed,
            self._oldest_overdue_seconds,
            self._oldest_overdue_kind or "-",
            self._recheck_oldest_overdue_seconds,
        )
        try:
            async with get_session_factory()() as diag_session:
                tele = await build_aggregated_runtime_telemetry(
                    diag_session,
                    ALLOWED_SOURCES,
                    local_scheduler_status=self.status(),
                )
                self._patrol_audit = await collect_patrol_audit(diag_session, tele["adjudication_healing"], now)
                await diag_session.commit()
            self._recheck_trend = await asyncio.to_thread(
                patrol_trend, get_settings().logs_dir,
                datetime.fromisoformat(tele["snapshot_generated_at"]), tele["adjudication_healing"],
            )
            tele["scheduler"]["recheck_trend"] = self._recheck_trend

            # v1.2.14 P1-1：按角色实例基线计算四源操作差量；重启换实例或计数回退时重置基线并写 null，绝不制造负增量或假零增量
            rf_map = tele.get("roles_freshness") if isinstance(tele.get("roles_freshness"), dict) else {}
            inst_parts = [f"local:{get_process_instance_id('scheduler')}"]
            for rk_f in sorted(rf_map.keys()):
                rv_f = rf_map.get(rk_f)
                if isinstance(rv_f, dict) and rv_f.get("alive"):
                    inst_parts.append(f"{rv_f.get('role')}:{rv_f.get('instance_id')}")
            cur_instance_sig = "|".join(inst_parts)
            instance_changed = bool(self._prev_sampled_instance_sig and self._prev_sampled_instance_sig != cur_instance_sig)
            first_baseline = not bool(self._prev_op_counters)
            counter_regressed = False

            delta_keys = (
                "sent",
                "ok",
                "valid_ok",
                "http_404",
                "fail",
                "http_429",
                "http_403_418",
                "timeout",
                "semantic_fail",
                "token_wait_ms_sum",
                "latency_ms_sum",
            )
            op_deltas: dict[str, dict[str, dict[str, Any]]] | None = {}
            first_seen: dict[str, dict[str, int]] = {}
            new_prev_ops: dict[str, dict[str, dict[str, int]]] = {}
            for src_k, sh_v in (tele.get("sources_health") or {}).items():
                if not isinstance(sh_v, dict):
                    continue
                op_st = sh_v.get("operation_stats") or {}
                prev_src = self._prev_op_counters.get(src_k) or {}
                cur_src_snap: dict[str, dict[str, int]] = {}
                src_delta: dict[str, dict[str, Any]] = {}
                for op_k, stats_d in op_st.items():
                    if not isinstance(stats_d, dict):
                        continue
                    cur_vals = {mk: int(stats_d.get(mk) or 0) for mk in delta_keys}
                    cur_vals["completed"] = int(cur_vals["ok"] + cur_vals["fail"])
                    cur_src_snap[op_k] = cur_vals
                    prev_vals = prev_src.get(op_k)
                    if prev_vals is None or instance_changed:
                        first_seen.setdefault(src_k, {})[op_k] = cur_vals["sent"]
                    if prev_vals is not None and not instance_changed:
                        if any(cur_vals[mk] < int(prev_vals.get(mk, 0)) for mk in ("sent", "completed", "fail")):
                            counter_regressed = True
                        else:
                            d_row: dict[str, Any] = {
                                mk: cur_vals[mk] - int(prev_vals.get(mk, 0))
                                for mk in (*delta_keys, "completed")
                            }
                            comp_d = int(d_row["completed"])
                            d_row["short_window_fail_rate"] = round(d_row["fail"] / comp_d, 4) if comp_d > 0 else None
                            if any(int(d_row[mk]) != 0 for mk in delta_keys):
                                src_delta[op_k] = d_row
                new_prev_ops[src_k] = cur_src_snap
                if src_delta and op_deltas is not None:
                    op_deltas[src_k] = src_delta

            delta_reset_reason = ""
            if first_baseline:
                op_deltas = None
                delta_reset_reason = "initial_baseline"
            elif instance_changed or counter_regressed:
                op_deltas = None
                delta_reset_reason = "instance_changed" if instance_changed else "counter_regressed"

            if delta_reset_reason:
                first_seen = {k: {op: row["sent"] for op, row in ops.items()} for k, ops in new_prev_ops.items()}
            self._prev_sampled_instance_sig = cur_instance_sig
            self._prev_op_counters = new_prev_ops
            self._last_operation_deltas = op_deltas or {}

            approved_emby_cap = max(
                0,
                min(100, int(emby_cfg.get("approved_pilot_stage_cap", 20) if emby_cfg.get("approved_pilot_stage_cap") is not None else 20)),
            )
            gate_eval = evaluate_emby_expansion_gate(
                tele,
                self._recheck_trend,
                max_pilot_batch=approved_emby_cap,
            )
            # 上批放行后的健康证据只认不同的连续巡检，手工重复刷新不能凑够三轮。
            release_id = (self._patrol_audit.get("last_release") or {}).get("decision_id")
            if release_id != self._release_under_review:
                self._last_healthy_frame = None
                self._release_under_review = release_id
            if gate_eval.get("gate") == "pilot_ready":
                elapsed = (now - self._last_healthy_frame).total_seconds() if self._last_healthy_frame else None
                if elapsed is None or elapsed > 600 or elapsed < 0:
                    self._healthy_frames = 1
                    self._last_healthy_frame = now
                elif elapsed >= 240:
                    self._healthy_frames += 1
                    self._last_healthy_frame = now
                if self._patrol_audit.get("last_release") and self._healthy_frames < 3:
                    gate_eval = make_emby_gate_hold_decision([f"上批放行后连续健康巡检 {self._healthy_frames}/3"])
            else:
                self._healthy_frames = 0
                self._last_healthy_frame = None
            self._patrol_audit["healthy_frames"] = self._healthy_frames
            tele["scheduler"]["patrol_audit"] = self._patrol_audit
            self._last_emby_gate = gate_eval
            emby_gate_decision = gate_eval
            # v1.2.12 H1：确保顶层与嵌套快照携带完全一致的本轮决策（同一 decision_id），绝不带出上一帧旧值
            tele["emby_expansion_gate"] = gate_eval
            tele["scheduler"]["emby_expansion_gate"] = gate_eval
            if gate_eval.get("gate") != "pilot_ready":
                emby_auto_hold_reasons = list(gate_eval.get("reasons") or [f"门槛状态 {gate_eval.get('gate')} 不允许自动放行"])
            else:
                emby_auto_hold_reasons = []

            diag_ms = round((time.perf_counter() - t_diag0) * 1000.0, 1)
            poster_rec_st = get_reconcile_status()
            indep_poster_ms = poster_rec_st.get("last_reconcile_duration_ms")
            rec_ts_ep = poster_rec_st.get("last_reconciled_at")
            rec_checked_iso = (
                datetime.fromtimestamp(int(rec_ts_ep), tz=timezone.utc).isoformat()
                if rec_ts_ep is not None
                else None
            )
            proc_rss_mb: float | None = None
            try:
                if os.name == "posix":
                    with open("/proc/self/statm", "r", encoding="utf-8") as fm:
                        rss_pages = int(fm.read().split()[1])
                    proc_rss_mb = round(rss_pages * os.sysconf("SC_PAGE_SIZE") / (1024 * 1024), 1)
            except Exception:
                proc_rss_mb = None
            self._last_cycle_timings_ms = {
                "patrol_select_ms": patrol_select_ms,
                "recovery_ms": recovery_ms,
                "diag_ms": diag_ms,
                "last_cycle_total_ms": self._prev_cycle_total_ms,
                "last_cycle_emby_ms": self._last_cycle_timings_ms.get("emby_ms"),
                "emby_pagination_ms": (self._last_emby_receipt.get("pagination_metrics") or {}).get("pagination_ms")
                if isinstance(self._last_emby_receipt, dict)
                else None,
                "process_rss_mb": proc_rss_mb,
                "poster_reconcile_status": poster_rec_st,
                "independent_poster_reconcile_ms": indep_poster_ms,
                "poster_reconcile_ms": indep_poster_ms,
                "last_poster_reconcile_ms": indep_poster_ms,
                "poster_reconcile_checked_at": rec_checked_iso,
                "poster_reconcile_ran_this_cycle": poster_reconcile_ran_this_cycle,
            }
            ident = get_settings().effective_build_identity()
            inst_id = get_process_instance_id("scheduler")
            write_weekly_diagnostic_summary(
                {
                    "process_identity": {
                        "app_version": APP_VERSION,
                        "build_commit": ident["build_commit"],
                        "instance_id": inst_id,
                        "sampled_instance_sig": cur_instance_sig,
                        "started_at": self._started_at,
                    },
                    "last_patrol_result": {
                        "dispatched": dispatched,
                        "skipped_cooling": skipped_cooling,
                        "skipped_paused": skipped_paused,
                        "skipped_inflight": skipped_inflight,
                        "airtime_refreshed": airtime_refreshed,
                        "airtime_changed": airtime_changed,
                        "oldest_overdue_seconds": self._oldest_overdue_seconds,
                        "oldest_overdue_kind": self._oldest_overdue_kind,
                        "recheck_oldest_overdue_seconds": self._recheck_oldest_overdue_seconds,
                        "budget_exhausted_sources": list(exhausted_sources),
                        "patrol_lane_stats": self._last_lane_stats,
                        "timings_ms": self._last_cycle_timings_ms,
                        "cooldown_sync": self._last_cooldown_sync_diag,
                    },
                    "patrol_audit": self._patrol_audit,
                    "operation_first_seen_sent": first_seen,
                    "operation_deltas": op_deltas,
                    "neodb_reduction": tele.get("neodb_reduction") or {},
                    "operation_deltas_reset_reason": delta_reset_reason or None,
                    "emby_expansion_gate": gate_eval,
                    "last_emby_receipt": dict(self._last_emby_receipt),
                    "last_staged_reeval_receipt": dict(self._last_staged_reeval_receipt),
                    "douban_reduction": tele.get("douban_reduction") or {},
                    "mediaflow_mapping": tele.get("mediaflow_mapping") or {},
                    "adjudication_healing": tele["adjudication_healing"],
                    "queue": tele["queue"],
                    "sources_health": tele["sources_health"],
                    "scheduler": tele["scheduler"],
                },
                instance_id=inst_id,
            )
        except Exception as diag_exc:
            self._last_healthy_frame = None
            self._healthy_frames = 0
            self._patrol_audit = {}
            emby_gate_decision = make_emby_gate_hold_decision([f"诊断评估异常，默认拒绝自动放行: {str(diag_exc)[:120]}"])
            emby_auto_hold_reasons = list(emby_gate_decision["reasons"])
            self._last_emby_gate = emby_gate_decision
            logger.warning("Failed to refresh weekly diagnostic summary: %s", diag_exc)

        return {
            "dispatched": dispatched,
            "skipped_cooling": skipped_cooling,
            "skipped_paused": skipped_paused,
            "skipped_inflight": skipped_inflight,
            "airtime_refreshed": airtime_refreshed,
            "airtime_changed": airtime_changed,
            "usage_flushed": usage_flushed,
            "meilisearch_sync": meili_res,
            "oldest_overdue_seconds": self._oldest_overdue_seconds,
            "oldest_overdue_kind": self._oldest_overdue_kind,
            "recheck_oldest_overdue_seconds": self._recheck_oldest_overdue_seconds,
            "budget_exhausted_sources": list(exhausted_sources),
            "recovered_ingest": recovery_res,
            "trending": trending_res,
            "emby_sync": emby_res,
            "_run_emby_sync": should_emby,
            "_run_emby_staged_reeval": should_emby_staged_reeval,
            "_emby_gate_decision": emby_gate_decision,
            "_emby_auto_hold_reasons": emby_auto_hold_reasons,
        }

    def status(self) -> dict[str, Any]:
        all_health = rate_circuit_manager.snapshot_status()
        filtered_health = {k: all_health[k] for k in ALLOWED_SOURCES if k in all_health}
        applied_rev, sync_err = rate_circuit_manager.get_applied_sources_revision()
        ident = get_settings().effective_build_identity()
        return {
            "running": self._running,
            "app_version": APP_VERSION,
            "build_commit": ident["build_commit"],
            "instance_id": get_process_instance_id("scheduler"),
            "started_at": self._started_at,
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
            "oldest_overdue_kind": self._oldest_overdue_kind,
            "recheck_oldest_overdue_seconds": self._recheck_oldest_overdue_seconds,
            "patrol_lane_stats": dict(self._last_lane_stats),
            "patrol_audit": self._patrol_audit,
            "cycle_timings_ms": dict(self._last_cycle_timings_ms),
            "emby_expansion_gate": dict(self._last_emby_gate),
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

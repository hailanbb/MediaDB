from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import inspect
import logging
import os
import random
import time
from typing import Any
import uuid
import weakref

import httpx
from sqlalchemy import and_, case, delete, exists, func, or_, select, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.config import get_settings
from app.core.log_archiver import redact_sensitive_text
from app.core.queue import QueuedTask, TaskPriority, task_queue
from app.db.init_db import get_setting_value, set_setting_value
from app.db.models import IngestJob, IngestJobItem, Work, utcnow
from app.db.session import get_session_factory
from app.services import ingest as ingest_mod
from app.sources.base import CircuitOpenError, SourceFetchError

PROCESS_LEASE_OWNER = f"worker-{os.getpid()}-{uuid.uuid4().hex[:8]}"
DEFAULT_LEASE_SECONDS = 300
DEFAULT_MAX_ATTEMPTS = 3
logger = logging.getLogger("mediadb.ingest_jobs")

PRIORITY_STR_TO_ENUM: dict[str, TaskPriority] = {
    "fast": TaskPriority.REALTIME_FAST,
    "high": TaskPriority.AIRING_HIGH,
    "bulk": TaskPriority.BULK_IMPORT,
}


class LeaseLostError(RuntimeError):
    """当前 worker 持有的任务租约已失效、过期或被其他 worker 重领，禁止写入业务数据或结算"""


# 按事件循环隔离的 SQLite 单进程高并发结算保护锁（避免跨 event loop 绑定冲突，配合数据库条件更新杜绝丢计数）
_LOOP_WRITE_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()


def _get_sqlite_write_lock() -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = _LOOP_WRITE_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _LOOP_WRITE_LOCKS[loop] = lock
    return lock


def _is_sqlite_locked_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return "database is locked" in msg or "database table is locked" in msg or "busy" in msg


async def _run_db_write_with_retry(fn: Any, *args: Any, max_retries: int = 10, **kwargs: Any) -> Any:
    lock = _get_sqlite_write_lock()
    for attempt in range(max_retries):
        try:
            async with lock:
                return await fn(*args, **kwargs)
        except OperationalError as exc:
            if _is_sqlite_locked_error(exc) and attempt + 1 < max_retries:
                await asyncio.sleep(0.02 * (attempt + 1) + random.uniform(0.0, 0.03))
                continue
            raise


def classify_ingest_error_detail(exc: Exception) -> dict[str, Any]:
    """结构化错误归类：返回 category / retryable / source / operation / http_status，杜绝按“不存在”字面误判为 404"""
    if isinstance(exc, CircuitOpenError):
        return {
            "category": "rate_limited",
            "retryable": True,
            "source": exc.source,
            "operation": "",
            "http_status": None,
        }
    if isinstance(exc, SourceFetchError):
        status_code = exc.status_code
        op = getattr(exc, "operation", "") or ""
        if status_code == 404:
            return {
                "category": "not_found",
                "retryable": False,
                "source": exc.source,
                "operation": op,
                "http_status": 404,
            }
        if status_code == 429 or exc.is_blocked:
            return {
                "category": "rate_limited",
                "retryable": True,
                "source": exc.source,
                "operation": op,
                "http_status": status_code,
            }
        if status_code in (401, 403):
            return {
                "category": "auth_error",
                "retryable": False,
                "source": exc.source,
                "operation": op,
                "http_status": status_code,
            }
        if status_code is not None and status_code >= 500:
            return {
                "category": "upstream_5xx",
                "retryable": True,
                "source": exc.source,
                "operation": op,
                "http_status": status_code,
            }
        retryable = True if getattr(exc, "retryable", None) is None else bool(exc.retryable)
        return {
            "category": "network" if retryable else "upstream_4xx",
            "retryable": retryable,
            "source": exc.source,
            "operation": op,
            "http_status": status_code,
        }
    if isinstance(exc, (httpx.HTTPError, TimeoutError, asyncio.TimeoutError)):
        return {
            "category": "network",
            "retryable": True,
            "source": "",
            "operation": "",
            "http_status": None,
        }
    msg = str(exc).lower()
    if "429" in msg or "熔断" in msg or "冷却" in msg:
        return {
            "category": "rate_limited",
            "retryable": True,
            "source": "",
            "operation": "",
            "http_status": 429 if "429" in msg else None,
        }
    if "timeout" in msg:
        return {
            "category": "network",
            "retryable": True,
            "source": "",
            "operation": "",
            "http_status": None,
        }
    return {
        "category": "internal",
        "retryable": False,
        "source": "",
        "operation": "",
        "http_status": None,
    }


def classify_ingest_error(exc: Exception) -> tuple[str, bool]:
    """返回 (error_category, is_retryable)"""
    d = classify_ingest_error_detail(exc)
    return str(d["category"]), bool(d["retryable"])


def _normalize_priority(priority: str) -> tuple[str, TaskPriority]:
    p_str = priority if priority in PRIORITY_STR_TO_ENUM else "bulk"
    return p_str, PRIORITY_STR_TO_ENUM[p_str]


def _can_wake_local_worker() -> bool:
    """仅当当前进程承担 worker 消费角色且本地队列处于运行态时，才允许向内存队列推入唤醒事件"""
    settings = get_settings()
    return bool(settings.effective_enable_workers and task_queue.is_running)


async def wake_local_worker_if_running(
    targets: list[tuple[str, int, TaskPriority]],
    *,
    max_wake: int = 64,
) -> int:
    """
    仅消费进程在有界容量内公平唤醒本地内存队列：
    - API / scheduler / candidate 进程绝不往本地内存队列堆任务，杜绝内存无界增长与假派发；
    - 先按 (media_type, tmdb_id) 合并取最高优先级并跳过已在本地队列中的键（不耗有效预算 B），
      再按双池公平配额（满额预留约 1/4 给 bulk、余量互借）入队。
    """
    if not targets or not _can_wake_local_worker():
        return 0
    _ensure_recovery_epoch()
    budget = min(64, max(0, int(max_wake)), task_queue.available_capacity())
    if budget <= 0:
        return 0
    inflight = task_queue.snapshot_inflight_keys()
    merged: dict[tuple[str, int], TaskPriority] = {}
    order: list[tuple[str, int]] = []
    for mt, tid, prio_enum in targets:
        k = (str(mt), int(tid))
        if f"ingest_target:{k[0]}:{k[1]}" in inflight:
            continue
        if k not in merged:
            merged[k] = prio_enum
            order.append(k)
        elif prio_enum < merged[k]:
            merged[k] = prio_enum

    fast_cands = [(mt, tid, merged[(mt, tid)]) for (mt, tid) in order if merged[(mt, tid)] <= TaskPriority.AIRING_HIGH]
    bulk_cands = [(mt, tid, merged[(mt, tid)]) for (mt, tid) in order if merged[(mt, tid)] > TaskPriority.AIRING_HIGH]
    take_f, take_b = _compute_fair_pool_quotas(budget, len(fast_cands), len(bulk_cands))
    chosen = fast_cands[:take_f] + bulk_cands[:take_b]

    woken = 0
    for mt, tid, prio_enum in chosen:
        if woken >= budget:
            break
        ok = await task_queue.enqueue(
            "ingest_target",
            {"media_type": mt, "tmdb_id": int(tid)},
            priority=prio_enum,
            dedup_key=f"ingest_target:{mt}:{int(tid)}",
            require_running=True,
        )
        if ok:
            woken += 1
    return woken


async def _acquire_target_xact_lock(session: AsyncSession, media_type: str, tmdb_id: int) -> None:
    """PostgreSQL 事务级目标互斥锁，杜绝跨容器同时抢领同一目标；SQLite 由首条写语句拿写锁串行化"""
    if not get_settings().is_sqlite:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
            {"lock_key": f"mediadb:ingest:{media_type}:{int(tmdb_id)}"},
        )


def _extract_scope_target_entries(scope: dict[str, Any]) -> tuple[bool, list[tuple[str, str, int, tuple[str, ...], bool]]]:
    """
    解析 targets 元组列表（v1.2.14 P0-1）：
    - 严禁把布尔值、非法字符串或 < -1 的季号静默扩成 -1 通配；发现非法项标记 has_invalid=True；
    - 保留可选字段列表 fields 与 partial_fields，确保仅验证部分字段（如角色超时仅取人物）绝不误覆盖整项子资源。
    """
    if "targets" not in scope:
        return False, []
    raw_targets = scope.get("targets")
    if not isinstance(raw_targets, list):
        return True, []
    has_invalid = False
    by_key: dict[tuple[str, str, int], tuple[set[str], bool]] = {}
    for item in raw_targets:
        if not isinstance(item, dict):
            has_invalid = True
            continue
        src = str(item.get("source") or "").strip().lower()
        if not src:
            has_invalid = True
            continue
        rk = str(item.get("resource_kind") or "").strip().lower()
        if not rk:
            has_invalid = True
            continue
        if "season_number" in item:
            sn_raw = item.get("season_number")
            if isinstance(sn_raw, bool) or not isinstance(sn_raw, int) or int(sn_raw) < -1:
                has_invalid = True
                continue
            sn = int(sn_raw)
        else:
            sn = -1
        raw_fields = item.get("fields")
        fields_set: set[str] = set()
        if raw_fields is not None:
            if not isinstance(raw_fields, (list, tuple, set)):
                has_invalid = True
                continue
            fields_set = {str(f).strip().lower() for f in raw_fields if str(f).strip()}
        is_partial = bool(item.get("partial_fields", False))
        k = (src, rk, sn)
        if k not in by_key:
            by_key[k] = (set(fields_set), is_partial)
        else:
            prev_f, prev_p = by_key[k]
            if not prev_f and not prev_p:
                pass
            elif not fields_set and not is_partial:
                by_key[k] = (set(), False)
            else:
                by_key[k] = (prev_f | fields_set, prev_p and is_partial)
    out = [
        (src, rk, sn, tuple(sorted(fset)), is_p)
        for (src, rk, sn), (fset, is_p) in sorted(by_key.items())
    ]
    return has_invalid, out


def _extract_scope_targets(scope: dict[str, Any]) -> list[tuple[str, str, int]]:
    _inv, entries = _extract_scope_target_entries(scope)
    return [(src, rk, sn) for src, rk, sn, _f, _p in entries]


def _target_entry_covers(
    exec_t: tuple[str, str, int, tuple[str, ...], bool],
    cand_t: tuple[str, str, int, tuple[str, ...], bool],
) -> bool:
    """
    严格元组覆盖判定（v1.2.14 P0-1）：
    - -1 仅代表作品级，S00(0)、S01(1)、S02(2) 各自独立，绝不用 -1 通配单季；
    - work_meta 仅覆盖 work_meta，绝不跨种类覆盖 subresources / season / mapping / episode_dispute；
    - full_source 仅在整源全部必需项均逐项有真实验证证据时显式产出；
    - 子资源部分字段验证（partial_fields=True 或指定有限 fields）不能覆盖完整子资源或未验证字段。
    """
    e_src, e_rk, e_sn, e_fields, e_partial = exec_t
    c_src, c_rk, c_sn, c_fields, _c_partial = cand_t
    if e_src != c_src:
        return False
    if e_rk == "full_source" and e_sn == -1 and not e_partial:
        return True
    if e_sn != c_sn:
        return False
    if e_rk != c_rk:
        return False
    if e_partial or e_fields:
        if not c_fields:
            return False
        if not set(c_fields).issubset(set(e_fields)):
            return False
    return True


def _target_tuple_covers(exec_t: tuple[str, str, int], cand_t: tuple[str, str, int]) -> bool:
    return _target_entry_covers((*exec_t, (), False), (*cand_t, (), False))


def normalize_target_scope(scope: dict[str, Any] | None) -> dict[str, Any]:
    """规范化持久化任务范围：支持 (source, resource_kind, season_number, fields) 精准组合与轻量保鲜标记保真"""
    if not isinstance(scope, dict) or not scope:
        return {"mode": "full"}
    mode = str(scope.get("mode") or "full").strip().lower()
    if mode != "targeted":
        out: dict[str, Any] = {"mode": "full"}
        if scope.get("trigger"):
            out["trigger"] = str(scope["trigger"])[:32]
        if scope.get("plan_origin"):
            out["plan_origin"] = str(scope["plan_origin"])[:24]
        if scope.get("policy_version"):
            out["policy_version"] = str(scope["policy_version"])[:16]
        if scope.get("source_origin"):
            out["source_origin"] = str(scope["source_origin"])[:32]
        if "sampled_in" in scope and isinstance(scope.get("sampled_in"), bool):
            out["sampled_in"] = bool(scope["sampled_in"])
        # v1.2.14 P0-4：保留轻量保鲜保底标记，防止单条规范化即丢失
        if scope.get("freshness_floor") is True:
            out["freshness_floor"] = True
        if scope.get("verify_changed_only") is True:
            out["verify_changed_only"] = True
        return out
    _inv_t, target_entries = _extract_scope_target_entries(scope)
    sources = sorted(
        {str(s).strip().lower() for s in (scope.get("sources") or []) if isinstance(s, str) and str(s).strip()}
        | {t[0] for t in target_entries}
    )
    if not sources:
        return {"mode": "full"}
    seasons = sorted(
        {int(sn) for sn in (scope.get("seasons") or []) if isinstance(sn, int) and not isinstance(sn, bool) and int(sn) >= 0}
        | {t[2] for t in target_entries if t[2] >= 0}
    )
    rkinds = sorted(
        {str(r).strip().lower() for r in (scope.get("resource_kinds") or []) if isinstance(r, str) and str(r).strip()}
        | {t[1] for t in target_entries if t[1]}
    )
    out_t: dict[str, Any] = {
        "mode": "targeted",
        "sources": sources,
        "seasons": seasons,
        "resource_kinds": rkinds,
    }
    if target_entries:
        serial_targets: list[dict[str, Any]] = []
        for s, rk, sn, flds, is_p in target_entries:
            td: dict[str, Any] = {"source": s, "resource_kind": rk, "season_number": sn}
            if flds:
                td["fields"] = list(flds)
            if is_p:
                td["partial_fields"] = True
            serial_targets.append(td)
        out_t["targets"] = serial_targets
    if scope.get("trigger"):
        out_t["trigger"] = str(scope["trigger"])[:32]
    if scope.get("plan_origin"):
        out_t["plan_origin"] = str(scope["plan_origin"])[:24]
    if scope.get("policy_version"):
        out_t["policy_version"] = str(scope["policy_version"])[:16]
    if scope.get("source_origin"):
        out_t["source_origin"] = str(scope["source_origin"])[:32]
    if "sampled_in" in scope and isinstance(scope.get("sampled_in"), bool):
        out_t["sampled_in"] = bool(scope["sampled_in"])
    if scope.get("freshness_floor") is True:
        out_t["freshness_floor"] = True
    if scope.get("verify_changed_only") is True:
        out_t["verify_changed_only"] = True
    return out_t


def _has_malformed_scope_fields(raw_scope: dict[str, Any] | None) -> bool:
    if not isinstance(raw_scope, dict):
        return False
    if "seasons" in raw_scope and raw_scope["seasons"] is not None:
        if not isinstance(raw_scope["seasons"], list):
            return True
        for sn in raw_scope["seasons"]:
            if isinstance(sn, bool) or not isinstance(sn, int) or int(sn) < 0:
                return True
    if "seasons_by_source" in raw_scope and raw_scope["seasons_by_source"] is not None:
        sbs = raw_scope["seasons_by_source"]
        if not isinstance(sbs, dict):
            return True
        for src_k, s_list in sbs.items():
            if not isinstance(src_k, str) or not src_k.strip() or not isinstance(s_list, list):
                return True
            for sn in s_list:
                if isinstance(sn, bool) or not isinstance(sn, int) or int(sn) < -1:
                    return True
    if "sources" in raw_scope and raw_scope["sources"] is not None:
        if not isinstance(raw_scope["sources"], list):
            return True
        for s in raw_scope["sources"]:
            if not isinstance(s, str) or not s.strip():
                return True
    inv_t, _ = _extract_scope_target_entries(raw_scope)
    return inv_t


def scope_covers(executed_scope: dict[str, Any] | None, candidate_scope: dict[str, Any] | None) -> bool:
    """
    判定已验证范围 executed_scope 是否完全覆盖候选范围 candidate_scope（v1.2.12 H6 + v1.2.14 P0-1/P0-4）：
    - 作品级 (-1)、S00、S01、S02 严格独立，work_meta 绝不覆盖 subresources/S2；
    - 布尔或非法季号、非法 targets 字段一律拒绝覆盖，绝不扩成通配；
    - 轻量保鲜 verify_changed_only 绝不覆盖常规全量或强刷候选。
    """
    if not isinstance(executed_scope, dict) or not executed_scope:
        return False
    if _has_malformed_scope_fields(executed_scope) or _has_malformed_scope_fields(candidate_scope):
        return False
    exec_mode_raw = str(executed_scope.get("mode") or "full").strip().lower()
    if exec_mode_raw not in ("full", "targeted"):
        return False
    if exec_mode_raw == "targeted":
        if not executed_scope.get("sources") and not executed_scope.get("targets"):
            return False
    if isinstance(candidate_scope, dict) and candidate_scope:
        cand_mode_raw = str(candidate_scope.get("mode") or "full").strip().lower()
        if cand_mode_raw not in ("full", "targeted"):
            return False
    exec_s = normalize_target_scope(executed_scope)
    cand_s = normalize_target_scope(candidate_scope)
    if exec_s.get("verify_changed_only") is True and cand_s.get("verify_changed_only") is not True:
        return False
    if exec_s["mode"] == "full":
        return True
    if cand_s["mode"] == "full":
        return False
    _, exec_entries = _extract_scope_target_entries(exec_s)
    _, cand_entries = _extract_scope_target_entries(cand_s)
    if exec_entries and cand_entries:
        return all(any(_target_entry_covers(et, ct) for et in exec_entries) for ct in cand_entries)
    if exec_entries and not cand_entries:
        cand_srcs = set(cand_s.get("sources") or [])
        cand_seasons = set(cand_s.get("seasons") or [])
        cand_rk = set(cand_s.get("resource_kinds") or [])
        if not cand_srcs:
            return False
        if not cand_rk and not cand_seasons:
            # 候选要求该源全部范围：仅 full_source 元组可覆盖，单条 work_meta/-1 不得覆盖整源
            return all(
                any(_target_entry_covers(et, (cs, "full_source", -1, (), False)) for et in exec_entries)
                for cs in cand_srcs
            )
        if not cand_rk:
            return all(
                any(_target_entry_covers(et, (cs, "full_source", -1, (), False)) for et in exec_entries)
                for cs in cand_srcs
            )
        sn_list = sorted(cand_seasons) if cand_seasons else ([-1] if cand_rk.issubset({"work_meta", "mapping", "accepted_pending"}) else [])
        if not sn_list:
            return all(
                any(_target_entry_covers(et, (cs, "full_source", -1, (), False)) for et in exec_entries)
                for cs in cand_srcs
            )
        for cs in cand_srcs:
            for crk in sorted(cand_rk):
                for csn in sn_list:
                    if not any(_target_entry_covers(et, (cs, crk, csn, (), False)) for et in exec_entries):
                        return False
        return True
    if not exec_entries and cand_entries:
        exec_srcs = set(exec_s.get("sources") or [])
        exec_seasons = set(exec_s.get("seasons") or [])
        exec_rk = set(exec_s.get("resource_kinds") or [])
        for c_src, c_rk, c_sn, _cf, _cp in cand_entries:
            if c_src not in exec_srcs:
                return False
            if exec_rk and c_rk not in exec_rk:
                return False
            if exec_seasons and (c_sn < 0 or c_sn not in exec_seasons):
                return False
        return True

    exec_srcs = set(exec_s.get("sources") or [])
    cand_srcs = set(cand_s.get("sources") or [])
    if not cand_srcs.issubset(exec_srcs):
        return False
    exec_seasons = set(exec_s.get("seasons") or [])
    cand_seasons = set(cand_s.get("seasons") or [])
    if exec_seasons:
        if not cand_seasons or not cand_seasons.issubset(exec_seasons):
            return False
    exec_rk = set(exec_s.get("resource_kinds") or [])
    cand_rk = set(cand_s.get("resource_kinds") or [])
    if exec_rk and cand_rk and not cand_rk.issubset(exec_rk):
        return False
    if exec_rk and not cand_rk:
        return False
    return True


def _merge_patrol_trigger(normed_scopes: list[dict[str, Any]]) -> str | None:
    """仅当合并集内全部条目均来自后台巡检时保留 patrol_* 触发源；一旦混入用户导入或手动刷新则清空，确保绝不跳过外部源"""
    triggers = [str(s.get("trigger") or "").strip().lower() for s in normed_scopes]
    if not triggers or any(not t.startswith("patrol_") for t in triggers):
        return None
    for pref in ("patrol_airing", "patrol_recheck", "patrol_freshness"):
        if pref in triggers:
            return pref
    return triggers[0]


def _merge_plan_origin(normed_scopes: list[dict[str, Any]], merged_trigger: str | None) -> str | None:
    """合并任务来源意图：一旦混入任何用户显式/导入/非巡检任务，绝不保留 auto_patrol"""
    origins = [str(s.get("plan_origin") or "").strip().lower() for s in normed_scopes]
    if any(o == "force_full" for o in origins):
        return "force_full"
    if not merged_trigger:
        if any(o == "user_explicit" for o in origins) or any(o == "" for o in origins):
            return "user_explicit" if any(o == "user_explicit" for o in origins) else None
    if merged_trigger and all((o in ("", "auto_patrol")) for o in origins):
        return "auto_patrol" if any(o == "auto_patrol" for o in origins) else None
    return "user_explicit"


def merge_claimed_scopes(scopes: list[dict[str, Any] | None]) -> dict[str, Any]:
    """合并同一目标被同时领取的多条明细范围（P0-2 + v1.2.14 P0-4：仅全集均为相容自动保鲜保底时才保留轻量标记）"""
    if not scopes:
        return {"mode": "full"}
    normed = [normalize_target_scope(s) for s in scopes]
    trig = _merge_patrol_trigger(normed)
    merged_origin = _merge_plan_origin(normed, trig)
    all_compatible_freshness_floor = (
        trig == "patrol_freshness"
        and merged_origin == "auto_patrol"
        and all(s.get("verify_changed_only") is True for s in normed)
    )
    all_floor_flag = all_compatible_freshness_floor and all(s.get("freshness_floor") is True for s in normed)
    if any(s["mode"] == "full" for s in normed):
        out_full: dict[str, Any] = {"mode": "full"}
        if trig:
            out_full["trigger"] = trig
        if merged_origin:
            out_full["plan_origin"] = merged_origin
        if all_floor_flag:
            out_full["freshness_floor"] = True
        if all_compatible_freshness_floor:
            out_full["verify_changed_only"] = True
        return out_full

    all_have_targets = all(bool(_extract_scope_targets(s)) for s in normed)
    if all_have_targets:
        merged_targets: set[tuple[str, str, int]] = set()
        for s in normed:
            merged_targets.update(_extract_scope_targets(s))
        sorted_t = sorted(merged_targets)
        merged_payload: dict[str, Any] = {
            "mode": "targeted",
            "targets": [
                {"source": src, "resource_kind": rk, "season_number": sn}
                for src, rk, sn in sorted_t
            ],
        }
        if trig:
            merged_payload["trigger"] = trig
        if merged_origin:
            merged_payload["plan_origin"] = merged_origin
        return normalize_target_scope(merged_payload)

    sources: set[str] = set()
    seasons: set[int] = set()
    any_all_seasons = False
    rkinds: set[str] = set()
    any_all_rkinds = False
    for s in normed:
        sources.update(s.get("sources") or [])
        s_seasons = s.get("seasons") or []
        if not s_seasons:
            any_all_seasons = True
        else:
            seasons.update(s_seasons)
        s_rk = s.get("resource_kinds") or []
        if not s_rk:
            any_all_rkinds = True
        else:
            rkinds.update(s_rk)
    out_targeted: dict[str, Any] = {
        "mode": "targeted",
        "sources": sorted(sources),
        "seasons": [] if any_all_seasons else sorted(seasons),
        "resource_kinds": [] if any_all_rkinds else sorted(rkinds),
    }
    if trig:
        out_targeted["trigger"] = trig
    if merged_origin:
        out_targeted["plan_origin"] = merged_origin
    return out_targeted


async def enqueue_system_enrich_in_tx(
    session: AsyncSession,
    *,
    items: list[tuple[str, int]],
    source_origin: str,
    priority: str = "fast",
    job_name: str | None = None,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    item_scopes: dict[tuple[str, int], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """
    在调用方当前数据库事务内持久化系统自动补齐任务（实时骨架 / 追更巡检 / 热门榜单 / 孤儿对账共用）：
    - 不自行 commit，便于与骨架 Work、WorkChangeLog 在同一事务原子落盘；
    - 与用户批量导入通过 job_kind='system_enrich' 清晰隔离；
    - 按 (media_type, tmdb_id) 去重：若 DB 已有活跃 pending/claimed 项，不重复建行，仅按需提权 pending 项。
    """
    prio_str, prio_enum = _normalize_priority(priority)
    seen: set[tuple[str, int]] = set()
    unique_items: list[tuple[str, int]] = []
    for mt, tid in items:
        if mt not in ("tv", "movie") or not isinstance(tid, int) or isinstance(tid, bool) or tid <= 0:
            continue
        key = (mt, int(tid))
        if key not in seen:
            seen.add(key)
            unique_items.append(key)

    if not unique_items:
        return {
            "job_id": None,
            "persisted_count": 0,
            "deduplicated_count": 0,
            "accepted_count": 0,
            "targets": [],
            "priority_enum": prio_enum,
        }

    now = utcnow()
    tids = sorted({tid for _, tid in unique_items})
    active_rows = list(
        (
            await session.scalars(
                select(IngestJobItem).where(
                    IngestJobItem.tmdb_id.in_(tids),
                    IngestJobItem.status.in_(("pending", "claimed")),
                )
            )
        ).all()
    )
    active_by_target: dict[tuple[str, int], list[IngestJobItem]] = {}
    for row in active_rows:
        tkey = (str(row.media_type), int(row.tmdb_id))
        if tkey in seen:
            active_by_target.setdefault(tkey, []).append(row)

    to_insert: list[tuple[str, int]] = []
    dedup_count = 0
    scope_map = item_scopes or {}
    for tkey in unique_items:
        req_scope = normalize_target_scope(scope_map.get(tkey))
        existing_list = active_by_target.get(tkey)
        if existing_list:
            covered_by_existing = False
            pending_ex = [ex for ex in existing_list if ex.status == "pending"]
            for ex in existing_list:
                if scope_covers(ex.target_scope, req_scope):
                    covered_by_existing = True
                    break
            if covered_by_existing:
                dedup_count += 1
                for ex in pending_ex:
                    if int(ex.priority) > int(prio_enum):
                        ex.priority = int(prio_enum)
                        ex.updated_at = now
                    if prio_enum == TaskPriority.REALTIME_FAST and ex.next_retry_at is not None:
                        ex.next_retry_at = None
                        ex.updated_at = now
                continue
            if pending_ex:
                dedup_count += 1
                merged_sc = merge_claimed_scopes([pending_ex[0].target_scope, req_scope])
                pending_ex[0].target_scope = merged_sc
                if int(pending_ex[0].priority) > int(prio_enum):
                    pending_ex[0].priority = int(prio_enum)
                pending_ex[0].updated_at = now
                continue
        to_insert.append(tkey)

    job_id: int | None = None
    if to_insert:
        types_set = {mt for mt, _ in to_insert}
        job_mt = "mixed" if len(types_set) > 1 else next(iter(types_set))
        origin_clean = (source_origin or "system_enrich")[:32]
        job = IngestJob(
            job_name=(job_name or f"系统补齐[{origin_clean}] ({len(to_insert)}部)")[:128],
            job_kind="system_enrich",
            media_type=job_mt,
            source_format=origin_clean[:24],
            priority=prio_str,
            submitted_count=len(unique_items),
            duplicate_count=dedup_count,
            skipped_count=0,
            total_count=len(to_insert),
            processed_count=0,
            success_count=0,
            partial_count=0,
            failed_count=0,
            status="queued",
            needs_reconciliation=False,
            failed_items=[],
            created_at=now,
            updated_at=now,
            finished_at=None,
        )
        session.add(job)
        await session.flush()
        job_id = int(job.id)
        session.add_all(
            [
                IngestJobItem(
                    job_id=job.id,
                    media_type=mt,
                    tmdb_id=tid,
                    priority=int(prio_enum),
                    status="pending",
                    attempt_count=0,
                    max_attempts=max(1, int(max_attempts)),
                    lease_generation=0,
                    source_origin=origin_clean,
                    target_scope=normalize_target_scope(scope_map.get((mt, tid))),
                    created_at=now,
                    updated_at=now,
                )
                for mt, tid in to_insert
            ]
        )
        await session.flush()

    return {
        "job_id": job_id,
        "persisted_count": len(to_insert),
        "deduplicated_count": dedup_count,
        "accepted_count": len(unique_items),
        "targets": unique_items,
        "priority_enum": prio_enum,
    }


async def enqueue_system_enrich_persistent(
    *,
    items: list[tuple[str, int]],
    source_origin: str,
    priority: str = "high",
    job_name: str | None = None,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    wake_queue: bool = True,
    item_scopes: dict[tuple[str, int], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """独立事务持久化系统补齐任务并在当前进程为消费角色时唤醒有界本地队列"""

    async def _tx() -> dict[str, Any]:
        factory = get_session_factory()
        async with factory() as session:
            res = await enqueue_system_enrich_in_tx(
                session,
                items=items,
                source_origin=source_origin,
                priority=priority,
                job_name=job_name,
                max_attempts=max_attempts,
                item_scopes=item_scopes,
            )
            await session.commit()
            return res

    res = await _run_db_write_with_retry(_tx)
    targets = res["targets"]
    prio_enum: TaskPriority = res["priority_enum"]
    woken = 0
    if wake_queue and targets:
        woken = await wake_local_worker_if_running([(mt, tid, prio_enum) for mt, tid in targets])
    return {
        "ok": True,
        "job_id": res["job_id"],
        "persisted_count": res["persisted_count"],
        "deduplicated_count": res["deduplicated_count"],
        "accepted_count": res["accepted_count"],
        "queue_woken": woken,
    }


async def create_ingest_job_in_tx(
    session: AsyncSession,
    *,
    job_name: str,
    source_format: str,
    items: list[tuple[str, int]],
    priority: str = "bulk",
    submitted_count: int | None = None,
    skipped_count: int = 0,
    extra_duplicate_count: int = 0,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    job_kind: str = "user_batch",
    source_origin: str | None = None,
) -> dict[str, Any]:
    """
    在调用方当前事务内写入 IngestJob 与 IngestJobItem（仅 flush，不自行 commit）：
    供 Emby 同步等需要将「任务持久化 + 同步水位回执」绑定到同一原子事务的场景复用（修复 E08）。
    """
    prio_str, prio_enum = _normalize_priority(priority)
    seen: set[tuple[str, int]] = set()
    unique_items: list[tuple[str, int]] = []
    invalid_skipped = 0
    for mt, tid in items:
        if mt not in ("tv", "movie") or not isinstance(tid, int) or isinstance(tid, bool) or tid <= 0:
            invalid_skipped += 1
            continue
        key = (mt, int(tid))
        if key in seen:
            continue
        seen.add(key)
        unique_items.append(key)

    valid_raw_count = len(items) - invalid_skipped
    extra_dup = max(0, int(extra_duplicate_count))
    duplicate_count = max(0, valid_raw_count - len(unique_items)) + extra_dup
    total_skipped = max(0, int(skipped_count)) + invalid_skipped
    raw_submitted = (
        int(submitted_count)
        if submitted_count is not None
        else (len(items) + extra_dup + max(0, int(skipped_count)))
    )

    types_set = {mt for mt, _ in unique_items}
    job_mt = "mixed" if len(types_set) > 1 else (next(iter(types_set)) if types_set else "tv")
    movie_cnt = sum(1 for mt, _ in unique_items if mt == "movie")
    tv_cnt = sum(1 for mt, _ in unique_items if mt == "tv")
    origin_val = (source_origin or source_format or "batch_import")[:32]
    kind_val = job_kind if job_kind in ("user_batch", "system_enrich") else "user_batch"

    now = utcnow()
    job = IngestJob(
        job_name=job_name[:128],
        job_kind=kind_val,
        media_type=job_mt,
        source_format=source_format[:24],
        priority=prio_str,
        submitted_count=raw_submitted,
        duplicate_count=duplicate_count,
        skipped_count=total_skipped,
        total_count=len(unique_items),
        processed_count=0,
        success_count=0,
        partial_count=0,
        failed_count=0,
        status="completed" if not unique_items else "queued",
        needs_reconciliation=False,
        failed_items=[],
        created_at=now,
        updated_at=now,
        finished_at=now if not unique_items else None,
    )
    session.add(job)
    await session.flush()

    item_rows = [
        IngestJobItem(
            job_id=job.id,
            media_type=mt,
            tmdb_id=tid,
            priority=int(prio_enum),
            status="pending",
            attempt_count=0,
            max_attempts=max(1, int(max_attempts)),
            lease_generation=0,
            source_origin=origin_val,
            created_at=now,
            updated_at=now,
        )
        for mt, tid in unique_items
    ]
    if item_rows:
        session.add_all(item_rows)
        await session.flush()

    return {
        "ok": True,
        "job_id": int(job.id),
        "job_kind": kind_val,
        "source_format": source_format,
        "media_type": job.media_type,
        "status": job.status,
        "submitted_count": raw_submitted,
        "duplicate_count": duplicate_count,
        "skipped_count": total_skipped,
        "parsed_count": len(unique_items),
        "total": len(unique_items),
        "tv_count": tv_cnt,
        "movie_count": movie_cnt,
        "enqueued": len(unique_items),
        "_wake_targets": [(mt, tid, prio_enum) for mt, tid in unique_items],
    }


async def create_and_enqueue_ingest_job(
    session: AsyncSession,
    *,
    job_name: str,
    source_format: str,
    items: list[tuple[str, int]],
    priority: str = "bulk",
    submitted_count: int | None = None,
    skipped_count: int = 0,
    extra_duplicate_count: int = 0,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    wake_queue: bool = True,
    job_kind: str = "user_batch",
    source_origin: str | None = None,
) -> dict[str, Any]:
    """
    统一用户导入投递入口（API / 管理后台文本与文件上传 / Emby 差量同步共用）：
    1. 保留原始接收数，精确区分重复、跳过、有效待处理数；
    2. 同一事务原子写入 IngestJob 主表与 IngestJobItem 明细表（唯一键 job_id+media_type+tmdb_id）；
    3. 仅消费进程在有界容量内唤醒内存队列，API / scheduler 进程绝不向本地内存队列堆任务。
    """
    res = await create_ingest_job_in_tx(
        session,
        job_name=job_name,
        source_format=source_format,
        items=items,
        priority=priority,
        submitted_count=submitted_count,
        skipped_count=skipped_count,
        extra_duplicate_count=extra_duplicate_count,
        max_attempts=max_attempts,
        job_kind=job_kind,
        source_origin=source_origin,
    )
    wake_targets = res.pop("_wake_targets", [])
    await session.commit()

    enqueued = 0
    if wake_queue and wake_targets:
        enqueued = await wake_local_worker_if_running(wake_targets)
    res["queue_woken"] = enqueued
    return res


async def recompute_ingest_job_summary(session: AsyncSession, job_id: int) -> IngestJob | None:
    """按 ingest_job_items 明细表做数据库级聚合回算作业进度，杜绝并发覆盖计数"""
    job = await session.get(IngestJob, job_id)
    if job is None:
        return None

    rows = (
        await session.execute(
            select(IngestJobItem.status, func.count(IngestJobItem.id))
            .where(IngestJobItem.job_id == job_id)
            .group_by(IngestJobItem.status)
        )
    ).all()

    if not rows:
        if job.total_count > 0 and job.status in ("queued", "running"):
            job.needs_reconciliation = True
            job.status = "needs_reconciliation"
            job.updated_at = utcnow()
        return job

    counts = {str(st): int(cnt) for st, cnt in rows}
    total = sum(counts.values())
    succeeded = counts.get("succeeded", 0)
    partial = counts.get("partial", 0)
    failed = counts.get("failed", 0)
    skipped_items = counts.get("skipped", 0)
    claimed = counts.get("claimed", 0)
    pending = counts.get("pending", 0)
    processed = succeeded + partial + failed + skipped_items

    err_rows = list(
        (
            await session.scalars(
                select(IngestJobItem)
                .where(IngestJobItem.job_id == job_id, IngestJobItem.status.in_(("failed", "partial")))
                .order_by(IngestJobItem.id.asc())
                .limit(200)
            )
        ).all()
    )

    now = utcnow()
    job.total_count = total
    job.processed_count = processed
    job.success_count = succeeded
    job.partial_count = partial
    job.failed_count = failed
    job.needs_reconciliation = False
    job.failed_items = [
        {
            "media_type": it.media_type,
            "tmdb_id": it.tmdb_id,
            "status": it.status,
            "attempt_count": it.attempt_count,
            "error_category": it.error_category,
            "error": (it.error_message or "")[:200],
            "failed_seasons_by_source": it.failed_seasons_by_source or {},
        }
        for it in err_rows
    ]

    if pending == 0 and claimed == 0:
        job.status = "failed" if (total > 0 and failed == total) else "completed"
        if job.finished_at is None:
            job.finished_at = now
    elif claimed > 0 or processed > 0:
        job.status = "running"
        job.finished_at = None
    else:
        job.status = "queued"
        job.finished_at = None

    job.updated_at = now
    return job


async def _claim_items_tx(
    media_type: str,
    tmdb_id: int,
    *,
    lease_owner: str,
    lease_seconds: int,
) -> list[dict[str, Any]]:
    """
    跨进程原子领取（SQLite 首条写锁 + PostgreSQL 事务级目标锁 + 条件 UPDATE + 领取代次自增）：
    - 同一时刻最多只有一个 worker 能成功领取指定 (media_type, tmdb_id)；
    - 仅当目标当前无未过期活跃租约时才允许领取，并递增 lease_generation；
    - 超过 max_attempts 的超期/待重试项原子置 failed，防止无限重试循环。
    """
    factory = get_session_factory()
    now = utcnow()
    lease_until = now + timedelta(seconds=max(5, int(lease_seconds)))

    async with factory() as session:
        await _acquire_target_xact_lock(session, media_type, tmdb_id)

        eligible_time_cond = or_(
            and_(
                IngestJobItem.status == "pending",
                or_(IngestJobItem.next_retry_at.is_(None), IngestJobItem.next_retry_at <= now),
            ),
            and_(
                IngestJobItem.status == "claimed",
                IngestJobItem.lease_expires_at.is_not(None),
                IngestJobItem.lease_expires_at <= now,
            ),
        )

        # 1. 首条即执行原子 UPDATE：终结超过重试上限的项（SQLite 立即拿写锁，无读升级死锁）
        exhausted_res = await session.execute(
            update(IngestJobItem)
            .where(
                IngestJobItem.media_type == media_type,
                IngestJobItem.tmdb_id == tmdb_id,
                IngestJobItem.attempt_count >= IngestJobItem.max_attempts,
                eligible_time_cond,
            )
            .values(
                status="failed",
                lease_owner=None,
                lease_expires_at=None,
                error_category=case(
                    (IngestJobItem.error_category == "", "lease_exhausted"),
                    else_=IngestJobItem.error_category,
                ),
                error_message=case(
                    (IngestJobItem.error_message == "", "领取超时次数已达最大重试上限"),
                    else_=IngestJobItem.error_message,
                ),
                finished_at=now,
                updated_at=now,
            )
        )
        exhausted_count = int(exhausted_res.rowcount or 0)

        # 2. 原子领取：仅在目标不存在未过期活跃租约时，将所有可执行项统一领取并递增值 lease_generation
        active_alias = aliased(IngestJobItem)
        has_active_lease = exists(
            select(1).where(
                active_alias.media_type == media_type,
                active_alias.tmdb_id == tmdb_id,
                active_alias.status == "claimed",
                active_alias.lease_expires_at.is_not(None),
                active_alias.lease_expires_at > now,
            )
        )
        claim_res = await session.execute(
            update(IngestJobItem)
            .where(
                IngestJobItem.media_type == media_type,
                IngestJobItem.tmdb_id == tmdb_id,
                IngestJobItem.attempt_count < IngestJobItem.max_attempts,
                eligible_time_cond,
                ~has_active_lease,
            )
            .values(
                status="claimed",
                lease_owner=lease_owner,
                lease_generation=IngestJobItem.lease_generation + 1,
                claimed_at=now,
                lease_expires_at=lease_until,
                attempt_count=IngestJobItem.attempt_count + 1,
                next_retry_at=None,
                updated_at=now,
            )
        )
        claimed_count = int(claim_res.rowcount or 0)

        if claimed_count == 0 and exhausted_count == 0:
            await session.rollback()
            return []

        claimed_rows = list(
            (
                await session.scalars(
                    select(IngestJobItem)
                    .where(
                        IngestJobItem.media_type == media_type,
                        IngestJobItem.tmdb_id == tmdb_id,
                        IngestJobItem.status == "claimed",
                        IngestJobItem.lease_owner == lease_owner,
                        IngestJobItem.claimed_at == now,
                    )
                    .order_by(IngestJobItem.priority.asc(), IngestJobItem.id.asc())
                )
            ).all()
        )

        affected_jobs: set[int] = {int(it.job_id) for it in claimed_rows}
        if exhausted_count > 0:
            ex_jids = (
                await session.scalars(
                    select(IngestJobItem.job_id)
                    .where(
                        IngestJobItem.media_type == media_type,
                        IngestJobItem.tmdb_id == tmdb_id,
                        IngestJobItem.status == "failed",
                        IngestJobItem.finished_at == now,
                    )
                    .distinct()
                )
            ).all()
            affected_jobs.update(int(j) for j in ex_jids)

        for jid in sorted(affected_jobs):
            await recompute_ingest_job_summary(session, jid)
        await session.commit()

        return [
            {
                "id": int(it.id),
                "job_id": int(it.job_id),
                "lease_generation": int(it.lease_generation),
                "claimed_at": it.claimed_at or now,
                "attempt_count": int(it.attempt_count),
                "max_attempts": int(it.max_attempts),
                "target_scope": normalize_target_scope(it.target_scope),
            }
            for it in claimed_rows
        ]


async def _renew_lease_tx(
    claimed_tokens: list[tuple[int, int]],
    *,
    lease_owner: str,
    lease_seconds: int,
) -> bool:
    """长任务续租：严格校验状态、持有者、代次和当前有效期"""
    if not claimed_tokens:
        return False
    factory = get_session_factory()
    now = utcnow()
    lease_until = now + timedelta(seconds=max(5, int(lease_seconds)))
    token_cond = or_(*[and_(IngestJobItem.id == iid, IngestJobItem.lease_generation == gen) for iid, gen in claimed_tokens])
    async with factory() as session:
        res = await session.execute(
            update(IngestJobItem)
            .where(
                token_cond,
                IngestJobItem.status == "claimed",
                IngestJobItem.lease_owner == lease_owner,
                IngestJobItem.lease_expires_at.is_not(None),
                IngestJobItem.lease_expires_at > now,
            )
            .values(lease_expires_at=lease_until, updated_at=now)
        )
        updated = int(res.rowcount or 0)
        if updated <= 0:
            await session.rollback()
            return False
        await session.commit()
        return True


async def verify_lease_active_in_session(
    session: AsyncSession,
    claimed_tokens: list[tuple[int, int]],
    *,
    lease_owner: str,
) -> bool:
    """在提交业务数据与变更事件前核验租约仍有效且代次未被抢占"""
    if not claimed_tokens:
        return False
    now = utcnow()
    token_cond = or_(*[and_(IngestJobItem.id == iid, IngestJobItem.lease_generation == gen) for iid, gen in claimed_tokens])
    cnt = int(
        await session.scalar(
            select(func.count(IngestJobItem.id)).where(
                token_cond,
                IngestJobItem.status == "claimed",
                IngestJobItem.lease_owner == lease_owner,
                IngestJobItem.lease_expires_at.is_not(None),
                IngestJobItem.lease_expires_at > now,
            )
        )
        or 0
    )
    return cnt > 0


async def _settle_items_tx(
    claimed_ids: list[int],
    *,
    media_type: str,
    tmdb_id: int,
    lease_owner: str,
    outcome: str,
    lease_generations: dict[int, int] | None = None,
    claimed_at: datetime | None = None,
    executed_scope: dict[str, Any] | None = None,
    verified_scope: dict[str, Any] | None = None,
    allow_shared_settlement: bool = True,
    error_category: str = "",
    error_message: str = "",
    failed_seasons_by_source: dict[str, list[int]] | None = None,
    result_summary: dict[str, Any] | None = None,
    retryable: bool = False,
    retry_delay_seconds: int = 60,
    retry_after_at: datetime | None = None,
) -> dict[str, Any]:
    """
    严格带租约代次与有效期的原子结算：
    1. 仅校验并原子更新归属当前持有者、代次一致且尚未过期的 claimed 主项；
    2. 若主项匹配数为 0（租约已过期、已回收、被他人重领或已完成），立即返回 settled_count=0，
       严禁顺带结算任何同目标 pending 项；
    3. 仅当主项有效结算成功且 outcome 为 succeeded/partial 时，才共享结算本次领取后新到达的同目标 pending 项。
    """
    if not claimed_ids:
        return {"settled_count": 0, "rescheduled_count": 0, "affected_jobs": [], "lease_lost": True}

    factory = get_session_factory()
    now = utcnow()
    affected_jobs: set[int] = set()
    settled_count = 0
    rescheduled_count = 0

    if lease_generations:
        id_gen_cond = or_(
            *[
                and_(IngestJobItem.id == int(iid), IngestJobItem.lease_generation == int(lease_generations[iid]))
                for iid in claimed_ids
                if iid in lease_generations
            ]
        )
    else:
        id_gen_cond = IngestJobItem.id.in_(claimed_ids)

    primary_where = and_(
        id_gen_cond,
        IngestJobItem.media_type == media_type,
        IngestJobItem.tmdb_id == tmdb_id,
        IngestJobItem.status == "claimed",
        IngestJobItem.lease_owner == lease_owner,
        IngestJobItem.lease_expires_at.is_not(None),
        IngestJobItem.lease_expires_at > now,
    )

    async with factory() as session:
        await _acquire_target_xact_lock(session, media_type, tmdb_id)

        # 第一步：首条写语句直接原子校验主租约（SQLite 立即拿写锁，无 TOCTOU）
        if outcome == "succeeded":
            res_primary = await session.execute(
                update(IngestJobItem)
                .where(primary_where)
                .values(
                    status="succeeded",
                    lease_owner=None,
                    lease_expires_at=None,
                    error_category="",
                    error_message="",
                    failed_seasons_by_source={},
                    result_summary=result_summary or {},
                    finished_at=now,
                    updated_at=now,
                )
            )
            primary_matched = int(res_primary.rowcount or 0)
            settled_count += primary_matched
        elif outcome == "partial":
            partial_values: dict[str, Any] = {
                "status": "partial",
                "lease_owner": None,
                "lease_expires_at": None,
                "error_category": error_category or "partial_source",
                "error_message": error_message[:500],
                "failed_seasons_by_source": failed_seasons_by_source or {},
                "result_summary": result_summary or {},
                "finished_at": now,
                "updated_at": now,
            }
            # v1.2.13 T2：领取后遇新保护导致零请求改期时，不消耗真实失败重试次数（回退本次领取自增的 attempt_count）
            if error_category == "source_cooling_deferred" and isinstance(result_summary, dict) and result_summary.get("deferred_cooling"):
                partial_values["attempt_count"] = case(
                    (IngestJobItem.attempt_count > 0, IngestJobItem.attempt_count - 1),
                    else_=0,
                )
            res_primary = await session.execute(
                update(IngestJobItem)
                .where(primary_where)
                .values(**partial_values)
            )
            primary_matched = int(res_primary.rowcount or 0)
            settled_count += primary_matched
        else:
            # failed：先用原子 touch 校验并持有写锁，再按每行 attempt_count 精确计算退避或终态
            res_touch = await session.execute(
                update(IngestJobItem).where(primary_where).values(updated_at=now)
            )
            primary_matched = int(res_touch.rowcount or 0)
            if primary_matched > 0:
                primary_rows = list((await session.scalars(select(IngestJobItem).where(primary_where))).all())
                for item in primary_rows:
                    affected_jobs.add(int(item.job_id))
                    item.lease_owner = None
                    item.lease_expires_at = None
                    item.updated_at = now
                    if retryable and int(item.attempt_count) < int(item.max_attempts):
                        backoff = retry_delay_seconds * (2 ** max(0, int(item.attempt_count) - 1))
                        next_retry = now + timedelta(seconds=backoff)
                        if retry_after_at is not None:
                            ra_utc = (
                                retry_after_at.replace(tzinfo=timezone.utc)
                                if retry_after_at.tzinfo is None
                                else retry_after_at.astimezone(timezone.utc)
                            )
                            next_retry = max(next_retry, ra_utc)
                        item.status = "pending"
                        item.next_retry_at = next_retry
                        item.error_category = error_category or "network"
                        item.error_message = error_message[:500]
                        item.failed_seasons_by_source = failed_seasons_by_source or {}
                        item.finished_at = None
                        rescheduled_count += 1
                    else:
                        item.status = "failed"
                        item.next_retry_at = None
                        item.error_category = error_category or "internal"
                        item.error_message = error_message[:500]
                        item.failed_seasons_by_source = failed_seasons_by_source or {}
                        item.result_summary = result_summary or {}
                        item.finished_at = now
                        settled_count += 1

        # 未持有有效租约：立即回滚退出，严禁顺带结算任何同目标 pending 项
        if primary_matched == 0:
            await session.rollback()
            return {
                "settled_count": 0,
                "rescheduled_count": 0,
                "affected_jobs": [],
                "lease_lost": True,
            }

        # 收集主项受影响的 job_id
        primary_jids = (
            await session.scalars(
                select(IngestJobItem.job_id).where(IngestJobItem.id.in_(claimed_ids)).distinct()
            )
        ).all()
        affected_jobs.update(int(j) for j in primary_jids)

        # 第二步：仅当主租约有效结算且允许共享结算（非冷却延后/非零有效覆盖）时，才按实际验证覆盖范围共享结算后到 pending 项（v1.2.12 H6）
        # 无有效验证范围（verified_scope 为 None）默认禁止共享，严禁回退使用未经核验的 executed_scope
        effective_cover_scope = verified_scope
        if allow_shared_settlement and outcome in ("succeeded", "partial") and effective_cover_scope is not None:
            extra_conds = [
                IngestJobItem.media_type == media_type,
                IngestJobItem.tmdb_id == tmdb_id,
                IngestJobItem.status == "pending",
                IngestJobItem.id.notin_(claimed_ids),
                or_(IngestJobItem.next_retry_at.is_(None), IngestJobItem.next_retry_at <= now),
            ]
            if claimed_at is not None:
                extra_conds.append(IngestJobItem.created_at >= claimed_at)
            else:
                extra_conds.append(IngestJobItem.attempt_count == 0)

            extra_rows = list((await session.scalars(select(IngestJobItem).where(*extra_conds))).all())
            used_lightweight_reuse = bool((result_summary or {}).get("used_lightweight_reuse")) or bool(
                (executed_scope or {}).get("verify_changed_only")
            )
            for ep in extra_rows:
                # 关键隔离（P0-1）：
                # 1) 必须由实际验证覆盖范围覆盖候选范围；
                # 2) 自动轻量复用（如免抓复用旧值/保鲜仅验变更）绝不能提前共享结算人工强刷或用户显式任务。
                ep_scope = ep.target_scope if isinstance(ep.target_scope, dict) else {}
                ep_origin = str(ep_scope.get("plan_origin") or "").strip().lower()
                ep_is_manual = (
                    ep_origin in ("force_full", "user_explicit")
                    or (str(ep.source_origin or "") not in ("scheduler_patrol", "emby_auto") and ep_origin != "auto_patrol")
                )
                if used_lightweight_reuse and ep_is_manual:
                    continue
                if not scope_covers(effective_cover_scope, ep.target_scope):
                    continue
                affected_jobs.add(int(ep.job_id))
                ep.attempt_count = max(1, int(ep.attempt_count) + 1)
                ep.lease_owner = None
                ep.lease_expires_at = None
                ep.updated_at = now
                ep.finished_at = now
                if outcome == "succeeded":
                    ep.status = "succeeded"
                    ep.error_category = ""
                    ep.error_message = ""
                    ep.failed_seasons_by_source = {}
                    ep.result_summary = result_summary or {}
                else:
                    ep.status = "partial"
                    ep.error_category = error_category or "partial_source"
                    ep.error_message = error_message[:500]
                    ep.failed_seasons_by_source = failed_seasons_by_source or {}
                    ep.result_summary = result_summary or {}
                settled_count += 1

        for jid in sorted(affected_jobs):
            await recompute_ingest_job_summary(session, jid)
        await session.commit()

    return {
        "settled_count": settled_count,
        "rescheduled_count": rescheduled_count,
        "affected_jobs": sorted(affected_jobs),
        "lease_lost": False,
    }


async def process_ingest_target(
    media_type: str,
    tmdb_id: int,
    *,
    lease_owner: str | None = None,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
) -> dict[str, Any]:
    """
    执行单个 (media_type, tmdb_id) 的跨进程原子领取、租约续期、带代次守卫采集与原子结算：
    - 多个作业同时包含同一目标时只抓取 1 次，并分别写入各自作业明细结果；
    - 抓取期间定期续租；落库业务数据/变更事件前再次核验租约代次，租约失效时中止写入且零结算。
    """
    owner = lease_owner or f"{PROCESS_LEASE_OWNER}:{uuid.uuid4().hex[:6]}"
    claimed = await _run_db_write_with_retry(
        _claim_items_tx,
        media_type,
        tmdb_id,
        lease_owner=owner,
        lease_seconds=lease_seconds,
    )
    if not claimed:
        return {"ok": True, "skipped": True, "media_type": media_type, "tmdb_id": tmdb_id, "claimed": 0}

    claimed_ids = [int(c["id"]) for c in claimed]
    lease_generations = {int(c["id"]): int(c["lease_generation"]) for c in claimed}
    claimed_tokens = [(int(c["id"]), int(c["lease_generation"])) for c in claimed]
    min_claimed_at = min((c["claimed_at"] for c in claimed if c.get("claimed_at") is not None), default=None)
    executed_scope = merge_claimed_scopes([c.get("target_scope") for c in claimed])
    claimed_origins = [str(c.get("source_origin") or "").strip().lower() for c in claimed if c.get("source_origin")]
    if claimed_origins and not executed_scope.get("source_origin"):
        executed_scope = {**executed_scope, "source_origin": claimed_origins[0][:32]}

    renew_stop = asyncio.Event()
    renew_interval = max(1.0, float(lease_seconds) / 3.0)

    async def _lease_renewer() -> None:
        while not renew_stop.is_set():
            try:
                await asyncio.wait_for(renew_stop.wait(), timeout=renew_interval)
                return
            except asyncio.TimeoutError:
                pass
            try:
                still_alive = await _run_db_write_with_retry(
                    _renew_lease_tx,
                    claimed_tokens,
                    lease_owner=owner,
                    lease_seconds=lease_seconds,
                )
                if not still_alive:
                    return
            except Exception:
                return

    async def _lease_guard(session: AsyncSession) -> bool:
        return await verify_lease_active_in_session(session, claimed_tokens, lease_owner=owner)

    renew_task = asyncio.create_task(_lease_renewer())
    try:
        # 显式检查目标函数签名，仅当测试 mock 确实未声明 lease_guard/target_scope 时省略对应参数；严禁捕获采集内部 TypeError 绕过租约守卫（修复 E14）
        enrich_fn = ingest_mod.enrich_work_full
        accepts_lease_guard = True
        accepts_target_scope = False
        try:
            sig = inspect.signature(enrich_fn)
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
            accepts_lease_guard = ("lease_guard" in sig.parameters) or has_var_kw
            accepts_target_scope = ("target_scope" in sig.parameters) or has_var_kw
        except (TypeError, ValueError):
            accepts_lease_guard = True
            accepts_target_scope = False

        call_kwargs: dict[str, Any] = {"media_type": media_type, "tmdb_id": tmdb_id}
        if accepts_lease_guard:
            call_kwargs["lease_guard"] = _lease_guard
        if accepts_target_scope and (
            executed_scope.get("mode") == "targeted"
            or executed_scope.get("trigger")
            or executed_scope.get("plan_origin")
            or executed_scope.get("freshness_floor")
            or executed_scope.get("verify_changed_only")
        ):
            call_kwargs["target_scope"] = executed_scope
        res = await enrich_fn(**call_kwargs)
        errors = res.get("errors") or {}
        failed_seasons = res.get("failed_seasons") or {}
        enrichment_complete = bool(res.get("enrichment_complete", not errors and not failed_seasons))
        is_deferred_cooling = bool(res.get("deferred_cooling"))
        fetched_srcs = list(res.get("fetched_sources") or [])
        has_explicit_verified_srcs = "verified_sources" in res
        has_explicit_verified_targets = "verified_targets" in res
        verified_srcs = list(res.get("verified_sources") or []) if has_explicit_verified_srcs else list(fetched_srcs)
        raw_verified_targets = res.get("verified_targets")
        full_scope_verified = bool(res.get("full_scope_verified", False))
        used_lightweight_reuse = bool(res.get("used_lightweight_reuse", False))
        prot_deferred_srcs = {
            str(s).strip().lower() for s in (res.get("protection_deferred_sources") or []) if str(s).strip()
        }

        # v1.2.12 H6 + v1.2.14 P0-1：严格区分计划范围、实际验证覆盖范围与持有旧值/跳过范围
        # 1) 冷却延后或显式空验证（即使 fetched_sources 非空或 data_available=True）一律禁止共享结算；
        # 2) 若提供了精确 verified_targets，仅在 full_scope_verified=True 时才可升级为 full 覆盖，否则哪怕计划为 full 也只覆盖已验证元组。
        effective_verified_scope: dict[str, Any] | None = None
        allow_shared = True
        has_explicit_coverage_fields = any(
            k in res for k in ("verified_sources", "fetched_sources", "verified_targets")
        )
        parsed_verified_targets: list[dict[str, Any]] = []
        if isinstance(raw_verified_targets, list):
            for vt in raw_verified_targets:
                if isinstance(vt, dict) and vt.get("source"):
                    vt_s = str(vt["source"]).strip().lower()
                    vt_rk = str(vt.get("resource_kind") or "").strip().lower()
                    if not vt_rk:
                        continue
                    if "season_number" in vt:
                        vt_sn_raw = vt.get("season_number")
                        if isinstance(vt_sn_raw, bool) or not isinstance(vt_sn_raw, int) or int(vt_sn_raw) < -1:
                            continue
                        vt_sn = int(vt_sn_raw)
                    else:
                        vt_sn = -1
                    if vt_s not in errors and vt_s not in prot_deferred_srcs and vt_sn not in (failed_seasons.get(vt_s) or []):
                        vt_entry: dict[str, Any] = {"source": vt_s, "resource_kind": vt_rk, "season_number": vt_sn}
                        if isinstance(vt.get("fields"), list) and vt["fields"]:
                            vt_entry["fields"] = [str(f).strip().lower() for f in vt["fields"] if str(f).strip()]
                        if vt.get("partial_fields") is True:
                            vt_entry["partial_fields"] = True
                        parsed_verified_targets.append(vt_entry)

        explicit_empty_verification = (
            (has_explicit_verified_targets and not parsed_verified_targets)
            or (has_explicit_verified_srcs and not verified_srcs and not parsed_verified_targets)
            or (has_explicit_coverage_fields and not verified_srcs and not fetched_srcs and not parsed_verified_targets)
        )

        if is_deferred_cooling or explicit_empty_verification:
            allow_shared = False
            effective_verified_scope = None
        elif has_explicit_verified_targets:
            if (
                enrichment_complete
                and not prot_deferred_srcs
                and full_scope_verified
                and executed_scope.get("mode") == "full"
                and not executed_scope.get("verify_changed_only")
            ):
                effective_verified_scope = executed_scope
            else:
                effective_verified_scope = {
                    "mode": "targeted",
                    "sources": sorted({t["source"] for t in parsed_verified_targets}),
                    "targets": parsed_verified_targets,
                }
        elif enrichment_complete and not prot_deferred_srcs:
            effective_verified_scope = executed_scope
        else:
            clean_verified = sorted(
                {
                    str(s).strip().lower()
                    for s in verified_srcs
                    if str(s).strip()
                    and str(s).strip().lower() not in errors
                    and str(s).strip().lower() not in prot_deferred_srcs
                    and str(s).strip().lower() not in failed_seasons
                }
            )
            if clean_verified:
                exec_targets_tuples = _extract_scope_targets(executed_scope)
                if exec_targets_tuples:
                    filtered_targets = [
                        {"source": t_s, "resource_kind": t_rk, "season_number": int(t_sn)}
                        for t_s, t_rk, t_sn in exec_targets_tuples
                        if t_s in clean_verified and t_sn not in (failed_seasons.get(t_s) or [])
                    ]
                    if filtered_targets:
                        effective_verified_scope = {
                            "mode": "targeted",
                            "sources": sorted({t["source"] for t in filtered_targets}),
                            "targets": filtered_targets,
                        }
                    else:
                        allow_shared = False
                        effective_verified_scope = None
                else:
                    effective_verified_scope = {
                        "mode": "targeted",
                        "sources": clean_verified,
                        "seasons": list(executed_scope.get("seasons") or []),
                        "resource_kinds": list(executed_scope.get("resource_kinds") or []),
                    }
            else:
                allow_shared = False
                effective_verified_scope = None

        summary_data = {
            "fetched_sources": fetched_srcs,
            "verified_sources": verified_srcs,
            "sync_status": res.get("sync_status"),
            "data_version": res.get("data_version"),
            "enrichment_complete": enrichment_complete,
            "full_scope_verified": full_scope_verified,
            "used_lightweight_reuse": used_lightweight_reuse,
            "data_available": bool(res.get("data_available", True)),
            "planned_scope": executed_scope,
            "executed_scope": executed_scope,
            "verified_scope": effective_verified_scope,
            "deferred_cooling": is_deferred_cooling,
            "deferred_sources": list(res.get("deferred_sources") or []),
            "deferred_until": res.get("deferred_until"),
            "defer_reason": str(res.get("defer_reason") or ("source_cooling" if is_deferred_cooling else "")),
        }
        if enrichment_complete:
            settle_res = await _run_db_write_with_retry(
                _settle_items_tx,
                claimed_ids,
                media_type=media_type,
                tmdb_id=tmdb_id,
                lease_owner=owner,
                lease_generations=lease_generations,
                claimed_at=min_claimed_at,
                executed_scope=executed_scope,
                verified_scope=effective_verified_scope,
                allow_shared_settlement=allow_shared,
                outcome="succeeded",
                result_summary=summary_data,
            )
            return {
                "ok": not bool(settle_res.get("lease_lost")),
                "partial": False,
                "media_type": media_type,
                "tmdb_id": tmdb_id,
                **settle_res,
            }

        if is_deferred_cooling:
            err_cat = "source_cooling_deferred"
            def_srcs = ",".join(str(x) for x in (res.get("deferred_sources") or []))
            err_msg = redact_sensitive_text(f"来源冷却延后重试 ({def_srcs or 'cooling'})")[:500]
        else:
            err_cat = "partial_season" if failed_seasons else "partial_source"
            err_msg = redact_sensitive_text("; ".join(f"{k}: {v}" for k, v in errors.items()))[:500]
        settle_res = await _run_db_write_with_retry(
            _settle_items_tx,
            claimed_ids,
            media_type=media_type,
            tmdb_id=tmdb_id,
            lease_owner=owner,
            lease_generations=lease_generations,
            claimed_at=min_claimed_at,
            executed_scope=executed_scope,
            verified_scope=effective_verified_scope,
            allow_shared_settlement=allow_shared,
            outcome="partial",
            error_category=err_cat,
            error_message=err_msg,
            failed_seasons_by_source=failed_seasons,
            result_summary=summary_data,
        )
        return {
            "ok": not bool(settle_res.get("lease_lost")),
            "partial": True,
            "media_type": media_type,
            "tmdb_id": tmdb_id,
            "error_category": err_cat,
            "failed_seasons_by_source": failed_seasons,
            **settle_res,
        }
    except LeaseLostError as exc:
        return {
            "ok": False,
            "lease_lost": True,
            "settled_count": 0,
            "rescheduled_count": 0,
            "affected_jobs": [],
            "media_type": media_type,
            "tmdb_id": tmdb_id,
            "error_category": "lease_lost",
            "error": redact_sensitive_text(str(exc))[:400],
        }
    except Exception as exc:
        err_info = classify_ingest_error_detail(exc)
        err_cat = str(err_info["category"])
        retryable = bool(err_info["retryable"])
        err_msg = redact_sensitive_text(str(exc))
        err_summary = {
            "error_source": err_info["source"],
            "error_operation": err_info["operation"],
            "http_status": err_info["http_status"],
            "retryable": retryable,
        }
        err_ra = getattr(exc, "retry_after_at", None)
        settle_res = await _run_db_write_with_retry(
            _settle_items_tx,
            claimed_ids,
            media_type=media_type,
            tmdb_id=tmdb_id,
            lease_owner=owner,
            lease_generations=lease_generations,
            claimed_at=min_claimed_at,
            executed_scope=executed_scope,
            outcome="failed",
            error_category=err_cat,
            error_message=err_msg,
            result_summary=err_summary,
            retryable=retryable,
            retry_after_at=err_ra if isinstance(err_ra, datetime) else None,
        )
        if not retryable or int(settle_res.get("settled_count") or 0) > 0:
            logger.warning(
                "采集任务失败结算: target=%s:%d category=%s source=%s op=%s status=%s retryable=%s err=%s",
                media_type,
                tmdb_id,
                err_cat,
                err_info.get("source") or "-",
                err_info.get("operation") or "-",
                err_info.get("http_status"),
                retryable,
                err_msg[:240],
            )
        return {
            "ok": False,
            "media_type": media_type,
            "tmdb_id": tmdb_id,
            "error_category": err_cat,
            "error": err_msg[:400],
            **settle_res,
        }
    finally:
        renew_stop.set()
        renew_task.cancel()
        try:
            await renew_task
        except asyncio.CancelledError:
            pass


async def handle_ingest_target_task(task: QueuedTask) -> dict[str, Any]:
    p = task.payload
    return await process_ingest_target(
        media_type=p.get("media_type", "tv"),
        tmdb_id=int(p["tmdb_id"]),
    )


# 双池公平唤醒游标与连续零唤醒诊断状态（随 task_queue.reset_epoch 自动复位）
_RECOVERY_STATE: dict[str, Any] = {
    "epoch": -1,
    "cursors": {
        "fast": (-1, 0, "", 0),
        "bulk": (-1, 0, "", 0),
    },
    "last_single_slot_pool": "bulk",
    "zero_wake_streak": 0,
    "bulk_zero_wake_streak": 0,
    "incomplete_cycle_streak": {"fast": 0, "bulk": 0},
    "last_warn_monotonic": {"zero_wake": 0.0, "bulk_starve": 0.0, "incomplete_cycle": 0.0},
    "last_stall_reason": "",
}


def _ensure_recovery_epoch() -> None:
    cur_ep = task_queue.reset_epoch
    if _RECOVERY_STATE["epoch"] != cur_ep:
        _RECOVERY_STATE["epoch"] = cur_ep
        _RECOVERY_STATE["cursors"] = {
            "fast": (-1, 0, "", 0),
            "bulk": (-1, 0, "", 0),
        }
        _RECOVERY_STATE["last_single_slot_pool"] = "bulk"
        _RECOVERY_STATE["zero_wake_streak"] = 0
        _RECOVERY_STATE["bulk_zero_wake_streak"] = 0
        _RECOVERY_STATE["incomplete_cycle_streak"] = {"fast": 0, "bulk": 0}
        _RECOVERY_STATE["last_warn_monotonic"] = {"zero_wake": 0.0, "bulk_starve": 0.0, "incomplete_cycle": 0.0}
        _RECOVERY_STATE["last_stall_reason"] = ""


def _compute_fair_pool_quotas(
    budget: int,
    avail_fast: int,
    avail_bulk: int,
    *,
    fast_oldest_wait: int = 0,
    bulk_oldest_wait: int = 0,
) -> tuple[int, int]:
    """
    计算本次唤醒预算 B 在 fast 与 bulk 两池间的公平名额：
    - 仅一池有未入队可运行目标时，全额借用 B；
    - 两池均有目标且 B >= 4 时，bulk 先保留 floor(B / 4)（满额 64 时为 16），任一方不足自动余量互借；
    - B in (2, 3) 时，bulk 保留 1、fast 保留 B - 1，不足互借；
    - B == 1 时，按上次单槽分配与最老等待时长轮换选择，防止另一池长期拿不到名额。
    """
    if budget <= 0 or (avail_fast <= 0 and avail_bulk <= 0):
        return 0, 0
    if avail_bulk <= 0:
        return min(budget, avail_fast), 0
    if avail_fast <= 0:
        return 0, min(budget, avail_bulk)

    if budget == 1:
        last_pool = str(_RECOVERY_STATE.get("last_single_slot_pool") or "bulk")
        if bulk_oldest_wait > fast_oldest_wait + 600 and last_pool == "fast":
            pick = "bulk"
        elif fast_oldest_wait > bulk_oldest_wait + 600 and last_pool == "bulk":
            pick = "fast"
        elif last_pool == "fast":
            pick = "bulk"
        else:
            pick = "fast"
        _RECOVERY_STATE["last_single_slot_pool"] = pick
        return (1, 0) if pick == "fast" else (0, 1)

    reserved_bulk = max(1, budget // 4)
    take_bulk = min(avail_bulk, reserved_bulk)
    take_fast = min(avail_fast, budget - take_bulk)
    rem = budget - (take_fast + take_bulk)
    if rem > 0 and avail_bulk > take_bulk:
        take_bulk += min(avail_bulk - take_bulk, rem)
    return take_fast, take_bulk


async def recover_pending_ingest_items(
    *,
    reclaim_other_owners: bool = False,
    current_owner_prefix: str | None = None,
    wake_queue: bool = True,
    batch_limit: int = 64,
    reclaim_limit: int = 200,
    check_legacy_jobs: bool = True,
    fair_wake_override: bool | None = None,
) -> dict[str, Any]:
    """
    进程重启或定时轮询恢复未完成导入与系统补齐明细（C 项双池公平唤醒与有界游标续取）：
    1. 仅在 check_legacy_jobs=True 时以单条 NOT EXISTS 识别缺明细历史作业并标记 needs_reconciliation；
    2. 分批回收租约超期（或重启前死亡进程遗留）的 claimed 明细；
    3. 先按 (media_type, tmdb_id) 合并取最高优先级（MIN(priority)）后分入 fast(0/1) 与 bulk(2) 两池，
       避免同目标跨池双占名额；
    4. 消费侧按稳定游标 (min_prio, min_id, media_type, tmdb_id) 有界续取，跳过已在本地内存队列的目标
       （不耗有效预算 B，亦不在重复目标上死循环），满额 64 时为 bulk 预留至少 16 名额且余量互借。
    """
    _ensure_recovery_epoch()
    owner_prefix = current_owner_prefix or PROCESS_LEASE_OWNER
    can_wake = bool(wake_queue and _can_wake_local_worker())
    raw_batch = max(1, int(batch_limit))
    capped_batch = min(64, raw_batch) if can_wake else raw_batch
    local_cap = task_queue.available_capacity() if can_wake else 0
    eff_limit = min(capped_batch, local_cap) if can_wake else raw_batch
    local_inflight_keys = task_queue.snapshot_inflight_keys() if can_wake else set()

    async def _recover_tx() -> tuple[int, int, int, list[tuple[str, int, int]], dict[str, Any]]:
        factory = get_session_factory()
        now = utcnow()
        reconciled_legacy = 0
        reclaimed_leases = 0
        exhausted_leases = 0
        affected_jobs: set[int] = set()

        async with factory() as session:
            runtime_cfg = await get_setting_value(session, "runtime_config") or {}
            sched_cfg = (runtime_cfg.get("scheduler") or {}) if isinstance(runtime_cfg, dict) else {}
            fair_enabled = (
                bool(fair_wake_override)
                if fair_wake_override is not None
                else bool(sched_cfg.get("queue_fair_wake_enabled", True))
            )

            # 1. 单条 NOT EXISTS 识别缺少明细的历史未完成作业，避免轮询 N+1
            if check_legacy_jobs:
                has_items = exists(select(1).where(IngestJobItem.job_id == IngestJob.id))
                legacy_jobs = list(
                    (
                        await session.scalars(
                            select(IngestJob)
                            .where(
                                IngestJob.status.in_(("queued", "running")),
                                IngestJob.total_count > 0,
                                ~has_items,
                            )
                            .limit(200)
                        )
                    ).all()
                )
                for j in legacy_jobs:
                    j.needs_reconciliation = True
                    j.status = "needs_reconciliation"
                    j.updated_at = now
                    reconciled_legacy += 1

            # 2. 分批回收租约超期或前序死亡进程的 claimed 明细
            stale_conds = [
                and_(
                    IngestJobItem.status == "claimed",
                    IngestJobItem.lease_expires_at.is_not(None),
                    IngestJobItem.lease_expires_at <= now,
                )
            ]
            if reclaim_other_owners:
                stale_conds.append(
                    and_(
                        IngestJobItem.status == "claimed",
                        or_(
                            IngestJobItem.lease_owner.is_(None),
                            ~IngestJobItem.lease_owner.startswith(owner_prefix),
                        ),
                    )
                )

            stale_items = list(
                (
                    await session.scalars(
                        select(IngestJobItem)
                        .where(or_(*stale_conds))
                        .order_by(IngestJobItem.lease_expires_at.asc(), IngestJobItem.id.asc())
                        .limit(max(1, int(reclaim_limit)))
                    )
                ).all()
            )
            for it in stale_items:
                affected_jobs.add(int(it.job_id))
                it.lease_owner = None
                it.lease_expires_at = None
                it.updated_at = now
                if int(it.attempt_count) >= int(it.max_attempts):
                    it.status = "failed"
                    it.error_category = it.error_category or "lease_exhausted"
                    it.error_message = it.error_message or "重启恢复时发现该项已达最大重试上限"
                    it.finished_at = now
                    exhausted_leases += 1
                else:
                    it.status = "pending"
                    it.next_retry_at = None
                    reclaimed_leases += 1

            for jid in sorted(affected_jobs):
                await recompute_ingest_job_summary(session, jid)

            # 3. 统计分池可执行数、退避待重试数、活跃领取数与最老等待时长
            active_alias = aliased(IngestJobItem)
            target_busy = exists(
                select(1).where(
                    active_alias.media_type == IngestJobItem.media_type,
                    active_alias.tmdb_id == IngestJobItem.tmdb_id,
                    active_alias.status == "claimed",
                    active_alias.lease_expires_at.is_not(None),
                    active_alias.lease_expires_at > now,
                )
            )

            runnable_grouped = (
                select(
                    IngestJobItem.media_type.label("mt"),
                    IngestJobItem.tmdb_id.label("tid"),
                    func.min(IngestJobItem.priority).label("min_prio"),
                    func.min(IngestJobItem.id).label("min_id"),
                    func.min(IngestJobItem.created_at).label("oldest_created"),
                )
                .where(
                    IngestJobItem.status == "pending",
                    or_(IngestJobItem.next_retry_at.is_(None), IngestJobItem.next_retry_at <= now),
                    ~target_busy,
                )
                .group_by(IngestJobItem.media_type, IngestJobItem.tmdb_id)
                .subquery()
            )
            pool_expr = case((runnable_grouped.c.min_prio <= 1, "fast"), else_="bulk").label("pool")
            pool_agg_rows = (
                await session.execute(
                    select(
                        pool_expr,
                        func.count().label("cnt"),
                        func.min(runnable_grouped.c.oldest_created).label("oldest_dt"),
                    ).group_by(pool_expr)
                )
            ).all()

            pool_summary: dict[str, dict[str, Any]] = {
                "fast": {"runnable_targets": 0, "retry_backoff_targets": 0, "claimed_targets": 0, "oldest_wait_seconds": 0, "local_dedup_skipped": 0, "cooling_parked": 0},
                "bulk": {"runnable_targets": 0, "retry_backoff_targets": 0, "claimed_targets": 0, "oldest_wait_seconds": 0, "local_dedup_skipped": 0, "cooling_parked": 0},
            }
            for p_name, cnt_v, oldest_dt in pool_agg_rows:
                pk = str(p_name)
                pool_summary[pk]["runnable_targets"] = int(cnt_v or 0)
                if oldest_dt is not None:
                    odt = oldest_dt.replace(tzinfo=timezone.utc) if oldest_dt.tzinfo is None else oldest_dt.astimezone(timezone.utc)
                    pool_summary[pk]["oldest_wait_seconds"] = max(0, int((now - odt).total_seconds()))

            # 统计仅处于退避等待（next_retry_at > now）且无立即可执行同目标项的目标数
            runnable_exists_for_backoff = exists(
                select(1).where(
                    active_alias.media_type == IngestJobItem.media_type,
                    active_alias.tmdb_id == IngestJobItem.tmdb_id,
                    active_alias.status == "pending",
                    or_(active_alias.next_retry_at.is_(None), active_alias.next_retry_at <= now),
                )
            )
            backoff_grouped = (
                select(
                    IngestJobItem.media_type,
                    IngestJobItem.tmdb_id,
                    func.min(IngestJobItem.priority).label("min_prio"),
                )
                .where(
                    IngestJobItem.status == "pending",
                    IngestJobItem.next_retry_at.is_not(None),
                    IngestJobItem.next_retry_at > now,
                    ~target_busy,
                    ~runnable_exists_for_backoff,
                )
                .group_by(IngestJobItem.media_type, IngestJobItem.tmdb_id)
                .subquery()
            )
            bk_pool_expr = case((backoff_grouped.c.min_prio <= 1, "fast"), else_="bulk").label("pool")
            for p_name, cnt_v in (
                await session.execute(select(bk_pool_expr, func.count()).group_by(bk_pool_expr))
            ).all():
                pool_summary[str(p_name)]["retry_backoff_targets"] = int(cnt_v or 0)

            claimed_grouped = (
                select(
                    IngestJobItem.media_type,
                    IngestJobItem.tmdb_id,
                    func.min(IngestJobItem.priority).label("min_prio"),
                )
                .where(
                    IngestJobItem.status == "claimed",
                    IngestJobItem.lease_expires_at.is_not(None),
                    IngestJobItem.lease_expires_at > now,
                )
                .group_by(IngestJobItem.media_type, IngestJobItem.tmdb_id)
                .subquery()
            )
            cl_pool_expr = case((claimed_grouped.c.min_prio <= 1, "fast"), else_="bulk").label("pool")
            for p_name, cnt_v in (
                await session.execute(select(cl_pool_expr, func.count()).group_by(cl_pool_expr))
            ).all():
                pool_summary[str(p_name)]["claimed_targets"] = int(cnt_v or 0)

            targets: list[tuple[str, int, int]] = []
            selected_by_pool = {"fast": 0, "bulk": 0}

            if not fair_enabled:
                # 回退开关：旧版全局前 query_limit 选取逻辑
                query_limit = eff_limit if can_wake else raw_batch
                if query_limit > 0:
                    rows_leg = (
                        await session.execute(
                            select(
                                runnable_grouped.c.mt,
                                runnable_grouped.c.tid,
                                runnable_grouped.c.min_prio,
                                runnable_grouped.c.min_id,
                            )
                            .order_by(
                                runnable_grouped.c.min_prio.asc(),
                                runnable_grouped.c.min_id.asc(),
                                runnable_grouped.c.mt.asc(),
                                runnable_grouped.c.tid.asc(),
                            )
                            .limit(query_limit)
                        )
                    ).all()
                    targets = [(str(mt), int(tid), int(prio)) for mt, tid, prio, _ in rows_leg]
            else:
                query_limit = eff_limit if can_wake else raw_batch

                # v1.2.13 T2：Worker 唤醒前同步实时源冷却/操作冷却/爬坡搜索退避，与调度器共用同一套 evaluate_work_gap_readiness 判断；
                # 完全无可执行内容的自动巡检任务直接在数据库更新 next_retry_at 与下次允许时间，不进入本地内存队列空转
                rec_ops_to_sync: dict[str, tuple[str, ...]] = {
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
                rec_cooling_sources: set[str] = set()
                rec_op_cooling_map: dict[tuple[str, str], bool] = {}
                rec_search_ramp_throttled = False
                if can_wake:
                    from app.core.limiter import rate_circuit_manager
                    from app.db.models import ExternalLink, WorkRecheckGap
                    from app.services.gaps import (
                        GAP_STATUS_OPEN,
                        compute_cooling_defer_until,
                        evaluate_work_gap_readiness,
                    )
                    from app.sources.douban import bump_douban_reduction_counter

                    for c_src, c_ops in rec_ops_to_sync.items():
                        await rate_circuit_manager.sync_shared_cooldown_batch(c_src, c_ops)
                        if rate_circuit_manager.is_source_blocked_or_cooling(c_src):
                            rec_cooling_sources.add(c_src)
                        for c_op in c_ops:
                            if rate_circuit_manager.is_source_blocked_or_cooling(c_src, operation=c_op):
                                rec_op_cooling_map[(c_src, c_op)] = True
                    if rate_circuit_manager.coordination_degraded:
                        rec_cooling_sources.add("douban")
                    rec_search_ramp_throttled, _ = rate_circuit_manager.is_search_ramp_throttled("douban")
                    if rec_search_ramp_throttled:
                        rec_op_cooling_map[("douban", "douban_search")] = True

                async def _filter_and_park_pure_cooling_auto_candidates(
                    cand_rows: list[tuple[str, int, int, int]],
                ) -> tuple[set[tuple[str, int]], int]:
                    """对拟唤醒候选批量执行与调度器一致的可执行检查；零可执行自动巡检项留在 DB 等待（不涨 attempt_count）"""
                    if not can_wake or not cand_rows:
                        return set(), 0
                    min_ids = [int(x[3]) for x in cand_rows]
                    item_rows = list(
                        (
                            await session.scalars(
                                select(IngestJobItem).where(IngestJobItem.id.in_(min_ids))
                            )
                        ).all()
                    )
                    auto_by_target: dict[tuple[str, int], dict[str, Any]] = {}
                    for ir in item_rows:
                        sc_d = ir.target_scope if isinstance(ir.target_scope, dict) else {}
                        p_orig = str(sc_d.get("plan_origin") or "").strip().lower()
                        trig = str(sc_d.get("trigger") or "").strip().lower()
                        if str(ir.source_origin or "") == "scheduler_patrol" or p_orig == "auto_patrol":
                            if p_orig != "user_explicit":
                                auto_by_target[(str(ir.media_type), int(ir.tmdb_id))] = {
                                    "trigger": trig,
                                    "scope": sc_d,
                                }
                    if not auto_by_target:
                        return set(), 0

                    auto_tids = sorted({tid for _mt, tid in auto_by_target})
                    work_rows = list(
                        (
                            await session.scalars(
                                select(Work).where(Work.is_demo.is_(False), Work.tmdb_id.in_(auto_tids))
                            )
                        ).all()
                    )
                    work_by_key = {(str(w.media_type), int(w.tmdb_id)): w for w in work_rows if (str(w.media_type), int(w.tmdb_id)) in auto_by_target}
                    if not work_by_key:
                        return set(), 0

                    wids = [int(w.id) for w in work_by_key.values()]
                    open_gaps_by_wid: dict[int, list[WorkRecheckGap]] = {}
                    bound_w_by_wid: dict[int, set[str]] = {}
                    bound_s_by_wid: dict[int, set[tuple[int, str]]] = {}
                    if wids:
                        for gr in (
                            await session.scalars(
                                select(WorkRecheckGap).where(
                                    WorkRecheckGap.work_id.in_(wids),
                                    WorkRecheckGap.status == GAP_STATUS_OPEN,
                                )
                            )
                        ).all():
                            open_gaps_by_wid.setdefault(int(gr.work_id), []).append(gr)
                        for wid_v, sn_v, src_v in (
                            await session.execute(
                                select(ExternalLink.work_id, ExternalLink.season_number, ExternalLink.source).where(
                                    ExternalLink.work_id.in_(wids),
                                    ExternalLink.source.in_(("neodb", "douban", "bangumi")),
                                )
                            )
                        ).all():
                            if int(sn_v) == -1:
                                bound_w_by_wid.setdefault(int(wid_v), set()).add(str(src_v))
                            elif int(sn_v) >= 0:
                                bound_s_by_wid.setdefault(int(wid_v), set()).add((int(sn_v), str(src_v)))

                    parked_keys: set[tuple[str, int]] = set()
                    for t_key, meta_d in auto_by_target.items():
                        w_obj = work_by_key.get(t_key)
                        if w_obj is None:
                            continue
                        is_air = w_obj.work_status in ("returning", "upcoming")
                        trig = meta_d["trigger"]
                        w_open_g = open_gaps_by_wid.get(int(w_obj.id)) or []
                        defer_dt: datetime | None = None
                        defer_reason = ""

                        if is_air:
                            if "tmdb" in rec_cooling_sources:
                                defer_dt = compute_cooling_defer_until(int(w_obj.tmdb_id), {"tmdb"}, now=now)
                                defer_reason = "source_cooling:tmdb"
                        elif w_open_g or bool(w_obj.needs_recheck) or trig == "patrol_recheck":
                            if w_open_g:
                                import hashlib
                                from app.services.gaps import plan_work_gap_schedule

                                w_ty_sig = hashlib.sha256(
                                    f"{w_obj.title or ''}|{w_obj.original_title or ''}|{w_obj.release_year or ''}".encode("utf-8")
                                ).hexdigest()[:24]
                                gap_plan = plan_work_gap_schedule(
                                    w_open_g,
                                    tmdb_id=int(w_obj.tmdb_id),
                                    bound_work_sources=bound_w_by_wid.get(int(w_obj.id)) or set(),
                                    bound_season_sources=bound_s_by_wid.get(int(w_obj.id)) or set(),
                                    cooling_sources=rec_cooling_sources,
                                    op_cooling_map=rec_op_cooling_map,
                                    search_ramp_throttled=rec_search_ramp_throttled,
                                    current_title_year_sig=w_ty_sig,
                                    now=now,
                                )
                                if not gap_plan["has_runnable"] and gap_plan["blocked_gaps"]:
                                    defer_dt = gap_plan["earliest_next_at"]
                                    defer_reason = ",".join(sorted((gap_plan["reasons"] or {}).keys()))[:160] or "all_gaps_blocked"
                                    # 仅对因本轮源/操作冷却受阻的缺口补充自身保护允许时刻，绝不把 7 天映射退避写到其他独立缺口
                                    prot_map = gap_plan["protection_caused_next_at"]
                                    for bg in w_open_g:
                                        bg_key = (str(bg.source), str(bg.resource_kind), int(bg.season_number))
                                        p_dt = prot_map.get(bg_key)
                                        if p_dt is not None:
                                            prev_na = bg.next_allowed_at
                                            if prev_na is not None and prev_na.tzinfo is None:
                                                prev_na = prev_na.replace(tzinfo=timezone.utc)
                                            if prev_na is None or prev_na < p_dt:
                                                bg.next_allowed_at = p_dt
                                                bg.updated_at = now
                        elif trig == "patrol_freshness" and w_obj.sync_status == "ready" and bool(rec_cooling_sources & {"tmdb", "douban"}):
                            defer_dt = compute_cooling_defer_until(int(w_obj.tmdb_id), rec_cooling_sources & {"tmdb", "douban"}, now=now)
                            defer_reason = "freshness_core_cooling"

                        if defer_dt is not None and defer_dt > now:
                            all_pend = list(
                                (
                                    await session.scalars(
                                        select(IngestJobItem).where(
                                            IngestJobItem.media_type == t_key[0],
                                            IngestJobItem.tmdb_id == t_key[1],
                                            IngestJobItem.status == "pending",
                                        )
                                    )
                                ).all()
                            )
                            has_non_auto = any(
                                str(it_p.source_origin or "") != "scheduler_patrol"
                                and str((it_p.target_scope or {}).get("plan_origin") or "") != "auto_patrol"
                                for it_p in all_pend
                            )
                            if has_non_auto:
                                continue
                            for it_p in all_pend:
                                it_p.next_retry_at = defer_dt
                                it_p.error_category = "source_cooling_deferred"
                                it_p.error_message = f"入队前冷却等待 ({defer_reason})"[:500]
                                it_p.updated_at = now
                            prev_nc = w_obj.next_check_at
                            if prev_nc is not None and prev_nc.tzinfo is None:
                                prev_nc = prev_nc.replace(tzinfo=timezone.utc)
                            if w_obj.first_due_at is None and prev_nc is not None and prev_nc <= now:
                                w_obj.first_due_at = prev_nc
                            if prev_nc is None or prev_nc < defer_dt:
                                w_obj.next_check_at = defer_dt
                            parked_keys.add(t_key)
                            bump_douban_reduction_counter("db_prequeue_cooling_parked", 1)

                    return parked_keys, len(parked_keys)

                async def _scan_pool_unqueued(
                    pool_key: str,
                    max_need: int,
                ) -> tuple[list[tuple[str, int, int, tuple[int, int, str, int]]], dict[str, Any]]:
                    """
                    按稳定游标 (min_prio, min_id, mt, tid) 有界扫描指定池（4.1 节修复）：
                    - 精确记录 scanned_unique、scan_complete、last_scanned_cursor、confirmed_unqueued；
                    - 扫描未完成且零命中时由调用方推进游标至 last_scanned_cursor，保证静态集合有界轮次内完整覆盖队尾；
                    - 未扫完时严禁将未检目标误算为“确定未入队”。
                    """
                    start_cur: tuple[int, int, str, int] = (
                        _RECOVERY_STATE["cursors"][pool_key] if can_wake else (-1, 0, "", 0)
                    )
                    if max_need <= 0 or pool_summary[pool_key]["runnable_targets"] <= 0:
                        return [], {
                            "skipped_local_duplicate": 0,
                            "scanned_unique": 0,
                            "scan_complete": True,
                            "last_scanned_cursor": start_cur,
                            "confirmed_unqueued": 0,
                        }
                    pool_cond = (
                        runnable_grouped.c.min_prio <= 1
                        if pool_key == "fast"
                        else runnable_grouped.c.min_prio >= 2
                    )
                    cur = start_cur
                    wrapped = (start_cur == (-1, 0, "", 0))
                    page_sz = min(256, max(64, max_need * 2))
                    collected: list[tuple[str, int, int, tuple[int, int, str, int]]] = []
                    seen_keys: set[tuple[str, int]] = set()
                    dedup_skipped = 0
                    scan_complete = False
                    last_scanned_cursor = start_cur

                    for _page_idx in range(6):
                        if len(collected) >= max_need:
                            break
                        c_prio, c_id, c_mt, c_tid = cur
                        after_cursor = or_(
                            runnable_grouped.c.min_prio > c_prio,
                            and_(runnable_grouped.c.min_prio == c_prio, runnable_grouped.c.min_id > c_id),
                            and_(
                                runnable_grouped.c.min_prio == c_prio,
                                runnable_grouped.c.min_id == c_id,
                                runnable_grouped.c.mt > c_mt,
                            ),
                            and_(
                                runnable_grouped.c.min_prio == c_prio,
                                runnable_grouped.c.min_id == c_id,
                                runnable_grouped.c.mt == c_mt,
                                runnable_grouped.c.tid > c_tid,
                            ),
                        )
                        stmt = select(
                            runnable_grouped.c.mt,
                            runnable_grouped.c.tid,
                            runnable_grouped.c.min_prio,
                            runnable_grouped.c.min_id,
                        ).where(pool_cond, after_cursor)
                        if wrapped and start_cur != (-1, 0, "", 0):
                            s_prio, s_id, s_mt, s_tid = start_cur
                            up_to_start = or_(
                                runnable_grouped.c.min_prio < s_prio,
                                and_(runnable_grouped.c.min_prio == s_prio, runnable_grouped.c.min_id < s_id),
                                and_(
                                    runnable_grouped.c.min_prio == s_prio,
                                    runnable_grouped.c.min_id == s_id,
                                    runnable_grouped.c.mt < s_mt,
                                ),
                                and_(
                                    runnable_grouped.c.min_prio == s_prio,
                                    runnable_grouped.c.min_id == s_id,
                                    runnable_grouped.c.mt == s_mt,
                                    runnable_grouped.c.tid <= s_tid,
                                ),
                            )
                            stmt = stmt.where(up_to_start)

                        stmt = stmt.order_by(
                            runnable_grouped.c.min_prio.asc(),
                            runnable_grouped.c.min_id.asc(),
                            runnable_grouped.c.mt.asc(),
                            runnable_grouped.c.tid.asc(),
                        ).limit(page_sz)
                        rows = (await session.execute(stmt)).all()
                        if not rows:
                            if not wrapped:
                                wrapped = True
                                cur = (-1, 0, "", 0)
                                last_scanned_cursor = cur
                                continue
                            scan_complete = True
                            break

                        page_candidates: list[tuple[str, int, int, int, tuple[int, int, str, int]]] = []
                        for mt_v, tid_v, prio_v, min_id_v in rows:
                            mt_s = str(mt_v)
                            tid_i = int(tid_v)
                            prio_i = int(prio_v)
                            mid_i = int(min_id_v)
                            row_cur = (prio_i, mid_i, mt_s, tid_i)
                            cur = row_cur
                            last_scanned_cursor = row_cur
                            if (mt_s, tid_i) in seen_keys:
                                continue
                            seen_keys.add((mt_s, tid_i))
                            if can_wake and f"ingest_target:{mt_s}:{tid_i}" in local_inflight_keys:
                                dedup_skipped += 1
                                continue
                            page_candidates.append((mt_s, tid_i, prio_i, mid_i, row_cur))

                        parked_set, parked_n = await _filter_and_park_pure_cooling_auto_candidates(
                            [(mt_s, tid_i, prio_i, mid_i) for mt_s, tid_i, prio_i, mid_i, _rc in page_candidates]
                        )
                        if parked_n > 0:
                            pool_summary[pool_key]["cooling_parked"] = int(pool_summary[pool_key].get("cooling_parked", 0)) + parked_n
                            pool_summary[pool_key]["runnable_targets"] = max(0, int(pool_summary[pool_key]["runnable_targets"]) - parked_n)
                            pool_summary[pool_key]["retry_backoff_targets"] = int(pool_summary[pool_key]["retry_backoff_targets"]) + parked_n

                        for mt_s, tid_i, prio_i, _mid_i, row_cur in page_candidates:
                            if (mt_s, tid_i) in parked_set:
                                continue
                            collected.append((mt_s, tid_i, prio_i, row_cur))
                            if len(collected) >= max_need:
                                break

                        if len(collected) >= max_need:
                            break
                        if len(rows) < page_sz:
                            if not wrapped:
                                wrapped = True
                                cur = (-1, 0, "", 0)
                                last_scanned_cursor = cur
                                continue
                            scan_complete = True
                            break

                    return collected, {
                        "skipped_local_duplicate": dedup_skipped,
                        "scanned_unique": len(seen_keys),
                        "scan_complete": scan_complete,
                        "last_scanned_cursor": last_scanned_cursor,
                        "confirmed_unqueued": len(collected),
                    }

                if query_limit > 0:
                    fast_cands, fast_scan = await _scan_pool_unqueued("fast", query_limit)
                    bulk_cands, bulk_scan = await _scan_pool_unqueued("bulk", query_limit)
                    for p_k, s_meta in (("fast", fast_scan), ("bulk", bulk_scan)):
                        pool_summary[p_k]["local_dedup_skipped"] = int(s_meta["skipped_local_duplicate"])
                        pool_summary[p_k]["scanned_unique"] = int(s_meta["scanned_unique"])
                        pool_summary[p_k]["scan_complete"] = bool(s_meta["scan_complete"])
                        pool_summary[p_k]["confirmed_unqueued"] = int(s_meta["confirmed_unqueued"])

                    take_f, take_b = _compute_fair_pool_quotas(
                        query_limit,
                        len(fast_cands),
                        len(bulk_cands),
                        fast_oldest_wait=int(pool_summary["fast"]["oldest_wait_seconds"]),
                        bulk_oldest_wait=int(pool_summary["bulk"]["oldest_wait_seconds"]),
                    )
                    chosen_f = fast_cands[:take_f]
                    chosen_b = bulk_cands[:take_b]
                    if can_wake:
                        for p_k, chosen_list, s_meta in (
                            ("fast", chosen_f, fast_scan),
                            ("bulk", chosen_b, bulk_scan),
                        ):
                            if chosen_list:
                                # 仅推进至最后一个实际选中项游标，确保未选中的候选下轮紧接扫描不丢项
                                _RECOVERY_STATE["cursors"][p_k] = chosen_list[-1][3]
                            elif not s_meta["scan_complete"] and s_meta["scanned_unique"] > 0:
                                # 关键修复（4.1 节）：零命中且未扫完时必须推进游标，确保有界轮次内覆盖队尾
                                _RECOVERY_STATE["cursors"][p_k] = s_meta["last_scanned_cursor"]
                            elif s_meta["scan_complete"] and s_meta["confirmed_unqueued"] == 0:
                                _RECOVERY_STATE["cursors"][p_k] = (-1, 0, "", 0)
                            pool_summary[p_k]["last_scanned_cursor"] = list(_RECOVERY_STATE["cursors"][p_k])
                    selected_by_pool["fast"] = len(chosen_f)
                    selected_by_pool["bulk"] = len(chosen_b)
                    targets = [(mt, tid, prio) for mt, tid, prio, _ in (chosen_f + chosen_b)]

            await session.commit()
            return (
                reconciled_legacy,
                reclaimed_leases,
                exhausted_leases,
                targets,
                {
                    "fair_enabled": fair_enabled,
                    "budget": eff_limit if can_wake else raw_batch,
                    "local_available_capacity": local_cap,
                    "pools": pool_summary,
                    "selected_by_pool": selected_by_pool,
                },
            )

    reconciled_legacy, reclaimed_leases, exhausted_leases, targets, diag_info = await _run_db_write_with_retry(_recover_tx)

    enqueued = 0
    enqueued_by_pool = {"fast": 0, "bulk": 0}
    enqueue_rejected_by_pool = {"fast": 0, "bulk": 0}
    enqueue_rejected_reason = ""
    if can_wake and targets:
        for mt, tid, prio_int in targets:
            if enqueued >= eff_limit:
                enqueue_rejected_reason = enqueue_rejected_reason or "budget_reached"
                break
            try:
                prio_enum = TaskPriority(prio_int)
            except ValueError:
                prio_enum = TaskPriority.BULK_IMPORT
            p_key = "fast" if prio_enum <= TaskPriority.AIRING_HIGH else "bulk"
            ok = await task_queue.enqueue(
                "ingest_target",
                {"media_type": mt, "tmdb_id": int(tid)},
                priority=prio_enum,
                dedup_key=f"ingest_target:{mt}:{int(tid)}",
                require_running=True,
            )
            if ok:
                enqueued += 1
                enqueued_by_pool[p_key] += 1
            else:
                enqueue_rejected_by_pool[p_key] += 1
                enqueue_rejected_reason = enqueue_rejected_reason or "dedup_or_queue_full"

    pools_meta = diag_info["pools"]
    total_runnable_db = int(pools_meta["fast"]["runnable_targets"]) + int(pools_meta["bulk"]["runnable_targets"])
    stall_reason = ""
    if can_wake:
        q_now = task_queue.status()
        pools_meta["fast"]["local_queued"] = int(q_now["fast_queue_size"])
        pools_meta["bulk"]["local_queued"] = int(q_now["bulk_queue_size"])
        pools_meta["fast"]["woken_this_round"] = enqueued_by_pool["fast"]
        pools_meta["bulk"]["woken_this_round"] = enqueued_by_pool["bulk"]
        pools_meta["fast"]["enqueue_rejected"] = enqueue_rejected_by_pool["fast"]
        pools_meta["bulk"]["enqueue_rejected"] = enqueue_rejected_by_pool["bulk"]
        pools_meta["fast"]["completed_total"] = int(q_now["pool_stats"]["fast"]["completed"])
        pools_meta["bulk"]["completed_total"] = int(q_now["pool_stats"]["bulk"]["completed"])

        confirmed_fast = int(pools_meta["fast"].get("confirmed_unqueued", 0))
        confirmed_bulk = int(pools_meta["bulk"].get("confirmed_unqueued", 0))
        fast_complete = bool(pools_meta["fast"].get("scan_complete", True))
        bulk_complete = bool(pools_meta["bulk"].get("scan_complete", True))
        now_m = time.monotonic()
        warn_ts = _RECOVERY_STATE["last_warn_monotonic"]
        inc_streak = _RECOVERY_STATE["incomplete_cycle_streak"]

        for p_k, p_comp, p_conf in (("fast", fast_complete, confirmed_fast), ("bulk", bulk_complete, confirmed_bulk)):
            if (not p_comp) and p_conf == 0 and int(pools_meta[p_k]["runnable_targets"]) > 0:
                inc_streak[p_k] = int(inc_streak.get(p_k, 0)) + 1
            else:
                inc_streak[p_k] = 0

        # 关键修复（4.1 节）：仅当“已确证有未入队候选 (confirmed_unqueued > 0)”且有本地容量却连续两轮实际投递失败才告警
        if local_cap > 0 and (confirmed_fast + confirmed_bulk) > 0 and enqueued == 0:
            _RECOVERY_STATE["zero_wake_streak"] = int(_RECOVERY_STATE["zero_wake_streak"]) + 1
            if _RECOVERY_STATE["zero_wake_streak"] >= 2:
                stall_reason = "runnable_candidates_and_capacity_present_but_zero_woken"
                if (now_m - float(warn_ts.get("zero_wake", 0.0))) >= 60.0:
                    warn_ts["zero_wake"] = now_m
                    logger.warning(
                        "队列连续 %d 轮确证未入队候选投递失败: cap=%d rejected_reason=%s pools=%s",
                        _RECOVERY_STATE["zero_wake_streak"],
                        local_cap,
                        enqueue_rejected_reason or "unknown",
                        pools_meta,
                    )
        else:
            _RECOVERY_STATE["zero_wake_streak"] = 0
            if local_cap <= 0 and total_runnable_db > 0:
                stall_reason = "local_queue_capacity_full"
            elif total_runnable_db > 0 and enqueued == 0:
                if (not fast_complete) or (not bulk_complete):
                    stall_reason = "scan_pending_continuation"
                    if max(inc_streak["fast"], inc_streak["bulk"]) >= 6:
                        stall_reason = "scan_cycle_incomplete_slow"
                        if (now_m - float(warn_ts.get("incomplete_cycle", 0.0))) >= 120.0:
                            warn_ts["incomplete_cycle"] = now_m
                            logger.warning(
                                "队列有界续扫连续多轮未走完一圈: streaks=%s cap=%d pools=%s",
                                inc_streak,
                                local_cap,
                                pools_meta,
                            )
                else:
                    stall_reason = "all_runnable_already_queued_locally"

        if local_cap > 0 and confirmed_bulk > 0 and enqueued_by_pool["bulk"] == 0:
            _RECOVERY_STATE["bulk_zero_wake_streak"] = int(_RECOVERY_STATE["bulk_zero_wake_streak"]) + 1
            if _RECOVERY_STATE["bulk_zero_wake_streak"] >= 2:
                stall_reason = stall_reason or "bulk_starvation_two_rounds"
                if (now_m - float(warn_ts.get("bulk_starve", 0.0))) >= 60.0:
                    warn_ts["bulk_starve"] = now_m
                    logger.warning(
                        "批量池连续 %d 轮存在确证未入队候选与容量却零唤醒: cap=%d bulk=%s",
                        _RECOVERY_STATE["bulk_zero_wake_streak"],
                        local_cap,
                        pools_meta["bulk"],
                    )
        else:
            _RECOVERY_STATE["bulk_zero_wake_streak"] = 0

        _RECOVERY_STATE["last_stall_reason"] = stall_reason
        task_queue.update_recovery_metrics(
            {
                "fair_enabled": diag_info["fair_enabled"],
                "budget": diag_info["budget"],
                "enqueued_by_pool": enqueued_by_pool,
                "enqueue_rejected_reason": enqueue_rejected_reason,
                "pools": pools_meta,
                "stall_reason": stall_reason,
                "zero_wake_streak": _RECOVERY_STATE["zero_wake_streak"],
                "bulk_zero_wake_streak": _RECOVERY_STATE["bulk_zero_wake_streak"],
                "incomplete_cycle_streak": dict(inc_streak),
            }
        )

    pending_targets_out = len(targets) if (not can_wake or targets) else total_runnable_db
    return {
        "reconciled_legacy_jobs": reconciled_legacy,
        "reclaimed_leases": reclaimed_leases,
        "exhausted_leases": exhausted_leases,
        "pending_targets": len(targets) if not can_wake else (len(targets) if len(targets) > 0 else 0),
        "runnable_targets_total": total_runnable_db,
        "enqueued": enqueued,
        "enqueued_by_pool": enqueued_by_pool,
        "pools": pools_meta,
        "stall_reason": stall_reason,
    }


async def reconcile_orphaned_enriching_works(
    session: AsyncSession,
    *,
    min_age_seconds: int = 300,
    enqueue: bool = False,
    limit: int = 500,
) -> dict[str, Any]:
    """
    升级前只读对账与精准补投：
    找出长期处于 sync_status='enriching'、next_check_at IS NULL 且无活跃 IngestJobItem 的孤儿作品；
    默认只读返回清单；enqueue=True 时按 (media_type, tmdb_id) 去重补投持久化补齐任务，避免重跑全库。
    """
    now = utcnow()
    cutoff = now - timedelta(seconds=max(0, int(min_age_seconds)))
    has_active_item = exists(
        select(1).where(
            IngestJobItem.media_type == Work.media_type,
            IngestJobItem.tmdb_id == Work.tmdb_id,
            IngestJobItem.status.in_(("pending", "claimed")),
        )
    )
    rows = list(
        (
            await session.scalars(
                select(Work)
                .where(
                    Work.is_demo.is_(False),
                    Work.sync_status == "enriching",
                    Work.next_check_at.is_(None),
                    or_(Work.last_synced_at.is_(None), Work.last_synced_at <= cutoff),
                    ~has_active_item,
                )
                .order_by(Work.id.asc())
                .limit(max(1, int(limit)))
            )
        ).all()
    )
    orphans = [
        {
            "work_id": int(w.id),
            "media_type": w.media_type,
            "tmdb_id": int(w.tmdb_id),
            "title": w.title,
            "sync_status": w.sync_status,
            "last_synced_at": w.last_synced_at.isoformat() if w.last_synced_at else None,
        }
        for w in rows
    ]
    enqueued_res: dict[str, Any] | None = None
    if enqueue and orphans:
        enqueued_res = await enqueue_system_enrich_in_tx(
            session,
            items=[(o["media_type"], o["tmdb_id"]) for o in orphans],
            source_origin="orphan_reconcile",
            priority="high",
            job_name=f"孤儿作品对账补投 ({len(orphans)}部)",
        )
        await session.commit()
        await wake_local_worker_if_running(
            [(mt, tid, TaskPriority.AIRING_HIGH) for mt, tid in enqueued_res["targets"]]
        )

    return {
        "orphan_count": len(orphans),
        "min_age_seconds": max(0, int(min_age_seconds)),
        "applied": bool(enqueue and orphans),
        "job_id": enqueued_res["job_id"] if enqueued_res else None,
        "persisted_count": enqueued_res["persisted_count"] if enqueued_res else 0,
        "orphans": orphans,
    }


def _build_job_summary_dict(
    job: IngestJob,
    counts: dict[str, int],
    *,
    include_failed_summary: bool = True,
) -> dict[str, Any]:
    return {
        "id": job.id,
        "job_id": job.id,
        "job_name": job.job_name,
        "job_kind": getattr(job, "job_kind", "user_batch") or "user_batch",
        "media_type": job.media_type,
        "source_format": job.source_format,
        "priority": job.priority,
        "status": job.status,
        "needs_reconciliation": bool(job.needs_reconciliation),
        "submitted_count": int(job.submitted_count or job.total_count),
        "duplicate_count": int(job.duplicate_count or 0),
        "skipped_count": int(job.skipped_count or 0),
        "total_count": int(job.total_count),
        "processed_count": int(job.processed_count),
        "success_count": int(job.success_count),
        "partial_count": int(job.partial_count or 0),
        "failed_count": int(job.failed_count),
        "item_skipped_count": counts.get("skipped", 0),
        "pending_count": counts.get("pending", 0),
        "running_count": counts.get("claimed", 0),
        "failed_items": (job.failed_items or [])[:50] if include_failed_summary else [],
        "created_at": job.created_at.isoformat(),
        "updated_at": job.updated_at.isoformat() if job.updated_at else job.created_at.isoformat(),
        "finished_at": job.finished_at.isoformat() if job.finished_at else None,
    }


async def serialize_ingest_jobs_batch(
    session: AsyncSession,
    jobs: list[IngestJob],
    *,
    include_failed_summary: bool = False,
) -> list[dict[str, Any]]:
    """批量聚合任务列表状态计数（1 次 GROUP BY 查询替代 N+1，默认列表不搬运大段异常数组）"""
    if not jobs:
        return []
    job_ids = [int(j.id) for j in jobs]
    rows = (
        await session.execute(
            select(IngestJobItem.job_id, IngestJobItem.status, func.count(IngestJobItem.id))
            .where(IngestJobItem.job_id.in_(job_ids))
            .group_by(IngestJobItem.job_id, IngestJobItem.status)
        )
    ).all()
    counts_by_job: dict[int, dict[str, int]] = {}
    for jid, st, cnt in rows:
        counts_by_job.setdefault(int(jid), {})[str(st)] = int(cnt or 0)
    return [
        _build_job_summary_dict(j, counts_by_job.get(int(j.id), {}), include_failed_summary=include_failed_summary)
        for j in jobs
    ]


async def list_ingest_job_items_paginated(
    session: AsyncSession,
    job_id: int,
    *,
    status: str = "all",
    error_category: str | None = None,
    after_id: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """按自增主键稳定游标分页查询任意导入任务明细（支持第 201+ 条异常检索与批次结束后长期留痕）"""
    job = await session.get(IngestJob, job_id)
    if job is None:
        raise ValueError(f"导入任务 #{job_id} 不存在")

    safe_limit = max(1, min(int(limit), 200))
    conds = [IngestJobItem.job_id == job_id]
    st_clean = (status or "all").strip().lower()
    if st_clean == "issues":
        conds.append(IngestJobItem.status.in_(("failed", "partial")))
    elif st_clean in ("pending", "claimed", "succeeded", "partial", "failed", "skipped"):
        conds.append(IngestJobItem.status == st_clean)
    if error_category and error_category.strip():
        conds.append(IngestJobItem.error_category == error_category.strip())

    total_matching = int(
        await session.scalar(select(func.count(IngestJobItem.id)).where(*conds)) or 0
    )

    page_conds = list(conds)
    if after_id > 0:
        page_conds.append(IngestJobItem.id > int(after_id))

    rows = list(
        (
            await session.scalars(
                select(IngestJobItem)
                .where(*page_conds)
                .order_by(IngestJobItem.id.asc())
                .limit(safe_limit + 1)
            )
        ).all()
    )
    has_more = len(rows) > safe_limit
    page_rows = rows[:safe_limit]

    # 批量检查对应作品当前是否已存在本地资料库（避免把已有骨架/已补回的条目误认为完全未入库）
    work_map: dict[tuple[str, int], dict[str, Any]] = {}
    if page_rows:
        tids = sorted({int(it.tmdb_id) for it in page_rows})
        w_rows = (
            await session.execute(
                select(Work.id, Work.media_type, Work.tmdb_id, Work.title, Work.sync_status, Work.needs_recheck)
                .where(Work.tmdb_id.in_(tids))
            )
        ).all()
        for wid, wmt, wtid, wtitle, wst, wrecheck in w_rows:
            work_map[(str(wmt), int(wtid))] = {
                "work_id": int(wid),
                "title": wtitle or "",
                "sync_status": wst or "",
                "needs_recheck": bool(wrecheck),
            }

    items_out: list[dict[str, Any]] = []
    for it in page_rows:
        w_info = work_map.get((str(it.media_type), int(it.tmdb_id)))
        items_out.append(
            {
                "id": int(it.id),
                "media_type": it.media_type,
                "tmdb_id": int(it.tmdb_id),
                "source_origin": getattr(it, "source_origin", "batch_import"),
                "status": it.status,
                "attempt_count": int(it.attempt_count),
                "max_attempts": int(it.max_attempts),
                "next_retry_at": it.next_retry_at.isoformat() if it.next_retry_at else None,
                "error_category": it.error_category or "",
                "error_message": redact_sensitive_text(it.error_message or "")[:400],
                "failed_seasons_by_source": it.failed_seasons_by_source or {},
                "result_summary": it.result_summary or {},
                "has_local_work": w_info is not None,
                "local_work": w_info,
                "updated_at": it.updated_at.isoformat() if it.updated_at else None,
                "finished_at": it.finished_at.isoformat() if it.finished_at else None,
            }
        )

    next_after_id = int(page_rows[-1].id) if page_rows else int(after_id)
    return {
        "job_id": int(job.id),
        "job_name": job.job_name,
        "job_status": job.status,
        "snapshot_at": utcnow().isoformat(),
        "status_filter": st_clean,
        "error_category_filter": error_category or "",
        "total_matching": total_matching,
        "limit": safe_limit,
        "has_more": has_more,
        "next_after_id": next_after_id if has_more else None,
        "items": items_out,
    }


async def preview_or_retry_job_items(
    session: AsyncSession,
    job_id: int,
    *,
    statuses: tuple[str, ...] = ("failed", "partial"),
    item_ids: list[int] | None = None,
    apply: bool = False,
    idempotency_key: str | None = None,
    include_confirmed_404: bool = False,
) -> dict[str, Any]:
    """
    安全预览或幂等重试导入批次的失败/部分完成项：
    - 保留原批次历史结果不变，提交时创建关联新批次；
    - 自动跳过已在队列中（pending/claimed）或已完整就绪的作品；
    - 批量重试默认排除已确认的 TMDB 主详情 404（仅单项复核或显式确认允许）；
    - 携带同一 idempotency_key 的重复请求返回首次创建的新批次 ID，绝不重复建批。
    """
    job = await session.get(IngestJob, job_id)
    if job is None:
        raise ValueError(f"导入任务 #{job_id} 不存在")

    idem_clean = (idempotency_key or "").strip()[:128]
    idem_state_key = "ingest_retry_idempotency"
    if apply and idem_clean:
        idem_map = dict(await get_setting_value(session, idem_state_key) or {})
        prev_rec = idem_map.get(idem_clean)
        if isinstance(prev_rec, dict) and prev_rec.get("new_job_id"):
            return {
                "ok": True,
                "applied": True,
                "idempotent_replay": True,
                "source_job_id": int(job.id),
                "new_job_id": int(prev_rec["new_job_id"]),
                "enqueued": int(prev_rec.get("enqueued") or 0),
                "preview": prev_rec.get("preview") or {},
            }

    stmt = select(IngestJobItem).where(IngestJobItem.job_id == job_id)
    if item_ids:
        clean_ids = [int(x) for x in item_ids if isinstance(x, int) and x > 0]
        if not clean_ids:
            return {"ok": True, "applied": False, "source_job_id": int(job.id), "retryable_count": 0, "preview": {}}
        stmt = stmt.where(IngestJobItem.id.in_(clean_ids))
    else:
        valid_st = [s for s in statuses if s in ("failed", "partial")]
        if not valid_st:
            valid_st = ["failed", "partial"]
        stmt = stmt.where(IngestJobItem.status.in_(valid_st))

    cand_rows = list((await session.scalars(stmt.order_by(IngestJobItem.id.asc()))).all())
    if not cand_rows:
        return {
            "ok": True,
            "applied": False,
            "source_job_id": int(job.id),
            "new_job_id": None,
            "enqueued": 0,
            "preview": {
                "total_candidates": 0,
                "retryable_count": 0,
                "already_active_count": 0,
                "already_recovered_count": 0,
                "confirmed_404_skipped_count": 0,
            },
        }

    cand_tids = sorted({int(r.tmdb_id) for r in cand_rows})
    active_pairs: set[tuple[str, int]] = set()
    ready_pairs: set[tuple[str, int]] = set()
    for i in range(0, len(cand_tids), 500):
        chunk = cand_tids[i : i + 500]
        act_rows = (
            await session.execute(
                select(IngestJobItem.media_type, IngestJobItem.tmdb_id)
                .where(IngestJobItem.tmdb_id.in_(chunk), IngestJobItem.status.in_(("pending", "claimed")))
                .distinct()
            )
        ).all()
        for mt, tid in act_rows:
            active_pairs.add((str(mt), int(tid)))
        w_rows = (
            await session.execute(
                select(Work.media_type, Work.tmdb_id)
                .where(Work.tmdb_id.in_(chunk), Work.sync_status == "ready", Work.needs_recheck.is_(False))
            )
        ).all()
        for mt, tid in w_rows:
            ready_pairs.add((str(mt), int(tid)))

    allow_404 = bool(include_confirmed_404 or (item_ids and len(item_ids) == 1))
    retry_targets: list[tuple[str, int]] = []
    seen_targets: set[tuple[str, int]] = set()
    already_active_count = 0
    already_recovered_count = 0
    confirmed_404_skipped_count = 0

    for it in cand_rows:
        pair = (str(it.media_type), int(it.tmdb_id))
        if pair in seen_targets:
            continue
        seen_targets.add(pair)
        if pair in active_pairs:
            already_active_count += 1
            continue
        if pair in ready_pairs and not item_ids:
            already_recovered_count += 1
            continue
        rs = it.result_summary if isinstance(it.result_summary, dict) else {}
        is_confirmed_tmdb_404 = (
            it.status == "failed"
            and it.error_category == "not_found"
            and rs.get("error_source") == "tmdb"
            and rs.get("http_status") == 404
        )
        if is_confirmed_tmdb_404 and not allow_404:
            confirmed_404_skipped_count += 1
            continue
        retry_targets.append(pair)

    preview = {
        "total_candidates": len(seen_targets),
        "retryable_count": len(retry_targets),
        "already_active_count": already_active_count,
        "already_recovered_count": already_recovered_count,
        "confirmed_404_skipped_count": confirmed_404_skipped_count,
    }
    if not apply or not retry_targets:
        return {
            "ok": True,
            "applied": False,
            "idempotent_replay": False,
            "source_job_id": int(job.id),
            "new_job_id": None,
            "enqueued": 0,
            "preview": preview,
        }

    created = await create_ingest_job_in_tx(
        session,
        job_name=f"重试任务 #{job.id} 异常项 ({len(retry_targets)} 部)",
        source_format="retry",
        items=retry_targets,
        priority="bulk",
        submitted_count=len(retry_targets),
        source_origin=f"retry_job_{job.id}",
    )
    wake_targets = created.pop("_wake_targets", [])
    if idem_clean:
        idem_map = dict(await get_setting_value(session, idem_state_key) or {})
        idem_map[idem_clean] = {
            "source_job_id": int(job.id),
            "new_job_id": int(created["job_id"]),
            "enqueued": int(created["enqueued"]),
            "preview": preview,
            "ts": utcnow().isoformat(),
        }
        if len(idem_map) > 200:
            for old_k in list(idem_map.keys())[: len(idem_map) - 150]:
                idem_map.pop(old_k, None)
        await set_setting_value(session, idem_state_key, idem_map)
    await session.commit()
    if wake_targets:
        await wake_local_worker_if_running(wake_targets)
    return {
        "ok": True,
        "applied": True,
        "idempotent_replay": False,
        "source_job_id": int(job.id),
        "new_job_id": int(created["job_id"]),
        "enqueued": int(created["enqueued"]),
        "preview": preview,
    }


async def serialize_ingest_job(
    session: AsyncSession,
    job: IngestJob,
    *,
    include_items: bool = False,
    items_limit: int = 200,
) -> dict[str, Any]:
    counts_rows = (
        await session.execute(
            select(IngestJobItem.status, func.count(IngestJobItem.id))
            .where(IngestJobItem.job_id == job.id)
            .group_by(IngestJobItem.status)
        )
    ).all()
    counts = {str(st): int(cnt) for st, cnt in counts_rows}
    payload = _build_job_summary_dict(job, counts, include_failed_summary=True)

    if include_items:
        item_rows = list(
            (
                await session.scalars(
                    select(IngestJobItem)
                    .where(IngestJobItem.job_id == job.id)
                    .order_by(IngestJobItem.id.asc())
                    .limit(max(1, min(items_limit, 1000)))
                )
            ).all()
        )
        payload["items"] = [
            {
                "id": it.id,
                "media_type": it.media_type,
                "tmdb_id": it.tmdb_id,
                "source_origin": getattr(it, "source_origin", "batch_import"),
                "status": it.status,
                "attempt_count": it.attempt_count,
                "max_attempts": it.max_attempts,
                "lease_generation": int(getattr(it, "lease_generation", 0) or 0),
                "next_retry_at": it.next_retry_at.isoformat() if it.next_retry_at else None,
                "lease_expires_at": it.lease_expires_at.isoformat() if it.lease_expires_at else None,
                "error_category": it.error_category,
                "error_message": it.error_message,
                "failed_seasons_by_source": it.failed_seasons_by_source or {},
                "result_summary": it.result_summary or {},
                "updated_at": it.updated_at.isoformat() if it.updated_at else None,
                "finished_at": it.finished_at.isoformat() if it.finished_at else None,
            }
            for it in item_rows
        ]
    return payload


async def deduplicate_pending_user_jobs(session: AsyncSession) -> dict[str, Any]:
    """
    清理活跃用户导入批次（queued / running）之间的跨任务重复排队项：
    - 按任务创建先后顺序（job_id ASC）保留每个 (media_type, tmdb_id) 最早的一条活跃记录；
    - 后续任务中重复的 pending 记录安全移除并计入该任务的 duplicate_count，绝不触碰正在执行的 claimed 租约；
    - 重新核算所有受影响任务的计数与状态（若某重复任务剩余待处理为 0 则立即归档为 completed）。
    """
    active_jobs = list(
        (
            await session.scalars(
                select(IngestJob)
                .where(
                    IngestJob.job_kind == "user_batch",
                    IngestJob.status.in_(("queued", "running")),
                )
                .order_by(IngestJob.id.asc())
            )
        ).all()
    )
    if len(active_jobs) <= 1:
        return {"ok": True, "removed_pending_items": 0, "affected_jobs": []}

    job_ids = [int(j.id) for j in active_jobs]
    active_items = (
        await session.execute(
            select(
                IngestJobItem.id,
                IngestJobItem.job_id,
                IngestJobItem.media_type,
                IngestJobItem.tmdb_id,
                IngestJobItem.status,
            )
            .where(
                IngestJobItem.job_id.in_(job_ids),
                IngestJobItem.status.in_(("pending", "claimed")),
            )
            .order_by(IngestJobItem.job_id.asc(), IngestJobItem.id.asc())
        )
    ).all()

    seen_targets: set[tuple[str, int]] = set()
    dup_item_ids: list[int] = []
    removed_per_job: dict[int, int] = {}

    # 第一遍先把所有正在执行的 claimed 目标占住，避免误留新任务删旧任务
    for _iid, _jid, mt, tid, st in active_items:
        if st == "claimed":
            seen_targets.add((str(mt), int(tid)))

    for iid, jid, mt, tid, st in active_items:
        if st != "pending":
            continue
        key = (str(mt), int(tid))
        if key in seen_targets:
            dup_item_ids.append(int(iid))
            removed_per_job[int(jid)] = removed_per_job.get(int(jid), 0) + 1
        else:
            seen_targets.add(key)

    if not dup_item_ids:
        return {"ok": True, "removed_pending_items": 0, "affected_jobs": []}

    total_removed = 0
    for i in range(0, len(dup_item_ids), 500):
        chunk = dup_item_ids[i : i + 500]
        res = await session.execute(
            delete(IngestJobItem).where(
                IngestJobItem.id.in_(chunk),
                IngestJobItem.status == "pending",
            )
        )
        total_removed += int(res.rowcount or 0)

    now = utcnow()
    job_map = {int(j.id): j for j in active_jobs}
    for jid, rm_cnt in sorted(removed_per_job.items()):
        job = job_map.get(jid)
        if job is None:
            continue
        job.duplicate_count = int(job.duplicate_count or 0) + rm_cnt
        remaining_total = int(
            await session.scalar(select(func.count(IngestJobItem.id)).where(IngestJobItem.job_id == jid)) or 0
        )
        if remaining_total == 0:
            job.total_count = 0
            job.processed_count = 0
            job.status = "completed"
            job.finished_at = now
            job.updated_at = now
        else:
            await recompute_ingest_job_summary(session, jid)

    await session.commit()
    return {
        "ok": True,
        "removed_pending_items": total_removed,
        "affected_jobs": sorted(removed_per_job.keys()),
    }


async def cancel_pending_ingest_job(session: AsyncSession, job_id: int) -> dict[str, Any]:
    """取消指定导入任务尚未开始的所有 pending 明细（保留已完成的成果与正在执行的活跃租约）"""
    job = await session.get(IngestJob, job_id)
    if job is None:
        raise ValueError(f"导入任务 #{job_id} 不存在")

    res = await session.execute(
        delete(IngestJobItem).where(
            IngestJobItem.job_id == job_id,
            IngestJobItem.status == "pending",
        )
    )
    cancelled_cnt = int(res.rowcount or 0)
    job.skipped_count = int(job.skipped_count or 0) + cancelled_cnt

    remaining_total = int(
        await session.scalar(select(func.count(IngestJobItem.id)).where(IngestJobItem.job_id == job_id)) or 0
    )
    now = utcnow()
    if remaining_total == 0:
        job.total_count = 0
        job.processed_count = 0
        job.status = "completed"
        job.finished_at = now
        job.updated_at = now
    else:
        await recompute_ingest_job_summary(session, job_id)

    await session.commit()
    return {
        "ok": True,
        "job_id": int(job.id),
        "cancelled_pending_items": cancelled_cnt,
        "status": job.status,
    }

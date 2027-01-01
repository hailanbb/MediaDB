from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import re
import time
from typing import Any, Awaitable, Callable
import uuid
import weakref

import httpx
from sqlalchemy import and_, case, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import redact_sensitive_text
from app.core.queue import TaskPriority, task_queue
from app.db.init_db import ALLOWED_SOURCES, build_default_runtime_config, build_default_sources_config, get_setting_value, set_setting_value
from app.db.models import (
    EmbyGateDecisionReceipt,
    EmbyScanRun,
    EmbyStagedCandidate,
    IngestJob,
    IngestJobItem,
    ServiceHeartbeat,
    Work,
    utcnow,
)
from app.sources.base import is_source_enabled
from app.sources.tmdb import TMDBClient

IMDB_NOT_FOUND_TTL_DAYS = 7
TMDB_404_QUARANTINE_DAYS = 30
OTHER_FAILURE_QUARANTINE_HOURS = 24
_EMBY_SYNC_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()


def _get_emby_sync_lock() -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = _EMBY_SYNC_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _EMBY_SYNC_LOCKS[loop] = lock
    return lock


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (ValueError, TypeError):
        return None

PATH_TMDB_RE = re.compile(r"(?:tmdbid|tmdb)[\s:=\-_]+(\d{1,9})\b", re.IGNORECASE)
PATH_IMDB_RE = re.compile(r"\b(tt\d{6,10})\b", re.IGNORECASE)

NON_VIDEO_COLLECTION_TYPES = {
    "music",
    "books",
    "audiobooks",
    "photos",
    "homevideos",
    "playlists",
    "boxsets",
    "musicvideos",
    "trailers",
    "games",
    "livetv",
}


def normalize_emby_base_url(raw_url: str) -> str:
    """规范化用户粘贴的 Emby 地址（自动剥离 /web/index.html 或末尾 /emby）"""
    u = (raw_url or "").strip()
    if not u:
        return ""
    if "/web/" in u.lower():
        idx = u.lower().find("/web/")
        u = u[:idx]
    elif u.lower().endswith("/web"):
        u = u[:-4]
    u = u.rstrip("/")
    if u.lower().endswith("/emby"):
        u = u[:-5].rstrip("/")
    return u


class EmbyClient:
    """Emby Server 标准 REST API 只读客户端（媒体库枚举 + 顶层 Movie/Series 极速分页扫描）"""

    def __init__(self, base_url: str, api_key: str, timeout: float = 20.0) -> None:
        self.base_url = normalize_emby_base_url(base_url)
        self.api_key = (api_key or "").strip()
        self.timeout = timeout
        self.last_library_fetch_meta: dict[str, dict[str, Any]] = {}
        if not self.base_url:
            raise ValueError("尚未配置 Emby 服务器地址")
        if not self.api_key:
            raise ValueError("尚未配置 Emby API Key")

    def _headers(self) -> dict[str, str]:
        return {
            "Accept": "application/json",
            "X-Emby-Token": self.api_key,
        }

    async def _get_json(self, client: httpx.AsyncClient, path: str, params: dict[str, Any] | None = None) -> Any:
        q = {"api_key": self.api_key, **(params or {})}
        # 优先标准 /emby/... 前缀，若反向代理剥离了 /emby 则回退根路径
        candidates = [f"{self.base_url}/emby/{path.lstrip('/')}", f"{self.base_url}/{path.lstrip('/')}"]
        last_err = ""
        for idx, url in enumerate(candidates):
            resp = await client.get(url, params=q, headers=self._headers())
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code in (401, 403):
                raise RuntimeError(f"Emby API Key 鉴权失败 (HTTP {resp.status_code})")
            if resp.status_code == 404 and idx == 0:
                continue
            last_err = f"HTTP {resp.status_code}: {(resp.text or '')[:160]}"
            break
        raise RuntimeError(f"请求 Emby 接口 {path} 失败: {last_err or 'HTTP 404'}")

    async def fetch_system_info(self) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
            info = await self._get_json(client, "/System/Info")
            if not isinstance(info, dict):
                raise RuntimeError("Emby 返回了非预期的系统信息格式")
            return {
                "server_name": info.get("ServerName") or "Emby Server",
                "version": info.get("Version") or "",
                "id": info.get("Id") or "",
                "operating_system": info.get("OperatingSystemDisplayName") or info.get("OperatingSystem") or "",
            }

    async def fetch_libraries(self) -> list[dict[str, Any]]:
        async with httpx.AsyncClient(timeout=12.0, follow_redirects=True) as client:
            raw = await self._get_json(client, "/Library/VirtualFolders")
            if not isinstance(raw, list):
                return []
            libraries: list[dict[str, Any]] = []
            for folder in raw:
                if not isinstance(folder, dict):
                    continue
                item_id = str(folder.get("ItemId") or folder.get("Id") or folder.get("Guid") or "").strip()
                if not item_id:
                    continue
                ctype = str(folder.get("CollectionType") or "mixed").strip().lower()
                libraries.append({
                    "id": item_id,
                    "name": str(folder.get("Name") or f"Library-{item_id}"),
                    "collection_type": ctype,
                    "locations": list(folder.get("Locations") or []),
                    "recommended": ctype not in NON_VIDEO_COLLECTION_TYPES,
                })
            return libraries

    async def fetch_top_level_items(
        self,
        parent_ids: list[str] | None = None,
        page_size: int = 500,
    ) -> list[dict[str, Any]]:
        """
        极速分页拉取顶层 Movie 与 Series（绝不拉 Season / Episode）：
        - 2 万部作品仅需 ~40 次轻量 JSON 请求；
        - 关闭 Images 与 UserData 字段，对 Emby 零性能负担。
        """
        seen_emby_map: dict[str, dict[str, Any]] = {}
        collected: list[dict[str, Any]] = []
        self.last_library_fetch_meta = {}
        t_pag0 = time.perf_counter()
        total_pages_fetched = 0
        per_library_ms: dict[str, float] = {}

        scopes: list[str | None] = list(parent_ids) if parent_ids else [None]
        lib_errors: list[Exception] = []
        succeeded_libs = 0
        async with httpx.AsyncClient(timeout=self.timeout, follow_redirects=True) as client:
            for pid in scopes:
                lib_key = str(pid or "__all__")
                t_lib0 = time.perf_counter()
                start_index = 0
                lib_raw_cnt = 0
                lib_pages = 0
                lib_complete = True
                lib_err_msg = ""
                try:
                    while True:
                        params: dict[str, Any] = {
                            "Recursive": "true",
                            "IncludeItemTypes": "Movie,Series",
                            "Fields": "ProviderIds,Path,ProductionYear,OriginalTitle",
                            "EnableImages": "false",
                            "EnableUserData": "false",
                            "SortBy": "SortName,Id",
                            "SortOrder": "Ascending",
                            "StartIndex": start_index,
                            "Limit": page_size,
                        }
                        if pid:
                            params["ParentId"] = pid

                        page_data = await self._get_json(client, "/Items", params=params)
                        lib_pages += 1
                        total_pages_fetched += 1
                        items = (page_data.get("Items") or []) if isinstance(page_data, dict) else []
                        total_record = int(page_data.get("TotalRecordCount") or 0) if isinstance(page_data, dict) else 0

                        for it in items:
                            if not isinstance(it, dict):
                                continue
                            lib_raw_cnt += 1
                            eid = str(it.get("Id") or "")
                            if eid and eid in seen_emby_map:
                                existing_it = seen_emby_map[eid]
                                if pid:
                                    lids = existing_it.setdefault("_emby_library_ids", [])
                                    if str(pid) not in lids:
                                        lids.append(str(pid))
                                continue
                            it_copy = dict(it)
                            if pid:
                                it_copy["_emby_library_ids"] = [str(pid)]
                            if eid:
                                seen_emby_map[eid] = it_copy
                            collected.append(it_copy)

                        start_index += len(items)
                        if not items:
                            if total_record > 0 and start_index < total_record:
                                lib_complete = False
                                lib_err_msg = f"分页提前返回空页 ({start_index}/{total_record})"
                            break
                        if len(items) < page_size or (total_record and start_index >= total_record):
                            break
                    succeeded_libs += 1
                except Exception as exc:
                    lib_complete = False
                    lib_err_msg = redact_sensitive_text(str(exc))[:200]
                    lib_errors.append(exc)

                lib_ms = round((time.perf_counter() - t_lib0) * 1000.0, 1)
                per_library_ms[lib_key] = lib_ms
                self.last_library_fetch_meta[lib_key] = {
                    "library_id": lib_key,
                    "complete": lib_complete,
                    "raw_items": lib_raw_cnt,
                    "pages_fetched": lib_pages,
                    "duration_ms": lib_ms,
                    "error": lib_err_msg,
                }

        self.last_pagination_metrics = {
            "pagination_ms": round((time.perf_counter() - t_pag0) * 1000.0, 1),
            "pages_fetched": total_pages_fetched,
            "per_library_ms": per_library_ms,
        }
        if lib_errors and succeeded_libs == 0:
            raise lib_errors[0]

        return collected


async def test_emby_connection_and_libraries(emby_cfg: dict[str, Any] | None) -> dict[str, Any]:
    cfg = emby_cfg or {}
    try:
        client = EmbyClient(
            base_url=str(cfg.get("base_url") or ""),
            api_key=str(cfg.get("api_key") or ""),
        )
        info = await client.fetch_system_info()
        libs = await client.fetch_libraries()
        return {
            "ok": True,
            "server": info,
            "libraries": libs,
        }
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


async def _query_existing_pairs_batched(
    session: AsyncSession,
    keys: list[tuple[str, int]],
    *,
    chunk_size: int = 500,
) -> set[tuple[str, int]]:
    """按页/分批按索引主键比对本地已收录作品，避免读取全表 works 主键"""
    existing: set[tuple[str, int]] = set()
    by_type: dict[str, list[int]] = {"movie": [], "tv": []}
    for mt, tid in keys:
        if mt in by_type:
            by_type[mt].append(int(tid))

    for mt, id_list in by_type.items():
        unique_ids = list(dict.fromkeys(id_list))
        for i in range(0, len(unique_ids), chunk_size):
            chunk = unique_ids[i : i + chunk_size]
            rows = (
                await session.scalars(
                    select(Work.tmdb_id).where(Work.media_type == mt, Work.tmdb_id.in_(chunk))
                )
            ).all()
            for tid in rows:
                existing.add((mt, int(tid)))
    return existing


async def _query_active_queued_pairs_batched(
    session: AsyncSession,
    keys: list[tuple[str, int]],
    *,
    chunk_size: int = 500,
) -> set[tuple[str, int]]:
    """按批查询已在持久化任务队列中等待或执行中（pending / claimed）的作品，防止定时/手动同步重复创建数万条重叠任务"""
    queued: set[tuple[str, int]] = set()
    by_type: dict[str, list[int]] = {"movie": [], "tv": []}
    for mt, tid in keys:
        if mt in by_type:
            by_type[mt].append(int(tid))

    for mt, id_list in by_type.items():
        unique_ids = list(dict.fromkeys(id_list))
        for i in range(0, len(unique_ids), chunk_size):
            chunk = unique_ids[i : i + chunk_size]
            rows = (
                await session.scalars(
                    select(IngestJobItem.tmdb_id)
                    .where(
                        IngestJobItem.media_type == mt,
                        IngestJobItem.tmdb_id.in_(chunk),
                        IngestJobItem.status.in_(("pending", "claimed")),
                    )
                    .distinct()
                )
            ).all()
            for tid in rows:
                queued.add((mt, int(tid)))
    return queued


async def _query_quarantined_failed_pairs_batched(
    session: AsyncSession,
    keys: list[tuple[str, int]],
    *,
    now: datetime | None = None,
    chunk_size: int = 500,
) -> dict[tuple[str, int], dict[str, Any]]:
    """
    按目标最新已结算任务项判定失败隔离（不让旧失败盖过后续成功）：
    - 确认的 TMDB 主详情 404（error_source=='tmdb' 且 http_status==404 或兼容历史 not_found）默认隔离 30 天；
    - 其他终态失败（如重试耗尽）在 24 小时内冷却，避免定时差量同步每轮重复创建相同失败批次（修复 E07 / 问题 9.2）。
    """
    ref_now = now or utcnow()
    tmdb_404_cutoff = ref_now - timedelta(days=TMDB_404_QUARANTINE_DAYS)
    other_fail_cutoff = ref_now - timedelta(hours=OTHER_FAILURE_QUARANTINE_HOURS)

    latest_by_pair: dict[tuple[str, int], tuple[int, str, str, dict[str, Any], datetime | None]] = {}
    by_type: dict[str, list[int]] = {"movie": [], "tv": []}
    for mt, tid in keys:
        if mt in by_type:
            by_type[mt].append(int(tid))

    for mt, id_list in by_type.items():
        unique_ids = list(dict.fromkeys(id_list))
        for i in range(0, len(unique_ids), chunk_size):
            chunk = unique_ids[i : i + chunk_size]
            rows = (
                await session.execute(
                    select(
                        IngestJobItem.id,
                        IngestJobItem.tmdb_id,
                        IngestJobItem.status,
                        IngestJobItem.error_category,
                        IngestJobItem.result_summary,
                        IngestJobItem.finished_at,
                        IngestJobItem.updated_at,
                    ).where(
                        IngestJobItem.media_type == mt,
                        IngestJobItem.tmdb_id.in_(chunk),
                        IngestJobItem.status.in_(("succeeded", "partial", "failed")),
                    )
                )
            ).all()
            for iid, tid, st, ecat, rsum, fin_at, upd_at in rows:
                pair = (mt, int(tid))
                ts = fin_at or upd_at
                if ts is not None and ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                prev = latest_by_pair.get(pair)
                if prev is None or int(iid) > prev[0]:
                    latest_by_pair[pair] = (
                        int(iid),
                        str(st),
                        str(ecat or ""),
                        rsum if isinstance(rsum, dict) else {},
                        ts,
                    )

    quarantined: dict[tuple[str, int], dict[str, Any]] = {}
    for pair, (_iid, st, ecat, rsum, ts) in latest_by_pair.items():
        if st != "failed" or ts is None:
            continue
        is_confirmed_tmdb_404 = (
            ecat == "not_found"
            and (
                (rsum.get("error_source") == "tmdb" and rsum.get("http_status") == 404)
                or (not rsum.get("error_source") and ecat == "not_found")
            )
        )
        if is_confirmed_tmdb_404 and ts >= tmdb_404_cutoff:
            quarantined[pair] = {
                "reason": "tmdb_404_quarantine",
                "error_category": ecat,
                "failed_at": ts.isoformat(),
                "quarantine_until": (ts + timedelta(days=TMDB_404_QUARANTINE_DAYS)).isoformat(),
            }
        elif ts >= other_fail_cutoff:
            quarantined[pair] = {
                "reason": "recent_failed_cooldown",
                "error_category": ecat or "failed",
                "failed_at": ts.isoformat(),
                "quarantine_until": (ts + timedelta(hours=OTHER_FAILURE_QUARANTINE_HOURS)).isoformat(),
            }
    return quarantined


async def scan_emby_inventory_delta(
    session: AsyncSession,
    *,
    emby_cfg: dict[str, Any] | None = None,
    library_ids_override: list[str] | None = None,
    persist_imdb_state: bool = True,
) -> dict[str, Any]:
    """
    扫描 Emby 存量并与本地 MediaDB 做分批索引差量比对：
    1. 严格校验扫描范围：库发现为空或所选库失效时明确返回 empty_scope / invalid_scope，绝不把空列表转成无父库限制的 None（修复 E07）；
    2. 三级 tmdb_id 提纯：ProviderIds.Tmdb → 物理路径 [tmdbid=...] → IMDb 换算（区分无匹配 7 天 TTL、可重试异常、人工核对，且防前排失败饿死后续项，修复 E11 / E15）；
    3. 按批次查询本地已收录作品、在途排队项与近期失败隔离项。
    """
    t0 = time.perf_counter()
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    sources_cfg = await get_setting_value(session, "sources_config") or build_default_sources_config()
    cfg = emby_cfg if emby_cfg is not None else (runtime_cfg.get("emby") or {})
    imdb_state_initial = dict(await get_setting_value(session, "emby_imdb_state") or {})

    client = EmbyClient(
        base_url=str(cfg.get("base_url") or ""),
        api_key=str(cfg.get("api_key") or ""),
    )

    all_libs = await client.fetch_libraries()
    selected_ids = (
        [str(x) for x in library_ids_override if x]
        if library_ids_override is not None
        else [str(x) for x in (cfg.get("selected_library_ids") or []) if x]
    )

    lib_id_set = {str(lib["id"]) for lib in all_libs if lib.get("id")}
    missing_library_ids: list[str] = []
    scope_status = "ok"
    empty_scope_reason = ""
    effective_parent_ids: list[str] = []

    if selected_ids:
        if not all_libs:
            scope_status = "invalid_scope"
            empty_scope_reason = "Emby 未返回任何媒体库信息，无法验证已选媒体库范围，已中止扫描"
        else:
            valid_selected = [sid for sid in selected_ids if sid in lib_id_set]
            missing_library_ids = [sid for sid in selected_ids if sid not in lib_id_set]
            if not valid_selected:
                scope_status = "invalid_scope"
                empty_scope_reason = f"已选择的媒体库 ID 已不存在或无权限访问（{', '.join(missing_library_ids[:5])}），请重新勾选"
            else:
                effective_parent_ids = valid_selected
    elif all_libs:
        recommended_ids = [lib["id"] for lib in all_libs if lib.get("recommended")]
        if not recommended_ids:
            scope_status = "empty_scope"
            empty_scope_reason = "未发现推荐的影视媒体库（均为音乐/照片等非影视库），已返回空范围，请手动勾选指定库"
        else:
            effective_parent_ids = recommended_ids
    else:
        scope_status = "empty_scope"
        empty_scope_reason = "Emby 未返回任何可用媒体库（请检查 API Key 权限或媒体库配置），已中止扫描以防扩大范围"

    raw_items = (
        []
        if scope_status != "ok" or not effective_parent_ids
        else await client.fetch_top_level_items(parent_ids=effective_parent_ids)
    )

    resolved_map: dict[tuple[str, int], dict[str, Any]] = {}
    imdb_candidates: list[tuple[str, str, dict[str, Any]]] = []
    skipped_no_id: list[dict[str, Any]] = []

    via_provider_tmdb = 0
    via_path_regex = 0
    via_imdb_lookup = 0
    via_imdb_cache = 0
    imdb_errors: list[dict[str, Any]] = []
    imdb_needs_review: list[dict[str, Any]] = []
    imdb_pending_remaining = 0

    eff_lib_set = set(effective_parent_ids)
    per_lib_raw_counts: dict[str, int] = {lid: 0 for lid in effective_parent_ids}
    per_lib_no_id_counts: dict[str, int] = {lid: 0 for lid in effective_parent_ids}
    per_lib_unique_pairs: dict[str, set[tuple[str, int]]] = {lid: set() for lid in effective_parent_ids}

    def _extract_item_library_ids(raw_it: dict[str, Any]) -> list[str]:
        explicit_lids = raw_it.get("_emby_library_ids") or raw_it.get("LibraryIds")
        out_lids: list[str] = []
        if isinstance(explicit_lids, list):
            for x in explicit_lids:
                sx = str(x or "").strip()
                if sx and (not eff_lib_set or sx in eff_lib_set) and sx not in out_lids:
                    out_lids.append(sx)
        for single_key in ("LibraryId", "_library_id", "ParentId"):
            sv = str(raw_it.get(single_key) or "").strip()
            if sv and (not eff_lib_set or sv in eff_lib_set) and sv not in out_lids:
                out_lids.append(sv)
        if not out_lids and len(effective_parent_ids) == 1:
            out_lids = [effective_parent_ids[0]]
        return out_lids

    def _register_resolved_work(
        m_type: str,
        t_id: int,
        w_title: str,
        w_year: Any,
        lib_ids: list[str],
    ) -> None:
        key = (m_type, int(t_id))
        entry = resolved_map.get(key)
        if entry is None:
            resolved_map[key] = {
                "media_type": m_type,
                "tmdb_id": int(t_id),
                "title": w_title,
                "year": w_year,
                "library_ids": list(lib_ids),
            }
        else:
            existing_lids: list[str] = entry.setdefault("library_ids", [])
            for lid in lib_ids:
                if lid not in existing_lids:
                    existing_lids.append(lid)
        for lid in lib_ids:
            if lid in per_lib_unique_pairs:
                per_lib_unique_pairs[lid].add(key)

    for it in raw_items:
        raw_type = str(it.get("Type") or "").strip().lower()
        if raw_type not in ("movie", "series"):
            continue
        item_libs = _extract_item_library_ids(it)
        for lid in item_libs:
            if lid in per_lib_raw_counts:
                per_lib_raw_counts[lid] += 1
        media_type = "movie" if raw_type == "movie" else "tv"
        title = str(it.get("Name") or it.get("OriginalTitle") or "").strip()
        year = it.get("ProductionYear")
        path_str = str(it.get("Path") or "").strip()

        p_ids = {
            str(k).strip().lower(): str(v).strip()
            for k, v in (it.get("ProviderIds") or {}).items()
            if v is not None and str(v).strip()
        }

        tmdb_id: int | None = None
        raw_tmdb = p_ids.get("tmdb") or ""
        if raw_tmdb.isdigit() and int(raw_tmdb) > 0:
            tmdb_id = int(raw_tmdb)
            via_provider_tmdb += 1
        elif path_str:
            m_path = PATH_TMDB_RE.search(path_str)
            if m_path and int(m_path.group(1)) > 0:
                tmdb_id = int(m_path.group(1))
                via_path_regex += 1

        if tmdb_id:
            _register_resolved_work(media_type, tmdb_id, title, year, item_libs)
            continue

        imdb_val = (p_ids.get("imdb") or "").lower()
        if not imdb_val.startswith("tt") and path_str:
            m_imdb = PATH_IMDB_RE.search(path_str)
            if m_imdb:
                imdb_val = m_imdb.group(1).lower()

        if imdb_val.startswith("tt"):
            imdb_candidates.append(
                (media_type, imdb_val, {"title": title, "year": year, "path": path_str, "imdb_id": imdb_val, "library_ids": item_libs})
            )
        else:
            skipped_no_id.append({"media_type": media_type, "title": title, "year": year, "library_ids": item_libs})
            for lid in item_libs:
                if lid in per_lib_no_id_counts:
                    per_lib_no_id_counts[lid] += 1

    # IMDb 精确换算：正缓存复用、负缓存 7 天 TTL 过期重查、失败项按最早可试时间轮转绝不饿死后续项（修复 E11 / E15）
    resolve_imdb = bool(cfg.get("resolve_imdb_fallback", True))
    tmdb_ready = is_source_enabled(sources_cfg, "tmdb") and bool(((sources_cfg.get("sources") or {}).get("tmdb") or {}).get("api_key"))
    imdb_batch_limit = max(1, min(1000, int(cfg.get("imdb_batch_limit") or 250)))

    if imdb_candidates and resolve_imdb and tmdb_ready:
        state_key = "emby_imdb_state"
        imdb_state = dict(imdb_state_initial)
        imdb_cache: dict[str, dict[str, Any]] = dict(imdb_state.get("cache") or {})
        retry_map: dict[str, dict[str, Any]] = dict(imdb_state.get("retries") or {})
        state_dirty = False
        now_dt = utcnow()
        now_iso = now_dt.isoformat()

        # 按 (media_type, imdb_id) 去重待办，同时合并多库归属
        dedup_imdb: dict[str, tuple[str, str, dict[str, Any]]] = {}
        for pref_mt, imdb_code, meta in imdb_candidates:
            cache_k = f"{pref_mt}:{imdb_code}"
            if cache_k not in dedup_imdb:
                dedup_imdb[cache_k] = (pref_mt, imdb_code, dict(meta))
            else:
                ex_lids: list[str] = dedup_imdb[cache_k][2].setdefault("library_ids", [])
                for lid in meta.get("library_ids") or []:
                    if lid not in ex_lids:
                        ex_lids.append(lid)

        def _mark_imdb_skipped(meta_obj: dict[str, Any]) -> None:
            for lid in meta_obj.get("library_ids") or []:
                if lid in per_lib_no_id_counts:
                    per_lib_no_id_counts[lid] += 1

        uncached: list[tuple[str, str, dict[str, Any]]] = []
        for cache_k, (pref_mt, imdb_code, meta) in dedup_imdb.items():
            cached_entry = imdb_cache.get(cache_k)
            if isinstance(cached_entry, dict):
                if cached_entry.get("tmdb_id"):
                    via_imdb_cache += 1
                    f_mt = str(cached_entry.get("media_type") or pref_mt)
                    f_tid = int(cached_entry["tmdb_id"])
                    _register_resolved_work(f_mt, f_tid, meta["title"], meta["year"], meta.get("library_ids") or [])
                    continue
                if cached_entry.get("not_found"):
                    exp_dt = _parse_iso_utc(cached_entry.get("expires_at"))
                    if exp_dt is None:
                        chk_dt = _parse_iso_utc(cached_entry.get("checked_at") or cached_entry.get("ts"))
                        if chk_dt is not None:
                            exp_dt = chk_dt + timedelta(days=IMDB_NOT_FOUND_TTL_DAYS)
                    if exp_dt is not None and exp_dt > now_dt:
                        skipped_no_id.append({"media_type": pref_mt, "title": meta["title"], "year": meta["year"], "imdb_id": imdb_code, "reason": "imdb_not_found_cached"})
                        _mark_imdb_skipped(meta)
                        continue
                    # 负缓存已过期，重新入队验证
            uncached.append((pref_mt, imdb_code, meta))

        if uncached:
            # 排序：从未尝试过的新项优先（attempt=0），其次按最近尝试/下次可试时间最早排序，确保持续失败项无法阻塞后续项（E11）
            def _imdb_sort_key(entry: tuple[str, str, dict[str, Any]]) -> tuple[int, float, float]:
                ck = f"{entry[0]}:{entry[1]}"
                rinfo = retry_map.get(ck) if isinstance(retry_map.get(ck), dict) else None
                if not rinfo:
                    return (0, 0.0, 0.0)
                ret_after = _parse_iso_utc(rinfo.get("retry_after"))
                last_try = _parse_iso_utc(rinfo.get("last_attempted_at"))
                is_cooled = 1 if (ret_after is not None and ret_after > now_dt) else 0
                return (1 + is_cooled, last_try.timestamp() if last_try else 0.0, float(rinfo.get("attempts") or 0))

            uncached.sort(key=_imdb_sort_key)
            batch = uncached[:imdb_batch_limit]
            remaining_after = uncached[imdb_batch_limit:]
            imdb_pending_remaining = len(remaining_after)

            tmdb_client = TMDBClient(sources_cfg, timeout=10.0)
            sem = asyncio.Semaphore(6)

            async def _lookup_one(pref_mt: str, imdb_code: str, meta: dict[str, Any]):
                async with sem:
                    found = await tmdb_client.find_by_imdb_id(imdb_code, preferred_media_type=pref_mt)
                    return found, pref_mt, imdb_code, meta

            lookup_results = await asyncio.gather(
                *[_lookup_one(mt, ic, meta) for mt, ic, meta in batch],
                return_exceptions=True,
            )
            lookup_details_map = getattr(tmdb_client, "_imdb_lookup_details", {}) or {}
            for (pref_mt, imdb_code, meta), res in zip(batch, lookup_results):
                cache_k = f"{pref_mt}:{imdb_code}"
                if isinstance(res, Exception):
                    state_dirty = True
                    prev_r = retry_map.get(cache_k) if isinstance(retry_map.get(cache_k), dict) else {}
                    attempts = int(prev_r.get("attempts") or 0) + 1
                    backoff_sec = min(3600, 60 * (2 ** min(attempts - 1, 5)))
                    safe_err = redact_sensitive_text(str(res))[:160]
                    retry_map[cache_k] = {
                        "attempts": attempts,
                        "first_seen_at": prev_r.get("first_seen_at") or now_iso,
                        "last_attempted_at": now_iso,
                        "retry_after": (now_dt + timedelta(seconds=backoff_sec)).isoformat(),
                        "last_error": safe_err,
                    }
                    err_entry = {"media_type": pref_mt, "imdb_id": imdb_code, "title": meta.get("title"), "error": safe_err}
                    imdb_errors.append(err_entry)
                    skipped_no_id.append({"media_type": pref_mt, "title": meta.get("title"), "year": meta.get("year"), "imdb_id": imdb_code, "reason": f"imdb_lookup_error: {safe_err[:120]}"})
                    _mark_imdb_skipped(meta)
                    continue

                found, _, _, _ = res
                state_dirty = True
                retry_map.pop(cache_k, None)
                if found:
                    f_mt, f_tid = found
                    via_imdb_lookup += 1
                    imdb_cache[cache_k] = {"media_type": f_mt, "tmdb_id": int(f_tid), "ts": now_iso, "checked_at": now_iso}
                    _register_resolved_work(f_mt, int(f_tid), meta["title"], meta["year"], meta.get("library_ids") or [])
                else:
                    detail_info = lookup_details_map.get(imdb_code.lower()) or {}
                    if detail_info.get("status") == "needs_review":
                        # 类型冲突或多候选：不写入 not_found 负缓存，单列供人工核对
                        imdb_needs_review.append(
                            {
                                "media_type": pref_mt,
                                "imdb_id": imdb_code,
                                "title": meta.get("title"),
                                "year": meta.get("year"),
                                "reason": detail_info.get("reason") or "needs_review",
                                "candidates": detail_info.get("candidates") or [],
                            }
                        )
                        skipped_no_id.append(
                            {
                                "media_type": pref_mt,
                                "title": meta.get("title"),
                                "year": meta.get("year"),
                                "imdb_id": imdb_code,
                                "reason": f"imdb_{detail_info.get('reason') or 'needs_review'}",
                            }
                        )
                        _mark_imdb_skipped(meta)
                    else:
                        exp_iso = (now_dt + timedelta(days=IMDB_NOT_FOUND_TTL_DAYS)).isoformat()
                        imdb_cache[cache_k] = {
                            "not_found": True,
                            "ts": now_iso,
                            "checked_at": now_iso,
                            "expires_at": exp_iso,
                        }
                        skipped_no_id.append(
                            {
                                "media_type": pref_mt,
                                "title": meta.get("title"),
                                "year": meta.get("year"),
                                "imdb_id": imdb_code,
                                "reason": "imdb_not_found",
                            }
                        )
                        _mark_imdb_skipped(meta)

            for mt, ic, meta in remaining_after:
                skipped_no_id.append({"media_type": mt, "title": meta.get("title"), "year": meta.get("year"), "imdb_id": ic, "reason": "imdb_deferred_next_batch"})
                _mark_imdb_skipped(meta)

            if len(imdb_cache) > 20_000:
                for old_k in list(imdb_cache.keys())[: len(imdb_cache) - 18_000]:
                    imdb_cache.pop(old_k, None)
            if len(retry_map) > 5_000:
                for old_k in list(retry_map.keys())[: len(retry_map) - 4_000]:
                    retry_map.pop(old_k, None)

            if persist_imdb_state and (state_dirty or imdb_errors):
                await set_setting_value(
                    session,
                    state_key,
                    {
                        "cache": imdb_cache,
                        "retries": retry_map,
                        "recent_errors": imdb_errors[:50],
                        "needs_review": imdb_needs_review[:50],
                        "updated_at": now_iso,
                    },
                )
                await session.commit()
    else:
        for mt, ic, meta in imdb_candidates:
            skipped_no_id.append({"media_type": mt, "title": meta.get("title"), "year": meta.get("year"), "imdb_id": ic})
            for lid in meta.get("library_ids") or []:
                if lid in per_lib_no_id_counts:
                    per_lib_no_id_counts[lid] += 1

    # 按页/分批索引比对本地已收录作品、在途排队作品与近期失败隔离作品
    all_keys = list(resolved_map.keys())
    existing_pairs = await _query_existing_pairs_batched(session, all_keys)
    queued_pairs = await _query_active_queued_pairs_batched(session, all_keys)
    quarantined_map = await _query_quarantined_failed_pairs_batched(session, all_keys)

    all_valid_items = list(resolved_map.values())
    new_items: list[dict[str, Any]] = []
    quarantined_items: list[dict[str, Any]] = []
    already_in_db_count = 0
    already_queued_count = 0
    new_pairs_set: set[tuple[str, int]] = set()
    for item in all_valid_items:
        pair = (item["media_type"], item["tmdb_id"])
        if pair in existing_pairs:
            already_in_db_count += 1
        elif pair in queued_pairs:
            already_queued_count += 1
        elif pair in quarantined_map:
            q_info = quarantined_map[pair]
            quarantined_items.append({**item, **q_info})
        else:
            new_items.append(item)
            new_pairs_set.add(pair)

    lib_meta_by_id = {str(lib["id"]): lib for lib in all_libs if lib.get("id")}
    fetch_meta_map = getattr(client, "last_library_fetch_meta", {}) or {}
    per_library_stats: list[dict[str, Any]] = []
    scan_complete_all = scope_status == "ok"
    for lid in effective_parent_ids:
        l_info = lib_meta_by_id.get(lid) or {"id": lid, "name": f"Library-{lid}", "collection_type": "mixed"}
        f_meta = fetch_meta_map.get(lid) or {}
        l_complete = bool(f_meta.get("complete", True))
        if not l_complete:
            scan_complete_all = False
        u_pairs = per_lib_unique_pairs.get(lid) or set()
        l_in_db = sum(1 for p in u_pairs if p in existing_pairs)
        l_queued = sum(1 for p in u_pairs if (p not in existing_pairs) and (p in queued_pairs))
        l_quar = sum(1 for p in u_pairs if (p not in existing_pairs) and (p not in queued_pairs) and (p in quarantined_map))
        l_new = sum(1 for p in u_pairs if p in new_pairs_set)
        per_library_stats.append(
            {
                "library_id": lid,
                "library_name": str(l_info.get("name") or lid),
                "collection_type": str(l_info.get("collection_type") or "mixed"),
                "scan_complete": l_complete,
                "scan_error": str(f_meta.get("error") or ""),
                "raw_items": int(f_meta.get("raw_items") if f_meta.get("raw_items") is not None else per_lib_raw_counts.get(lid, 0)),
                "skipped_no_id_count": int(per_lib_no_id_counts.get(lid, 0)),
                "resolved_unique_total": len(u_pairs),
                "already_in_db_count": l_in_db,
                "already_queued_count": l_queued,
                "quarantined_failed_count": l_quar,
                "new_count": l_new,
            }
        )

    sum_per_lib_unique = sum(int(x["resolved_unique_total"]) for x in per_library_stats)
    cross_library_overlap_count = max(0, sum_per_lib_unique - len(all_valid_items))

    new_movie_count = sum(1 for x in new_items if x["media_type"] == "movie")
    new_tv_count = sum(1 for x in new_items if x["media_type"] == "tv")
    total_movie_count = sum(1 for x in all_valid_items if x["media_type"] == "movie")
    total_tv_count = sum(1 for x in all_valid_items if x["media_type"] == "tv")
    duration_ms = int((time.perf_counter() - t0) * 1000)

    return {
        "scope_status": scope_status,
        "scan_complete": scan_complete_all,
        "missing_library_ids": missing_library_ids,
        "emby_raw_items": len(raw_items),
        "scanned_library_ids": effective_parent_ids,
        "empty_scope_reason": empty_scope_reason,
        "libraries": all_libs,
        "per_library_stats": per_library_stats,
        "per_library_sum_unique": sum_per_lib_unique,
        "cross_library_overlap_count": cross_library_overlap_count,
        "resolved_unique_total": len(all_valid_items),
        "total_movie_count": total_movie_count,
        "total_tv_count": total_tv_count,
        "extraction_stats": {
            "via_provider_tmdb": via_provider_tmdb,
            "via_path_regex": via_path_regex,
            "via_imdb_lookup": via_imdb_lookup,
            "via_imdb_cache": via_imdb_cache,
            "imdb_pending_remaining": imdb_pending_remaining,
            "imdb_error_count": len(imdb_errors),
            "imdb_needs_review_count": len(imdb_needs_review),
        },
        "imdb_errors": imdb_errors[:30],
        "imdb_needs_review": imdb_needs_review[:30],
        "already_in_db_count": already_in_db_count,
        "already_queued_count": already_queued_count,
        "quarantined_failed_count": len(quarantined_items),
        "quarantined_samples": quarantined_items[:30],
        "new_count": len(new_items),
        "new_movie_count": new_movie_count,
        "new_tv_count": new_tv_count,
        "skipped_no_id_count": len(skipped_no_id),
        "new_samples": new_items[:30],
        "skipped_samples": skipped_no_id[:15],
        "duration_ms": duration_ms,
        "pagination_metrics": dict(getattr(client, "last_pagination_metrics", {}) or {}),
        "_new_items": new_items,
        "_all_items": all_valid_items,
    }


async def _upsert_staged_candidates_in_tx(
    session: AsyncSession,
    *,
    all_valid_items: list[dict[str, Any]],
    existing_pairs: set[tuple[str, int]],
    queued_pairs: set[tuple[str, int]],
    quarantined_map: dict[tuple[str, int], dict[str, Any]],
    scan_run_uid: str,
    now_dt: datetime,
    delta_out: dict[str, int] | None = None,
) -> int:
    """按 (media_type, tmdb_id) 幂等写入/更新 Emby 待发候选清单，保留多库归属并拆分新增/刷新/状态变动统计"""
    if not all_valid_items:
        if delta_out is not None:
            delta_out.update({"newly_discovered": 0, "refreshed_existing": 0, "status_changed": 0})
        return 0
    by_type: dict[str, list[int]] = {"movie": [], "tv": []}
    for it in all_valid_items:
        by_type.setdefault(str(it["media_type"]), []).append(int(it["tmdb_id"]))

    existing_rows_map: dict[tuple[str, int], EmbyStagedCandidate] = {}
    for mt, tid_list in by_type.items():
        uniq_tids = list(dict.fromkeys(tid_list))
        for idx in range(0, len(uniq_tids), 500):
            chunk = uniq_tids[idx : idx + 500]
            rows = list(
                (
                    await session.scalars(
                        select(EmbyStagedCandidate).where(
                            EmbyStagedCandidate.media_type == mt,
                            EmbyStagedCandidate.tmdb_id.in_(chunk),
                        )
                    )
                ).all()
            )
            for r in rows:
                existing_rows_map[(str(r.media_type), int(r.tmdb_id))] = r

    newly_staged = 0
    newly_discovered = 0
    refreshed_existing = 0
    status_changed = 0
    for it in all_valid_items:
        mt = str(it["media_type"])
        tid = int(it["tmdb_id"])
        pair = (mt, tid)
        lids = [str(x) for x in (it.get("library_ids") or []) if x]
        year_raw = it.get("year")
        year_i = int(year_raw) if isinstance(year_raw, int) and 1880 <= year_raw <= 2100 else None
        title_s = str(it.get("title") or "")[:255]

        if pair in existing_pairs:
            desired_status = "existing"
        elif pair in queued_pairs:
            desired_status = "in_flight"
        elif pair in quarantined_map:
            desired_status = "quarantined"
        else:
            desired_status = "staged"

        row = existing_rows_map.get(pair)
        if row is None:
            row = EmbyStagedCandidate(
                media_type=mt,
                tmdb_id=tid,
                title=title_s,
                release_year=year_i,
                library_ids=lids,
                status=desired_status,
                scan_run_uid=scan_run_uid,
                first_staged_at=now_dt,
                updated_at=now_dt,
            )
            session.add(row)
            newly_discovered += 1
            if desired_status == "staged":
                newly_staged += 1
        else:
            refreshed_existing += 1
            if row.status != desired_status:
                status_changed += 1
            merged_lids = list(row.library_ids or [])
            for lid in lids:
                if lid not in merged_lids:
                    merged_lids.append(lid)
            row.library_ids = merged_lids
            if title_s and not row.title:
                row.title = title_s
            if year_i is not None and row.release_year is None:
                row.release_year = year_i
            row.scan_run_uid = scan_run_uid
            row.status = desired_status
            row.updated_at = now_dt
    await session.flush()
    if delta_out is not None:
        delta_out.update(
            {
                "newly_discovered": newly_discovered,
                "refreshed_existing": refreshed_existing,
                "status_changed": status_changed,
                "newly_staged": newly_staged,
            }
        )
    return newly_staged


async def set_emby_pause_state(session: AsyncSession, *, paused: bool) -> dict[str, Any]:
    """统一设置自动与手动共用的 Emby 新批次暂停/恢复开关（不影响已入队任务，不删在库数据）"""
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    emby_cfg = dict(runtime_cfg.get("emby") or {})
    emby_cfg["pause_new_batches"] = bool(paused)
    runtime_cfg["emby"] = emby_cfg
    await set_setting_value(session, "runtime_config", runtime_cfg)
    await session.commit()
    staged_cnt = int(
        await session.scalar(select(func.count(EmbyStagedCandidate.id)).where(EmbyStagedCandidate.status == "staged"))
        or 0
    )
    return {
        "ok": True,
        "paused": bool(paused),
        "staged_pending_count": staged_cnt,
        "batch_release_limit": int(emby_cfg.get("batch_release_limit", 100)),
        "staged_batch_enabled": bool(emby_cfg.get("staged_batch_enabled", True)),
    }


async def build_emby_staged_progress(session: AsyncSession) -> dict[str, Any]:
    """
    E.4 进度与首次入库估时（恒定少量聚合 SQL，零按作品循环）：
    - 分别统计：已扫描、待发放(staged)、已入队、首次可检索、资料完成、有待补项、失败待处理；
    - 按最近 2 小时首次入库实测速率估算新批次剩余时间，区分电影 / 普通剧 / 多季剧；
    - 无样本、已暂停、Worker 离线或核心源持续熔断时明确解释无法估算的原因。
    """
    now = utcnow()
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    sources_cfg = await get_setting_value(session, "sources_config") or build_default_sources_config()
    emby_cfg = runtime_cfg.get("emby") or {}
    paused = bool(emby_cfg.get("pause_new_batches", False))
    staged_enabled = bool(emby_cfg.get("staged_batch_enabled", True))
    batch_limit = int(emby_cfg.get("batch_release_limit", 100))

    latest_run = await session.scalar(
        select(EmbyScanRun).where(EmbyScanRun.scan_only.is_(False)).order_by(EmbyScanRun.id.desc()).limit(1)
    )

    cand_status_rows = (
        await session.execute(
            select(EmbyStagedCandidate.status, func.count(EmbyStagedCandidate.id)).group_by(EmbyStagedCandidate.status)
        )
    ).all()
    cand_by_status = {str(st): int(cnt or 0) for st, cnt in cand_status_rows}
    total_candidates = sum(cand_by_status.values())
    staged_pending = cand_by_status.get("staged", 0)
    enqueued_candidates = cand_by_status.get("enqueued", 0) + cand_by_status.get("in_flight", 0)

    # 关联候选与 works 表统计：首次可检索（已在 works 建档）、资料完成（ready & !needs_recheck）、有待补项（needs_recheck）
    work_agg = (
        await session.execute(
            select(
                func.count(Work.id).label("first_searchable"),
                func.count(case((and_(Work.sync_status == "ready", Work.needs_recheck.is_(False)), 1))).label("complete_ready"),
                func.count(case((Work.needs_recheck.is_(True), 1))).label("needs_recheck"),
            )
            .select_from(EmbyStagedCandidate)
            .join(
                Work,
                and_(
                    Work.media_type == EmbyStagedCandidate.media_type,
                    Work.tmdb_id == EmbyStagedCandidate.tmdb_id,
                    Work.is_demo.is_(False),
                ),
            )
        )
    ).one()

    active_emby_queue_cnt = int(
        await session.scalar(
            select(func.count(func.distinct(IngestJobItem.id)))
            .join(IngestJob, IngestJob.id == IngestJobItem.job_id)
            .where(
                IngestJob.source_format.in_(("emby_api", "emby_auto")),
                IngestJobItem.status.in_(("pending", "claimed")),
            )
        )
        or 0
    )

    failed_pending_cnt = int(
        await session.scalar(
            select(func.count(func.distinct(IngestJobItem.id)))
            .join(IngestJob, IngestJob.id == IngestJobItem.job_id)
            .outerjoin(
                Work,
                and_(
                    Work.media_type == IngestJobItem.media_type,
                    Work.tmdb_id == IngestJobItem.tmdb_id,
                ),
            )
            .where(
                IngestJob.source_format.in_(("emby_api", "emby_auto")),
                IngestJobItem.status == "failed",
                or_(Work.id.is_(None), Work.sync_status != "ready"),
            )
        )
        or 0
    )

    # 最近 2 小时首次入库与资料完成速率实测（按 movie / standard_tv / multi_season_tv 分组，零额外 SQL）
    window_hours = 2.0
    window_start = now - timedelta(hours=window_hours)
    recent_works = (
        await session.execute(
            select(
                Work.media_type,
                Work.seasons_present,
                Work.sync_status,
                Work.needs_recheck,
                Work.created_at,
                EmbyStagedCandidate.released_at,
            )
            .join(
                EmbyStagedCandidate,
                and_(
                    EmbyStagedCandidate.media_type == Work.media_type,
                    EmbyStagedCandidate.tmdb_id == Work.tmdb_id,
                ),
            )
            .where(
                Work.is_demo.is_(False),
                Work.created_at >= window_start,
                EmbyStagedCandidate.released_at.is_not(None),
            )
            .limit(2000)
        )
    ).all()

    grp_counts = {"movie": 0, "standard_tv": 0, "multi_season_tv": 0}
    recent_complete_ready_total = 0
    first_searchable_latencies: list[float] = []
    for w_mt, w_seasons, w_sync, w_recheck, w_created, c_released in recent_works:
        if str(w_mt) == "movie":
            grp_counts["movie"] += 1
        else:
            reg_s = [s for s in (w_seasons or []) if isinstance(s, int) and s >= 1]
            if len(reg_s) >= 2:
                grp_counts["multi_season_tv"] += 1
            else:
                grp_counts["standard_tv"] += 1
        if str(w_sync or "") == "ready" and not bool(w_recheck):
            recent_complete_ready_total += 1
        if w_created is not None and c_released is not None:
            wc = w_created.replace(tzinfo=timezone.utc) if w_created.tzinfo is None else w_created.astimezone(timezone.utc)
            cr = c_released.replace(tzinfo=timezone.utc) if c_released.tzinfo is None else c_released.astimezone(timezone.utc)
            diff_s = (wc - cr).total_seconds()
            if 0.0 <= diff_s <= 86400.0:
                first_searchable_latencies.append(diff_s)
    recent_first_ingest_total = sum(grp_counts.values())
    median_first_searchable_seconds: float | None = None
    if first_searchable_latencies:
        first_searchable_latencies.sort()
        mid = len(first_searchable_latencies) // 2
        if len(first_searchable_latencies) % 2 == 1:
            median_first_searchable_seconds = round(first_searchable_latencies[mid], 1)
        else:
            median_first_searchable_seconds = round(
                (first_searchable_latencies[mid - 1] + first_searchable_latencies[mid]) / 2.0,
                1,
            )

    # 判定 Worker 是否在线与核心源状态
    worker_online = bool(task_queue.is_running)
    if not worker_online:
        hb = await session.scalar(
            select(ServiceHeartbeat)
            .where(ServiceHeartbeat.role == "worker")
            .order_by(ServiceHeartbeat.updated_at.desc())
            .limit(1)
        )
        if hb is not None and hb.updated_at is not None:
            hb_u = hb.updated_at.replace(tzinfo=timezone.utc) if hb.updated_at.tzinfo is None else hb.updated_at
            worker_online = (now - hb_u).total_seconds() <= 90 and hb.status == "ok"

    tmdb_ready = is_source_enabled(sources_cfg, "tmdb") and bool(((sources_cfg.get("sources") or {}).get("tmdb") or {}).get("api_key"))
    tmdb_cooling = rate_circuit_manager.is_source_blocked_or_cooling("tmdb")

    remaining_work_units = staged_pending + active_emby_queue_cnt
    eta: dict[str, Any] = {
        "window_hours": window_hours,
        "recent_first_ingest_count": recent_first_ingest_total,
        "recent_complete_ready_count": recent_complete_ready_total,
        "complete_ready_per_hour": round(recent_complete_ready_total / window_hours, 2) if recent_complete_ready_total > 0 else None,
        "median_first_searchable_seconds": median_first_searchable_seconds,
        "by_profile": {
            k: {
                "recent_count": v,
                "per_hour": round(v / window_hours, 2),
            }
            for k, v in grp_counts.items()
        },
        "first_ingest_per_hour": round(recent_first_ingest_total / window_hours, 2) if recent_first_ingest_total > 0 else None,
        "estimable": False,
        "estimated_hours_remaining": None,
        "reason_code": "",
        "reason_text": "",
    }
    if remaining_work_units <= 0:
        eta["reason_code"] = "no_pending"
        eta["reason_text"] = "当前无待发放或排队中的新增候选作品"
    elif paused and staged_pending > 0 and active_emby_queue_cnt == 0:
        eta["reason_code"] = "paused"
        eta["reason_text"] = "已暂停发放后续新批次，恢复放行后再按实测吞吐估算"
    elif not tmdb_ready or tmdb_cooling:
        eta["reason_code"] = "source_unavailable"
        eta["reason_text"] = "核心数据源 TMDB 未配置或处于限流保护期，暂不给出完成小时数"
    elif not worker_online:
        eta["reason_code"] = "worker_offline"
        eta["reason_text"] = "后台采集消费进程未运行或心跳离线，无法估算剩余耗时"
    elif recent_first_ingest_total < 3:
        eta["reason_code"] = "insufficient_samples"
        eta["reason_text"] = "近 2 小时首次入库完成样本不足 3 部（建议先小批放行 100 部观察实测速率）"
    else:
        rate_per_hr = recent_first_ingest_total / window_hours
        eta["estimable"] = True
        eta["estimated_hours_remaining"] = round(remaining_work_units / rate_per_hr, 2)
        eta["reason_code"] = "measured_first_ingest_rate"
        eta["reason_text"] = f"按近 {int(window_hours)} 小时实测首次入库速率 {rate_per_hr:.1f} 部/小时估算（不含全库长尾复核）"

    scanned_total = int(latest_run.resolved_unique_total) if latest_run is not None else total_candidates
    return {
        "staged_batch_enabled": staged_enabled,
        "batch_release_limit": batch_limit,
        "paused": paused,
        "scanned_unique_total": scanned_total,
        "last_scan_complete": bool(latest_run.scan_complete) if latest_run is not None else True,
        "staged_pending_count": staged_pending,
        "enqueued_candidates_total": enqueued_candidates,
        "in_queue_active_count": active_emby_queue_cnt,
        "first_searchable_count": int(work_agg.first_searchable or 0),
        "complete_ready_count": int(work_agg.complete_ready or 0),
        "needs_recheck_count": int(work_agg.needs_recheck or 0),
        "failed_pending_count": failed_pending_cnt,
        "quarantined_candidates_count": cand_by_status.get("quarantined", 0),
        "eta": eta,
    }


DEFAULT_EMBY_GATE_TTL_SECONDS = 600
DEFAULT_EMBY_PILOT_MAX_BATCH = 20
DEFAULT_EMBY_MAX_TELEMETRY_AGE_SECONDS = 300


def _strict_nonneg_int(mapping: dict[str, Any], key: str) -> tuple[bool, int, str]:
    """严格提取非负整数：禁止把缺失、None、布尔、字符串、浮点或负数默认当成 0（P0-5）。"""
    if not isinstance(mapping, dict) or key not in mapping:
        return False, 0, f"缺少必需指标 {key}"
    val = mapping.get(key)
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        return False, 0, f"指标 {key} 类型或取值非法 ({val!r})"
    return True, int(val), ""


def make_emby_gate_hold_decision(
    reasons: list[str],
    *,
    now: datetime | None = None,
    decision_ttl_seconds: int = DEFAULT_EMBY_GATE_TTL_SECONDS,
    due_recheck_works: int | None = 0,
    db_pending_unique_works: int | None = 0,
    recheck_oldest_overdue_seconds: int | None = 0,
) -> dict[str, Any]:
    """构造不可变 fail-closed 暂缓决策（v1.2.12 H1 + v1.2.14 P0-5）"""
    ref_now = (now or datetime.now(timezone.utc))
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    ttl = max(30, int(decision_ttl_seconds))
    exp = ref_now + timedelta(seconds=ttl)
    clean_reasons = [str(r) for r in (reasons or []) if str(r).strip()] or ["缺少有效门槛评估结果，默认拒绝自动放行"]
    return {
        "decision_id": f"gate_{ref_now.strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:8]}",
        "sampled_at": ref_now.isoformat(),
        "expires_at": exp.isoformat(),
        "gate": "hold",
        "allowed_batch": 0,
        "recommended_batch": 0,
        "reasons": clean_reasons,
        "due_recheck_works": int(due_recheck_works) if isinstance(due_recheck_works, int) and not isinstance(due_recheck_works, bool) else None,
        "db_pending_unique_works": int(db_pending_unique_works) if isinstance(db_pending_unique_works, int) and not isinstance(db_pending_unique_works, bool) else None,
        "recheck_oldest_overdue_seconds": int(recheck_oldest_overdue_seconds) if isinstance(recheck_oldest_overdue_seconds, int) and not isinstance(recheck_oldest_overdue_seconds, bool) else None,
    }


def is_emby_gate_decision_valid_for_auto_release(
    decision: dict[str, Any] | None,
    *,
    now: datetime | None = None,
) -> tuple[bool, list[str], int]:
    """
    严格校对本轮 Emby 自动放行门槛决策（v1.2.12 H1 + v1.2.14 P0-5）：
    - 仅当 decision 为有效非空 dict、含 decision_id、合法未过期 sampled_at/expires_at、gate == 'pilot_ready' 且正整数 allowed_batch > 0 时允许放行；
    - caution / hold / 过期 / 缺字段 / 非法类型一律返回 (False, reasons, 0)。
    """
    ref_now = now or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    if not isinstance(decision, dict) or not decision:
        return False, ["门槛决策缺失，默认拒绝自动放行"], 0
    decision_id = str(decision.get("decision_id") or "").strip()
    if not decision_id:
        return False, ["门槛决策缺少 decision_id，拒绝自动放行"], 0
    exp_raw = decision.get("expires_at")
    exp_dt: datetime | None = None
    if isinstance(exp_raw, str) and exp_raw.strip():
        try:
            parsed = datetime.fromisoformat(exp_raw.replace("Z", "+00:00"))
            if parsed.tzinfo is not None:
                exp_dt = parsed.astimezone(timezone.utc)
        except ValueError:
            exp_dt = None
    if exp_dt is None or exp_dt <= ref_now:
        return False, [f"门槛决策 {decision_id} 已过期或有效期非法，拒绝自动放行"], 0
    raw_sampled = decision.get("sampled_at")
    s_dt: datetime | None = None
    if isinstance(raw_sampled, str) and raw_sampled.strip():
        try:
            sp = datetime.fromisoformat(raw_sampled.replace("Z", "+00:00"))
            if sp.tzinfo is not None:
                s_dt = sp.astimezone(timezone.utc)
        except ValueError:
            s_dt = None
    if s_dt is None or s_dt > ref_now + timedelta(seconds=60):
        return False, [f"门槛决策 {decision_id} 缺少采样时间 sampled_at 或采样时间非法，拒绝自动放行"], 0
    gate = str(decision.get("gate") or "hold").strip().lower()
    raw_ab = decision.get("allowed_batch")
    if isinstance(raw_ab, bool) or not isinstance(raw_ab, int):
        return False, ["门槛允许放行上限类型非法"], 0
    allowed_batch = int(raw_ab)
    reasons = [str(r) for r in (decision.get("reasons") or []) if str(r).strip()]
    if gate != "pilot_ready":
        return False, reasons or [f"当前门槛状态为 {gate}，仅 pilot_ready 允许自动放行"], 0
    if allowed_batch <= 0:
        return False, reasons or ["门槛允许放行上限为 0"], 0
    return True, reasons, allowed_batch


def evaluate_emby_expansion_gate(
    telemetry: dict[str, Any] | None,
    recheck_trend: dict[str, Any] | None = None,
    *,
    now: datetime | None = None,
    decision_ttl_seconds: int = DEFAULT_EMBY_GATE_TTL_SECONDS,
    max_pilot_batch: int = DEFAULT_EMBY_PILOT_MAX_BATCH,
    max_telemetry_age_seconds: int = DEFAULT_EMBY_MAX_TELEMETRY_AGE_SECONDS,
    require_anime_health: bool = False,
) -> dict[str, Any]:
    """
    评估当前系统是否适合自动放行 Emby 扩库新批次（v1.2.14 P0-5 严格完整证据 fail-closed）：
    - 严禁将缺失字段、None、布尔值、字符串、负数、未知状态填零或默认视为正常；
    - 强制核验 missing_roles、worker_online、队列运行态、样本新鲜度、策略同步、核心源启用/closed/非恢复爬坡/非协调降级；
    - 到期数明确为 0 时才允许 oldest_overdue_recheck_seconds 为空；
    - 仅 pilot_ready 允许自动放行（allowed_batch = max_pilot_batch，默认 20）；hold 与 caution 的 allowed_batch 均为 0。
    """
    ref_now = now or datetime.now(timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    ttl = max(30, int(decision_ttl_seconds))
    exp_iso = (ref_now + timedelta(seconds=ttl)).isoformat()
    decision_id = f"gate_{ref_now.strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:8]}"

    if not isinstance(telemetry, dict) or not telemetry:
        return make_emby_gate_hold_decision(["遥测输入为空，默认拒绝自动放行"], now=ref_now, decision_ttl_seconds=ttl)

    hold_reasons: list[str] = []
    sh = telemetry.get("sources_health")
    adj = telemetry.get("adjudication_healing")
    q = telemetry.get("queue")
    if not isinstance(sh, dict) or not sh:
        hold_reasons.append("缺少关键指标 sources_health")
        sh = {}
    if not isinstance(adj, dict) or not adj:
        hold_reasons.append("缺少关键指标 adjudication_healing")
        adj = {}
    if not isinstance(q, dict) or not q:
        hold_reasons.append("缺少关键指标 queue")
        q = {}

    raw_snap_at = telemetry.get("snapshot_generated_at")
    snap_dt: datetime | None = None
    if isinstance(raw_snap_at, str) and raw_snap_at.strip():
        try:
            p_dt = datetime.fromisoformat(raw_snap_at.replace("Z", "+00:00"))
            if p_dt.tzinfo is not None:
                snap_dt = p_dt.astimezone(timezone.utc)
        except ValueError:
            snap_dt = None
    if snap_dt is None:
        hold_reasons.append("缺少遥测采样时间 snapshot_generated_at 或格式非法")
    else:
        snap_age = (ref_now - snap_dt).total_seconds()
        if snap_age < -60:
            hold_reasons.append("遥测采样时间处于未来，拒绝放行")
        elif snap_age > max(30, int(max_telemetry_age_seconds)):
            hold_reasons.append(f"遥测快照已陈旧 ({int(snap_age)}s)")

    if "missing_roles" not in telemetry or not isinstance(telemetry.get("missing_roles"), list):
        hold_reasons.append("缺少角色心跳完整性字段 missing_roles")
    else:
        raw_mr = telemetry.get("missing_roles") or []
        if any(not isinstance(r, str) or not r.strip() for r in raw_mr):
            hold_reasons.append("missing_roles 包含非法角色标识")
        missing_roles = [r.strip() for r in raw_mr if isinstance(r, str) and r.strip()]
        if missing_roles:
            hold_reasons.append(f"关键进程心跳不全 ({','.join(missing_roles)})")

    if telemetry.get("worker_online") is not True:
        hold_reasons.append("缺少有效 Worker 在线确认 (worker_online!=true)")

    if "telemetry_incomplete" in telemetry and telemetry.get("telemetry_incomplete") is not False:
        hold_reasons.append("跨进程遥测不完整 (telemetry_incomplete!=false)")

    policy_sync = telemetry.get("policy_sync")
    if not isinstance(policy_sync, dict) or not policy_sync:
        hold_reasons.append("缺少策略同步状态 policy_sync")
    else:
        if policy_sync.get("worker_alive") is not True:
            hold_reasons.append("Worker 进程心跳离线 (policy_sync.worker_alive!=true)")
        if policy_sync.get("scheduler_alive") is not True:
            hold_reasons.append("Scheduler 进程心跳离线 (policy_sync.scheduler_alive!=true)")
        if bool(policy_sync.get("local_sync_error")) or bool(policy_sync.get("worker_sync_error")) or bool(policy_sync.get("scheduler_sync_error")):
            hold_reasons.append("数据源限流策略同步存在错误")

    roles_freshness = telemetry.get("roles_freshness")
    if not isinstance(roles_freshness, dict) or not roles_freshness:
        hold_reasons.append("缺少角色心跳新鲜度 roles_freshness")
    else:
        w_fresh = roles_freshness.get("worker")
        if not isinstance(w_fresh, dict) or w_fresh.get("alive") is not True or w_fresh.get("stale") is True:
            hold_reasons.append("Worker 角色心跳缺失、超时或异常")
        elif "age_seconds" in w_fresh:
            ok_age, _, age_err = _strict_nonneg_int(w_fresh, "age_seconds")
            if not ok_age:
                hold_reasons.append(f"Worker 心跳年龄非法: {age_err}")

    if q.get("running") is not True:
        hold_reasons.append("消费队列运行态缺失或未运行 (queue.running!=true)")

    ok_pending, db_pending, pending_err = _strict_nonneg_int(q, "db_pending_unique_works")
    if not ok_pending:
        hold_reasons.append(f"队列待处理指标缺失或非法 ({pending_err})")

    for core_s in ("tmdb", "douban"):
        s_info = sh.get(core_s)
        if not isinstance(s_info, dict) or not s_info:
            hold_reasons.append(f"缺少核心源 {core_s} 健康状态")
            continue
        if "enabled" not in s_info or not isinstance(s_info.get("enabled"), bool):
            hold_reasons.append(f"核心源 {core_s} 缺少明确布尔型 enabled 状态")
            continue
        s_enabled = bool(s_info["enabled"])
        if core_s == "tmdb":
            if not s_enabled:
                hold_reasons.append("核心主键源 tmdb 未启用")
                continue
            if "configured" in s_info and s_info.get("configured") is not True:
                hold_reasons.append("核心主键源 tmdb 未配置有效 API Key")
                continue
        if not s_enabled:
            if core_s == "douban":
                hold_reasons.append("核心源 douban 已停用，暂停自动扩库")
            continue
        raw_st = s_info.get("status")
        if not isinstance(raw_st, str) or raw_st != "closed":
            hold_reasons.append(f"核心源 {core_s} 非正常闭合状态 ({raw_st!r})")
        if s_info.get("pending_business_recovery_op"):
            hold_reasons.append(f"核心源 {core_s} 尚待原操作业务验证")
        if "coordination_degraded" in s_info and s_info.get("coordination_degraded") is not False:
            hold_reasons.append(f"核心源 {core_s} 处于跨进程协调降级状态")
        if "policy_unsynced" in s_info and s_info.get("policy_unsynced") is not False:
            hold_reasons.append(f"核心源 {core_s} 限流策略尚未同步")
        if "search_ramp_active" in s_info and s_info.get("search_ramp_active") is not False:
            hold_reasons.append(f"核心源 {core_s} 处于恢复爬坡观察期")
        if "ramp_rate_multiplier" in s_info:
            rm = s_info.get("ramp_rate_multiplier")
            if isinstance(rm, bool) or not isinstance(rm, (int, float)) or float(rm) < 1.0:
                hold_reasons.append(f"核心源 {core_s} 恢复爬坡速率未恢复至 100% ({rm!r})")
        if "retry_after_seconds" in s_info:
            ok_ra, ra_val, ra_err = _strict_nonneg_int(s_info, "retry_after_seconds")
            if not ok_ra or ra_val > 0:
                hold_reasons.append(f"核心源 {core_s} 仍存在退避剩余时间 ({ra_err or ra_val})")
        if isinstance(s_info.get("operation_cooldowns"), dict) and s_info.get("operation_cooldowns"):
            hold_reasons.append(f"核心源 {core_s} 存在操作级冷却 ({','.join(sorted(s_info['operation_cooldowns'].keys())[:3])})")

    bgm_info = sh.get("bangumi")
    if require_anime_health:
        if not isinstance(bgm_info, dict) or bgm_info.get("enabled") is not True or bgm_info.get("status") != "closed":
            hold_reasons.append("动漫扩库要求 Bangumi 处于启用且正常闭合状态")
    if isinstance(bgm_info, dict) and bgm_info.get("enabled") is True:
        bgm_deg = bgm_info.get("op_timeout_degraded")
        if isinstance(bgm_deg, dict) and bgm_deg.get("bangumi_episodes") is True:
            hold_reasons.append("Bangumi 分集操作处于连续超时低并发降级期")

    ok_due, due_works, due_err = _strict_nonneg_int(adj, "due_recheck_works")
    if not ok_due:
        hold_reasons.append(f"待复核到期指标缺失或非法 ({due_err})")

    if "recheck_works_total" in adj:
        ok_tot, tot_works, tot_err = _strict_nonneg_int(adj, "recheck_works_total")
        if not ok_tot:
            hold_reasons.append(f"待复核总量指标非法 ({tot_err})")
        elif ok_due and tot_works < due_works:
            hold_reasons.append(f"待复核总量 ({tot_works}) 小于已到期数 ({due_works})，快照不一致")

    recheck_oldest_sec = 0
    if "oldest_overdue_recheck_seconds" not in adj:
        if not (ok_due and due_works == 0):
            hold_reasons.append("缺少必需指标 oldest_overdue_recheck_seconds")
    elif adj.get("oldest_overdue_recheck_seconds") is None:
        if not (ok_due and due_works == 0):
            hold_reasons.append("到期数非零时 oldest_overdue_recheck_seconds 不可为空")
    else:
        ok_old, old_val, old_err = _strict_nonneg_int(adj, "oldest_overdue_recheck_seconds")
        if not ok_old:
            hold_reasons.append(f"复核最老逾期指标非法 ({old_err})")
        else:
            recheck_oldest_sec = old_val

    if recheck_trend is None or not isinstance(recheck_trend, dict):
        hold_reasons.append("缺少巡检趋势证据 recheck_trend，拒绝自动扩库")
    trend = recheck_trend if isinstance(recheck_trend, dict) else {}
    due_pressure = trend.get("due_pressure")
    if due_pressure is not None and not isinstance(due_pressure, dict):
        hold_reasons.append("巡检趋势 due_pressure 类型非法")
        due_pressure = {}
    elif due_pressure is None:
        due_pressure = {}

    two_30m_rising = bool(due_pressure.get("recent_two_30m_due_rising"))

    # v1.2.15 P0-D：严格落实 6h 净减、12h 净减、24h 电视剧严格完成不降三大趋势条件（无待复核存量 status=='empty' 除外）
    trend_status = str(trend.get("status") or "").strip().lower()
    if isinstance(recheck_trend, dict) and trend_status != "empty":
        wins = trend.get("windows") if isinstance(trend.get("windows"), list) else []
        w6 = next((w for w in wins if isinstance(w, dict) and w.get("hours") == 6), None)
        w12 = next((w for w in wins if isinstance(w, dict) and w.get("hours") == 12), None)
        if w6 is None or w12 is None:
            hold_reasons.append("缺少完整的 6 小时与 12 小时巡检趋势窗口，暂缓扩库")
        else:
            r6 = w6.get("net_removed")
            r12 = w12.get("net_removed")
            if isinstance(r6, bool) or not isinstance(r6, (int, float)) or float(r6) <= 0:
                hold_reasons.append(f"近 6 小时待复核未净减 ({r6!r})，暂缓扩库")
            if isinstance(r12, bool) or not isinstance(r12, (int, float)) or float(r12) <= 0:
                hold_reasons.append(f"近 12 小时待复核未净减 ({r12!r})，暂缓扩库")
        tv_d24 = trend.get("tv_strict_ready_delta_24h")
        if tv_d24 is None or isinstance(tv_d24, bool) or not isinstance(tv_d24, (int, float)):
            hold_reasons.append("缺少近 24 小时电视剧严格完成趋势 (tv_strict_ready_delta_24h)，暂缓扩库")
        elif float(tv_d24) < 0:
            hold_reasons.append(f"近 24 小时电视剧严格完成下降 ({tv_d24})，暂缓扩库")
    elif isinstance(recheck_trend, dict) and trend_status == "empty":
        tv_d24 = trend.get("tv_strict_ready_delta_24h")
        if tv_d24 is not None and not isinstance(tv_d24, bool) and isinstance(tv_d24, (int, float)) and float(tv_d24) < 0:
            hold_reasons.append(f"近 24 小时电视剧严格完成下降 ({tv_d24})，暂缓扩库")

    if ok_due and recheck_oldest_sec > 3600:
        hold_reasons.append(f"复核最老等待约 {recheck_oldest_sec // 60} 分钟（超过 60 分钟门槛）")
    if ok_due and due_works > 300 and (two_30m_rising or trend.get("status") == "stalled"):
        hold_reasons.append(f"已到期 {due_works} 部超过 300 且持续未下降")
    if bool(due_pressure.get("queue_sudden_drop_cooling")):
        hold_reasons.append("近期队列突降伴随冷却延后，禁止误判达标")

    if isinstance(max_pilot_batch, bool) or not isinstance(max_pilot_batch, int) or max_pilot_batch <= 0:
        hold_reasons.append(f"试点单批上限非法或为零 ({max_pilot_batch!r})")

    if hold_reasons:
        return {
            "decision_id": decision_id,
            "sampled_at": ref_now.isoformat(),
            "expires_at": exp_iso,
            "gate": "hold",
            "allowed_batch": 0,
            "recommended_batch": 0,
            "reasons": hold_reasons,
            "due_recheck_works": due_works if ok_due else None,
            "db_pending_unique_works": db_pending if ok_pending else None,
            "recheck_oldest_overdue_seconds": recheck_oldest_sec if ok_due else None,
        }

    pilot_ok = (
        due_works <= 100
        and db_pending <= 100
        and recheck_oldest_sec < 1200
        and not two_30m_rising
    )
    pilot_cap = max(1, min(100, int(max_pilot_batch)))
    if pilot_ok:
        return {
            "decision_id": decision_id,
            "sampled_at": ref_now.isoformat(),
            "expires_at": exp_iso,
            "gate": "pilot_ready",
            "allowed_batch": pilot_cap,
            "recommended_batch": pilot_cap,
            "reasons": [f"核心源与心跳正常，已到期与队列均 ≤ 100 且复核最老逾期 < 20 分钟，可按 {pilot_cap}→50→100 试放"],
            "due_recheck_works": due_works,
            "db_pending_unique_works": db_pending,
            "recheck_oldest_overdue_seconds": recheck_oldest_sec,
        }

    return {
        "decision_id": decision_id,
        "sampled_at": ref_now.isoformat(),
        "expires_at": exp_iso,
        "gate": "caution",
        "allowed_batch": 0,
        "recommended_batch": 0,
        "reasons": [f"当前已到期 {due_works} 部、全队列 {db_pending} 部、最老复核等待 {recheck_oldest_sec // 60} 分钟，观察态禁止自动放行"],
        "due_recheck_works": due_works,
        "db_pending_unique_works": db_pending,
        "recheck_oldest_overdue_seconds": recheck_oldest_sec,
    }


async def compute_emby_effective_release_allowance(
    session: AsyncSession,
    *,
    emby_cfg: dict[str, Any],
    gate_decision: dict[str, Any] | None,
    eligible_count: int,
    gate_enforced: bool,
    triggered_by: str = "scheduler",
    batch_limit_override: int | None = None,
    auto_hold_reasons: list[str] | None = None,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """
    v1.2.15 P0-D 统一资格与额度计算（例行自动同步、仅放待发、独立建议模式共用同一规则）：
    - 绝不将 daily_release_cap 向上抬升至 approved_pilot_stage_cap；
    - 自动路径下零批量配置（batch_release_limit<=0 / approved_pilot_stage_cap<=0 / daily_release_cap<=0）或人工暂停绝不可被正数 override 绕过；
    - 放行量严格取 min(配置单批上限, 批准阶段上限, 决策上限, 近 24h 滚动实际余额, 有效候选数)，且遵守上一批观察期。
    """
    ref_now = now_dt or utcnow()
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=timezone.utc)
    cfg = emby_cfg if isinstance(emby_cfg, dict) else {}
    paused = bool(cfg.get("pause_new_batches", False))
    staged_enabled = bool(cfg.get("staged_batch_enabled", True))
    cfg_batch_limit = int(cfg.get("batch_release_limit", 100) if cfg.get("batch_release_limit") is not None else 100)
    raw_stage_cap = cfg.get("approved_pilot_stage_cap", DEFAULT_EMBY_PILOT_MAX_BATCH)
    approved_stage_cap = max(0, min(100, int(raw_stage_cap if raw_stage_cap is not None else DEFAULT_EMBY_PILOT_MAX_BATCH)))
    raw_observe_h = cfg.get("post_release_observe_hours", 24)
    post_release_observe_hours = max(0, min(168, int(raw_observe_h if raw_observe_h is not None else 24)))
    raw_daily_cap = cfg.get("daily_release_cap", 40)
    daily_release_cap = max(0, min(500, int(raw_daily_cap if raw_daily_cap is not None else 40)))

    hold_list = [str(r) for r in (auto_hold_reasons or []) if str(r).strip()]
    is_auto = triggered_by == "scheduler" or gate_enforced

    # 滚动 24 小时已放行量与最近一次实际放行时刻（供观察期与日余额统一核算）
    day_cutoff = ref_now - timedelta(hours=24)
    released_24h = int(
        await session.scalar(
            select(func.coalesce(func.sum(EmbyGateDecisionReceipt.enqueued_count), 0)).where(
                EmbyGateDecisionReceipt.consumed_at >= day_cutoff,
            )
        )
        or 0
    )
    remaining_24h = max(0, daily_release_cap - released_24h)

    observe_rem_minutes = 0
    if post_release_observe_hours > 0:
        last_rel_rcpt = await session.scalar(
            select(EmbyGateDecisionReceipt)
            .where(EmbyGateDecisionReceipt.enqueued_count > 0)
            .order_by(EmbyGateDecisionReceipt.consumed_at.desc())
            .limit(1)
        )
        if last_rel_rcpt is not None and last_rel_rcpt.consumed_at is not None:
            last_rel_dt = (
                last_rel_rcpt.consumed_at.replace(tzinfo=timezone.utc)
                if last_rel_rcpt.consumed_at.tzinfo is None
                else last_rel_rcpt.consumed_at.astimezone(timezone.utc)
            )
            obs_rem_sec = (last_rel_dt + timedelta(hours=post_release_observe_hours) - ref_now).total_seconds()
            if obs_rem_sec > 0:
                observe_rem_minutes = max(1, int(obs_rem_sec // 60))

    if paused:
        return {
            "allowed_count": 0,
            "hold_reason": "manual_paused",
            "hold_reasons": hold_list or ["已人工勾选暂停新批次放行"],
            "paused": True,
            "approved_stage_cap": approved_stage_cap,
            "daily_release_cap": daily_release_cap,
            "released_24h": released_24h,
            "remaining_24h": remaining_24h,
            "observe_remaining_minutes": observe_rem_minutes,
        }

    # 零配置保护：配置项为 0 时绝不允许通过正数 override 绕过（自动与默认分批均生效）
    zero_cfg_guard = (cfg_batch_limit <= 0) or (is_auto and (approved_stage_cap <= 0 or daily_release_cap <= 0))
    if zero_cfg_guard:
        if is_auto or cfg_batch_limit <= 0:
            return {
                "allowed_count": 0,
                "hold_reason": "batch_release_limit_zero_guard",
                "hold_reasons": hold_list or ["放行上限或日限额配置为 0，已保护性暂停放行"],
                "paused": False,
                "approved_stage_cap": approved_stage_cap,
                "daily_release_cap": daily_release_cap,
                "released_24h": released_24h,
                "remaining_24h": remaining_24h,
                "observe_remaining_minutes": observe_rem_minutes,
            }

    gate_cap: int | None = None
    if gate_enforced:
        gate_ok, gate_reasons, g_cap = is_emby_gate_decision_valid_for_auto_release(gate_decision, now=ref_now)
        if not gate_ok:
            for gr in gate_reasons:
                if gr not in hold_list:
                    hold_list.append(gr)
        else:
            gate_cap = g_cap
        if observe_rem_minutes > 0 and eligible_count > 0:
            hold_list.append(f"处于前一批自动放行后 {post_release_observe_hours}h 观察期（剩余约 {observe_rem_minutes} 分钟）")
        if gate_ok and eligible_count > 0 and not hold_list:
            from app.services.patrol_audit import last_batch_audit

            prior = await last_batch_audit(session, ref_now)
            if prior:
                if not prior["matched"]:
                    hold_list.append("上批放行回执缺少可核对的作业明细")
                elif prior["settled_pct"] < 95 or prior["counts"].get("failed", 0):
                    hold_list.append("上批结算不足 95% 或仍有失败项，暂停自动续放")
                if prior["enqueued"] > prior["allowed"]:
                    hold_list.append("上批入队数超过决策上限，需人工核对")
        if remaining_24h <= 0 and eligible_count > 0:
            hold_list.append(f"近 24 小时自动放行已达单日上限 ({released_24h}/{daily_release_cap} 部)")

    if gate_enforced and hold_list:
        return {
            "allowed_count": 0,
            "hold_reason": "health_gate_hold",
            "hold_reasons": hold_list,
            "paused": False,
            "approved_stage_cap": approved_stage_cap,
            "daily_release_cap": daily_release_cap,
            "released_24h": released_24h,
            "remaining_24h": remaining_24h,
            "observe_remaining_minutes": observe_rem_minutes,
        }

    if batch_limit_override is not None and int(batch_limit_override) > 0:
        eff_cap = int(batch_limit_override)
        if is_auto and cfg_batch_limit > 0:
            eff_cap = min(eff_cap, cfg_batch_limit)
    elif staged_enabled and cfg_batch_limit > 0:
        eff_cap = cfg_batch_limit
    else:
        eff_cap = 100

    if gate_enforced:
        caps = [eff_cap, cfg_batch_limit, approved_stage_cap, remaining_24h, max(0, int(eligible_count))]
        if gate_cap is not None:
            caps.append(gate_cap)
        allowed_count = max(0, min(caps))
    else:
        allowed_count = max(0, min(eff_cap, max(0, int(eligible_count))))

    return {
        "allowed_count": allowed_count,
        "hold_reason": "",
        "hold_reasons": hold_list,
        "paused": False,
        "approved_stage_cap": approved_stage_cap,
        "daily_release_cap": daily_release_cap,
        "released_24h": released_24h,
        "remaining_24h": remaining_24h,
        "observe_remaining_minutes": observe_rem_minutes,
    }


async def _evaluate_live_emby_gate(session: AsyncSession, *, max_pilot_batch: int = DEFAULT_EMBY_PILOT_MAX_BATCH) -> dict[str, Any]:
    """在事务锁外基于真实聚合遥测与巡检历史评估 Emby 自动扩库门槛（P0-5 自动路径兜底）。"""
    from app.core.cluster_state import build_aggregated_runtime_telemetry
    from app.core.progress import patrol_trend

    try:
        tele = await build_aggregated_runtime_telemetry(session, ALLOWED_SOURCES)
        trend = await asyncio.to_thread(
            patrol_trend,
            get_settings().logs_dir,
            datetime.fromisoformat(tele["snapshot_generated_at"]),
            tele["adjudication_healing"],
        )
        return evaluate_emby_expansion_gate(tele, trend, max_pilot_batch=max_pilot_batch)
    except Exception as exc:
        return make_emby_gate_hold_decision([f"自动路径门槛评估异常，默认拒绝: {redact_sensitive_text(str(exc))[:120]}"])


async def sync_from_emby_server(
    session: AsyncSession,
    *,
    mode: str = "delta",
    library_ids_override: list[str] | None = None,
    job_name: str = "",
    triggered_by: str = "manual",
    batch_limit_override: int | None = None,
    idempotency_key: str = "",
    release_staged_only: bool = False,
    auto_hold_reasons: list[str] | None = None,
    gate_decision: dict[str, Any] | None = None,
    gate_reevaluator: Callable[[AsyncSession], Awaitable[dict[str, Any]]] | None = None,
    enforce_gate: bool = False,
) -> dict[str, Any]:
    """
    执行从 Emby 服务器拉取导入任务（E.1~E.4 持久化待发清单 + 手动/自动共用限量放行与暂停续传）：
    - mode="delta"（默认推荐）：跨库按 (media_type, tmdb_id) 去重写入 EmbyStagedCandidate，按 batch_release_limit 小批放行；
    - pause_new_batches=True 时（含回退旧模式期间）自动与手动均暂停发放新批次（enqueued=0），不影响已入队任务、不删在库作品；
    - 每批发放前在单一写事务内重新核对在库、在途和失败隔离，同事务完成候选分配、创建批次和推进回执，防重复点击与崩溃重投。
    """
    from app.services.ingest_jobs import create_ingest_job_in_tx, wake_local_worker_if_running

    idem_clean = (idempotency_key or "").strip()[:96]
    run_id = f"emby_{uuid.uuid4().hex[:10]}"
    started_iso = utcnow().isoformat()
    t0 = time.perf_counter()

    async with _get_emby_sync_lock():
        if idem_clean:
            prev_manual = await get_setting_value(session, "emby_last_manual_sync_state")
            if isinstance(prev_manual, dict) and prev_manual.get("idempotency_key") == idem_clean:
                return {
                    "ok": True,
                    "idempotent_replay": True,
                    "run_id": prev_manual.get("last_run_id") or run_id,
                    "scope_status": prev_manual.get("scope_status") or "ok",
                    "job_id": prev_manual.get("job_id"),
                    "enqueued": int(prev_manual.get("enqueued") or 0),
                    "staged_remaining_count": int(prev_manual.get("staged_remaining_count") or 0),
                    "paused": bool(prev_manual.get("paused", False)),
                    "mode": mode,
                    "message": f"幂等请求已去重复用（批次 #{prev_manual.get('job_id') or '-'}）",
                    "scan": prev_manual.get("scan_summary") or {},
                }

        runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
        emby_cfg = runtime_cfg.get("emby") or {}
        paused = bool(emby_cfg.get("pause_new_batches", False))
        staged_enabled = bool(emby_cfg.get("staged_batch_enabled", True))
        cfg_batch_limit = int(emby_cfg.get("batch_release_limit", 100))

        scan: dict[str, Any]
        public_summary: dict[str, Any]
        latest_run_uid: str | None = None
        if release_staged_only and mode == "delta":
            latest_run = await session.scalar(
                select(EmbyScanRun).where(EmbyScanRun.scan_only.is_(False)).order_by(EmbyScanRun.id.desc()).limit(1)
            )
            latest_run_uid = str(latest_run.run_uid) if latest_run and latest_run.run_uid else None
            staged_cnt_now = int(
                await session.scalar(select(func.count(EmbyStagedCandidate.id)).where(EmbyStagedCandidate.status == "staged"))
                or 0
            )
            scan = {
                "scope_status": "ok",
                "scan_complete": bool(latest_run.scan_complete) if latest_run else True,
                "scanned_library_ids": list(latest_run.scanned_library_ids or []) if latest_run else [],
                "per_library_stats": list(latest_run.per_library_stats or []) if latest_run else [],
                "emby_raw_items": int(latest_run.emby_raw_items or 0) if latest_run else 0,
                "resolved_unique_total": int(latest_run.resolved_unique_total or 0) if latest_run else staged_cnt_now,
                "already_in_db_count": int(latest_run.already_in_db_count or 0) if latest_run else 0,
                "already_queued_count": int(latest_run.already_queued_count or 0) if latest_run else 0,
                "quarantined_failed_count": int(latest_run.quarantined_failed_count or 0) if latest_run else 0,
                "skipped_no_id_count": int(latest_run.skipped_no_id_count or 0) if latest_run else 0,
                "new_count": staged_cnt_now,
                "_new_items": [],
                "_all_items": [],
            }
            public_summary = {k: v for k, v in scan.items() if not k.startswith("_")}
        else:
            scan = await scan_emby_inventory_delta(
                session,
                library_ids_override=library_ids_override,
                persist_imdb_state=True,
            )
            public_summary = {k: v for k, v in scan.items() if not k.startswith("_")}

        scope_status = str(scan.get("scope_status") or "ok")
        if scope_status != "ok":
            err_msg = str(scan.get("empty_scope_reason") or "Emby 媒体库范围无效或为空，已中止同步")
            if triggered_by == "scheduler":
                prev_st = dict(await get_setting_value(session, "emby_auto_sync_state") or {})
                prev_st.update(
                    {
                        "last_run_id": run_id,
                        "last_attempt_at": utcnow().isoformat(),
                        "last_status": scope_status,
                        "scan_status": scope_status,
                        "release_status": "aborted_invalid_scope",
                        "last_error": err_msg,
                    }
                )
                await set_setting_value(session, "emby_auto_sync_state", prev_st)
                await session.commit()
            return {
                "ok": False,
                "run_id": run_id,
                "scope_status": scope_status,
                "scan_status": scope_status,
                "release_status": "aborted_invalid_scope",
                "job_id": None,
                "enqueued": 0,
                "staged_remaining_count": 0,
                "paused": paused,
                "mode": mode,
                "message": err_msg,
                "scan": public_summary,
            }

        raw_candidates: list[dict[str, Any]] = scan["_all_items"] if mode == "all" else scan["_new_items"]

        # v1.2.14 P0-5：自动路径强制评估门槛（覆盖调用方未传 gate_decision / enforce_gate 的情形），并在长扫描后进入事务锁前重算最新门槛
        approved_stage_cap = max(
            1,
            min(100, int(emby_cfg.get("approved_pilot_stage_cap", DEFAULT_EMBY_PILOT_MAX_BATCH) or DEFAULT_EMBY_PILOT_MAX_BATCH)),
        )
        gate_enforced = bool((triggered_by == "scheduler" and mode == "delta") or enforce_gate)
        effective_gate: dict[str, Any] | None = dict(gate_decision) if isinstance(gate_decision, dict) else None
        if gate_enforced:
            if gate_reevaluator is not None:
                try:
                    reeval_res = await gate_reevaluator(session)
                    effective_gate = (
                        dict(reeval_res)
                        if isinstance(reeval_res, dict)
                        else make_emby_gate_hold_decision(["放行前重算门槛返回非法结果，默认拒绝"])
                    )
                except Exception as reeval_exc:
                    effective_gate = make_emby_gate_hold_decision(
                        [f"放行前重算门槛异常，默认拒绝: {redact_sensitive_text(str(reeval_exc))[:120]}"]
                    )
            elif effective_gate is None and not auto_hold_reasons:
                effective_gate = await _evaluate_live_emby_gate(session, max_pilot_batch=approved_stage_cap)
            elif effective_gate is None and auto_hold_reasons:
                effective_gate = make_emby_gate_hold_decision(list(auto_hold_reasons))

        # 临界区原子提交：PG 事务级互斥锁 + 持久化待发清单 + 事务内复查最新暂停状态/单次决策消费/在库/在途/隔离 + 限量放行创建任务 + 写入回执
        try:
            if not get_settings().is_sqlite:
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtext(:lk))"),
                    {"lk": "mediadb:emby_sync:commit"},
                )

            now_dt = utcnow()
            reeval_interval_min = 30
            post_release_observe_hours = 24
            daily_release_cap = 40
            # 事务内再次核对最新人工暂停、批准阶段上限与观察期配置（防止长扫描期间用户切换暂停开关）
            latest_rt_cfg = await get_setting_value(session, "runtime_config") or runtime_cfg
            latest_emby_cfg = latest_rt_cfg.get("emby") if isinstance(latest_rt_cfg, dict) else emby_cfg
            if isinstance(latest_emby_cfg, dict):
                paused = bool(latest_emby_cfg.get("pause_new_batches", paused))
                staged_enabled = bool(latest_emby_cfg.get("staged_batch_enabled", staged_enabled))
                cfg_batch_limit = int(latest_emby_cfg.get("batch_release_limit", cfg_batch_limit) if latest_emby_cfg.get("batch_release_limit") is not None else cfg_batch_limit)
                raw_apc = latest_emby_cfg.get("approved_pilot_stage_cap", approved_stage_cap)
                approved_stage_cap = max(0, min(100, int(raw_apc if raw_apc is not None else DEFAULT_EMBY_PILOT_MAX_BATCH)))
                reeval_interval_min = max(5, min(360, int(latest_emby_cfg.get("staged_reeval_interval_minutes", 30) or 30)))
                raw_obs = latest_emby_cfg.get("post_release_observe_hours", 24)
                post_release_observe_hours = max(0, min(168, int(raw_obs if raw_obs is not None else 24)))
                # v1.2.15 P0-D：严禁将 daily_release_cap 向上抬升至 approved_stage_cap（例如日额 5 不得被单批 20 放大为 20）
                raw_drc = latest_emby_cfg.get("daily_release_cap", 40)
                daily_release_cap = max(0, min(500, int(raw_drc if raw_drc is not None else 40)))

            gate_dec_id = str((effective_gate or {}).get("decision_id") or "").strip()
            existing_dec_rcpt: EmbyGateDecisionReceipt | None = None
            if gate_enforced and gate_dec_id:
                existing_dec_rcpt = await session.get(EmbyGateDecisionReceipt, gate_dec_id)

            # 若该 decision_id 已消费且当前未处于人工暂停，立即返回已有回执（禁止二次消费重复放行）
            if existing_dec_rcpt is not None and not paused:
                staged_rem_now = int(
                    await session.scalar(
                        select(func.count(EmbyStagedCandidate.id)).where(EmbyStagedCandidate.status == "staged")
                    )
                    or 0
                )
                stored_rcpt = dict(existing_dec_rcpt.receipt_json or {})
                await session.commit()
                return {
                    "ok": True,
                    "idempotent_replay": True,
                    "decision_already_consumed": True,
                    "run_id": existing_dec_rcpt.run_uid,
                    "scan_run_id": existing_dec_rcpt.scan_run_uid,
                    "decision_id": gate_dec_id,
                    "gate": existing_dec_rcpt.gate,
                    "allowed_batch": existing_dec_rcpt.allowed_batch,
                    "scope_status": scope_status,
                    "scan_status": stored_rcpt.get("scan_status") or "ok",
                    "release_status": "replayed_no_enqueue",
                    "job_id": None,
                    "original_job_id": existing_dec_rcpt.job_id,
                    "original_enqueued": int(existing_dec_rcpt.enqueued_count or 0),
                    "enqueued": 0,
                    "staged_remaining_count": staged_rem_now,
                    "paused": paused,
                    "hold_reason": "decision_already_consumed",
                    "auto_hold_reasons": [f"门槛决策 {gate_dec_id} 已消费过，禁止重复放行"],
                    "batch_release_limit": 0,
                    "next_reeval_at": stored_rcpt.get("next_reeval_at"),
                    "mode": mode,
                    "message": f"门槛决策 {gate_dec_id} 已被消费（原运行 {existing_dec_rcpt.run_uid}），本次重复调用入队 0 部",
                    "receipt": stored_rcpt,
                    "scan": public_summary,
                }

            scan_run_row: EmbyScanRun | None = None
            eff_scan_run_id = latest_run_uid or run_id
            if not release_staged_only:
                all_scan_items = scan.get("_all_items") or []
                all_scan_keys = [(x["media_type"], int(x["tmdb_id"])) for x in all_scan_items]
                scan_ex = await _query_existing_pairs_batched(session, all_scan_keys) if all_scan_keys else set()
                scan_qu = await _query_active_queued_pairs_batched(session, all_scan_keys) if all_scan_keys else set()
                scan_qr = await _query_quarantined_failed_pairs_batched(session, all_scan_keys) if all_scan_keys else {}
                await _upsert_staged_candidates_in_tx(
                    session,
                    all_valid_items=all_scan_items,
                    existing_pairs=scan_ex,
                    queued_pairs=scan_qu,
                    quarantined_map=scan_qr,
                    scan_run_uid=run_id,
                    now_dt=now_dt,
                )
                eff_scan_run_id = run_id
                scan_run_row = EmbyScanRun(
                    run_uid=run_id,
                    scan_only=False,
                    triggered_by=triggered_by,
                    scope_status=scope_status,
                    scan_complete=bool(scan.get("scan_complete", True)),
                    scanned_library_ids=list(scan.get("scanned_library_ids") or []),
                    per_library_stats=list(scan.get("per_library_stats") or []),
                    emby_raw_items=int(scan.get("emby_raw_items") or 0),
                    resolved_unique_total=int(scan.get("resolved_unique_total") or 0),
                    already_in_db_count=int(scan.get("already_in_db_count") or 0),
                    already_queued_count=int(scan.get("already_queued_count") or 0),
                    quarantined_failed_count=int(scan.get("quarantined_failed_count") or 0),
                    skipped_no_id_count=int(scan.get("skipped_no_id_count") or 0),
                    staged_new_count=int(scan.get("new_count") or 0),
                    released_count=0,
                    created_at=now_dt,
                    finished_at=now_dt,
                )
                session.add(scan_run_row)

            staged_remaining_count = 0
            eff_limit_applied: int | None = None
            target_items: list[dict[str, Any]] = []
            staged_rows_to_mark: list[EmbyStagedCandidate] = []
            hold_list = [str(r) for r in (auto_hold_reasons or []) if str(r).strip()]

            if mode == "delta":
                staged_rows = list(
                    (
                        await session.scalars(
                            select(EmbyStagedCandidate)
                            .where(EmbyStagedCandidate.status == "staged")
                            .order_by(EmbyStagedCandidate.first_staged_at.asc(), EmbyStagedCandidate.id.asc())
                        )
                    ).all()
                )
                if staged_rows:
                    st_keys = [(str(r.media_type), int(r.tmdb_id)) for r in staged_rows]
                    latest_existing = await _query_existing_pairs_batched(session, st_keys)
                    latest_queued = await _query_active_queued_pairs_batched(session, st_keys)
                    latest_quarantined = await _query_quarantined_failed_pairs_batched(session, st_keys)
                else:
                    latest_existing, latest_queued, latest_quarantined = set(), set(), {}

                eligible_rows: list[EmbyStagedCandidate] = []
                for s_row in staged_rows:
                    pk = (str(s_row.media_type), int(s_row.tmdb_id))
                    if pk in latest_existing:
                        s_row.status = "existing"
                        s_row.updated_at = now_dt
                    elif pk in latest_queued:
                        s_row.status = "in_flight"
                        s_row.updated_at = now_dt
                    elif pk in latest_quarantined:
                        s_row.status = "quarantined"
                        s_row.updated_at = now_dt
                    else:
                        eligible_rows.append(s_row)

                # v1.2.15 P0-D：与建议模式共用同一资格与额度计算函数 compute_emby_effective_release_allowance
                allowance = await compute_emby_effective_release_allowance(
                    session,
                    emby_cfg=latest_emby_cfg if isinstance(latest_emby_cfg, dict) else emby_cfg,
                    gate_decision=effective_gate,
                    eligible_count=len(eligible_rows),
                    gate_enforced=gate_enforced,
                    triggered_by=triggered_by,
                    batch_limit_override=batch_limit_override,
                    auto_hold_reasons=hold_list,
                    now_dt=now_dt,
                )
                hold_list = list(allowance["hold_reasons"])
                effective_hold_reason = str(allowance["hold_reason"] or "")
                eff_limit_applied = int(allowance["allowed_count"])
                if eff_limit_applied <= 0:
                    staged_remaining_count = len(eligible_rows)
                    target_items = []
                else:
                    staged_rows_to_mark = eligible_rows[:eff_limit_applied]
                    staged_remaining_count = max(0, len(eligible_rows) - len(staged_rows_to_mark))
                    target_items = [
                        {"media_type": str(r.media_type), "tmdb_id": int(r.tmdb_id), "title": r.title}
                        for r in staged_rows_to_mark
                    ]
            else:
                effective_hold_reason = "manual_paused" if paused else ""
                if paused:
                    target_items = []
                else:
                    target_items = list(raw_candidates)

            created_res: dict[str, Any] | None = None
            wake_targets: list[Any] = []
            if target_items:
                src_fmt = "emby_auto" if triggered_by == "scheduler" else "emby_api"
                rem_hint = f"，余 {staged_remaining_count} 部待发" if staged_remaining_count > 0 else ""
                default_title = (
                    f"Emby 定时分批同步 ({len(target_items)} 部{rem_hint})"
                    if triggered_by == "scheduler"
                    else f"Emby {'全量重刷' if mode == 'all' else '分批扩库同步'} ({len(target_items)} 部{rem_hint})"
                )
                created_res = await create_ingest_job_in_tx(
                    session,
                    job_name=job_name.strip() or default_title,
                    source_format=src_fmt,
                    items=[(x["media_type"], int(x["tmdb_id"])) for x in target_items],
                    priority="bulk",
                    submitted_count=len(target_items),
                )
                wake_targets = created_res.pop("_wake_targets", [])
                for s_row in staged_rows_to_mark:
                    s_row.status = "enqueued"
                    s_row.released_job_id = int(created_res["job_id"]) if created_res.get("job_id") else None
                    s_row.released_at = now_dt
                    s_row.idempotency_key = idem_clean or run_id
                    s_row.updated_at = now_dt
                if scan_run_row is not None:
                    scan_run_row.released_count = int(created_res["enqueued"])

            now_iso = now_dt.isoformat()
            next_reeval_dt = now_dt + timedelta(minutes=reeval_interval_min)
            next_reeval_iso = next_reeval_dt.isoformat()
            duration_ms = int((time.perf_counter() - t0) * 1000)
            gate_status_val = str((effective_gate or {}).get("gate") or "")
            gate_allowed_val = (effective_gate or {}).get("allowed_batch")
            gate_reasons_val = list((effective_gate or {}).get("reasons") or [])
            actual_enqueued = int(created_res["enqueued"]) if created_res else 0
            scan_status_val = (
                "skipped_staged_only"
                if release_staged_only
                else ("ok" if bool(scan.get("scan_complete", True)) else "partial")
            )
            release_status_val = (
                "released"
                if actual_enqueued > 0
                else ("paused" if paused else ("held" if effective_hold_reason else "no_candidates"))
            )
            public_summary["staged_remaining_count"] = staged_remaining_count
            public_summary["paused"] = paused
            public_summary["hold_reason"] = effective_hold_reason
            public_summary["auto_hold_reasons"] = hold_list if mode == "delta" else []
            public_summary["batch_release_limit"] = eff_limit_applied
            public_summary["approved_pilot_stage_cap"] = approved_stage_cap
            public_summary["decision_id"] = gate_dec_id
            public_summary["gate"] = gate_status_val
            public_summary["scan_status"] = scan_status_val
            public_summary["release_status"] = release_status_val
            public_summary["next_reeval_at"] = next_reeval_iso
            receipt = {
                "last_run_id": run_id,
                "exec_run_id": run_id,
                "scan_run_id": eff_scan_run_id,
                "decision_id": gate_dec_id,
                "gate": gate_status_val,
                "gate_sampled_at": (effective_gate or {}).get("sampled_at"),
                "gate_expires_at": (effective_gate or {}).get("expires_at"),
                "gate_reasons": gate_reasons_val,
                "allowed_batch": gate_allowed_val,
                "approved_pilot_stage_cap": approved_stage_cap,
                "idempotency_key": idem_clean,
                "last_sync_at": now_iso,
                "last_started_at": started_iso,
                "next_reeval_at": next_reeval_iso,
                "scan_status": scan_status_val,
                "release_status": release_status_val,
                "last_status": (
                    "paused"
                    if (paused and staged_remaining_count > 0)
                    else ("held" if effective_hold_reason in ("health_gate_hold", "batch_release_limit_zero_guard") else "ok")
                ),
                "last_error": "",
                "triggered_by": triggered_by,
                "mode": mode,
                "paused": paused,
                "hold_reason": effective_hold_reason,
                "auto_hold_reasons": hold_list if mode == "delta" else [],
                "batch_release_limit": eff_limit_applied,
                "staged_remaining_count": staged_remaining_count,
                "scope_status": scope_status,
                "scan_complete": bool(scan.get("scan_complete", True)),
                "scanned_library_ids": scan.get("scanned_library_ids") or [],
                "job_id": created_res["job_id"] if created_res else None,
                "enqueued": actual_enqueued,
                "resolved_unique_total": int(scan.get("resolved_unique_total") or 0),
                "already_in_db_count": int(scan.get("already_in_db_count") or 0),
                "already_queued_count": int(scan.get("already_queued_count") or 0),
                "quarantined_failed_count": int(scan.get("quarantined_failed_count") or 0),
                "skipped_no_id_count": int(scan.get("skipped_no_id_count") or 0),
                "duration_ms": duration_ms,
                "scan_summary": {
                    "resolved_unique_total": int(scan.get("resolved_unique_total") or 0),
                    "new_count": int(scan.get("new_count") or 0),
                    "staged_remaining_count": staged_remaining_count,
                },
            }
            if gate_enforced and gate_dec_id and existing_dec_rcpt is None:
                session.add(
                    EmbyGateDecisionReceipt(
                        decision_id=gate_dec_id,
                        run_uid=run_id,
                        scan_run_uid=eff_scan_run_id,
                        gate=gate_status_val or "hold",
                        allowed_batch=int(gate_allowed_val) if isinstance(gate_allowed_val, int) and not isinstance(gate_allowed_val, bool) else 0,
                        enqueued_count=actual_enqueued,
                        staged_remaining_count=staged_remaining_count,
                        job_id=int(created_res["job_id"]) if (created_res and created_res.get("job_id")) else None,
                        reasons_json=hold_list if hold_list else gate_reasons_val,
                        sampled_at=_parse_iso_utc((effective_gate or {}).get("sampled_at")),
                        expires_at=_parse_iso_utc((effective_gate or {}).get("expires_at")),
                        receipt_json=receipt,
                        consumed_at=now_dt,
                    )
                )
            if triggered_by == "scheduler":
                await set_setting_value(session, "emby_auto_sync_state", receipt)
            else:
                await set_setting_value(session, "emby_last_manual_sync_state", receipt)

            await session.commit()
        except Exception:
            await session.rollback()
            raise

        if wake_targets:
            await wake_local_worker_if_running(wake_targets)

        if not created_res:
            ex_cnt = int(scan.get("already_in_db_count") or 0)
            queued_cnt = int(scan.get("already_queued_count") or 0)
            quar_cnt = int(scan.get("quarantined_failed_count") or 0)
            noid_cnt = int(scan.get("skipped_no_id_count") or 0)
            if paused:
                msg = f"Emby 新批次发放当前处于暂停状态：本轮新增入队 0 部（待发清单保留 {staged_remaining_count} 部，已入库 {ex_cnt}、在途 {queued_cnt}、无 ID {noid_cnt}、隔离 {quar_cnt}）"
            elif effective_hold_reason == "batch_release_limit_zero_guard":
                msg = f"Emby 单批放行上限为 0 已触发防全量放飞护栏：本轮新增入队 0 部（待发清单保留 {staged_remaining_count} 部，请设置正数单批上限或显式使用暂停按钮）"
            elif effective_hold_reason == "health_gate_hold":
                msg = f"Emby 自动扩库触发健康门槛暂缓（{'；'.join(hold_list[:2])}）：仅扫描保留 {staged_remaining_count} 部待发清单，本轮未放行新批次"
            else:
                parts: list[str] = [f"已存在 {ex_cnt} 部"]
                if queued_cnt > 0:
                    parts.append(f"在途 {queued_cnt} 部")
                if noid_cnt > 0:
                    parts.append(f"无有效 ID {noid_cnt} 部")
                if quar_cnt > 0:
                    parts.append(f"失败隔离 {quar_cnt} 部")
                extra = f"（{'，'.join(parts)}）" if parts else ""
                msg = f"Emby 媒体库无新增待入队作品{extra}"
            return {
                "ok": True,
                "run_id": run_id,
                "scan_run_id": eff_scan_run_id,
                "decision_id": gate_dec_id,
                "gate": gate_status_val,
                "allowed_batch": gate_allowed_val,
                "scope_status": scope_status,
                "scan_status": scan_status_val,
                "release_status": release_status_val,
                "next_reeval_at": next_reeval_iso,
                "job_id": None,
                "enqueued": 0,
                "staged_remaining_count": staged_remaining_count,
                "paused": paused,
                "hold_reason": effective_hold_reason,
                "auto_hold_reasons": hold_list if mode == "delta" else [],
                "batch_release_limit": eff_limit_applied,
                "mode": mode,
                "message": msg,
                "scan": public_summary,
            }

        rem_msg = f"（待发清单剩余 {staged_remaining_count} 部）" if staged_remaining_count > 0 else ""
        return {
            "ok": True,
            "run_id": run_id,
            "scan_run_id": eff_scan_run_id,
            "decision_id": gate_dec_id,
            "gate": gate_status_val,
            "allowed_batch": gate_allowed_val,
            "scope_status": scope_status,
            "scan_status": scan_status_val,
            "release_status": release_status_val,
            "next_reeval_at": next_reeval_iso,
            "job_id": created_res["job_id"],
            "enqueued": created_res["enqueued"],
            "staged_remaining_count": staged_remaining_count,
            "paused": paused,
            "batch_release_limit": eff_limit_applied,
            "mode": mode,
            "message": f"已从 Emby 创建同步任务 #{created_res['job_id']}，本次放行投递 {created_res['enqueued']} 部作品至后台队列{rem_msg}",
            "scan": public_summary,
        }


async def reevaluate_emby_staged_candidates(
    session: AsyncSession,
    *,
    gate_decision: dict[str, Any] | None = None,
    gate_reevaluator: Callable[[AsyncSession], Awaitable[dict[str, Any]]] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """
    v1.2.14 P2-2：独立于 Emby 扫库周期的待发清单小批续放评估：
    - 默认 staged_reeval_mode == 'suggest_only'：仅产出影子复评建议与回执，绝不实际放行入队；
    - 最近一次扫描缺失、未完成、已过期或媒体库选择范围变化时，标记 needs_rescan_first=True，不基于旧清单直接放行；
    - 仅当显式配置 staged_reeval_mode == 'authorized_pilot' 且门槛为 pilot_ready、未处于前一批观察期时，才复用 release_staged_only 限量放行。
    """
    ref_now = now or utcnow()
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    emby_cfg = (runtime_cfg.get("emby") if isinstance(runtime_cfg, dict) else None) or {}
    paused = bool(emby_cfg.get("pause_new_batches", False))
    reeval_mode = str(emby_cfg.get("staged_reeval_mode") or "suggest_only").strip().lower()
    if reeval_mode not in ("off", "suggest_only", "authorized_pilot"):
        reeval_mode = "suggest_only"
    reeval_interval_min = max(5, min(360, int(emby_cfg.get("staged_reeval_interval_minutes", 30) or 30)))
    approved_cap = max(
        1, min(100, int(emby_cfg.get("approved_pilot_stage_cap", DEFAULT_EMBY_PILOT_MAX_BATCH) or DEFAULT_EMBY_PILOT_MAX_BATCH))
    )
    next_reeval_iso = (ref_now + timedelta(minutes=reeval_interval_min)).isoformat()

    staged_cnt = int(
        await session.scalar(select(func.count(EmbyStagedCandidate.id)).where(EmbyStagedCandidate.status == "staged"))
        or 0
    )
    if reeval_mode == "off" or staged_cnt <= 0:
        res = {
            "ok": True,
            "mode": reeval_mode,
            "release_status": "disabled" if reeval_mode == "off" else "no_staged_candidates",
            "enqueued": 0,
            "staged_remaining_count": staged_cnt,
            "needs_rescan_first": False,
            "next_reeval_at": next_reeval_iso,
        }
        await set_setting_value(session, "emby_staged_reeval_state", {**res, "evaluated_at": ref_now.isoformat()})
        await session.commit()
        return res

    latest_run = await session.scalar(
        select(EmbyScanRun).where(EmbyScanRun.scan_only.is_(False)).order_by(EmbyScanRun.id.desc()).limit(1)
    )
    selected_lids = sorted(str(x) for x in (emby_cfg.get("selected_library_ids") or []) if str(x).strip())
    scanned_lids = sorted(str(x) for x in ((latest_run.scanned_library_ids if latest_run else None) or []) if str(x).strip())
    scan_max_age_hours = max(12, int(emby_cfg.get("auto_sync_interval_hours", 12) or 12) * 2)
    needs_rescan_reason = ""
    if latest_run is None:
        needs_rescan_reason = "missing_previous_scan_run"
    elif not bool(latest_run.scan_complete):
        needs_rescan_reason = "last_scan_incomplete"
    elif selected_lids and selected_lids != scanned_lids:
        needs_rescan_reason = "library_scope_changed"
    elif latest_run.finished_at is not None:
        fin_dt = (
            latest_run.finished_at.replace(tzinfo=timezone.utc)
            if latest_run.finished_at.tzinfo is None
            else latest_run.finished_at.astimezone(timezone.utc)
        )
        if (ref_now - fin_dt) > timedelta(hours=scan_max_age_hours):
            needs_rescan_reason = "scan_result_expired"

    eff_gate = dict(gate_decision) if isinstance(gate_decision, dict) else await _evaluate_live_emby_gate(session, max_pilot_batch=approved_cap)
    # v1.2.15 P0-D：建议模式与自动执行路径共用同一资格与额度计算（纳入 24h 余额、前批观察期与配置上限）
    allowance = await compute_emby_effective_release_allowance(
        session,
        emby_cfg=emby_cfg,
        gate_decision=eff_gate,
        eligible_count=staged_cnt,
        gate_enforced=True,
        triggered_by="scheduler",
        now_dt=ref_now,
    )
    recommended = 0 if needs_rescan_reason else int(allowance["allowed_count"])
    gate_reasons = list(allowance["hold_reasons"])
    gate_ok = recommended > 0

    if needs_rescan_reason or reeval_mode == "suggest_only" or paused or not gate_ok:
        rel_status = (
            "needs_rescan_first"
            if needs_rescan_reason
            else ("paused" if paused else ("suggest_only_ready" if gate_ok else "suggest_only_hold"))
        )
        receipt = {
            "ok": True,
            "mode": reeval_mode,
            "evaluated_at": ref_now.isoformat(),
            "next_reeval_at": next_reeval_iso,
            "decision_id": eff_gate.get("decision_id"),
            "gate": eff_gate.get("gate"),
            "gate_reasons": gate_reasons,
            "paused": paused,
            "needs_rescan_first": bool(needs_rescan_reason),
            "needs_rescan_reason": needs_rescan_reason,
            "recommended_batch": recommended,
            "approved_pilot_stage_cap": int(allowance["approved_stage_cap"]),
            "daily_release_cap": int(allowance["daily_release_cap"]),
            "released_24h": int(allowance["released_24h"]),
            "remaining_24h": int(allowance["remaining_24h"]),
            "observe_remaining_minutes": int(allowance["observe_remaining_minutes"]),
            "enqueued": 0,
            "staged_remaining_count": staged_cnt,
            "release_status": rel_status,
        }
        await set_setting_value(session, "emby_staged_reeval_state", receipt)
        await session.commit()
        return receipt

    sync_res = await sync_from_emby_server(
        session,
        mode="delta",
        triggered_by="scheduler",
        release_staged_only=True,
        gate_decision=eff_gate,
        gate_reevaluator=gate_reevaluator,
        enforce_gate=True,
    )
    receipt = {
        "ok": bool(sync_res.get("ok")),
        "mode": reeval_mode,
        "evaluated_at": ref_now.isoformat(),
        "next_reeval_at": sync_res.get("next_reeval_at") or next_reeval_iso,
        "decision_id": sync_res.get("decision_id"),
        "gate": sync_res.get("gate"),
        "paused": bool(sync_res.get("paused")),
        "needs_rescan_first": False,
        "needs_rescan_reason": "",
        "recommended_batch": recommended,
        "approved_pilot_stage_cap": approved_cap,
        "job_id": sync_res.get("job_id"),
        "enqueued": int(sync_res.get("enqueued") or 0),
        "staged_remaining_count": int(sync_res.get("staged_remaining_count") or 0),
        "release_status": sync_res.get("release_status") or ("released" if sync_res.get("enqueued") else "held"),
        "hold_reason": sync_res.get("hold_reason") or "",
    }
    await set_setting_value(session, "emby_staged_reeval_state", receipt)
    await session.commit()
    return receipt

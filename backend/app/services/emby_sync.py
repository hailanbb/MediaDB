from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import re
import time
from typing import Any
import uuid
import weakref

import httpx
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.log_archiver import redact_sensitive_text
from app.core.queue import TaskPriority, task_queue
from app.db.init_db import build_default_runtime_config, build_default_sources_config, get_setting_value, set_setting_value
from app.db.models import IngestJob, IngestJobItem, Work, utcnow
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
        seen_emby_ids: set[str] = set()
        collected: list[dict[str, Any]] = []

        scopes: list[str | None] = list(parent_ids) if parent_ids else [None]
        async with httpx.AsyncClient(timeout=self.timeout, follow_redirects=True) as client:
            for pid in scopes:
                start_index = 0
                while True:
                    params: dict[str, Any] = {
                        "Recursive": "true",
                        "IncludeItemTypes": "Movie,Series",
                        "Fields": "ProviderIds,Path,ProductionYear,OriginalTitle",
                        "EnableImages": "false",
                        "EnableUserData": "false",
                        "StartIndex": start_index,
                        "Limit": page_size,
                    }
                    if pid:
                        params["ParentId"] = pid

                    page_data = await self._get_json(client, "/Items", params=params)
                    items = (page_data.get("Items") or []) if isinstance(page_data, dict) else []
                    total_record = int(page_data.get("TotalRecordCount") or 0) if isinstance(page_data, dict) else 0

                    for it in items:
                        if not isinstance(it, dict):
                            continue
                        eid = str(it.get("Id") or "")
                        if eid and eid in seen_emby_ids:
                            continue
                        if eid:
                            seen_emby_ids.add(eid)
                        collected.append(it)

                    start_index += len(items)
                    if not items or len(items) < page_size or (total_record and start_index >= total_record):
                        break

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

    for it in raw_items:
        raw_type = str(it.get("Type") or "").strip().lower()
        if raw_type not in ("movie", "series"):
            continue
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
            key = (media_type, tmdb_id)
            if key not in resolved_map:
                resolved_map[key] = {
                    "media_type": media_type,
                    "tmdb_id": tmdb_id,
                    "title": title,
                    "year": year,
                }
            continue

        imdb_val = (p_ids.get("imdb") or "").lower()
        if not imdb_val.startswith("tt") and path_str:
            m_imdb = PATH_IMDB_RE.search(path_str)
            if m_imdb:
                imdb_val = m_imdb.group(1).lower()

        if imdb_val.startswith("tt"):
            imdb_candidates.append((media_type, imdb_val, {"title": title, "year": year, "path": path_str, "imdb_id": imdb_val}))
        else:
            skipped_no_id.append({"media_type": media_type, "title": title, "year": year})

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

        # 按 (media_type, imdb_id) 去重待办
        dedup_imdb: dict[str, tuple[str, str, dict[str, Any]]] = {}
        for pref_mt, imdb_code, meta in imdb_candidates:
            cache_k = f"{pref_mt}:{imdb_code}"
            if cache_k not in dedup_imdb:
                dedup_imdb[cache_k] = (pref_mt, imdb_code, meta)

        uncached: list[tuple[str, str, dict[str, Any]]] = []
        for cache_k, (pref_mt, imdb_code, meta) in dedup_imdb.items():
            cached_entry = imdb_cache.get(cache_k)
            if isinstance(cached_entry, dict):
                if cached_entry.get("tmdb_id"):
                    via_imdb_cache += 1
                    f_mt = str(cached_entry.get("media_type") or pref_mt)
                    f_tid = int(cached_entry["tmdb_id"])
                    resolved_map.setdefault(
                        (f_mt, f_tid),
                        {"media_type": f_mt, "tmdb_id": f_tid, "title": meta["title"], "year": meta["year"]},
                    )
                    continue
                if cached_entry.get("not_found"):
                    exp_dt = _parse_iso_utc(cached_entry.get("expires_at"))
                    if exp_dt is None:
                        chk_dt = _parse_iso_utc(cached_entry.get("checked_at") or cached_entry.get("ts"))
                        if chk_dt is not None:
                            exp_dt = chk_dt + timedelta(days=IMDB_NOT_FOUND_TTL_DAYS)
                    if exp_dt is not None and exp_dt > now_dt:
                        skipped_no_id.append({"media_type": pref_mt, "title": meta["title"], "year": meta["year"], "imdb_id": imdb_code, "reason": "imdb_not_found_cached"})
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
                    continue

                found, _, _, _ = res
                state_dirty = True
                retry_map.pop(cache_k, None)
                if found:
                    f_mt, f_tid = found
                    via_imdb_lookup += 1
                    imdb_cache[cache_k] = {"media_type": f_mt, "tmdb_id": int(f_tid), "ts": now_iso, "checked_at": now_iso}
                    resolved_map.setdefault(
                        (f_mt, int(f_tid)),
                        {"media_type": f_mt, "tmdb_id": int(f_tid), "title": meta["title"], "year": meta["year"]},
                    )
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

            for mt, ic, meta in remaining_after:
                skipped_no_id.append({"media_type": mt, "title": meta.get("title"), "year": meta.get("year"), "imdb_id": ic, "reason": "imdb_deferred_next_batch"})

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

    new_movie_count = sum(1 for x in new_items if x["media_type"] == "movie")
    new_tv_count = sum(1 for x in new_items if x["media_type"] == "tv")
    total_movie_count = sum(1 for x in all_valid_items if x["media_type"] == "movie")
    total_tv_count = sum(1 for x in all_valid_items if x["media_type"] == "tv")
    duration_ms = int((time.perf_counter() - t0) * 1000)

    return {
        "scope_status": scope_status,
        "missing_library_ids": missing_library_ids,
        "emby_raw_items": len(raw_items),
        "scanned_library_ids": effective_parent_ids,
        "empty_scope_reason": empty_scope_reason,
        "libraries": all_libs,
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
        "_new_items": new_items,
        "_all_items": all_valid_items,
    }


async def sync_from_emby_server(
    session: AsyncSession,
    *,
    mode: str = "delta",
    library_ids_override: list[str] | None = None,
    job_name: str = "",
    triggered_by: str = "manual",
) -> dict[str, Any]:
    """
    执行从 Emby 服务器拉取导入任务（并发互斥 + 先落任务再写回执同事务原子提交，修复 E07 / E08）：
    - mode="delta"（默认推荐）：仅将本地未收录、不在途且未在失败隔离期的新增作品投递至 bulk 队列；
    - mode="all"：对 Emby 全部有效作品投递重刷队列；
    - 范围异常（empty_scope / invalid_scope）明确阻断返回，绝不扩大扫描也不推进成功水位；
    - 入队持久化失败时事务回滚，绝不提前推进 last_sync_at。
    """
    from app.services.ingest_jobs import create_ingest_job_in_tx, wake_local_worker_if_running

    run_id = f"emby_{uuid.uuid4().hex[:10]}"
    started_iso = utcnow().isoformat()
    t0 = time.perf_counter()

    async with _get_emby_sync_lock():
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
                        "last_error": err_msg,
                    }
                )
                await set_setting_value(session, "emby_auto_sync_state", prev_st)
                await session.commit()
            return {
                "ok": False,
                "run_id": run_id,
                "scope_status": scope_status,
                "job_id": None,
                "enqueued": 0,
                "mode": mode,
                "message": err_msg,
                "scan": public_summary,
            }

        raw_candidates: list[dict[str, Any]] = scan["_all_items"] if mode == "all" else scan["_new_items"]

        # 临界区原子提交：PG 事务级互斥锁 + 事务内复查在库/在途/隔离 + 创建任务 + 写入回执，单次 commit 保证一致（E08）
        try:
            if not get_settings().is_sqlite:
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtext(:lk))"),
                    {"lk": "mediadb:emby_sync:commit"},
                )

            if mode == "delta" and raw_candidates:
                cand_keys = [(x["media_type"], int(x["tmdb_id"])) for x in raw_candidates]
                latest_existing = await _query_existing_pairs_batched(session, cand_keys)
                latest_queued = await _query_active_queued_pairs_batched(session, cand_keys)
                latest_quarantined = await _query_quarantined_failed_pairs_batched(session, cand_keys)
                target_items = [
                    x
                    for x in raw_candidates
                    if (x["media_type"], int(x["tmdb_id"])) not in latest_existing
                    and (x["media_type"], int(x["tmdb_id"])) not in latest_queued
                    and (x["media_type"], int(x["tmdb_id"])) not in latest_quarantined
                ]
            else:
                target_items = list(raw_candidates)

            created_res: dict[str, Any] | None = None
            wake_targets: list[Any] = []
            if target_items:
                src_fmt = "emby_auto" if triggered_by == "scheduler" else "emby_api"
                default_title = (
                    f"Emby 定时差量同步 ({len(target_items)} 部)"
                    if triggered_by == "scheduler"
                    else f"Emby {'全量重刷' if mode == 'all' else '存量差量同步'} ({len(target_items)} 部)"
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

            now_iso = utcnow().isoformat()
            duration_ms = int((time.perf_counter() - t0) * 1000)
            receipt = {
                "last_run_id": run_id,
                "last_sync_at": now_iso,
                "last_started_at": started_iso,
                "last_status": "ok",
                "last_error": "",
                "triggered_by": triggered_by,
                "mode": mode,
                "scope_status": scope_status,
                "scanned_library_ids": scan.get("scanned_library_ids") or [],
                "job_id": created_res["job_id"] if created_res else None,
                "enqueued": int(created_res["enqueued"]) if created_res else 0,
                "resolved_unique_total": int(scan.get("resolved_unique_total") or 0),
                "already_in_db_count": int(scan.get("already_in_db_count") or 0),
                "already_queued_count": int(scan.get("already_queued_count") or 0),
                "quarantined_failed_count": int(scan.get("quarantined_failed_count") or 0),
                "skipped_no_id_count": int(scan.get("skipped_no_id_count") or 0),
                "duration_ms": duration_ms,
            }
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
            queued_cnt = int(scan.get("already_queued_count") or 0)
            quar_cnt = int(scan.get("quarantined_failed_count") or 0)
            parts: list[str] = []
            if queued_cnt > 0:
                parts.append(f"另有 {queued_cnt} 部正在后台队列处理中")
            if quar_cnt > 0:
                parts.append(f"{quar_cnt} 部历史失败项处于隔离期")
            extra = f"（{'，'.join(parts)}）" if parts else ""
            msg = f"Emby 媒体库无新增待入队作品{extra}"
            return {
                "ok": True,
                "run_id": run_id,
                "scope_status": scope_status,
                "job_id": None,
                "enqueued": 0,
                "mode": mode,
                "message": msg,
                "scan": public_summary,
            }

        return {
            "ok": True,
            "run_id": run_id,
            "scope_status": scope_status,
            "job_id": created_res["job_id"],
            "enqueued": created_res["enqueued"],
            "mode": mode,
            "message": f"已从 Emby 创建同步任务 #{created_res['job_id']}，共投递 {created_res['enqueued']} 部作品至后台队列",
            "scan": public_summary,
        }

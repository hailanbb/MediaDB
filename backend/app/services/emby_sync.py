from __future__ import annotations

import asyncio
import re
from typing import Any

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.queue import TaskPriority, task_queue
from app.db.init_db import build_default_runtime_config, build_default_sources_config, get_setting_value, set_setting_value
from app.db.models import IngestJob, IngestJobItem, Work, utcnow
from app.sources.base import is_source_enabled
from app.sources.tmdb import TMDBClient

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


async def scan_emby_inventory_delta(
    session: AsyncSession,
    *,
    emby_cfg: dict[str, Any] | None = None,
    library_ids_override: list[str] | None = None,
) -> dict[str, Any]:
    """
    扫描 Emby 存量并与本地 MediaDB 做分批索引差量比对：
    1. 未勾选库时仅自动选推荐影视库，无推荐库时明确返回空范围（绝不擅自扩大到全部非影视库）；
    2. 三级 tmdb_id 提纯：ProviderIds.Tmdb → 物理路径 [tmdbid=...] → IMDb 换算（带持久化缓存与分页续跑游标）；
    3. 按批次查询本地已收录作品，不拉取全表主键。
    """
    runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    sources_cfg = await get_setting_value(session, "sources_config") or build_default_sources_config()
    cfg = emby_cfg if emby_cfg is not None else (runtime_cfg.get("emby") or {})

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

    empty_scope_reason = ""
    if selected_ids:
        effective_parent_ids = selected_ids
    elif all_libs:
        recommended_ids = [lib["id"] for lib in all_libs if lib.get("recommended")]
        if not recommended_ids:
            # 自动筛选无推荐影视库时明确返回空范围，避免误扫音乐/照片/家庭录像库
            effective_parent_ids = []
            empty_scope_reason = "未发现推荐的影视媒体库（均为音乐/照片等非影视库），已返回空范围，请手动勾选指定库"
        else:
            effective_parent_ids = recommended_ids
    else:
        effective_parent_ids = []

    raw_items = (
        []
        if empty_scope_reason
        else await client.fetch_top_level_items(parent_ids=effective_parent_ids or None)
    )

    resolved_map: dict[tuple[str, int], dict[str, Any]] = {}
    imdb_candidates: list[tuple[str, str, dict[str, Any]]] = []
    skipped_no_id: list[dict[str, Any]] = []

    via_provider_tmdb = 0
    via_path_regex = 0
    via_imdb_lookup = 0
    via_imdb_cache = 0
    imdb_errors: list[dict[str, Any]] = []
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
            skipped_no_id.append({"media_type": media_type, "title": title, "year": year, "path": path_str})

    # IMDb 1:1 换算：优先复用持久化缓存，剩余未缓存项按游标轮转分批处理（杜绝 >250 条后续项长期饿死）
    resolve_imdb = bool(cfg.get("resolve_imdb_fallback", True))
    tmdb_ready = is_source_enabled(sources_cfg, "tmdb") and bool(((sources_cfg.get("sources") or {}).get("tmdb") or {}).get("api_key"))
    imdb_batch_limit = max(1, min(1000, int(cfg.get("imdb_batch_limit") or 250)))

    if imdb_candidates and resolve_imdb and tmdb_ready:
        state_key = "emby_imdb_state"
        imdb_state = dict(await get_setting_value(session, state_key) or {})
        imdb_cache: dict[str, dict[str, Any]] = dict(imdb_state.get("cache") or {})
        cursor_offset = max(0, int(imdb_state.get("cursor_offset") or 0))
        state_dirty = False

        uncached: list[tuple[str, str, dict[str, Any]]] = []
        for pref_mt, imdb_code, meta in imdb_candidates:
            cache_k = f"{pref_mt}:{imdb_code}"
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
                else:
                    skipped_no_id.append({"media_type": pref_mt, **meta, "reason": "imdb_not_found_cached"})
            else:
                uncached.append((pref_mt, imdb_code, meta))

        if uncached:
            if cursor_offset >= len(uncached):
                cursor_offset = 0
            batch = uncached[cursor_offset : cursor_offset + imdb_batch_limit]
            remaining_after = uncached[:cursor_offset] + uncached[cursor_offset + imdb_batch_limit :]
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
            now_iso = utcnow().isoformat()
            failed_in_batch = 0
            for (pref_mt, imdb_code, meta), res in zip(batch, lookup_results):
                cache_k = f"{pref_mt}:{imdb_code}"
                if isinstance(res, Exception):
                    failed_in_batch += 1
                    err_entry = {"media_type": pref_mt, "imdb_id": imdb_code, "title": meta.get("title"), "error": str(res)[:160]}
                    imdb_errors.append(err_entry)
                    skipped_no_id.append({"media_type": pref_mt, **meta, "reason": f"imdb_lookup_error: {str(res)[:120]}"})
                    continue
                found, _, _, _ = res
                state_dirty = True
                if found:
                    f_mt, f_tid = found
                    via_imdb_lookup += 1
                    imdb_cache[cache_k] = {"media_type": f_mt, "tmdb_id": int(f_tid), "ts": now_iso}
                    resolved_map.setdefault(
                        (f_mt, int(f_tid)),
                        {"media_type": f_mt, "tmdb_id": int(f_tid), "title": meta["title"], "year": meta["year"]},
                    )
                else:
                    imdb_cache[cache_k] = {"not_found": True, "ts": now_iso}
                    skipped_no_id.append({"media_type": pref_mt, **meta, "reason": "imdb_not_found"})

            for mt, _, meta in remaining_after:
                skipped_no_id.append({"media_type": mt, **meta, "reason": "imdb_deferred_next_batch"})

            # 更新游标：若本批无错误且已处理完或全部落入缓存，下轮自动推进到剩余项
            next_cursor = 0 if not remaining_after else (cursor_offset + failed_in_batch)
            if next_cursor >= max(1, len(remaining_after)):
                next_cursor = 0
            if len(imdb_cache) > 20_000:
                # 简单按插入顺序裁剪最老缓存，防止无限膨胀
                for old_k in list(imdb_cache.keys())[: len(imdb_cache) - 18_000]:
                    imdb_cache.pop(old_k, None)
            if state_dirty or next_cursor != int(imdb_state.get("cursor_offset") or 0) or imdb_errors:
                await set_setting_value(
                    session,
                    state_key,
                    {
                        "cache": imdb_cache,
                        "cursor_offset": next_cursor,
                        "recent_errors": imdb_errors[:50],
                        "updated_at": now_iso,
                    },
                )
                await session.commit()
    else:
        for mt, _, meta in imdb_candidates:
            skipped_no_id.append({"media_type": mt, **meta})

    # 按页/分批索引比对本地已收录作品与已在途排队作品（避免上一批未跑完时重复投递数万条相同任务）
    all_keys = list(resolved_map.keys())
    existing_pairs = await _query_existing_pairs_batched(session, all_keys)
    queued_pairs = await _query_active_queued_pairs_batched(session, all_keys)

    all_valid_items = list(resolved_map.values())
    new_items: list[dict[str, Any]] = []
    already_in_db_count = 0
    already_queued_count = 0
    for item in all_valid_items:
        pair = (item["media_type"], item["tmdb_id"])
        if pair in existing_pairs:
            already_in_db_count += 1
        elif pair in queued_pairs:
            already_queued_count += 1
        else:
            new_items.append(item)

    new_movie_count = sum(1 for x in new_items if x["media_type"] == "movie")
    new_tv_count = sum(1 for x in new_items if x["media_type"] == "tv")
    total_movie_count = sum(1 for x in all_valid_items if x["media_type"] == "movie")
    total_tv_count = sum(1 for x in all_valid_items if x["media_type"] == "tv")

    return {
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
        },
        "imdb_errors": imdb_errors[:30],
        "already_in_db_count": already_in_db_count,
        "already_queued_count": already_queued_count,
        "new_count": len(new_items),
        "new_movie_count": new_movie_count,
        "new_tv_count": new_tv_count,
        "skipped_no_id_count": len(skipped_no_id),
        "new_samples": new_items[:30],
        "skipped_samples": skipped_no_id[:15],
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
    执行从 Emby 服务器拉取导入任务：
    - mode="delta"（默认推荐）：仅将本地尚未收录的新增作品投递至 bulk 队列；
    - mode="all"：对 Emby 全部有效作品投递重刷队列；
    - 若无新增作品（如定时巡检无新入库），直接返回 0 入队，不生成空任务记录。
    """
    scan = await scan_emby_inventory_delta(session, library_ids_override=library_ids_override)
    target_items: list[dict[str, Any]] = scan["_all_items"] if mode == "all" else scan["_new_items"]

    public_summary = {k: v for k, v in scan.items() if not k.startswith("_")}
    now_iso = utcnow().isoformat()
    if triggered_by == "scheduler":
        await set_setting_value(
            session,
            "emby_auto_sync_state",
            {"last_sync_at": now_iso, "enqueued": len(target_items)},
        )
        await session.commit()

    if not target_items:
        queued_cnt = int(scan.get("already_queued_count") or 0)
        msg = (
            f"Emby 媒体库无新增待入队作品（另有 {queued_cnt} 部正在后台队列处理中）"
            if queued_cnt > 0
            else "Emby 媒体库与本地资料库已完全同步，本次无新增作品需入队"
        )
        return {
            "ok": True,
            "job_id": None,
            "enqueued": 0,
            "mode": mode,
            "message": msg,
            "scan": public_summary,
        }

    src_fmt = "emby_auto" if triggered_by == "scheduler" else "emby_api"
    default_title = (
        f"Emby 定时差量同步 ({len(target_items)} 部)"
        if triggered_by == "scheduler"
        else f"Emby {'全量重刷' if mode == 'all' else '存量差量同步'} ({len(target_items)} 部)"
    )

    from app.services.ingest_jobs import create_and_enqueue_ingest_job

    res = await create_and_enqueue_ingest_job(
        session,
        job_name=job_name.strip() or default_title,
        source_format=src_fmt,
        items=[(x["media_type"], int(x["tmdb_id"])) for x in target_items],
        priority="bulk",
        submitted_count=len(target_items),
    )

    return {
        "ok": True,
        "job_id": res["job_id"],
        "enqueued": res["enqueued"],
        "mode": mode,
        "message": f"已从 Emby 创建同步任务 #{res['job_id']}，共投递 {res['enqueued']} 部作品至后台队列",
        "scan": public_summary,
    }

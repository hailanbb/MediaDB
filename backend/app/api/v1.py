from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import BaseModel, Field, TypeAdapter, field_validator
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_runtime_context, require_api_key
from app.core.cache import cache
from app.core.queue import TaskPriority, task_queue
from app.core.text_utils import to_cst_datetime
from app.core.usage_buffer import usage_buffer
from app.db.models import ApiKey, ChangeStreamCursor, Episode, ExternalLink, IngestJob, Season, Work, WorkChangeLog, utcnow
from app.db.session import get_db
from app.services.bulk_parser import validate_positive_tmdb_id
from app.services.ingest import fast_fetch_tmdb_skeleton
from app.services.ingest_jobs import create_and_enqueue_ingest_job, serialize_ingest_job
from app.services.search import search_works_local
from app.services.serializer import serialize_season, serialize_work_full, serialize_works_batch

router = APIRouter(prefix="/api/v1", tags=["Public MediaDB API v1"])


def _validate_positive_id_list(values: list[int]) -> list[int]:
    out: list[int] = []
    for v in values:
        tid = validate_positive_tmdb_id(v)
        if tid is None:
            raise ValueError(f"tmdb_ids 仅允许正整数，非法值: {v!r}")
        out.append(tid)
    return out


class BatchSummaryRequest(BaseModel):
    media_type: str = Field(default="tv", pattern="^(tv|movie)$")
    tmdb_ids: list[Annotated[int, Field(ge=1)]] = Field(..., min_length=1, max_length=500)
    compact: bool = Field(default=False, description="为 true 时仅返回播期与集数核心裁决列，进一步缩小响应体")

    @field_validator("tmdb_ids")
    @classmethod
    def _check_positive_ids(cls, v: list[int]) -> list[int]:
        return _validate_positive_id_list(v)


class BatchIngestRequest(BaseModel):
    media_type: str = Field(default="tv", pattern="^(tv|movie)$")
    tmdb_ids: list[Annotated[int, Field(ge=1)]] = Field(..., min_length=1, max_length=2000)
    priority: str = Field(default="high", pattern="^(fast|high|bulk)$")

    @field_validator("tmdb_ids")
    @classmethod
    def _check_positive_ids(cls, v: list[int]) -> list[int]:
        return _validate_positive_id_list(v)


@router.get("/works/{media_type}/{tmdb_id}")
async def get_work_detail(
    media_type: str,
    tmdb_id: int,
    include: str = Query(default="seasons,cast", description="逗号分隔：seasons,episodes,cast,episode_groups"),
    regular_only: bool = Query(default=False),
    auto_fetch: bool = Query(default=True, description="本地未收录时是否触发快慢双路径实时建档"),
    _key: ApiKey = Depends(require_api_key),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    if media_type not in ("tv", "movie"):
        raise HTTPException(status_code=400, detail="media_type 仅支持 tv 或 movie")

    include_set = {x.strip().lower() for x in include.split(",") if x.strip()}
    cache_key = f"work:{media_type}:{tmdb_id}:{sorted(include_set)}:{regular_only}"
    cached = await cache.get(cache_key)
    if cached is not None:
        return cached

    work = await session.scalar(select(Work).where(Work.media_type == media_type, Work.tmdb_id == tmdb_id))
    if work is None:
        if not auto_fetch:
            raise HTTPException(status_code=404, detail=f"作品 {media_type}:{tmdb_id} 尚未入库")
        try:
            work = await fast_fetch_tmdb_skeleton(session, media_type, tmdb_id, enqueue_enrich=True)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"实时拉取 TMDB 建档失败: {exc}") from exc

    usage_buffer.record_work_access(int(work.id))

    public_base, _ = await get_runtime_context(session)
    data = await serialize_work_full(
        session,
        work,
        public_base,
        include_seasons="seasons" in include_set or "episodes" in include_set,
        include_episodes="episodes" in include_set,
        include_cast="cast" in include_set,
        include_episode_groups="episode_groups" in include_set,
        regular_only=regular_only,
    )
    await cache.set(cache_key, data, ttl_seconds=60 if work.sync_status == "ready" else 5)
    return data


@router.get("/works/tv/{tmdb_id}/seasons/{season_number}")
async def get_season_detail(
    tmdb_id: int,
    season_number: int,
    regular_only: bool = Query(default=False, description="为 true 时自动剔除预告片/花絮，仅返回正片分集"),
    auto_fetch: bool = Query(default=True),
    _key: ApiKey = Depends(require_api_key),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    work = await session.scalar(select(Work).where(Work.media_type == "tv", Work.tmdb_id == tmdb_id))
    if work is None and auto_fetch:
        try:
            work = await fast_fetch_tmdb_skeleton(session, "tv", tmdb_id, enqueue_enrich=True)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"实时拉取 TMDB 失败: {exc}") from exc
    if work is None:
        raise HTTPException(status_code=404, detail=f"作品 tv:{tmdb_id} 不存在")

    season = await session.scalar(
        select(Season).where(Season.work_id == work.id, Season.season_number == season_number)
    )
    if season is None:
        raise HTTPException(status_code=404, detail=f"作品 tv:{tmdb_id} 不存在第 {season_number} 季")

    ep_stmt = (
        select(Episode)
        .where(Episode.work_id == work.id, Episode.season_number == season_number)
        .order_by(Episode.episode_number.asc())
    )
    if regular_only:
        ep_stmt = ep_stmt.where(Episode.is_regular.is_(True))
    episodes = list((await session.scalars(ep_stmt)).all())
    links = list((await session.scalars(select(ExternalLink).where(ExternalLink.work_id == work.id))).all())

    payload = serialize_season(season, links, episodes=episodes)
    payload["tmdb_id"] = tmdb_id
    payload["work_title"] = work.title
    payload["work_status"] = work.work_status
    payload["sync_status"] = work.sync_status
    payload["data_version"] = work.data_version
    return payload


_BATCH_JSON = TypeAdapter(dict[str, Any])


@router.post("/works/batch-summary", response_model=dict[str, Any])
async def batch_works_summary(
    body: BatchSummaryRequest,
    _key: ApiKey = Depends(require_api_key),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """MediaFlow 千剧高频巡检接口：纯列投影查询 works + seasons 物化列，免 ORM 实例构造且免 JOIN 分集表"""
    unique_ids = list(dict.fromkeys(body.tmdb_ids))
    # Core 投影跳过 ORM 行组装。精简响应不读取简介、分类和发行日期等无关列。
    w = Work.__table__.c
    work_cols = (w.id, w.tmdb_id, w.media_type, w.title, w.work_status, w.seasons_present,
                 w.sync_status, w.needs_recheck, w.data_version)
    if not body.compact:
        work_cols += (
            w.category_group, w.sub_category, w.original_title, w.en_title, w.first_air_date, w.release_year,
            w.end_date, w.origin_country, w.genres, w.episode_run_time, w.adjudication_summary,
            w.theatrical_date, w.digital_date, w.physical_date,
        )
    work_rows = (
        await session.execute(
            select(*work_cols).where(w.media_type == body.media_type, w.tmdb_id.in_(unique_ids))
        )
    ).all()

    work_by_tmdb = {int(r[1]): r for r in work_rows}
    work_ids = [int(r[0]) for r in work_rows]

    seasons_by_work: dict[int, list[dict[str, Any]]] = {}
    if work_ids:
        season = Season.__table__.c
        season_cols = (
            season.work_id,
            season.season_number,
            season.season_air_date,
            season.total_episodes,
            season.season_broadcast_status,
            season.continuing_announcement,
            season.adjudication_source,
            season.regular_episode_count,
            season.aired_regular_count,
            season.last_episode_air_date,
            season.next_episode_air_date,
        )
        s_rows = (
            await session.execute(
                select(*season_cols)
                .where(season.work_id.in_(work_ids))
                .order_by(season.work_id.asc(), season.season_number.asc())
            )
        ).all()
        for sr in s_rows:
            next_air = to_cst_datetime(sr[10])
            seasons_by_work.setdefault(int(sr[0]), []).append(
                {
                    "season_number": sr[1],
                    "season_air_date": sr[2].isoformat() if sr[2] else None,
                    "total_episodes": sr[3],
                    "season_broadcast_status": sr[4],
                    "continuing_announcement": bool(sr[5]),
                    "adjudication_source": sr[6],
                    "regular_episode_count": sr[7],
                    "aired_regular_count": sr[8],
                    "last_episode_air_date": sr[9].isoformat() if sr[9] else None,
                    "next_episode_air_date": next_air.isoformat() if next_air else None,
                }
            )

    found: dict[str, Any] = {}
    missing: list[int] = []
    for tid in unique_ids:
        row = work_by_tmdb.get(tid)
        if row is None:
            missing.append(tid)
            continue
        wid, tmdb_id, media, title, status, present, sync, recheck, version = row[:9]
        item = {
            "tmdb_id": tmdb_id, "media_type": media, "title": title, "work_status": status,
            "seasons_present": present or [], "sync_status": sync, "needs_recheck": bool(recheck),
            "data_version": version, "seasons": seasons_by_work.get(wid, []),
        }
        if not body.compact:
            (category, sub, original, english, first, year, end, countries, genres, runtime,
             adjudication, theatrical, digital, physical) = row[9:]
            item.update(
                category_group=category, sub_category=sub, original_title=original, en_title=english,
                first_air_date=first, release_year=year, end_date=end, origin_country=countries or [],
                genres=genres or [], episode_run_time=runtime, adjudication_summary=adjudication,
                theatrical_date=theatrical, digital_date=digital, physical_date=physical,
            )
        found[str(tid)] = item

    # date 由 Pydantic 一次输出 ISO 字符串，避免框架再次递归遍历数千个字典。
    payload = {"found_count": len(found), "missing_tmdb_ids": missing, "items": found}
    return Response(_BATCH_JSON.dump_json(payload), media_type="application/json")


@router.get("/changes")
async def get_incremental_changes(
    since_seq: int = Query(default=0, ge=0),
    limit: int = Query(default=200, ge=1, le=1000),
    _key: ApiKey = Depends(require_api_key),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """严格递增游标增量变更流（含删除事件、最早可用游标与游标过期检测，下游定时拉取无需 Webhook）"""
    cursor = await session.get(ChangeStreamCursor, 1)
    max_log_seq = int(await session.scalar(select(func.max(WorkChangeLog.seq))) or 0)
    min_log_seq_raw = await session.scalar(select(func.min(WorkChangeLog.seq)))
    min_log_seq = int(min_log_seq_raw) if min_log_seq_raw is not None else None

    purged_before = int(cursor.purged_before_seq) if cursor is not None else 0
    latest_seq = max(int(cursor.last_seq) if cursor is not None else 0, max_log_seq)
    earliest_available_seq = min_log_seq

    cursor_expired = False
    cursor_expired_reason: str | None = None
    if since_seq > latest_seq:
        cursor_expired = True
        cursor_expired_reason = "cursor_ahead_of_latest"
    elif purged_before > 0 and since_seq < purged_before:
        cursor_expired = True
        cursor_expired_reason = "cursor_behind_retention"
    elif min_log_seq is not None and since_seq < (min_log_seq - 1):
        cursor_expired = True
        cursor_expired_reason = "cursor_behind_retention"

    if cursor_expired:
        return {
            "since_seq": since_seq,
            "next_seq": latest_seq if cursor_expired_reason == "cursor_ahead_of_latest" else since_seq,
            "latest_seq": latest_seq,
            "earliest_available_seq": earliest_available_seq,
            "cursor_expired": True,
            "cursor_expired_reason": cursor_expired_reason,
            "has_more": False,
            "changes": [],
        }

    rows = list(
        (
            await session.scalars(
                select(WorkChangeLog)
                .where(WorkChangeLog.seq > since_seq)
                .order_by(WorkChangeLog.seq.asc())
                .limit(limit)
            )
        ).all()
    )
    next_seq = int(rows[-1].seq) if rows else since_seq
    return {
        "since_seq": since_seq,
        "next_seq": next_seq,
        "latest_seq": latest_seq,
        "earliest_available_seq": earliest_available_seq,
        "cursor_expired": False,
        "cursor_expired_reason": None,
        "has_more": next_seq < latest_seq,
        "changes": [
            {
                "seq": int(r.seq),
                "action": r.action or ("deleted" if r.change_scope == "deleted" else "upsert"),
                "media_type": r.media_type,
                "tmdb_id": r.tmdb_id,
                "data_version": int(r.data_version) if r.data_version is not None else int(r.seq),
                "change_scope": r.change_scope,
                "summary": r.summary,
                "changed_at": r.changed_at.isoformat(),
            }
            for r in rows
        ],
    }


@router.get("/search")
async def search_works_api(
    q: str = Query(default="", description="支持简体/繁体/原名/英文/别名/全拼/首字母/演职员或精确 tmdb_id"),
    media_type: str | None = Query(default=None),
    category_group: str | None = Query(default=None),
    sub_category: str | None = Query(default=None),
    year: int | None = Query(default=None),
    country: str | None = Query(default=None),
    sort_by: str = Query(default="updated_desc"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    _key: ApiKey = Depends(require_api_key),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    rows, total = await search_works_local(
        session,
        q,
        media_type=media_type,
        category_group=category_group,
        sub_category=sub_category,
        year=year,
        country=country,
        sort_by=sort_by,
        page=page,
        page_size=page_size,
    )
    public_base, _ = await get_runtime_context(session)
    items = await serialize_works_batch(session, rows, public_base, include_seasons=False)
    return {"total": total, "page": page, "page_size": page_size, "items": items}


@router.get("/lookup/external")
async def lookup_by_external_id(
    source: str = Query(..., pattern="^(imdb|douban|neodb|bangumi)$"),
    external_id: str = Query(..., min_length=1),
    _key: ApiKey = Depends(require_api_key),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    rows = (
        await session.execute(
            select(ExternalLink, Work)
            .join(Work, Work.id == ExternalLink.work_id)
            .where(ExternalLink.source == source, ExternalLink.external_id == external_id.strip())
        )
    ).all()
    return {
        "source": source,
        "external_id": external_id.strip(),
        "matches": [
            {
                "tmdb_id": work.tmdb_id,
                "media_type": work.media_type,
                "category_group": work.category_group,
                "sub_category": work.sub_category,
                "title": work.title,
                "release_year": work.release_year,
                "season_number": None if link.season_number == -1 else link.season_number,
                "confidence": link.confidence,
            }
            for link, work in rows
        ],
    }


@router.post("/ingest/batch")
async def batch_ingest_works(
    body: BatchIngestRequest,
    _key: ApiKey = Depends(require_api_key),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """批量异步预入库投递（持久化作业明细，供 MediaFlow 扫描网盘目录时批量提交）"""
    raw_items = [(body.media_type, int(tid)) for tid in body.tmdb_ids]
    res = await create_and_enqueue_ingest_job(
        session,
        job_name=f"API 批量投递 ({body.media_type}, {len(raw_items)} 部)",
        source_format="api",
        items=raw_items,
        priority=body.priority,
        submitted_count=len(raw_items),
    )
    return {
        "job_id": res["job_id"],
        "total": res["total"],
        "submitted_count": res["submitted_count"],
        "duplicate_count": res["duplicate_count"],
        "skipped_count": res["skipped_count"],
        "enqueued": res["enqueued"],
        "status": res["status"],
    }


@router.get("/ingest/jobs/{job_id}")
async def get_ingest_job_status(
    job_id: int,
    include_items: bool = Query(default=False, description="是否返回单条明细列表"),
    _key: ApiKey = Depends(require_api_key),
    session: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    """查询批量入库任务实时进度、成功/部分成功/失败计数与明细（MediaFlow FR-06）"""
    job = await session.get(IngestJob, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"导入任务 #{job_id} 不存在")
    return await serialize_ingest_job(session, job, include_items=include_items)

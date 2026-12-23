from __future__ import annotations

from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.taxonomy import CATEGORY_TREE, format_countries_zh, format_language_zh
from app.core.text_utils import to_cst_datetime
from app.db.models import Episode, ExternalLink, Person, Season, Work, WorkCredit, WorkEpisodeGroup
from app.services.poster_storage import build_local_poster_url


def is_work_anime(work: Work) -> bool:
    return bool(work.is_anime or work.category_group == "anime")


def format_external_ids(links: list[ExternalLink], season_number: int = -1, *, include_bangumi: bool = True) -> dict[str, str]:
    key_map = {
        "imdb": "imdb_id",
        "douban": "douban_id",
        "neodb": "neodb_uuid",
    }
    if include_bangumi:
        key_map["bangumi"] = "bangumi_id"
    out: dict[str, str] = {}
    for l in links:
        if l.season_number == season_number and l.source in key_map:
            out[key_map[l.source]] = l.external_id
    return out


def serialize_episode(ep: Episode) -> dict[str, Any]:
    air_ts_cst = to_cst_datetime(ep.episode_air_timestamp)
    precision = "exact" if air_ts_cst is not None else ("date" if ep.episode_air_date is not None else "none")
    return {
        "episode_number": ep.episode_number,
        "season_number": ep.season_number,
        "episode_title": ep.episode_title,
        "episode_en_title": ep.episode_en_title,
        "episode_air_date": ep.episode_air_date.isoformat() if ep.episode_air_date else None,
        "episode_air_timestamp": air_ts_cst.isoformat() if air_ts_cst else None,
        "episode_air_time_precision": precision,
        "is_regular": ep.is_regular,
        "episode_type": ep.episode_type,
        "episode_overview": ep.episode_overview,
        "episode_runtime": ep.episode_runtime,
        "field_locks": ep.field_locks or {},
    }


def serialize_season(
    season: Season,
    links: list[ExternalLink],
    episodes: list[Episode] | None = None,
    *,
    include_bangumi: bool = True,
) -> dict[str, Any]:
    pt_ev = season.pt_evidence if isinstance(season.pt_evidence, dict) else {}
    comp = pt_ev.get("_completeness") if isinstance(pt_ev.get("_completeness"), dict) else {}
    slocks = season.field_locks or {}
    is_ep_locked = bool(slocks.get("total_episodes"))
    if is_ep_locked:
        ev_level = "manual_locked"
        confirmed_ep = season.total_episodes
        tentative_ep = None
    else:
        ev_level = pt_ev.get("evidence_level") or (
            "confirmed_dual_authority"
            if season.adjudication_source == "tmdb_douban_consensus"
            else ("confirmed_complete_pack" if season.adjudication_source == "mediaflow_pt_verified" else "single_source")
        )
        confirmed_ep = pt_ev.get("confirmed_episodes")
        tentative_ep = None if confirmed_ep is not None else pt_ev.get("tentative_episodes")
    next_air_cst = to_cst_datetime(season.next_episode_air_date)
    data: dict[str, Any] = {
        "season_number": season.season_number,
        "external_ids": format_external_ids(links, season_number=season.season_number, include_bangumi=include_bangumi),
        "season_name": season.season_name,
        "season_overview": season.season_overview,
        "season_air_date": season.season_air_date.isoformat() if season.season_air_date else None,
        "season_year": season.season_year,
        "total_episodes": season.total_episodes,
        "season_broadcast_status": season.season_broadcast_status,
        "continuing_announcement": season.continuing_announcement,
        "adjudication_source": season.adjudication_source,
        "pt_evidence": pt_ev,
        "evidence_level": ev_level,
        "observed_max_episode": pt_ev.get("observed_max_episode", pt_ev.get("max_ep_seen", 0)),
        "confirmed_episodes": confirmed_ep,
        "tentative_episodes": tentative_ep,
        "needs_recheck_reason": "" if is_ep_locked else (pt_ev.get("needs_recheck_reason") or ""),
        "next_recheck_at": None if is_ep_locked else pt_ev.get("next_recheck_at"),
        "snapshot_completeness": comp.get("complete", True) if comp else True,
        "last_complete_sync_at": comp.get("last_complete_sync_at"),
        "regular_episode_count": season.regular_episode_count,
        "aired_regular_count": season.aired_regular_count,
        "dated_regular_count": season.dated_regular_count,
        "last_episode_air_date": season.last_episode_air_date.isoformat() if season.last_episode_air_date else None,
        "next_episode_air_date": next_air_cst.isoformat() if next_air_cst else None,
        "field_locks": season.field_locks or {},
    }
    if episodes is not None:
        data["episodes"] = [serialize_episode(e) for e in episodes]
    return data


def _build_work_base_payload(
    work: Work,
    links: list[ExternalLink],
    public_base: str,
    *,
    include_admin_fields: bool = False,
) -> dict[str, Any]:
    cat_label = (CATEGORY_TREE.get(work.category_group) or {}).get("label", "电视剧")
    anime_flag = is_work_anime(work)
    raw_ratings = dict(work.multi_ratings or {})
    if not anime_flag:
        raw_ratings.pop("bangumi", None)

    payload: dict[str, Any] = {
        "id": work.id,
        "tmdb_id": work.tmdb_id,
        "media_type": work.media_type,
        "category_group": work.category_group,
        "category_group_label": cat_label,
        "sub_category": work.sub_category,
        "external_ids": format_external_ids(links, season_number=-1, include_bangumi=anime_flag),
        "title": work.title,
        "original_title": work.original_title,
        "en_title": work.en_title,
        "aliases": work.aliases or [],
        "sort_title": work.sort_title,
        "is_anime": work.is_anime,
        "first_air_date": work.first_air_date.isoformat() if work.first_air_date else None,
        "release_year": work.release_year,
        "work_status": work.work_status,
        "end_date": work.end_date.isoformat() if work.end_date else None,
        "overview": work.overview,
        "tagline": work.tagline,
        "genres": work.genres or [],
        "tags": work.tags or [],
        "origin_country": work.origin_country or [],
        "countries_zh": format_countries_zh(work.origin_country),
        "original_language": work.original_language,
        "language_zh": format_language_zh(work.original_language),
        "episode_run_time": work.episode_run_time,
        "community_rating": work.community_rating,
        "multi_ratings": raw_ratings,
        "content_rating": work.content_rating,
        "studios": work.studios or [],
        "poster_url": build_local_poster_url(public_base, work.poster_local_path),
        "poster_local": bool(work.poster_local_path),
        "seasons_present": work.seasons_present or [],
        "theatrical_date": work.theatrical_date.isoformat() if work.theatrical_date else None,
        "digital_date": work.digital_date.isoformat() if work.digital_date else None,
        "physical_date": work.physical_date.isoformat() if work.physical_date else None,
        "sync_status": work.sync_status,
        "needs_recheck": work.needs_recheck,
        "adjudication_summary": work.adjudication_summary,
        "field_locks": work.field_locks or {},
        "data_version": work.data_version,
        "is_demo": work.is_demo,
        "last_synced_at": work.last_synced_at.isoformat() if work.last_synced_at else None,
        "created_at": work.created_at.isoformat() if work.created_at else None,
        "updated_at": work.updated_at.isoformat() if work.updated_at else None,
    }
    if include_admin_fields:
        payload["next_check_at"] = work.next_check_at.isoformat() if work.next_check_at else None
        payload["poster_source_url"] = work.poster_source_url or ""
        payload["external_links_detail"] = [
            {
                "season_number": int(l.season_number),
                "source": l.source,
                "external_id": l.external_id,
                "external_url": l.external_url or "",
                "is_locked": bool(l.is_locked),
                "confidence": float(l.confidence or 1.0),
            }
            for l in links
            if anime_flag or l.source != "bangumi"
        ]
    return payload


async def serialize_works_batch(
    session: AsyncSession,
    works: list[Work],
    public_base: str,
    *,
    include_seasons: bool = False,
    include_admin_fields: bool = False,
) -> list[dict[str, Any]]:
    """
    批量序列化整页作品（消除 N+1 查询）：
    - 仅执行 1 次 ExternalLink 批量查询（若 include_seasons=True 再追加 1 次 Season 批量查询）；
    - 严格保持输入 works 顺序、分类、空季与外部 ID 一致。
    """
    if not works:
        return []
    work_ids = [int(w.id) for w in works]
    all_links = list((await session.scalars(select(ExternalLink).where(ExternalLink.work_id.in_(work_ids)))).all())
    links_by_work: dict[int, list[ExternalLink]] = {}
    for lnk in all_links:
        links_by_work.setdefault(int(lnk.work_id), []).append(lnk)

    seasons_by_work: dict[int, list[Season]] = {}
    if include_seasons:
        all_seasons = list(
            (
                await session.scalars(
                    select(Season)
                    .where(Season.work_id.in_(work_ids))
                    .order_by(Season.work_id.asc(), Season.season_number.asc())
                )
            ).all()
        )
        for s in all_seasons:
            seasons_by_work.setdefault(int(s.work_id), []).append(s)

    out: list[dict[str, Any]] = []
    for w in works:
        wid = int(w.id)
        w_links = links_by_work.get(wid, [])
        item = _build_work_base_payload(w, w_links, public_base, include_admin_fields=include_admin_fields)
        if include_seasons:
            anime_flag = is_work_anime(w)
            item["seasons"] = [
                serialize_season(s, w_links, episodes=None, include_bangumi=anime_flag)
                for s in seasons_by_work.get(wid, [])
            ]
        out.append(item)
    return out


async def serialize_work_full(
    session: AsyncSession,
    work: Work,
    public_base: str,
    *,
    include_seasons: bool = True,
    include_episodes: bool = False,
    episodes_season_number: int | None = None,
    include_cast: bool = True,
    include_episode_groups: bool = False,
    regular_only: bool = False,
    include_admin_fields: bool = False,
) -> dict[str, Any]:
    links = list((await session.scalars(select(ExternalLink).where(ExternalLink.work_id == work.id))).all())
    anime_flag = is_work_anime(work)
    payload = _build_work_base_payload(work, links, public_base, include_admin_fields=include_admin_fields)

    if include_cast:
        stmt = (
            select(WorkCredit, Person)
            .join(Person, Person.id == WorkCredit.person_id)
            .where(WorkCredit.work_id == work.id)
            .order_by(WorkCredit.display_order.asc())
        )
        rows = (await session.execute(stmt)).all()
        credits_all = []
        cast_out = []
        directors = []
        writers = []
        for credit, person in rows:
            avatar_url = build_local_poster_url(public_base, person.avatar_local_path)
            entry = {
                "person_id": person.id,
                "name": person.name,
                "original_name": person.original_name,
                "role": credit.role_name,
                "avatar_url": avatar_url,
                "avatar_local": bool(person.avatar_local_path),
                "order": credit.display_order,
                "credit_type": credit.credit_type,
            }
            credits_all.append(entry)
            if credit.credit_type == "director":
                directors.append(entry)
            elif credit.credit_type == "writer":
                writers.append(entry)
            else:
                cast_out.append(entry)
        payload["credits"] = credits_all
        payload["cast"] = cast_out
        payload["directors"] = directors
        payload["writers"] = writers

    if include_seasons:
        seasons = list(
            (await session.scalars(select(Season).where(Season.work_id == work.id).order_by(Season.season_number.asc()))).all()
        )
        ep_by_season: dict[int, list[Episode]] = {}
        target_ep_season: int | None = episodes_season_number
        if include_episodes:
            ep_stmt = select(Episode).where(Episode.work_id == work.id)
            if target_ep_season is not None:
                ep_stmt = ep_stmt.where(Episode.season_number == target_ep_season)
            ep_stmt = ep_stmt.order_by(Episode.season_number.asc(), Episode.episode_number.asc())
            if regular_only:
                ep_stmt = ep_stmt.where(Episode.is_regular.is_(True))
            for ep in (await session.scalars(ep_stmt)).all():
                ep_by_season.setdefault(ep.season_number, []).append(ep)

        payload["seasons"] = [
            serialize_season(
                s,
                links,
                episodes=(
                    ep_by_season.get(s.season_number, [])
                    if include_episodes and (target_ep_season is None or s.season_number == target_ep_season)
                    else None
                ),
                include_bangumi=anime_flag,
            )
            for s in seasons
        ]

    if include_episode_groups:
        groups = list((await session.scalars(select(WorkEpisodeGroup).where(WorkEpisodeGroup.work_id == work.id))).all())
        payload["episode_groups"] = [
            {
                "group_id": g.group_id,
                "group_name": g.group_name,
                "group_type": g.group_type,
                "episode_count": g.episode_count,
                "group_count": g.group_count,
                "groups": g.groups_data or [],
            }
            for g in groups
        ]

    return payload

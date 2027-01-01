from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import re
from typing import Any

from pypinyin import lazy_pinyin
from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.taxonomy import (
    CN_CODES,
    apply_work_classification,
    normalize_genres_zh,
    normalize_language_code,
    normalize_studios_zh,
)
from app.core.text_utils import (
    TZ_CST,
    classify_episode_regularity,
    clean_main_title,
    compute_payload_sha256,
    contains_japanese_kana,
    has_cjk_ideographs,
    make_sort_title,
    merge_aliases,
    now_cst,
    parse_date_safe,
    parse_datetime_cst,
    to_cst_datetime,
    today_cst,
    to_simplified,
)
from app.db.models import (
    ChangeStreamCursor,
    Episode,
    ExternalLink,
    Person,
    Season,
    SourceSnapshot,
    Work,
    WorkChangeLog,
    WorkCredit,
    WorkEpisodeGroup,
    utcnow,
)
from app.services.mediaflow_pt import (
    PT_RULE_VERSION,
    analyze_pt_torrents_for_episodes,
    legacy_analyze_pt_for_shadow,
    query_mediaflow_pt,
)


async def _allocate_change_seq(session: AsyncSession) -> int:
    """
    通过单行游标表原子分配严格递增且不可复用的变更序号：
    - SQLite 与 PostgreSQL 均在当前事务内持有该行写锁直到提交，
      保证高序号事件绝不会在低序号事件尚未提交前对外可见；
    - 删除作品或清理旧日志后，已发布序号绝不回退或复用。
    """
    now = utcnow()
    res = await session.execute(
        update(ChangeStreamCursor)
        .where(ChangeStreamCursor.id == 1)
        .values(last_seq=ChangeStreamCursor.last_seq + 1, updated_at=now)
        .returning(ChangeStreamCursor.last_seq)
    )
    row = res.first()
    if row is not None:
        return int(row[0])

    max_existing = int(await session.scalar(select(func.max(WorkChangeLog.seq))) or 0)
    next_val = max_existing + 1
    session.add(ChangeStreamCursor(id=1, last_seq=next_val, purged_before_seq=0, updated_at=now))
    await session.flush()
    return next_val


async def record_work_change(
    session: AsyncSession,
    work: Work,
    change_scope: str,
    summary: str = "",
    *,
    action: str = "upsert",
) -> int:
    """记录严格递增变更流并更新作品 data_version（供 MediaFlow /changes 增量拉取）"""
    seq = await _allocate_change_seq(session)
    now = utcnow()
    log = WorkChangeLog(
        seq=seq,
        work_id=work.id,
        media_type=work.media_type,
        tmdb_id=work.tmdb_id,
        action=action,
        data_version=seq,
        change_scope=change_scope,
        summary=summary[:300],
        changed_at=now,
    )
    session.add(log)
    work.data_version = seq
    work.updated_at = now
    await session.flush()
    return seq


async def record_work_deleted(
    session: AsyncSession,
    work: Work,
    summary: str = "",
) -> int:
    """在同一事务内写入作品删除事件（历史记录脱离级联删除，游标单调递增）"""
    seq = await _allocate_change_seq(session)
    now = utcnow()
    log = WorkChangeLog(
        seq=seq,
        work_id=work.id,
        media_type=work.media_type,
        tmdb_id=work.tmdb_id,
        action="deleted",
        data_version=seq,
        change_scope="deleted",
        summary=(summary or f"删除作品 {work.media_type}:{work.tmdb_id} ({work.title})")[:300],
        changed_at=now,
    )
    session.add(log)
    await session.flush()
    return seq


async def prune_change_log(session: AsyncSession, through_seq: int) -> int:
    """按序号清理已过期变更日志并推进保留窗口水位（用于定期保留窗口维护与游标过期校验）"""
    if through_seq <= 0:
        return 0
    cursor = await session.get(ChangeStreamCursor, 1)
    if cursor is None:
        max_existing = int(await session.scalar(select(func.max(WorkChangeLog.seq))) or 0)
        cursor = ChangeStreamCursor(id=1, last_seq=max(max_existing, through_seq), purged_before_seq=0, updated_at=utcnow())
        session.add(cursor)
        await session.flush()
    effective_through = min(int(through_seq), int(cursor.last_seq))
    if effective_through <= 0:
        return 0
    del_res = await session.execute(delete(WorkChangeLog).where(WorkChangeLog.seq <= effective_through))
    if effective_through > cursor.purged_before_seq:
        cursor.purged_before_seq = effective_through
        cursor.updated_at = utcnow()
    await session.flush()
    return int(del_res.rowcount or 0)


async def compute_work_business_fingerprint(
    session: AsyncSession,
    work: Work,
    *,
    include_assets: bool = True,
) -> str:
    """计算作品对外可见业务字段的确定性摘要，避免无实际变更时 data_version 与变更流空转"""
    links = list(
        (
            await session.scalars(
                select(ExternalLink)
                .where(ExternalLink.work_id == work.id)
                .order_by(ExternalLink.season_number.asc(), ExternalLink.source.asc())
            )
        ).all()
    )
    seasons = list(
        (
            await session.scalars(
                select(Season)
                .where(Season.work_id == work.id)
                .order_by(Season.season_number.asc())
            )
        ).all()
    )
    episodes = list(
        (
            await session.scalars(
                select(Episode)
                .where(Episode.work_id == work.id)
                .order_by(Episode.season_number.asc(), Episode.episode_number.asc())
            )
        ).all()
    )
    credit_rows = (
        await session.execute(
            select(WorkCredit, Person)
            .join(Person, Person.id == WorkCredit.person_id)
            .where(WorkCredit.work_id == work.id)
            .order_by(WorkCredit.credit_type.asc(), WorkCredit.display_order.asc(), WorkCredit.person_id.asc())
        )
    ).all()
    ep_groups = list(
        (
            await session.scalars(
                select(WorkEpisodeGroup)
                .where(WorkEpisodeGroup.work_id == work.id)
                .order_by(WorkEpisodeGroup.group_id.asc())
            )
        ).all()
    )

    payload: dict[str, Any] = {
        "work": {
            "media_type": work.media_type,
            "tmdb_id": work.tmdb_id,
            "category_group": work.category_group,
            "sub_category": work.sub_category,
            "title": work.title,
            "original_title": work.original_title,
            "en_title": work.en_title,
            "aliases": work.aliases or [],
            "sort_title": work.sort_title,
            "is_anime": bool(work.is_anime),
            "first_air_date": work.first_air_date.isoformat() if work.first_air_date else None,
            "release_year": work.release_year,
            "work_status": work.work_status,
            "end_date": work.end_date.isoformat() if work.end_date else None,
            "overview": work.overview,
            "tagline": work.tagline,
            "genres": work.genres or [],
            "tags": work.tags or [],
            "origin_country": work.origin_country or [],
            "original_language": work.original_language,
            "episode_run_time": work.episode_run_time,
            "community_rating": work.community_rating,
            "multi_ratings": work.multi_ratings or {},
            "content_rating": work.content_rating,
            "studios": work.studios or [],
            "seasons_present": work.seasons_present or [],
            "theatrical_date": work.theatrical_date.isoformat() if work.theatrical_date else None,
            "digital_date": work.digital_date.isoformat() if work.digital_date else None,
            "physical_date": work.physical_date.isoformat() if work.physical_date else None,
            "sync_status": work.sync_status,
            "needs_recheck": bool(work.needs_recheck),
            "adjudication_summary": work.adjudication_summary,
            "poster_local_path": work.poster_local_path if include_assets else None,
        },
        "external_links": [[l.season_number, l.source, l.external_id] for l in links],
        "seasons": [
            {
                "season_number": s.season_number,
                "season_name": s.season_name,
                "season_overview": s.season_overview,
                "season_air_date": s.season_air_date.isoformat() if s.season_air_date else None,
                "season_year": s.season_year,
                "total_episodes": s.total_episodes,
                "season_broadcast_status": s.season_broadcast_status,
                "continuing_announcement": bool(s.continuing_announcement),
                "adjudication_source": s.adjudication_source,
                "evidence_level": (s.pt_evidence or {}).get("evidence_level") if isinstance(s.pt_evidence, dict) else None,
                "confirmed_episodes": (s.pt_evidence or {}).get("confirmed_episodes") if isinstance(s.pt_evidence, dict) else None,
                "tentative_episodes": (s.pt_evidence or {}).get("tentative_episodes") if isinstance(s.pt_evidence, dict) else None,
                "regular_episode_count": s.regular_episode_count,
                "aired_regular_count": s.aired_regular_count,
                "dated_regular_count": s.dated_regular_count,
                "last_episode_air_date": s.last_episode_air_date.isoformat() if s.last_episode_air_date else None,
                "next_episode_air_date": (
                    to_cst_datetime(s.next_episode_air_date).isoformat() if s.next_episode_air_date else None
                ),
            }
            for s in seasons
        ],
        "episodes": [
            {
                "season_number": e.season_number,
                "episode_number": e.episode_number,
                "episode_title": e.episode_title,
                "episode_en_title": e.episode_en_title,
                "episode_air_date": e.episode_air_date.isoformat() if e.episode_air_date else None,
                "episode_air_timestamp": (
                    to_cst_datetime(e.episode_air_timestamp).isoformat() if e.episode_air_timestamp else None
                ),
                "episode_air_time_precision": (
                    "exact"
                    if e.episode_air_timestamp is not None
                    else ("date" if e.episode_air_date is not None else "none")
                ),
                "is_regular": bool(e.is_regular),
                "episode_type": e.episode_type,
                "episode_overview": e.episode_overview,
                "episode_runtime": e.episode_runtime,
            }
            for e in episodes
        ],
        "credits": [
            {
                "person_id": c.person_id,
                "credit_type": c.credit_type,
                "role_name": c.role_name,
                "display_order": c.display_order,
                "name": p.name,
                "original_name": p.original_name,
                "avatar_local_path": p.avatar_local_path if include_assets else None,
            }
            for c, p in credit_rows
        ],
        "episode_groups": [
            {
                "group_id": g.group_id,
                "group_name": g.group_name,
                "group_type": g.group_type,
                "episode_count": g.episode_count,
                "group_count": g.group_count,
                "groups_data": g.groups_data or [],
            }
            for g in ep_groups
        ],
    }
    return compute_payload_sha256(payload)


async def upsert_source_snapshot(
    session: AsyncSession,
    work_id: int,
    source: str,
    normalized_data: dict[str, Any],
    raw_payload: dict[str, Any],
    *,
    season_number: int = -1,
    external_id: str = "",
    refresh_fetched_at: bool = True,
) -> bool:
    """双层存储底层：SHA256 比对防写放大（内容未变仅刷 last_checked_at；复用/子字段回写绝不刷新主体寿命）"""
    sha = compute_payload_sha256(normalized_data)
    existing = await session.scalar(
        select(SourceSnapshot).where(
            SourceSnapshot.work_id == work_id,
            SourceSnapshot.season_number == season_number,
            SourceSnapshot.source == source,
        )
    )
    now = utcnow()
    if existing is None:
        session.add(
            SourceSnapshot(
                work_id=work_id,
                season_number=season_number,
                source=source,
                external_id=str(external_id or ""),
                payload_sha256=sha,
                normalized_data=normalized_data,
                raw_payload=raw_payload,
                fetched_at=now,
                last_checked_at=now,
            )
        )
        return True

    existing.last_checked_at = now
    prev_raw = existing.raw_payload if isinstance(existing.raw_payload, dict) else {}
    new_raw = raw_payload if isinstance(raw_payload, dict) else {}
    ext_str = str(external_id or existing.external_id)
    # v1.2.15 P0-C：仅补子资源/缓存复用回写时绝不篡改 _subject_last_success_at 与主快照 fetched_at，严防无限续期！
    is_reused_only_write = bool(new_raw.get("_subject_reused_only")) or (not refresh_fetched_at)
    if is_reused_only_write and isinstance(raw_payload, dict):
        if prev_raw.get("_subject_last_success_at") and not new_raw.get("_subject_last_success_at"):
            raw_payload = dict(raw_payload)
            raw_payload["_subject_last_success_at"] = prev_raw["_subject_last_success_at"]
            new_raw = raw_payload

    verif_meta_changed = (
        existing.external_id != ext_str
        or prev_raw.get("_subject_last_success_at") != new_raw.get("_subject_last_success_at")
        or prev_raw.get("_subject_attempted_at") != new_raw.get("_subject_attempted_at")
        or prev_raw.get("_subresource_gaps") != new_raw.get("_subresource_gaps")
        or prev_raw.get("_subresource_status") != new_raw.get("_subresource_status")
        or prev_raw.get("_subresource_last_success_at") != new_raw.get("_subresource_last_success_at")
        or prev_raw.get("_subresource_attempted_at") != new_raw.get("_subresource_attempted_at")
        or prev_raw.get("_subresource_negative_until") != new_raw.get("_subresource_negative_until")
        or prev_raw.get("_subresource_fetched_at") != new_raw.get("_subresource_fetched_at")
        or prev_raw.get("episodes_complete") != new_raw.get("episodes_complete")
        or prev_raw.get("episodes_truncated") != new_raw.get("episodes_truncated")
        or prev_raw.get("last_complete_baseline") != new_raw.get("last_complete_baseline")
    )
    if existing.payload_sha256 == sha:
        # 仅当本轮为真实主体成功验证（非缓存复用/仅补子字段）时刷新 fetched_at，同值复用只更新元数据不续主体寿命
        if not is_reused_only_write:
            existing.fetched_at = now
        if verif_meta_changed:
            existing.external_id = ext_str
            existing.raw_payload = raw_payload
        return False

    existing.external_id = ext_str
    existing.payload_sha256 = sha
    existing.normalized_data = normalized_data
    existing.raw_payload = raw_payload
    if not is_reused_only_write:
        existing.fetched_at = now
    return True


async def upsert_external_link(
    session: AsyncSession,
    work_id: int,
    source: str,
    external_id: str,
    *,
    season_number: int = -1,
    external_url: str = "",
    confidence: float = 1.0,
    lock: bool = False,
    allow_unlock: bool = False,
) -> ExternalLink | None:
    cleaned_id = str(external_id or "").strip()
    if not cleaned_id:
        return None
    existing = await session.scalar(
        select(ExternalLink).where(
            ExternalLink.work_id == work_id,
            ExternalLink.season_number == season_number,
            ExternalLink.source == source,
        )
    )
    if existing is not None:
        if existing.is_locked and not lock and not allow_unlock:
            return existing
        existing.external_id = cleaned_id
        if external_url:
            existing.external_url = external_url
        existing.confidence = confidence
        if lock:
            existing.is_locked = True
        elif allow_unlock:
            existing.is_locked = False
        existing.updated_at = utcnow()
        return existing

    link = ExternalLink(
        work_id=work_id,
        season_number=season_number,
        source=source,
        external_id=cleaned_id,
        external_url=external_url,
        confidence=confidence,
        is_locked=lock,
    )
    session.add(link)
    await session.flush()
    return link


def _detect_source_priority_profile(work: Work, snapshots: dict[str, dict[str, Any]]) -> str:
    locks = work.field_locks or {}
    tmdb = snapshots.get("tmdb") or {}
    douban = snapshots.get("douban") or {}
    countries = set(tmdb.get("origin_country") or work.origin_country or [])
    douban_countries = set(douban.get("countries") or [])
    if locks.get("is_anime") or locks.get("category_group"):
        is_anime = bool(work.is_anime or work.category_group == "anime")
    else:
        genres = tmdb.get("genres") or work.genres or []
        is_anime = bool(
            tmdb.get("is_anime")
            or work.is_anime
            or work.category_group == "anime"
            or any("动画" in str(g) or str(g).lower() == "animation" for g in genres)
        )
    if is_anime:
        return "anime"
    if (countries & CN_CODES) or (douban_countries & {"中国大陆", "中国", "中国香港", "中国台湾", "中国澳门"}):
        return "cn_show"
    return "global_show"


_JP_SHINJITAI_TRANS = str.maketrans(
    {"沢": "泽", "辺": "边", "瀬": "濑", "斎": "斋", "斉": "齐", "栄": "荣", "塩": "盐", "児": "儿", "髙": "高", "﨑": "崎"}
)
_EP_PLACEHOLDER_RE = re.compile(r"^(?:第\s*\d+\s*[集话話期回]|Episode\s*\d+|EP\.?\s*\d+)$", re.IGNORECASE)
_PURE_ZH_NAME_RE = re.compile(r"^[\u4e00-\u9fff]{2,4}$")
_PURE_LATIN_NAME_RE = re.compile(r"^[A-Za-z]+(?:[\s\-][A-Za-z]+){1,2}$")


def _canon_person_key(name: str | None) -> str:
    if not name:
        return ""
    return to_simplified(name).translate(_JP_SHINJITAI_TRANS).strip().lower()


def _person_pinyin_keys(text: str | None) -> set[str]:
    """生成同剧演职员中文姓名与拉丁拼音（含正序 Meng Jie 与英文倒装 Jie Meng）对齐键"""
    if not text:
        return set()
    s = to_simplified(text).strip()
    if _PURE_ZH_NAME_RE.match(s):
        syls = [p.lower() for p in lazy_pinyin(s) if p.isalpha()]
        if len(syls) >= 2:
            fwd = "".join(syls)
            rev1 = "".join(syls[1:] + syls[:1])
            keys = {f"py:{fwd}", f"py:{rev1}"}
            if len(syls) == 4:
                keys.add(f"py:{''.join(syls[2:] + syls[:2])}")
            return {k for k in keys if len(k) >= 7}
    if _PURE_LATIN_NAME_RE.match(s):
        letters = re.sub(r"[^a-z]", "", s.lower())
        if len(letters) >= 4:
            return {f"py:{letters}"}
    return set()


def _is_better_chinese_person_name(cand: str, current: str) -> bool:
    if not cand:
        return False
    if not current:
        return True
    if not has_cjk_ideographs(current) and has_cjk_ideographs(cand) and not contains_japanese_kana(cand):
        return True
    if contains_japanese_kana(current) and not contains_japanese_kana(cand) and has_cjk_ideographs(cand):
        return True
    if any(ch in current for ch in "沢辺瀬斎斉栄塩児") and not any(ch in cand for ch in "沢辺瀬斎斉栄塩児") and has_cjk_ideographs(cand):
        return True
    return False


def _pick_best_work_overview(snapshots: dict[str, dict[str, Any]], order: list[str]) -> str | None:
    """择优挑选作品中文剧情简介：优先无日文假名的完整中文简介，避免极短一句话预告或纯日文覆盖标准中文简介"""
    candidates: list[tuple[str, str, bool, bool]] = []
    for src in order:
        data = snapshots.get(src) or {}
        raw_ov = str(data.get("overview") or "").strip()
        if not raw_ov:
            continue
        ov = to_simplified(raw_ov)
        has_kana = contains_japanese_kana(ov)
        is_official = bool(data.get("is_douban_intro", True)) if src == "douban" else True
        candidates.append((src, ov, has_kana, is_official))

    if not candidates:
        return None

    zh_cands = [(src, ov, is_off) for src, ov, has_kana, is_off in candidates if not has_kana and has_cjk_ideographs(ov)]
    if zh_cands:
        top_src, top_ov, top_off = zh_cands[0]
        if (len(top_ov) < 45 and not top_off) or len(top_ov) < 22:
            for _, alt_ov, _ in zh_cands[1:]:
                if len(alt_ov) >= 60:
                    return alt_ov
        return top_ov

    return candidates[0][1]


def _pick_first_non_empty(snapshots: dict[str, dict[str, Any]], order: list[str], key: str) -> Any:
    for src in order:
        data = snapshots.get(src)
        if not data:
            continue
        val = data.get(key)
        if val is not None and val != "" and val != []:
            return val
    return None


def _is_locked(locks: dict[str, bool] | None, field_name: str) -> bool:
    return bool((locks or {}).get(field_name, False))


async def recalculate_season_aggregates(session: AsyncSession, work: Work, season: Season) -> None:
    """
    根据 episodes 精确重算单季物化统计列与播期完结状态（统一东八区口径）：
    - 分集含精确 episode_air_timestamp 时，统一换算至东八区与当前时刻比较（未到点前绝不计为已播或判完结）；
    - 分集仅含日期 episode_air_date 时，按东八区日期精度判定（air_date <= today_cst 视为已播）。
    """
    eps = list(
        (
            await session.scalars(
                select(Episode)
                .where(Episode.work_id == work.id, Episode.season_number == season.season_number)
                .order_by(Episode.episode_number.asc())
            )
        ).all()
    )

    today = today_cst()
    current_now = now_cst()
    if current_now.date() != today:
        # 兼容单测仅替换 today_cst 的日期推进场景
        effective_now = datetime(
            today.year, today.month, today.day, current_now.hour, current_now.minute, current_now.second, tzinfo=TZ_CST
        )
    else:
        effective_now = current_now

    regular_eps = [e for e in eps if e.is_regular]
    aired_count = 0
    dated_count = 0
    last_air: date | None = None
    next_air_dt: datetime | None = None
    has_future_regular = False

    for ep in regular_eps:
        ep_ts_cst = to_cst_datetime(ep.episode_air_timestamp)
        # 防御性一致性检查：若日期与时间戳跨日冲突（如旧库残留冲突数据），以权威日期为准
        if ep_ts_cst is not None and ep.episode_air_date is not None and ep_ts_cst.date() != ep.episode_air_date:
            ep_ts_cst = None
        if ep_ts_cst is not None:
            dated_count += 1
            if ep_ts_cst <= effective_now:
                aired_count += 1
                ep_day = ep_ts_cst.date()
                if last_air is None or ep_day > last_air:
                    last_air = ep_day
            else:
                has_future_regular = True
                if next_air_dt is None or ep_ts_cst < next_air_dt:
                    next_air_dt = ep_ts_cst
        elif ep.episode_air_date is not None:
            dated_count += 1
            if ep.episode_air_date <= today:
                aired_count += 1
                if last_air is None or ep.episode_air_date > last_air:
                    last_air = ep.episode_air_date
            else:
                has_future_regular = True
                cand_dt = datetime(
                    ep.episode_air_date.year, ep.episode_air_date.month, ep.episode_air_date.day, tzinfo=TZ_CST
                )
                if next_air_dt is None or cand_dt < next_air_dt:
                    next_air_dt = cand_dt

    season.regular_episode_count = len(regular_eps)
    season.aired_regular_count = aired_count
    season.dated_regular_count = dated_count
    season.last_episode_air_date = last_air
    season.next_episode_air_date = next_air_dt

    if not _is_locked(season.field_locks, "season_broadcast_status"):
        season.season_broadcast_status = _infer_season_broadcast_status(
            work=work,
            season=season,
            regular_count=len(regular_eps),
            aired_count=aired_count,
            dated_count=dated_count,
            last_air=last_air,
            has_future_regular=has_future_regular,
            today=today,
        )


def _infer_season_broadcast_status(
    *,
    work: Work,
    season: Season,
    regular_count: int,
    aired_count: int,
    dated_count: int,
    last_air: date | None,
    has_future_regular: bool,
    today: date,
) -> str:
    if season.season_number == 0:
        return "finished" if work.work_status == "ended" else "airing"

    if season.season_air_date and season.season_air_date > today:
        return "upcoming"

    if has_future_regular:
        return "airing" if aired_count > 0 else "upcoming"

    total = season.total_episodes or regular_count
    is_tentative_dispute = (
        not _is_locked(season.field_locks, "total_episodes")
        and season.adjudication_source in ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound")
    )
    pt_ev = season.pt_evidence if isinstance(season.pt_evidence, dict) else {}
    max_cand = max(
        [
            int(v)
            for v in (pt_ev.get("tmdb"), pt_ev.get("douban"), pt_ev.get("bangumi"))
            if type(v) is int and v > 0
        ]
        or [0]
    )

    if total and total > 0:
        if aired_count >= total:
            if season.continuing_announcement:
                return "airing"
            # 暂定值等于已播数（如暂用 10 且已播 10，但另一源报 20 或剧集仍在连载）不得单凭该等式宣告完结
            if is_tentative_dispute and (
                regular_count > total
                or max_cand > total
                or work.work_status != "ended"
            ):
                if work.work_status == "ended" and regular_count <= total and (
                    last_air is None or (today - last_air).days > 180
                ):
                    return "finished"
                return "airing"
            return "finished"
        if dated_count > 0 and aired_count < total:
            if work.work_status == "ended" and not is_tentative_dispute and (
                last_air is None or (today - last_air).days > 180
            ):
                return "finished"
            return "airing"

    if work.work_status == "ended":
        return "finished"
    if season.season_air_date and (today - season.season_air_date).days > 180 and not season.continuing_announcement:
        return "finished"
    if season.season_air_date and season.season_air_date <= today:
        return "airing"
    return "unknown"


async def fuse_work_from_snapshots(
    session: AsyncSession,
    work: Work,
    *,
    runtime_cfg: dict[str, Any] | None = None,
    pt_torrents_override: dict[int, Any] | None = None,
    season_completeness: dict[int, dict[str, Any]] | None = None,
    allow_network_pt: bool = True,
) -> dict[str, Any]:
    """
    100% 全自动免人工审核多源融合引擎（四大源 TMDB + 豆瓣 + Bangumi + NeoDB）：
    1. TMDB 与豆瓣数据一致（或单权威源有效）时直接自动采纳；
    2. TMDB 与豆瓣总集数不一致时，自动请求 MediaFlow 系统检索 PT 站资源进行完结集包/最高单集智能印证；
    3. 若处于连载前期或暂未搜到确定性 PT 证据，按品类权威优先级自动暂定集数并标记 needs_recheck=True，
       由定时调度器过一段时间自动重抓外部源与 PT 数据完成自愈对齐，全程无需人工介入审核。
    """
    all_snaps = list((await session.scalars(select(SourceSnapshot).where(SourceSnapshot.work_id == work.id))).all())
    work_snaps: dict[str, dict[str, Any]] = {}
    season_snaps: dict[int, dict[str, dict[str, Any]]] = {}
    for snap in all_snaps:
        if snap.season_number == -1:
            work_snaps[snap.source] = snap.normalized_data or {}
        else:
            season_snaps.setdefault(snap.season_number, {})[snap.source] = snap.normalized_data or {}

    if not work_snaps:
        return {"category_group": work.category_group, "sub_category": work.sub_category, "needs_recheck": False}

    profile = _detect_source_priority_profile(work, work_snaps)
    locks = work.field_locks or {}

    # 非动漫作品停止让 Bangumi 参与融合与输出，但保留底层原始 SourceSnapshot 证据以防误切丢证
    if profile != "anime":
        work_snaps.pop("bangumi", None)
        for s_dict in season_snaps.values():
            s_dict.pop("bangumi", None)

    # 以 TMDB 与豆瓣为双核心权威；仅动漫兼采 Bangumi 中文译名/声优，非动漫完全不含 Bangumi
    if profile == "anime":
        title_order = ["douban", "bangumi", "tmdb", "neodb"]
        overview_order = ["douban", "bangumi", "tmdb", "neodb"]
        poster_order = ["douban", "tmdb", "bangumi", "neodb"]
        rating_order = ["douban", "bangumi", "tmdb", "neodb"]
        ep_fallback_order = ["bangumi", "douban", "tmdb", "neodb"]
        orig_order = ["tmdb", "bangumi", "douban", "neodb"]
        air_order = ["tmdb", "douban", "bangumi", "neodb"]
        tag_sources: tuple[str, ...] = ("bangumi", "douban")
        studio_sources = ["bangumi", "douban", "tmdb"]
    elif profile == "cn_show":
        title_order = ["douban", "tmdb", "neodb"]
        overview_order = ["douban", "tmdb", "neodb"]
        poster_order = ["douban", "tmdb", "neodb"]
        rating_order = ["douban", "tmdb", "neodb"]
        ep_fallback_order = ["douban", "tmdb", "neodb"]
        orig_order = ["tmdb", "douban", "neodb"]
        air_order = ["tmdb", "douban", "neodb"]
        tag_sources = ("douban",)
        studio_sources = ["douban", "tmdb"]
    else:
        title_order = ["douban", "tmdb", "neodb"]
        overview_order = ["douban", "tmdb", "neodb"]
        poster_order = ["tmdb", "douban", "neodb"]
        rating_order = ["douban", "tmdb", "neodb"]
        ep_fallback_order = ["tmdb", "douban", "neodb"]
        orig_order = ["tmdb", "douban", "neodb"]
        air_order = ["tmdb", "douban", "neodb"]
        tag_sources = ("douban",)
        studio_sources = ["tmdb", "douban"]

    tmdb_w = work_snaps.get("tmdb") or {}
    douban_w = work_snaps.get("douban") or {}

    if not _is_locked(locks, "is_anime"):
        work.is_anime = (profile == "anime")

    if not _is_locked(locks, "title"):
        chosen_title = _pick_first_non_empty(work_snaps, title_order, "title")
        if chosen_title:
            work.title = clean_main_title(chosen_title) or to_simplified(chosen_title)

    if not _is_locked(locks, "original_title"):
        orig = _pick_first_non_empty(work_snaps, orig_order, "original_title")
        if orig:
            work.original_title = str(orig).strip()

    if not _is_locked(locks, "en_title"):
        en = _pick_first_non_empty(work_snaps, ["tmdb", "neodb"], "en_title")
        if en:
            work.en_title = str(en).strip()

    if not _is_locked(locks, "sort_title") and work.title:
        work.sort_title = make_sort_title(work.title)

    if not _is_locked(locks, "aliases"):
        raw_aliases: list[str] = []
        for sdata in work_snaps.values():
            raw_aliases.extend(sdata.get("aliases") or [])
            if sdata.get("title"):
                raw_aliases.append(str(sdata["title"]))
        work.aliases = merge_aliases([work.title, work.original_title, work.en_title], raw_aliases)

    if not _is_locked(locks, "first_air_date"):
        d_raw = _pick_first_non_empty(work_snaps, air_order, "first_air_date")
        d_parsed = parse_date_safe(d_raw)
        if d_parsed:
            work.first_air_date = d_parsed
            if not _is_locked(locks, "release_year"):
                work.release_year = d_parsed.year

    if not _is_locked(locks, "overview"):
        ov = _pick_best_work_overview(work_snaps, overview_order)
        if ov:
            work.overview = ov

    if not _is_locked(locks, "tagline") and tmdb_w.get("tagline"):
        work.tagline = to_simplified(str(tmdb_w["tagline"]))

    if not _is_locked(locks, "genres"):
        genres_raw: list[str] = []
        for src in ("douban", "tmdb", "neodb"):
            for g in (work_snaps.get(src) or {}).get("genres") or []:
                gs = to_simplified(str(g))
                if gs:
                    genres_raw.append(gs)
        genres_merged = normalize_genres_zh(genres_raw)
        if genres_merged:
            work.genres = genres_merged

    if not _is_locked(locks, "tags"):
        tags_merged: list[str] = []
        for src in tag_sources:
            for t in (work_snaps.get(src) or {}).get("tags") or []:
                ts = to_simplified(str(t))
                if ts and ts not in tags_merged:
                    tags_merged.append(ts)
        if tags_merged:
            work.tags = tags_merged[:15]

    if not _is_locked(locks, "origin_country"):
        if tmdb_w.get("origin_country"):
            work.origin_country = list(tmdb_w["origin_country"])
        elif douban_w.get("countries"):
            work.origin_country = list(douban_w["countries"])

    if not _is_locked(locks, "original_language"):
        if tmdb_w.get("original_language"):
            work.original_language = str(tmdb_w["original_language"])
        elif douban_w.get("languages"):
            work.original_language = normalize_language_code(str(douban_w["languages"][0]))

    if not _is_locked(locks, "episode_run_time"):
        rt = _pick_first_non_empty(work_snaps, ["douban", "tmdb"], "episode_run_time")
        if rt:
            work.episode_run_time = int(rt)

    # 多源评分聚合（优先展示豆瓣评分及星级占比；非动漫不保留 Bangumi 评分）
    multi_ratings: dict[str, Any] = dict(work.multi_ratings or {})
    if profile != "anime":
        multi_ratings.pop("bangumi", None)
    for src, sdata in work_snaps.items():
        if isinstance(sdata.get("rating"), dict) and sdata["rating"].get("score"):
            multi_ratings[src] = sdata["rating"]
    work.multi_ratings = multi_ratings
    if not _is_locked(locks, "community_rating"):
        for src in rating_order:
            if src in multi_ratings and multi_ratings[src].get("score"):
                work.community_rating = float(multi_ratings[src]["score"])
                break

    if not _is_locked(locks, "content_rating") and tmdb_w.get("content_rating"):
        work.content_rating = str(tmdb_w["content_rating"])

    if not _is_locked(locks, "studios"):
        studios_raw: list[str] = []
        for src in studio_sources:
            for st in (work_snaps.get(src) or {}).get("studios") or []:
                if st:
                    studios_raw.append(str(st))
        studios_merged = normalize_studios_zh(studios_raw)
        if studios_merged:
            work.studios = studios_merged[:15]

    if work.media_type == "movie":
        for field in ("theatrical_date", "digital_date", "physical_date"):
            if not _is_locked(locks, field) and tmdb_w.get(field):
                parsed = parse_date_safe(tmdb_w[field])
                if parsed:
                    setattr(work, field, parsed)

    # 仅保留作品主海报
    if not _is_locked(locks, "poster_source_url"):
        chosen_poster = _pick_first_non_empty(work_snaps, poster_order, "poster_source_url")
        if chosen_poster:
            work.poster_source_url = str(chosen_poster)

    # 演职员表：按职责分槽融合（导演 + 编剧 + 主演/声优）+ 跨源中文译名/平台 ID/头像富化
    fused_credits = _fuse_multi_source_credits(profile, work_snaps)
    if fused_credits and not _is_locked(locks, "credits"):
        await _replace_work_credits(session, work.id, fused_credits)

    if tmdb_w.get("episode_groups_detailed") and not _is_locked(locks, "episode_groups"):
        await _sync_episode_groups(session, work.id, tmdb_w["episode_groups_detailed"])

    tmdb_seasons = tmdb_w.get("seasons") or []
    if tmdb_seasons and not _is_locked(locks, "seasons_present"):
        work.seasons_present = sorted({int(s["season_number"]) for s in tmdb_seasons})

    if not _is_locked(locks, "work_status") and tmdb_w.get("work_status"):
        work.work_status = str(tmdb_w["work_status"])
    # 独立校验 end_date 字段锁，防止仅锁完结日时被 work_status 融合顺带覆盖（修复 E05）
    if not _is_locked(locks, "end_date") and tmdb_w.get("end_date"):
        work.end_date = parse_date_safe(tmdb_w["end_date"])

    # 自动计算一级与二级分类（电影 / 电视剧 / 动漫剧 + 子分类），严格尊重字段锁
    apply_work_classification(work, runtime_cfg=runtime_cfg, respect_locks=True)

    # 一次性读取本作品全部外部链接（IMDb + 四源绑定），用于 PT 检索与每季争议绑定代次计算（0 额外查询）
    all_ext_links = list(
        (await session.scalars(select(ExternalLink).where(ExternalLink.work_id == work.id))).all()
    )
    imdb_link = next((ln for ln in all_ext_links if ln.source == "imdb"), None)
    imdb_id_str = imdb_link.external_id if imdb_link else ""
    work_bound_ids_map: dict[str, str] = {
        str(ln.source): str(ln.external_id)
        for ln in all_ext_links
        if int(ln.season_number) == -1 and ln.external_id
    }
    season_bound_ids_map: dict[int, dict[str, str]] = {}
    for ln in all_ext_links:
        if int(ln.season_number) > 0 and ln.external_id:
            season_bound_ids_map.setdefault(int(ln.season_number), {})[str(ln.source)] = str(ln.external_id)

    existing_seasons = {
        s.season_number: s
        for s in (await session.scalars(select(Season).where(Season.work_id == work.id))).all()
    }
    all_season_nums = sorted(set(existing_seasons.keys()) | set(season_snaps.keys()) | set(work.seasons_present or []))

    needs_recheck = False
    summary_notes: list[str] = []

    for snum in all_season_nums:
        season = existing_seasons.get(snum)
        if season is None:
            season = Season(work_id=work.id, season_number=snum)
            session.add(season)
            await session.flush()
            existing_seasons[snum] = season

        s_snaps = dict(season_snaps.get(snum) or {})
        season_inherit_srcs = ("douban", "bangumi", "neodb") if profile == "anime" else ("douban", "neodb")
        if snum == 1:
            for src in season_inherit_srcs:
                if src not in s_snaps and src in work_snaps:
                    s_snaps[src] = work_snaps[src]

        tmdb_s_overview = next((x for x in tmdb_seasons if int(x["season_number"]) == snum), {})
        slocks = season.field_locks or {}

        if not _is_locked(slocks, "season_name"):
            sname = _pick_first_non_empty(s_snaps, title_order, "season_name") or tmdb_s_overview.get("season_name")
            if sname:
                season.season_name = to_simplified(str(sname))
        if not _is_locked(slocks, "season_overview"):
            sov = (
                _pick_first_non_empty(s_snaps, overview_order, "season_overview")
                or _pick_first_non_empty(s_snaps, overview_order, "overview")
                or tmdb_s_overview.get("season_overview")
            )
            if sov:
                season.season_overview = to_simplified(str(sov))
        if not _is_locked(slocks, "season_air_date"):
            sair_order = ["tmdb", "douban", "bangumi"] if profile == "anime" else ["tmdb", "douban"]
            sair = _pick_first_non_empty(s_snaps, sair_order, "season_air_date") or tmdb_s_overview.get("season_air_date")
            dp = parse_date_safe(sair)
            if dp:
                season.season_air_date = dp
                season.season_year = dp.year

        await _fuse_season_episodes(
            session=session,
            work=work,
            season_number=snum,
            s_snaps=s_snaps,
            profile=profile,
        )

        # 全自动总集数智能裁决：人工锁定优先 -> 同版正片分集/排期与版本核查 -> 双源一致直通 -> PT 强证据印证 -> 暂定并复核
        if snum > 0 and _is_locked(slocks, "total_episodes"):
            prev_ev = dict(season.pt_evidence) if isinstance(season.pt_evidence, dict) else {}
            prev_ev["manual_locked"] = True
            prev_ev["evidence_level"] = "manual_locked"
            prev_ev["confirmed_episodes"] = season.total_episodes
            prev_ev["tentative_episodes"] = None
            prev_ev["needs_recheck"] = False
            prev_ev["needs_recheck_reason"] = ""
            prev_ev["next_recheck_at"] = None
            season.pt_evidence = prev_ev
            summary_notes.append(f"S{snum}: 人工锁定总集数({season.total_episodes}集)")
        elif snum > 0:
            prev_ev = dict(season.pt_evidence) if isinstance(season.pt_evidence, dict) else {}
            was_manual_locked = bool(prev_ev.pop("manual_locked", False))
            prev_completeness = prev_ev.get("_completeness") if isinstance(prev_ev.get("_completeness"), dict) else None
            prev_history = list(prev_ev.get("decision_history") or []) if isinstance(prev_ev.get("decision_history"), list) else []
            prev_adj_source = str(season.adjudication_source or "")
            prev_total_ep = (
                season.total_episodes
                if (not was_manual_locked and type(season.total_episodes) is int and season.total_episodes > 0)
                else None
            )
            prev_was_pt_confirmed = (
                not was_manual_locked
                and prev_adj_source == "mediaflow_pt_verified"
                and prev_total_ep is not None
            )

            candidates: dict[str, int] = {}
            cand_srcs = ("tmdb", "douban", "bangumi", "neodb") if profile == "anime" else ("tmdb", "douban", "neodb")
            for src in cand_srcs:
                val = (s_snaps.get(src) or {}).get("total_episodes")
                if type(val) is int and val > 0:
                    candidates[src] = val
            if "tmdb" not in candidates and tmdb_s_overview.get("episode_count"):
                raw_ec = tmdb_s_overview.get("episode_count")
                if not isinstance(raw_ec, bool) and isinstance(raw_ec, (int, str)) and str(raw_ec).isdigit():
                    ec = int(raw_ec)
                    if ec > 0:
                        candidates["tmdb"] = ec

            # 采集同版已存正片分集的已播集号、未来排期集号与时长，用于防止错判完结与核查剪辑版本
            season_eps_rows = list(
                (
                    await session.scalars(
                        select(Episode).where(Episode.work_id == work.id, Episode.season_number == snum)
                    )
                ).all()
            )
            today_d = today_cst()
            now_d = now_cst()
            eff_now = (
                datetime(today_d.year, today_d.month, today_d.day, now_d.hour, now_d.minute, now_d.second, tzinfo=TZ_CST)
                if now_d.date() != today_d
                else now_d
            )
            aired_reg_nums: list[int] = []
            future_reg_nums: list[int] = []
            non_reg_nums: list[int] = []
            ep_runtimes: list[int] = []
            for ep_r in season_eps_rows:
                if not ep_r.is_regular:
                    non_reg_nums.append(int(ep_r.episode_number))
                    continue
                if type(ep_r.episode_runtime) is int and ep_r.episode_runtime > 0:
                    ep_runtimes.append(int(ep_r.episode_runtime))
                ts_c = to_cst_datetime(ep_r.episode_air_timestamp)
                if ts_c is not None and ep_r.episode_air_date is not None and ts_c.date() != ep_r.episode_air_date:
                    ts_c = None
                if ts_c is not None:
                    if ts_c <= eff_now:
                        aired_reg_nums.append(int(ep_r.episode_number))
                    else:
                        future_reg_nums.append(int(ep_r.episode_number))
                elif ep_r.episode_air_date is not None:
                    if ep_r.episode_air_date <= today_d:
                        aired_reg_nums.append(int(ep_r.episode_number))
                    else:
                        future_reg_nums.append(int(ep_r.episode_number))

            source_runtimes: dict[str, int] = {}
            for r_src in ("tmdb", "douban", "bangumi"):
                rt_v = (s_snaps.get(r_src) or {}).get("episode_run_time") or (work_snaps.get(r_src) or {}).get("episode_run_time")
                if type(rt_v) is int and rt_v > 0:
                    source_runtimes[r_src] = rt_v

            has_split_group = False
            for eg in (tmdb_w.get("episode_groups_detailed") or []):
                if isinstance(eg, dict):
                    g_cnt = eg.get("group_count")
                    e_cnt = eg.get("episode_count")
                    if type(g_cnt) is int and g_cnt >= 2 and type(e_cnt) is int and e_cnt in set(candidates.values()):
                        has_split_group = True
                        break

            tmdb_ep = candidates.get("tmdb")
            douban_ep = candidates.get("douban")
            extra_cands = {k: v for k, v in candidates.items() if k not in ("tmdb", "douban")}
            sched_cfg = ((runtime_cfg or {}).get("scheduler") or {}) if isinstance(runtime_cfg, dict) else {}
            recheck_h = max(1, int(sched_cfg.get("recheck_interval_hours", 12)))
            pt_mode = str(sched_cfg.get("pt_adjudication_mode") or "active").strip().lower()
            if pt_mode not in ("active", "shadow", "legacy"):
                pt_mode = "active"
            now_utc_iso = datetime.now(timezone.utc).isoformat()
            next_recheck_iso = (datetime.now(timezone.utc) + timedelta(hours=recheck_h)).isoformat()

            def _record_transition(new_source: str, new_total: int | None, reason_code: str) -> list[dict[str, Any]]:
                was_dispute = prev_adj_source in ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound")
                is_dispute = new_source in ("auto_priority_recheck", "mediaflow_pt_tentative_lower_bound")
                if not prev_adj_source and is_dispute:
                    trans = "opened"
                elif was_dispute and new_source == "tmdb_douban_consensus":
                    trans = "to_dual_consensus"
                elif was_dispute and not is_dispute:
                    trans = "resolved"
                elif not was_dispute and prev_adj_source and is_dispute:
                    trans = "reopened"
                elif is_dispute:
                    trans = "unchanged_pending"
                else:
                    trans = "steady_confirmed"
                last_entry = prev_history[-1] if prev_history and isinstance(prev_history[-1], dict) else None
                if (
                    last_entry
                    and last_entry.get("adjudication_source") == new_source
                    and last_entry.get("total_episodes") == new_total
                    and last_entry.get("reason") == reason_code
                ):
                    return prev_history[-10:]
                return [
                    *prev_history[-9:],
                    {
                        "transition": trans,
                        "from_source": prev_adj_source or None,
                        "adjudication_source": new_source,
                        "from_episodes": prev_total_ep,
                        "total_episodes": new_total,
                        "reason": reason_code,
                        "at": now_utc_iso,
                    },
                ]

            distinct_all_cands = set(candidates.values())
            max_known_ep = max([*aired_reg_nums, *future_reg_nums, 0])
            s_binding_payload = {
                "tmdb_id": int(work.tmdb_id or 0),
                "season": int(snum),
                "work_links": {k: work_bound_ids_map[k] for k in sorted(work_bound_ids_map)},
                "season_links": {k: v for k, v in sorted((season_bound_ids_map.get(int(snum)) or {}).items())},
            }
            binding_gen = hashlib.sha256(
                json.dumps(s_binding_payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
            ).hexdigest()[:16]
            cur_broadcast_st = str(season.season_broadcast_status or work.work_status or "")
            dispute_input_fp = hashlib.sha256(
                json.dumps(
                    {
                        "binding_gen": binding_gen,
                        "candidates": {k: int(v) for k, v in sorted(candidates.items())},
                        "max_aired_reg": max(aired_reg_nums) if aired_reg_nums else 0,
                        "max_future_reg": max(future_reg_nums) if future_reg_nums else 0,
                        "broadcast_status": cur_broadcast_st,
                        "manual_locked": False,
                    },
                    sort_keys=True,
                ).encode("utf-8")
            ).hexdigest()[:24]
            prev_disp_ctx = prev_ev.get("dispute_context") if isinstance(prev_ev.get("dispute_context"), dict) else {}
            prev_input_fp = str(prev_disp_ctx.get("input_fingerprint") or "")
            prev_sources_episodes = (
                dict(prev_disp_ctx.get("sources_episodes") or {})
                if isinstance(prev_disp_ctx.get("sources_episodes"), dict) and prev_disp_ctx.get("sources_episodes")
                else {
                    k: int(prev_ev[k])
                    for k in ("tmdb", "douban", "bangumi", "neodb")
                    if type(prev_ev.get(k)) is int and int(prev_ev[k]) > 0
                }
            )
            dispute_inputs_unchanged = bool(prev_input_fp and prev_input_fp == dispute_input_fp)
            if not prev_input_fp and prev_sources_episodes:
                dispute_inputs_unchanged = (
                    prev_sources_episodes == {k: int(v) for k, v in sorted(candidates.items())}
                    and prev_ev.get("observed_max_episode") == (max(aired_reg_nums) if aired_reg_nums else 0)
                )

            def _build_dispute_context(verdict_src: str, reason_val: str) -> dict[str, Any]:
                conflicting = (
                    sorted(candidates.keys())
                    if len(distinct_all_cands) > 1
                    else (["tmdb", "episodes_table"] if (candidates and max_known_ep > max(candidates.values())) else [])
                )
                return {
                    "work_id": int(work.id),
                    "season_number": int(snum),
                    "binding_gen": binding_gen,
                    "input_fingerprint": dispute_input_fp,
                    "input_changed": bool(prev_input_fp and prev_input_fp != dispute_input_fp),
                    "sources_episodes": {k: int(v) for k, v in sorted(candidates.items())},
                    "prev_sources_episodes": prev_sources_episodes,
                    "highest_regular_episode": max_known_ep,
                    "aired_max_episode": max(aired_reg_nums) if aired_reg_nums else 0,
                    "future_max_episode": max(future_reg_nums) if future_reg_nums else 0,
                    "broadcast_status": cur_broadcast_st,
                    "pt_evidence_version": PT_RULE_VERSION,
                    "manual_locked": False,
                    "conflicting_sources": conflicting,
                    "bookkeeping_source": "tmdb",
                    "verdict": verdict_src,
                    "reason": reason_val,
                }

            if tmdb_ep and douban_ep:
                if tmdb_ep == douban_ep and len(distinct_all_cands) == 1 and max_known_ep <= tmdb_ep:
                    season.total_episodes = tmdb_ep
                    season.adjudication_source = "tmdb_douban_consensus"
                    season.pt_evidence = {
                        "rule_version": PT_RULE_VERSION,
                        "tmdb": tmdb_ep,
                        "douban": douban_ep,
                        "consensus": tmdb_ep,
                        "pt_status": "dual_authority_consensus",
                        "evidence_level": "confirmed_dual_authority",
                        "confirmed_episodes": tmdb_ep,
                        "tentative_episodes": None,
                        "observed_max_episode": max(aired_reg_nums) if aired_reg_nums else 0,
                        "needs_recheck": False,
                        "needs_recheck_reason": "",
                        "last_confirmed_episodes": tmdb_ep,
                        "last_confirmed_at": prev_ev.get("last_confirmed_at") if prev_total_ep == tmdb_ep and prev_adj_source == "tmdb_douban_consensus" else now_utc_iso,
                        "next_recheck_at": None,
                        "decision_history": _record_transition("tmdb_douban_consensus", tmdb_ep, "dual_authority_consensus"),
                        "dispute_context": _build_dispute_context("tmdb_douban_consensus", "dual_authority_consensus"),
                    }
                    summary_notes.append(f"S{snum}: TMDB与豆瓣一致({tmdb_ep}集)自动采纳")
                else:
                    if pt_torrents_override and snum in pt_torrents_override:
                        pt_payload = pt_torrents_override[snum]
                    elif allow_network_pt:
                        pt_payload = await query_mediaflow_pt(
                            runtime_cfg,
                            title=work.title,
                            original_title=work.original_title,
                            en_title=work.en_title,
                            aliases=work.aliases,
                            is_anime=work.is_anime,
                            tmdb_id=work.tmdb_id,
                            season_number=snum,
                            year=season.season_year or work.release_year,
                        )
                    else:
                        pt_payload = {"_pt_status": "not_requested"}

                    v2_analysis = analyze_pt_torrents_for_episodes(
                        pt_payload,
                        season_number=snum,
                        tmdb_episodes=tmdb_ep,
                        douban_episodes=douban_ep,
                        extra_candidates=extra_cands or None,
                        aired_regular_episodes=aired_reg_nums,
                        scheduled_future_episodes=future_reg_nums,
                        non_regular_episodes=non_reg_nums,
                        expected_year=season.season_year or work.release_year,
                        work_title=work.title or "",
                        source_runtimes=source_runtimes or None,
                        episode_runtimes=ep_runtimes or None,
                        has_split_episode_group=has_split_group,
                    )

                    shadow_diff: dict[str, Any] | None = None
                    if pt_mode in ("shadow", "legacy"):
                        leg_res = legacy_analyze_pt_for_shadow(
                            pt_payload,
                            season_number=snum,
                            tmdb_episodes=tmdb_ep,
                            douban_episodes=douban_ep,
                        )
                        shadow_diff = {
                            "mode": pt_mode,
                            "legacy_confirmed": leg_res.get("confirmed_episodes"),
                            "legacy_tentative": leg_res.get("tentative_episodes"),
                            "v2_confirmed": v2_analysis.get("confirmed_episodes"),
                            "v2_tentative": v2_analysis.get("tentative_episodes"),
                            "v2_reason": v2_analysis.get("needs_recheck_reason") or v2_analysis.get("pt_status"),
                        }
                        if pt_mode == "shadow" or pt_mode == "legacy":
                            pt_analysis = {
                                **v2_analysis,
                                "confirmed_episodes": leg_res.get("confirmed_episodes"),
                                "tentative_episodes": leg_res.get("tentative_episodes"),
                                "verified_episodes": leg_res.get("confirmed_episodes") or leg_res.get("tentative_episodes"),
                                "pt_status": str(leg_res.get("pt_status") or v2_analysis.get("pt_status") or "inconclusive"),
                                "needs_recheck": leg_res.get("confirmed_episodes") is None,
                                "_shadow_v2": shadow_diff,
                            }
                        else:
                            pt_analysis = v2_analysis
                    else:
                        pt_analysis = v2_analysis

                    pt_st = str(pt_analysis.get("pt_status") or "")
                    is_transient_unavailable = pt_st in (
                        "timeout",
                        "pending_202",
                        "error",
                        "not_configured",
                        "not_requested",
                    )
                    reason_code = str(pt_analysis.get("needs_recheck_reason") or pt_st or "")
                    has_counter_evidence = (
                        reason_code in ("higher_regular_episode", "future_episode_conflict", "out_of_range", "edition_mismatch", "consensus_conflict")
                        or (prev_total_ep is not None and prev_total_ep not in distinct_all_cands)
                        or (prev_total_ep is not None and max_known_ep > prev_total_ep)
                    )

                    last_confirmed_ep = prev_ev.get("last_confirmed_episodes")
                    last_confirmed_at = prev_ev.get("last_confirmed_at")
                    if prev_was_pt_confirmed and last_confirmed_ep is None:
                        last_confirmed_ep = prev_total_ep
                        last_confirmed_at = prev_ev.get("checked_at") or now_utc_iso

                    previous_confirmed_archive = prev_ev.get("previous_confirmed")

                    if pt_analysis.get("confirmed_episodes"):
                        adopted = int(pt_analysis["confirmed_episodes"])
                        season.total_episodes = adopted
                        season.adjudication_source = "mediaflow_pt_verified"
                        confirmed_at_val = (
                            last_confirmed_at
                            if prev_was_pt_confirmed and prev_total_ep == adopted and last_confirmed_at
                            else now_utc_iso
                        )
                        season.pt_evidence = {
                            "tmdb": tmdb_ep,
                            "douban": douban_ep,
                            **({k: v for k, v in extra_cands.items()}),
                            **pt_analysis,
                            "confirmed_episodes": adopted,
                            "tentative_episodes": None,
                            "last_confirmed_episodes": adopted,
                            "last_confirmed_at": confirmed_at_val,
                            "previous_confirmed": previous_confirmed_archive,
                            "last_fetch_status": pt_st,
                            "next_recheck_at": None,
                            "decision_history": _record_transition("mediaflow_pt_verified", adopted, "complete_pack_consensus"),
                            "dispute_context": _build_dispute_context("mediaflow_pt_verified", "complete_pack_consensus"),
                        }
                        summary_notes.append(f"S{snum}: {pt_analysis['reason']}")
                    elif prev_was_pt_confirmed and (
                        is_transient_unavailable
                        or (
                            dispute_inputs_unchanged
                            and prev_ev.get("rule_version") == PT_RULE_VERSION
                            and not prev_ev.get("needs_recheck")
                            and pt_st not in ("recheck_after_unlock",)
                        )
                    ) and not has_counter_evidence:
                        # 旧确认遇暂时超时/202/未请求且无实质反证：保留已确认值与时间；若输入指纹完全未变且非显式瞬时错误则稳态复用不重开
                        need_retry = pt_st in ("timeout", "pending_202", "error")
                        if need_retry:
                            needs_recheck = True
                        season.total_episodes = prev_total_ep
                        season.adjudication_source = "mediaflow_pt_verified"
                        season.pt_evidence = {
                            **prev_ev,
                            "rule_version": PT_RULE_VERSION,
                            "tmdb": tmdb_ep,
                            "douban": douban_ep,
                            "confirmed_episodes": prev_total_ep,
                            "tentative_episodes": None,
                            "evidence_level": "confirmed_complete_pack",
                            "last_confirmed_episodes": prev_total_ep,
                            "last_confirmed_at": last_confirmed_at,
                            "last_fetch_status": pt_st,
                            "needs_recheck": need_retry,
                            "needs_recheck_reason": f"pt_reverify_{pt_st}" if need_retry else "",
                            "next_recheck_at": next_recheck_iso if need_retry else None,
                            "decision_history": _record_transition("mediaflow_pt_verified", prev_total_ep, f"keep_confirmed_on_{pt_st}"),
                            "dispute_context": _build_dispute_context("mediaflow_pt_verified", f"keep_confirmed_on_{pt_st}"),
                        }
                        if shadow_diff:
                            season.pt_evidence["_shadow_v2"] = shadow_diff
                        summary_notes.append(
                            f"S{snum}: 沿用既有 PT 确认({prev_total_ep}集)，本轮取证状态({pt_st})"
                            + ("，已登记取证复验" if need_retry else "")
                        )
                    else:
                        if prev_was_pt_confirmed and has_counter_evidence:
                            previous_confirmed_archive = {
                                "episodes": prev_total_ep,
                                "confirmed_at": last_confirmed_at,
                                "invalidated_reason": reason_code or "counter_evidence",
                            }

                        if reason_code == "out_of_range":
                            # 全部上游候选均已被更高同版正片排除：保留上次显示值并标冲突，若无旧值遵循空值契约不凭空造数
                            adopted_out = prev_total_ep
                            season.total_episodes = adopted_out
                            season.adjudication_source = "auto_priority_recheck"
                            needs_recheck = True
                            season.pt_evidence = {
                                "tmdb": tmdb_ep,
                                "douban": douban_ep,
                                **({k: v for k, v in extra_cands.items()}),
                                **pt_analysis,
                                "confirmed_episodes": None,
                                "tentative_episodes": adopted_out,
                                "previous_confirmed": previous_confirmed_archive,
                                "last_fetch_status": pt_st,
                                "next_recheck_at": next_recheck_iso,
                                "decision_history": _record_transition("auto_priority_recheck", adopted_out, "out_of_range"),
                                "dispute_context": _build_dispute_context("auto_priority_recheck", "out_of_range"),
                            }
                            summary_notes.append(f"S{snum}: {pt_analysis['reason']}")
                        elif pt_analysis.get("tentative_episodes"):
                            adopted = int(pt_analysis["tentative_episodes"])
                            season.total_episodes = adopted
                            season.adjudication_source = "mediaflow_pt_tentative_lower_bound"
                            needs_recheck = True
                            season.pt_evidence = {
                                "tmdb": tmdb_ep,
                                "douban": douban_ep,
                                **({k: v for k, v in extra_cands.items()}),
                                **pt_analysis,
                                "confirmed_episodes": None,
                                "tentative_episodes": adopted,
                                "previous_confirmed": previous_confirmed_archive,
                                "last_fetch_status": pt_st,
                                "next_recheck_at": next_recheck_iso,
                                "decision_history": _record_transition(
                                    "mediaflow_pt_tentative_lower_bound",
                                    adopted,
                                    reason_code or "observed_lower_bound",
                                ),
                                "dispute_context": _build_dispute_context(
                                    "mediaflow_pt_tentative_lower_bound",
                                    reason_code or "observed_lower_bound",
                                ),
                            }
                            summary_notes.append(f"S{snum}: {pt_analysis['reason']}")
                        else:
                            # 未排除任何候选：优先沿用仍在有效候选集合内且无反证的既有自动裁决结果；首次或刚解锁则按品类来源优先级暂用
                            valid_remaining = {c for c in distinct_all_cands if c >= max_known_ep}
                            if (
                                prev_total_ep is not None
                                and pt_st != "recheck_after_unlock"
                                and prev_total_ep in valid_remaining
                                and not has_counter_evidence
                            ):
                                chosen = prev_total_ep
                            else:
                                chosen = None
                                for pref in ep_fallback_order:
                                    if pref in candidates and candidates[pref] in valid_remaining:
                                        chosen = candidates[pref]
                                        break
                                if chosen is None:
                                    for pref in ep_fallback_order:
                                        if pref in candidates:
                                            chosen = candidates[pref]
                                            break
                            adopted_fb = chosen if chosen is not None else douban_ep
                            season.total_episodes = adopted_fb
                            season.adjudication_source = "auto_priority_recheck"
                            needs_recheck = True
                            season.pt_evidence = {
                                "tmdb": tmdb_ep,
                                "douban": douban_ep,
                                **({k: v for k, v in extra_cands.items()}),
                                **pt_analysis,
                                "confirmed_episodes": None,
                                "tentative_episodes": adopted_fb,
                                "previous_confirmed": previous_confirmed_archive,
                                "last_fetch_status": pt_st,
                                "next_recheck_at": next_recheck_iso,
                                "decision_history": _record_transition(
                                    "auto_priority_recheck",
                                    adopted_fb,
                                    reason_code or "insufficient_evidence",
                                ),
                                "dispute_context": _build_dispute_context(
                                    "auto_priority_recheck",
                                    reason_code or "insufficient_evidence",
                                ),
                            }
                            summary_notes.append(
                                f"S{snum}: TMDB({tmdb_ep})与豆瓣({douban_ep})暂不一致({reason_code or pt_st})，"
                                f"已暂采纳 {season.total_episodes} 集并排入周期自动重抓对齐"
                            )
            elif candidates:
                for pref in ep_fallback_order:
                    if pref in candidates:
                        c_val = candidates[pref]
                        if max_known_ep > c_val:
                            season.total_episodes = max(prev_total_ep or 0, c_val) or None
                            season.adjudication_source = "auto_priority_recheck"
                            needs_recheck = True
                            season.pt_evidence = {
                                "rule_version": PT_RULE_VERSION,
                                "pt_status": "out_of_range",
                                "evidence_level": "conflict",
                                "confirmed_episodes": None,
                                "tentative_episodes": season.total_episodes,
                                "observed_max_episode": max(aired_reg_nums) if aired_reg_nums else 0,
                                "needs_recheck": True,
                                "needs_recheck_reason": "out_of_range",
                                "next_recheck_at": next_recheck_iso,
                                "dispute_context": _build_dispute_context("auto_priority_recheck", "out_of_range"),
                            }
                        else:
                            season.total_episodes = c_val
                            season.adjudication_source = f"single_{pref}"
                            season.pt_evidence = {
                                "rule_version": PT_RULE_VERSION,
                                "pt_status": "single_authority",
                                "evidence_level": "single_source",
                                "confirmed_episodes": None,
                                "tentative_episodes": c_val,
                                "observed_max_episode": max(aired_reg_nums) if aired_reg_nums else 0,
                                "needs_recheck": False,
                                "needs_recheck_reason": "",
                                "next_recheck_at": None,
                                "dispute_context": _build_dispute_context(f"single_{pref}", "single_authority"),
                            }
                        break

            # 合并保留或更新单季快照完整性与最后完整同步时间（跳过稳定季绝不伪造 complete=true 或清除历史失败）
            comp_info = dict(prev_completeness) if isinstance(prev_completeness, dict) else {}
            if season_completeness and snum in season_completeness:
                sc = season_completeness[snum]
                if not sc.get("skipped_stable"):
                    if "complete" in sc:
                        comp_info["complete"] = bool(sc["complete"])
                    if "failed_sources" in sc:
                        comp_info["failed_sources"] = list(sc.get("failed_sources") or [])
                    if sc.get("last_complete_sync_at"):
                        comp_info["last_complete_sync_at"] = sc["last_complete_sync_at"]
                    if "tmdb_overview_sig" in sc:
                        comp_info["tmdb_overview_sig"] = sc["tmdb_overview_sig"]
            if comp_info:
                ev_copy = dict(season.pt_evidence or {})
                ev_copy["_completeness"] = comp_info
                season.pt_evidence = ev_copy

        await recalculate_season_aggregates(session, work, season)
        # 在季播期汇总后同步更新 dispute_context.broadcast_status 与 input_fingerprint，消除新建季首轮 unknown -> airing 的假变动
        if snum > 0 and isinstance(season.pt_evidence, dict) and isinstance(season.pt_evidence.get("dispute_context"), dict):
            ev_sync = dict(season.pt_evidence)
            dctx_sync = dict(ev_sync["dispute_context"])
            post_bs = str(season.season_broadcast_status or work.work_status or "")
            if dctx_sync.get("broadcast_status") != post_bs:
                dctx_sync["broadcast_status"] = post_bs
                dctx_sync["input_fingerprint"] = hashlib.sha256(
                    json.dumps(
                        {
                            "binding_gen": dctx_sync.get("binding_gen", ""),
                            "candidates": dctx_sync.get("sources_episodes") or {},
                            "max_aired_reg": int(dctx_sync.get("aired_max_episode") or 0),
                            "max_future_reg": int(dctx_sync.get("future_max_episode") or 0),
                            "broadcast_status": post_bs,
                            "manual_locked": bool(dctx_sync.get("manual_locked")),
                        },
                        sort_keys=True,
                    ).encode("utf-8")
                ).hexdigest()[:24]
                ev_sync["dispute_context"] = dctx_sync
                season.pt_evidence = ev_sync

    if work.media_type == "movie":
        work.needs_recheck = False
        work.adjudication_summary = "电影多源元数据已自动融合"
    else:
        work.needs_recheck = needs_recheck
        work.adjudication_summary = "；".join(summary_notes) if summary_notes else "多源数据已自动对齐采纳"

    return {
        "category_group": work.category_group,
        "sub_category": work.sub_category,
        "needs_recheck": work.needs_recheck,
        "adjudication_summary": work.adjudication_summary,
    }


async def _fuse_season_episodes(
    *,
    session: AsyncSession,
    work: Work,
    season_number: int,
    s_snaps: dict[str, dict[str, Any]],
    profile: str,
) -> None:
    tmdb_eps = {int(e["episode_number"]): e for e in ((s_snaps.get("tmdb") or {}).get("episodes") or []) if e.get("episode_number")}
    bgm_eps = {int(e["episode_number"]): e for e in ((s_snaps.get("bangumi") or {}).get("episodes") or []) if e.get("episode_number")}

    all_ep_nums = sorted(set(tmdb_eps.keys()) | set(bgm_eps.keys()))
    if not all_ep_nums:
        return

    existing_map = {
        e.episode_number: e
        for e in (
            await session.scalars(
                select(Episode).where(Episode.work_id == work.id, Episode.season_number == season_number)
            )
        ).all()
    }

    for ep_num in all_ep_nums:
        ep = existing_map.get(ep_num)
        if ep is None:
            ep = Episode(work_id=work.id, season_number=season_number, episode_number=ep_num)
            session.add(ep)
            existing_map[ep_num] = ep

        elocks = ep.field_locks or {}
        te = tmdb_eps.get(ep_num) or {}
        be = bgm_eps.get(ep_num) or {}

        if not _is_locked(elocks, "episode_title"):
            t_title = to_simplified(str(te.get("episode_title") or "").strip())
            b_title = to_simplified(str(be.get("episode_title") or "").strip())
            ordered_titles = [b_title, t_title] if profile == "anime" else [t_title, b_title]
            chosen_ep_title = ""
            for cand_t in ordered_titles:
                if cand_t and not _EP_PLACEHOLDER_RE.match(cand_t) and not contains_japanese_kana(cand_t):
                    chosen_ep_title = cand_t
                    break
            if not chosen_ep_title:
                for cand_t in ordered_titles:
                    if cand_t and not _EP_PLACEHOLDER_RE.match(cand_t):
                        chosen_ep_title = cand_t
                        break
            if not chosen_ep_title:
                chosen_ep_title = next((x for x in ordered_titles if x), "")
            if chosen_ep_title:
                ep.episode_title = chosen_ep_title

        if not _is_locked(elocks, "episode_en_title"):
            en_title = te.get("episode_en_title") or be.get("episode_en_title")
            if en_title:
                ep.episode_en_title = str(en_title).strip()

        # R3：将日期、精确时间与精度作为同一播出计划融合；日期锁或时间锁任一开启均阻止旧源时间戳/日期写回
        date_locked = _is_locked(elocks, "episode_air_date")
        ts_locked = _is_locked(elocks, "episode_air_timestamp")
        if not date_locked and not ts_locked:
            ts_raw = (
                (be.get("episode_air_timestamp") or te.get("episode_air_timestamp"))
                if profile == "anime"
                else (te.get("episode_air_timestamp") or be.get("episode_air_timestamp"))
            )
            parsed_ts = parse_datetime_cst(ts_raw)
            air_raw = te.get("episode_air_date") or be.get("episode_air_date")
            parsed_date = parse_date_safe(air_raw)

            if parsed_ts is not None:
                ts_cst = to_cst_datetime(parsed_ts)
                ep.episode_air_timestamp = parsed_ts
                ep.episode_air_date = ts_cst.date() if ts_cst is not None else parsed_date
                ep.episode_air_time_precision = "exact"
            elif parsed_date is not None:
                ep.episode_air_date = parsed_date
                if ep.episode_air_timestamp is not None:
                    cur_ts_cst = to_cst_datetime(ep.episode_air_timestamp)
                    if cur_ts_cst is None or cur_ts_cst.date() != parsed_date:
                        ep.episode_air_timestamp = None
                ep.episode_air_time_precision = "exact" if ep.episode_air_timestamp is not None else "date"
            else:
                ep.episode_air_time_precision = (
                    "exact"
                    if ep.episode_air_timestamp is not None
                    else ("date" if ep.episode_air_date is not None else "none")
                )
        else:
            # 播出计划已人工锁定：仅保持精度标记与当前人工值一致，绝不被上游旧时间或旧日期覆盖
            ep.episode_air_time_precision = (
                "exact"
                if ep.episode_air_timestamp is not None
                else ("date" if ep.episode_air_date is not None else "none")
            )

        reg_locked = _is_locked(elocks, "is_regular")
        type_locked = _is_locked(elocks, "episode_type")
        if not (reg_locked and type_locked):
            if profile == "anime" and "is_regular" in be:
                cand_is_regular = bool(be["is_regular"])
                cand_episode_type = str(be.get("episode_type") or ("standard" if cand_is_regular else "special"))
            elif "is_regular" in te:
                cand_is_regular = bool(te["is_regular"])
                cand_episode_type = str(te.get("episode_type") or ("standard" if cand_is_regular else "trailer"))
            else:
                cand_is_regular, cand_episode_type = classify_episode_regularity(
                    ep_num, ep.episode_title, ep.episode_en_title, season_number=season_number
                )

            regular_types = {"standard", "finale"}
            non_regular_types = {"special", "trailer"}
            if not reg_locked and not type_locked:
                ep.is_regular = cand_is_regular
                ep.episode_type = cand_episode_type
            elif type_locked and not reg_locked:
                if ep.episode_type in regular_types:
                    ep.is_regular = True
                elif ep.episode_type in non_regular_types:
                    ep.is_regular = False
                else:
                    ep.is_regular = cand_is_regular
            elif reg_locked and not type_locked:
                if ep.is_regular:
                    if cand_episode_type in regular_types:
                        ep.episode_type = cand_episode_type
                    elif ep.episode_type not in regular_types:
                        ep.episode_type = "standard"
                else:
                    if cand_episode_type in non_regular_types:
                        ep.episode_type = cand_episode_type
                    elif ep.episode_type not in non_regular_types:
                        ep.episode_type = "special" if season_number == 0 else "trailer"

        if not _is_locked(elocks, "episode_overview"):
            t_ov = to_simplified(str(te.get("episode_overview") or "").strip())
            b_ov = to_simplified(str(be.get("episode_overview") or "").strip())
            ordered_ovs = [b_ov, t_ov] if profile == "anime" else [t_ov, b_ov]
            chosen_ep_ov = next(
                (x for x in ordered_ovs if x and not contains_japanese_kana(x) and has_cjk_ideographs(x)),
                "",
            ) or next((x for x in ordered_ovs if x), "")
            if chosen_ep_ov:
                ep.episode_overview = chosen_ep_ov

        if not _is_locked(elocks, "episode_runtime"):
            rt = te.get("episode_runtime") or be.get("episode_runtime")
            if rt:
                ep.episode_runtime = int(rt)


def _fuse_multi_source_credits(profile: str, work_snaps: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """
    跨源演职员智能融合：
    1. 构建跨源人物字典，自动将 TMDB、豆瓣、Bangumi 的同一人物对齐合并（汇总三端 ID、标准简体中文名、原名与高清头像）；
    2. 导演、编剧、主演/声优三槽独立择优补齐，解决动漫采用 Bangumi 声优表时丢失导演与编剧的问题；
    3. 同一槽位内按人物去重并合并多角色名。
    """
    active_credit_srcs = ("tmdb", "douban", "bangumi") if profile == "anime" else ("tmdb", "douban")
    src_lists: dict[str, list[dict[str, Any]]] = {
        src: (list((work_snaps.get(src) or {}).get("credits") or []) if src in active_credit_srcs else [])
        for src in ("tmdb", "douban", "bangumi")
    }
    if not any(src_lists.values()):
        return []

    # 1. 建立跨源人物富化池（支持中日异体字与同剧中文名<->英文拼音如 孟婕<->Jie Meng 自动对齐）
    enrichment_pool: dict[str, dict[str, Any]] = {}

    def _all_lookup_keys(nm: str, orig: str) -> list[str]:
        base = {_canon_person_key(nm), _canon_person_key(orig)}
        if profile in ("cn_show", "global_show"):
            base |= _person_pinyin_keys(nm)
            base |= _person_pinyin_keys(orig)
        return [k for k in base if k]

    def _register_pool(item: dict[str, Any]) -> None:
        nm = to_simplified(str(item.get("name") or "")).strip()
        orig = str(item.get("original_name") or "").strip()
        keys = _all_lookup_keys(nm, orig)
        if not keys:
            return
        meta = None
        for k in keys:
            if k in enrichment_pool:
                meta = enrichment_pool[k]
                break
        if meta is None:
            meta = {
                "canon_id": keys[0],
                "tmdb_person_id": None,
                "bangumi_person_id": None,
                "douban_person_id": None,
                "name": nm,
                "original_name": orig,
                "avatar_source_url": None,
                "zh_role_hint": "",
            }
        if item.get("tmdb_person_id") and not meta["tmdb_person_id"]:
            meta["tmdb_person_id"] = int(item["tmdb_person_id"])
        if item.get("bangumi_person_id") and not meta["bangumi_person_id"]:
            meta["bangumi_person_id"] = int(item["bangumi_person_id"])
        if item.get("douban_person_id") and not meta["douban_person_id"]:
            meta["douban_person_id"] = str(item["douban_person_id"])
        if _is_better_chinese_person_name(nm, meta["name"]):
            meta["name"] = nm
            meta["canon_id"] = _canon_person_key(nm) or meta["canon_id"]
        if orig and (not meta["original_name"] or (contains_japanese_kana(orig) and not contains_japanese_kana(meta["original_name"]))):
            meta["original_name"] = orig
        elif not meta["original_name"] and nm and not has_cjk_ideographs(nm):
            meta["original_name"] = nm
        av = item.get("avatar_source_url") or item.get("role_avatar_url")
        if av and (not meta["avatar_source_url"] or ("tmdb.org" in str(av) and "tmdb.org" not in str(meta["avatar_source_url"]))):
            meta["avatar_source_url"] = av
        role_cand = to_simplified(str(item.get("role_name") or "")).strip()
        if (
            item.get("credit_type") == "cast"
            and role_cand
            and has_cjk_ideographs(role_cand)
            and not contains_japanese_kana(role_cand)
            and not meta["zh_role_hint"]
        ):
            meta["zh_role_hint"] = role_cand
        for k in keys:
            enrichment_pool[k] = meta

    for reg_src in ("douban", "tmdb", "bangumi"):
        for it in src_lists[reg_src]:
            _register_pool(it)

    if profile == "anime":
        dir_order = ("douban", "tmdb", "bangumi")
        wri_order = ("douban", "tmdb", "bangumi")
        cast_order = ("bangumi", "douban", "tmdb")
        dir_primary_only = False
        wri_primary_only = False
        cast_primary_only = True
    elif profile == "cn_show":
        # 华语影视以豆瓣导演/编剧/主演完整中文名单与番位为第一权威，TMDB 负责跨源 ID 与高清头像富化及缺省兜底
        dir_order = ("douban", "tmdb")
        wri_order = ("douban", "tmdb")
        cast_order = ("douban", "tmdb")
        dir_primary_only = True
        wri_primary_only = True
        cast_primary_only = True
    else:
        dir_order = ("douban", "tmdb")
        wri_order = ("douban", "tmdb")
        cast_order = ("tmdb", "douban")
        dir_primary_only = False
        wri_primary_only = False
        cast_primary_only = True

    def _collect_slot(ctype: str, order: tuple[str, ...], limit: int, primary_only_if_nonempty: bool = False) -> list[dict[str, Any]]:
        slot_map: dict[str, dict[str, Any]] = {}
        for src in order:
            items = [x for x in src_lists[src] if (x.get("credit_type") or "cast") == ctype]
            if not items:
                continue
            for it in items:
                nm = to_simplified(str(it.get("name") or "")).strip()
                orig = str(it.get("original_name") or "").strip()
                lkeys = _all_lookup_keys(nm, orig)
                if not lkeys:
                    continue
                enriched: dict[str, Any] = {}
                for lk in lkeys:
                    if lk in enrichment_pool:
                        enriched = enrichment_pool[lk]
                        break
                slot_id = str(enriched.get("canon_id") or _canon_person_key(nm) or lkeys[0])
                final_name = enriched.get("name") or nm
                final_orig = enriched.get("original_name") or orig
                role_val = to_simplified(str(it.get("role_name") or "")).strip()
                if ctype == "cast" and (not role_val or not has_cjk_ideographs(role_val) or contains_japanese_kana(role_val)) and enriched.get("zh_role_hint"):
                    role_val = enriched["zh_role_hint"]

                if slot_id in slot_map:
                    existing_r = slot_map[slot_id]["role_name"]
                    if role_val and role_val not in existing_r.split(" / ") and ctype == "cast":
                        slot_map[slot_id]["role_name"] = f"{existing_r} / {role_val}" if existing_r else role_val
                elif len(slot_map) < limit:
                    slot_map[slot_id] = {
                        "tmdb_person_id": it.get("tmdb_person_id") or enriched.get("tmdb_person_id"),
                        "bangumi_person_id": it.get("bangumi_person_id") or enriched.get("bangumi_person_id"),
                        "douban_person_id": it.get("douban_person_id") or enriched.get("douban_person_id"),
                        "name": final_name,
                        "original_name": final_orig,
                        "role_name": role_val,
                        "avatar_source_url": enriched.get("avatar_source_url") or it.get("avatar_source_url") or it.get("role_avatar_url"),
                        "credit_type": ctype,
                    }
            if primary_only_if_nonempty and slot_map:
                break
        return list(slot_map.values())

    directors = _collect_slot("director", dir_order, limit=8, primary_only_if_nonempty=dir_primary_only)
    writers = _collect_slot("writer", wri_order, limit=8, primary_only_if_nonempty=wri_primary_only)
    casts = _collect_slot("cast", cast_order, limit=36, primary_only_if_nonempty=cast_primary_only)

    merged = directors + writers + casts
    for idx, entry in enumerate(merged):
        entry["display_order"] = idx
    return merged


async def _replace_work_credits(session: AsyncSession, work_id: int, credits_data: list[dict[str, Any]]) -> None:
    """批量匹配人物 ID + 按差异增量更新演职员关联（消除逐人查库与整表删除重建）"""
    slice_data = credits_data[:55]
    if not slice_data:
        return

    # 1. 收集所有外部人物 ID 与规范化名称，一次性批量读取候选 Person
    tmdb_ids: set[int] = set()
    bgm_ids: set[int] = set()
    db_ids: set[str] = set()
    name_variants_all: set[str] = set()

    prepared: list[dict[str, Any]] = []
    for item in slice_data:
        name = to_simplified((item.get("name") or "").strip())
        if not name:
            continue
        orig_name = (item.get("original_name") or "").strip()
        tmdb_pid = int(item["tmdb_person_id"]) if item.get("tmdb_person_id") else None
        bgm_pid = int(item["bangumi_person_id"]) if item.get("bangumi_person_id") else None
        db_pid = str(item["douban_person_id"]).strip() if item.get("douban_person_id") else None
        if tmdb_pid:
            tmdb_ids.add(tmdb_pid)
        if bgm_pid:
            bgm_ids.add(bgm_pid)
        if db_pid:
            db_ids.add(db_pid)
        name_variants_all.add(name)
        if orig_name:
            name_variants_all.add(orig_name)
            name_variants_all.add(to_simplified(orig_name))
        prepared.append({
            "name": name,
            "orig_name": orig_name,
            "tmdb_pid": tmdb_pid,
            "bgm_pid": bgm_pid,
            "db_pid": db_pid,
            "avatar_src": item.get("avatar_source_url") or item.get("role_avatar_url"),
            "credit_type": item.get("credit_type") or "cast",
            "role_name": (item.get("role_name") or "").strip(),
            "display_order": int(item.get("display_order") or 0),
        })

    if not prepared:
        return

    or_conds: list[Any] = []
    if tmdb_ids:
        or_conds.append(Person.tmdb_person_id.in_(tmdb_ids))
    if bgm_ids:
        or_conds.append(Person.bangumi_person_id.in_(bgm_ids))
    if db_ids:
        or_conds.append(Person.douban_person_id.in_(db_ids))
    if name_variants_all:
        or_conds.append(Person.name.in_(name_variants_all))
        or_conds.append(Person.original_name.in_(name_variants_all))

    loaded_people = list((await session.scalars(select(Person).where(or_(*or_conds)))).all()) if or_conds else []

    by_tmdb: dict[int, Person] = {}
    by_bgm: dict[int, Person] = {}
    by_db: dict[str, Person] = {}
    by_canon_name: dict[str, list[Person]] = {}

    def _index_person(p: Person) -> None:
        if p.tmdb_person_id:
            by_tmdb[p.tmdb_person_id] = p
        if p.bangumi_person_id:
            by_bgm[p.bangumi_person_id] = p
        if p.douban_person_id:
            by_db[p.douban_person_id] = p
        ck = _canon_person_key(p.name)
        if ck:
            lst = by_canon_name.setdefault(ck, [])
            if p not in lst:
                lst.append(p)
        if p.original_name:
            ock = _canon_person_key(p.original_name)
            if ock:
                lst2 = by_canon_name.setdefault(ock, [])
                if p not in lst2:
                    lst2.append(p)

    for p in loaded_people:
        _index_person(p)

    # 2. 解析目标演职员槽位并仅在必要时创建/补全 Person
    desired_slots: dict[tuple[str, int], dict[str, Any]] = {}
    for entry in prepared:
        name = entry["name"]
        orig_name = entry["orig_name"]
        tmdb_pid = entry["tmdb_pid"]
        bgm_pid = entry["bgm_pid"]
        db_pid = entry["db_pid"]

        person: Person | None = None
        if tmdb_pid and tmdb_pid in by_tmdb:
            person = by_tmdb[tmdb_pid]
        if person is None and bgm_pid and bgm_pid in by_bgm:
            person = by_bgm[bgm_pid]
        if person is None and db_pid and db_pid in by_db:
            person = by_db[db_pid]

        if person is None:
            cand_keys = [_canon_person_key(name)]
            if orig_name:
                cand_keys.append(_canon_person_key(orig_name))
            cands: list[Person] = []
            for ck in cand_keys:
                if ck and ck in by_canon_name:
                    cands.extend(by_canon_name[ck])
            for cand in cands:
                if tmdb_pid and cand.tmdb_person_id and cand.tmdb_person_id != tmdb_pid:
                    continue
                if bgm_pid and cand.bangumi_person_id and cand.bangumi_person_id != bgm_pid:
                    continue
                if db_pid and cand.douban_person_id and cand.douban_person_id != db_pid:
                    continue
                person = cand
                break

        avatar_src = entry["avatar_src"]
        if person is None:
            person = Person(
                tmdb_person_id=tmdb_pid,
                bangumi_person_id=bgm_pid,
                douban_person_id=db_pid,
                name=name,
                original_name=orig_name,
                avatar_source_url=avatar_src,
            )
            session.add(person)
            await session.flush()
            _index_person(person)
        else:
            if tmdb_pid and not person.tmdb_person_id and tmdb_pid not in by_tmdb:
                person.tmdb_person_id = tmdb_pid
                by_tmdb[tmdb_pid] = person
            if bgm_pid and not person.bangumi_person_id and bgm_pid not in by_bgm:
                person.bangumi_person_id = bgm_pid
                by_bgm[bgm_pid] = person
            if db_pid and not person.douban_person_id and db_pid not in by_db:
                person.douban_person_id = db_pid
                by_db[db_pid] = person
            if _is_better_chinese_person_name(name, person.name):
                person.name = name
            if orig_name and not person.original_name:
                person.original_name = orig_name
            if avatar_src and not person.avatar_source_url:
                person.avatar_source_url = avatar_src

        ctype = entry["credit_type"]
        rname = entry["role_name"]
        slot_key = (ctype, int(person.id))
        if slot_key in desired_slots:
            prev_r = desired_slots[slot_key]["role_name"]
            if rname and rname not in prev_r.split(" / ") and ctype == "cast":
                desired_slots[slot_key]["role_name"] = f"{prev_r} / {rname}" if prev_r else rname
            continue
        desired_slots[slot_key] = {
            "person_id": int(person.id),
            "credit_type": ctype,
            "role_name": rname,
            "display_order": entry["display_order"],
        }

    # 3. 与当前 work_credits 按差异更新（避免无变更时删表重建）
    existing_credits = list((await session.scalars(select(WorkCredit).where(WorkCredit.work_id == work_id))).all())
    existing_map: dict[tuple[str, int], WorkCredit] = {}
    to_delete_ids: list[int] = []
    for ec in existing_credits:
        key = (ec.credit_type, int(ec.person_id))
        if key in existing_map or key not in desired_slots:
            to_delete_ids.append(int(ec.id))
        else:
            existing_map[key] = ec

    if to_delete_ids:
        await session.execute(delete(WorkCredit).where(WorkCredit.id.in_(to_delete_ids)))

    for slot_key, target in desired_slots.items():
        ec = existing_map.get(slot_key)
        if ec is None:
            session.add(
                WorkCredit(
                    work_id=work_id,
                    person_id=target["person_id"],
                    credit_type=target["credit_type"],
                    role_name=target["role_name"],
                    display_order=target["display_order"],
                )
            )
        else:
            if ec.role_name != target["role_name"]:
                ec.role_name = target["role_name"]
            if ec.display_order != target["display_order"]:
                ec.display_order = target["display_order"]


async def _sync_episode_groups(session: AsyncSession, work_id: int, groups: list[dict[str, Any]]) -> None:
    for g in groups:
        gid = str(g.get("group_id") or "")
        if not gid:
            continue
        existing = await session.scalar(
            select(WorkEpisodeGroup).where(WorkEpisodeGroup.work_id == work_id, WorkEpisodeGroup.group_id == gid)
        )
        if existing is None:
            session.add(
                WorkEpisodeGroup(
                    work_id=work_id,
                    group_id=gid,
                    group_name=g.get("group_name") or "",
                    group_type=g.get("group_type") or "digital",
                    episode_count=int(g.get("episode_count") or 0),
                    group_count=int(g.get("group_count") or 0),
                    groups_data=g.get("groups_data") or [],
                )
            )
        else:
            existing.group_name = g.get("group_name") or existing.group_name
            existing.episode_count = int(g.get("episode_count") or 0)
            existing.group_count = int(g.get("group_count") or 0)
            existing.groups_data = g.get("groups_data") or existing.groups_data


def compute_next_check_at(work: Work, seasons: list[Season], scheduler_cfg: dict[str, Any]) -> datetime:
    """四级定时追更与分歧自动复核下次调度时间计算（含确定性错峰抖动，防止到期齐刷刷拥堵）"""
    now = datetime.now(timezone.utc)
    airing_h = int(scheduler_cfg.get("airing_interval_hours", 6))
    recheck_h = int(scheduler_cfg.get("recheck_interval_hours", 12))
    upcoming_h = int(scheduler_cfg.get("upcoming_interval_hours", 12))
    ended_d = int(scheduler_cfg.get("ended_refresh_days", 45))

    # 基于 tmdb_id 的确定性错峰偏移（0~25 分钟），避免大批量同批入库作品同时到期
    stagger_minutes = (int(work.tmdb_id or 0) * 7) % 25
    stagger = timedelta(minutes=stagger_minutes)

    statuses = {s.season_broadcast_status for s in seasons if s.season_number > 0}
    if "airing" in statuses or work.work_status == "returning":
        # 若最近一集即将播出，按精确播出时刻后 20 分钟安排一次及时校验
        next_air_candidates = [s.next_episode_air_date for s in seasons if s.season_number > 0 and s.next_episode_air_date]
        default_next = now + timedelta(hours=max(1, airing_h)) + stagger
        if next_air_candidates:
            earliest = min(next_air_candidates)
            if earliest.tzinfo is None:
                earliest = earliest.replace(tzinfo=timezone.utc)
            after_air = earliest.astimezone(timezone.utc) + timedelta(minutes=20)
            if now < after_air < default_next:
                return after_air
        return default_next
    if work.needs_recheck:
        return now + timedelta(hours=max(1, recheck_h)) + stagger
    if "upcoming" in statuses or work.work_status == "upcoming":
        return now + timedelta(hours=max(2, upcoming_h)) + stagger
    return now + timedelta(days=max(7, ended_d)) + timedelta(hours=stagger_minutes % 12)


async def audit_existing_pt_seasons(session: AsyncSession) -> dict[str, Any]:
    """
    只读存量 PT 集数裁决抽查与影子分类（任务书第 7 节）：
    将涉及 PT 确认或待确认的正片季划分为 keep（保留）、suspect（可疑）、needs_refetch（需重新取证）、locked_skip（锁定跳过），
    输出变更前后值及判定依据；缺少旧证据时绝不猜测历史事实，全程零数据库写操作。
    """
    rows = (
        await session.execute(
            select(Season, Work)
            .join(Work, Work.id == Season.work_id)
            .where(
                Work.is_demo.is_(False),
                Season.season_number >= 1,
            )
            .order_by(Work.id.asc(), Season.season_number.asc())
        )
    ).all()
    if not rows:
        return {
            "counts": {"keep": 0, "suspect": 0, "needs_refetch": 0, "locked_skip": 0},
            "items": [],
        }

    work_ids = sorted({int(w.id) for _, w in rows})
    eps_all = list(
        (
            await session.scalars(
                select(Episode).where(Episode.work_id.in_(work_ids), Episode.season_number >= 1)
            )
        ).all()
    )
    eps_by_ws: dict[tuple[int, int], list[Episode]] = {}
    for ep in eps_all:
        eps_by_ws.setdefault((int(ep.work_id), int(ep.season_number)), []).append(ep)

    today_d = today_cst()
    now_d = now_cst()
    eff_now = (
        datetime(today_d.year, today_d.month, today_d.day, now_d.hour, now_d.minute, now_d.second, tzinfo=TZ_CST)
        if now_d.date() != today_d
        else now_d
    )

    counts = {"keep": 0, "suspect": 0, "needs_refetch": 0, "locked_skip": 0}
    items: list[dict[str, Any]] = []

    for s, w in rows:
        is_locked = _is_locked(s.field_locks, "total_episodes")
        adj = str(s.adjudication_source or "")
        ev = s.pt_evidence if isinstance(s.pt_evidence, dict) else {}
        if not is_locked and adj not in (
            "mediaflow_pt_verified",
            "mediaflow_pt_tentative_lower_bound",
            "auto_priority_recheck",
        ):
            continue

        if is_locked:
            counts["locked_skip"] += 1
            items.append(
                {
                    "title": w.title,
                    "tmdb_id": int(w.tmdb_id),
                    "media_type": w.media_type,
                    "season_number": int(s.season_number),
                    "category": "locked_skip",
                    "before_episodes": s.total_episodes,
                    "proposed_episodes": s.total_episodes,
                    "before_source": adj,
                    "proposed_source": "manual_locked",
                    "basis": "manual_field_lock",
                }
            )
            continue

        tmdb_ep = ev.get("tmdb") if type(ev.get("tmdb")) is int and ev.get("tmdb") > 0 else None
        douban_ep = ev.get("douban") if type(ev.get("douban")) is int and ev.get("douban") > 0 else None
        samples = [str(x) for x in (ev.get("samples") or []) if isinstance(x, str) and x.strip()]

        s_eps = eps_by_ws.get((int(w.id), int(s.season_number)), [])
        aired_nums: list[int] = []
        future_nums: list[int] = []
        for ep in s_eps:
            if not ep.is_regular:
                continue
            ts_c = to_cst_datetime(ep.episode_air_timestamp)
            if ts_c is not None and ep.episode_air_date is not None and ts_c.date() != ep.episode_air_date:
                ts_c = None
            if ts_c is not None:
                (aired_nums if ts_c <= eff_now else future_nums).append(int(ep.episode_number))
            elif ep.episode_air_date is not None:
                (aired_nums if ep.episode_air_date <= today_d else future_nums).append(int(ep.episode_number))

        max_known = max([*aired_nums, *future_nums, 0])
        if adj == "mediaflow_pt_verified" and type(s.total_episodes) is int and max_known > s.total_episodes:
            counts["suspect"] += 1
            proposed = max(x for x in (tmdb_ep, douban_ep) if x is not None) if (tmdb_ep or douban_ep) else None
            items.append(
                {
                    "title": w.title,
                    "tmdb_id": int(w.tmdb_id),
                    "media_type": w.media_type,
                    "season_number": int(s.season_number),
                    "category": "suspect",
                    "before_episodes": s.total_episodes,
                    "proposed_episodes": proposed,
                    "before_source": adj,
                    "proposed_source": "mediaflow_pt_tentative_lower_bound" if proposed else "auto_priority_recheck",
                    "basis": "higher_regular_or_future_episode",
                }
            )
            continue

        if not tmdb_ep or not douban_ep or (not samples and ev.get("rule_version") != PT_RULE_VERSION):
            counts["needs_refetch"] += 1
            items.append(
                {
                    "title": w.title,
                    "tmdb_id": int(w.tmdb_id),
                    "media_type": w.media_type,
                    "season_number": int(s.season_number),
                    "category": "needs_refetch",
                    "before_episodes": s.total_episodes,
                    "proposed_episodes": s.total_episodes,
                    "before_source": adj,
                    "proposed_source": adj,
                    "basis": "missing_historical_raw_evidence",
                }
            )
            continue

        re_eval = analyze_pt_torrents_for_episodes(
            samples,
            season_number=int(s.season_number),
            tmdb_episodes=tmdb_ep,
            douban_episodes=douban_ep,
            aired_regular_episodes=aired_nums,
            scheduled_future_episodes=future_nums,
            work_title=w.title or "",
        )
        if adj == "mediaflow_pt_verified":
            if re_eval.get("confirmed_episodes") == s.total_episodes:
                counts["keep"] += 1
                cat = "keep"
                prop_ep = s.total_episodes
                prop_src = "mediaflow_pt_verified"
                basis = "verified_under_v2_rules"
            else:
                counts["suspect"] += 1
                cat = "suspect"
                prop_ep = re_eval.get("tentative_episodes") or tmdb_ep
                prop_src = (
                    "mediaflow_pt_tentative_lower_bound"
                    if re_eval.get("tentative_episodes")
                    else "auto_priority_recheck"
                )
                basis = str(re_eval.get("needs_recheck_reason") or "insufficient_evidence")
        else:
            counts["needs_refetch"] += 1
            cat = "needs_refetch"
            prop_ep = re_eval.get("confirmed_episodes") or re_eval.get("tentative_episodes") or s.total_episodes
            prop_src = (
                "mediaflow_pt_verified"
                if re_eval.get("confirmed_episodes")
                else ("mediaflow_pt_tentative_lower_bound" if re_eval.get("tentative_episodes") else "auto_priority_recheck")
            )
            basis = str(re_eval.get("needs_recheck_reason") or "pending_recheck")

        items.append(
            {
                "title": w.title,
                "tmdb_id": int(w.tmdb_id),
                "media_type": w.media_type,
                "season_number": int(s.season_number),
                "category": cat,
                "before_episodes": s.total_episodes,
                "proposed_episodes": prop_ep,
                "before_source": adj,
                "proposed_source": prop_src,
                "basis": basis,
            }
        )

    return {"counts": counts, "items": items}


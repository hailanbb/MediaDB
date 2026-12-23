from __future__ import annotations

import asyncio
from typing import Any

import httpx
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.text_utils import make_pinyin_tokens, to_simplified
from app.db.init_db import get_setting_value, set_setting_value
from app.db.models import ExternalLink, Person, SearchDocument, Work, WorkChangeLog, WorkCredit, utcnow


async def sync_search_document(session: AsyncSession, work: Work) -> None:
    """同步单部作品的本地多语种/繁简/拼音/演职员检索索引（Docker 模式若配 Meilisearch 则同步推送）"""
    titles = [work.title, work.original_title, work.en_title, *(work.aliases or [])]
    norm_titles = []
    pinyin_parts = []
    for t in titles:
        if not t:
            continue
        s = to_simplified(t)
        norm_titles.append(s.lower())
        norm_titles.append(t.strip().lower())
        py = make_pinyin_tokens(s)
        if py:
            pinyin_parts.append(py)

    credit_rows = (
        await session.execute(
            select(Person.name, Person.original_name, WorkCredit.role_name)
            .join(WorkCredit, WorkCredit.person_id == Person.id)
            .where(WorkCredit.work_id == work.id)
        )
    ).all()
    credit_tokens: list[str] = []
    for pname, porig, rname in credit_rows:
        for val in (pname, porig, rname):
            if val:
                credit_tokens.append(to_simplified(val).lower())

    ext_rows = list((await session.scalars(select(ExternalLink).where(ExternalLink.work_id == work.id))).all())
    for l in ext_rows:
        if l.external_id:
            credit_tokens.append(l.external_id.lower())

    title_norm = to_simplified(work.title).lower()
    all_titles_text = " | ".join(dict.fromkeys(x for x in norm_titles if x))
    pinyin_text = " ".join(dict.fromkeys(x for x in pinyin_parts if x))
    credits_text = " | ".join(dict.fromkeys(x for x in credit_tokens if x))
    country_csv = ",".join(c.upper() for c in (work.origin_country or []))

    doc = await session.get(SearchDocument, work.id)
    if doc is None:
        doc = SearchDocument(
            work_id=work.id,
            media_type=work.media_type,
            tmdb_id=work.tmdb_id,
            release_year=work.release_year,
            origin_country_csv=country_csv,
            title_norm=title_norm,
            all_titles_text=all_titles_text,
            pinyin_text=pinyin_text,
            credits_text=credits_text,
        )
        session.add(doc)
    else:
        doc.media_type = work.media_type
        doc.tmdb_id = work.tmdb_id
        doc.release_year = work.release_year
        doc.origin_country_csv = country_csv
        doc.title_norm = title_norm
        doc.all_titles_text = all_titles_text
        doc.pinyin_text = pinyin_text
        doc.credits_text = credits_text
    # 注意：外部 Meilisearch 推送已移出数据库写事务，改由提交后的变更流消费者 sync_meilisearch_from_changelog 异步同步


def _build_meilisearch_doc(work: Work, doc: SearchDocument | None) -> dict[str, Any]:
    return {
        "id": int(work.id),
        "media_type": work.media_type,
        "tmdb_id": int(work.tmdb_id),
        "category_group": work.category_group,
        "sub_category": work.sub_category,
        "title": work.title,
        "original_title": work.original_title,
        "en_title": work.en_title,
        "aliases": work.aliases or [],
        "pinyin": doc.pinyin_text if doc else "",
        "credits": doc.credits_text if doc else "",
        "release_year": work.release_year,
        "origin_country": work.origin_country or [],
        "genres": work.genres or [],
        "work_status": work.work_status,
    }


def _safe_json_dict(resp: Any) -> dict[str, Any]:
    try:
        raw = getattr(resp, "content", None)
        if raw and hasattr(resp, "json"):
            data = resp.json()
            return data if isinstance(data, dict) else {}
    except Exception:
        pass
    return {}


async def _check_meilisearch_tasks(
    client: httpx.AsyncClient,
    base_url: str,
    headers: dict[str, str],
    task_uids: list[int],
) -> tuple[str, str]:
    """核对 Meilisearch 异步任务最终状态：返回 ('succeeded'|'pending'|'failed', error_msg)"""
    if not task_uids:
        return "succeeded", ""
    any_pending = False
    for uid in task_uids:
        resp = await client.get(f"{base_url}/tasks/{uid}", headers=headers)
        resp.raise_for_status()
        data = _safe_json_dict(resp)
        st = str(data.get("status") or "").lower()
        if st == "succeeded":
            continue
        if st in ("failed", "canceled"):
            err_obj = data.get("error") or {}
            msg = err_obj.get("message") if isinstance(err_obj, dict) else str(err_obj)
            return "failed", f"task {uid} {st}: {msg or 'unknown error'}"[:300]
        any_pending = True
    return ("pending" if any_pending else "succeeded"), ""


async def sync_meilisearch_from_changelog(
    session: AsyncSession,
    *,
    batch_limit: int = 200,
    confirm_poll_attempts: int = 4,
    confirm_poll_interval: float = 0.15,
) -> dict[str, Any]:
    """
    基于已提交的 WorkChangeLog 增量同步 Meilisearch（增删分离、记录异步 taskUid 与待确认游标）：
    - 仅在 Meilisearch 异步任务明确 succeeded 后才推进 confirmed_seq (last_seq)；
    - 任务失败/取消时保留原 confirmed_seq 以便下轮重放，绝不静默丢索引更新。
    """
    settings = get_settings()
    if not settings.meilisearch_url:
        return {"enabled": False, "synced": 0}

    state_key = "meilisearch_sync_state"
    state = dict(await get_setting_value(session, state_key) or {})
    confirmed_seq = int(state.get("confirmed_seq", state.get("last_seq", 0)) or 0)
    pending_seq = int(state.get("pending_seq") or 0)
    pending_tasks = [int(x) for x in (state.get("pending_tasks") or []) if str(x).isdigit()]

    base_url = settings.meilisearch_url.rstrip("/")
    headers = {"Content-Type": "application/json"}
    if settings.meilisearch_key:
        headers["Authorization"] = f"Bearer {settings.meilisearch_key}"

    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            # 1. 若有上一轮尚未最终确认的异步任务，先核对结果
            if pending_tasks:
                st_res, st_err = await _check_meilisearch_tasks(client, base_url, headers, pending_tasks)
                if st_res == "succeeded":
                    confirmed_seq = max(confirmed_seq, pending_seq)
                    pending_tasks = []
                    pending_seq = 0
                    await set_setting_value(
                        session,
                        state_key,
                        {
                            "last_seq": confirmed_seq,
                            "confirmed_seq": confirmed_seq,
                            "pending_seq": 0,
                            "pending_tasks": [],
                            "last_error": "",
                            "updated_at": utcnow().isoformat(),
                        },
                    )
                    await session.commit()
                elif st_res == "pending":
                    return {
                        "enabled": True,
                        "synced": 0,
                        "last_seq": confirmed_seq,
                        "confirmed_seq": confirmed_seq,
                        "pending_seq": pending_seq,
                        "pending_tasks": pending_tasks,
                        "status": "awaiting_confirmation",
                    }
                else:
                    # 异步索引任务失败：不推进 confirmed_seq，清空挂起记录后本轮立即重放
                    pending_tasks = []
                    pending_seq = 0
                    await set_setting_value(
                        session,
                        state_key,
                        {
                            "last_seq": confirmed_seq,
                            "confirmed_seq": confirmed_seq,
                            "pending_seq": 0,
                            "pending_tasks": [],
                            "last_error": st_err,
                            "updated_at": utcnow().isoformat(),
                        },
                    )
                    await session.commit()

            logs = list(
                (
                    await session.scalars(
                        select(WorkChangeLog)
                        .where(WorkChangeLog.seq > confirmed_seq)
                        .order_by(WorkChangeLog.seq.asc())
                        .limit(batch_limit)
                    )
                ).all()
            )
            if not logs:
                return {
                    "enabled": True,
                    "synced": 0,
                    "last_seq": confirmed_seq,
                    "confirmed_seq": confirmed_seq,
                    "pending_tasks": [],
                }

            upsert_keys: set[tuple[str, int]] = set()
            delete_work_ids: set[int] = set()
            max_seq = confirmed_seq
            for lg in logs:
                max_seq = max(max_seq, int(lg.seq))
                key = (lg.media_type, int(lg.tmdb_id))
                if lg.action == "deleted" or lg.change_scope == "deleted":
                    upsert_keys.discard(key)
                    if lg.work_id is not None:
                        delete_work_ids.add(int(lg.work_id))
                else:
                    upsert_keys.add(key)

            docs_to_push: list[dict[str, Any]] = []
            if upsert_keys:
                by_mt: dict[str, list[int]] = {"tv": [], "movie": []}
                for mt, tid in upsert_keys:
                    if mt in by_mt:
                        by_mt[mt].append(tid)
                works_found: list[Work] = []
                for mt, tids in by_mt.items():
                    if tids:
                        works_found.extend(
                            list(
                                (
                                    await session.scalars(
                                        select(Work).where(Work.media_type == mt, Work.tmdb_id.in_(tids))
                                    )
                                ).all()
                            )
                        )
                wids = [int(w.id) for w in works_found]
                doc_map = (
                    {
                        int(d.work_id): d
                        for d in (
                            await session.scalars(select(SearchDocument).where(SearchDocument.work_id.in_(wids)))
                        ).all()
                    }
                    if wids
                    else {}
                )
                for w in works_found:
                    delete_work_ids.discard(int(w.id))
                    docs_to_push.append(_build_meilisearch_doc(w, doc_map.get(int(w.id))))

            new_task_uids: list[int] = []
            if docs_to_push:
                r_up = await client.post(f"{base_url}/indexes/works/documents", headers=headers, json=docs_to_push)
                r_up.raise_for_status()
                body_up = _safe_json_dict(r_up)
                uid = body_up.get("taskUid", body_up.get("uid"))
                if uid is not None and str(uid).isdigit():
                    new_task_uids.append(int(uid))
            if delete_work_ids:
                r_del = await client.post(
                    f"{base_url}/indexes/works/documents/delete-batch",
                    headers=headers,
                    json=sorted(delete_work_ids),
                )
                r_del.raise_for_status()
                body_del = _safe_json_dict(r_del)
                uid = body_del.get("taskUid", body_del.get("uid"))
                if uid is not None and str(uid).isdigit():
                    new_task_uids.append(int(uid))

            # 2. 若本次无需提交任务（例如变更记录对应的作品均已不存在），直接确认游标；
            #    否则先持久化 pending_tasks，并短轮询核对任务最终状态，仅 succeeded 后推进 confirmed_seq
            if not new_task_uids:
                confirmed_seq = max_seq
                await set_setting_value(
                    session,
                    state_key,
                    {
                        "last_seq": confirmed_seq,
                        "confirmed_seq": confirmed_seq,
                        "pending_seq": 0,
                        "pending_tasks": [],
                        "last_error": "",
                        "updated_at": utcnow().isoformat(),
                    },
                )
                await session.commit()
                return {
                    "enabled": True,
                    "synced": len(docs_to_push),
                    "deleted": len(delete_work_ids),
                    "last_seq": confirmed_seq,
                    "confirmed_seq": confirmed_seq,
                    "pending_tasks": [],
                    "status": "succeeded",
                }

            final_status = "pending"
            final_err = ""
            for attempt in range(max(1, int(confirm_poll_attempts))):
                final_status, final_err = await _check_meilisearch_tasks(client, base_url, headers, new_task_uids)
                if final_status != "pending":
                    break
                if attempt + 1 < int(confirm_poll_attempts):
                    await asyncio.sleep(max(0.01, float(confirm_poll_interval)))

            if final_status == "succeeded":
                confirmed_seq = max_seq
                await set_setting_value(
                    session,
                    state_key,
                    {
                        "last_seq": confirmed_seq,
                        "confirmed_seq": confirmed_seq,
                        "pending_seq": 0,
                        "pending_tasks": [],
                        "last_error": "",
                        "updated_at": utcnow().isoformat(),
                    },
                )
                await session.commit()
                return {
                    "enabled": True,
                    "synced": len(docs_to_push),
                    "deleted": len(delete_work_ids),
                    "last_seq": confirmed_seq,
                    "confirmed_seq": confirmed_seq,
                    "pending_tasks": [],
                    "status": "succeeded",
                }

            if final_status == "failed":
                await set_setting_value(
                    session,
                    state_key,
                    {
                        "last_seq": confirmed_seq,
                        "confirmed_seq": confirmed_seq,
                        "pending_seq": 0,
                        "pending_tasks": [],
                        "last_error": final_err,
                        "updated_at": utcnow().isoformat(),
                    },
                )
                await session.commit()
                return {
                    "enabled": True,
                    "synced": 0,
                    "last_seq": confirmed_seq,
                    "confirmed_seq": confirmed_seq,
                    "pending_tasks": [],
                    "status": "failed",
                    "error": final_err,
                }

            # 仍在进行中：仅保存 pending_seq / pending_tasks，绝不提前推进 confirmed_seq
            await set_setting_value(
                session,
                state_key,
                {
                    "last_seq": confirmed_seq,
                    "confirmed_seq": confirmed_seq,
                    "pending_seq": max_seq,
                    "pending_tasks": new_task_uids,
                    "last_error": "",
                    "updated_at": utcnow().isoformat(),
                },
            )
            await session.commit()
            return {
                "enabled": True,
                "synced": len(docs_to_push),
                "deleted": len(delete_work_ids),
                "last_seq": confirmed_seq,
                "confirmed_seq": confirmed_seq,
                "pending_seq": max_seq,
                "pending_tasks": new_task_uids,
                "status": "pending",
            }
    except Exception as exc:
        await set_setting_value(
            session,
            state_key,
            {
                "last_seq": confirmed_seq,
                "confirmed_seq": confirmed_seq,
                "pending_seq": pending_seq,
                "pending_tasks": pending_tasks,
                "last_error": str(exc)[:300],
                "updated_at": utcnow().isoformat(),
            },
        )
        await session.commit()
        return {
            "enabled": True,
            "synced": 0,
            "last_seq": confirmed_seq,
            "confirmed_seq": confirmed_seq,
            "error": str(exc)[:300],
        }


async def rebuild_meilisearch_index(session: AsyncSession, *, batch_size: int = 500) -> dict[str, Any]:
    """灾备恢复或索引失配后的全量重建对账：清空旧索引、分批推送全库并重置已确认游标"""
    settings = get_settings()
    if not settings.meilisearch_url:
        return {"enabled": False, "rebuilt": 0}

    base_url = settings.meilisearch_url.rstrip("/")
    headers = {"Content-Type": "application/json"}
    if settings.meilisearch_key:
        headers["Authorization"] = f"Bearer {settings.meilisearch_key}"

    max_log_seq = int(await session.scalar(select(func.max(WorkChangeLog.seq))) or 0)
    works = list((await session.scalars(select(Work).order_by(Work.id.asc()))).all())
    docs_map = {
        int(d.work_id): d for d in (await session.scalars(select(SearchDocument))).all()
    }
    payload_docs = [_build_meilisearch_doc(w, docs_map.get(int(w.id))) for w in works]
    task_uids: list[int] = []
    async with httpx.AsyncClient(timeout=15.0) as client:
        r_clr = await client.delete(f"{base_url}/indexes/works/documents", headers=headers)
        r_clr.raise_for_status()
        clr_body = _safe_json_dict(r_clr)
        if clr_body.get("taskUid") is not None:
            task_uids.append(int(clr_body["taskUid"]))
        for i in range(0, len(payload_docs), max(1, int(batch_size))):
            chunk = payload_docs[i : i + max(1, int(batch_size))]
            r_up = await client.post(f"{base_url}/indexes/works/documents", headers=headers, json=chunk)
            r_up.raise_for_status()
            up_body = _safe_json_dict(r_up)
            if up_body.get("taskUid") is not None:
                task_uids.append(int(up_body["taskUid"]))

    await set_setting_value(
        session,
        "meilisearch_sync_state",
        {
            "last_seq": max_log_seq if not task_uids else 0,
            "confirmed_seq": max_log_seq if not task_uids else 0,
            "pending_seq": max_log_seq if task_uids else 0,
            "pending_tasks": task_uids,
            "last_error": "",
            "updated_at": utcnow().isoformat(),
        },
    )
    await session.commit()
    return {
        "enabled": True,
        "rebuilt": len(payload_docs),
        "target_seq": max_log_seq,
        "pending_tasks": task_uids,
    }


async def search_works_local(
    session: AsyncSession,
    query: str = "",
    *,
    media_type: str | None = None,
    category_group: str | None = None,
    sub_category: str | None = None,
    work_status: str | None = None,
    recheck_filter: str | None = None,
    year: int | None = None,
    year_band: str | None = None,
    country: str | None = None,
    sort_by: str = "updated_desc",
    page: int = 1,
    page_size: int = 24,
) -> tuple[list[Work], int]:
    """支持三级分类筛选、年代区间、播映状态、自愈复核筛选、多语种/繁简/拼音/演职员/外部ID检索与多维排序（默认最近更新 新→旧）"""
    q_raw = (query or "").strip()
    q_simp = to_simplified(q_raw).lower()

    stmt = select(Work).outerjoin(SearchDocument, SearchDocument.work_id == Work.id)
    if media_type and media_type in ("tv", "movie"):
        stmt = stmt.where(Work.media_type == media_type)
    if category_group and category_group in ("movie", "tv", "anime"):
        stmt = stmt.where(Work.category_group == category_group)
    if sub_category and sub_category not in ("全部", "all", ""):
        stmt = stmt.where(Work.sub_category == sub_category)
    if work_status and work_status not in ("all", ""):
        stmt = stmt.where(Work.work_status == work_status)
    if recheck_filter == "needs_recheck":
        stmt = stmt.where(Work.is_demo.is_(False), Work.needs_recheck.is_(True))
    elif recheck_filter == "complete":
        stmt = stmt.where(Work.is_demo.is_(False), Work.sync_status == "ready", Work.needs_recheck.is_(False))
    elif recheck_filter == "incomplete":
        stmt = stmt.where(Work.is_demo.is_(False), Work.sync_status != "ready", Work.needs_recheck.is_(False))
    elif recheck_filter == "overdue":
        stmt = stmt.where(
            Work.is_demo.is_(False),
            Work.needs_recheck.is_(True),
            Work.next_check_at.is_not(None),
            Work.next_check_at <= utcnow(),
        )
    elif recheck_filter == "partial":
        stmt = stmt.where(Work.is_demo.is_(False), Work.sync_status == "partial")
    if year is not None:
        stmt = stmt.where(Work.release_year == year)
    elif year_band:
        if year_band.isdigit():
            stmt = stmt.where(Work.release_year == int(year_band))
        elif year_band == "2020s":
            stmt = stmt.where(Work.release_year >= 2020, Work.release_year <= 2029)
        elif year_band == "2010s":
            stmt = stmt.where(Work.release_year >= 2010, Work.release_year <= 2019)
        elif year_band == "older":
            stmt = stmt.where(Work.release_year < 2010)

    if country:
        stmt = stmt.where(SearchDocument.origin_country_csv.contains(country.upper()))

    if q_simp:
        q_lower = q_raw.lower()
        # 支持 tmdb:85937 语法
        if q_lower.startswith("tmdb:") and q_lower[5:].strip().isdigit():
            stmt = stmt.where(Work.tmdb_id == int(q_lower[5:].strip()))
        else:
            conditions = [
                Work.title.contains(q_raw),
                SearchDocument.title_norm.contains(q_simp),
                SearchDocument.all_titles_text.contains(q_simp),
                SearchDocument.pinyin_text.contains(q_simp),
                SearchDocument.credits_text.contains(q_simp),
            ]
            if q_lower != q_simp:
                conditions.append(SearchDocument.all_titles_text.contains(q_lower))
            if q_raw.isdigit():
                conditions.append(Work.tmdb_id == int(q_raw))
            stmt = stmt.where(or_(*conditions))

    count_stmt = select(func.count()).select_from(stmt.subquery())
    total = int(await session.scalar(count_stmt) or 0)

    order_clauses = []
    if q_simp and not q_simp.startswith("tmdb:"):
        order_clauses.append((SearchDocument.title_norm == q_simp).desc())
        order_clauses.append(SearchDocument.title_norm.startswith(q_simp).desc())

    if sort_by == "air_date_desc":
        order_clauses.extend([Work.first_air_date.is_(None).asc(), Work.first_air_date.desc(), Work.updated_at.desc(), Work.id.desc()])
    elif sort_by == "rating_desc":
        order_clauses.extend([Work.community_rating.is_(None).asc(), Work.community_rating.desc(), Work.updated_at.desc(), Work.id.desc()])
    elif sort_by == "created_desc":
        order_clauses.extend([Work.created_at.desc(), Work.id.desc()])
    else:
        # 默认：按更新时间从新至旧，同值时以唯一 ID 稳定兜底防止翻页漂移
        order_clauses.extend([Work.updated_at.desc(), Work.id.desc()])

    offset = max(0, (page - 1) * page_size)
    stmt = stmt.order_by(*order_clauses).offset(offset).limit(page_size)
    rows = list((await session.scalars(stmt)).all())
    return rows, total

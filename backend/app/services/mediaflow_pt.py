from __future__ import annotations

import asyncio
import re
from typing import Any

import httpx

# 匹配显式季号，如 S01, S1, Season 1, 第1季, 第一季
CN_NUM_MAP = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10}
SEASON_TAG_RE = re.compile(r"(?:\bS(\d{1,2})\b|\bSeason\s*(\d{1,2})\b|第([一二三四五六七八九十\d]{1,2})季)", re.IGNORECASE)

# 匹配完结全集声明：全36集 / 共36集 / 36集全 / Complete 36 / E01-E36 / EP01-36 / 01-36 Fin
FULL_COUNT_PATTERNS = [
    re.compile(r"(?:全|共)\s*(\d{1,4})\s*[集期话話]", re.IGNORECASE),
    re.compile(r"(\d{1,4})\s*[集期话話]全", re.IGNORECASE),
    re.compile(r"(?:S\d{1,2})?\s*E(?:P)?0*1\s*[-~至–]\s*E?(?:P)?0*(\d{1,4})\b", re.IGNORECASE),
    re.compile(r"\[\s*0*1\s*[-~–]\s*0*(\d{1,4})\s*\](?:\s*\[?(?:END|FIN|完结|全集)\]?)?", re.IGNORECASE),
]

COMPLETE_KEYWORD_RE = re.compile(r"(\bComplete\b|全集|完结|全\s*\d+\s*[集期话話]|\d+\s*[集期话話]全)", re.IGNORECASE)

# 匹配单集或区间末尾最大集号：S01E32 / EP32 / 第32集 / E29-E32
SINGLE_EP_PATTERNS = [
    re.compile(r"(?:S\d{1,2})?E(?:P)?0*(\d{1,4})(?:\s*[-~–]\s*E?(?:P)?0*(\d{1,4}))?\b", re.IGNORECASE),
    re.compile(r"第\s*0*(\d{1,4})\s*(?:[-~–]\s*0*(\d{1,4})\s*)?[集期话話]", re.IGNORECASE),
]


def _extract_torrent_seasons(title: str) -> set[int]:
    seasons: set[int] = set()
    for m in SEASON_TAG_RE.finditer(title):
        if m.group(1):
            seasons.add(int(m.group(1)))
        elif m.group(2):
            seasons.add(int(m.group(2)))
        elif m.group(3):
            raw = m.group(3)
            if raw.isdigit():
                seasons.add(int(raw))
            elif raw in CN_NUM_MAP:
                seasons.add(CN_NUM_MAP[raw])
    return seasons


def _unwrap_open_v1_payload(payload: Any) -> tuple[dict[str, Any] | None, list[Any]]:
    """
    兼容 MediaFlow Open API v1 (/api/open/v1/pt/search) 标准 data-meta 信封：
    {
      "data": {
        "snapshot_id": "...",
        "arbiter_summary": { "complete_pack_consensus": {...}, "max_observed_episode": 23, ... },
        "items": [ { "torrent": {"title": "...", "subtitle": "..."}, "episode_scope": {...} } ]
      },
      "meta": {...}
    }
    同时向下兼容直接传入种子标题列表 list[str] 或旧字典结构。
    """
    if isinstance(payload, list):
        return None, payload
    if not isinstance(payload, dict):
        return None, []

    inner = payload.get("data") if isinstance(payload.get("data"), (dict, list)) else payload
    if isinstance(inner, list):
        return None, inner
    if isinstance(inner, dict):
        arbiter = inner.get("arbiter_summary") if isinstance(inner.get("arbiter_summary"), dict) else None
        for key in ("items", "torrents", "results", "list"):
            if isinstance(inner.get(key), list):
                return arbiter, inner[key]
        return arbiter, []
    return None, []


def _extract_titles_and_scopes(raw_items: list[Any], season_number: int) -> tuple[list[str], dict[int, int], int, list[str]]:
    """从 MediaFlow Open API v1 items 或纯字符串数组中提取标题、结构化整季包票数及最高观测集号"""
    titles: list[str] = []
    structured_pack_votes: dict[int, int] = {}
    structured_max_ep = 0
    samples: list[str] = []

    for it in raw_items:
        if isinstance(it, str) and it.strip():
            titles.append(it.strip())
            continue
        if not isinstance(it, dict):
            continue

        # MediaFlow Open API v1 四块白名单结构：torrent + episode_scope
        if isinstance(it.get("torrent"), dict):
            t_obj = it["torrent"]
            t_main = str(t_obj.get("title") or "").strip()
            t_sub = str(t_obj.get("subtitle") or "").strip()
            combined = f"{t_main} {t_sub}".strip()
            if combined:
                titles.append(combined)

            ep_scope = it.get("episode_scope")
            if isinstance(ep_scope, dict):
                sc_season = ep_scope.get("season_number")
                if sc_season is None or int(sc_season) == season_number:
                    scope_kind = str(ep_scope.get("scope_kind") or "")
                    eps = [int(e) for e in (ep_scope.get("episodes") or []) if isinstance(e, int) and e > 0]
                    if scope_kind in ("verified_season_pack", "claimed_pack") and eps:
                        pack_cnt = max(len(set(eps)), max(eps))
                        weight = 3 if scope_kind == "verified_season_pack" else 1
                        structured_pack_votes[pack_cnt] = structured_pack_votes.get(pack_cnt, 0) + weight
                        if combined and len(samples) < 5:
                            samples.append(combined[:120])
                    elif scope_kind in ("single_episode", "multi_episode") and eps:
                        structured_max_ep = max(structured_max_ep, max(eps))
            continue

        for k in ("title", "raw_title", "name", "torrent_title", "subject"):
            val = it.get(k)
            if isinstance(val, str) and val.strip():
                sub = str(it.get("subtitle") or "").strip()
                titles.append(f"{val.strip()} {sub}".strip())
                break

    return titles, structured_pack_votes, structured_max_ep, samples


def analyze_pt_torrents_for_episodes(
    pt_payload: Any,
    *,
    season_number: int,
    tmdb_episodes: int,
    douban_episodes: int,
) -> dict[str, Any]:
    """
    从 MediaFlow Open API v1 (/api/open/v1/pt/search) 响应信封或种子列表中印证 TMDB vs 豆瓣总集数：
    1. 优先消费 MediaFlow 原生 `arbiter_summary`（`complete_pack_consensus` 整季包共识 + 4 层防噪声 `max_observed_episode`）；
    2. 结合单条 `episode_scope`（`verified_season_pack` / `claimed_pack`）与本地标题正则解析交叉印证；
    3. 未达确定性结论（如连载前期）返回 `verified_episodes=None`，由融合引擎暂定并交定时调度器自动重抓自愈。
    """
    low_cand = min(tmdb_episodes, douban_episodes)
    high_cand = max(tmdb_episodes, douban_episodes)
    candidates_set = {tmdb_episodes, douban_episodes}

    # 先识别 query_mediaflow_pt 透传的显式状态（202 未完成 / 超时 / 未配置 / 报错）
    if isinstance(pt_payload, dict) and pt_payload.get("_pt_status"):
        pt_st = str(pt_payload["_pt_status"])
        reason_map = {
            "not_configured": ("MediaFlow PT 未启用或未配置", "pt_not_configured"),
            "pending_202": ("MediaFlow PT 异步检索 202 尚未完成，已排入自动复核", "pt_async_202_pending"),
            "timeout": ("MediaFlow PT 检索超时，已排入自动复核", "pt_timeout"),
            "error": (f"MediaFlow PT 检索异常: {pt_payload.get('error') or 'unknown'}", "pt_error"),
        }
        r_text, r_code = reason_map.get(pt_st, (f"MediaFlow PT 状态异常({pt_st})", f"pt_{pt_st}"))
        return {
            "pt_status": pt_st,
            "evidence_level": "unavailable",
            "verified_episodes": None,
            "confirmed_episodes": None,
            "tentative_episodes": None,
            "observed_max_episode": 0,
            "evidence_lower_bound": None,
            "needs_recheck": True,
            "needs_recheck_reason": r_code,
            "reason": r_text,
            "matched_torrents": 0,
            "max_ep_seen": 0,
            "complete_votes": {},
            "samples": [],
        }

    arbiter, raw_items = _unwrap_open_v1_payload(pt_payload)
    titles, complete_votes, max_ep_seen, evidence_samples = _extract_titles_and_scopes(raw_items, season_number)

    # 第一优先级：直接读取 MediaFlow Open API v1 原生 arbiter_summary
    if isinstance(arbiter, dict):
        arb_max = int(arbiter.get("max_observed_episode") or 0)
        if arb_max > max_ep_seen:
            max_ep_seen = arb_max
        stats = arbiter.get("stats") or {}
        total_verified = int(stats.get("total_verified") or len(titles))
        consensus = arbiter.get("complete_pack_consensus") or {}

        if consensus.get("conflict"):
            return {
                "pt_status": "consensus_conflict",
                "evidence_level": "conflict",
                "verified_episodes": None,
                "confirmed_episodes": None,
                "tentative_episodes": None,
                "observed_max_episode": max_ep_seen,
                "evidence_lower_bound": max_ep_seen if max_ep_seen > 0 else None,
                "needs_recheck": True,
                "needs_recheck_reason": "pt_consensus_conflict",
                "reason": f"MediaFlow PT 整季包共识存在冲突 ({consensus.get('conflict')})，继续自动复核",
                "matched_torrents": total_verified,
                "max_ep_seen": max_ep_seen,
                "complete_votes": complete_votes,
                "samples": evidence_samples[:5],
            }

        if consensus.get("has_consensus") and isinstance(consensus.get("count"), int):
            c_cnt = int(consensus["count"])
            if c_cnt in candidates_set and (max_ep_seen == 0 or max_ep_seen <= c_cnt):
                sites_str = ",".join(consensus.get("sites") or []) or "PT"
                sample_str = str(consensus.get("sample") or "").strip()
                if sample_str and sample_str not in evidence_samples:
                    evidence_samples.insert(0, sample_str[:120])
                return {
                    "pt_status": "complete_pack_consensus",
                    "evidence_level": "confirmed_complete_pack",
                    "verified_episodes": c_cnt,
                    "confirmed_episodes": c_cnt,
                    "tentative_episodes": None,
                    "observed_max_episode": max_ep_seen,
                    "evidence_lower_bound": max_ep_seen if max_ep_seen > 0 else None,
                    "needs_recheck": False,
                    "needs_recheck_reason": "",
                    "reason": (
                        f"MediaFlow PT 整季包共识印证 ({c_cnt}{consensus.get('unit') or '集'}，"
                        f"站点: {sites_str}，匹配 {consensus.get('matched_torrents') or 1} 种)"
                    ),
                    "matched_torrents": total_verified,
                    "max_ep_seen": max_ep_seen,
                    "complete_votes": {c_cnt: int(consensus.get("matched_torrents") or 1)},
                    "samples": evidence_samples[:5],
                }

        if low_cand < arb_max <= high_cand:
            # 并行新旧口径：仅观测到超过较小候选的集号（如 13 > 12），可排除较小值但不能单独证明较大值(24)已完结
            return {
                "pt_status": "observed_lower_bound",
                "evidence_level": "tentative_lower_bound",
                "verified_episodes": high_cand,
                "confirmed_episodes": None,
                "tentative_episodes": high_cand,
                "observed_max_episode": arb_max,
                "evidence_lower_bound": arb_max,
                "needs_recheck": True,
                "needs_recheck_reason": "pt_observed_only_no_complete_pack",
                "reason": (
                    f"MediaFlow PT 裁决器已观测到最高正片第 {arb_max} 集（排除较小值 {low_cand}），"
                    f"暂选 {high_cand} 集并保留复核直至出现整季完结包"
                ),
                "matched_torrents": total_verified,
                "max_ep_seen": arb_max,
                "complete_votes": complete_votes,
                "samples": evidence_samples[:5],
            }

    if not titles and not arbiter:
        return {
            "pt_status": "no_results",
            "evidence_level": "unavailable",
            "verified_episodes": None,
            "confirmed_episodes": None,
            "tentative_episodes": None,
            "observed_max_episode": 0,
            "evidence_lower_bound": None,
            "needs_recheck": True,
            "needs_recheck_reason": "pt_no_results",
            "reason": "PT 未搜到匹配资源",
            "matched_torrents": 0,
            "max_ep_seen": 0,
            "complete_votes": {},
            "samples": [],
        }

    # 第二优先级：扫描单条种子标题与集号范围
    matched_count = 0
    for title in titles:
        t_seasons = _extract_torrent_seasons(title)
        if len(t_seasons) > 1:
            continue
        if t_seasons and season_number not in t_seasons:
            continue
        if season_number >= 2 and not t_seasons:
            continue

        matched_count += 1

        found_full_in_title: set[int] = set()
        for pat in FULL_COUNT_PATTERNS:
            for m in pat.finditer(title):
                cnt = int(m.group(1))
                if 1 <= cnt <= 2000:
                    found_full_in_title.add(cnt)

        has_complete_kw = bool(COMPLETE_KEYWORD_RE.search(title))
        for cnt in found_full_in_title:
            weight = 2 if has_complete_kw else 1
            if cnt in candidates_set:
                complete_votes[cnt] = complete_votes.get(cnt, 0) + weight
                if len(evidence_samples) < 5 and title[:120] not in evidence_samples:
                    evidence_samples.append(title[:120])

        for pat in SINGLE_EP_PATTERNS:
            for m in pat.finditer(title):
                for grp in (m.group(1), m.group(2)):
                    if grp and grp.isdigit():
                        ep_n = int(grp)
                        if 1 <= ep_n <= high_cand + 12 and ep_n not in (1080, 2160, 720, 480, 2025):
                            if ep_n > max_ep_seen:
                                max_ep_seen = ep_n
                                if ep_n > low_cand and len(evidence_samples) < 5 and title[:120] not in evidence_samples:
                                    evidence_samples.append(title[:120])

    # 优先采信明确完结整季包投票（确认态），再退回观测下限（暂定态）
    v_tmdb = complete_votes.get(tmdb_episodes, 0)
    v_douban = complete_votes.get(douban_episodes, 0)
    if v_tmdb > 0 or v_douban > 0:
        if v_tmdb == v_douban:
            return {
                "pt_status": "consensus_conflict",
                "evidence_level": "conflict",
                "verified_episodes": None,
                "confirmed_episodes": None,
                "tentative_episodes": None,
                "observed_max_episode": max_ep_seen,
                "evidence_lower_bound": max_ep_seen if max_ep_seen > 0 else None,
                "needs_recheck": True,
                "needs_recheck_reason": "pt_consensus_conflict",
                "reason": f"MediaFlow PT 完结包投票平票冲突 ({tmdb_episodes}集:{v_tmdb} vs {douban_episodes}集:{v_douban})，继续自动复核",
                "matched_torrents": matched_count,
                "max_ep_seen": max_ep_seen,
                "complete_votes": complete_votes,
                "samples": evidence_samples[:5],
            }
        if v_douban > v_tmdb and max_ep_seen <= douban_episodes:
            return {
                "pt_status": "complete_pack_consensus",
                "evidence_level": "confirmed_complete_pack",
                "verified_episodes": douban_episodes,
                "confirmed_episodes": douban_episodes,
                "tentative_episodes": None,
                "observed_max_episode": max_ep_seen,
                "evidence_lower_bound": max_ep_seen if max_ep_seen > 0 else None,
                "needs_recheck": False,
                "needs_recheck_reason": "",
                "reason": f"MediaFlow PT 完结全集资源印证豆瓣口径 ({douban_episodes} 集，命中权重 {v_douban}:{v_tmdb})",
                "matched_torrents": matched_count,
                "max_ep_seen": max_ep_seen,
                "complete_votes": complete_votes,
                "samples": evidence_samples[:5],
            }
        if v_tmdb > v_douban and max_ep_seen <= tmdb_episodes:
            return {
                "pt_status": "complete_pack_consensus",
                "evidence_level": "confirmed_complete_pack",
                "verified_episodes": tmdb_episodes,
                "confirmed_episodes": tmdb_episodes,
                "tentative_episodes": None,
                "observed_max_episode": max_ep_seen,
                "evidence_lower_bound": max_ep_seen if max_ep_seen > 0 else None,
                "needs_recheck": False,
                "needs_recheck_reason": "",
                "reason": f"MediaFlow PT 完结全集资源印证 TMDB 口径 ({tmdb_episodes} 集，命中权重 {v_tmdb}:{v_douban})",
                "matched_torrents": matched_count,
                "max_ep_seen": max_ep_seen,
                "complete_votes": complete_votes,
                "samples": evidence_samples[:5],
            }

    if low_cand < max_ep_seen <= high_cand:
        return {
            "pt_status": "observed_lower_bound",
            "evidence_level": "tentative_lower_bound",
            "verified_episodes": high_cand,
            "confirmed_episodes": None,
            "tentative_episodes": high_cand,
            "observed_max_episode": max_ep_seen,
            "evidence_lower_bound": max_ep_seen,
            "needs_recheck": True,
            "needs_recheck_reason": "pt_observed_only_no_complete_pack",
            "reason": (
                f"MediaFlow PT 已检测到第 {max_ep_seen} 集资源（排除较小值 {low_cand}），"
                f"暂选 {high_cand} 集并保留复核直至出现整季完结包"
            ),
            "matched_torrents": matched_count,
            "max_ep_seen": max_ep_seen,
            "complete_votes": complete_votes,
            "samples": evidence_samples[:5],
        }

    return {
        "pt_status": "no_results" if matched_count == 0 else "inconclusive",
        "evidence_level": "unavailable" if matched_count == 0 else "inconclusive",
        "verified_episodes": None,
        "confirmed_episodes": None,
        "tentative_episodes": None,
        "observed_max_episode": max_ep_seen,
        "evidence_lower_bound": max_ep_seen if max_ep_seen > 0 else None,
        "needs_recheck": True,
        "needs_recheck_reason": "pt_no_results" if matched_count == 0 else "pt_inconclusive",
        "reason": f"PT 当前最高仅见 E{max_ep_seen:02d}（共匹配 {matched_count} 条种子），尚不足以区分 {tmdb_episodes} 与 {douban_episodes} 集",
        "matched_torrents": matched_count,
        "max_ep_seen": max_ep_seen,
        "complete_votes": complete_votes,
        "samples": evidence_samples[:5],
    }


async def query_mediaflow_pt(
    runtime_cfg: dict[str, Any] | None,
    *,
    title: str,
    original_title: str = "",
    en_title: str = "",
    aliases: list[str] | None = None,
    is_anime: bool = False,
    tmdb_id: int,
    season_number: int = 1,
    year: int | None = None,
) -> dict[str, Any] | list[Any]:
    """
    严格按照《MediaFlow外部系统交互API设计方案 v2.6.38》调用 `POST /api/open/v1/pt/search`：
    - 使用 X-API-Key / Bearer 双头认证，返回标准 data-meta 信封（含 arbiter_summary 与脱敏 items）；
    - 若上游超时自动降级返回 HTTP 202 Accepted + Location 异步任务，自动轻量轮询 2 次尝试取回结果。
    """
    mf_cfg = (runtime_cfg or {}).get("mediaflow") or {}
    base_url = str(mf_cfg.get("base_url") or "").strip().rstrip("/")
    if not mf_cfg.get("enabled") or not base_url:
        return {"_pt_status": "not_configured"}

    endpoint = str(mf_cfg.get("search_endpoint") or "/api/open/v1/pt/search").strip()
    if not endpoint.startswith("/"):
        endpoint = "/" + endpoint
    url = f"{base_url}{endpoint}"
    timeout_sec = min(55, max(5, int(mf_cfg.get("timeout_seconds") or 25)))
    api_key = str(mf_cfg.get("api_key") or "").strip()
    site_policy = str(mf_cfg.get("site_policy") or "mp_default").strip()
    if site_policy not in ("mp_default", "mediaflow_rule"):
        site_policy = "mp_default"

    headers = {"Accept": "application/json"}
    if api_key:
        headers["X-API-Key"] = api_key
        headers["Authorization"] = f"Bearer {api_key}"

    alias_pool: list[str] = []
    for cand in [original_title, en_title, *(aliases or [])]:
        c = (cand or "").strip()
        if c and c != title and c not in alias_pool:
            alias_pool.append(c)

    payload: dict[str, Any] = {
        "media_type": "tv",
        "tmdb_id": tmdb_id,
        "keyword": title or original_title,
        "season": season_number,
        "year": str(year) if year else None,
        "aliases": alias_pool[:10],
        "site_policy": site_policy,
        "keyword_fallback": True,
        "verify_identity": True,
        "include_arbiter": True,
        "cache_mode": "prefer_cache",
        "timeout_seconds": timeout_sec,
        "fallback_to_async": True,
    }
    if site_policy == "mediaflow_rule":
        payload["category"] = "anime" if is_anime else "non_anime"

    try:
        async with httpx.AsyncClient(timeout=float(timeout_sec) + 5.0, follow_redirects=False) as client:
            resp = await client.post(url, json=payload, headers=headers)
            if resp.status_code == 200:
                return resp.json()

            # 处理 HTTP 202 Accepted 异步检索降级（读取 Location 头或 data.job_id 短轮询）
            if resp.status_code == 202:
                body_202 = resp.json() if resp.content else {}
                location = resp.headers.get("Location") or ""
                job_id_202 = (body_202.get("data") or {}).get("job_id") if isinstance(body_202, dict) else None
                if not location and job_id_202:
                    location = f"/api/open/v1/pt/search/jobs/{job_id_202}"
                if location:
                    poll_url = location if location.startswith("http") else f"{base_url}/{location.lstrip('/')}"
                    for _ in range(2):
                        await asyncio.sleep(2.0)
                        poll_resp = await client.get(poll_url, headers=headers)
                        if poll_resp.status_code == 200:
                            pdata = (poll_resp.json() or {}).get("data") or {}
                            if pdata.get("is_terminal") or pdata.get("status") in ("completed", "succeeded"):
                                results = pdata.get("results") or pdata.get("targets") or []
                                if isinstance(results, list) and results:
                                    return {"data": results[0]}
                                return {"data": pdata}
                return {"_pt_status": "pending_202", "job_id": job_id_202, "location": location}
            return {"_pt_status": "error", "status_code": resp.status_code, "error": (resp.text or "")[:160]}
    except (httpx.TimeoutException, asyncio.TimeoutError) as exc:
        return {"_pt_status": "timeout", "error": str(exc)[:160]}
    except Exception as exc:
        return {"_pt_status": "error", "error": str(exc)[:160]}


async def test_mediaflow_connection(runtime_cfg: dict[str, Any] | None) -> dict[str, Any]:
    """
    优先探测 MediaFlow Open API v1 的 `GET /api/open/v1/pt/sites`（同时兼容 `pt:search` 与 `read:all` 最小权限 Key），
    精准解析标准 `data-meta` / `error-meta` 信封诊断配置状态。
    """
    mf_cfg = (runtime_cfg or {}).get("mediaflow") or {}
    base_url = str(mf_cfg.get("base_url") or "").strip().rstrip("/")
    if not base_url:
        return {"ok": False, "error": "尚未填写 MediaFlow 服务地址"}

    api_key = str(mf_cfg.get("api_key") or "").strip()
    headers = {"Accept": "application/json"}
    if api_key:
        headers["X-API-Key"] = api_key
        headers["Authorization"] = f"Bearer {api_key}"

    try:
        async with httpx.AsyncClient(timeout=10.0, follow_redirects=False) as client:
            # 1. 优先探测 Open API v1 PT 站点目录端点（验证 Key 与 pt:search 权限是否就绪）
            sites_url = f"{base_url}/api/open/v1/pt/sites"
            try:
                resp = await client.get(sites_url, headers=headers)
                if resp.status_code == 200:
                    j = resp.json() if resp.content else {}
                    data = j.get("data") if isinstance(j, dict) else None
                    site_cnt = len(data.get("sites") or []) if isinstance(data, dict) else (len(data) if isinstance(data, list) else 0)
                    return {
                        "ok": True,
                        "status_code": 200,
                        "url": sites_url,
                        "detail": f"Open API v1 鉴权通过（已就绪 PT 站点: {site_cnt} 个）",
                    }
                if resp.status_code in (401, 403, 503):
                    err_obj = ((resp.json() if resp.content else {}) or {}).get("error") or {}
                    err_code = err_obj.get("code") or f"HTTP_{resp.status_code}"
                    err_msg = err_obj.get("message") or "请检查 MF_OPEN_API_KEYS 与 pt:search 权限"
                    return {"ok": False, "error": f"[{err_code}] {err_msg}"}
            except Exception:
                pass

            # 2. 兼容探测 /api/open/v1/system/overview 或基础健康端点
            for probe in ("/api/open/v1/system/overview", "/health", "/api/health"):
                try:
                    resp = await client.get(f"{base_url}{probe}", headers=headers)
                    if resp.status_code == 200:
                        return {"ok": True, "status_code": 200, "url": f"{base_url}{probe}", "detail": "服务在线"}
                except Exception:
                    continue
        return {"ok": False, "error": f"无法连接到 {base_url}"}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}

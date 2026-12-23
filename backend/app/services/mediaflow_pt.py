from __future__ import annotations

import asyncio
from collections.abc import Iterable
import re
from typing import Any

import httpx

PT_RULE_VERSION = "v2"
MAX_RAW_ITEMS = 500
MAX_EPISODE_LIST_LEN = 2000
MAX_EPISODE_NUMBER = 2000
MAX_SEASON_NUMBER = 99

_CN_DIGIT = {
    "零": 0,
    "〇": 0,
    "一": 1,
    "二": 2,
    "两": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
}

# 跨季与单季显式季号识别（修复 S02E01 紧邻 E 时 \b 失效、识别中文季号与跨季范围）
_S_RANGE_RE = re.compile(
    r"(?<![A-Za-z0-9])S(\d{1,2})\s*[-~至–—&+,/]\s*S(\d{1,2})(?=\b|[._\s\-\[\]【】()]|E(?:P)?\s*\d|$)",
    re.IGNORECASE,
)
_S_NUM_RANGE_NO_E_RE = re.compile(
    r"(?<![A-Za-z0-9\[])S(\d{1,2})\s*[-~–—]\s*(\d{1,2})(?=\b|[._\s\]【】()]|$)(?!\s*[集期话話])",
    re.IGNORECASE,
)
_S_SINGLE_RE = re.compile(
    r"(?<![A-Za-z0-9])S(\d{1,2})(?=\b|[._\s\-\[\]【】()]|E(?:P)?\s*\d|$)",
    re.IGNORECASE,
)
_SEASON_EN_RE = re.compile(
    r"(?<![A-Za-z0-9])Seasons?\s*(\d{1,2})(?:\s*[-~至–—&+,/]\s*(?:Seasons?\s*)?(\d{1,2}))?\b",
    re.IGNORECASE,
)
_SEASON_CN_RE = re.compile(
    r"第\s*([零〇一二两三四五六七八九十\d]{1,3})\s*"
    r"(?:[-~至–—、,，&+/及和]\s*第?\s*([零〇一二两三四五六七八九十\d]{1,3})\s*)?季",
)
_ALL_SEASONS_CN_RE = re.compile(r"全\s*([二两三四五六七八九十\d]{1,2})\s*季")

# 显式全集数量声明（不含裸区间！）
_EXPLICIT_TOTAL_COUNT_PATTERNS = [
    re.compile(r"(?:全|共)\s*0*(\d{1,4})\s*[集期话話]", re.IGNORECASE),
    re.compile(r"(?<!第)(?<!至)(?<!更新至)\b0*(\d{1,4})\s*[集期话話]全", re.IGNORECASE),
    re.compile(r"0*(\d{1,4})\s*[集期话話]全(?![A-Za-z0-9])", re.IGNORECASE),
    re.compile(r"\bComplete\s+0*(\d{1,4})\s*(?:Eps?|Episodes?)?\b", re.IGNORECASE),
]

# 从第 1 集起始的连续区间（仅表示覆盖 1..N，单独出现只计为 range_only 观测）
_CONTIGUOUS_FROM_ONE_PATTERNS = [
    re.compile(
        r"(?<![A-Za-z0-9])(?:S\d{1,2}[.\s_-]*)?E(?:P)?\s*0*1\s*[-~至–—]\s*E?(?:P)?\s*0*(\d{1,4})\b",
        re.IGNORECASE,
    ),
    re.compile(r"\[\s*0*1\s*[-~–—]\s*0*(\d{1,4})\s*\]", re.IGNORECASE),
    re.compile(r"第\s*0*1\s*[-~至–—]\s*0*(\d{1,4})\s*[集期话話]", re.IGNORECASE),
]

# 明确完结关键词（须在剥离作品片名且排除“更新至/连载”修饰后匹配）
COMPLETE_KEYWORD_RE = re.compile(
    r"(\bComplete\b|(?:\[|\b)(?:FIN|END)(?:\]|\b)|全集|完结|全\s*\d{1,4}\s*[集期话話]|共\s*\d{1,4}\s*[集期话話]|\d{1,4}\s*[集期话話]全)",
    re.IGNORECASE,
)
_STRONG_FINISH_WORD_RE = re.compile(
    r"(\bComplete\b|(?:\[|\b)(?:FIN|END)(?:\]|\b)|完结|全集)",
    re.IGNORECASE,
)

# 连载/未完结修饰词（一旦命中，任何区间或“全集”字样均不得作完结声明）
_ONGOING_QUALIFIER_RE = re.compile(
    r"(?:更新至|更至|更新到|连载中?|未完待续|未完结|\bOngoing\b)",
    re.IGNORECASE,
)

# 非正片（S00、预告、特典、花絮、OVA、SP、幕后等）与多季合集
_NON_REGULAR_TITLE_RE = re.compile(
    r"(?:(?<![A-Za-z0-9])S00(?:E\d+)?\b"
    r"|(?<![A-Za-z0-9])(?:Trailer|Teaser|PV\d*|CM\d*|NCOP\d*|NCED\d*|OVA|OAD|OAV|SP\d*|Specials?|Extras?|Featurettes?|Menu)(?![A-Za-z0-9])"
    r"|Behind[.\s_-]+the[.\s_-]+Scenes|Making[.\s_-]+of"
    r"|先导预告|预告片?|花絮|特典|番外篇?|特别篇|幕后|彩蛋|特辑|制作特辑|访谈)",
    re.IGNORECASE,
)
_MULTI_SEASON_PACK_RE = re.compile(
    r"(?:\bComplete[.\s_-]+Series\b|\bAll[.\s_-]+Seasons\b|全[两二三四五六七八九十\d]+季|多季合集)",
    re.IGNORECASE,
)
_EDITION_VARIANT_RE = re.compile(
    r"(?:Director'?s[.\s_-]*Cut|\bExtended[.\s_-]*(?:Edition|Cut)\b|\bUncut\b|\bSpecial[.\s_-]*Edition\b"
    r"|导演剪辑版|加长版|未删减版|精编版|纯享版|特别剪辑版|重剪版|电视剪辑版|DVD剪辑版)",
    re.IGNORECASE,
)
_YEAR_TOKEN_RE = re.compile(r"(?<![A-Za-z0-9])(19[5-9]\d|20[0-3]\d)(?![A-Za-z0-9])")

# 单集或区间集号提取
SINGLE_EP_PATTERNS = [
    re.compile(
        r"(?<![A-Za-z0-9])(?:S\d{1,2}[.\s_-]*)?E(?:P)?\s*0*(\d{1,4})(?:\s*[-~至–—]\s*E?(?:P)?\s*0*(\d{1,4}))?\b",
        re.IGNORECASE,
    ),
    re.compile(r"第\s*0*(\d{1,4})\s*(?:[-~至–—]\s*0*(\d{1,4})\s*)?[集期话話]", re.IGNORECASE),
    re.compile(r"\[\s*0*(\d{1,3})\s*(?:[-~–—]\s*0*(\d{1,3})\s*)?\](?!\s*[pPkK])", re.IGNORECASE),
]

_VALID_CONSENSUS_UNITS = {"", "集", "话", "話", "期", "ep", "eps", "episode", "episodes"}
_VIDEO_NOISE_NUMBERS = {240, 360, 480, 540, 576, 720, 1080, 1440, 2160, 4320, 264, 265}


def _strict_int(value: Any, *, min_val: int, max_val: int) -> int | None:
    """严格整数校验：拒绝 bool、负数/越界、浮点数与非法字符串。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value if min_val <= value <= max_val else None
    if isinstance(value, str):
        s = value.strip()
        if s and s.isascii() and s.isdigit():
            parsed = int(s)
            return parsed if min_val <= parsed <= max_val else None
    return None


def _strict_pos_int(value: Any, *, max_val: int = MAX_EPISODE_NUMBER) -> int | None:
    return _strict_int(value, min_val=1, max_val=max_val)


def _strict_season_int(value: Any) -> int | None:
    return _strict_int(value, min_val=0, max_val=MAX_SEASON_NUMBER)


def _parse_cn_number(raw: str) -> int | None:
    s = (raw or "").strip()
    if not s:
        return None
    if s.isascii() and s.isdigit():
        v = int(s)
        return v if 0 <= v <= MAX_SEASON_NUMBER else None
    if s in _CN_DIGIT:
        return _CN_DIGIT[s]
    if s == "十":
        return 10
    if len(s) == 2 and s[0] == "十" and s[1] in _CN_DIGIT:
        return 10 + _CN_DIGIT[s[1]]
    if len(s) == 2 and s[0] in _CN_DIGIT and s[1] == "十":
        return _CN_DIGIT[s[0]] * 10
    if len(s) == 3 and s[0] in _CN_DIGIT and s[1] == "十" and s[2] in _CN_DIGIT:
        return _CN_DIGIT[s[0]] * 10 + _CN_DIGIT[s[2]]
    return None


def _expand_season_span(a: int | None, b: int | None) -> set[int]:
    if a is None:
        return set()
    if b is None:
        return {a}
    if 0 <= a <= b <= 30:
        return set(range(a, b + 1))
    return {a, b}


def _extract_torrent_seasons(title: str) -> set[int]:
    """提取种子标题中的显式季号集合（支持 S02E01、S02 EP01、Season 2、中文季号与跨季范围）。"""
    if not isinstance(title, str) or not title.strip():
        return set()
    seasons: set[int] = set()
    for m in _S_RANGE_RE.finditer(title):
        seasons.update(_expand_season_span(_strict_season_int(m.group(1)), _strict_season_int(m.group(2))))
    for m in _S_NUM_RANGE_NO_E_RE.finditer(title):
        s1 = _strict_season_int(m.group(1))
        s2 = _strict_season_int(m.group(2))
        if s1 is not None and s2 is not None and s1 < s2 <= 20:
            seasons.update(_expand_season_span(s1, s2))
    for m in _S_SINGLE_RE.finditer(title):
        s = _strict_season_int(m.group(1))
        if s is not None:
            seasons.add(s)
    for m in _SEASON_EN_RE.finditer(title):
        seasons.update(_expand_season_span(_strict_season_int(m.group(1)), _strict_season_int(m.group(2))))
    for m in _SEASON_CN_RE.finditer(title):
        seasons.update(_expand_season_span(_parse_cn_number(m.group(1)), _parse_cn_number(m.group(2))))
    for m in _ALL_SEASONS_CN_RE.finditer(title):
        cnt = _parse_cn_number(m.group(1))
        if cnt is not None and 2 <= cnt <= 30:
            seasons.update(range(1, cnt + 1))
    return seasons


def _strip_work_title_tokens(text: str, work_title: str) -> str:
    if not work_title or not isinstance(work_title, str):
        return text
    cleaned = text
    wt = work_title.strip()
    if len(wt) >= 2:
        cleaned = re.sub(re.escape(wt), " ", cleaned, flags=re.IGNORECASE)
    return cleaned


def _canonical_resource_fingerprint(raw_item: Any, combined_title: str) -> str:
    """为同一资源的摘要、条目、镜像及多站转载构造去重指纹，防止重复投票。"""
    if isinstance(raw_item, dict):
        t_obj = raw_item.get("torrent") if isinstance(raw_item.get("torrent"), dict) else raw_item
        for hk in ("info_hash", "infohash", "hash", "torrent_hash"):
            hv = t_obj.get(hk)
            if isinstance(hv, str) and len(hv.strip()) >= 16:
                return f"hash:{hv.strip().lower()}"
    norm = re.sub(r"^\[[^\]]{1,24}\]\s*", "", combined_title.strip().lower())
    norm = re.sub(r"[\s._\-【】\[\]()（）]+", " ", norm).strip()
    return f"title:{norm[:160]}"


def _unwrap_open_v1_payload(payload: Any) -> tuple[dict[str, Any] | None, list[Any]]:
    if isinstance(payload, list):
        return None, payload[:MAX_RAW_ITEMS]
    if not isinstance(payload, dict):
        return None, []

    inner = payload.get("data") if isinstance(payload.get("data"), (dict, list)) else payload
    if isinstance(inner, list):
        return None, inner[:MAX_RAW_ITEMS]
    if isinstance(inner, dict):
        arbiter = inner.get("arbiter_summary") if isinstance(inner.get("arbiter_summary"), dict) else None
        for key in ("items", "torrents", "results", "list"):
            if isinstance(inner.get(key), list):
                return arbiter, inner[key][:MAX_RAW_ITEMS]
        return arbiter, []
    return None, []


def _parse_scope_episodes(raw_eps: Any) -> tuple[list[int], bool]:
    """解析 episode_scope.episodes，返回 (去重升序合法正片集号列表, 是否存在非法元素或超界)。"""
    if not isinstance(raw_eps, list):
        return [], raw_eps is not None
    if len(raw_eps) > MAX_EPISODE_LIST_LEN:
        return [], True
    valid: set[int] = set()
    had_invalid = False
    for elem in raw_eps:
        v = _strict_pos_int(elem)
        if v is None:
            had_invalid = True
        else:
            valid.add(v)
    return sorted(valid), had_invalid


def _normalize_pt_evidence(
    raw_items: list[Any],
    season_number: int,
    *,
    max_ep_bound: int,
    expected_year: int | None = None,
    work_title: str = "",
) -> dict[str, Any]:
    """
    先规范化全部条目，按资源指纹去重，分别采集：
    - 已观察正片集号集合与最高集号
    - 可信整季完结包候选（按独立资源键归集，不按转载次数累加胜出）
    - 裸区间、缺口包、异季/冲突、非正片、版本差异与坏数据降级原因
    """
    valid_titles: list[str] = []
    observed_episodes: set[int] = set()
    pack_resources_by_count: dict[int, set[str]] = {}
    samples: list[str] = []
    dropped_reasons: dict[str, int] = {}
    flags = {
        "saw_bare_range": False,
        "saw_incomplete_pack": False,
        "saw_season_mismatch": False,
        "saw_edition_variant": False,
        "saw_non_regular": False,
        "saw_year_mismatch": False,
        "saw_bad_item": False,
    }

    def _drop(reason: str) -> None:
        dropped_reasons[reason] = dropped_reasons.get(reason, 0) + 1

    bounded_items = raw_items[:MAX_RAW_ITEMS] if isinstance(raw_items, list) else []
    for it in bounded_items:
        combined = ""
        ep_scope: dict[str, Any] | None = None
        if isinstance(it, str):
            combined = it.strip()
            if not combined:
                continue
        elif isinstance(it, dict):
            if isinstance(it.get("torrent"), dict):
                t_obj = it["torrent"]
                t_main = str(t_obj.get("title") or "").strip() if isinstance(t_obj.get("title"), (str, int)) else ""
                t_sub = str(t_obj.get("subtitle") or "").strip() if isinstance(t_obj.get("subtitle"), (str, int)) else ""
                combined = f"{t_main} {t_sub}".strip()
            else:
                for k in ("title", "raw_title", "name", "torrent_title", "subject"):
                    val = it.get(k)
                    if isinstance(val, str) and val.strip():
                        sub = str(it.get("subtitle") or "").strip() if isinstance(it.get("subtitle"), str) else ""
                        combined = f"{val.strip()} {sub}".strip()
                        break
            if "episode_scope" in it and it.get("episode_scope") is not None:
                if isinstance(it.get("episode_scope"), dict):
                    ep_scope = it["episode_scope"]
                else:
                    flags["saw_bad_item"] = True
                    _drop("invalid_episode_scope")
                    continue
        else:
            flags["saw_bad_item"] = True
            _drop("invalid_item_type")
            continue

        cleaned_for_meta = _strip_work_title_tokens(combined, work_title) if combined else ""
        title_seasons = _extract_torrent_seasons(combined) if combined else set()

        # 1. 多季包与第 0 季/非正片过滤
        if combined and _MULTI_SEASON_PACK_RE.search(cleaned_for_meta):
            flags["saw_season_mismatch"] = True
            _drop("multi_season_pack")
            continue
        if len(title_seasons) > 1:
            flags["saw_season_mismatch"] = True
            _drop("multi_season_title")
            continue
        if 0 in title_seasons:
            flags["saw_non_regular"] = True
            _drop("season_zero")
            continue

        # 2. 结构化季号校验与标题季号冲突拦截（无季号且无结构化上下文不得默认第一季）
        structured_season: int | None = None
        if ep_scope is not None and ep_scope.get("season_number") is not None:
            structured_season = _strict_season_int(ep_scope.get("season_number"))
            if structured_season is None:
                flags["saw_bad_item"] = True
                _drop("invalid_season_number")
                continue
            if structured_season == 0:
                flags["saw_non_regular"] = True
                _drop("season_zero")
                continue
            if title_seasons and title_seasons != {structured_season}:
                flags["saw_season_mismatch"] = True
                _drop("title_structured_season_conflict")
                continue
            if structured_season != season_number:
                flags["saw_season_mismatch"] = True
                _drop("season_mismatch")
                continue

        if title_seasons and title_seasons != {season_number}:
            flags["saw_season_mismatch"] = True
            _drop("season_mismatch")
            continue

        has_reliable_season = (title_seasons == {season_number}) or (structured_season == season_number)
        if not has_reliable_season:
            flags["saw_season_mismatch"] = True
            _drop("missing_season_context")
            continue

        # 3. 非正片（预告/花絮/特典/SP/OVA）、其他剪辑版本、明显错误年份过滤
        scope_kind = str((ep_scope or {}).get("scope_kind") or "").strip().lower()
        if scope_kind in ("special", "trailer", "extra", "non_regular"):
            flags["saw_non_regular"] = True
            _drop("non_regular_scope")
            continue
        if combined and _NON_REGULAR_TITLE_RE.search(cleaned_for_meta):
            flags["saw_non_regular"] = True
            _drop("non_regular_title")
            continue
        if combined and _EDITION_VARIANT_RE.search(cleaned_for_meta):
            flags["saw_edition_variant"] = True
            _drop("edition_variant")
            continue
        if expected_year is not None and combined:
            years_in_title = {int(ym.group(1)) for ym in _YEAR_TOKEN_RE.finditer(cleaned_for_meta)}
            if years_in_title and all(abs(y - expected_year) > 1 for y in years_in_title):
                flags["saw_year_mismatch"] = True
                _drop("year_mismatch")
                continue

        res_fp = _canonical_resource_fingerprint(it, combined or f"structured:{season_number}:{ep_scope}")
        is_ongoing = bool(combined and _ONGOING_QUALIFIER_RE.search(cleaned_for_meta))
        has_gapped_scope = False
        scope_contiguous_max: int | None = None

        # 4. 结构化 episode_scope 校验（严禁 max(episodes) 充当整季包，标准连续编号须覆盖 1..N 无缺口）
        if ep_scope is not None:
            eps_sorted, had_bad_ep = _parse_scope_episodes(ep_scope.get("episodes"))
            if had_bad_ep:
                flags["saw_bad_item"] = True
                if not eps_sorted:
                    _drop("invalid_scope_episodes")
                    continue
            if eps_sorted:
                bounded_eps = [e for e in eps_sorted if 1 <= e <= max_ep_bound]
                observed_episodes.update(bounded_eps)
                max_ep_in_scope = max(eps_sorted)
                is_contiguous_from_1 = (eps_sorted == list(range(1, max_ep_in_scope + 1)))
                if scope_kind in ("verified_season_pack", "claimed_pack"):
                    if not is_contiguous_from_1:
                        has_gapped_scope = True
                        flags["saw_incomplete_pack"] = True
                    else:
                        scope_contiguous_max = max_ep_in_scope
                        if scope_kind == "verified_season_pack" and not is_ongoing:
                            pack_resources_by_count.setdefault(max_ep_in_scope, set()).add(res_fp)
                            if combined and len(samples) < 5 and combined[:120] not in samples:
                                samples.append(combined[:120])
                        elif scope_kind == "claimed_pack":
                            # claimed_pack 不能单独确认，仅在后续同时具有明确完结声明时采纳
                            pass

        if combined:
            valid_titles.append(combined)

        # 5. 标题区间、单集与明确完结声明解析
        if combined:
            explicit_counts: set[int] = set()
            if not is_ongoing:
                for pat in _EXPLICIT_TOTAL_COUNT_PATTERNS:
                    for m in pat.finditer(cleaned_for_meta):
                        c_val = _strict_pos_int(m.group(1))
                        if c_val is not None:
                            explicit_counts.add(c_val)

            contiguous_ranges: set[int] = set()
            for pat in _CONTIGUOUS_FROM_ONE_PATTERNS:
                for m in pat.finditer(cleaned_for_meta):
                    r_end = _strict_pos_int(m.group(1))
                    if r_end is not None and r_end <= max_ep_bound:
                        contiguous_ranges.add(r_end)
                        observed_episodes.update(range(1, r_end + 1))

            for pat in SINGLE_EP_PATTERNS:
                for m in pat.finditer(cleaned_for_meta):
                    g1 = _strict_pos_int(m.group(1))
                    g2 = _strict_pos_int(m.group(2)) if m.lastindex and m.lastindex >= 2 else None
                    if g1 is not None and g1 not in _VIDEO_NOISE_NUMBERS and g1 <= max_ep_bound:
                        if g2 is not None and g2 not in _VIDEO_NOISE_NUMBERS and g1 <= g2 <= max_ep_bound:
                            observed_episodes.update(range(g1, g2 + 1))
                        else:
                            observed_episodes.add(g1)

            has_finish_word = (not is_ongoing) and bool(_STRONG_FINISH_WORD_RE.search(cleaned_for_meta))
            has_any_complete_kw = (not is_ongoing) and bool(COMPLETE_KEYWORD_RE.search(cleaned_for_meta))

            if (contiguous_ranges or scope_contiguous_max) and (is_ongoing or not has_any_complete_kw):
                if scope_kind != "verified_season_pack":
                    flags["saw_bare_range"] = True
            elif scope_kind == "claimed_pack" and scope_contiguous_max and not has_any_complete_kw:
                flags["saw_incomplete_pack"] = True

            if not is_ongoing and not has_gapped_scope:
                # 路径 A：具有 1..N 完整连续覆盖（标题 E01-EN 或结构化 1..N）且带明确完结声明，且无数字自相矛盾
                covered_n_set = set(contiguous_ranges)
                if scope_contiguous_max is not None:
                    covered_n_set.add(scope_contiguous_max)
                for cov_n in covered_n_set:
                    if has_any_complete_kw and (not explicit_counts or explicit_counts == {cov_n}):
                        pack_resources_by_count.setdefault(cov_n, set()).add(res_fp)
                        if len(samples) < 5 and combined[:120] not in samples:
                            samples.append(combined[:120])

                # 路径 B：显式“全N集/共N集”同时伴随独立完结词（Complete / 完结 / 全集 / FIN / END）且无冲突区间
                if len(explicit_counts) == 1 and has_finish_word:
                    exp_n = next(iter(explicit_counts))
                    if not covered_n_set or covered_n_set == {exp_n}:
                        pack_resources_by_count.setdefault(exp_n, set()).add(res_fp)
                        if len(samples) < 5 and combined[:120] not in samples:
                            samples.append(combined[:120])

    max_ep_seen = max(observed_episodes) if observed_episodes else 0
    complete_votes = {cnt: len(fps) for cnt, fps in pack_resources_by_count.items() if fps}
    return {
        "titles": valid_titles,
        "observed_episodes": observed_episodes,
        "max_ep_seen": max_ep_seen,
        "pack_resources_by_count": pack_resources_by_count,
        "complete_votes": complete_votes,
        "samples": samples[:5],
        "dropped_reasons": dropped_reasons,
        "flags": flags,
    }


def _extract_titles_and_scopes(raw_items: list[Any], season_number: int) -> tuple[list[str], dict[int, int], int, list[str]]:
    """兼容入口：对输入严格校验并返回 (有效本季标题, 去重整季包计数, 最高观测集号, 样例)。"""
    valid_season = _strict_season_int(season_number)
    if valid_season is None or valid_season <= 0:
        return [], {}, 0, []
    norm = _normalize_pt_evidence(raw_items, valid_season, max_ep_bound=MAX_EPISODE_NUMBER)
    return norm["titles"], norm["complete_votes"], norm["max_ep_seen"], norm["samples"]


def _detect_edition_mismatch(
    cand_values: list[int],
    *,
    source_runtimes: dict[str, int] | None = None,
    episode_runtimes: Iterable[int] | None = None,
    has_split_episode_group: bool = False,
) -> tuple[bool, dict[str, Any] | None]:
    """
    核查 10×90 分钟 vs 20×45 分钟剪辑版本差异或上下部分季差异：
    仅 2 倍等倍数关系只触发核查，存在时长反比吻合或分季分组证据时才判定 edition_mismatch。
    """
    if len(cand_values) < 2:
        return False, None
    low_c = min(cand_values)
    high_c = max(cand_values)
    if low_c <= 0 or high_c <= low_c:
        return False, None
    ep_ratio = high_c / low_c
    is_multiple_like = abs(ep_ratio - round(ep_ratio)) <= 0.15 and ep_ratio >= 1.5
    if has_split_episode_group and is_multiple_like:
        return True, {
            "reason": "split_episode_group_boundary",
            "candidates": [low_c, high_c],
        }

    rt_pool: list[int] = []
    if isinstance(source_runtimes, dict):
        for v in source_runtimes.values():
            iv = _strict_pos_int(v, max_val=600)
            if iv is not None and iv >= 10:
                rt_pool.append(iv)
    if episode_runtimes is not None:
        for v in episode_runtimes:
            iv = _strict_pos_int(v, max_val=600)
            if iv is not None and iv >= 10:
                rt_pool.append(iv)

    if len(set(rt_pool)) >= 2 and is_multiple_like:
        min_rt = min(rt_pool)
        max_rt = max(rt_pool)
        rt_ratio = max_rt / min_rt
        if rt_ratio >= 1.6 and abs((high_c * min_rt) - (low_c * max_rt)) <= 0.25 * (high_c * min_rt):
            return True, {
                "reason": "runtime_cut_inversion",
                "short_cut": {"episodes": high_c, "runtime_min": min_rt},
                "long_cut": {"episodes": low_c, "runtime_min": max_rt},
            }
    return False, None


def analyze_pt_torrents_for_episodes(
    pt_payload: Any,
    *,
    season_number: int,
    tmdb_episodes: int | None = None,
    douban_episodes: int | None = None,
    extra_candidates: dict[str, int] | None = None,
    aired_regular_episodes: Iterable[int] | None = None,
    scheduled_future_episodes: Iterable[int] | None = None,
    non_regular_episodes: Iterable[int] | None = None,
    expected_year: int | None = None,
    work_title: str = "",
    source_runtimes: dict[str, int] | None = None,
    episode_runtimes: Iterable[int] | None = None,
    has_split_episode_group: bool = False,
) -> dict[str, Any]:
    """
    纯函数集数裁决器（v2 规范化与强证据规则）：
    1. 先统一规范化并合并 arbiter_summary、结构化 episode_scope、种子标题与同版已播/未来正片分集，绝不提前返回；
    2. 过滤异季、跨季、S00/预告/花絮、错误年份、缺口清单与“更新至”未完结条目，裸区间不作完结整季包；
    3. 按资源指纹去重，10 集包与 20 集包矛盾时一律挂起 consensus_conflict，绝不按转载次数胜出；
    4. 结合同版已播正片下限、未来排期与剪辑时长/分季核查，区分已观测最高集、暂用值与最终确认值。
    """
    valid_season = _strict_season_int(season_number)
    if valid_season is None or valid_season <= 0:
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": "invalid_input",
            "evidence_level": "unavailable",
            "verified_episodes": None,
            "confirmed_episodes": None,
            "tentative_episodes": None,
            "observed_max_episode": 0,
            "evidence_lower_bound": None,
            "needs_recheck": valid_season != 0,
            "needs_recheck_reason": "invalid_season_number",
            "reason": f"季号无效({season_number!r})，跳过正片季集数裁决",
            "matched_torrents": 0,
            "max_ep_seen": 0,
            "complete_votes": {},
            "samples": [],
        }

    cand_map: dict[str, int] = {}
    t_ep = _strict_pos_int(tmdb_episodes)
    d_ep = _strict_pos_int(douban_episodes)
    if t_ep is not None:
        cand_map["tmdb"] = t_ep
    if d_ep is not None:
        cand_map["douban"] = d_ep
    if isinstance(extra_candidates, dict):
        for k, v in extra_candidates.items():
            iv = _strict_pos_int(v)
            if iv is not None and str(k) not in cand_map:
                cand_map[str(k)] = iv

    candidates_set = set(cand_map.values())
    sorted_cands = sorted(candidates_set)
    if not sorted_cands:
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": "invalid_input",
            "evidence_level": "unavailable",
            "verified_episodes": None,
            "confirmed_episodes": None,
            "tentative_episodes": None,
            "observed_max_episode": 0,
            "evidence_lower_bound": None,
            "needs_recheck": True,
            "needs_recheck_reason": "invalid_candidates",
            "reason": "缺少有效的上游候选总集数",
            "matched_torrents": 0,
            "max_ep_seen": 0,
            "complete_votes": {},
            "samples": [],
        }

    low_cand = sorted_cands[0]
    high_cand = sorted_cands[-1]
    _ = non_regular_episodes  # 非正片显式隔离，绝不混入正片下限

    aired_reg_set = {
        v for x in (aired_regular_episodes or ()) if (v := _strict_pos_int(x)) is not None
    }
    future_reg_set = {
        v for x in (scheduled_future_episodes or ()) if (v := _strict_pos_int(x)) is not None
    }
    max_aired_regular = max(aired_reg_set) if aired_reg_set else 0
    max_future_regular = max(future_reg_set) if future_reg_set else 0

    # 剪辑版本/分季边界核查（10×90min vs 20×45min 或上下部分属不同季）
    is_edition_conflict, edition_detail = _detect_edition_mismatch(
        sorted_cands,
        source_runtimes=source_runtimes,
        episode_runtimes=episode_runtimes,
        has_split_episode_group=has_split_episode_group,
    )

    # 先识别 query_mediaflow_pt 透传的显式未就绪/未请求状态，但仍结合本地已知正片分集检验
    if isinstance(pt_payload, dict) and pt_payload.get("_pt_status"):
        pt_st = str(pt_payload["_pt_status"])
        reason_map = {
            "not_requested": ("本轮未请求 MediaFlow PT（非分歧范围或沿用既有证据）", "pt_not_requested"),
            "not_configured": ("MediaFlow PT 未启用或未配置", "pt_not_configured"),
            "pending_202": ("MediaFlow PT 异步检索 202 尚未完成，已排入自动复核", "pt_async_202_pending"),
            "timeout": ("MediaFlow PT 检索超时，已排入自动复核", "pt_timeout"),
            "error": (f"MediaFlow PT 检索异常: {pt_payload.get('error') or 'unknown'}", "pt_error"),
            "recheck_after_unlock": ("人工解锁后待重新取证复核", "pt_recheck_after_unlock"),
        }
        r_text, r_code = reason_map.get(pt_st, (f"MediaFlow PT 状态异常({pt_st})", f"pt_{pt_st}"))
        obs_max = max_aired_regular
        if is_edition_conflict:
            return {
                "rule_version": PT_RULE_VERSION,
                "pt_status": "edition_mismatch",
                "evidence_level": "conflict",
                "verified_episodes": None,
                "confirmed_episodes": None,
                "tentative_episodes": None,
                "observed_max_episode": obs_max,
                "evidence_lower_bound": obs_max or None,
                "needs_recheck": True,
                "needs_recheck_reason": "edition_mismatch",
                "edition_candidates": edition_detail,
                "reason": "检测到不同剪辑时长或分季版本差异，保留原始分集并继续核查映射",
                "matched_torrents": 0,
                "max_ep_seen": obs_max,
                "complete_votes": {},
                "samples": [],
            }
        if obs_max > high_cand or max_future_regular > high_cand:
            return {
                "rule_version": PT_RULE_VERSION,
                "pt_status": "out_of_range",
                "evidence_level": "conflict",
                "verified_episodes": None,
                "confirmed_episodes": None,
                "tentative_episodes": None,
                "observed_max_episode": obs_max,
                "evidence_lower_bound": obs_max or None,
                "needs_recheck": True,
                "needs_recheck_reason": "out_of_range",
                "reason": f"同版正片已达第 {max(obs_max, max_future_regular)} 集，超出全部上游候选 {sorted_cands}",
                "matched_torrents": 0,
                "max_ep_seen": obs_max,
                "complete_votes": {},
                "samples": [],
            }
        tentative_lb: int | None = None
        if len(sorted_cands) == 2 and low_cand < obs_max <= high_cand:
            tentative_lb = high_cand
            r_code = "higher_regular_episode"
        elif len(sorted_cands) == 2 and low_cand < max_future_regular <= high_cand:
            tentative_lb = high_cand
            r_code = "future_episode_conflict"
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": pt_st,
            "evidence_level": "tentative_lower_bound" if tentative_lb else "unavailable",
            "verified_episodes": tentative_lb,
            "confirmed_episodes": None,
            "tentative_episodes": tentative_lb,
            "observed_max_episode": obs_max,
            "evidence_lower_bound": obs_max or None,
            "needs_recheck": True,
            "needs_recheck_reason": r_code,
            "reason": r_text,
            "matched_torrents": 0,
            "max_ep_seen": obs_max,
            "complete_votes": {},
            "samples": [],
        }

    arbiter, raw_items = _unwrap_open_v1_payload(pt_payload)
    max_ep_bound = max(high_cand + 24, 100)
    norm = _normalize_pt_evidence(
        raw_items,
        valid_season,
        max_ep_bound=max_ep_bound,
        expected_year=_strict_int(expected_year, min_val=1900, max_val=2100),
        work_title=work_title,
    )

    pack_resources_by_count: dict[int, set[str]] = {
        k: set(v) for k, v in norm["pack_resources_by_count"].items()
    }
    pt_max_ep = int(norm["max_ep_seen"])
    evidence_samples: list[str] = list(norm["samples"])
    matched_count = len(norm["titles"])
    arbiter_conflict = False
    arbiter_sites_str = ""
    arbiter_unit = "集"
    arbiter_matched_torrents = 0

    # 合并 MediaFlow arbiter_summary（不提前返回，须与明细、已播正片及未来排期交叉核验）
    if isinstance(arbiter, dict):
        arb_season = arbiter.get("season_number", arbiter.get("season"))
        arb_season_ok = True
        if arb_season is not None:
            parsed_arb_s = _strict_season_int(arb_season)
            if parsed_arb_s != valid_season:
                arb_season_ok = False
                norm["flags"]["saw_season_mismatch"] = True

        if arb_season_ok:
            arb_max = _strict_pos_int(arbiter.get("max_observed_episode"), max_val=max_ep_bound) or 0
            if arb_max > pt_max_ep:
                pt_max_ep = arb_max
            stats = arbiter.get("stats") if isinstance(arbiter.get("stats"), dict) else {}
            total_verified = (
                _strict_pos_int(stats.get("total_verified"))
                or _strict_pos_int(arbiter.get("total_verified_items"))
                or matched_count
            )
            matched_count = max(matched_count, total_verified)

            consensus = arbiter.get("complete_pack_consensus")
            if isinstance(consensus, dict):
                if consensus.get("conflict"):
                    arbiter_conflict = True
                elif consensus.get("has_consensus") is True:
                    c_cnt = _strict_pos_int(consensus.get("count"))
                    c_unit = str(consensus.get("unit") or "集").strip().lower()
                    c_season_raw = consensus.get("season_number", consensus.get("season"))
                    c_season_ok = (
                        c_season_raw is None or _strict_season_int(c_season_raw) == valid_season
                    )
                    sample_str = str(consensus.get("sample") or "").strip() if isinstance(consensus.get("sample"), str) else ""
                    sample_seasons = _extract_torrent_seasons(sample_str) if sample_str else set()
                    sample_clean = _strip_work_title_tokens(sample_str, work_title)
                    sample_conflict = (
                        bool(sample_seasons and sample_seasons != {valid_season})
                        or (0 in sample_seasons)
                        or bool(sample_str and _ONGOING_QUALIFIER_RE.search(sample_clean))
                        or bool(sample_str and _EDITION_VARIANT_RE.search(sample_clean))
                        or bool(sample_str and _NON_REGULAR_TITLE_RE.search(sample_clean))
                    )
                    if c_cnt is not None and c_unit in _VALID_CONSENSUS_UNITS and c_season_ok and not sample_conflict:
                        fp = _canonical_resource_fingerprint({}, sample_str) if sample_str else f"arbiter:{valid_season}:{c_cnt}"
                        pack_resources_by_count.setdefault(c_cnt, set()).add(fp)
                        arbiter_sites = [str(x) for x in (consensus.get("sites") or []) if isinstance(x, str) and x.strip()]
                        arbiter_sites_str = ",".join(arbiter_sites) or "PT"
                        arbiter_unit = str(consensus.get("unit") or "集").strip() or "集"
                        arbiter_matched_torrents = _strict_pos_int(consensus.get("matched_torrents")) or 1
                        if sample_str and sample_str[:120] not in evidence_samples:
                            evidence_samples.insert(0, sample_str[:120])

    # 合并同版已播正片作为有效下限；未来排期仅用于排除过小候选，绝不算作已观测/已播
    observed_max_ep = max(pt_max_ep, max_aired_regular)
    invalidate_below = max(observed_max_ep, max_future_regular)
    complete_votes = {cnt: len(fps) for cnt, fps in pack_resources_by_count.items() if fps}

    # 0. 版本差异优先挂起，保留原始分集不误认完结
    if is_edition_conflict:
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": "edition_mismatch",
            "evidence_level": "conflict",
            "verified_episodes": None,
            "confirmed_episodes": None,
            "tentative_episodes": None,
            "observed_max_episode": observed_max_ep,
            "evidence_lower_bound": observed_max_ep or None,
            "needs_recheck": True,
            "needs_recheck_reason": "edition_mismatch",
            "edition_candidates": edition_detail,
            "reason": "检测到不同剪辑时长或分季版本差异，保留原始分集并继续复核",
            "matched_torrents": matched_count,
            "max_ep_seen": observed_max_ep,
            "complete_votes": complete_votes,
            "samples": evidence_samples[:5],
            "dropped_reasons": norm["dropped_reasons"],
        }

    # 1. 同版正片或排期超出所有上游候选（如候选 10/20 但已核实 E21）-> 全部待查 out_of_range
    if invalidate_below > high_cand:
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": "out_of_range",
            "evidence_level": "conflict",
            "verified_episodes": None,
            "confirmed_episodes": None,
            "tentative_episodes": None,
            "observed_max_episode": observed_max_ep,
            "evidence_lower_bound": observed_max_ep or None,
            "needs_recheck": True,
            "needs_recheck_reason": "out_of_range",
            "reason": f"已核实同版正片/排期达第 {invalidate_below} 集，超出全部候选值 {sorted_cands}",
            "matched_torrents": matched_count,
            "max_ep_seen": observed_max_ep,
            "complete_votes": complete_votes,
            "samples": evidence_samples[:5],
            "dropped_reasons": norm["dropped_reasons"],
        }

    # 2. 筛选未被上游同版正片或未来排期排除的候选整季完结包
    upstream_invalidate_below = max(max_aired_regular, max_future_regular)
    packs_surviving_upstream = {
        cnt for cnt in complete_votes if cnt in candidates_set and cnt >= upstream_invalidate_below
    }
    candidate_pack_counts = {
        cnt for cnt in packs_surviving_upstream if cnt >= invalidate_below
    }
    raw_candidate_packs_any = {cnt for cnt in complete_votes if cnt in candidates_set}

    # 若两个不同候选均有完结包声明（即便 10 集包被多次转载，或 20 集包标题自身带 E01-E20），一律视为冲突，绝不按转载数裁决
    if arbiter_conflict or len(packs_surviving_upstream) >= 2:
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": "consensus_conflict",
            "evidence_level": "conflict",
            "verified_episodes": None,
            "confirmed_episodes": None,
            "tentative_episodes": None,
            "observed_max_episode": observed_max_ep,
            "evidence_lower_bound": observed_max_ep or None,
            "needs_recheck": True,
            "needs_recheck_reason": "consensus_conflict",
            "reason": f"MediaFlow PT 完结整季包存在冲突候选 ({sorted(packs_surviving_upstream) or 'arbiter_conflict'})，暂挂冲突继续复核",
            "matched_torrents": matched_count,
            "max_ep_seen": observed_max_ep,
            "complete_votes": complete_votes,
            "samples": evidence_samples[:5],
            "dropped_reasons": norm["dropped_reasons"],
        }

    # 超过两个上游候选值时，两者都不确认为最终值
    if len(sorted_cands) == 2 and len(candidate_pack_counts) == 1:
        confirmed_cnt = next(iter(candidate_pack_counts))
        vote_n = max(complete_votes.get(confirmed_cnt, 1), arbiter_matched_torrents)
        if arbiter_sites_str:
            reason_txt = (
                f"MediaFlow PT 整季包共识印证 ({confirmed_cnt}{arbiter_unit}，"
                f"站点: {arbiter_sites_str}，匹配 {vote_n} 种)"
            )
        else:
            src_label = "豆瓣" if d_ep == confirmed_cnt and t_ep != confirmed_cnt else "TMDB"
            reason_txt = f"MediaFlow PT 完结全集强证据印证 {src_label} 口径 ({confirmed_cnt} 集，独立资源 {vote_n} 份)"
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": "complete_pack_consensus",
            "evidence_level": "confirmed_complete_pack",
            "verified_episodes": confirmed_cnt,
            "confirmed_episodes": confirmed_cnt,
            "tentative_episodes": None,
            "observed_max_episode": observed_max_ep,
            "evidence_lower_bound": observed_max_ep or None,
            "needs_recheck": False,
            "needs_recheck_reason": "",
            "decision_reason": "complete_pack_consensus",
            "reason": reason_txt,
            "matched_torrents": matched_count,
            "max_ep_seen": observed_max_ep,
            "complete_votes": {**complete_votes, confirmed_cnt: vote_n},
            "samples": evidence_samples[:5],
            "dropped_reasons": norm["dropped_reasons"],
        }

    # 3. 较小候选被同版已播正片、PT 高集号或未来排期排除 -> 暂取较大候选并保留复核
    if len(sorted_cands) == 2 and low_cand < invalidate_below <= high_cand:
        if max_aired_regular > low_cand or (raw_candidate_packs_any and low_cand in raw_candidate_packs_any and observed_max_ep > low_cand):
            recheck_code = "higher_regular_episode"
            reason_txt = (
                f"已核实同版正片达第 {observed_max_ep} 集（排除较小候选 {low_cand}），"
                f"暂选 {high_cand} 集并继续复核完结证据"
            )
            status_code = "observed_lower_bound"
        elif observed_max_ep <= low_cand and max_future_regular > low_cand:
            recheck_code = "future_episode_conflict"
            reason_txt = (
                f"同版存在未来已排期正片第 {max_future_regular} 集（阻止过早确认 {low_cand} 集，不计入已播），"
                f"暂选 {high_cand} 集并继续复核"
            )
            status_code = "inconclusive"
        else:
            recheck_code = "observed_lower_bound"
            reason_txt = (
                f"MediaFlow PT 已观测到最高正片第 {observed_max_ep} 集（排除较小值 {low_cand}），"
                f"暂选 {high_cand} 集并保留复核直至出现整季完结包"
            )
            status_code = "observed_lower_bound"
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": status_code,
            "evidence_level": "tentative_lower_bound",
            "verified_episodes": high_cand,
            "confirmed_episodes": None,
            "tentative_episodes": high_cand,
            "observed_max_episode": observed_max_ep,
            "evidence_lower_bound": observed_max_ep or None,
            "needs_recheck": True,
            "needs_recheck_reason": recheck_code,
            "reason": reason_txt,
            "matched_torrents": matched_count,
            "max_ep_seen": observed_max_ep,
            "complete_votes": complete_votes,
            "samples": evidence_samples[:5],
            "dropped_reasons": norm["dropped_reasons"],
        }

    # 4. 未排除任何候选：区分无匹配、异季排除、缺口包、裸区间、多候选与普通单集证据不足
    flags = norm["flags"]
    if matched_count == 0 and not isinstance(arbiter, dict):
        if flags["saw_season_mismatch"]:
            r_code = "season_mismatch"
            r_msg = "PT 检索结果均因季号不符或缺少可靠季上下文被排除"
        elif flags["saw_edition_variant"]:
            r_code = "edition_mismatch"
            r_msg = "PT 检索结果属于其他剪辑版本，不混入主版本确认"
        else:
            r_code = "pt_no_results"
            r_msg = "PT 未搜到匹配本季的有效正片资源"
        return {
            "rule_version": PT_RULE_VERSION,
            "pt_status": "no_results",
            "evidence_level": "unavailable",
            "verified_episodes": None,
            "confirmed_episodes": None,
            "tentative_episodes": None,
            "observed_max_episode": observed_max_ep,
            "evidence_lower_bound": observed_max_ep or None,
            "needs_recheck": True,
            "needs_recheck_reason": r_code,
            "reason": r_msg,
            "matched_torrents": 0,
            "max_ep_seen": observed_max_ep,
            "complete_votes": {},
            "samples": [],
            "dropped_reasons": norm["dropped_reasons"],
        }

    if len(sorted_cands) > 2:
        inc_code = "multi_candidate_conflict"
    elif flags["saw_incomplete_pack"]:
        inc_code = "incomplete_pack"
    elif flags["saw_bare_range"]:
        inc_code = "range_only"
    else:
        inc_code = "insufficient_evidence"

    return {
        "rule_version": PT_RULE_VERSION,
        "pt_status": "inconclusive",
        "evidence_level": "inconclusive",
        "verified_episodes": None,
        "confirmed_episodes": None,
        "tentative_episodes": None,
        "observed_max_episode": observed_max_ep,
        "evidence_lower_bound": observed_max_ep or None,
        "needs_recheck": True,
        "needs_recheck_reason": inc_code,
        "reason": (
            f"PT 当前最高仅见 E{observed_max_ep:02d}（有效匹配 {matched_count} 条，原因: {inc_code}），"
            f"尚不足以确认完结总集数 {sorted_cands}"
        ),
        "matched_torrents": matched_count,
        "max_ep_seen": observed_max_ep,
        "complete_votes": complete_votes,
        "samples": evidence_samples[:5],
        "dropped_reasons": norm["dropped_reasons"],
    }


def legacy_analyze_pt_for_shadow(
    pt_payload: Any,
    *,
    season_number: int,
    tmdb_episodes: int,
    douban_episodes: int,
) -> dict[str, Any]:
    """仅用于 shadow/legacy 开关下的本地旧规则对比（捕获旧版异常，绝不额外访问网络）。"""
    try:
        low_cand = min(tmdb_episodes, douban_episodes)
        high_cand = max(tmdb_episodes, douban_episodes)
        cands = {tmdb_episodes, douban_episodes}
        if isinstance(pt_payload, dict) and pt_payload.get("_pt_status"):
            return {"confirmed_episodes": None, "tentative_episodes": None, "pt_status": str(pt_payload["_pt_status"])}
        arbiter, raw_items = _unwrap_open_v1_payload(pt_payload)
        votes: dict[int, int] = {}
        max_ep = 0
        titles: list[str] = []
        for it in raw_items:
            if isinstance(it, str) and it.strip():
                titles.append(it.strip())
            elif isinstance(it, dict) and isinstance(it.get("torrent"), dict):
                t_obj = it["torrent"]
                combined = f"{t_obj.get('title') or ''} {t_obj.get('subtitle') or ''}".strip()
                if combined:
                    titles.append(combined)
                ep_s = it.get("episode_scope")
                if isinstance(ep_s, dict):
                    sc_s = _strict_season_int(ep_s.get("season_number"))
                    if ep_s.get("season_number") is None or sc_s == season_number:
                        eps = [v for e in (ep_s.get("episodes") or []) if (v := _strict_pos_int(e)) is not None]
                        sk = str(ep_s.get("scope_kind") or "")
                        if sk in ("verified_season_pack", "claimed_pack") and eps:
                            pc = max(len(set(eps)), max(eps))
                            votes[pc] = votes.get(pc, 0) + (3 if sk == "verified_season_pack" else 1)
                        elif sk in ("single_episode", "multi_episode") and eps:
                            max_ep = max(max_ep, max(eps))
        if isinstance(arbiter, dict):
            arb_max = _strict_pos_int(arbiter.get("max_observed_episode")) or 0
            max_ep = max(max_ep, arb_max)
            cons = arbiter.get("complete_pack_consensus") or {}
            if isinstance(cons, dict) and not cons.get("conflict") and cons.get("has_consensus"):
                cc = _strict_pos_int(cons.get("count"))
                if cc in cands and (max_ep == 0 or max_ep <= cc):
                    return {"confirmed_episodes": cc, "tentative_episodes": None, "pt_status": "complete_pack_consensus"}
            if low_cand < arb_max <= high_cand:
                return {"confirmed_episodes": None, "tentative_episodes": high_cand, "pt_status": "observed_lower_bound"}
        old_s_re = re.compile(r"(?:\bS(\d{1,2})\b|\bSeason\s*(\d{1,2})\b|第([一二三四五六七八九十\d]{1,2})季)", re.IGNORECASE)
        old_full_pats = [
            re.compile(r"(?:全|共)\s*(\d{1,4})\s*[集期话話]", re.IGNORECASE),
            re.compile(r"(\d{1,4})\s*[集期话話]全", re.IGNORECASE),
            re.compile(r"(?:S\d{1,2})?\s*E(?:P)?0*1\s*[-~至–]\s*E?(?:P)?0*(\d{1,4})\b", re.IGNORECASE),
            re.compile(r"\[\s*0*1\s*[-~–]\s*0*(\d{1,4})\s*\](?:\s*\[?(?:END|FIN|完结|全集)\]?)?", re.IGNORECASE),
        ]
        for t in titles:
            ts: set[int] = set()
            for m in old_s_re.finditer(t):
                raw = m.group(1) or m.group(2) or m.group(3) or ""
                pv = _parse_cn_number(raw)
                if pv is not None:
                    ts.add(pv)
            if len(ts) > 1 or (ts and season_number not in ts) or (season_number >= 2 and not ts):
                continue
            found: set[int] = set()
            for p in old_full_pats:
                for m in p.finditer(t):
                    cnt = int(m.group(1))
                    if 1 <= cnt <= 2000:
                        found.add(cnt)
            w = 2 if COMPLETE_KEYWORD_RE.search(t) else 1
            for cnt in found:
                if cnt in cands:
                    votes[cnt] = votes.get(cnt, 0) + w
        vt = votes.get(tmdb_episodes, 0)
        vd = votes.get(douban_episodes, 0)
        if vt > 0 or vd > 0:
            if vd > vt and max_ep <= douban_episodes:
                return {"confirmed_episodes": douban_episodes, "tentative_episodes": None, "pt_status": "complete_pack_consensus"}
            if vt > vd and max_ep <= tmdb_episodes:
                return {"confirmed_episodes": tmdb_episodes, "tentative_episodes": None, "pt_status": "complete_pack_consensus"}
        if low_cand < max_ep <= high_cand:
            return {"confirmed_episodes": None, "tentative_episodes": high_cand, "pt_status": "observed_lower_bound"}
        return {"confirmed_episodes": None, "tentative_episodes": None, "pt_status": "inconclusive"}
    except Exception as exc:
        return {"confirmed_episodes": None, "tentative_episodes": None, "pt_status": f"legacy_error:{type(exc).__name__}"}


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

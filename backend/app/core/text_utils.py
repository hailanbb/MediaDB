from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any

from pypinyin import Style, lazy_pinyin
import zhconv

TZ_CST = timezone(timedelta(hours=8))

TRAILER_PATTERNS = re.compile(
    r"(先导片?|预告片?|前瞻|花絮|幕后|特辑|彩蛋|超前看|加更预告|抢先看|"
    r"\bPV\b|\bCM\b|\bTrailer\b|\bTeaser\b|\bPreview\b|\bPromo\b|\bBehind the Scenes\b)",
    re.IGNORECASE,
)

SEASON_SUFFIX_RE = re.compile(
    r"(\s*第[一二三四五六七八九十百零\d]+[季部辑期]\s*|\s*Season\s*\d+\s*|\s*S\d{1,2}\s*|\s*\(\d{4}\)\s*)$",
    re.IGNORECASE,
)

YEAR_BRACKET_RE = re.compile(r"\s*[\(（\[]\s*(?:19|20)\d{2}\s*[\)）\]]\s*")
JP_KANA_RE = re.compile(r"[\u3040-\u30ff\u31f0-\u31ff]")
CJK_RE = re.compile(r"[\u4e00-\u9fff]")
EXOTIC_SCRIPT_RE = re.compile(r"[\u0400-\u06ff\u0900-\u0e7f]")


def contains_japanese_kana(text: str | None) -> bool:
    return bool(text and JP_KANA_RE.search(text))


def has_cjk_ideographs(text: str | None) -> bool:
    return bool(text and CJK_RE.search(text))


def to_simplified(text: str | None) -> str:
    if not text:
        return ""
    cleaned = text.strip()
    if not cleaned:
        return ""
    try:
        out = zhconv.convert(cleaned, "zh-hans")
        # 修正 zhconv 常见异体简体（如 餘->馀，影视片名惯用“余”）
        return out.replace("馀", "余")
    except Exception:
        return cleaned


def clean_main_title(text: str | None) -> str:
    """清洗为纯净简体中文主标题（剔除末尾年份括号与季号）"""
    s = to_simplified(text)
    if not s:
        return ""
    s = YEAR_BRACKET_RE.sub(" ", s).strip()
    s = SEASON_SUFFIX_RE.sub("", s).strip()
    return re.sub(r"\s+", " ", s)


def make_sort_title(title: str | None) -> str:
    """根据中文/英文标题生成稳定的拼音排序标题（适配 Emby <sorttitle>）"""
    s = to_simplified(title)
    if not s:
        return ""
    parts = lazy_pinyin(s, style=Style.NORMAL, errors="default")
    joined = " ".join(p.strip().lower() for p in parts if p.strip())
    return re.sub(r"\s+", " ", joined).strip()


def make_pinyin_tokens(text: str | None) -> str:
    """生成用于全文检索的全拼 + 首字母词元"""
    s = to_simplified(text)
    if not s:
        return ""
    full = "".join(lazy_pinyin(s, style=Style.NORMAL, errors="ignore")).lower()
    initials = "".join(lazy_pinyin(s, style=Style.FIRST_LETTER, errors="ignore")).lower()
    spaced = " ".join(lazy_pinyin(s, style=Style.NORMAL, errors="ignore")).lower()
    return " ".join(x for x in {full, initials, spaced} if x)


def _alias_priority_bucket(alias: str) -> int:
    """别名展示优先级：0=纯中文译名 -> 1=纯英文/拉丁译名 -> 2=日韩文 -> 3=俄/阿/泰/希伯来等小语种"""
    if EXOTIC_SCRIPT_RE.search(alias):
        return 3
    if CJK_RE.search(alias) and not JP_KANA_RE.search(alias) and not re.search(r"[\uac00-\ud7af]", alias):
        return 0
    if re.fullmatch(r"[\x20-\x7e\u00c0-\u024f]+", alias):
        return 1
    return 2


def merge_aliases(primary_titles: list[str], raw_aliases: list[str]) -> list[str]:
    """去重并清洗多语言别名数组，优先排列中文译名与英文译名，排除与主标题重复项与过长噪音"""
    seen_lower = {t.strip().lower() for t in primary_titles if t and t.strip()}
    deduped: list[str] = []
    for item in raw_aliases:
        if not item:
            continue
        cleaned = re.sub(r"\s+", " ", item.strip())
        if not cleaned or len(cleaned) > 160:
            continue
        key = cleaned.lower()
        if key in seen_lower:
            continue
        seen_lower.add(key)
        deduped.append(cleaned)
    deduped.sort(key=_alias_priority_bucket)
    return deduped


def classify_episode_regularity(
    episode_number: int,
    title: str | None,
    en_title: str | None = None,
    source_episode_type: str | None = None,
    season_number: int = 1,
) -> tuple[bool, str]:
    """自动判定单集是否正片（is_regular）与 episode_type（standard/finale/special/trailer）"""
    if season_number == 0:
        return False, "special"
    if source_episode_type in ("trailer", "pv", "cm"):
        return False, "trailer"
    if source_episode_type == "special":
        return False, "special"
    if episode_number <= 0:
        return False, "trailer"

    combined = f"{title or ''} {en_title or ''}".strip()
    if combined and TRAILER_PATTERNS.search(combined):
        return False, "trailer"
    if source_episode_type == "finale":
        return True, "finale"
    return True, "standard"


def parse_date_safe(value: Any) -> date | None:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    if not value or not isinstance(value, str):
        return None
    s = value.strip()
    if not s:
        return None
    # 兼容 YYYY-MM-DD / YYYY/MM/DD / YYYY年MM月DD日 / YYYY-MM / YYYY
    s = s.replace("/", "-").replace("年", "-").replace("月", "-").replace("日", "")
    m = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})", s)
    if m:
        try:
            return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            return None
    m2 = re.match(r"^(\d{4})-(\d{1,2})$", s)
    if m2:
        try:
            return date(int(m2.group(1)), int(m2.group(2)), 1)
        except ValueError:
            return None
    m3 = re.match(r"^(\d{4})$", s)
    if m3:
        try:
            return date(int(m3.group(1)), 1, 1)
        except ValueError:
            return None
    return None


def parse_datetime_cst(value: Any) -> datetime | None:
    """
    解析带精确时刻的播出时间戳并统一换算至东八区 (UTC+8)：
    - 纯日期字符串（如 '2026-12-20'）返回 None，保留日期精度而非伪造 00:00:00；
    - 支持 ISO-8601（含 Z / +09:00 / +08:00）与 'YYYY-MM-DD HH:MM(:SS)'（无时区默认按东八区）。
    """
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=TZ_CST)
        return value.astimezone(TZ_CST)
    if not value or not isinstance(value, str):
        return None
    s = value.strip()
    if not s or ("T" not in s and " " not in s and ":" not in s):
        return None
    iso_s = s.replace("Z", "+00:00").replace("z", "+00:00")
    try:
        dt = datetime.fromisoformat(iso_s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=TZ_CST)
    return dt.astimezone(TZ_CST)


def to_cst_datetime(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc).astimezone(TZ_CST)
    return value.astimezone(TZ_CST)


def now_cst() -> datetime:
    return datetime.now(TZ_CST)


def today_cst() -> date:
    return now_cst().date()


def compute_payload_sha256(payload: Any) -> str:
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()

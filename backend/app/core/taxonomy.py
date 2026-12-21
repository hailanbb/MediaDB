from __future__ import annotations

from typing import Any

CN_CODES = {"CN", "TW", "HK", "MO"}
WESTERN_CODES = {
    "US", "GB", "UK", "FR", "DE", "CA", "AU", "NZ", "ES", "IT", "RU", "SU",
    "IE", "SE", "NO", "DK", "FI", "NL", "BE", "CH", "AT", "PT", "PL", "CZ",
    "HU", "RO", "GR", "IS", "LU", "MX", "BR", "AR", "CL", "CO",
}

CATEGORY_TREE: dict[str, dict[str, Any]] = {
    "movie": {
        "label": "电影",
        "sub_categories": ["华语", "欧美", "韩国", "日本", "其他"],
    },
    "tv": {
        "label": "电视剧",
        "sub_categories": ["国产剧", "欧美剧", "日剧", "韩剧", "综艺", "纪录片", "短剧", "其他"],
    },
    "anime": {
        "label": "动漫剧",
        "sub_categories": ["日本番剧", "国产动画", "欧美动画", "其他"],
    },
}

COUNTRY_ZH_MAP: dict[str, str] = {
    "CN": "中国大陆",
    "HK": "中国香港",
    "TW": "中国台湾",
    "MO": "中国澳门",
    "US": "美国",
    "GB": "英国",
    "UK": "英国",
    "JP": "日本",
    "KR": "韩国",
    "FR": "法国",
    "DE": "德国",
    "CA": "加拿大",
    "AU": "澳大利亚",
    "ES": "西班牙",
    "IT": "意大利",
    "RU": "俄罗斯",
    "IN": "印度",
    "TH": "泰国",
    "SG": "新加坡",
    "MY": "马来西亚",
    "SE": "瑞典",
    "DK": "丹麦",
    "NO": "挪威",
    "NL": "荷兰",
    "BE": "比利时",
    "CH": "瑞士",
    "IE": "爱尔兰",
    "NZ": "新西兰",
    "BR": "巴西",
    "MX": "墨西哥",
    "AR": "阿根廷",
    "PL": "波兰",
}

LANGUAGE_ZH_MAP: dict[str, str] = {
    "zh": "汉语普通话",
    "cn": "汉语普通话",
    "yue": "粤语",
    "en": "英语",
    "ja": "日语",
    "ko": "韩语",
    "fr": "法语",
    "de": "德语",
    "es": "西班牙语",
    "it": "意大利语",
    "ru": "俄语",
    "th": "泰语",
    "hi": "印地语",
    "pt": "葡萄牙语",
    "sv": "瑞典语",
    "da": "丹麦语",
    "no": "挪威语",
    "nl": "荷兰语",
}

SHORT_DRAMA_KEYWORDS = ("短剧", "微短剧", "竖屏", "短片", "迷你短剧", "Short")
VARIETY_KEYWORDS = ("真人秀", "脱口秀", "综艺", "选秀", "访谈", "晚会", "Reality", "Talk", "Game Show", "Variety")
DOC_KEYWORDS = ("纪录", "纪录片", "Documentary", "自然纪录", "历史纪录")
DEFAULT_SHORT_DRAMA_MAX_MINUTES = 20


def get_short_drama_max_minutes(runtime_cfg: dict[str, Any] | None = None) -> int:
    """统一读取短剧时长阈值配置入口，避免各业务路径阈值漂移"""
    fusion_cfg = (runtime_cfg or {}).get("fusion") or {}
    try:
        return max(5, int(fusion_cfg.get("short_drama_max_minutes", DEFAULT_SHORT_DRAMA_MAX_MINUTES)))
    except (TypeError, ValueError):
        return DEFAULT_SHORT_DRAMA_MAX_MINUTES


def is_valid_category(category_group: str, sub_category: str) -> bool:
    cfg = CATEGORY_TREE.get(category_group)
    return bool(cfg and sub_category in cfg["sub_categories"])


def apply_work_classification(
    work: Any,
    *,
    runtime_cfg: dict[str, Any] | None = None,
    respect_locks: bool = True,
) -> tuple[str, str]:
    """统一执行作品分类推导并严格尊重 category_group / sub_category 字段锁"""
    locks = (getattr(work, "field_locks", None) or {}) if respect_locks else {}
    cg_locked = bool(locks.get("category_group"))
    sub_locked = bool(locks.get("sub_category"))
    if cg_locked and sub_locked:
        return work.category_group, work.sub_category

    short_max = get_short_drama_max_minutes(runtime_cfg)
    cg, sub = classify_work(
        media_type=work.media_type,
        is_anime=bool(work.is_anime),
        origin_country=work.origin_country,
        original_language=work.original_language,
        genres=work.genres,
        tags=work.tags,
        episode_run_time=work.episode_run_time,
        short_drama_max_minutes=short_max,
    )
    if not cg_locked:
        work.category_group = cg
    if not sub_locked:
        if work.category_group == cg:
            work.sub_category = sub
        elif not is_valid_category(work.category_group, work.sub_category):
            subs = (CATEGORY_TREE.get(work.category_group) or {}).get("sub_categories") or ["其他"]
            work.sub_category = subs[-1]
    return work.category_group, work.sub_category


def classify_work(
    *,
    media_type: str,
    is_anime: bool,
    origin_country: list[str] | None,
    original_language: str | None,
    genres: list[str] | None,
    tags: list[str] | None = None,
    episode_run_time: int | None = None,
    short_drama_max_minutes: int = 20,
) -> tuple[str, str]:
    """
    统一推导作品一级分类 (movie / tv / anime) 与二级子分类：
    - 电影：华语 | 欧美 | 韩国 | 日本 | 其他
    - 电视剧：先判形态（短剧 → 综艺 → 纪录片），其余按地区归入（国产剧 | 欧美剧 | 日剧 | 韩剧 | 其他）
    - 动漫剧：日本番剧 | 国产动画 | 欧美动画 | 其他
    """
    countries = {str(c).strip().upper() for c in (origin_country or []) if c}
    lang = (original_language or "").strip().lower()
    genre_tag_list = [str(x).strip() for x in ((genres or []) + (tags or [])) if x]
    combined_gt = " | ".join(genre_tag_list)
    anime_flag = bool(is_anime or any("动画" in g or g.lower() == "animation" for g in (genres or [])))

    is_cn = bool(countries & CN_CODES) or lang in ("zh", "cn", "yue") or any(c in ("中国大陆", "中国", "中国香港", "中国台湾") for c in (origin_country or []))
    is_kr = ("KR" in countries) or lang == "ko" or ("韩国" in (origin_country or []))
    is_jp = ("JP" in countries) or lang == "ja" or ("日本" in (origin_country or []))
    is_west = bool(countries & WESTERN_CODES) or lang in ("en", "fr", "de", "es", "it", "ru", "pt")

    if media_type == "movie":
        if is_cn:
            return "movie", "华语"
        if is_kr:
            return "movie", "韩国"
        if is_jp:
            return "movie", "日本"
        if is_west:
            return "movie", "欧美"
        return "movie", "其他"

    if anime_flag:
        if is_jp:
            return "anime", "日本番剧"
        if is_cn:
            return "anime", "国产动画"
        if is_west:
            return "anime", "欧美动画"
        return "anime", "其他"

    # 电视剧（非动漫）：先识别综艺 / 纪录片 / 短剧形态，再按地区划分剧情剧
    if any(k.lower() in combined_gt.lower() for k in VARIETY_KEYWORDS):
        return "tv", "综艺"
    if any(k.lower() in combined_gt.lower() for k in DOC_KEYWORDS):
        return "tv", "纪录片"
    if any(k.lower() in combined_gt.lower() for k in SHORT_DRAMA_KEYWORDS) or (
        episode_run_time is not None and 0 < int(episode_run_time) <= max(5, short_drama_max_minutes)
    ):
        return "tv", "短剧"

    if is_cn:
        return "tv", "国产剧"
    if is_west:
        return "tv", "欧美剧"
    if is_jp:
        return "tv", "日剧"
    if is_kr:
        return "tv", "韩剧"
    return "tv", "其他"


def format_countries_zh(codes: list[str] | None) -> list[str]:
    out: list[str] = []
    for raw in codes or []:
        c = str(raw).strip()
        if not c:
            continue
        zh = COUNTRY_ZH_MAP.get(c.upper(), c)
        if zh not in out:
            out.append(zh)
    return out


def format_language_zh(code: str | None) -> str:
    if not code:
        return ""
    c = code.strip().lower()
    return LANGUAGE_ZH_MAP.get(c, code.strip())


GENRE_ZH_SPLITS: dict[str, list[str]] = {
    "animation": ["动画"],
    "action": ["动作"],
    "adventure": ["冒险"],
    "action & adventure": ["动作", "冒险"],
    "动作冒险": ["动作", "冒险"],
    "sci-fi & fantasy": ["科幻", "奇幻"],
    "science fiction": ["科幻"],
    "sci-fi": ["科幻"],
    "scifi": ["科幻"],
    "fantasy": ["奇幻"],
    "drama": ["剧情"],
    "comedy": ["喜剧"],
    "crime": ["犯罪"],
    "mystery": ["悬疑"],
    "thriller": ["惊悚"],
    "horror": ["恐怖"],
    "romance": ["爱情"],
    "family": ["家庭"],
    "kids": ["儿童"],
    "documentary": ["纪录片"],
    "reality": ["真人秀"],
    "talk": ["脱口秀"],
    "war & politics": ["战争", "政治"],
    "war": ["战争"],
    "politics": ["政治"],
    "history": ["历史"],
    "music": ["音乐"],
    "musical": ["歌舞"],
    "western": ["西部"],
    "soap": ["肥皂剧"],
    "news": ["新闻"],
    "tv movie": ["电视电影"],
    "biography": ["传记"],
    "sport": ["运动"],
    "sports": ["运动"],
}


def normalize_genres_zh(raw_genres: list[str] | None) -> list[str]:
    """将多源中英文题材标签统一映射为纯净豆瓣风格简体中文标签并去重"""
    out: list[str] = []
    for item in raw_genres or []:
        s = str(item or "").strip()
        if not s:
            continue
        mapped = GENRE_ZH_SPLITS.get(s.lower()) or GENRE_ZH_SPLITS.get(s)
        targets = mapped if mapped else [s]
        for t in targets:
            tc = t.strip()
            if tc and tc not in out:
                out.append(tc)
    return out


STUDIO_PLATFORM_ZH_MAP: dict[str, str] = {
    "tencent video": "腾讯视频",
    "wetv": "腾讯视频",
    "iqiyi": "爱奇艺",
    "youku": "优酷",
    "mango tv": "芒果TV",
    "bilibili": "哔哩哔哩",
    "china central television": "中央电视台",
    "cctv": "中央电视台",
    "hunan television": "湖南卫视",
    "hunan broadcasting system": "湖南卫视",
    "dragon television": "东方卫视",
    "dragon tv": "东方卫视",
    "jiangsu television": "江苏卫视",
    "zhejiang television": "浙江卫视",
    "beijing television": "北京卫视",
    "new classics media": "新丽电视",
    "new classics television": "新丽电视",
    "xinli": "新丽电视",
    "daylight entertainment": "正午阳光",
    "huace film & tv": "华策影视",
    "zhejiang huace film & tv": "华策影视",
    "linmon pictures": "柠萌影视",
    "strawbear entertainment": "稻草熊影业",
    "youhug media": "耀客传媒",
    "china film group corporation": "中国电影集团",
    "bona film group": "博纳影业",
    "enlight pictures": "光线影业",
    "wanda pictures": "万达影视",
    "toei animation": "东映动画",
}

LANGUAGE_REVERSE_MAP: dict[str, str] = {
    "汉语普通话": "zh",
    "普通话": "zh",
    "国语": "zh",
    "中文": "zh",
    "粤语": "yue",
    "英语": "en",
    "日语": "ja",
    "韩语": "ko",
    "法语": "fr",
    "德语": "de",
    "西班牙语": "es",
    "意大利语": "it",
    "俄语": "ru",
    "泰语": "th",
}


def normalize_studios_zh(raw_studios: list[str] | None) -> list[str]:
    """将国内外常见影视出品方与播出平台英文名归一化为规范中文名并去重"""
    out: list[str] = []
    for item in raw_studios or []:
        s = str(item or "").strip()
        if not s:
            continue
        mapped = STUDIO_PLATFORM_ZH_MAP.get(s.lower()) or s
        if mapped not in out:
            out.append(mapped)
    return out


def normalize_language_code(raw_lang: str | None) -> str:
    if not raw_lang:
        return ""
    s = raw_lang.strip()
    return LANGUAGE_REVERSE_MAP.get(s, s.lower())

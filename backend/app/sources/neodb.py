from __future__ import annotations

import asyncio
from collections import OrderedDict
import copy
import re
import time
from typing import Any
from urllib.parse import urlsplit, urlunsplit
import weakref

from app.core.limiter import rate_circuit_manager
from app.core.text_utils import to_simplified
from app.sources.base import BaseSourceClient, CircuitOpenError, SourceFetchError

DOUBAN_ID_RE = re.compile(r"movie\.douban\.com/subject/(\d+)")
BANGUMI_ID_RE = re.compile(r"(?:bgm\.tv|bangumi\.tv|chii\.in)/subject/(\d+)")
TMDB_TV_RE = re.compile(r"themoviedb\.org/tv/(\d+)")
TMDB_MOVIE_RE = re.compile(r"themoviedb\.org/movie/(\d+)")
IMDB_ID_RE = re.compile(r"imdb\.com/title/(tt\d+)")
TVDB_ID_RE = re.compile(r"thetvdb\.com/(?:dereferrer/series/|series/)(\d+)")

# 受控最终路由缓存：按 (base_url, media_type, is_season, uuid) -> (resolved_path, resource_kind)
_NEODB_ROUTE_CACHE: OrderedDict[tuple[str, str, bool, str], tuple[str, str]] = OrderedDict()
_NEODB_ROUTE_CACHE_MAX = 2048

# 确认无匹配（仅限真实 404/空结果，严禁缓存 429/202/5xx）短期负缓存：按 (base_url, norm_external_url) -> expires_monotonic
_NEODB_NEGATIVE_URL_CACHE: OrderedDict[tuple[str, str], float] = OrderedDict()
_NEODB_NEGATIVE_URL_TTL_SEC = 1800.0
_NEODB_NEGATIVE_URL_CACHE_MAX = 4096

# v1.2.13 T5：已验证外链反查正缓存（仅缓存含有效 uuid/id 的 200 结果，严禁缓存 202/429/空结果）：(base_url, norm_external_url) -> (expires_monotonic, payload)
_NEODB_POSITIVE_URL_CACHE: OrderedDict[tuple[str, str], tuple[float, dict[str, Any]]] = OrderedDict()
_NEODB_POSITIVE_URL_TTL_SEC = 21600.0
_NEODB_POSITIVE_URL_CACHE_MAX = 4096

# 按事件循环隔离的外部 URL 并发单飞合并表（singleflight），防止同一 URL 并发发出多次 /api/catalog/fetch
_NEODB_INFLIGHT_URL_LOOKUPS: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, str], asyncio.Future[dict[str, Any] | None]]
] = weakref.WeakKeyDictionary()

# v1.2.14 P1-3：按事件循环隔离的规范化 UUID 并发单飞合并表，防止同 UUID 并发重复请求
_NEODB_INFLIGHT_UUID_LOOKUPS: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, str, bool, str], asyncio.Future[dict[str, Any] | None]]
] = weakref.WeakKeyDictionary()

# 追踪曾返回 202 的外链/UUID 以便统计 202 -> 200 转正次数
_NEODB_SEEN_202_KEYS: OrderedDict[str, float] = OrderedDict()

# v1.2.18 P1-2：同批到期 UUID 重验滑窗配额（仅在集中到期突发或 429 恢复爬坡期分散重验，绝不提前请求、绝不续写过期验证）
_NEODB_EXPIRY_REVERIFY_WINDOW: OrderedDict[str, float] = OrderedDict()
_NEODB_EXPIRY_WINDOW_SEC = 60.0

_NEODB_REDUCTION_STATS: dict[str, int] = {
    "external_singleflight_merged": 0,
    "uuid_singleflight_merged": 0,
    "external_positive_cache_hits": 0,
    "external_negative_cache_hits": 0,
    "external_cache_expired": 0,
    "uuid_route_cache_hits": 0,
    "uuid_snapshot_reused_saved": 0,
    "uuid_bound_checks": 0,
    "uuid_bypass": 0,
    "uuid_eligible": 0,
    "uuid_missing_or_changed": 0,
    "uuid_expired": 0,
    "uuid_expiry_dispersed_deferred": 0,
    "uuid_invalid_timestamp": 0,
    "uuid_reused_under_6h": 0,
    "uuid_reused_6h_to_24h": 0,
    "uuid_reused_over_24h": 0,
    "accepted_202_count": 0,
    "same_key_recheck_202": 0,
    "promoted_202_to_200": 0,
    "promoted_202_to_200_ms_sum": 0,
    "rejected_mismatch_200": 0,
}


def try_acquire_neodb_expiry_reverify_slot(
    work_key: str,
    *,
    max_per_minute: int = 8,
    in_429_ramp: bool = False,
) -> tuple[bool, str]:
    """
    v1.2.18 P1-2：分散同批到期 UUID 重验：
    - 正常单条或低频到期立刻放行 (True, "expired_reverify")；
    - 429 恢复爬坡期自动收紧为每分钟最多 2 条到期重验，非爬坡期默认每分钟最多 8 条；
    - 超额时返回 (False, "ramp_dispersed"|"burst_dispersed")，调用方延后至下轮且绝不续写过期验证时间。
    """
    now_m = time.monotonic()
    for k in [key for key, ts in _NEODB_EXPIRY_REVERIFY_WINDOW.items() if now_m - ts >= _NEODB_EXPIRY_WINDOW_SEC]:
        _NEODB_EXPIRY_REVERIFY_WINDOW.pop(k, None)
    eff_cap = max(1, min(int(max_per_minute), 2 if in_429_ramp else int(max_per_minute)))
    if len(_NEODB_EXPIRY_REVERIFY_WINDOW) >= eff_cap:
        return False, ("ramp_dispersed" if in_429_ramp else "burst_dispersed")
    _NEODB_EXPIRY_REVERIFY_WINDOW[f"{work_key}:{now_m:.6f}"] = now_m
    while len(_NEODB_EXPIRY_REVERIFY_WINDOW) > 256:
        _NEODB_EXPIRY_REVERIFY_WINDOW.popitem(last=False)
    return True, ("expired_reverify_ramp" if in_429_ramp else "expired_reverify")


def reset_neodb_expiry_reverify_window() -> None:
    _NEODB_EXPIRY_REVERIFY_WINDOW.clear()


def get_neodb_reduction_stats() -> dict[str, int]:
    return dict(_NEODB_REDUCTION_STATS)


def reset_neodb_reduction_stats() -> None:
    for k in _NEODB_REDUCTION_STATS:
        _NEODB_REDUCTION_STATS[k] = 0
    _NEODB_EXPIRY_REVERIFY_WINDOW.clear()


def bump_neodb_reduction_counter(key: str, delta: int = 1) -> None:
    if key in _NEODB_REDUCTION_STATS:
        _NEODB_REDUCTION_STATS[key] = int(_NEODB_REDUCTION_STATS.get(key, 0)) + int(delta)


def normalize_neodb_external_url(raw_url: str) -> str:
    s = (raw_url or "").strip()
    if not s:
        return ""
    parts = urlsplit(s)
    scheme = (parts.scheme or "https").lower()
    if scheme == "http":
        scheme = "https"
    netloc = (parts.netloc or "").lower()
    if netloc == "themoviedb.org":
        netloc = "www.themoviedb.org"
    elif netloc == "imdb.com":
        netloc = "www.imdb.com"
    path = re.sub(r"/+", "/", (parts.path or "")).rstrip("/")
    return urlunsplit((scheme, netloc, path, "", ""))


def _cache_positive_external_url(
    key: tuple[str, str],
    payload: dict[str, Any],
    ttl_sec: float = _NEODB_POSITIVE_URL_TTL_SEC,
) -> None:
    _NEODB_POSITIVE_URL_CACHE[key] = (time.monotonic() + max(5.0, float(ttl_sec)), copy.deepcopy(payload))
    _NEODB_POSITIVE_URL_CACHE.move_to_end(key)
    while len(_NEODB_POSITIVE_URL_CACHE) > _NEODB_POSITIVE_URL_CACHE_MAX:
        _NEODB_POSITIVE_URL_CACHE.popitem(last=False)


def _get_positive_external_url_cached(key: tuple[str, str]) -> dict[str, Any] | None:
    entry = _NEODB_POSITIVE_URL_CACHE.get(key)
    if entry is None:
        return None
    exp, payload = entry
    if time.monotonic() >= exp:
        _NEODB_POSITIVE_URL_CACHE.pop(key, None)
        _NEODB_REDUCTION_STATS["external_cache_expired"] += 1
        return None
    return copy.deepcopy(payload)


def _cache_negative_external_url(key: tuple[str, str], ttl_sec: float = _NEODB_NEGATIVE_URL_TTL_SEC) -> None:
    _NEODB_NEGATIVE_URL_CACHE[key] = time.monotonic() + max(5.0, float(ttl_sec))
    _NEODB_NEGATIVE_URL_CACHE.move_to_end(key)
    while len(_NEODB_NEGATIVE_URL_CACHE) > _NEODB_NEGATIVE_URL_CACHE_MAX:
        _NEODB_NEGATIVE_URL_CACHE.popitem(last=False)


def _is_negative_external_url_cached(key: tuple[str, str]) -> bool:
    exp = _NEODB_NEGATIVE_URL_CACHE.get(key)
    if exp is None:
        return False
    if time.monotonic() >= exp:
        _NEODB_NEGATIVE_URL_CACHE.pop(key, None)
        return False
    return True


def _cache_route(key: tuple[str, str, bool, str], resolved_path: str, resource_kind: str) -> None:
    _NEODB_ROUTE_CACHE[key] = (resolved_path, resource_kind)
    _NEODB_ROUTE_CACHE.move_to_end(key)
    while len(_NEODB_ROUTE_CACHE) > _NEODB_ROUTE_CACHE_MAX:
        _NEODB_ROUTE_CACHE.popitem(last=False)


def clear_neodb_route_cache() -> None:
    _NEODB_ROUTE_CACHE.clear()
    _NEODB_NEGATIVE_URL_CACHE.clear()
    _NEODB_POSITIVE_URL_CACHE.clear()
    _NEODB_SEEN_202_KEYS.clear()
    reset_neodb_reduction_stats()


def _extract_canonical_neodb_ids(raw: dict[str, Any], final_url: str = "") -> set[str]:
    """从 NeoDB 响应中的 uuid / id / url 字段提取规范化主体主键集合，用于校验响应归属。"""
    ids: set[str] = set()
    raw_uuid = str(raw.get("uuid") or "").strip()
    if raw_uuid:
        ids.add(raw_uuid)
    for field_name in ("id", "url"):
        raw_v = str(raw.get(field_name) or "").strip()
        if not raw_v:
            continue
        p = (urlsplit(raw_v).path or raw_v).strip("/")
        if not p:
            continue
        seg = p.split("/")[-1].strip()
        if seg:
            ids.add(seg)
    return ids


def _infer_resource_kind(raw: dict[str, Any], final_url: str = "", default_media_type: str = "tv") -> str:
    """
    v1.2.15 P0-B：严格按响应显式 category/type 与规范路径判定条目类型，
    严禁因 default_media_type=='movie' 掩盖响应体中明确的 tv/book/music 等跨类型返回！
    """
    cat = str(raw.get("category") or raw.get("type") or "").strip().lower()
    url_field = str(raw.get("url") or raw.get("id") or "").strip().lower()
    path = (urlsplit(final_url).path or "").lower() if final_url else ""

    if cat in ("book", "music", "game", "podcast", "performance"):
        return cat
    if "season" in cat or "/tv/season/" in url_field or raw.get("season_number") is not None:
        return "tv_season"
    if cat in ("tv", "tvshow", "tv_show", "series", "episode"):
        return "tv"
    if cat == "movie":
        return "movie"

    for seg_src in (url_field, path):
        if not seg_src:
            continue
        if "/tv/season/" in seg_src:
            return "tv_season"
        if "/tv/" in seg_src:
            return "tv"
        if "/movie/" in seg_src:
            return "movie"
        for non_vid in ("/book/", "/music/", "/game/", "/podcast/"):
            if non_vid in seg_src:
                return non_vid.strip("/")

    return "movie" if default_media_type == "movie" else "tv"


class NeoDBClient(BaseSourceClient):
    """NeoDB (https://neodb.social) 跨站路由枢纽与中文资料主力源"""

    source_name = "neodb"

    @property
    def base_url(self) -> str:
        return (self.cfg.get("base_url") or "https://neodb.social").rstrip("/")

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json", "User-Agent": "MediaDB/1.0"}
        token = (self.cfg.get("access_token") or "").strip()
        if token:
            headers["Authorization"] = f"Bearer {token}"
        return headers

    async def health_check(self) -> dict[str, Any]:
        data = await self.request_json(
            "GET",
            f"{self.base_url}/api/catalog/search",
            params={"query": "鬼灭", "category": "tv"},
            headers=self._headers(),
            retries=0,
            operation="neodb_health",
        )
        count = len(data.get("data", [])) if isinstance(data, dict) else 0
        return {"ok": True, "operation": "neodb_health", "sample_hits": count}

    async def fetch_by_external_url(self, external_url: str) -> dict[str, Any] | None:
        """
        利用 NeoDB /api/catalog/fetch 凭外部 URL 反查词条与跨站 external_resources（D4 优化）：
        - 按规范化外部 URL 并发单飞合并（singleflight），同一时刻相同链接仅向 NeoDB 发 1 次请求；
        - 仅对确认无结果（HTTP 404 或空载荷）做短期负缓存；429 只遵守冷却，202 延后核验，绝不缓存为查无结果；
        - retries=0：遇到 429 本轮立即停止并登记 operation 级冷却，禁止无退避二次冲击或立即改道搜索。
        """
        norm_url = normalize_neodb_external_url(external_url)
        if not norm_url:
            return None
        cache_key = (self.base_url, norm_url)
        pos_cached = _get_positive_external_url_cached(cache_key)
        if pos_cached is not None:
            _NEODB_REDUCTION_STATS["external_positive_cache_hits"] += 1
            return pos_cached
        if _is_negative_external_url_cached(cache_key):
            _NEODB_REDUCTION_STATS["external_negative_cache_hits"] += 1
            return None

        loop = asyncio.get_running_loop()
        inflight_map = _NEODB_INFLIGHT_URL_LOOKUPS.setdefault(loop, {})
        existing_fut = inflight_map.get(cache_key)
        if existing_fut is not None:
            _NEODB_REDUCTION_STATS["external_singleflight_merged"] += 1
            shared_res = await asyncio.shield(existing_fut)
            return copy.deepcopy(shared_res) if shared_res is not None else None

        fut: asyncio.Future[dict[str, Any] | None] = loop.create_future()
        inflight_map[cache_key] = fut
        try:
            res_payload = await self._fetch_by_external_url_once(norm_url, cache_key)
            if not fut.done():
                fut.set_result(res_payload)
            return copy.deepcopy(res_payload) if res_payload is not None else None
        except BaseException as exc:
            if not fut.done():
                fut.set_exception(exc)
                _ = fut.exception()
            raise
        finally:
            if inflight_map.get(cache_key) is fut:
                inflight_map.pop(cache_key, None)

    async def _fetch_by_external_url_once(
        self,
        external_url: str,
        cache_key: tuple[str, str],
    ) -> dict[str, Any] | None:
        try:
            res = await self.request_json_with_meta(
                "GET",
                f"{self.base_url}/api/catalog/fetch",
                params={"url": external_url},
                headers=self._headers(),
                retries=0,
                operation="neodb_fetch_external",
                inline_retry_max_seconds=0.0,
            )
            data = res.data
            if res.status_code == 202:
                # v1.2.14 P0-3：先判状态码！202 无论载荷是否携带 uuid/id 均一律走 accepted_pending，绝不写正负缓存、绝不直接验真
                _NEODB_REDUCTION_STATS["accepted_202_count"] += 1
                ext_202_k = f"ext:{external_url}"
                if ext_202_k in _NEODB_SEEN_202_KEYS:
                    _NEODB_REDUCTION_STATS["same_key_recheck_202"] += 1
                else:
                    _NEODB_SEEN_202_KEYS[ext_202_k] = time.monotonic()
                while len(_NEODB_SEEN_202_KEYS) > 2048:
                    _NEODB_SEEN_202_KEYS.popitem(last=False)
                msg = str(data.get("message") or "NeoDB 已受理外部链接抓取，处理中") if isinstance(data, dict) else "NeoDB 202 处理中"
                pending_uuid = str(data.get("uuid") or data.get("id") or "").strip() if isinstance(data, dict) else ""
                return {
                    "_neodb_status": "accepted_pending",
                    "external_url": external_url,
                    "pending_uuid": pending_uuid,
                    "message": msg[:200],
                    "status_code": 202,
                }
            if res.status_code == 200 and isinstance(data, dict) and (data.get("uuid") or data.get("id")):
                rkind_ext = _infer_resource_kind(data, res.final_url)
                if rkind_ext not in ("movie", "tv", "tv_season"):
                    _NEODB_REDUCTION_STATS["rejected_mismatch_200"] += 1
                    rate_circuit_manager.record_business_rejection("neodb", operation="neodb_fetch_external", reason="media_type_mismatch")
                    raise SourceFetchError(
                        self.source_name,
                        f"NeoDB 外链返回非影视类别 ({rkind_ext})",
                        status_code=res.status_code,
                        operation="neodb_fetch_external",
                        retryable=False,
                        error_kind="media_type_mismatch",
                    )
                if f"ext:{external_url}" in _NEODB_SEEN_202_KEYS:
                    seen_m = _NEODB_SEEN_202_KEYS.pop(f"ext:{external_url}", None)
                    _NEODB_REDUCTION_STATS["promoted_202_to_200"] += 1
                    if seen_m is not None:
                        _NEODB_REDUCTION_STATS["promoted_202_to_200_ms_sum"] += int(max(0.0, (time.monotonic() - seen_m) * 1000.0))
                out = dict(data)
                out["_neodb_resource_kind"] = rkind_ext
                out["_neodb_final_path"] = urlsplit(res.final_url).path
                pos_ttl = float(self.cfg.get("external_url_cache_ttl_seconds") or _NEODB_POSITIVE_URL_TTL_SEC)
                rate_circuit_manager.confirm_business_success("neodb", operation="neodb_fetch_external")
                _cache_positive_external_url(cache_key, out, ttl_sec=pos_ttl)
                return out
            if data in (None, {}, []):
                _cache_negative_external_url(cache_key)
                return None
            raise SourceFetchError(
                self.source_name,
                "NeoDB /api/catalog/fetch 返回非预期结构",
                status_code=res.status_code,
                operation="neodb_fetch_external",
                retryable=False,
                error_kind="parse_error",
            )
        except SourceFetchError as exc:
            if exc.status_code == 404:
                _cache_negative_external_url(cache_key)
                return None
            raise
        except CircuitOpenError:
            raise

    async def fetch_by_uuid(
        self,
        uuid: str,
        media_type: str = "tv",
        is_season: bool = False,
        *,
        expected_season_number: int | None = None,
    ) -> dict[str, Any] | None:
        """
        按 UUID 拉取 NeoDB 条目（v1.2.14 P0-3/P1-3 + v1.2.15 P0-B）：
        - 按规范化 (media_type, is_season, expected_season_number, uuid) 并发单飞合并；
        - 先判状态码：202 有无 ID 均返回 accepted_pending，绝不直接落库验真；
        - 200 严格校验 uuid / id / url 规范主键、媒体类型与季归属，冲突一律拒绝且绝不写缓存。
        """
        norm_uuid = str(uuid or "").strip()
        if not norm_uuid:
            return None
        sf_key = (self.base_url, media_type, bool(is_season), f"{norm_uuid}:{expected_season_number if expected_season_number is not None else ''}")
        loop = asyncio.get_running_loop()
        inflight_map = _NEODB_INFLIGHT_UUID_LOOKUPS.setdefault(loop, {})
        existing_fut = inflight_map.get(sf_key)
        if existing_fut is not None:
            _NEODB_REDUCTION_STATS["uuid_singleflight_merged"] += 1
            shared = await asyncio.shield(existing_fut)
            return copy.deepcopy(shared) if shared is not None else None

        fut: asyncio.Future[dict[str, Any] | None] = loop.create_future()
        inflight_map[sf_key] = fut
        try:
            res_out = await self._fetch_by_uuid_once(
                norm_uuid,
                media_type=media_type,
                is_season=is_season,
                expected_season_number=expected_season_number,
            )
            if not fut.done():
                fut.set_result(res_out)
            return copy.deepcopy(res_out) if res_out is not None else None
        except BaseException as exc:
            if not fut.done():
                fut.set_exception(exc)
                _ = fut.exception()
            raise
        finally:
            if inflight_map.get(sf_key) is fut:
                inflight_map.pop(sf_key, None)

    async def _fetch_by_uuid_once(
        self,
        norm_uuid: str,
        *,
        media_type: str = "tv",
        is_season: bool = False,
        expected_season_number: int | None = None,
    ) -> dict[str, Any] | None:
        cache_key = (self.base_url, media_type, bool(is_season), norm_uuid)
        default_path = (
            f"/api/movie/{norm_uuid}"
            if media_type == "movie"
            else (f"/api/tv/season/{norm_uuid}" if is_season else f"/api/tv/{norm_uuid}")
        )
        cached = _NEODB_ROUTE_CACHE.get(cache_key)
        candidate_paths = [cached[0], default_path] if (cached and cached[0] != default_path) else [default_path]

        for idx, path in enumerate(candidate_paths):
            used_cache = cached is not None and idx == 0 and path != default_path
            if used_cache:
                _NEODB_REDUCTION_STATS["uuid_route_cache_hits"] += 1
            endpoint = f"{self.base_url}{path}"
            try:
                res = await self.request_json_with_meta(
                    "GET",
                    endpoint,
                    headers=self._headers(),
                    retries=0,
                    operation="neodb_fetch_uuid",
                    inline_retry_max_seconds=0.0,
                )
                if res.status_code == 202:
                    _NEODB_REDUCTION_STATS["accepted_202_count"] += 1
                    u202_k = f"uuid:{norm_uuid}"
                    if u202_k in _NEODB_SEEN_202_KEYS:
                        _NEODB_REDUCTION_STATS["same_key_recheck_202"] += 1
                    else:
                        _NEODB_SEEN_202_KEYS[u202_k] = time.monotonic()
                    while len(_NEODB_SEEN_202_KEYS) > 2048:
                        _NEODB_SEEN_202_KEYS.popitem(last=False)
                    msg = str(res.data.get("message") or "NeoDB UUID 202 处理中") if isinstance(res.data, dict) else "NeoDB 202 处理中"
                    return {
                        "_neodb_status": "accepted_pending",
                        "pending_uuid": norm_uuid,
                        "message": msg[:200],
                        "status_code": 202,
                    }
                if not isinstance(res.data, dict) or not res.data:
                    rate_circuit_manager.record_business_rejection("neodb", operation="neodb_fetch_uuid", reason="invalid_payload")
                    if used_cache:
                        _NEODB_ROUTE_CACHE.pop(cache_key, None)
                        continue
                    return None
                out = dict(res.data)
                canon_ids = _extract_canonical_neodb_ids(out, res.final_url)
                if not canon_ids or norm_uuid not in canon_ids or (
                    out.get("uuid") and str(out["uuid"]).strip() != norm_uuid
                ):
                    _NEODB_REDUCTION_STATS["rejected_mismatch_200"] += 1
                    _NEODB_ROUTE_CACHE.pop(cache_key, None)
                    rate_circuit_manager.record_business_rejection("neodb", operation="neodb_fetch_uuid", reason="uuid_mismatch")
                    raise SourceFetchError(
                        self.source_name,
                        f"NeoDB UUID 主键错配 (请求={norm_uuid}, 返回={sorted(canon_ids)})",
                        status_code=res.status_code,
                        operation="neodb_fetch_uuid",
                        retryable=False,
                        error_kind="uuid_mismatch",
                    )
                rkind = _infer_resource_kind(out, res.final_url, default_media_type=media_type)
                final_path = urlsplit(res.final_url).path or path
                type_conflict = (
                    (media_type == "movie" and rkind != "movie")
                    or (media_type == "tv" and rkind not in ("tv", "tv_season"))
                    or (is_season and rkind == "movie")
                )
                if type_conflict:
                    rate_circuit_manager.record_business_rejection("neodb", operation="neodb_fetch_uuid", reason="media_type_mismatch")
                    _NEODB_ROUTE_CACHE.pop(cache_key, None)
                    if used_cache:
                        continue
                    _NEODB_REDUCTION_STATS["rejected_mismatch_200"] += 1
                    raise SourceFetchError(
                        self.source_name,
                        f"NeoDB 条目类型与作品不匹配 (expected={media_type}, got={rkind})",
                        status_code=res.status_code,
                        operation="neodb_fetch_uuid",
                        retryable=False,
                        error_kind="media_type_mismatch",
                    )
                if expected_season_number is not None and out.get("season_number") is not None:
                    try:
                        ret_sn = int(out["season_number"])
                        if ret_sn != int(expected_season_number):
                            _NEODB_REDUCTION_STATS["rejected_mismatch_200"] += 1
                            _NEODB_ROUTE_CACHE.pop(cache_key, None)
                            rate_circuit_manager.record_business_rejection("neodb", operation="neodb_fetch_uuid", reason="season_mismatch")
                            raise SourceFetchError(
                                self.source_name,
                                f"NeoDB 季归属错配 (expected=S{expected_season_number}, got=S{ret_sn})",
                                status_code=res.status_code,
                                operation="neodb_fetch_uuid",
                                retryable=False,
                                error_kind="season_mismatch",
                            )
                    except (TypeError, ValueError) as exc:
                        rate_circuit_manager.record_business_rejection("neodb", operation="neodb_fetch_uuid", reason="season_mismatch")
                        raise SourceFetchError("neodb", "NeoDB 季号非法", operation="neodb_fetch_uuid",
                                               error_kind="season_mismatch", retryable=False) from exc
                rate_circuit_manager.confirm_business_success("neodb", operation="neodb_fetch_uuid")
                if f"uuid:{norm_uuid}" in _NEODB_SEEN_202_KEYS:
                    seen_u = _NEODB_SEEN_202_KEYS.pop(f"uuid:{norm_uuid}", None)
                    _NEODB_REDUCTION_STATS["promoted_202_to_200"] += 1
                    if seen_u is not None:
                        _NEODB_REDUCTION_STATS["promoted_202_to_200_ms_sum"] += int(max(0.0, (time.monotonic() - seen_u) * 1000.0))
                if final_path.startswith("/api/"):
                    _cache_route(cache_key, final_path, rkind)
                out["_neodb_resource_kind"] = rkind
                out["_neodb_final_path"] = final_path
                out["_neodb_redirect_hops"] = res.redirect_hops
                return out
            except SourceFetchError as exc:
                if exc.status_code == 404:
                    _NEODB_ROUTE_CACHE.pop(cache_key, None)
                    if used_cache:
                        continue
                    return None
                raise
            except CircuitOpenError:
                raise
        return None

    async def search_catalog(self, query: str, media_type: str = "tv", page: int = 1) -> list[dict[str, Any]]:
        category = "movie" if media_type == "movie" else "tv"
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/api/catalog/search",
                params={"query": query, "category": category, "page": page},
                headers=self._headers(),
                retries=0,
                operation="neodb_search",
            )
            if isinstance(data, dict):
                return list(data.get("data") or [])
        except SourceFetchError as exc:
            if exc.status_code == 404:
                return []
            raise
        except CircuitOpenError:
            raise
        return []

    async def fetch_trending_tv(self) -> list[dict[str, Any]]:
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/api/trending/tv",
                headers=self._headers(),
                retries=0,
                operation="neodb_trending",
            )
            return list(data) if isinstance(data, list) else list((data or {}).get("data") or [])
        except Exception:
            return []

    @staticmethod
    def extract_external_ids(raw: dict[str, Any]) -> dict[str, str]:
        """从 NeoDB external_resources 自动提取跨站 ID（豆瓣、Bangumi、TMDB、IMDb、TVDB）"""
        out: dict[str, str] = {}
        uuid = raw.get("uuid")
        if uuid:
            out["neodb"] = str(uuid)
        for res in raw.get("external_resources") or []:
            url = (res.get("url") or "") if isinstance(res, dict) else str(res)
            if not url:
                continue
            if m := DOUBAN_ID_RE.search(url):
                out["douban"] = m.group(1)
            elif m := BANGUMI_ID_RE.search(url):
                out["bangumi"] = m.group(1)
            elif m := IMDB_ID_RE.search(url):
                out["imdb"] = m.group(1)
            elif m := TVDB_ID_RE.search(url):
                out["tvdb"] = m.group(1)
            elif m := TMDB_TV_RE.search(url):
                out["tmdb"] = m.group(1)
            elif m := TMDB_MOVIE_RE.search(url):
                out["tmdb_movie"] = m.group(1)
        return out

    def normalize(self, raw: dict[str, Any]) -> dict[str, Any]:
        ext_ids = self.extract_external_ids(raw)
        resource_kind = str(raw.get("_neodb_resource_kind") or _infer_resource_kind(raw))
        zh_title = ""
        en_title = ""
        aliases: list[str] = []
        orig_langs = {str(x).lower().split("-")[0] for x in (raw.get("language") or []) if x}
        areas = {str(x).upper() for x in ((raw.get("origin_country") or []) + (raw.get("area") or [])) if x}
        if "JP" in areas:
            orig_langs.add("ja")
        if "KR" in areas:
            orig_langs.add("ko")
        allowed_lang_prefixes = {"zh", "yue", "en"} | orig_langs

        for item in raw.get("localized_title") or []:
            lang = (item.get("lang") or "").lower()
            lang_prefix = lang.split("-")[0]
            text = (item.get("text") or "").strip()
            if not text:
                continue
            if not lang_prefix or lang_prefix in allowed_lang_prefixes:
                aliases.append(text)
            if lang in ("zh-cn", "zh-hans", "zh") and not zh_title:
                zh_title = to_simplified(text)
            elif lang == "en" and not en_title:
                en_title = text

        if not zh_title:
            zh_title = to_simplified(raw.get("display_title") or raw.get("title") or "")

        zh_desc = ""
        for item in raw.get("localized_description") or []:
            lang = (item.get("lang") or "").lower()
            text = (item.get("text") or "").strip()
            if lang in ("zh-cn", "zh-hans", "zh") and text:
                zh_desc = to_simplified(text)
                break
        if not zh_desc:
            zh_desc = to_simplified(raw.get("description") or raw.get("brief") or "")

        for alt in raw.get("other_title") or []:
            if alt:
                aliases.append(str(alt).strip())

        rating_val = raw.get("rating")
        rating = {"score": round(float(rating_val), 1), "votes": int(raw.get("rating_count") or 0)} if rating_val else None
        ep_count = raw.get("episode_count")
        total_episodes = int(ep_count) if isinstance(ep_count, int) and ep_count > 0 else None

        return {
            "neodb_uuid": str(raw.get("uuid") or ""),
            "resource_kind": resource_kind,
            "external_ids": ext_ids,
            "title": zh_title,
            "original_title": (raw.get("orig_title") or raw.get("title") or "").strip(),
            "en_title": en_title,
            "aliases": aliases,
            "overview": zh_desc,
            "rating": rating,
            "year": raw.get("year"),
            "total_episodes": total_episodes,
            "season_number": raw.get("season_number"),
            "poster_source_url": raw.get("cover_image_url"),
            "genres": [to_simplified(g) for g in (raw.get("genre") or []) if g],
            "area": list(raw.get("area") or []),
            "url": f"{self.base_url}{raw.get('url')}" if str(raw.get("url") or "").startswith("/") else (raw.get("url") or ""),
        }

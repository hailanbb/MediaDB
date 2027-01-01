from __future__ import annotations

from collections import OrderedDict, deque
import asyncio
import copy
from datetime import datetime, timedelta, timezone
import re
import time
from typing import Any
import weakref

from bs4 import BeautifulSoup

from app.core.limiter import CircuitOpenError, rate_circuit_manager
from app.core.text_utils import parse_date_safe, to_simplified
from app.sources.base import BaseSourceClient, SourceFetchError

# 按事件循环隔离的豆瓣同条目并发单飞合并表（singleflight），防止同 subject_id 并发发出重复网络请求（P1 减量）
_DOUBAN_INFLIGHT_SUBJECTS: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, str, str], asyncio.Future[dict[str, Any]]]
] = weakref.WeakKeyDictionary()

# v1.2.12 H8：按事件循环隔离的豆瓣同名并发搜索单飞合并表
_DOUBAN_INFLIGHT_SEARCHES: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, str, str, int, int], asyncio.Future[list[dict[str, Any]]]]
] = weakref.WeakKeyDictionary()

# v1.2.14 P1-2：同一条目同一类型反复 404 计数（供诊断错类型与失效绑定，绝不自动解绑）
_DOUBAN_ITEM_404_COUNTS: dict[str, int] = {}

# v1.2.15 P0-C/P1-C：重复双 404 可失效短退避（首轮 6h，重复升至 24h，绝不解绑已有绑定，人工核验/新证据可失效）
_DOUBAN_DOUBLE_404_BACKOFF: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
_DOUBAN_DOUBLE_404_MAX = 4096

# v1.2.15 P1-C + v1.2.18 P1-2：Web 回退命中率保护 + 单条目独立 24h -> 72h -> 168h Web 404 退避（不升级为整源熔断）
_DOUBAN_WEB_FALLBACK_RESULTS: deque[tuple[float, bool]] = deque(maxlen=40)
_DOUBAN_WEB_FALLBACK_SUPPRESS_UNTIL: float = 0.0
_DOUBAN_WEB_404_BACKOFF: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
_DOUBAN_WEB_404_MAX = 4096

# v1.2.14 4.3(4)：保护暂缓与保留就绪按来源独立拆分计数，避免其他源混入豆瓣指标
_PROTECTION_DEFERRED_BY_SOURCE: dict[str, int] = {"douban": 0, "neodb": 0, "bangumi": 0, "tmdb": 0}
_PROTECTED_READY_BY_SOURCE: dict[str, int] = {"douban": 0, "neodb": 0, "bangumi": 0, "tmdb": 0}

# 豆瓣请求减量与延期分列统计（严格区分“确认免抓”与“预算暂缓”，绝不混淆）
_DOUBAN_REDUCTION_STATS: dict[str, int] = {
    "singleflight_merged": 0,
    "search_singleflight_merged": 0,
    "subject_reused_saved": 0,
    "subject_404_count": 0,
    "subject_kind_fallback_404": 0,
    "subject_double_404_backoff_skipped": 0,
    "web_fallback_throttled_404": 0,
    "web_404_item_backoff_skipped": 0,
    "subject_id_mismatch_rejected": 0,
    "subject_type_mismatch_rejected": 0,
    "subject_invalid_payload": 0,
    "web_invalid_html_rejected": 0,
    "search_all_bad_candidates_rejected": 0,
    "subresources_reused_saved": 0,
    "subresources_deferred": 0,
    "subresources_refetched": 0,
    "celebrities_saved": 0,
    "desc_html_saved": 0,
    "rating_saved": 0,
    "mapping_backoff_skipped": 0,
    "no_match_cache_skipped": 0,
    "protection_deferred_count": 0,
    "protected_ready_preserved": 0,
    "valid_old_subresource_preserved": 0,
    "valid_old_subject_preserved": 0,
    "optional_subrequests_billed": 0,
    "manual_optional_override_billed": 0,
    "optional_ramp_deferred": 0,
    "zero_req_cooling_rescheduled": 0,
    "db_prequeue_cooling_parked": 0,
}

_DOUBAN_SEARCH_REASON_STATS: dict[str, int] = {
    "no_binding": 0,
    "binding_invalid": 0,
    "manual_unbind": 0,
    "low_confidence": 0,
    "cached_no_match": 0,
    "unavailable": 0,
    "new_work": 0,
    "other": 0,
}

_DOUBAN_SEARCH_SENT_BY_REASON: dict[str, int] = {
    "no_binding": 0,
    "binding_invalid": 0,
    "manual_unbind": 0,
    "low_confidence": 0,
    "new_work": 0,
    "other": 0,
}

_DOUBAN_SEARCH_OUTCOME_STATS: dict[str, int] = {
    "matched": 0,
    "low_confidence": 0,
    "confirmed_empty": 0,
    "cached_no_match": 0,
    "error": 0,
}

_DOUBAN_SEARCH_ORIGIN_STATS: dict[str, int] = {
    "patrol_recheck": 0,
    "patrol_airing": 0,
    "patrol_freshness": 0,
    "emby_batch": 0,
    "user_explicit": 0,
    "legacy_batch": 0,
    "other": 0,
}


def bump_douban_reduction_counter(key: str, delta: int = 1, *, source: str = "douban") -> None:
    if key == "protection_deferred_count":
        src_k = str(source or "douban").strip().lower()
        _PROTECTION_DEFERRED_BY_SOURCE[src_k] = int(_PROTECTION_DEFERRED_BY_SOURCE.get(src_k, 0)) + int(delta)
    elif key == "protected_ready_preserved":
        src_k = str(source or "douban").strip().lower()
        _PROTECTED_READY_BY_SOURCE[src_k] = int(_PROTECTED_READY_BY_SOURCE.get(src_k, 0)) + int(delta)
    if key in _DOUBAN_REDUCTION_STATS:
        _DOUBAN_REDUCTION_STATS[key] = int(_DOUBAN_REDUCTION_STATS.get(key, 0)) + int(delta)


def invalidate_douban_double_404_backoff(douban_id: str | None = None) -> None:
    """新证据或人工核验触发时失效指定或全部豆瓣双 404 及单条目 Web 404 退避记录。"""
    if not douban_id:
        _DOUBAN_DOUBLE_404_BACKOFF.clear()
        _DOUBAN_WEB_404_BACKOFF.clear()
        return
    did = str(douban_id).strip()
    for k in [key for key in _DOUBAN_DOUBLE_404_BACKOFF if key[1] == did]:
        _DOUBAN_DOUBLE_404_BACKOFF.pop(k, None)
    for k in [key for key in _DOUBAN_WEB_404_BACKOFF if key[1] == did]:
        _DOUBAN_WEB_404_BACKOFF.pop(k, None)


def record_douban_search_telemetry(
    *,
    search_reason: str = "",
    task_origin: str = "",
    actually_sent: bool = False,
    outcome: str = "",
    sent_only: bool = False,
) -> None:
    if sent_only:
        r = str(search_reason or "").strip().lower()
        if r not in _DOUBAN_SEARCH_SENT_BY_REASON:
            r = "other"
        if actually_sent:
            _DOUBAN_SEARCH_SENT_BY_REASON[r] += 1
        return
    if search_reason or task_origin:
        r = str(search_reason or "").strip().lower()
        if r not in _DOUBAN_SEARCH_REASON_STATS:
            r = "other"
        _DOUBAN_SEARCH_REASON_STATS[r] += 1
        if actually_sent and r in _DOUBAN_SEARCH_SENT_BY_REASON:
            _DOUBAN_SEARCH_SENT_BY_REASON[r] += 1
        o = str(task_origin or "").strip().lower()
        if o not in _DOUBAN_SEARCH_ORIGIN_STATS:
            o = "other"
        _DOUBAN_SEARCH_ORIGIN_STATS[o] += 1
    if outcome:
        oc = str(outcome).strip().lower()
        if oc in _DOUBAN_SEARCH_OUTCOME_STATS:
            _DOUBAN_SEARCH_OUTCOME_STATS[oc] += 1


def get_douban_reduction_stats() -> dict[str, Any]:
    top_404 = dict(sorted(_DOUBAN_ITEM_404_COUNTS.items(), key=lambda kv: kv[1], reverse=True)[:50])
    return {
        **dict(_DOUBAN_REDUCTION_STATS),
        "search_by_reason": dict(_DOUBAN_SEARCH_REASON_STATS),
        "search_sent_by_reason": dict(_DOUBAN_SEARCH_SENT_BY_REASON),
        "search_outcomes": dict(_DOUBAN_SEARCH_OUTCOME_STATS),
        "search_by_origin": dict(_DOUBAN_SEARCH_ORIGIN_STATS),
        "protection_deferred_by_source": dict(_PROTECTION_DEFERRED_BY_SOURCE),
        "protected_ready_by_source": dict(_PROTECTED_READY_BY_SOURCE),
        "repeated_item_404_counts": top_404,
    }


def reset_douban_reduction_stats() -> None:
    for k in _DOUBAN_REDUCTION_STATS:
        _DOUBAN_REDUCTION_STATS[k] = 0
    for k in _DOUBAN_SEARCH_REASON_STATS:
        _DOUBAN_SEARCH_REASON_STATS[k] = 0
    for k in _DOUBAN_SEARCH_SENT_BY_REASON:
        _DOUBAN_SEARCH_SENT_BY_REASON[k] = 0
    for k in _DOUBAN_SEARCH_OUTCOME_STATS:
        _DOUBAN_SEARCH_OUTCOME_STATS[k] = 0
    for k in _DOUBAN_SEARCH_ORIGIN_STATS:
        _DOUBAN_SEARCH_ORIGIN_STATS[k] = 0
    for k in list(_PROTECTION_DEFERRED_BY_SOURCE.keys()):
        _PROTECTION_DEFERRED_BY_SOURCE[k] = 0
    for k in list(_PROTECTED_READY_BY_SOURCE.keys()):
        _PROTECTED_READY_BY_SOURCE[k] = 0
    _DOUBAN_ITEM_404_COUNTS.clear()
    _DOUBAN_DOUBLE_404_BACKOFF.clear()
    _DOUBAN_WEB_FALLBACK_RESULTS.clear()
    global _DOUBAN_WEB_FALLBACK_SUPPRESS_UNTIL
    _DOUBAN_WEB_FALLBACK_SUPPRESS_UNTIL = 0.0

MOBILE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 MicroMessenger/8.0.48",
    "Referer": "https://servicewechat.com/wx2f9b06c1de1ccfca/91/page-frame.html",
    "Accept": "application/json, text/plain, */*",
}

WEB_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Referer": "https://movie.douban.com/",
    "Accept-Language": "zh-CN,zh;q=0.9",
}

DOUBAN_PLACEHOLDER_IMAGE_PATTERNS = (
    "personage-default",
    "celebrity-default",
    "user_normal.jpg",
    "user_large.jpg",
    "movie_default",
    "tv_default",
    "default-medium.png",
    "default-large.png",
)


def is_douban_placeholder_image(url: str | None) -> bool:
    """识别豆瓣已知默认占位头像/封面路径，避免下载无意义的默认占位图"""
    if not url:
        return False
    low = str(url).strip().lower()
    if "doubanio.com" not in low and "douban.com" not in low:
        return False
    return any(pat in low for pat in DOUBAN_PLACEHOLDER_IMAGE_PATTERNS)


def filter_douban_image_url(url: str | None) -> str | None:
    if not url:
        return None
    if is_douban_placeholder_image(url):
        rate_circuit_manager.record_image_request("douban_placeholder", is_placeholder=True)
        return None
    return url


class DoubanClient(BaseSourceClient):
    """豆瓣采集器：支持「移动端 Rexxar/Frodo 接口 → 登录 Cookie 网页端兜底」+ 独立国内/住宅代理槽 + 自动熔断"""

    source_name = "douban"

    def _web_headers(self) -> dict[str, str]:
        h = dict(WEB_HEADERS)
        cookie = (self.cfg.get("cookie") or "").strip()
        if cookie:
            h["Cookie"] = cookie
        return h

    def _mobile_headers(self) -> dict[str, str]:
        h = dict(MOBILE_HEADERS)
        cookie = (self.cfg.get("cookie") or "").strip()
        if cookie:
            h["Cookie"] = cookie
        return h

    async def health_check(self) -> dict[str, Any]:
        items = await self.fetch_hot_tv(limit=3)
        return {"ok": True, "operation": "douban_hot_tv", "sample_items": len(items), "exit_mode": self.exit_mode}

    async def fetch_subject(
        self,
        douban_id: str,
        media_type: str = "tv",
        *,
        reuse_subresources_from: dict[str, Any] | None = None,
        reusable_sub_targets: set[str] | None = None,
        optional_budget_allowed: bool = True,
        is_aged_optional: bool = False,
        force_optional: bool = False,
        bill_per_subrequest: bool = False,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        """
        优先移动端结构化 JSON，失败且允许时降级登录 Cookie 网页端；触发风控/熔断时严禁切通道继续请求：
        - 同一事件循环内相同 subject_id 并发请求自动 singleflight 合并；
        - 传入脱敏 target_key=f"subject:{douban_id}"，单条 400 参数异常隔离该条目绝不误触发整源 900s 熔断；
        - 支持按字段时效复用已有演职员/简介/评分分布子资源，并支持按实发子请求逐项扣减可选预算（v1.2.13 T4）。
        """
        did = str(douban_id or "").strip()
        if force_refresh:
            invalidate_douban_double_404_backoff(did)
        reuse_sig = ",".join(sorted(reusable_sub_targets)) if reusable_sub_targets else ""
        sf_key = (
            media_type,
            did,
            f"{reuse_sig}|opt={int(bool(optional_budget_allowed))}|aged={int(bool(is_aged_optional))}|fopt={int(bool(force_optional))}|bps={int(bool(bill_per_subrequest))}|fr={int(bool(force_refresh))}",
        )
        loop = asyncio.get_running_loop()
        inflight_map = _DOUBAN_INFLIGHT_SUBJECTS.setdefault(loop, {})
        existing_fut = inflight_map.get(sf_key)
        if existing_fut is not None:
            _DOUBAN_REDUCTION_STATS["singleflight_merged"] += 1
            shared_res = await asyncio.shield(existing_fut)
            return copy.deepcopy(shared_res)

        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        inflight_map[sf_key] = fut
        try:
            res = await self._fetch_subject_once(
                did,
                media_type=media_type,
                reuse_subresources_from=reuse_subresources_from,
                reusable_sub_targets=reusable_sub_targets,
                optional_budget_allowed=optional_budget_allowed,
                is_aged_optional=is_aged_optional,
                force_optional=force_optional,
                bill_per_subrequest=bill_per_subrequest,
                force_refresh=force_refresh,
            )
            if not fut.done():
                fut.set_result(res)
            return copy.deepcopy(res)
        except BaseException as exc:
            if not fut.done():
                fut.set_exception(exc)
                _ = fut.exception()
            raise
        finally:
            if inflight_map.get(sf_key) is fut:
                inflight_map.pop(sf_key, None)

    async def _fetch_subject_once(
        self,
        douban_id: str,
        media_type: str = "tv",
        *,
        reuse_subresources_from: dict[str, Any] | None = None,
        reusable_sub_targets: set[str] | None = None,
        optional_budget_allowed: bool = True,
        is_aged_optional: bool = False,
        force_optional: bool = False,
        bill_per_subrequest: bool = False,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        last_err: Exception | None = None
        expected_did = str(douban_id or "").strip()
        if not expected_did:
            raise SourceFetchError("douban", "请求的豆瓣条目 ID 为空", operation="douban_subject", retryable=False, error_kind="invalid_id", request_sent=False)
        tk = f"subject:{expected_did}"
        backoff_key = (str(media_type or "tv").strip().lower(), expected_did)
        now_ep = time.time()
        if not force_refresh and not force_optional:
            b_entry = _DOUBAN_DOUBLE_404_BACKOFF.get(backoff_key)
            if b_entry is not None:
                if float(b_entry.get("until_epoch", 0.0)) > now_ep:
                    _DOUBAN_REDUCTION_STATS["subject_double_404_backoff_skipped"] += 1
                    until_dt = datetime.fromtimestamp(float(b_entry["until_epoch"]), tz=timezone.utc)
                    raise SourceFetchError(
                        "douban",
                        f"豆瓣条目 {expected_did} 处于重复双 404 短退避期（至 {until_dt.isoformat()}，未解绑原绑定）",
                        status_code=404,
                        operation="douban_subject",
                        retryable=False,
                        error_kind="double_404_backoff",
                        retry_after_at=until_dt,
                        request_sent=False,
                    )
                _DOUBAN_DOUBLE_404_BACKOFF.pop(backoff_key, None)

        frodo_404_kinds = 0
        kinds_order = ("tv", "movie") if media_type == "tv" else ("movie", "tv")
        if self.cfg.get("enable_frodo_api", True):
            for k_idx, kind in enumerate(kinds_order):
                try:
                    data = await self.request_json(
                        "GET",
                        f"https://m.douban.com/rexxar/api/v2/{kind}/{expected_did}",
                        headers=self._mobile_headers(),
                        retries=1,
                        operation="douban_subject",
                        target_key=tk,
                    )
                    if not isinstance(data, dict) or not data.get("id"):
                        _DOUBAN_REDUCTION_STATS["subject_invalid_payload"] += 1
                        rate_circuit_manager.record_business_rejection("douban", operation="douban_subject", reason="invalid_payload")
                        raise SourceFetchError(
                            "douban",
                            f"豆瓣详情返回结构异常或缺少条目 ID ({expected_did})",
                            operation="douban_subject",
                            retryable=False,
                            error_kind="invalid_payload",
                        )
                    returned_did = str(data.get("id") or "").strip()
                    if returned_did != expected_did:
                        _DOUBAN_REDUCTION_STATS["subject_id_mismatch_rejected"] += 1
                        rate_circuit_manager.record_business_rejection("douban", operation="douban_subject", reason="id_mismatch")
                        raise SourceFetchError(
                            "douban",
                            f"豆瓣详情返回 ID 错配 (请求={expected_did}, 返回={returned_did})",
                            operation="douban_subject",
                            retryable=False,
                            error_kind="id_mismatch",
                        )
                    ret_type = str(data.get("type") or "").strip().lower()
                    if ret_type in ("book", "music", "game", "drama", "event", "app"):
                        _DOUBAN_REDUCTION_STATS["subject_invalid_payload"] += 1
                        rate_circuit_manager.record_business_rejection("douban", operation="douban_subject", reason="media_type_mismatch")
                        raise SourceFetchError(
                            "douban",
                            f"豆瓣条目类型非影视 ({expected_did}: type={ret_type})",
                            operation="douban_subject",
                            retryable=False,
                            error_kind="media_type_mismatch",
                        )
                    # v1.2.15 P0-C：严格核对 TV/Movie 媒体类别冲突（保留合理迷你剧/剧集判断，拒绝 TV 请求收到明确 movie 或 movie 收到明确 tv）
                    explicit_is_tv = data.get("is_tv") if isinstance(data.get("is_tv"), bool) else None
                    raw_ep_c = data.get("episodes_count")
                    ep_cnt_i = int(raw_ep_c) if isinstance(raw_ep_c, int) and not isinstance(raw_ep_c, bool) else 0
                    if media_type == "tv" and ret_type == "movie" and explicit_is_tv is not True and ep_cnt_i <= 1:
                        _DOUBAN_REDUCTION_STATS["subject_type_mismatch_rejected"] += 1
                        rate_circuit_manager.record_business_rejection("douban", operation="douban_subject", reason="media_type_mismatch")
                        raise SourceFetchError(
                            "douban",
                            f"豆瓣详情媒体类型冲突 (请求=tv, 返回=movie, id={expected_did})",
                            operation="douban_subject",
                            retryable=False,
                            error_kind="media_type_mismatch",
                        )
                    if media_type == "movie" and (ret_type == "tv" or explicit_is_tv is True or ep_cnt_i > 1):
                        _DOUBAN_REDUCTION_STATS["subject_type_mismatch_rejected"] += 1
                        rate_circuit_manager.record_business_rejection("douban", operation="douban_subject", reason="media_type_mismatch")
                        raise SourceFetchError(
                            "douban",
                            f"豆瓣详情媒体类型冲突 (请求=movie, 返回={ret_type or 'tv'}, id={expected_did})",
                            operation="douban_subject",
                            retryable=False,
                            error_kind="media_type_mismatch",
                        )
                    ret_title = str(data.get("title") or "").strip()
                    if not ret_title:
                        _DOUBAN_REDUCTION_STATS["subject_invalid_payload"] += 1
                        rate_circuit_manager.record_business_rejection("douban", operation="douban_subject", reason="missing_required_fields")
                        raise SourceFetchError(
                            "douban",
                            f"豆瓣详情缺少必需字段 title ({expected_did})",
                            operation="douban_subject",
                            retryable=False,
                            error_kind="missing_required_fields",
                        )
                    rate_circuit_manager.confirm_business_success("douban", operation="douban_subject")
                    subj_now_iso = datetime.now(timezone.utc).isoformat()
                    data["_subject_last_success_at"] = subj_now_iso
                    data["_subject_attempted_at"] = subj_now_iso
                    data.pop("_subject_reused_only", None)
                    _DOUBAN_DOUBLE_404_BACKOFF.pop(backoff_key, None)
                    await self._enrich_frodo_subresources(
                        kind,
                        expected_did,
                        data,
                        reuse_from=reuse_subresources_from,
                        reusable_targets=reusable_sub_targets,
                        optional_budget_allowed=optional_budget_allowed,
                        is_aged_optional=is_aged_optional,
                        force_optional=force_optional,
                        bill_per_subrequest=bill_per_subrequest,
                    )
                    rate_circuit_manager.record_channel_hit("douban", "frodo_ok")
                    return {"channel": "frodo", "raw": data, "normalized": self.normalize_frodo(data)}
                except CircuitOpenError:
                    raise
                except SourceFetchError as exc:
                    last_err = exc
                    if exc.is_blocked or exc.status_code in (403, 418, 429):
                        raise
                    if exc.error_kind in ("id_mismatch", "media_type_mismatch", "missing_required_fields", "invalid_payload"):
                        raise
                    if exc.status_code == 400 and exc.error_kind == "item_400_isolated":
                        raise
                    if exc.status_code == 404:
                        frodo_404_kinds += 1
                        if k_idx == 0:
                            _DOUBAN_REDUCTION_STATS["subject_kind_fallback_404"] += 1
                        continue
                    break
            if frodo_404_kinds >= len(kinds_order):
                _DOUBAN_REDUCTION_STATS["subject_404_count"] += 1
                item_404_key = f"{media_type}:{expected_did}"
                hits_now = int(_DOUBAN_ITEM_404_COUNTS.get(item_404_key, 0)) + 1
                _DOUBAN_ITEM_404_COUNTS[item_404_key] = hits_now
                # 重复双 404 登记可失效短退避（首轮 6h，重复升至 24h），绝不自动解绑原绑定
                backoff_h = 6 if hits_now <= 1 else 24
                _DOUBAN_DOUBLE_404_BACKOFF[backoff_key] = {
                    "until_epoch": time.time() + float(backoff_h * 3600),
                    "hits": hits_now,
                    "backoff_hours": backoff_h,
                }
                _DOUBAN_DOUBLE_404_BACKOFF.move_to_end(backoff_key)
                while len(_DOUBAN_DOUBLE_404_BACKOFF) > _DOUBAN_DOUBLE_404_MAX:
                    _DOUBAN_DOUBLE_404_BACKOFF.popitem(last=False)

        global _DOUBAN_WEB_FALLBACK_SUPPRESS_UNTIL
        if self.cfg.get("enable_web_fallback", True):
            # v1.2.18 P1-2：单条目独立 Web 404 阶梯退避（24h -> 72h -> 168h），避免无收益重复 Web 404
            if not force_refresh and not force_optional:
                w404_entry = _DOUBAN_WEB_404_BACKOFF.get(backoff_key)
                if w404_entry is not None:
                    if float(w404_entry.get("until_epoch", 0.0)) > time.time():
                        _DOUBAN_REDUCTION_STATS["web_404_item_backoff_skipped"] += 1
                        until_w404 = datetime.fromtimestamp(float(w404_entry["until_epoch"]), tz=timezone.utc)
                        raise SourceFetchError(
                            "douban",
                            f"豆瓣条目 {expected_did} 处于单条目 Web 404 退避期（至 {until_w404.isoformat()}，未解绑原绑定）",
                            status_code=404,
                            operation="douban_web_subject",
                            retryable=False,
                            error_kind="double_404_confirmed" if frodo_404_kinds >= len(kinds_order) else "web_404_backoff",
                            retry_after_at=until_w404,
                            request_sent=False,
                        )
                    _DOUBAN_WEB_404_BACKOFF.pop(backoff_key, None)
            # 若 Frodo 已双 404 且近期 Web 回退持续 0% 命中（连续 >=5 次 404），非强刷时暂缓无效 Web 回退
            if frodo_404_kinds >= len(kinds_order) and not force_refresh and not force_optional and time.time() < _DOUBAN_WEB_FALLBACK_SUPPRESS_UNTIL:
                _DOUBAN_REDUCTION_STATS["web_fallback_throttled_404"] += 1
                raise SourceFetchError(
                    "douban",
                    f"豆瓣条目 {expected_did} 双 404 且 Web 回退命中率保护中",
                    status_code=404,
                    operation="douban_web_subject",
                    retryable=False,
                    error_kind="double_404_confirmed",
                    request_sent=True,
                )
            try:
                _, final_web_url, html = await self.request_text(
                    f"https://movie.douban.com/subject/{expected_did}/",
                    headers=self._web_headers(),
                    operation="douban_web_subject",
                    target_key=tk,
                )
            except SourceFetchError as wexc:
                if wexc.status_code == 404:
                    _DOUBAN_WEB_FALLBACK_RESULTS.append((time.time(), False))
                    recent_5 = list(_DOUBAN_WEB_FALLBACK_RESULTS)[-5:]
                    if len(recent_5) >= 5 and not any(ok for _, ok in recent_5):
                        _DOUBAN_WEB_FALLBACK_SUPPRESS_UNTIL = time.time() + 1800.0
                    prev_w_entry = _DOUBAN_WEB_404_BACKOFF.get(backoff_key) or {}
                    w_hits = int(prev_w_entry.get("hits", 0)) + 1
                    w_backoff_h = 24 if w_hits <= 1 else (72 if w_hits == 2 else 168)
                    _DOUBAN_WEB_404_BACKOFF[backoff_key] = {
                        "until_epoch": time.time() + float(w_backoff_h * 3600),
                        "hits": w_hits,
                        "backoff_hours": w_backoff_h,
                    }
                    _DOUBAN_WEB_404_BACKOFF.move_to_end(backoff_key)
                    while len(_DOUBAN_WEB_404_BACKOFF) > _DOUBAN_WEB_404_MAX:
                        _DOUBAN_WEB_404_BACKOFF.popitem(last=False)
                    if frodo_404_kinds >= len(kinds_order):
                        raise SourceFetchError(
                            "douban",
                            f"豆瓣条目 {expected_did} Frodo 双类型及 Web 回退均返回 404",
                            status_code=404,
                            operation="douban_web_subject",
                            retryable=False,
                            error_kind="double_404_confirmed",
                            request_sent=bool(wexc.request_sent),
                        ) from wexc
                raise
            html_str = str(html or "")
            low_html = html_str.lower()
            if "sec.douban.com" in low_html or "检测到有异常请求" in html_str or "<title>禁止访问</title>" in html_str:
                rate_circuit_manager.record_failure(
                    "douban",
                    "豆瓣网页端返回风控拦截页",
                    immediate_trip=True,
                    status_code=403,
                    is_risk_block=True,
                    operation="douban_web_subject",
                )
                raise SourceFetchError(
                    "douban",
                    "触发豆瓣网页端风控拦截页",
                    status_code=403,
                    is_blocked=True,
                    operation="douban_web_subject",
                    retryable=True,
                    error_kind="risk_blocked",
                )
            # v1.2.15 P0-C：仅核验页面主身份链接（final_web_url / rel="canonical" / og:url / mobile-agent），绝不用推荐区含目标 ID 放行主链接错配！
            primary_ids: list[str] = []
            if final_web_url:
                m_web_id = re.search(r"/subject/(\d+)", str(final_web_url))
                if m_web_id:
                    primary_ids.append(m_web_id.group(1))
            for pat_main in (
                r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\'][^"\']*movie\.douban\.com/subject/(\d+)/?["\']',
                r'<link[^>]+href=["\'][^"\']*movie\.douban\.com/subject/(\d+)/?["\'][^>]+rel=["\']canonical["\']',
                r'<meta[^>]+property=["\']og:url["\'][^>]+content=["\'][^"\']*movie\.douban\.com/subject/(\d+)/?["\']',
                r'<meta[^>]+content=["\'][^"\']*movie\.douban\.com/subject/(\d+)/?["\'][^>]+property=["\']og:url["\']',
                r'<meta[^>]+name=["\']mobile-agent["\'][^>]+content=["\'][^"\']*/subject/(\d+)/?["\']',
            ):
                m_p = re.search(pat_main, html_str, flags=re.IGNORECASE)
                if m_p:
                    primary_ids.append(m_p.group(1))
            mismatched_main = [pid for pid in primary_ids if pid != expected_did]
            if mismatched_main:
                _DOUBAN_REDUCTION_STATS["subject_id_mismatch_rejected"] += 1
                rate_circuit_manager.record_business_rejection("douban", operation="douban_web_subject", reason="id_mismatch")
                raise SourceFetchError(
                    "douban",
                    f"豆瓣网页端主身份链接错配 (请求={expected_did}, 主链接={mismatched_main[0]})",
                    operation="douban_web_subject",
                    retryable=False,
                    error_kind="id_mismatch",
                )
            if not primary_ids:
                _DOUBAN_REDUCTION_STATS["web_invalid_html_rejected"] += 1
                rate_circuit_manager.record_business_rejection("douban", operation="douban_web_subject", reason="invalid_web_html")
                raise SourceFetchError(
                    "douban",
                    f"豆瓣网页端缺少主身份规范链接 (canonical/og:url/final_url, id={expected_did})",
                    operation="douban_web_subject",
                    retryable=False,
                    error_kind="invalid_web_html",
                )
            norm = self.parse_web_html(expected_did, html_str)
            m_og_type = re.search(
                r'<meta[^>]+property=["\']og:type["\'][^>]+content=["\']([^"\']+)["\']',
                html_str,
                flags=re.IGNORECASE,
            ) or re.search(
                r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+property=["\']og:type["\']',
                html_str,
                flags=re.IGNORECASE,
            )
            og_type_val = str(m_og_type.group(1) or "").strip().lower() if m_og_type else ""
            if media_type == "tv" and og_type_val == "video.movie" and not norm.get("total_episodes"):
                _DOUBAN_REDUCTION_STATS["subject_type_mismatch_rejected"] += 1
                rate_circuit_manager.record_business_rejection("douban", operation="douban_web_subject", reason="media_type_mismatch")
                raise SourceFetchError(
                    "douban",
                    f"豆瓣网页端媒体类型冲突 (请求=tv, og:type={og_type_val}, id={expected_did})",
                    operation="douban_web_subject",
                    retryable=False,
                    error_kind="media_type_mismatch",
                )
            if media_type == "movie" and og_type_val in ("video.tv_show", "video.episode"):
                _DOUBAN_REDUCTION_STATS["subject_type_mismatch_rejected"] += 1
                rate_circuit_manager.record_business_rejection("douban", operation="douban_web_subject", reason="media_type_mismatch")
                raise SourceFetchError(
                    "douban",
                    f"豆瓣网页端媒体类型冲突 (请求=movie, og:type={og_type_val}, id={expected_did})",
                    operation="douban_web_subject",
                    retryable=False,
                    error_kind="media_type_mismatch",
                )
            has_meaningful_body = bool(
                norm.get("overview")
                or norm.get("rating")
                or norm.get("genres")
                or norm.get("credits")
                or norm.get("first_air_date")
                or norm.get("countries")
            )
            if not str(norm.get("title") or "").strip() or not has_meaningful_body:
                _DOUBAN_REDUCTION_STATS["web_invalid_html_rejected"] += 1
                rate_circuit_manager.record_business_rejection("douban", operation="douban_web_subject", reason="invalid_web_html")
                raise SourceFetchError(
                    "douban",
                    f"豆瓣网页端缺少可核验条目身份或有效内容 ({expected_did})",
                    operation="douban_web_subject",
                    retryable=False,
                    error_kind="invalid_web_html",
                )
            _DOUBAN_WEB_FALLBACK_RESULTS.append((time.time(), True))
            _DOUBAN_WEB_FALLBACK_SUPPRESS_UNTIL = 0.0
            _DOUBAN_DOUBLE_404_BACKOFF.pop(backoff_key, None)
            _DOUBAN_WEB_404_BACKOFF.pop(backoff_key, None)
            subj_now_iso = datetime.now(timezone.utc).isoformat()
            rate_circuit_manager.record_channel_hit("douban", "web_fallback_ok")
            rate_circuit_manager.confirm_business_success("douban", operation="douban_web_subject")
            return {
                "channel": "web",
                "raw": {
                    "id": expected_did,
                    "douban_id": expected_did,
                    "_subject_last_success_at": subj_now_iso,
                    "_subject_attempted_at": subj_now_iso,
                    "parsed": norm,
                },
                "normalized": norm,
            }

        if frodo_404_kinds >= len(kinds_order):
            raise SourceFetchError(
                "douban",
                f"豆瓣条目 {expected_did} Frodo 双类型均返回 404",
                status_code=404,
                operation="douban_subject",
                retryable=False,
                error_kind="double_404_confirmed",
                request_sent=True,
            )
        if last_err is not None and isinstance(last_err, SourceFetchError):
            raise last_err
        raise SourceFetchError("douban", f"豆瓣条目 {expected_did} 获取失败: {last_err}", operation="douban_subject")

    async def search_subject(
        self,
        keyword: str,
        count: int = 8,
        *,
        media_type: str = "",
        year: int | None = None,
        season_number: int = -1,
        search_reason: str = "",
        task_origin: str = "",
    ) -> list[dict[str, Any]]:
        """
        搜索豆瓣词条（v1.2.12 H8 单飞合并 + H11 异常响应严格拦截）：
        - 同一规范化标题/年份/类型/季号在进程内的并发搜索只发一次真实请求，其余共享结果；
        - 仅当返回 dict 且 items 为列表时按列表解析（空数组代表正常无匹配）；
        - 返回非 dict、缺少 items 字段或 items 非列表均抛结构异常（严禁误判为“确认无匹配”销账）。
        """
        norm_kw = re.sub(r"\s+", " ", to_simplified(str(keyword or "")).strip()).lower()
        sf_key = (
            norm_kw,
            str(year or ""),
            str(media_type or "").strip().lower(),
            int(season_number),
            int(count),
        )
        loop = asyncio.get_running_loop()
        inflight_map = _DOUBAN_INFLIGHT_SEARCHES.setdefault(loop, {})
        existing_fut = inflight_map.get(sf_key)
        if existing_fut is not None:
            _DOUBAN_REDUCTION_STATS["search_singleflight_merged"] += 1
            shared = await asyncio.shield(existing_fut)
            return copy.deepcopy(shared)

        if search_reason or task_origin:
            # v1.2.15 P0-C：先记尝试原因与来源，actually_sent 下移到真实发出请求边界，消除被限流/预检拦截导致的 sent 虚高
            record_douban_search_telemetry(search_reason=search_reason, task_origin=task_origin, actually_sent=False)

        sent_search = False
        fut: asyncio.Future[list[dict[str, Any]]] = loop.create_future()
        inflight_map[sf_key] = fut
        try:
            try:
                data = await self.request_json(
                    "GET",
                    "https://m.douban.com/rexxar/api/v2/search/weixin",
                    params={"q": keyword, "start": 0, "count": count},
                    headers=self._mobile_headers(),
                    retries=1,
                    operation="douban_search",
                )
                if search_reason or task_origin:
                    sent_search = True
                    record_douban_search_telemetry(search_reason=search_reason, actually_sent=True, sent_only=True)
            except SourceFetchError as s_exc:
                if (search_reason or task_origin) and bool(getattr(s_exc, "request_sent", True)):
                    sent_search = True
                    record_douban_search_telemetry(search_reason=search_reason, actually_sent=True, sent_only=True)
                raise
            if not isinstance(data, dict) or "items" not in data or not isinstance(data.get("items"), list):
                err_msg = "豆瓣搜索返回结构异常（缺少 items 列表）"
                rate_circuit_manager.record_business_rejection("douban", operation="douban_search", reason="invalid_payload")
                raise SourceFetchError("douban", err_msg, operation="douban_search", error_kind="invalid_payload")
            items = data.get("items") or []
            out: list[dict[str, Any]] = []
            for it in items:
                if not isinstance(it, dict):
                    continue
                target = it.get("target") if isinstance(it.get("target"), dict) else it
                if not isinstance(target, dict):
                    continue
                t_did = str(target.get("id") or "").strip()
                t_title = to_simplified(str(target.get("title") or "")).strip()
                if t_did and t_title:
                    out.append({
                        "douban_id": t_did,
                        "title": t_title,
                        "year": target.get("year"),
                        "type": target.get("type") or it.get("target_type") or "tv",
                        "rating": (target.get("rating") or {}).get("value") if isinstance(target.get("rating"), dict) else None,
                        "url": f"https://movie.douban.com/subject/{t_did}/",
                    })
            if items and not out:
                # v1.2.14 P0-2(1)：搜索返回非空但候选条目全坏时进入可诊断异常，严禁伪装为空列表写入无匹配负缓存
                _DOUBAN_REDUCTION_STATS["search_all_bad_candidates_rejected"] += 1
                err_msg = f"豆瓣搜索返回 {len(items)} 条结果但全部缺少有效 ID/标题"
                rate_circuit_manager.record_business_rejection("douban", operation="douban_search", reason="invalid_search_candidates")
                raise SourceFetchError("douban", err_msg, operation="douban_search", error_kind="invalid_search_candidates")
            rate_circuit_manager.confirm_business_success("douban", operation="douban_search")
            if not fut.done():
                fut.set_result(out)
            return copy.deepcopy(out)
        except BaseException as exc:
            if sent_search:
                record_douban_search_telemetry(outcome="error")
            if not fut.done():
                fut.set_exception(exc)
                _ = fut.exception()
            raise
        finally:
            if inflight_map.get(sf_key) is fut:
                inflight_map.pop(sf_key, None)

    async def search_tv(self, keyword: str, count: int = 8) -> list[dict[str, Any]]:
        return await self.search_subject(keyword, count=count)

    async def fetch_hot_tv(self, limit: int = 20) -> list[dict[str, Any]]:
        data = await self.request_json(
            "GET",
            "https://m.douban.com/rexxar/api/v2/subject_collection/tv_hot/items",
            params={"start": 0, "count": limit},
            headers=self._mobile_headers(),
            retries=1,
            operation="douban_hot_tv",
        )
        if not isinstance(data, dict):
            return []
        items = []
        for it in data.get("subject_collection_items") or []:
            if it.get("id"):
                items.append({
                    "douban_id": str(it["id"]),
                    "title": to_simplified(it.get("title") or ""),
                    "year": it.get("year"),
                    "url": f"https://movie.douban.com/subject/{it['id']}/",
                    "card_subtitle": it.get("card_subtitle") or "",
                })
        return items

    async def _enrich_frodo_subresources(
        self,
        kind: str,
        douban_id: str,
        data: dict[str, Any],
        *,
        only_targets: list[str] | None = None,
        reuse_from: dict[str, Any] | None = None,
        reusable_targets: set[str] | None = None,
        optional_budget_allowed: bool = True,
        is_aged_optional: bool = False,
        force_optional: bool = False,
        bill_per_subrequest: bool = False,
    ) -> None:
        """
        纳管限流与熔断的子资源顺序补抓（每次子请求独立取得豆瓣源预算与计数，严禁旁路并发）：
        1. /celebrities —— 完整导演与全部演员明细（含影人 ID、角色中文名与头像）；
        2. /h5/movie/{id}/desc —— 官方「影片信息」结构化表格；
        3. /rating —— 仅当主接口缺失评分分布 stats 时补抓 5星~1星评分分布占比。
        支持按字段时效复用已有子资源（免发 HTTP 请求）与按可选配额暂缓（分列计数），命中保护立刻中止。
        """
        need_rating = bool((data.get("rating") or {}).get("value")) and not bool((data.get("rating") or {}).get("stats"))
        base = f"https://m.douban.com/rexxar/api/v2/{kind}/{douban_id}"
        desc_url = f"https://www.douban.com/doubanapp/h5/movie/{douban_id}/desc"
        tk = f"subject:{douban_id}"

        plan: list[tuple[str, str, str]] = [
            ("celebrities", "json", f"{base}/celebrities"),
            ("desc_html", "text", desc_url),
        ]
        if need_rating or (only_targets and "rating" in only_targets):
            plan.append(("rating", "json", f"{base}/rating"))
        if only_targets is not None:
            want = set(only_targets)
            plan = [item for item in plan if item[0] in want]

        # v1.2.12 H4 入口二次防御：校验 reuse_from 的条目 ID 必须与当前 douban_id 严格一致，不一致或缺失则隔离旧值绝不跨条目复制
        target_did = str(douban_id or "").strip()
        raw_reuse = reuse_from if isinstance(reuse_from, dict) else {}
        reuse_did = str(raw_reuse.get("id") or raw_reuse.get("douban_id") or "").strip()
        if raw_reuse and target_did and reuse_did == target_did:
            prev_raw = raw_reuse
            reusable_set = set(reusable_targets or set())
        else:
            prev_raw = {}
            reusable_set = set()

        prev_last_success = (
            dict(prev_raw.get("_subresource_last_success_at") or prev_raw.get("_subresource_fetched_at") or {})
            if isinstance(prev_raw.get("_subresource_last_success_at") or prev_raw.get("_subresource_fetched_at"), dict)
            else {}
        )
        if not prev_last_success and isinstance(data.get("_subresource_last_success_at") or data.get("_subresource_fetched_at"), dict):
            data_did = str(data.get("id") or data.get("douban_id") or "").strip()
            if not data_did or data_did == target_did:
                prev_last_success = dict(data.get("_subresource_last_success_at") or data.get("_subresource_fetched_at") or {})
        prev_attempted_at = (
            dict(prev_raw.get("_subresource_attempted_at") or {})
            if isinstance(prev_raw.get("_subresource_attempted_at"), dict)
            else {}
        )
        prev_negative_until = (
            dict(prev_raw.get("_subresource_negative_until") or {})
            if isinstance(prev_raw.get("_subresource_negative_until"), dict)
            else {}
        )
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat()
        neg_404_until_iso = (now_dt + timedelta(hours=24)).isoformat()

        sub_status: dict[str, str] = {}
        sub_last_success_at: dict[str, str] = dict(prev_last_success)
        sub_attempted_at: dict[str, str] = dict(prev_attempted_at)
        sub_negative_until: dict[str, str] = dict(prev_negative_until)
        sub_reused: list[str] = []
        sub_deferred: list[str] = []
        sub_missing: list[str] = []
        protection_hit = False

        def _preserve_same_binding_old_field(field_k: str) -> bool:
            """同一绑定已有有效旧子资源时承接旧值而不覆盖时间戳（v1.2.13 T1/T4，避免暂缓或保护清空已有演职员/简介/评分分布）"""
            if not prev_raw:
                return False
            if field_k == "celebrities":
                v = prev_raw.get("_celebrities_detail")
                if isinstance(v, dict) and (v.get("actors") or v.get("directors") or v.get("writers")):
                    if "_celebrities_detail" not in data:
                        data["_celebrities_detail"] = copy.deepcopy(v)
                    return True
            elif field_k == "desc_html":
                v = prev_raw.get("_desc_map")
                if isinstance(v, dict) and v:
                    if "_desc_map" not in data:
                        data["_desc_map"] = copy.deepcopy(v)
                    return True
            elif field_k == "rating":
                v = prev_raw.get("_rating_detail")
                if isinstance(v, dict) and isinstance(v.get("stats"), list) and len(v["stats"]) == 5:
                    if "_rating_detail" not in data:
                        data["_rating_detail"] = copy.deepcopy(v)
                    return True
            return False

        for _idx, (k, mode, target_url) in enumerate(plan):
            # 1) 字段级时效复用：确认已有有效非空子资源且在复用期内，直接承接免发请求（不扣可选预算）
            if k in reusable_set and prev_raw:
                if k == "celebrities" and _preserve_same_binding_old_field("celebrities"):
                    sub_status[k] = "reused"
                    sub_reused.append(k)
                    _DOUBAN_REDUCTION_STATS["subresources_reused_saved"] += 1
                    _DOUBAN_REDUCTION_STATS["celebrities_saved"] += 1
                    continue
                if k == "desc_html" and _preserve_same_binding_old_field("desc_html"):
                    sub_status[k] = "reused"
                    sub_reused.append(k)
                    _DOUBAN_REDUCTION_STATS["subresources_reused_saved"] += 1
                    _DOUBAN_REDUCTION_STATS["desc_html_saved"] += 1
                    continue
                if k == "rating" and _preserve_same_binding_old_field("rating"):
                    sub_status[k] = "reused"
                    sub_reused.append(k)
                    _DOUBAN_REDUCTION_STATS["subresources_reused_saved"] += 1
                    _DOUBAN_REDUCTION_STATS["rating_saved"] += 1
                    continue

            # 1.5) 404 短期负状态：该字段在有限期内已确认上游 404 不存在（不重打请求，也绝不延长旧正值寿命）
            neg_iso = sub_negative_until.get(k)
            if isinstance(neg_iso, str) and neg_iso and not force_optional:
                try:
                    neg_dt = datetime.fromisoformat(neg_iso.replace("Z", "+00:00"))
                    if neg_dt.tzinfo is None:
                        neg_dt = neg_dt.replace(tzinfo=timezone.utc)
                    if neg_dt > now_dt:
                        sub_status[k] = "not_found_cached"
                        continue
                except ValueError:
                    sub_negative_until.pop(k, None)

            # 2) 可选配额不足（v1.2.14 P1-2：统一全量与 only_targets 定向子请求预算预留，杜绝 only_targets 旁路预算）
            if not optional_budget_allowed and not force_optional:
                _preserve_same_binding_old_field(k)
                sub_status[k] = "deferred_budget"
                sub_deferred.append(k)
                sub_missing.append(f"{k}:deferred_budget")
                _DOUBAN_REDUCTION_STATS["subresources_deferred"] += 1
                continue

            if protection_hit:
                _preserve_same_binding_old_field(k)
                sub_status[k] = "skipped_protected"
                sub_missing.append(f"{k}:skipped_protected")
                continue

            reservation_id: str | None = None
            if bill_per_subrequest:
                op_name_k = f"douban_sub_{k}"
                if rate_circuit_manager.is_source_blocked_or_cooling("douban") or rate_circuit_manager.is_source_blocked_or_cooling("douban", operation=op_name_k):
                    protection_hit = True
                    _preserve_same_binding_old_field(k)
                    sub_status[k] = "circuit_open"
                    sub_missing.append(f"{k}:circuit_open")
                    continue
                sub_allowed, reservation_id, _ = await rate_circuit_manager.reserve_optional_budget_async(
                    "douban",
                    is_aged_guaranteed=is_aged_optional,
                    manual_override=force_optional,
                )
                if not sub_allowed:
                    _preserve_same_binding_old_field(k)
                    ramp_on, _ = rate_circuit_manager.is_search_ramp_up_active("douban")
                    if ramp_on:
                        _DOUBAN_REDUCTION_STATS["optional_ramp_deferred"] += 1
                    sub_status[k] = "deferred_budget"
                    sub_deferred.append(k)
                    sub_missing.append(f"{k}:deferred_budget")
                    _DOUBAN_REDUCTION_STATS["subresources_deferred"] += 1
                    continue
                if force_optional:
                    _DOUBAN_REDUCTION_STATS["manual_optional_override_billed"] += 1
                else:
                    _DOUBAN_REDUCTION_STATS["optional_subrequests_billed"] += 1

            try:
                _DOUBAN_REDUCTION_STATS["subresources_refetched"] += 1
                sub_attempted_at[k] = now_iso
                if mode == "text":
                    _, _, txt = await self.request_text(
                        target_url,
                        headers=self._mobile_headers(),
                        operation=f"douban_sub_{k}",
                        target_key=tk,
                    )
                    rate_circuit_manager.mark_optional_reservation_sent(reservation_id)
                    parsed_desc = self._parse_h5_desc_table(txt) if (isinstance(txt, str) and "<table" in txt) else {}
                    if parsed_desc:
                        data["_desc_map"] = parsed_desc
                        sub_status[k] = "ok"
                        sub_last_success_at[k] = now_iso
                        sub_negative_until.pop(k, None)
                    else:
                        _preserve_same_binding_old_field(k)
                        sub_status[k] = "empty_payload"
                        sub_missing.append(f"{k}:empty_payload")
                else:
                    j = await self.request_json(
                        "GET",
                        target_url,
                        headers=self._mobile_headers(),
                        retries=0,
                        operation=f"douban_sub_{k}",
                        target_key=tk,
                    )
                    rate_circuit_manager.mark_optional_reservation_sent(reservation_id)
                    if isinstance(j, dict):
                        if k == "celebrities":
                            has_valid_payload = bool(j.get("actors") or j.get("directors") or j.get("writers"))
                        elif k == "rating":
                            stats_v = j.get("stats")
                            has_valid_payload = isinstance(stats_v, list) and len(stats_v) == 5
                        else:
                            has_valid_payload = bool(j)

                        if has_valid_payload:
                            data[f"_{k}_detail"] = j
                            sub_status[k] = "ok"
                            sub_last_success_at[k] = now_iso
                            sub_negative_until.pop(k, None)
                        else:
                            _preserve_same_binding_old_field(k)
                            sub_status[k] = "empty_payload"
                            sub_missing.append(f"{k}:empty_payload")
                    else:
                        _preserve_same_binding_old_field(k)
                        sub_status[k] = "invalid_payload"
                        sub_missing.append(f"{k}:invalid_payload")
            except CircuitOpenError:
                # 发送前在限流/熔断门禁被拒：未发出 HTTP 请求，按唯一预留号精确退款 1 次
                _DOUBAN_REDUCTION_STATS["subresources_refetched"] = max(0, _DOUBAN_REDUCTION_STATS["subresources_refetched"] - 1)
                if reservation_id:
                    refunded = await rate_circuit_manager.refund_optional_reservation_async(reservation_id)
                    if refunded:
                        if force_optional:
                            _DOUBAN_REDUCTION_STATS["manual_optional_override_billed"] = max(
                                0, _DOUBAN_REDUCTION_STATS["manual_optional_override_billed"] - 1
                            )
                        else:
                            _DOUBAN_REDUCTION_STATS["optional_subrequests_billed"] = max(
                                0, _DOUBAN_REDUCTION_STATS["optional_subrequests_billed"] - 1
                            )
                protection_hit = True
                _preserve_same_binding_old_field(k)
                sub_status[k] = "circuit_open"
                sub_missing.append(f"{k}:circuit_open")
            except SourceFetchError as exc:
                # v1.2.15 P0-C：严格按真实发送凭证 request_sent 结算！
                # - 已真实发出 HTTP（含已发 400/404/403/500/超时）：锁定预留绝不反退款；
                # - 发送前被预算耗尽/本地隔离终止（request_sent=False）：精确退回 1 次预留并扣减计费计数，消除 sent vs billed 差额。
                was_actually_sent = bool(getattr(exc, "request_sent", True))
                if was_actually_sent:
                    rate_circuit_manager.mark_optional_reservation_sent(reservation_id)
                else:
                    _DOUBAN_REDUCTION_STATS["subresources_refetched"] = max(0, _DOUBAN_REDUCTION_STATS["subresources_refetched"] - 1)
                    if reservation_id:
                        refunded = await rate_circuit_manager.refund_optional_reservation_async(reservation_id)
                        if refunded:
                            if force_optional:
                                _DOUBAN_REDUCTION_STATS["manual_optional_override_billed"] = max(
                                    0, _DOUBAN_REDUCTION_STATS["manual_optional_override_billed"] - 1
                                )
                            else:
                                _DOUBAN_REDUCTION_STATS["optional_subrequests_billed"] = max(
                                    0, _DOUBAN_REDUCTION_STATS["optional_subrequests_billed"] - 1
                                )
                if exc.is_blocked or exc.status_code in (403, 418):
                    _preserve_same_binding_old_field(k)
                    protection_hit = True
                    sub_status[k] = f"blocked_{exc.status_code or 'risk'}"
                    sub_missing.append(f"{k}:blocked_{exc.status_code or 'risk'}")
                elif exc.status_code == 429:
                    _preserve_same_binding_old_field(k)
                    protection_hit = True
                    sub_status[k] = "rate_limited_429"
                    sub_missing.append(f"{k}:429")
                elif exc.status_code == 404:
                    # v1.2.14 P0-2(2)：404 仅写有限期 negative_until，绝不刷新 _subresource_last_success_at / _subresource_fetched_at 延长陈旧正值寿命
                    _preserve_same_binding_old_field(k)
                    sub_status[k] = "not_found"
                    sub_negative_until[k] = neg_404_until_iso
                else:
                    _preserve_same_binding_old_field(k)
                    sub_status[k] = f"error_{exc.status_code or exc.error_kind}"
                    sub_missing.append(f"{k}:{exc.status_code or exc.error_kind}")
            except Exception as exc:
                rate_circuit_manager.mark_optional_reservation_sent(reservation_id)
                _preserve_same_binding_old_field(k)
                sub_status[k] = f"error_{type(exc).__name__}"
                sub_missing.append(f"{k}:{type(exc).__name__}")

        data["_subresource_status"] = sub_status
        data["_subresource_last_success_at"] = sub_last_success_at
        data["_subresource_fetched_at"] = dict(sub_last_success_at)
        data["_subresource_attempted_at"] = sub_attempted_at
        if sub_negative_until:
            data["_subresource_negative_until"] = sub_negative_until
        else:
            data.pop("_subresource_negative_until", None)
        if sub_reused:
            data["_subresource_reused"] = sub_reused
        else:
            data.pop("_subresource_reused", None)
        if sub_deferred:
            data["_subresource_deferred"] = sub_deferred
        else:
            data.pop("_subresource_deferred", None)
        if sub_missing:
            data["_subresource_gaps"] = sub_missing
        else:
            data.pop("_subresource_gaps", None)

    async def fetch_subresources_only(
        self,
        douban_id: str,
        existing_raw: dict[str, Any],
        *,
        media_type: str = "tv",
        only_targets: list[str] | None = None,
        optional_budget_allowed: bool = True,
        is_aged_optional: bool = False,
        force_optional: bool = False,
        bill_per_subrequest: bool = True,
    ) -> dict[str, Any]:
        """仅补抓缺失的豆瓣可选子资源（严格校验绑定 ID 一致性，统一接入预留号可选预算结算，禁止 only_targets 旁路预算）"""
        target_did = str(douban_id or "").strip()
        raw_in = existing_raw if isinstance(existing_raw, dict) else {}
        in_did = str(raw_in.get("id") or raw_in.get("douban_id") or "").strip()
        if raw_in and target_did and in_did == target_did:
            merged_raw = copy.deepcopy(raw_in)
            reuse_src = raw_in
        else:
            merged_raw = {"id": target_did} if target_did else {}
            reuse_src = None
        merged_raw["_subject_reused_only"] = True
        kind = "tv" if media_type == "tv" else "movie"
        await self._enrich_frodo_subresources(
            kind,
            target_did,
            merged_raw,
            only_targets=only_targets,
            reuse_from=reuse_src,
            optional_budget_allowed=optional_budget_allowed,
            is_aged_optional=is_aged_optional,
            force_optional=force_optional,
            bill_per_subrequest=bill_per_subrequest,
        )
        return {"channel": "frodo_subresources", "raw": merged_raw, "normalized": self.normalize_frodo(merged_raw)}

    @staticmethod
    def _parse_h5_desc_table(html: str) -> dict[str, str]:
        if not html:
            return {}
        soup = BeautifulSoup(html, "html.parser")
        out: dict[str, str] = {}
        for tr in soup.select("table tr"):
            tds = tr.find_all("td")
            if len(tds) >= 2:
                k = to_simplified(tds[0].get_text(strip=True)).rstrip(":：")
                v = re.sub(r"\s+", " ", tds[1].get_text(" ", strip=True)).strip()
                if k and v:
                    out[k] = v
        return out

    @staticmethod
    def _split_slash_names(raw_val: str | None) -> list[str]:
        if not raw_val:
            return []
        out: list[str] = []
        for part in str(raw_val).split("/"):
            nm = to_simplified(part).strip()
            if nm and nm not in out:
                out.append(nm)
        return out

    @staticmethod
    def _clean_douban_role(raw_role: str) -> str:
        s = to_simplified(str(raw_role or "")).strip()
        if not s:
            return ""
        if m := re.search(r"[\(（]\s*(?:配|饰|配音|饰演)\s*([^\)）]+)[\)）]", s):
            return m.group(1).strip()
        s = re.sub(r"^(?:配音\s*Voice|演员\s*Actor|演员\s*Actress|导演\s*Director|编剧\s*Writer)\s*", "", s, flags=re.IGNORECASE).strip()
        s = re.sub(r"^(?:饰|配|饰演|配音)\s+", "", s).strip()
        if s.lower() in ("配音", "演员", "导演", "编剧", "voice", "actor", "actress", "director", "writer", "self", "自己"):
            return ""
        return s

    def normalize_frodo(self, raw: dict[str, Any]) -> dict[str, Any]:
        desc_map: dict[str, str] = dict(raw.get("_desc_map") or {})
        rating_obj = raw.get("rating") or {}
        score = rating_obj.get("value")
        rating: dict[str, Any] | None = None
        if score:
            rating = {
                "score": round(float(score), 1),
                "votes": int(rating_obj.get("count") or 0),
            }
            stats = (
                rating_obj.get("stats")
                or raw.get("rating_stats")
                or ((raw.get("_rating_detail") or {}).get("stats"))
            )
            if isinstance(stats, list) and len(stats) == 5:
                total_w = sum(float(x) for x in stats if isinstance(x, (int, float))) or 1.0
                weights = [round(float(x) / total_w * 100, 1) for x in reversed(stats)]
                rating["weights"] = weights

        ep_count = raw.get("episodes_count")
        total_episodes = int(ep_count) if isinstance(ep_count, int) and ep_count > 0 else None
        if total_episodes is None and desc_map.get("集数"):
            if m_ep := re.search(r"(\d+)", desc_map["集数"]):
                total_episodes = int(m_ep.group(1))

        pubdates = list(raw.get("pubdate") or [])
        if not pubdates and (desc_map.get("首播") or desc_map.get("上映")):
            pubdates = [desc_map.get("首播") or desc_map.get("上映") or ""]
        first_air = None
        if pubdates:
            m = re.search(r"(\d{4}-\d{1,2}-\d{1,2}|\d{4}-\d{1,2}|\d{4})", str(pubdates[0]))
            if m:
                d = parse_date_safe(m.group(1))
                first_air = d.isoformat() if d else None

        pic = raw.get("pic") or {}
        poster_url = filter_douban_image_url(pic.get("large") or pic.get("normal") or raw.get("cover_url"))
        durations = list(raw.get("durations") or [])
        if not durations and (desc_map.get("每集") or desc_map.get("片长")):
            durations = [desc_map.get("每集") or desc_map.get("片长") or ""]
        runtime = None
        if durations:
            if m := re.search(r"(\d+)", str(durations[0])):
                runtime = int(m.group(1))

        # 提取播出/出品平台（来自 h5 影片信息「播出/出品/制片」与 vendors）
        studios: list[str] = []
        for skey in ("播出", "出品", "制作", "制片"):
            for st in self._split_slash_names(desc_map.get(skey)):
                if st not in studios:
                    studios.append(st)
        for v_item in raw.get("vendors") or []:
            if isinstance(v_item, dict) and v_item.get("title"):
                vt = to_simplified(str(v_item["title"])).strip()
                if vt and vt not in studios:
                    studios.append(vt)

        # 提取外部 ID（如豆瓣影片信息中的 IMDb tt...）
        external_ids: dict[str, str] = {}
        imdb_raw = (desc_map.get("IMDb") or desc_map.get("imdb") or "").strip()
        if m_imdb := re.search(r"(tt\d{6,10})", imdb_raw):
            external_ids["imdb"] = m_imdb.group(1)

        # 提取完整演职员：严格按本剧职务分组（/celebrities.directors、desc_map['编剧']、/celebrities.actors），绝不用影人生涯职业标签 roles 误判！
        celeb_detail = raw.get("_celebrities_detail") or {}
        celeb_pool_by_name: dict[str, dict[str, Any]] = {}

        def _extract_celeb_meta(c_obj: dict[str, Any]) -> dict[str, Any]:
            av_raw = ((c_obj.get("avatar") or {}).get("large") or (c_obj.get("avatar") or {}).get("normal") or c_obj.get("cover_url"))
            av = filter_douban_image_url(av_raw)
            return {
                "douban_person_id": str(c_obj["id"]) if c_obj.get("id") else None,
                "name": to_simplified(c_obj.get("name") or "").strip(),
                "original_name": (c_obj.get("latin_name") or "").strip(),
                "avatar_source_url": av,
            }

        for grp in ("directors", "writers", "actors"):
            for c_obj in celeb_detail.get(grp) or []:
                if isinstance(c_obj, dict) and c_obj.get("name"):
                    meta = _extract_celeb_meta(c_obj)
                    if meta["name"] and meta["name"] not in celeb_pool_by_name:
                        celeb_pool_by_name[meta["name"]] = meta

        # 兼容旧快照结构（若仅有 _credits_detail，严格只认 category，绝不看生涯 roles）
        legacy_credits_items = ((raw.get("_credits_detail") or {}).get("items") or [])
        for c_obj in legacy_credits_items:
            if isinstance(c_obj, dict) and c_obj.get("name"):
                meta = _extract_celeb_meta(c_obj)
                if meta["name"] and meta["name"] not in celeb_pool_by_name:
                    celeb_pool_by_name[meta["name"]] = meta

        directors_out: list[dict[str, Any]] = []
        writers_out: list[dict[str, Any]] = []
        casts_out: list[dict[str, Any]] = []
        seen_dir: set[str] = set()
        seen_wri: set[str] = set()
        seen_cast: set[str] = set()

        # 1) 导演：优先按 desc_map['导演'] / raw['directors'] 权威顺序结合 celebrities 详情富化，再补 celebrities['directors']
        ordered_dir_names = self._split_slash_names(desc_map.get("导演"))
        for d_item in raw.get("directors") or []:
            dn = to_simplified(d_item.get("name") or "").strip()
            if dn and dn not in ordered_dir_names:
                ordered_dir_names.append(dn)
            if dn and dn not in celeb_pool_by_name:
                celeb_pool_by_name[dn] = _extract_celeb_meta(d_item)
        for d_obj in celeb_detail.get("directors") or []:
            dn = to_simplified(d_obj.get("name") or "").strip()
            if dn and dn not in ordered_dir_names:
                ordered_dir_names.append(dn)
        if not ordered_dir_names:
            for c_obj in legacy_credits_items:
                if str(c_obj.get("category") or "").strip() == "导演":
                    dn = to_simplified(c_obj.get("name") or "").strip()
                    if dn and dn not in ordered_dir_names:
                        ordered_dir_names.append(dn)

        for dn in ordered_dir_names[:8]:
            if dn in seen_dir:
                continue
            seen_dir.add(dn)
            pmeta = celeb_pool_by_name.get(dn) or {}
            directors_out.append({
                "douban_person_id": pmeta.get("douban_person_id"),
                "name": dn,
                "original_name": pmeta.get("original_name") or "",
                "role_name": "导演",
                "avatar_source_url": pmeta.get("avatar_source_url"),
                "credit_type": "director",
            })

        # 2) 编剧：来自 desc_map['编剧'] / celebrities['writers'] / raw['writers']（同名如胡坤自动复用影人 ID 与头像）
        ordered_wri_names = self._split_slash_names(desc_map.get("编剧"))
        for w_obj in (celeb_detail.get("writers") or []) + (raw.get("writers") or []):
            if isinstance(w_obj, dict):
                wn = to_simplified(w_obj.get("name") or "").strip()
                if wn and wn not in ordered_wri_names:
                    ordered_wri_names.append(wn)
                if wn and wn not in celeb_pool_by_name:
                    celeb_pool_by_name[wn] = _extract_celeb_meta(w_obj)
        for c_obj in legacy_credits_items:
            if str(c_obj.get("category") or "").strip() in ("编剧", "原作"):
                wn = to_simplified(c_obj.get("name") or "").strip()
                if wn and wn not in ordered_wri_names:
                    ordered_wri_names.append(wn)

        for wn in ordered_wri_names[:8]:
            if wn in seen_wri:
                continue
            seen_wri.add(wn)
            pmeta = celeb_pool_by_name.get(wn) or {}
            writers_out.append({
                "douban_person_id": pmeta.get("douban_person_id"),
                "name": wn,
                "original_name": pmeta.get("original_name") or "",
                "role_name": "编剧",
                "avatar_source_url": pmeta.get("avatar_source_url"),
                "credit_type": "writer",
            })

        # 3) 主演/演员：优先采用 /celebrities.actors（带完整饰演角色名、影人 ID 与头像），再用 raw['actors'] / desc_map['主演'] 补齐
        for a_obj in celeb_detail.get("actors") or []:
            an = to_simplified(a_obj.get("name") or "").strip()
            if not an or an in seen_cast:
                continue
            seen_cast.add(an)
            pmeta = _extract_celeb_meta(a_obj)
            role_raw = a_obj.get("character") or a_obj.get("simple_character") or ""
            casts_out.append({
                "douban_person_id": pmeta.get("douban_person_id"),
                "name": an,
                "original_name": pmeta.get("original_name") or "",
                "role_name": self._clean_douban_role(str(role_raw)),
                "avatar_source_url": pmeta.get("avatar_source_url"),
                "credit_type": "cast",
            })

        if not casts_out:
            for c_obj in legacy_credits_items:
                if str(c_obj.get("category") or "").strip() == "演员":
                    an = to_simplified(c_obj.get("name") or "").strip()
                    if an and an not in seen_cast:
                        seen_cast.add(an)
                        pmeta = _extract_celeb_meta(c_obj)
                        role_raw = c_obj.get("simple_character") or c_obj.get("character") or ""
                        casts_out.append({
                            "douban_person_id": pmeta.get("douban_person_id"),
                            "name": an,
                            "original_name": pmeta.get("original_name") or "",
                            "role_name": self._clean_douban_role(str(role_raw)),
                            "avatar_source_url": pmeta.get("avatar_source_url"),
                            "credit_type": "cast",
                        })

        for a_item in raw.get("actors") or []:
            an = to_simplified(a_item.get("name") or "").strip()
            if an and an not in seen_cast:
                seen_cast.add(an)
                pmeta = celeb_pool_by_name.get(an) or _extract_celeb_meta(a_item)
                role_raw = a_item.get("character") or ""
                casts_out.append({
                    "douban_person_id": pmeta.get("douban_person_id"),
                    "name": an,
                    "original_name": pmeta.get("original_name") or "",
                    "role_name": self._clean_douban_role(str(role_raw)),
                    "avatar_source_url": pmeta.get("avatar_source_url"),
                    "credit_type": "cast",
                })

        for an in self._split_slash_names(desc_map.get("主演")):
            if an and an not in seen_cast:
                seen_cast.add(an)
                pmeta = celeb_pool_by_name.get(an) or {}
                casts_out.append({
                    "douban_person_id": pmeta.get("douban_person_id"),
                    "name": an,
                    "original_name": pmeta.get("original_name") or "",
                    "role_name": "",
                    "avatar_source_url": pmeta.get("avatar_source_url"),
                    "credit_type": "cast",
                })

        credits = directors_out[:8] + writers_out[:8] + casts_out[:36]
        for idx, item in enumerate(credits):
            item["display_order"] = idx

        aka: list[str] = []
        for x in list(raw.get("aka") or []) + self._split_slash_names(desc_map.get("又名")):
            xs = to_simplified(str(x)).strip()
            if xs and xs not in aka:
                aka.append(xs)

        countries = list(raw.get("countries") or []) or self._split_slash_names(desc_map.get("地区"))
        languages = list(raw.get("languages") or []) or self._split_slash_names(desc_map.get("语言"))
        genres = [to_simplified(g) for g in (raw.get("genres") or []) if g] or self._split_slash_names(desc_map.get("类型"))

        return {
            "douban_id": str(raw.get("id") or ""),
            "external_ids": external_ids,
            "title": to_simplified(raw.get("title") or desc_map.get("片名") or ""),
            "original_title": (raw.get("original_title") or "").strip(),
            "aliases": aka,
            "overview": to_simplified(raw.get("intro") or ""),
            "is_douban_intro": bool(raw.get("is_douban_intro", True)),
            "first_air_date": first_air,
            "year": int(raw["year"]) if str(raw.get("year") or "").isdigit() else None,
            "total_episodes": total_episodes,
            "episode_run_time": runtime,
            "rating": rating,
            "genres": genres,
            "countries": countries,
            "languages": languages,
            "studios": studios,
            "poster_source_url": poster_url,
            "credits": credits,
            "subresource_status": dict(raw.get("_subresource_status") or {}),
            "subresource_gaps": list(raw.get("_subresource_gaps") or []),
            "url": f"https://movie.douban.com/subject/{raw.get('id')}/",
        }

    def parse_web_html(self, douban_id: str, html: str) -> dict[str, Any]:
        soup = BeautifulSoup(html, "html.parser")
        title_el = soup.select_one("h1 span[property='v:itemreviewed']")
        full_title = title_el.get_text(strip=True) if title_el else ""
        title = to_simplified(full_title)

        info_el = soup.select_one("#info")
        info_text = info_el.get_text("\n", strip=True) if info_el else ""

        total_episodes = None
        if m := re.search(r"集数:\s*(\d+)", info_text):
            total_episodes = int(m.group(1))

        runtime = None
        if m := re.search(r"(?:单集)?片长:\s*(\d+)", info_text):
            runtime = int(m.group(1))

        aliases: list[str] = []
        if m := re.search(r"又名:\s*([^\n]+)", info_text):
            aliases = [x.strip() for x in m.group(1).split("/") if x.strip()]

        first_air = None
        if m := re.search(r"(?:首播|上映日期):\s*(\d{4}-\d{1,2}-\d{1,2}|\d{4}-\d{1,2}|\d{4})", info_text):
            d = parse_date_safe(m.group(1))
            first_air = d.isoformat() if d else None

        score_el = soup.select_one("strong.rating_num")
        votes_el = soup.select_one("span[property='v:votes']")
        rating: dict[str, Any] | None = None
        if score_el and score_el.get_text(strip=True):
            try:
                rating = {
                    "score": round(float(score_el.get_text(strip=True)), 1),
                    "votes": int(votes_el.get_text(strip=True)) if votes_el else 0,
                }
                per_els = soup.select(".ratings-on-weight .rating_per")
                if len(per_els) == 5:
                    rating["weights"] = [
                        round(float(el.get_text(strip=True).rstrip("%")), 1) for el in per_els
                    ]
            except ValueError:
                rating = None

        summary_el = soup.select_one("span.all.hidden") or soup.select_one("span[property='v:summary']")
        overview = to_simplified(re.sub(r"\s+", " ", summary_el.get_text(" ", strip=True))) if summary_el else ""
        poster_el = soup.select_one("#mainpic img")
        poster_url = poster_el.get("src") if poster_el else None

        external_ids: dict[str, str] = {}
        if m_imdb := re.search(r"IMDb:\s*(tt\d{6,10})", info_text, flags=re.IGNORECASE):
            external_ids["imdb"] = m_imdb.group(1)

        countries: list[str] = []
        if m_c := re.search(r"制片国家/地区:\s*([^\n]+)", info_text):
            countries = self._split_slash_names(m_c.group(1))
        languages: list[str] = []
        if m_l := re.search(r"语言:\s*([^\n]+)", info_text):
            languages = self._split_slash_names(m_l.group(1))

        web_credits: list[dict[str, Any]] = []
        idx = 0
        for d_el in soup.select("#info a[rel='v:directedBy']"):
            dn = to_simplified(d_el.get_text(strip=True))
            if dn:
                web_credits.append({"name": dn, "original_name": "", "role_name": "导演", "avatar_source_url": None, "credit_type": "director", "display_order": idx})
                idx += 1
        if m_w := re.search(r"编剧:\s*([^\n]+)", info_text):
            for wn in self._split_slash_names(m_w.group(1))[:8]:
                web_credits.append({"name": wn, "original_name": "", "role_name": "编剧", "avatar_source_url": None, "credit_type": "writer", "display_order": idx})
                idx += 1
        for a_el in soup.select("#info a[rel='v:starring']")[:30]:
            an = to_simplified(a_el.get_text(strip=True))
            if an:
                web_credits.append({"name": an, "original_name": "", "role_name": "", "avatar_source_url": None, "credit_type": "cast", "display_order": idx})
                idx += 1

        return {
            "douban_id": douban_id,
            "external_ids": external_ids,
            "title": title,
            "original_title": "",
            "aliases": aliases,
            "overview": overview,
            "first_air_date": first_air,
            "total_episodes": total_episodes,
            "episode_run_time": runtime,
            "rating": rating,
            "genres": [to_simplified(g.get_text(strip=True)) for g in soup.select("span[property='v:genre']")],
            "countries": countries,
            "languages": languages,
            "credits": web_credits,
            "poster_source_url": poster_url,
            "url": f"https://movie.douban.com/subject/{douban_id}/",
        }

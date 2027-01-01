from __future__ import annotations

from collections import OrderedDict
import asyncio
import copy
import hashlib
import json
import re
import time
from typing import Any
import weakref

from app.core.limiter import rate_circuit_manager
from app.core.text_utils import contains_japanese_kana, parse_datetime_cst, to_simplified
from app.sources.base import BaseSourceClient, CircuitOpenError, SourceFetchError

# v1.2.13 T6：按 (base_url, subject_id, limit) 缓存已验证的 Bangumi 剧集分页，支持断页续抓与版本变更自动失效
_BGM_VERIFIED_EPISODE_PAGES: OrderedDict[tuple[str, str, int], dict[str, Any]] = OrderedDict()
_BGM_EPISODE_CACHE_MAX = 512
_BGM_EPISODE_CACHE_TTL_SEC = 21600.0

# v1.2.18 P1-2：Bangumi 分集与人物/角色限并发分离（按事件循环隔离），优先保护主体与真实播期核查
_BGM_EPISODES_SEMS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = weakref.WeakKeyDictionary()
_BGM_AUX_SEMS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = weakref.WeakKeyDictionary()


def _get_bgm_episodes_sem() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    sem = _BGM_EPISODES_SEMS.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(2)
        _BGM_EPISODES_SEMS[loop] = sem
    return sem


def _get_bgm_aux_sem() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    sem = _BGM_AUX_SEMS.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(2)
        _BGM_AUX_SEMS[loop] = sem
    return sem


def clear_bangumi_episode_page_cache() -> None:
    _BGM_VERIFIED_EPISODE_PAGES.clear()


def compute_bangumi_subject_version_sig(subject: dict[str, Any] | None) -> str:
    """提取 Bangumi 条目集数相关版本指纹，版本变化后自动废弃旧分页缓存防止跨版本错拼"""
    if not isinstance(subject, dict) or not subject:
        return ""
    core = {
        "id": subject.get("id"),
        "eps": subject.get("eps"),
        "total_episodes": subject.get("total_episodes"),
        "date": subject.get("date"),
    }
    return hashlib.sha256(json.dumps(core, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:20]


def _normalize_episode_sort_key(raw_sort: Any) -> str:
    s = str(raw_sort).strip()
    if not s:
        return ""
    try:
        val = float(s)
        if val.is_integer():
            return str(int(val))
        return f"{val:.4f}".rstrip("0").rstrip(".")
    except (TypeError, ValueError):
        return s


def validate_bangumi_episodes_integrity(
    pages_map: dict[int, list[dict[str, Any]]],
    *,
    total: int,
    limit: int,
    fetched_cap: int | None = None,
) -> tuple[bool, str, list[dict[str, Any]]]:
    """
    v1.2.13 T6 + v1.2.14 P0-3：按真实 total、页边界、ID、正片类型与规范化序号严格校验分集完整性：
    - 总数为 0 时允许空集表；
    - 区分特典（type != 0）与正片（type == 0）及合法小数集（如 1 vs 1.5）；
    - 正片同序号即使拥有不同 episode ID 也判定冲突（严禁仅在 ep_id is None 时才拦截）；
    - 真实 total 超过拉取上限 fetched_cap（如 2501 > 2500）时校验已拉取页并返回 truncated_exceeds_cap（绝不伪标完整）。
    """
    if total <= 0:
        return True, "empty_total", []
    eff_limit = max(1, int(limit))
    target_total = min(int(total), int(fetched_cap)) if (fetched_cap is not None and int(fetched_cap) > 0) else int(total)
    is_truncated = int(total) > target_total
    expected_pages = (int(target_total) + eff_limit - 1) // eff_limit
    assembled: list[dict[str, Any]] = []
    seen_ep_ids: set[int] = set()
    seen_regular_sort: set[str] = set()

    for p_idx in range(expected_pages):
        chunk = pages_map.get(p_idx)
        if not isinstance(chunk, list):
            return False, f"missing_page_{p_idx}", []
        expected_len = eff_limit if p_idx < (expected_pages - 1) else (int(target_total) - p_idx * eff_limit)
        if len(chunk) != expected_len:
            return False, f"page_boundary_mismatch_p{p_idx}:{len(chunk)}!={expected_len}", []
        for ep in chunk:
            if not isinstance(ep, dict):
                return False, f"invalid_episode_item_p{p_idx}", []
            ep_id = ep.get("id")
            if isinstance(ep_id, int) and not isinstance(ep_id, bool) and ep_id > 0:
                if ep_id in seen_ep_ids:
                    return False, f"duplicate_episode_id:{ep_id}", []
                seen_ep_ids.add(ep_id)
            ep_type = int(ep.get("type", 0) or 0)
            sort_v = ep.get("sort") if ep.get("sort") is not None else ep.get("ep")
            if ep_type == 0 and sort_v is not None:
                norm_sort = _normalize_episode_sort_key(sort_v)
                if norm_sort:
                    if norm_sort in seen_regular_sort:
                        return False, f"duplicate_episode_sort:{norm_sort}", []
                    seen_regular_sort.add(norm_sort)
            assembled.append(ep)

    if len(assembled) != int(target_total):
        return False, f"total_count_mismatch:{len(assembled)}!={target_total}", []
    if is_truncated:
        return False, f"truncated_exceeds_cap:{target_total}/{int(total)}", assembled
    return True, "ok", assembled

DURATION_MIN_RE = re.compile(r"(\d+)\s*(?:m|min|分钟|分)", re.IGNORECASE)
DURATION_HMS_RE = re.compile(r"(\d+):(\d+):(\d+)")

STUDIO_ZH_MAP: dict[str, str] = {
    "東映アニメーション": "东映动画",
    "东映アニメーション": "东映动画",
    "京都アニメーション": "京都动画",
    "トムス・エンタテインメント": "TMS娱乐",
    "シンエイ動画": "新锐动画",
    "サンライズ": "日升动画",
    "スタジオぴえろ": "Studio Pierrot",
    "マッドハウス": "Madhouse",
    "ボンズ": "BONES",
    "ユーフォーテーブル": "ufotable",
}

BGM_DIRECTOR_RELATIONS = ("导演", "监督", "总导演", "总监督", "系列监督", "副导演", "演出构成")
BGM_WRITER_RELATIONS = ("系列构成", "脚本", "编剧", "原作", "构成")


class BangumiClient(BaseSourceClient):
    """Bangumi 番组计划 (api.bgm.tv) —— 动漫第一权威源（章节正片/SP、中文名、声优 CV）"""

    source_name = "bangumi"

    def __init__(self, sources_cfg: dict[str, Any] | None = None, *, timeout: float = 20.0) -> None:
        super().__init__(sources_cfg, timeout=timeout)
        self.last_episodes_pagination_meta: dict[str, Any] = {}

    @property
    def base_url(self) -> str:
        return (self.cfg.get("base_url") or "https://api.bgm.tv").rstrip("/")

    def _headers(self) -> dict[str, str]:
        headers = {
            "Accept": "application/json",
            "User-Agent": (self.cfg.get("user_agent") or "MediaDB/1.0 (https://github.com/mediadb)"),
        }
        token = (self.cfg.get("access_token") or "").strip()
        if token:
            headers["Authorization"] = f"Bearer {token}"
        return headers

    async def health_check(self) -> dict[str, Any]:
        data = await self.request_json(
            "GET",
            f"{self.base_url}/calendar",
            headers=self._headers(),
            retries=1,
            operation="bangumi_health",
        )
        return {"ok": True, "operation": "bangumi_health", "weekdays": len(data) if isinstance(data, list) else 0}

    async def fetch_subject(self, subject_id: int | str, *, task_deadline: float | None = None) -> dict[str, Any]:
        data = await self.request_json(
            "GET",
            f"{self.base_url}/v0/subjects/{subject_id}",
            headers=self._headers(),
            operation="bangumi_subject",
            task_deadline=task_deadline,
        )
        if not isinstance(data, dict) or str(data.get("id")) != str(subject_id):
            rate_circuit_manager.record_business_rejection("bangumi", operation="bangumi_subject", reason="id_mismatch")
            raise SourceFetchError("bangumi", "Bangumi 主体身份不符", operation="bangumi_subject", error_kind="id_mismatch")
        rate_circuit_manager.confirm_business_success("bangumi", operation="bangumi_subject")
        return data

    async def fetch_episodes(
        self,
        subject_id: int | str,
        limit: int = 100,
        *,
        task_deadline: float | None = None,
        subject_version_sig: str = "",
        prior_complete_episodes: list[dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """
        v1.2.13 T6：按条目与数据版本复用已验证分页，断页保留上次完整集表：
        - 记录页号、总页、耗时、已复用页数与拉取页数至 self.last_episodes_pagination_meta；
        - 同一 subject_version_sig 下仅补缺失页；若响应 total 或 subject_version_sig 变化，立即废弃旧页从头重抓（绝不跨版本拼接）；
        - 发布前校验总数、页边界与重复集 ID；断页或校验失败时若有 prior_complete_episodes 则回退保留并标记 incomplete，否则抛出异常。
        """
        t0 = time.perf_counter()
        eff_limit = max(1, int(limit))
        sid_str = str(subject_id).strip()
        cache_key = (self.base_url, sid_str, eff_limit)
        now_m = time.monotonic()

        cached_entry = _BGM_VERIFIED_EPISODE_PAGES.get(cache_key)
        if cached_entry is not None:
            if now_m >= float(cached_entry.get("expires_at", 0.0)):
                _BGM_VERIFIED_EPISODE_PAGES.pop(cache_key, None)
                cached_entry = None
            elif subject_version_sig and cached_entry.get("version_sig") and cached_entry.get("version_sig") != subject_version_sig:
                # 版本变化：严禁拼接旧页
                _BGM_VERIFIED_EPISODE_PAGES.pop(cache_key, None)
                cached_entry = None

        pages_map: dict[int, list[dict[str, Any]]] = {}
        known_total: int | None = None
        if cached_entry is not None:
            known_total = int(cached_entry["total"])
            pages_map = {int(k): copy.deepcopy(v) for k, v in (cached_entry.get("pages") or {}).items()}

        pages_reused = len(pages_map)
        pages_fetched = 0
        page_timings_ms: dict[int, float] = {}
        version_reset_happened = False
        per_round_fetch_cap = 25  # 每轮最多新拉 25 页（防单任务超时），跨轮凭已验证分页缓存向前续抓直至末页
        absolute_max_pages = 200  # 绝对安全上限 20,000 集

        def _next_missing_page_idx() -> int:
            idx = 0
            while idx in pages_map and idx < absolute_max_pages:
                idx += 1
            return idx

        def _save_partial_verified_cache() -> None:
            if known_total is not None and known_total > 0 and pages_map:
                next_p = _next_missing_page_idx()
                _BGM_VERIFIED_EPISODE_PAGES[cache_key] = {
                    "version_sig": subject_version_sig,
                    "total": int(known_total),
                    "pages": {int(pk): copy.deepcopy(pv) for pk, pv in pages_map.items()},
                    "verified_pages": sorted(pages_map.keys()),
                    "next_offset": next_p * eff_limit,
                    "expires_at": time.monotonic() + _BGM_EPISODE_CACHE_TTL_SEC,
                }
                _BGM_VERIFIED_EPISODE_PAGES.move_to_end(cache_key)
                while len(_BGM_VERIFIED_EPISODE_PAGES) > _BGM_EPISODE_CACHE_MAX:
                    _BGM_VERIFIED_EPISODE_PAGES.popitem(last=False)

        def _fallback_or_raise(err_exc: Exception, *, interrupted_page: int, reason_code: str) -> list[dict[str, Any]]:
            elapsed_total = round((time.perf_counter() - t0) * 1000.0, 1)
            expected_p = ((int(known_total) + eff_limit - 1) // eff_limit) if (known_total and known_total > 0) else None
            has_prior = isinstance(prior_complete_episodes, list) and len(prior_complete_episodes) > 0
            next_p = _next_missing_page_idx()
            self.last_episodes_pagination_meta = {
                "subject_id": sid_str,
                "version_sig": subject_version_sig,
                "complete": False,
                "used_prior_complete": has_prior,
                "reason": reason_code,
                "error": str(err_exc)[:240],
                "interrupted_at_page": interrupted_page,
                "next_offset": next_p * eff_limit,
                "pages_total": expected_p,
                "pages_reused": pages_reused,
                "pages_fetched": pages_fetched,
                "verified_pages": sorted(pages_map.keys()),
                "page_timings_ms": page_timings_ms,
                "elapsed_ms": elapsed_total,
            }
            if has_prior:
                return copy.deepcopy(prior_complete_episodes)  # type: ignore[arg-type]
            raise err_exc

        p_idx = 0
        total_missing_unreliable = False
        while p_idx < absolute_max_pages:
            if known_total is not None:
                expected_pages = (known_total + eff_limit - 1) // eff_limit if known_total > 0 else 0
                if expected_pages == 0 or p_idx >= expected_pages:
                    break
            if p_idx in pages_map:
                p_idx += 1
                continue
            if pages_fetched >= per_round_fetch_cap:
                # 本轮达到单轮新抓页数上限：保留已验证分片与 next_offset，留待下一轮继续向后推进
                break

            if pages_fetched:
                rate_circuit_manager.confirm_business_success("bangumi", operation="bangumi_episodes", recover=False)
            offset = p_idx * eff_limit
            tp0 = time.perf_counter()
            try:
                async with _get_bgm_episodes_sem():
                    data = await self.request_json(
                        "GET",
                        f"{self.base_url}/v0/episodes",
                        params={"subject_id": subject_id, "limit": eff_limit, "offset": offset},
                        headers=self._headers(),
                        operation="bangumi_episodes",
                        task_deadline=task_deadline,
                    )
            except (SourceFetchError, CircuitOpenError) as exc:
                _save_partial_verified_cache()
                return _fallback_or_raise(exc, interrupted_page=p_idx, reason_code="page_fetch_interrupted")

            page_timings_ms[p_idx] = round((time.perf_counter() - tp0) * 1000.0, 1)
            pages_fetched += 1
            if not isinstance(data, dict) or not isinstance(data.get("data"), list):
                _save_partial_verified_cache()
                bad_exc = SourceFetchError(
                    self.source_name,
                    f"Bangumi 分集第 {p_idx} 页结构异常",
                    operation="bangumi_episodes",
                    error_kind="invalid_payload",
                )
                rate_circuit_manager.record_business_rejection("bangumi", operation="bangumi_episodes", reason="invalid_page")
                return _fallback_or_raise(bad_exc, interrupted_page=p_idx, reason_code="invalid_page_payload")

            chunk = list(data.get("data") or [])
            raw_total_field = data.get("total")
            has_explicit_total = isinstance(raw_total_field, int) and not isinstance(raw_total_field, bool) and raw_total_field >= 0
            raw_total = int(raw_total_field) if has_explicit_total else 0
            if not has_explicit_total or (raw_total == 0 and chunk):
                # 缺失 total 字段时：仅当收到短页（len(chunk) < eff_limit）或空页才可视作可靠末页依据
                if len(chunk) < eff_limit:
                    raw_total = offset + len(chunk)
                    total_missing_unreliable = False
                else:
                    total_missing_unreliable = True
                    pages_map[p_idx] = chunk
                    p_idx += 1
                    continue

            # 检测上游总集数变化：废弃旧缓存页，从第 0 页干净重抓一次，绝不新旧拼接
            if known_total is not None and raw_total != known_total:
                _BGM_VERIFIED_EPISODE_PAGES.pop(cache_key, None)
                pages_map.clear()
                pages_reused = 0
                known_total = raw_total
                if p_idx > 0 and not version_reset_happened:
                    version_reset_happened = True
                    p_idx = 0
                    continue
            else:
                known_total = raw_total

            if known_total == 0:
                pages_map.clear()
                break

            expected_pages = (known_total + eff_limit - 1) // eff_limit
            expected_chunk_len = eff_limit if p_idx < (expected_pages - 1) else max(0, known_total - offset)
            if not chunk or (known_total <= absolute_max_pages * eff_limit and len(chunk) != expected_chunk_len):
                _save_partial_verified_cache()
                bnd_exc = SourceFetchError(
                    self.source_name,
                    f"Bangumi 分集第 {p_idx} 页边界不完整 (got={len(chunk)}, expected={expected_chunk_len}, total={known_total})",
                    operation="bangumi_episodes",
                    error_kind="incomplete_page_boundary",
                )
                rate_circuit_manager.record_business_rejection("bangumi", operation="bangumi_episodes", reason="invalid_page")
                return _fallback_or_raise(bnd_exc, interrupted_page=p_idx, reason_code="page_boundary_incomplete")

            pages_map[p_idx] = chunk
            _save_partial_verified_cache()
            p_idx += 1
            if offset + len(chunk) >= known_total:
                break

        if total_missing_unreliable:
            miss_exc = SourceFetchError(
                self.source_name,
                "Bangumi 分集响应缺少 total 且未触达可靠短末页",
                operation="bangumi_episodes",
                error_kind="missing_total_end_marker",
            )
            rate_circuit_manager.record_business_rejection("bangumi", operation="bangumi_episodes", reason="invalid_page")
            return _fallback_or_raise(miss_exc, interrupted_page=p_idx, reason_code="missing_total_unreliable")

        eff_total = int(known_total or 0)
        next_missing_p = _next_missing_page_idx()
        contiguous_cap = min(eff_total, next_missing_p * eff_limit) if (eff_total > 0 and next_missing_p * eff_limit < eff_total) else (absolute_max_pages * eff_limit)
        ok_valid, valid_reason, assembled_eps = validate_bangumi_episodes_integrity(
            pages_map,
            total=eff_total,
            limit=eff_limit,
            fetched_cap=contiguous_cap,
        )
        if valid_reason.startswith("truncated_exceeds_cap:"):
            # v1.2.14 P0-3 + v1.2.15 P0-B：超过本轮续抓页数上限（如 2501 > 首轮 2500）保存已验证分片与 next_offset，下轮自动续抓至末集
            _save_partial_verified_cache()
            elapsed_total = round((time.perf_counter() - t0) * 1000.0, 1)
            self.last_episodes_pagination_meta = {
                "subject_id": sid_str,
                "version_sig": subject_version_sig,
                "complete": False,
                "truncated_pending": True,
                "used_prior_complete": False,
                "real_total": eff_total,
                "fetched_count": len(assembled_eps),
                "next_offset": next_missing_p * eff_limit,
                "reason": valid_reason,
                "pages_total": (eff_total + eff_limit - 1) // eff_limit,
                "pages_reused": pages_reused,
                "pages_fetched": pages_fetched,
                "verified_pages": sorted(pages_map.keys()),
                "version_reset_happened": version_reset_happened,
                "page_timings_ms": page_timings_ms,
                "elapsed_ms": elapsed_total,
            }
            if isinstance(prior_complete_episodes, list) and len(prior_complete_episodes) >= eff_total:
                self.last_episodes_pagination_meta["used_prior_complete"] = True
                return copy.deepcopy(prior_complete_episodes)
            return assembled_eps
        if not ok_valid:
            _BGM_VERIFIED_EPISODE_PAGES.pop(cache_key, None)
            dup_exc = SourceFetchError(
                self.source_name,
                f"Bangumi 分集完整性校验未通过 ({valid_reason})",
                operation="bangumi_episodes",
                error_kind="invalid_pagination",
            )
            rate_circuit_manager.record_business_rejection("bangumi", operation="bangumi_episodes", reason="invalid_page")
            return _fallback_or_raise(dup_exc, interrupted_page=p_idx, reason_code=valid_reason)

        if pages_fetched:
            rate_circuit_manager.confirm_business_success("bangumi", operation="bangumi_episodes")
        # 全部分页均已按真实 total 验证通过并完整组装
        if eff_total > 0:
            _save_partial_verified_cache()
        elapsed_total = round((time.perf_counter() - t0) * 1000.0, 1)
        expected_p_out = ((eff_total + eff_limit - 1) // eff_limit) if eff_total > 0 else 0
        self.last_episodes_pagination_meta = {
            "subject_id": sid_str,
            "version_sig": subject_version_sig,
            "complete": True,
            "truncated_pending": False,
            "used_prior_complete": False,
            "real_total": eff_total,
            "fetched_count": len(assembled_eps),
            "reason": "ok",
            "pages_total": expected_p_out,
            "pages_reused": pages_reused,
            "pages_fetched": pages_fetched,
            "verified_pages": sorted(pages_map.keys()),
            "version_reset_happened": version_reset_happened,
            "page_timings_ms": page_timings_ms,
            "elapsed_ms": elapsed_total,
        }
        return assembled_eps

    async def fetch_characters(self, subject_id: int | str, *, task_deadline: float | None = None) -> list[dict[str, Any]]:
        """
        v1.2.14 P0-3：严格区分明确空列表（200 [] 或 404）与超时/5xx/结构损坏失败：
        - 超时、网络错误、5xx 或非 list 载荷一律向上抛出异常，严禁转成空列表清空已有角色或误销账。
        """
        try:
            async with _get_bgm_aux_sem():
                data = await self.request_json(
                    "GET",
                    f"{self.base_url}/v0/subjects/{subject_id}/characters",
                    headers=self._headers(),
                    retries=1,
                    operation="bangumi_characters",
                    task_deadline=task_deadline,
                )
            if not isinstance(data, list):
                rate_circuit_manager.record_business_rejection("bangumi", operation="bangumi_characters", reason="invalid_payload")
                raise SourceFetchError(
                    self.source_name,
                    "Bangumi 角色接口返回非列表结构",
                    operation="bangumi_characters",
                    retryable=False,
                    error_kind="invalid_payload",
                )
            rate_circuit_manager.confirm_business_success("bangumi", operation="bangumi_characters")
            return list(data)
        except CircuitOpenError:
            raise
        except SourceFetchError as exc:
            if exc.status_code == 404:
                return []
            raise

    async def fetch_persons(self, subject_id: int | str, *, task_deadline: float | None = None) -> list[dict[str, Any]]:
        """
        v1.2.14 P0-3：严格区分明确空列表（200 [] 或 404）与超时/5xx/结构损坏失败：
        - 超时、网络错误、5xx 或非 list 载荷一律向上抛出异常，严禁转成空列表清空已有制作人员或误销账。
        """
        try:
            async with _get_bgm_aux_sem():
                data = await self.request_json(
                    "GET",
                    f"{self.base_url}/v0/subjects/{subject_id}/persons",
                    headers=self._headers(),
                    retries=1,
                    operation="bangumi_persons",
                    task_deadline=task_deadline,
                )
            if not isinstance(data, list):
                rate_circuit_manager.record_business_rejection("bangumi", operation="bangumi_persons", reason="invalid_payload")
                raise SourceFetchError(
                    self.source_name,
                    "Bangumi 制作人员接口返回非列表结构",
                    operation="bangumi_persons",
                    retryable=False,
                    error_kind="invalid_payload",
                )
            rate_circuit_manager.confirm_business_success("bangumi", operation="bangumi_persons")
            return list(data)
        except CircuitOpenError:
            raise
        except SourceFetchError as exc:
            if exc.status_code == 404:
                return []
            raise

    async def fetch_relations(self, subject_id: int | str) -> list[dict[str, Any]]:
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/v0/subjects/{subject_id}/subjects",
                headers=self._headers(),
                retries=1,
                operation="bangumi_relations",
            )
            return list(data) if isinstance(data, list) else []
        except Exception:
            return []

    async def search_anime(self, keyword: str, limit: int = 8) -> list[dict[str, Any]]:
        try:
            data = await self.request_json(
                "POST",
                f"{self.base_url}/v0/search/subjects",
                params={"limit": limit},
                json_body={"keyword": keyword, "filter": {"type": [2]}},
                headers=self._headers(),
                retries=1,
                operation="bangumi_search",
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

    async def fetch_calendar(self) -> list[dict[str, Any]]:
        data = await self.request_json("GET", f"{self.base_url}/calendar", headers=self._headers(), retries=1)
        items: list[dict[str, Any]] = []
        if isinstance(data, list):
            for day in data:
                for it in day.get("items") or []:
                    items.append(it)
        return items

    @staticmethod
    def _clean_infobox_person_names(val: Any) -> list[str]:
        raw_items: list[str] = []
        if isinstance(val, str):
            raw_items.append(val)
        elif isinstance(val, list):
            for v in val:
                if isinstance(v, dict) and v.get("v"):
                    raw_items.append(str(v["v"]))
                elif isinstance(v, str):
                    raw_items.append(v)
        names: list[str] = []
        for s in raw_items:
            cleaned = re.sub(r"[\(（\[【][^\)）\]】]*[\)）\]】]", "", s).strip()
            for part in re.split(r"[、,，/／;；]", cleaned):
                p = re.sub(r"^[^:：]{1,8}[:：]\s*", "", part.strip()).strip()
                if p and p not in names:
                    names.append(p)
        return names

    @staticmethod
    def _extract_chinese_role_name(ch: dict[str, Any]) -> str:
        raw_name = (ch.get("name") or "").strip()
        if ch.get("name_cn"):
            return to_simplified(str(ch["name_cn"]))
        if not raw_name:
            return ""
        if not contains_japanese_kana(raw_name):
            return to_simplified(raw_name)
        summary = to_simplified(str(ch.get("summary") or ""))
        if summary:
            esc = re.escape(raw_name)
            if m := re.search(rf"([\u4e00-\u9fff0-9A-Za-z·]{{2,10}})\s*(?:的名字|（|\()\s*{esc}", summary):
                cand = m.group(1).strip()
                if not contains_japanese_kana(cand):
                    return cand
        return to_simplified(raw_name)

    def normalize(
        self,
        subject: dict[str, Any],
        episodes: list[dict[str, Any]] | None = None,
        characters: list[dict[str, Any]] | None = None,
        persons: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        aliases: list[str] = []
        studios: list[str] = []
        infobox_directors: list[tuple[str, str]] = []
        infobox_writers: list[tuple[str, str]] = []

        def _add_studio(st_raw: str) -> None:
            st = st_raw.strip()
            if not st:
                return
            mapped = STUDIO_ZH_MAP.get(st) or STUDIO_ZH_MAP.get(to_simplified(st))
            final_st = mapped or (to_simplified(st) if not contains_japanese_kana(st) else st)
            if final_st and final_st not in studios:
                studios.append(final_st)

        for p in persons or []:
            rel = to_simplified(str(p.get("relation") or "")).strip()
            if rel in ("动画制作", "制作", "製作", "制作公司") and p.get("name"):
                _add_studio(str(p["name"]))

        for box in subject.get("infobox") or []:
            key_raw = (box.get("key") or "").strip()
            key = to_simplified(key_raw)
            val = box.get("value")
            if key in ("别名", "中文名", "英文名"):
                if isinstance(val, list):
                    for v in val:
                        if isinstance(v, dict) and v.get("v"):
                            aliases.append(str(v["v"]).strip())
                elif isinstance(val, str) and val.strip():
                    aliases.append(val.strip())
            elif key in ("动画制作", "制作", "製作", "制作公司", "出品"):
                if isinstance(val, str) and val.strip():
                    for part in re.split(r"[、,，/]", val):
                        _add_studio(part)
            elif key in BGM_DIRECTOR_RELATIONS:
                for nm in self._clean_infobox_person_names(val):
                    infobox_directors.append((nm, key))
            elif key in BGM_WRITER_RELATIONS:
                for nm in self._clean_infobox_person_names(val):
                    infobox_writers.append((nm, key))

        rating_obj = subject.get("rating") or {}
        score = rating_obj.get("score")
        rating: dict[str, Any] | None = None
        if score:
            rating = {"score": round(float(score), 1), "votes": int(rating_obj.get("total") or 0)}
            cnt_map = rating_obj.get("count")
            if isinstance(cnt_map, dict):
                buckets = [
                    int(cnt_map.get("10", 0)) + int(cnt_map.get("9", 0)),
                    int(cnt_map.get("8", 0)) + int(cnt_map.get("7", 0)),
                    int(cnt_map.get("6", 0)) + int(cnt_map.get("5", 0)),
                    int(cnt_map.get("4", 0)) + int(cnt_map.get("3", 0)),
                    int(cnt_map.get("2", 0)) + int(cnt_map.get("1", 0)),
                ]
                b_sum = sum(buckets)
                if b_sum > 0:
                    rating["weights"] = [round(v / b_sum * 100, 1) for v in buckets]

        norm_eps: list[dict[str, Any]] = []
        regular_count = 0
        for ep in episodes or []:
            ep_type_num = int(ep.get("type") or 0)
            # Bangumi: 0=正篇, 1=SP, 2=OP, 3=ED, 4=预告/宣传/广告, 5=MAD, 6=其他
            if ep_type_num == 0:
                is_reg, etype = True, "standard"
                regular_count += 1
            elif ep_type_num == 1:
                is_reg, etype = False, "special"
            elif ep_type_num in (2, 3, 4):
                is_reg, etype = False, "trailer"
            else:
                is_reg, etype = False, "special"

            sort_val = ep.get("ep") or ep.get("sort") or 0
            try:
                ep_num = int(float(sort_val))
            except (TypeError, ValueError):
                ep_num = 0
            if ep_num <= 0:
                continue

            raw_airdate = (ep.get("airdate") or "").strip()
            raw_air_ts = (ep.get("air_timestamp") or ep.get("airtime") or "").strip()
            parsed_ts = parse_datetime_cst(raw_air_ts) or parse_datetime_cst(raw_airdate)
            if parsed_ts is None and raw_airdate and raw_air_ts and re.match(r"^\d{1,2}:\d{2}", raw_air_ts):
                parsed_ts = parse_datetime_cst(f"{raw_airdate[:10]}T{raw_air_ts}")

            norm_eps.append({
                "episode_number": ep_num,
                "episode_title": to_simplified(ep.get("name_cn") or ep.get("name") or ""),
                "episode_en_title": (ep.get("name") or "").strip(),
                "episode_air_date": (parsed_ts.date().isoformat() if parsed_ts else (raw_airdate[:10] or None)),
                "episode_air_timestamp": parsed_ts.isoformat() if parsed_ts else None,
                "is_regular": is_reg,
                "episode_type": etype,
                "episode_overview": to_simplified(ep.get("desc") or ""),
                "episode_runtime": self._parse_duration_minutes(ep.get("duration")),
            })

        # 提取导演 + 编剧/原作（来自 /persons + infobox 兜底）
        directors_out: list[dict[str, Any]] = []
        writers_out: list[dict[str, Any]] = []
        seen_dir_keys: set[str] = set()
        seen_wri_keys: set[str] = set()

        for p in persons or []:
            if int(p.get("type") or 1) != 1:
                continue
            rel = to_simplified(str(p.get("relation") or "")).strip()
            pname_orig = (p.get("name") or "").strip()
            pname = to_simplified(pname_orig)
            if not pname:
                continue
            img_url = ((p.get("images") or {}).get("medium") or (p.get("images") or {}).get("large")) or None
            if rel in BGM_DIRECTOR_RELATIONS and pname not in seen_dir_keys and len(directors_out) < 5:
                seen_dir_keys.add(pname)
                directors_out.append({
                    "bangumi_person_id": p.get("id"),
                    "name": pname,
                    "original_name": pname_orig,
                    "role_name": "导演" if rel in ("导演", "监督", "总导演", "总监督") else rel,
                    "avatar_source_url": img_url,
                    "credit_type": "director",
                })
            elif rel in BGM_WRITER_RELATIONS and pname not in seen_wri_keys and len(writers_out) < 5:
                seen_wri_keys.add(pname)
                writers_out.append({
                    "bangumi_person_id": p.get("id"),
                    "name": pname,
                    "original_name": pname_orig,
                    "role_name": "原作" if rel == "原作" else "编剧",
                    "avatar_source_url": img_url,
                    "credit_type": "writer",
                })

        for nm_orig, rel in infobox_directors:
            nm = to_simplified(nm_orig)
            if nm and nm not in seen_dir_keys and len(directors_out) < 5:
                seen_dir_keys.add(nm)
                directors_out.append({
                    "name": nm,
                    "original_name": nm_orig,
                    "role_name": "导演" if rel in ("导演", "监督", "总导演", "总监督") else rel,
                    "avatar_source_url": None,
                    "credit_type": "director",
                })

        for nm_orig, rel in infobox_writers:
            nm = to_simplified(nm_orig)
            if nm and nm not in seen_wri_keys and len(writers_out) < 5:
                seen_wri_keys.add(nm)
                writers_out.append({
                    "name": nm,
                    "original_name": nm_orig,
                    "role_name": "原作" if rel == "原作" else "编剧",
                    "avatar_source_url": None,
                    "credit_type": "writer",
                })

        # 提取动漫角色 + 声优 CV（主角优先排列，同一声优兼配多角自动合并角色名）
        rel_priority = {"主角": 0, "配角": 1, "客串": 2}
        sorted_chars = sorted(
            characters or [],
            key=lambda c: rel_priority.get(str(c.get("relation") or "").strip(), 3),
        )
        cast_by_cv: dict[int | str, dict[str, Any]] = {}
        for ch in sorted_chars[:35]:
            role_name = self._extract_chinese_role_name(ch)
            role_img = ((ch.get("images") or {}).get("medium") or (ch.get("images") or {}).get("small"))
            actors = ch.get("actors") or []
            if not actors:
                continue
            cv = actors[0]
            cv_id = cv.get("id")
            cv_name = to_simplified(cv.get("name") or "").strip()
            if not cv_name:
                continue
            cv_key: int | str = int(cv_id) if cv_id else cv_name
            if cv_key in cast_by_cv:
                existing_role = cast_by_cv[cv_key]["role_name"]
                if role_name and role_name not in existing_role.split(" / "):
                    cast_by_cv[cv_key]["role_name"] = f"{existing_role} / {role_name}" if existing_role else role_name
            else:
                cast_by_cv[cv_key] = {
                    "bangumi_person_id": int(cv_id) if cv_id else None,
                    "name": cv_name,
                    "original_name": (cv.get("name") or "").strip(),
                    "role_name": role_name,
                    "role_avatar_url": role_img,
                    "avatar_source_url": ((cv.get("images") or {}).get("medium") or (cv.get("images") or {}).get("large")),
                    "credit_type": "cast",
                }

        credits_merged = directors_out + writers_out + list(cast_by_cv.values())[:25]
        for idx, item in enumerate(credits_merged):
            item["display_order"] = idx

        tags = [to_simplified(t.get("name", "")) for t in (subject.get("tags") or [])[:12] if t.get("name")]
        total_eps = regular_count if regular_count > 0 else (int(subject.get("total_episodes") or subject.get("eps") or 0) or None)

        return {
            "bangumi_id": str(subject.get("id") or ""),
            "title": to_simplified(subject.get("name_cn") or subject.get("name") or ""),
            "original_title": (subject.get("name") or "").strip(),
            "aliases": aliases,
            "overview": to_simplified(subject.get("summary") or ""),
            "first_air_date": subject.get("date"),
            "total_episodes": total_eps,
            "rating": rating,
            "tags": tags,
            "studios": studios,
            "poster_source_url": ((subject.get("images") or {}).get("large") or (subject.get("images") or {}).get("common")),
            "episodes": norm_eps,
            "credits": credits_merged,
        }

    @staticmethod
    def _parse_duration_minutes(duration: Any) -> int | None:
        if not duration or not isinstance(duration, str):
            return None
        if m := DURATION_HMS_RE.search(duration):
            return int(m.group(1)) * 60 + int(m.group(2))
        if m := DURATION_MIN_RE.search(duration):
            return int(m.group(1))
        return None

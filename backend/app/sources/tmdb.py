from __future__ import annotations

import asyncio
import re
from typing import Any

from app.core.limiter import rate_circuit_manager
from app.core.text_utils import classify_episode_regularity, parse_date_safe, parse_datetime_cst, to_simplified, today_cst
from app.sources.base import BaseSourceClient, SourceFetchError

TMDB_STATUS_MAP = {
    "Ended": "ended",
    "Canceled": "ended",
    "Returning Series": "returning",
    "In Production": "upcoming",
    "Planned": "upcoming",
    "Pilot": "upcoming",
    "Released": "ended",
}

TMDB_EP_GROUP_TYPE_MAP = {
    1: "original_air_date",
    2: "absolute",
    3: "dvd",
    4: "digital",
    5: "story_arc",
    6: "production",
    7: "tv",
}


class TMDBClient(BaseSourceClient):
    source_name = "tmdb"

    def __init__(self, sources_cfg: dict[str, Any] | None = None, *, timeout: float = 20.0) -> None:
        super().__init__(sources_cfg, timeout=timeout)
        self.last_season_fetch_meta: dict[int, dict[str, Any]] = {}

    def _auth_params_and_headers(self) -> tuple[dict[str, str], dict[str, str]]:
        key = (self.cfg.get("api_key") or "").strip()
        if not key:
            raise SourceFetchError("tmdb", "未配置 TMDB API Key（请在系统配置中填写 v3 API Key 或 v4 Read Access Token）")
        headers = {"Accept": "application/json"}
        params: dict[str, str] = {}
        if key.startswith("eyJ") and len(key) > 60:
            headers["Authorization"] = f"Bearer {key}"
        else:
            params["api_key"] = key
        return params, headers

    @property
    def base_url(self) -> str:
        return (self.cfg.get("base_url") or "https://api.themoviedb.org/3").rstrip("/")

    @property
    def image_base(self) -> str:
        return (self.cfg.get("image_base_url") or "https://image.tmdb.org/t/p").rstrip("/")

    def _img_url(self, path: str | None, size: str = "original") -> str | None:
        if not path:
            return None
        if path.startswith("http"):
            return path
        return f"{self.image_base}/{size}{path}"

    async def health_check(self) -> dict[str, Any]:
        params, headers = self._auth_params_and_headers()
        data = await self.request_json(
            "GET",
            f"{self.base_url}/configuration",
            params=params,
            headers=headers,
            retries=1,
            operation="tmdb_health",
        )
        return {
            "ok": True,
            "operation": "tmdb_health",
            "images_base": (data.get("images") or {}).get("secure_base_url") if isinstance(data, dict) else "",
        }

    async def probe_media_candidates(self, tmdb_id: int) -> list[dict[str, Any]]:
        """并发轻量探测裸数字 TMDB ID 对应的剧集 (tv) 与电影 (movie) 候选词条"""
        params, headers = self._auth_params_and_headers()
        req_params = {**params, "language": "zh-CN"}

        async def _probe(kind: str) -> tuple[str, dict[str, Any] | None, Exception | None]:
            try:
                raw = await self.request_json(
                    "GET",
                    f"{self.base_url}/{kind}/{tmdb_id}",
                    params=req_params,
                    headers=headers,
                    retries=1,
                )
                return kind, (raw if isinstance(raw, dict) and raw.get("id") else None), None
            except SourceFetchError as exc:
                if exc.status_code == 404:
                    return kind, None, None
                return kind, None, exc
            except Exception as exc:
                return kind, None, exc

        results = await asyncio.gather(_probe("tv"), _probe("movie"))
        candidates: list[dict[str, Any]] = []
        non_404_errors: list[Exception] = []

        for kind, raw, err in results:
            if err is not None:
                non_404_errors.append(err)
                continue
            if not raw:
                continue
            if kind == "tv":
                title = to_simplified(raw.get("name") or raw.get("original_name") or f"TV #{tmdb_id}")
                orig_title = raw.get("original_name") or ""
                year = (raw.get("first_air_date") or "")[:4]
                ep_cnt = raw.get("number_of_episodes")
                s_cnt = raw.get("number_of_seasons") or 1
                scale = f"{s_cnt}季 · {ep_cnt}集" if ep_cnt else f"{s_cnt}季"
            else:
                title = to_simplified(raw.get("title") or raw.get("original_title") or f"Movie #{tmdb_id}")
                orig_title = raw.get("original_title") or ""
                year = (raw.get("release_date") or "")[:4]
                scale = f"{raw.get('runtime')}分钟" if raw.get("runtime") else "电影"

            candidates.append(
                {
                    "media_type": kind,
                    "tmdb_id": tmdb_id,
                    "title": title,
                    "original_title": orig_title,
                    "year": year,
                    "scale": scale,
                    "overview": to_simplified((raw.get("overview") or "").strip())[:110],
                    "vote_average": round(float(raw.get("vote_average") or 0.0), 1),
                    "vote_count": int(raw.get("vote_count") or 0),
                    "popularity": round(float(raw.get("popularity") or 0.0), 2),
                    "poster_url": self._img_url(raw.get("poster_path"), "w185"),
                }
            )

        if not candidates and non_404_errors:
            raise non_404_errors[0]

        candidates.sort(key=lambda c: (c["vote_count"], c["popularity"]), reverse=True)
        return candidates

    async def fetch_tv_detail(self, tmdb_id: int) -> dict[str, Any]:
        params, headers = self._auth_params_and_headers()
        req_params = {
            **params,
            "language": "zh-CN",
            "append_to_response": "external_ids,alternative_titles,translations,content_ratings,credits,images,episode_groups",
            "include_image_language": "zh,zh-CN,zh-TW,en,ja,null",
        }
        raw = await self.request_json(
            "GET",
            f"{self.base_url}/tv/{tmdb_id}",
            params=req_params,
            headers=headers,
            operation="tmdb_detail",
        )
        if not isinstance(raw, dict) or raw.get("id") != tmdb_id:
            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_detail", reason="id_mismatch")
            raise SourceFetchError("tmdb", "TMDB 详情身份不符", operation="tmdb_detail", error_kind="id_mismatch")
        rate_circuit_manager.confirm_business_success("tmdb", operation="tmdb_detail")
        return raw

    async def fetch_tv_season(
        self,
        tmdb_id: int,
        season_number: int,
        *,
        existing_en_raw: dict[str, Any] | None = None,
        existing_zh_raw: dict[str, Any] | None = None,
        reuse_en_if_unchanged: bool = False,
        expected_episode_count: int | None = None,
        expected_season_id: int | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        zh_raw, en_raw, _ = await self.fetch_tv_season_with_meta(
            tmdb_id,
            season_number,
            existing_en_raw=existing_en_raw,
            existing_zh_raw=existing_zh_raw,
            reuse_en_if_unchanged=reuse_en_if_unchanged,
            expected_episode_count=expected_episode_count,
            expected_season_id=expected_season_id,
        )
        return zh_raw, en_raw

    fetch_tv_season._is_native_tmdb_fetch = True  # type: ignore[attr-defined]

    @staticmethod
    def _classify_air_date_reliability(
        season_air_date: str | None,
        today_iso: str | None,
    ) -> tuple[str, bool]:
        """返回 (date_reliability, is_future_date)，严格按 YYYY-MM-DD 校验。"""
        eff_air = str(season_air_date or "").strip()[:10]
        eff_today = str(today_iso or "").strip()[:10] or today_cst().isoformat()
        if not eff_air:
            return "missing_or_invalid", False
        try:
            from datetime import date

            air_d = date.fromisoformat(eff_air)
            today_d = date.fromisoformat(eff_today)
            if air_d > today_d:
                return "valid_future", True
            return "valid_past_or_today", False
        except ValueError:
            return "missing_or_invalid", False

    @classmethod
    def inspect_season_episodes_payload(
        cls,
        payload: dict[str, Any] | None,
        *,
        expected_season_number: int,
        expected_episode_count: int | None = None,
        expected_season_id: int | None = None,
        season_air_date: str | None = None,
        today_iso: str | None = None,
    ) -> dict[str, Any]:
        """统一请求层与采集层的单季载荷结构、身份、去重集号与未播判定。"""
        eff_air = season_air_date or ((payload or {}).get("air_date") if isinstance(payload, dict) else None)
        date_rel, is_future = cls._classify_air_date_reliability(eff_air, today_iso)
        if not isinstance(payload, dict):
            return {
                "ok": False,
                "reason": "invalid_payload",
                "raw_count": 0,
                "unique_count": 0,
                "has_duplicates": False,
                "id_conflict": False,
                "season_number_conflict": False,
                "is_empty": True,
                "is_unbroadcast_known": False,
                "is_undated_empty": False,
                "is_short": False,
                "date_reliability": date_rel,
                "season_id": None,
            }
        raw_snum = payload.get("season_number")
        snum_conflict = raw_snum is not None and int(raw_snum) != int(expected_season_number)
        sid_raw = payload.get("id")
        sid = int(sid_raw) if isinstance(sid_raw, int) and not isinstance(sid_raw, bool) else None
        id_conflict = bool(expected_season_id is not None and sid is not None and sid != int(expected_season_id))
        raw_eps = list(payload.get("episodes") or [])
        ep_nums = [
            int(e["episode_number"])
            for e in raw_eps
            if isinstance(e, dict) and e.get("episode_number") is not None
        ]
        unique_cnt = len(set(ep_nums))
        has_dup = len(ep_nums) != unique_cnt
        is_empty = len(raw_eps) == 0 or len(ep_nums) == 0
        is_unbroadcast_known = bool(is_empty and expected_episode_count == 0 and is_future)
        is_undated_empty = bool(is_empty and not is_unbroadcast_known)
        is_short = bool(
            (not is_empty)
            and expected_episode_count is not None
            and int(expected_episode_count) > 0
            and unique_cnt < int(expected_episode_count)
        )
        if snum_conflict:
            reason = "tmdb_season_number_mismatch"
        elif id_conflict:
            reason = "tmdb_season_id_mismatch"
        elif is_unbroadcast_known:
            reason = "tmdb_unbroadcast_empty_season"
        elif is_empty:
            reason = "tmdb_empty"
        elif has_dup:
            reason = "tmdb_duplicate_episode_number"
        elif is_short:
            reason = f"tmdb_episode_count_short:{unique_cnt}<{int(expected_episode_count or 0)}"
        else:
            reason = "ok"
        return {
            "ok": reason == "ok",
            "reason": reason,
            "raw_count": len(raw_eps),
            "unique_count": unique_cnt,
            "has_duplicates": has_dup,
            "id_conflict": id_conflict,
            "season_number_conflict": snum_conflict,
            "is_empty": is_empty,
            "is_unbroadcast_known": is_unbroadcast_known,
            "is_undated_empty": is_undated_empty,
            "is_short": is_short,
            "date_reliability": date_rel,
            "season_id": sid,
        }

    async def fetch_tv_season_with_meta(
        self,
        tmdb_id: int,
        season_number: int,
        *,
        existing_en_raw: dict[str, Any] | None = None,
        existing_zh_raw: dict[str, Any] | None = None,
        reuse_en_if_unchanged: bool = False,
        expected_episode_count: int | None = None,
        expected_season_id: int | None = None,
        season_air_date: str | None = None,
        today_iso: str | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any]]:
        """
        v1.2.15 P0-B + v1.2.18 P0-1：
        - 请求层与采集层共用同一套单季载荷校验结果；
        - 重复集号与身份冲突一律先于业务成功确认拦截；
        - 英文空表/短表/重复集号绝不标为 fetched + en_ok=True，也绝不覆写完整旧快照；
        - 确定未来且预期 0 的未播空季按待播预约区分，不误计为普通接口故障拒绝。
        """
        meta_map = getattr(self, "last_season_fetch_meta", None)
        if not isinstance(meta_map, dict):
            meta_map = {}
            self.last_season_fetch_meta = meta_map
        params, headers = self._auth_params_and_headers()
        probe_gen = int(
            (getattr(rate_circuit_manager, "_circuits", None) or {}).get("tmdb").generation
            if (getattr(rate_circuit_manager, "_circuits", None) or {}).get("tmdb") is not None
            else 0
        )
        zh_raw = await self.request_json(
            "GET",
            f"{self.base_url}/tv/{tmdb_id}/season/{season_number}",
            params={**params, "language": "zh-CN"},
            headers=headers,
            operation="tmdb_season_zh",
        )
        if not isinstance(zh_raw, dict):
            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_zh", reason="invalid_payload")
            raise SourceFetchError("tmdb", f"TMDB S{season_number} 中文详情结构异常", operation="tmdb_season_zh", error_kind="invalid_payload")
        if zh_raw.get("season_number") is not None and int(zh_raw.get("season_number")) != int(season_number):
            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_zh", reason="season_mismatch")
            raise SourceFetchError(
                "tmdb",
                f"TMDB 季号错配 (expected={season_number}, got={zh_raw.get('season_number')})",
                operation="tmdb_season_zh",
                retryable=False,
                error_kind="season_mismatch",
            )
        zh_check = self.inspect_season_episodes_payload(
            zh_raw,
            expected_season_number=season_number,
            expected_episode_count=expected_episode_count,
            expected_season_id=expected_season_id,
            season_air_date=season_air_date,
            today_iso=today_iso,
        )
        zh_sid = zh_check["season_id"]
        zh_id_conflict = bool(zh_check["id_conflict"])
        zh_has_dup = bool(zh_check["has_duplicates"])
        zh_unbroadcast_known = bool(zh_check["is_unbroadcast_known"])
        zh_undated_empty = bool(zh_check["is_undated_empty"])
        zh_ok = bool(zh_check["ok"])
        if not zh_ok:
            reuse_en_if_unchanged = False
        if zh_id_conflict:
            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_zh", reason="season_id_mismatch")
        elif zh_has_dup:
            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_zh", reason="duplicate_episode_number")
        elif zh_unbroadcast_known:
            # 确认未来未播空季：既不作为接口故障拒绝污染 semantic_fail，也不伪造半开恢复确认
            pass
        elif zh_ok:
            rate_circuit_manager.confirm_business_success("tmdb", operation="tmdb_season_zh")
        else:
            rej_r = "undated_empty_season" if zh_undated_empty else "incomplete_season"
            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_zh", reason=rej_r)

        # v1.2.14 P0-3 + v1.2.15 P0-B：在请求层提前校验 expected_episode_count 与 expected_season_id
        if zh_ok and reuse_en_if_unchanged and self._can_reuse_en_season_snapshot(
            zh_raw,
            existing_zh_raw,
            existing_en_raw,
            expected_episode_count=expected_episode_count,
            expected_season_number=season_number,
            expected_season_id=expected_season_id,
        ):
            en_reused_cnt = len(
                {
                    int(e["episode_number"])
                    for e in ((existing_en_raw or {}).get("episodes") or [])
                    if isinstance(e, dict) and e.get("episode_number") is not None
                }
            )
            s_meta: dict[str, Any] = {
                "season_number": int(season_number),
                "is_special": int(season_number) == 0,
                "status": "reused_valid",
                "zh_ok": True,
                "en_ok": True,
                "zh_complete": True,
                "en_complete": True,
                "zh_reason": "ok",
                "en_reason": "reused_valid",
                "http_requests_sent": 1,
                "en_reused": True,
                "en_fallback": False,
                "used_prior_complete": True,
                "zh_id_conflict": False,
                "en_id_conflict": False,
                "unbroadcast_known": False,
                "undated_empty": False,
                "date_reliability": zh_check["date_reliability"],
                "zh_unique_episodes": zh_check["unique_count"],
                "en_unique_episodes": en_reused_cnt,
                "season_id": zh_sid,
                "expected_season_id": expected_season_id,
                "expected_episode_count": expected_episode_count,
                "probe_generation": probe_gen,
            }
            meta_map[int(season_number)] = dict(s_meta)
            return zh_raw, existing_en_raw, s_meta

        en_raw: dict[str, Any] | None = None
        en_fallback = False
        en_id_conflict = False
        en_reject_status = ""
        en_reason = "ok"
        en_unique_cnt = 0
        en_error = ""
        used_prior_complete = False
        try:
            en_data = await self.request_json(
                "GET",
                f"{self.base_url}/tv/{tmdb_id}/season/{season_number}",
                params={**params, "language": "en-US"},
                headers=headers,
                retries=1,
                operation="tmdb_season_en",
            )
            if isinstance(en_data, dict):
                en_snum = en_data.get("season_number")
                en_sid = int(en_data["id"]) if isinstance(en_data.get("id"), int) and not isinstance(en_data.get("id"), bool) else None
                if en_snum is not None and int(en_snum) != int(season_number):
                    en_id_conflict = True
                    en_reason = "tmdb_en_identity_mismatch"
                    en_error = f"en_season_number_mismatch:{en_snum}!={season_number}"
                    rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_en", reason="en_season_mismatch")
                elif zh_sid is not None and en_sid is not None and en_sid != zh_sid:
                    en_id_conflict = True
                    en_reason = "tmdb_en_identity_mismatch"
                    en_error = f"en_season_id_mismatch:{en_sid}!={zh_sid}"
                    rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_en", reason="en_season_id_mismatch")
                elif expected_season_id is not None and en_sid is not None and en_sid != int(expected_season_id):
                    en_id_conflict = True
                    en_reason = "tmdb_en_identity_mismatch"
                    en_error = f"en_expected_season_id_mismatch:{en_sid}!={expected_season_id}"
                    rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_en", reason="en_season_id_mismatch")
                else:
                    # 校验同集号逐集 episode_id 是否与中文冲突
                    zh_ep_ids = {
                        int(e["episode_number"]): int(e["id"])
                        for e in (zh_raw.get("episodes") or [])
                        if isinstance(e, dict) and e.get("episode_number") is not None and isinstance(e.get("id"), int)
                    }
                    for e_en in (en_data.get("episodes") or []):
                        if not isinstance(e_en, dict) or e_en.get("episode_number") is None:
                            continue
                        ep_no = int(e_en["episode_number"])
                        en_eid = e_en.get("id")
                        if ep_no in zh_ep_ids and isinstance(en_eid, int) and en_eid != zh_ep_ids[ep_no]:
                            en_id_conflict = True
                            en_reason = "tmdb_en_identity_mismatch"
                            en_error = f"en_episode_id_mismatch:E{ep_no}:{en_eid}!={zh_ep_ids[ep_no]}"
                            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_en", reason="en_episode_id_mismatch")
                            break
                    if not en_id_conflict:
                        en_eps = list(en_data.get("episodes") or [])
                        en_ep_nums = [
                            int(e["episode_number"])
                            for e in en_eps
                            if isinstance(e, dict) and e.get("episode_number") is not None
                        ]
                        en_unique_cnt = len(set(en_ep_nums))
                        en_has_dup = len(en_ep_nums) != en_unique_cnt
                        en_is_empty = len(en_eps) == 0 or len(en_ep_nums) == 0
                        min_en_req = max(
                            int(expected_episode_count) if (expected_episode_count is not None and int(expected_episode_count) > 0) else 0,
                            int(zh_check["unique_count"]) if zh_ok else 0,
                        )
                        en_is_short = (not en_is_empty) and (min_en_req > 0 and en_unique_cnt < min_en_req)
                        if en_has_dup:
                            en_reject_status = "en_duplicate_episode_number"
                            en_reason = "tmdb_en_duplicate_episode_number"
                            en_error = "en_duplicate_episode_number"
                            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_en", reason="en_duplicate_episode_number")
                            if isinstance(existing_en_raw, dict) and not zh_id_conflict:
                                prev_en_sid = existing_en_raw.get("id")
                                if zh_sid is None or prev_en_sid is None or int(prev_en_sid) == int(zh_sid):
                                    en_raw = existing_en_raw
                                    en_fallback = True
                                    used_prior_complete = True
                        elif zh_unbroadcast_known and en_is_empty:
                            en_reject_status = "unbroadcast_empty"
                            en_reason = "tmdb_unbroadcast_empty_season"
                            en_raw = en_data
                        elif en_is_empty or en_is_short:
                            en_reject_status = "en_empty" if en_is_empty else "en_incomplete"
                            en_reason = "tmdb_en_empty" if en_is_empty else f"tmdb_en_episode_count_short:{en_unique_cnt}<{min_en_req}"
                            en_error = en_reason
                            rate_circuit_manager.record_business_rejection(
                                "tmdb",
                                operation="tmdb_season_en",
                                reason="en_empty_season" if en_is_empty else "incomplete_season",
                            )
                            if isinstance(existing_en_raw, dict) and not zh_id_conflict:
                                prev_en_sid = existing_en_raw.get("id")
                                if zh_sid is None or prev_en_sid is None or int(prev_en_sid) == int(zh_sid):
                                    en_raw = existing_en_raw
                                    en_fallback = True
                                    used_prior_complete = True
                                else:
                                    en_raw = en_data
                            else:
                                en_raw = en_data
                        else:
                            en_raw = en_data
                            en_reason = "ok"
                            rate_circuit_manager.confirm_business_success("tmdb", operation="tmdb_season_en")
            else:
                en_reject_status = "en_empty"
                en_reason = "tmdb_en_empty"
                rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_season_en", reason="invalid_payload")
        except Exception as exc:
            en_error = str(exc)[:200]
            en_reason = "tmdb_en_missing"
            # 仅当旧英文快照季 ID 与当季一致且不冲突时才允许作为只读回退展示，且状态仍为 fallback_failed
            if isinstance(existing_en_raw, dict) and not zh_id_conflict:
                prev_en_sid = existing_en_raw.get("id")
                if zh_sid is None or prev_en_sid is None or int(prev_en_sid) == int(zh_sid):
                    en_raw = existing_en_raw
                    en_fallback = True
                    used_prior_complete = True
                    en_reason = "tmdb_en_fallback_stale"

        en_ok = (en_raw is not None and not en_fallback and not en_id_conflict and not en_reject_status)
        if zh_id_conflict:
            s_status = "season_id_mismatch"
        elif en_id_conflict:
            s_status = "en_id_mismatch"
        elif zh_has_dup:
            s_status = "zh_duplicate_episode_number"
        elif en_reject_status:
            s_status = en_reject_status
        elif en_raw is None or en_fallback:
            s_status = "fallback_failed"
        else:
            s_status = "fetched"
        s_meta = {
            "season_number": int(season_number),
            "is_special": int(season_number) == 0,
            "status": s_status,
            "zh_ok": zh_ok,
            "en_ok": en_ok,
            "zh_complete": zh_ok,
            "en_complete": en_ok,
            "zh_reason": zh_check["reason"],
            "en_reason": en_reason,
            "http_requests_sent": 2,
            "en_reused": False,
            "en_fallback": en_fallback,
            "used_prior_complete": used_prior_complete,
            "zh_id_conflict": zh_id_conflict,
            "en_id_conflict": en_id_conflict,
            "unbroadcast_known": zh_unbroadcast_known,
            "undated_empty": zh_undated_empty,
            "date_reliability": zh_check["date_reliability"],
            "zh_unique_episodes": zh_check["unique_count"],
            "en_unique_episodes": en_unique_cnt,
            "en_error": en_error,
            "season_id": zh_sid,
            "expected_season_id": expected_season_id,
            "expected_episode_count": expected_episode_count,
            "probe_generation": probe_gen,
        }
        meta_map[int(season_number)] = dict(s_meta)
        return zh_raw, en_raw, s_meta

    @staticmethod
    def _can_reuse_en_season_snapshot(
        zh_raw: dict[str, Any],
        existing_zh_raw: dict[str, Any] | None,
        existing_en_raw: dict[str, Any] | None,
        *,
        expected_episode_count: int | None = None,
        expected_season_number: int | None = None,
        expected_season_id: int | None = None,
    ) -> bool:
        """
        v1.2.13 T7 + v1.2.14 P0-3：按同一作品、季号、季 ID、集 ID、序号、类型、版本与预期集数边界校验英文复用：
        - 必须同时具备旧中文与旧英文完整分集快照（缺页/缺集一律重查）；
        - 若提供了总览 expected_episode_count，新中文与旧英文集数均不得少于预期集数；
        - 同集号但集 ID 变化（同号不同 ID）一律拒绝复用旧英文；
        - 逐集比对 (episode_number, id, name, episode_type, air_date, runtime) 完全一致才复用。
        """
        if not isinstance(existing_en_raw, dict) or not isinstance(existing_zh_raw, dict):
            return False
        if expected_season_number is not None:
            for cand_s in (zh_raw, existing_zh_raw, existing_en_raw):
                if cand_s.get("season_number") is not None and int(cand_s["season_number"]) != int(expected_season_number):
                    return False
        zh_sid = zh_raw.get("id")
        if expected_season_id is not None and zh_sid is not None and int(zh_sid) != int(expected_season_id):
            return False
        for prev_s in (existing_zh_raw, existing_en_raw):
            p_sid = prev_s.get("id")
            if zh_sid is not None and p_sid is not None and int(zh_sid) != int(p_sid):
                return False

        zh_eps = list(zh_raw.get("episodes") or [])
        prev_zh_eps = list(existing_zh_raw.get("episodes") or [])
        en_eps = list(existing_en_raw.get("episodes") or [])
        if not zh_eps or not prev_zh_eps or not en_eps:
            return False
        if expected_episode_count is not None and int(expected_episode_count) > 0:
            if len(zh_eps) < int(expected_episode_count) or len(en_eps) < int(expected_episode_count):
                return False
        zh_nums = [int(e.get("episode_number", 0)) for e in zh_eps if e.get("episode_number") is not None]
        if len(zh_nums) != len(set(zh_nums)) or not zh_nums:
            return False
        en_by_num = {int(e.get("episode_number", 0)): e for e in en_eps if e.get("episode_number") is not None}
        if len(en_by_num) != len(en_eps):
            return False
        if not set(zh_nums).issubset(en_by_num.keys()):
            return False
        # 同集号不同 episode ID 严格拦截
        for e_zh in zh_eps:
            ep_no = e_zh.get("episode_number")
            if ep_no is None:
                return False
            e_en = en_by_num.get(int(ep_no)) or {}
            if e_zh.get("id") is not None and e_en.get("id") is not None and int(e_zh["id"]) != int(e_en["id"]):
                return False
        if not any(str((en_by_num[n] or {}).get("name") or "").strip() for n in zh_nums):
            return False
        if str(zh_raw.get("air_date") or "") != str(existing_zh_raw.get("air_date") or ""):
            return False
        prev_zh_sig = [
            (
                int(e.get("episode_number", 0)),
                e.get("id"),
                str(e.get("name") or ""),
                str(e.get("episode_type") or ""),
                str(e.get("air_date") or ""),
                e.get("runtime"),
            )
            for e in prev_zh_eps
        ]
        cur_zh_sig = [
            (
                int(e.get("episode_number", 0)),
                e.get("id"),
                str(e.get("name") or ""),
                str(e.get("episode_type") or ""),
                str(e.get("air_date") or ""),
                e.get("runtime"),
            )
            for e in zh_eps
        ]
        return prev_zh_sig == cur_zh_sig

    @staticmethod
    def validate_season_episodes_completeness(
        season_number: int,
        normalized_season: dict[str, Any],
        zh_raw: dict[str, Any] | None,
        en_raw: dict[str, Any] | None,
        *,
        expected_episode_count: int | None = None,
        expected_season_id: int | None = None,
        en_fetch_status: str = "unknown",
        season_air_date: str | None = None,
        today_iso: str | None = None,
        zh_id_conflict: bool = False,
        en_id_conflict: bool = False,
    ) -> tuple[bool, str]:
        """
        v1.2.14 P0-3 + v1.2.15 P0-B + v1.2.18 P0-1：与请求层统一的单季完整边界校验：
        - 校验季 ID / 季号 / 集 ID 冲突，冲突即拒绝标完整；
        - 区分未播空季（预期 0 且有效未来首播日）与其他空季，两者均不标完整；
        - 校验中文与英文重复集号及短表：英文空表/短表/重复集号一律拒绝标完整（消除 fetched + en_ok 冲突）；
        - 未知/未校验状态、英文冲突、英文缺失或回退失败均不标完整。
        """
        if zh_id_conflict or en_fetch_status == "season_id_mismatch":
            return False, "tmdb_season_id_mismatch"
        if isinstance(zh_raw, dict) and expected_season_id is not None and zh_raw.get("id") is not None:
            if int(zh_raw["id"]) != int(expected_season_id):
                return False, "tmdb_season_id_mismatch"
        if en_id_conflict or en_fetch_status == "en_id_mismatch":
            return False, "tmdb_en_identity_mismatch"
        if en_fetch_status == "zh_duplicate_episode_number":
            return False, "tmdb_duplicate_episode_number"

        norm_eps = list((normalized_season or {}).get("episodes") or [])
        raw_zh_eps = list((zh_raw or {}).get("episodes") or [])
        if not norm_eps or not raw_zh_eps:
            eff_air = str(season_air_date or (zh_raw or {}).get("air_date") or "").strip()[:10]
            eff_today = str(today_iso or "").strip()[:10]
            try:
                from datetime import date
                is_unbroadcast = expected_episode_count == 0 and date.fromisoformat(eff_air) > date.fromisoformat(eff_today)
            except ValueError:
                is_unbroadcast = False
            if is_unbroadcast:
                return False, "tmdb_unbroadcast_empty_season"
            return False, "tmdb_empty"
        ep_nums = [int(e["episode_number"]) for e in raw_zh_eps if isinstance(e, dict) and e.get("episode_number") is not None]
        if len(ep_nums) != len(set(ep_nums)):
            return False, "tmdb_duplicate_episode_number"
        unique_zh_cnt = len(set(ep_nums))
        if expected_episode_count is not None and int(expected_episode_count) > 0:
            if unique_zh_cnt < int(expected_episode_count):
                return False, f"tmdb_episode_count_short:{unique_zh_cnt}<{int(expected_episode_count)}"
        if en_fetch_status == "en_duplicate_episode_number":
            return False, "tmdb_en_duplicate_episode_number"
        if en_fetch_status == "en_empty":
            return False, "tmdb_en_empty"
        if en_fetch_status == "en_incomplete":
            return False, "tmdb_en_incomplete"
        if en_fetch_status == "unbroadcast_empty":
            return False, "tmdb_unbroadcast_empty_season"
        if isinstance(en_raw, dict) and isinstance(zh_raw, dict):
            zh_eids = {
                int(e["episode_number"]): int(e["id"])
                for e in raw_zh_eps
                if isinstance(e, dict) and e.get("episode_number") is not None and isinstance(e.get("id"), int)
            }
            raw_en_eps = list(en_raw.get("episodes") or [])
            en_nums: list[int] = []
            for e_en in raw_en_eps:
                if not isinstance(e_en, dict) or e_en.get("episode_number") is None:
                    continue
                eno = int(e_en["episode_number"])
                en_nums.append(eno)
                if eno in zh_eids and isinstance(e_en.get("id"), int) and int(e_en["id"]) != zh_eids[eno]:
                    return False, "tmdb_en_identity_mismatch"
            if not raw_en_eps or not en_nums:
                return False, "tmdb_en_empty"
            if len(en_nums) != len(set(en_nums)):
                return False, "tmdb_en_duplicate_episode_number"
            min_en_req = max(
                int(expected_episode_count) if (expected_episode_count is not None and int(expected_episode_count) > 0) else 0,
                unique_zh_cnt,
            )
            if min_en_req > 0 and len(set(en_nums)) < min_en_req:
                return False, f"tmdb_en_episode_count_short:{len(set(en_nums))}<{min_en_req}"
        if en_fetch_status in ("unknown", "unverified", ""):
            return False, "tmdb_status_unverified"
        if en_fetch_status == "fallback_failed" and not isinstance(en_raw, dict):
            return False, "tmdb_en_missing"
        if en_fetch_status == "fallback_failed":
            # 英文拉取失败仅回退旧英文时，仍需单列英文状态以便复核（但可独立保存可信中文）
            return False, "tmdb_en_fallback_stale"
        return True, "ok"

    async def fetch_episode_group_detail(self, group_id: str) -> dict[str, Any] | None:
        params, headers = self._auth_params_and_headers()
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/tv/episode_group/{group_id}",
                params={**params, "language": "zh-CN"},
                headers=headers,
                retries=1,
                operation="tmdb_episode_group",
            )
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    async def fetch_movie_detail(self, tmdb_id: int) -> dict[str, Any]:
        params, headers = self._auth_params_and_headers()
        req_params = {
            **params,
            "language": "zh-CN",
            "append_to_response": "external_ids,alternative_titles,translations,release_dates,credits,images",
            "include_image_language": "zh,zh-CN,zh-TW,en,ja,null",
        }
        raw = await self.request_json(
            "GET",
            f"{self.base_url}/movie/{tmdb_id}",
            params=req_params,
            headers=headers,
            operation="tmdb_detail",
        )
        if not isinstance(raw, dict) or raw.get("id") != tmdb_id:
            rate_circuit_manager.record_business_rejection("tmdb", operation="tmdb_detail", reason="id_mismatch")
            raise SourceFetchError("tmdb", "TMDB 详情身份不符", operation="tmdb_detail", error_kind="id_mismatch")
        rate_circuit_manager.confirm_business_success("tmdb", operation="tmdb_detail")
        return raw

    async def search(self, query: str, media_type: str = "tv", page: int = 1, year: int | None = None) -> dict[str, Any]:
        params, headers = self._auth_params_and_headers()
        endpoint = "multi" if media_type == "multi" else media_type
        q_params: dict[str, Any] = {**params, "query": query, "language": "zh-CN", "page": page}
        if year:
            if endpoint == "movie":
                q_params["year"] = year
            elif endpoint == "tv":
                q_params["first_air_date_year"] = year
        data = await self.request_json(
            "GET",
            f"{self.base_url}/search/{endpoint}",
            params=q_params,
            headers=headers,
            retries=1,
        )
        assert isinstance(data, dict)
        return data

    async def fetch_trending_tv(self, page: int = 1) -> list[dict[str, Any]]:
        params, headers = self._auth_params_and_headers()
        data = await self.request_json(
            "GET",
            f"{self.base_url}/trending/tv/day",
            params={**params, "language": "zh-CN", "page": page},
            headers=headers,
        )
        return list(data.get("results", [])) if isinstance(data, dict) else []

    async def fetch_trending_movies(self, page: int = 1) -> list[dict[str, Any]]:
        params, headers = self._auth_params_and_headers()
        data = await self.request_json(
            "GET",
            f"{self.base_url}/trending/movie/day",
            params={**params, "language": "zh-CN", "page": page},
            headers=headers,
        )
        return list(data.get("results", [])) if isinstance(data, dict) else []

    async def find_by_imdb_id(self, imdb_id: str, preferred_media_type: str = "tv") -> tuple[str, int] | None:
        """
        通过 TMDB 官方 /find/{imdb_id} 接口将 IMDb ID 精确换算为 (media_type, tmdb_id)：
        - 429 / 5xx / 网络错误 / 熔断异常一律向上抛出，严禁吞异常伪装为无匹配（避免误写负缓存）；
        - 同类型多候选或仅在另一类型命中（影剧类型冲突）时记录到 _imdb_lookup_details 供人工核对，绝不自动切换影剧类型；
        - 仅在明确无候选或 404 时返回 None 并标记 not_found。
        """
        cleaned = (imdb_id or "").strip().lower()
        details_map: dict[str, dict[str, Any]] = getattr(self, "_imdb_lookup_details", None) or {}
        self._imdb_lookup_details = details_map
        if not cleaned.startswith("tt"):
            details_map[cleaned] = {"status": "invalid", "candidates": []}
            return None
        params, headers = self._auth_params_and_headers()
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/find/{cleaned}",
                params={**params, "external_source": "imdb_id", "language": "zh-CN"},
                headers=headers,
                retries=1,
                operation="tmdb_find_imdb",
            )
        except SourceFetchError as exc:
            if exc.status_code == 404:
                details_map[cleaned] = {"status": "not_found", "candidates": []}
                return None
            raise

        if not isinstance(data, dict):
            details_map[cleaned] = {"status": "not_found", "candidates": []}
            return None

        pref = "movie" if preferred_media_type == "movie" else "tv"
        other = "tv" if pref == "movie" else "movie"
        pref_hits = [x for x in (data.get(f"{pref}_results") or []) if isinstance(x, dict) and x.get("id")]
        other_hits = [x for x in (data.get(f"{other}_results") or []) if isinstance(x, dict) and x.get("id")]

        if len(pref_hits) == 1:
            tid = int(pref_hits[0]["id"])
            details_map[cleaned] = {"status": "matched", "media_type": pref, "tmdb_id": tid}
            return pref, tid

        if len(pref_hits) > 1:
            details_map[cleaned] = {
                "status": "needs_review",
                "reason": "multiple_candidates",
                "candidates": [
                    {
                        "media_type": pref,
                        "tmdb_id": int(x["id"]),
                        "title": x.get("title") or x.get("name") or "",
                        "date": x.get("release_date") or x.get("first_air_date") or "",
                    }
                    for x in pref_hits[:5]
                ],
            }
            return None

        if other_hits:
            details_map[cleaned] = {
                "status": "needs_review",
                "reason": "type_conflict",
                "candidates": [
                    {
                        "media_type": other,
                        "tmdb_id": int(x["id"]),
                        "title": x.get("title") or x.get("name") or "",
                        "date": x.get("release_date") or x.get("first_air_date") or "",
                    }
                    for x in other_hits[:5]
                ],
            }
            return None

        details_map[cleaned] = {"status": "not_found", "candidates": []}
        return None

    def _extract_credits(self, raw: dict[str, Any]) -> list[dict[str, Any]]:
        """统一提取导演、编剧、主演（仅保留演职员头像源 URL，顺序：导演 -> 编剧 -> 主演）"""
        credits_raw = raw.get("credits") or {}
        directors: list[dict[str, Any]] = []
        writers: list[dict[str, Any]] = []
        casts: list[dict[str, Any]] = []
        seen_dir: set[int | str] = set()
        seen_wri: set[int | str] = set()

        for member in (raw.get("created_by") or [])[:6]:
            key = member.get("id") or member.get("name")
            if key and key not in seen_dir:
                seen_dir.add(key)
                directors.append({
                    "tmdb_person_id": member.get("id"),
                    "name": to_simplified(member.get("name") or member.get("original_name") or ""),
                    "original_name": member.get("original_name") or "",
                    "role_name": "导演 / 主创",
                    "avatar_source_url": self._img_url(member.get("profile_path"), "w500"),
                    "credit_type": "director",
                })

        for member in (credits_raw.get("crew") or [])[:40]:
            job = (member.get("job") or "").lower()
            dept = (member.get("department") or "").lower()
            key = member.get("id") or member.get("name")
            if not key:
                continue
            if job in ("director", "series director", "co-director") and key not in seen_dir and len(directors) < 6:
                seen_dir.add(key)
                directors.append({
                    "tmdb_person_id": member.get("id"),
                    "name": to_simplified(member.get("name") or member.get("original_name") or ""),
                    "original_name": member.get("original_name") or "",
                    "role_name": "导演",
                    "avatar_source_url": self._img_url(member.get("profile_path"), "w500"),
                    "credit_type": "director",
                })
            elif (job in ("writer", "screenplay", "story", "series composition") or dept == "writing") and key not in seen_wri and len(writers) < 6:
                seen_wri.add(key)
                writers.append({
                    "tmdb_person_id": member.get("id"),
                    "name": to_simplified(member.get("name") or member.get("original_name") or ""),
                    "original_name": member.get("original_name") or "",
                    "role_name": "编剧",
                    "avatar_source_url": self._img_url(member.get("profile_path"), "w500"),
                    "credit_type": "writer",
                })

        for member in (credits_raw.get("cast") or [])[:30]:
            raw_char = re.sub(
                r"\s*[\(（]\s*(?:voice|配音)\s*[\)）]\s*",
                "",
                member.get("character") or "",
                flags=re.IGNORECASE,
            ).strip()
            casts.append({
                "tmdb_person_id": member.get("id"),
                "name": to_simplified(member.get("name") or member.get("original_name") or ""),
                "original_name": member.get("original_name") or "",
                "role_name": to_simplified(raw_char),
                "avatar_source_url": self._img_url(member.get("profile_path"), "w500"),
                "credit_type": "cast",
            })

        merged = directors + writers + casts
        for idx, item in enumerate(merged):
            item["display_order"] = idx
        return merged

    def normalize_tv(self, raw: dict[str, Any]) -> dict[str, Any]:
        translations = (raw.get("translations") or {}).get("translations") or []
        en_title = ""
        zh_cn_title = ""
        zh_cn_overview = ""
        for t in translations:
            iso_639 = t.get("iso_639_1")
            iso_3166 = t.get("iso_3166_1")
            tdata = t.get("data") or {}
            if iso_639 == "en" and not en_title and tdata.get("name"):
                en_title = tdata["name"].strip()
            if iso_639 == "zh" and iso_3166 == "CN":
                if tdata.get("name"):
                    zh_cn_title = tdata["name"].strip()
                if tdata.get("overview"):
                    zh_cn_overview = tdata["overview"].strip()

        title = to_simplified(zh_cn_title or raw.get("name") or raw.get("original_name") or "")
        original_title = (raw.get("original_name") or "").strip()
        if not en_title and (raw.get("original_language") == "en"):
            en_title = original_title

        genres = [to_simplified(g.get("name", "")) for g in (raw.get("genres") or []) if g.get("name")]
        origin_country = [c.upper() for c in (raw.get("origin_country") or []) if c]
        original_language = (raw.get("original_language") or "").lower()
        is_anime = ("动画" in genres or any(g.get("id") == 16 for g in (raw.get("genres") or [])))

        # 仅保留中文地区、英文国际通用名及作品原产国/原语种的真实别名，过滤越南语/泰语/阿语等多国界面翻译噪音
        allowed_countries = {"CN", "TW", "HK", "MO", "SG", "US", "GB", ""} | set(origin_country)
        allowed_langs = {"zh", "yue", "en"} | ({original_language} if original_language else set())
        alt_titles = [
            item.get("title", "").strip()
            for item in ((raw.get("alternative_titles") or {}).get("results") or [])
            if item.get("title") and (item.get("iso_3166_1") or "").upper() in allowed_countries
        ]
        for t in translations:
            t_lang = (t.get("iso_639_1") or "").lower()
            t_ctry = (t.get("iso_3166_1") or "").upper()
            if t_lang not in allowed_langs:
                continue
            if t_lang == "zh" and t_ctry not in {"CN", "TW", "HK", "MO", "SG", ""}:
                continue
            name = ((t.get("data") or {}).get("name") or "").strip()
            if name:
                alt_titles.append(name)

        run_times = raw.get("episode_run_time") or []
        episode_run_time = int(run_times[0]) if run_times else None
        if episode_run_time is None:
            last_ep = raw.get("last_episode_to_air") or {}
            if last_ep.get("runtime"):
                episode_run_time = int(last_ep["runtime"])

        content_rating = ""
        cr_results = (raw.get("content_ratings") or {}).get("results") or []
        for pref_country in ("CN", "TW", "HK", "US", "JP", "KR", "GB"):
            for cr in cr_results:
                if cr.get("iso_3166_1") == pref_country and cr.get("rating"):
                    content_rating = cr["rating"].strip()
                    break
            if content_rating:
                break
        if not content_rating and cr_results and cr_results[0].get("rating"):
            content_rating = cr_results[0]["rating"].strip()

        studios: list[str] = []
        # 优先记录核心制作公司/动画制作厂（如 Toei Animation），再追加首播主电视台，避免地方联播网挤丢核心厂牌
        for item in (raw.get("production_companies") or []) + (raw.get("networks") or [])[:6]:
            name = (item.get("name") or "").strip()
            if name and name not in studios:
                studios.append(name)

        images = raw.get("images") or {}
        poster_path = self._pick_best_image(images.get("posters") or [], prefer_langs=["zh", "zh-CN", None, "en"]) or raw.get("poster_path")

        ext = raw.get("external_ids") or {}
        external_ids: dict[str, str] = {}
        if ext.get("imdb_id"):
            external_ids["imdb"] = str(ext["imdb_id"])

        seasons_list: list[dict[str, Any]] = []
        seasons_present: list[int] = []
        for s in raw.get("seasons") or []:
            snum = int(s.get("season_number", 0))
            seasons_present.append(snum)
            sid_val = int(s["id"]) if isinstance(s.get("id"), int) and not isinstance(s.get("id"), bool) else None
            seasons_list.append({
                "tmdb_id": raw.get("id"),
                "id": sid_val,
                "season_id": sid_val,
                "season_number": snum,
                "season_name": to_simplified(s.get("name") or ""),
                "season_overview": to_simplified(s.get("overview") or ""),
                "season_air_date": s.get("air_date"),
                "episode_count": s.get("episode_count") if type(s.get("episode_count")) is int else None,
            })
        seasons_present = sorted(set(seasons_present))

        ep_groups = [
            {
                "group_id": str(g.get("id")),
                "group_name": g.get("name") or "",
                "group_type": TMDB_EP_GROUP_TYPE_MAP.get(int(g.get("type") or 4), "digital"),
                "episode_count": int(g.get("episode_count") or 0),
                "group_count": int(g.get("group_count") or 0),
            }
            for g in ((raw.get("episode_groups") or {}).get("results") or [])
            if g.get("id")
        ]

        work_status = TMDB_STATUS_MAP.get(raw.get("status") or "", "unknown")
        end_date = raw.get("last_air_date") if work_status == "ended" else None
        vote_avg = raw.get("vote_average")
        tmdb_score = round(float(vote_avg), 1) if vote_avg else None

        return {
            "tmdb_id": int(raw["id"]),
            "media_type": "tv",
            "title": title,
            "original_title": original_title,
            "en_title": en_title,
            "aliases": alt_titles,
            "first_air_date": raw.get("first_air_date"),
            "work_status": work_status,
            "end_date": end_date,
            "overview": to_simplified(zh_cn_overview or raw.get("overview") or ""),
            "tagline": to_simplified(raw.get("tagline") or ""),
            "genres": genres,
            "origin_country": origin_country,
            "original_language": original_language,
            "is_anime": is_anime,
            "episode_run_time": episode_run_time,
            "rating": {"score": tmdb_score, "votes": int(raw.get("vote_count") or 0)} if tmdb_score else None,
            "content_rating": content_rating,
            "studios": studios,
            "poster_source_url": self._img_url(poster_path, "w780"),
            "seasons_present": seasons_present,
            "seasons": seasons_list,
            "external_ids": external_ids,
            "credits": self._extract_credits(raw),
            "episode_groups": ep_groups,
        }

    def normalize_season_episodes(
        self,
        season_number: int,
        zh_raw: dict[str, Any],
        en_raw: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        en_map: dict[int, dict[str, Any]] = {}
        if en_raw:
            for ep in en_raw.get("episodes") or []:
                en_map[int(ep.get("episode_number", 0))] = ep

        episodes_out: list[dict[str, Any]] = []
        regular_count = 0
        for ep in zh_raw.get("episodes") or []:
            ep_num = int(ep.get("episode_number", 0))
            en_ep = en_map.get(ep_num) or {}
            ep_title = to_simplified(ep.get("name") or "")
            ep_en_title = (en_ep.get("name") or "").strip()
            src_type = ep.get("episode_type") or "standard"
            is_reg, norm_type = classify_episode_regularity(
                episode_number=ep_num,
                title=ep_title,
                en_title=ep_en_title,
                source_episode_type=src_type,
                season_number=season_number,
            )
            if is_reg:
                regular_count += 1
            raw_air = ep.get("air_date")
            raw_ts = ep.get("air_timestamp") or raw_air
            parsed_ts = parse_datetime_cst(raw_ts)
            ep_id_val = int(ep["id"]) if isinstance(ep.get("id"), int) and not isinstance(ep.get("id"), bool) else None
            episodes_out.append({
                "episode_id": ep_id_val,
                "episode_number": ep_num,
                "episode_title": ep_title,
                "episode_en_title": ep_en_title,
                "episode_air_date": parsed_ts.date().isoformat() if parsed_ts else (str(raw_air)[:10] if raw_air else None),
                "episode_air_timestamp": parsed_ts.isoformat() if parsed_ts else None,
                "is_regular": is_reg,
                "episode_type": norm_type,
                "episode_overview": to_simplified(ep.get("overview") or ""),
                "episode_runtime": int(ep["runtime"]) if ep.get("runtime") else None,
            })

        norm_sid = int(zh_raw["id"]) if isinstance(zh_raw.get("id"), int) and not isinstance(zh_raw.get("id"), bool) else None
        return {
            "season_id": norm_sid,
            "season_number": season_number,
            "season_name": to_simplified(zh_raw.get("name") or ""),
            "season_overview": to_simplified(zh_raw.get("overview") or ""),
            "season_air_date": zh_raw.get("air_date"),
            "total_episodes": regular_count if season_number > 0 and regular_count > 0 else None,
            "episodes": episodes_out,
        }

    def normalize_movie(self, raw: dict[str, Any]) -> dict[str, Any]:
        """电影规范化（含院线/流媒体/蓝光发行日与完整演职员提取）"""
        translations = (raw.get("translations") or {}).get("translations") or []
        en_title = ""
        zh_cn_title = ""
        zh_cn_overview = ""
        for t in translations:
            iso_639 = t.get("iso_639_1")
            iso_3166 = t.get("iso_3166_1")
            tdata = t.get("data") or {}
            if iso_639 == "en" and not en_title and tdata.get("title"):
                en_title = tdata["title"].strip()
            if iso_639 == "zh" and iso_3166 == "CN":
                if tdata.get("title"):
                    zh_cn_title = tdata["title"].strip()
                if tdata.get("overview"):
                    zh_cn_overview = tdata["overview"].strip()

        theatrical = None
        digital = None
        physical = None
        for entry in ((raw.get("release_dates") or {}).get("results") or []):
            for rd in entry.get("release_dates") or []:
                d = parse_date_safe((rd.get("release_date") or "")[:10])
                if not d:
                    continue
                rtype = int(rd.get("type") or 0)
                if rtype == 3 and (theatrical is None or d < theatrical):
                    theatrical = d
                elif rtype == 4 and (digital is None or d < digital):
                    digital = d
                elif rtype == 5 and (physical is None or d < physical):
                    physical = d

        ext = raw.get("external_ids") or {}
        external_ids = {"imdb": str(ext["imdb_id"])} if ext.get("imdb_id") else {}
        images = raw.get("images") or {}
        poster_path = self._pick_best_image(images.get("posters") or [], prefer_langs=["zh", "zh-CN", None, "en"]) or raw.get("poster_path")
        original_title = (raw.get("original_title") or "").strip()
        if not en_title and (raw.get("original_language") == "en"):
            en_title = original_title
        m_countries = [c.get("iso_3166_1", "").upper() for c in (raw.get("production_countries") or []) if c.get("iso_3166_1")]
        m_lang = (raw.get("original_language") or "").lower()
        allowed_m_countries = {"CN", "TW", "HK", "MO", "SG", "US", "GB", ""} | set(m_countries)
        allowed_m_langs = {"zh", "yue", "en"} | ({m_lang} if m_lang else set())
        m_aliases = [
            x.get("title", "").strip()
            for x in ((raw.get("alternative_titles") or {}).get("titles") or [])
            if x.get("title") and (x.get("iso_3166_1") or "").upper() in allowed_m_countries
        ]
        for t in translations:
            t_lang = (t.get("iso_639_1") or "").lower()
            t_ctry = (t.get("iso_3166_1") or "").upper()
            if t_lang not in allowed_m_langs:
                continue
            if t_lang == "zh" and t_ctry not in {"CN", "TW", "HK", "MO", "SG", ""}:
                continue
            t_name = ((t.get("data") or {}).get("title") or "").strip()
            if t_name:
                m_aliases.append(t_name)

        return {
            "tmdb_id": int(raw["id"]),
            "media_type": "movie",
            "title": to_simplified(zh_cn_title or raw.get("title") or original_title),
            "original_title": original_title,
            "en_title": en_title,
            "aliases": m_aliases,
            "first_air_date": raw.get("release_date"),
            "work_status": "ended" if raw.get("status") == "Released" else "upcoming",
            "overview": to_simplified(zh_cn_overview or raw.get("overview") or ""),
            "tagline": to_simplified(raw.get("tagline") or ""),
            "genres": [to_simplified(g.get("name", "")) for g in (raw.get("genres") or []) if g.get("name")],
            "origin_country": m_countries,
            "original_language": m_lang,
            "is_anime": any(g.get("id") == 16 for g in (raw.get("genres") or [])),
            "episode_run_time": int(raw["runtime"]) if raw.get("runtime") else None,
            "rating": {"score": round(float(raw["vote_average"]), 1), "votes": int(raw.get("vote_count") or 0)} if raw.get("vote_average") else None,
            "studios": [c.get("name", "") for c in (raw.get("production_companies") or []) if c.get("name")],
            "poster_source_url": self._img_url(poster_path, "w780"),
            "theatrical_date": theatrical.isoformat() if theatrical else None,
            "digital_date": digital.isoformat() if digital else None,
            "physical_date": physical.isoformat() if physical else None,
            "external_ids": external_ids,
            "seasons_present": [],
            "seasons": [],
            "credits": self._extract_credits(raw),
            "episode_groups": [],
        }

    @staticmethod
    def _pick_best_image(items: list[dict[str, Any]], prefer_langs: list[str | None]) -> str | None:
        if not items:
            return None
        for lang in prefer_langs:
            matched = [it for it in items if it.get("iso_639_1") == lang and it.get("file_path")]
            if matched:
                matched.sort(key=lambda x: (x.get("vote_average", 0), x.get("width", 0)), reverse=True)
                return str(matched[0]["file_path"])
        valid = [it for it in items if it.get("file_path")]
        if valid:
            valid.sort(key=lambda x: (x.get("vote_average", 0), x.get("width", 0)), reverse=True)
            return str(valid[0]["file_path"])
        return None

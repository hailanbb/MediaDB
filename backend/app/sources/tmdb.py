from __future__ import annotations

import asyncio
import re
from typing import Any

from app.core.text_utils import classify_episode_regularity, parse_date_safe, parse_datetime_cst, to_simplified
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
        assert isinstance(raw, dict)
        return raw

    async def fetch_tv_season(
        self,
        tmdb_id: int,
        season_number: int,
        *,
        existing_en_raw: dict[str, Any] | None = None,
        existing_zh_raw: dict[str, Any] | None = None,
        reuse_en_if_unchanged: bool = False,
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        params, headers = self._auth_params_and_headers()
        zh_raw = await self.request_json(
            "GET",
            f"{self.base_url}/tv/{tmdb_id}/season/{season_number}",
            params={**params, "language": "zh-CN"},
            headers=headers,
            operation="tmdb_season_zh",
        )
        assert isinstance(zh_raw, dict)
        # 英文证据复用：仅当已有有效英文快照且本季集号/类型/中文名未变时复用，确保 Official Trailer 分类与 S00 英文标题零回归
        if reuse_en_if_unchanged and self._can_reuse_en_season_snapshot(zh_raw, existing_zh_raw, existing_en_raw):
            return zh_raw, existing_en_raw

        en_raw: dict[str, Any] | None = None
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
                en_raw = en_data
        except Exception:
            en_raw = existing_en_raw if isinstance(existing_en_raw, dict) else None
        return zh_raw, en_raw

    @staticmethod
    def _can_reuse_en_season_snapshot(
        zh_raw: dict[str, Any],
        existing_zh_raw: dict[str, Any] | None,
        existing_en_raw: dict[str, Any] | None,
        *,
        expected_episode_count: int | None = None,
    ) -> bool:
        """
        v1.2.13 T7：按季数据版本校验是否可安全复用已有英文季详情：
        - 必须同时具备旧中文与旧英文完整分集快照（缺页/缺集一律重查，严禁在无旧中文基准时盲复用旧英文）；
        - 若提供了总览 expected_episode_count，新中文与旧英文集数均不得少于预期集数；
        - 逐集比对 (episode_number, id, name, episode_type, air_date, runtime) 数据版本指纹完全一致才复用。
        """
        if not isinstance(existing_en_raw, dict) or not isinstance(existing_zh_raw, dict):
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
        if not set(zh_nums).issubset(en_by_num.keys()):
            return False
        # 确认英文快照里确有非空英文标题证据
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
        if prev_zh_sig != cur_zh_sig:
            return False
        return True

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
        assert isinstance(raw, dict)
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
            seasons_list.append({
                "season_number": snum,
                "season_name": to_simplified(s.get("name") or ""),
                "season_overview": to_simplified(s.get("overview") or ""),
                "season_air_date": s.get("air_date"),
                "episode_count": int(s.get("episode_count") or 0),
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
            episodes_out.append({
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

        return {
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

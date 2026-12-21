from __future__ import annotations

import re
from typing import Any

from app.core.text_utils import to_simplified
from app.sources.base import BaseSourceClient, CircuitOpenError, SourceFetchError

DOUBAN_ID_RE = re.compile(r"movie\.douban\.com/subject/(\d+)")
BANGUMI_ID_RE = re.compile(r"(?:bgm\.tv|bangumi\.tv|chii\.in)/subject/(\d+)")
TMDB_TV_RE = re.compile(r"themoviedb\.org/tv/(\d+)")
TMDB_MOVIE_RE = re.compile(r"themoviedb\.org/movie/(\d+)")
IMDB_ID_RE = re.compile(r"imdb\.com/title/(tt\d+)")
TVDB_ID_RE = re.compile(r"thetvdb\.com/(?:dereferrer/series/|series/)(\d+)")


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
        data = await self.request_json("GET", f"{self.base_url}/api/catalog/search", params={"query": "鬼灭", "category": "tv"}, headers=self._headers(), retries=1)
        count = len(data.get("data", [])) if isinstance(data, dict) else 0
        return {"ok": True, "sample_hits": count}

    async def fetch_by_external_url(self, external_url: str) -> dict[str, Any] | None:
        """利用 NeoDB /api/catalog/fetch 凭 TMDB/豆瓣/Bangumi URL 直接反查词条与跨站 external_resources"""
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/api/catalog/fetch",
                params={"url": external_url},
                headers=self._headers(),
                retries=1,
                operation="neodb_fetch_external",
            )
            return data if isinstance(data, dict) and (data.get("uuid") or data.get("id")) else None
        except SourceFetchError as exc:
            if exc.status_code == 404:
                return None
            raise
        except CircuitOpenError:
            raise

    async def fetch_by_uuid(self, uuid: str, media_type: str = "tv", is_season: bool = False) -> dict[str, Any] | None:
        if media_type == "movie":
            endpoint = f"{self.base_url}/api/movie/{uuid}"
        else:
            endpoint = f"{self.base_url}/api/tv/season/{uuid}" if is_season else f"{self.base_url}/api/tv/{uuid}"
        try:
            data = await self.request_json("GET", endpoint, headers=self._headers(), retries=1, operation="neodb_fetch_uuid")
            return data if isinstance(data, dict) else None
        except SourceFetchError as exc:
            if exc.status_code == 404:
                return None
            raise
        except CircuitOpenError:
            raise

    async def search_catalog(self, query: str, media_type: str = "tv", page: int = 1) -> list[dict[str, Any]]:
        category = "movie" if media_type == "movie" else "tv"
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/api/catalog/search",
                params={"query": query, "category": category, "page": page},
                headers=self._headers(),
                retries=1,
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
            data = await self.request_json("GET", f"{self.base_url}/api/trending/tv", headers=self._headers(), retries=1)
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
            "url": f"{self.base_url}{raw.get('url')}" if raw.get("url", "").startswith("/") else (raw.get("url") or ""),
        }

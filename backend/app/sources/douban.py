from __future__ import annotations

import asyncio
import re
from typing import Any

from bs4 import BeautifulSoup

from app.core.limiter import CircuitOpenError, rate_circuit_manager
from app.core.text_utils import parse_date_safe, to_simplified
from app.sources.base import BaseSourceClient, SourceFetchError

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
        return {"ok": True, "sample_items": len(items), "proxy": self.proxy or "direct"}

    async def fetch_subject(self, douban_id: str, media_type: str = "tv") -> dict[str, Any]:
        """优先移动端结构化 JSON，失败且允许时降级登录 Cookie 网页端；触发风控/熔断时严禁切通道继续请求"""
        last_err: Exception | None = None
        if self.cfg.get("enable_frodo_api", True):
            for kind in (("tv", "movie") if media_type == "tv" else ("movie", "tv")):
                try:
                    data = await self.request_json(
                        "GET",
                        f"https://m.douban.com/rexxar/api/v2/{kind}/{douban_id}",
                        headers=self._mobile_headers(),
                        retries=1,
                        operation="douban_subject",
                    )
                    if isinstance(data, dict) and data.get("id"):
                        await self._enrich_frodo_subresources(kind, douban_id, data)
                        rate_circuit_manager.record_channel_hit("douban", "frodo_ok")
                        return {"channel": "frodo", "raw": data, "normalized": self.normalize_frodo(data)}
                except CircuitOpenError:
                    raise
                except SourceFetchError as exc:
                    last_err = exc
                    if exc.is_blocked or exc.status_code in (403, 418, 429):
                        raise
                    if exc.status_code == 404:
                        continue
                    break

        if self.cfg.get("enable_web_fallback", True):
            _, _, html = await self.request_text(
                f"https://movie.douban.com/subject/{douban_id}/",
                headers=self._web_headers(),
                operation="douban_web_subject",
            )
            norm = self.parse_web_html(douban_id, html)
            rate_circuit_manager.record_channel_hit("douban", "web_fallback_ok")
            return {"channel": "web", "raw": {"douban_id": douban_id, "parsed": norm}, "normalized": norm}

        raise SourceFetchError("douban", f"豆瓣条目 {douban_id} 获取失败: {last_err}", operation="douban_subject")

    async def search_subject(self, keyword: str, count: int = 8) -> list[dict[str, Any]]:
        """搜索豆瓣词条：空数组仅代表正常无匹配；熔断、403/418/429 及网络异常必须向上抛出"""
        data = await self.request_json(
            "GET",
            "https://m.douban.com/rexxar/api/v2/search/weixin",
            params={"q": keyword, "start": 0, "count": count},
            headers=self._mobile_headers(),
            retries=1,
            operation="douban_search",
        )
        if not isinstance(data, dict):
            return []
        items = data.get("items") or []
        out = []
        for it in items:
            target = it.get("target") or it
            if target.get("id"):
                out.append({
                    "douban_id": str(target["id"]),
                    "title": to_simplified(target.get("title") or ""),
                    "year": target.get("year"),
                    "type": target.get("type") or it.get("target_type") or "tv",
                    "rating": (target.get("rating") or {}).get("value"),
                    "url": f"https://movie.douban.com/subject/{target['id']}/",
                })
        return out

    async def search_tv(self, keyword: str, count: int = 8) -> list[dict[str, Any]]:
        return await self.search_subject(keyword, count=count)

    async def fetch_hot_tv(self, limit: int = 20) -> list[dict[str, Any]]:
        data = await self.request_json(
            "GET",
            "https://m.douban.com/rexxar/api/v2/subject_collection/tv_hot/items",
            params={"start": 0, "count": limit},
            headers=self._mobile_headers(),
            retries=1,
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

    async def _enrich_frodo_subresources(self, kind: str, douban_id: str, data: dict[str, Any]) -> None:
        """
        同会话并发补抓三大轻量免验证码子资源：
        1. /celebrities —— 完整导演与全部演员明细（含影人 ID、饰演角色中文名与高清头像，不受 /credits 8条截断限制）；
        2. /h5/movie/{id}/desc —— 官方「影片信息」结构化表格（补齐编剧、播出/出品平台、IMDb ID、又名、语言等）；
        3. /rating —— 真实 5星~1星评分分布占比。
        """
        need_rating = bool((data.get("rating") or {}).get("value")) and not bool((data.get("rating") or {}).get("stats"))
        base = f"https://m.douban.com/rexxar/api/v2/{kind}/{douban_id}"
        desc_url = f"https://www.douban.com/doubanapp/h5/movie/{douban_id}/desc"
        try:
            rate_circuit_manager.check_circuit("douban", count_skip=False)
        except CircuitOpenError:
            return
        try:
            async with self._build_client(headers=self._mobile_headers()) as client:
                tasks: dict[str, Any] = {
                    "celebrities": client.get(f"{base}/celebrities", timeout=10.0),
                    "desc_html": client.get(desc_url, timeout=10.0),
                }
                if need_rating:
                    tasks["rating"] = client.get(f"{base}/rating", timeout=10.0)
                keys = list(tasks.keys())
                resps = await asyncio.gather(*tasks.values(), return_exceptions=True)
                sub_missing: list[str] = []
                for k, r in zip(keys, resps):
                    if isinstance(r, Exception):
                        sub_missing.append(k)
                        continue
                    sc = int(getattr(r, "status_code", 500) or 500)
                    r_url = str(getattr(r, "url", "") or "")
                    if "sec.douban.com" in r_url or sc in (403, 418):
                        rate_circuit_manager.record_failure(
                            "douban",
                            f"豆瓣子资源({k})触发风控拦截 (HTTP {sc})",
                            immediate_trip=True,
                            status_code=sc,
                            is_risk_block=True,
                        )
                        sub_missing.append(f"{k}:blocked_{sc}")
                        continue
                    if sc == 429:
                        rate_circuit_manager.record_failure(
                            "douban",
                            f"豆瓣子资源({k})触发 429 频控",
                            status_code=429,
                        )
                        sub_missing.append(f"{k}:429")
                        continue
                    if sc != 200:
                        sub_missing.append(f"{k}:http_{sc}")
                        continue
                    if k == "desc_html":
                        txt = getattr(r, "text", "") or ""
                        if "<table" in txt:
                            data["_desc_map"] = self._parse_h5_desc_table(txt)
                    else:
                        try:
                            j = r.json()
                        except Exception:
                            sub_missing.append(f"{k}:parse_err")
                            continue
                        if isinstance(j, dict):
                            data[f"_{k}_detail"] = j
                if sub_missing:
                    data["_subresource_gaps"] = sub_missing
        except Exception:
            pass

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
        poster_url = pic.get("large") or pic.get("normal") or raw.get("cover_url")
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
            av = ((c_obj.get("avatar") or {}).get("large") or (c_obj.get("avatar") or {}).get("normal") or c_obj.get("cover_url"))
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

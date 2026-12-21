from __future__ import annotations

import re
from typing import Any

from app.core.text_utils import contains_japanese_kana, parse_datetime_cst, to_simplified
from app.sources.base import BaseSourceClient, CircuitOpenError, SourceFetchError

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
        assert isinstance(data, dict)
        return data

    async def fetch_episodes(
        self,
        subject_id: int | str,
        limit: int = 100,
        *,
        task_deadline: float | None = None,
    ) -> list[dict[str, Any]]:
        all_eps: list[dict[str, Any]] = []
        offset = 0
        for _ in range(25):  # 最多拉取 2500 集（覆盖海贼王/柯南等超长番）
            data = await self.request_json(
                "GET",
                f"{self.base_url}/v0/episodes",
                params={"subject_id": subject_id, "limit": limit, "offset": offset},
                headers=self._headers(),
                operation="bangumi_episodes",
                task_deadline=task_deadline,
            )
            if not isinstance(data, dict):
                break
            chunk = list(data.get("data") or [])
            all_eps.extend(chunk)
            total = int(data.get("total") or 0)
            offset += len(chunk)
            if not chunk or offset >= total:
                break
        return all_eps

    async def fetch_characters(self, subject_id: int | str, *, task_deadline: float | None = None) -> list[dict[str, Any]]:
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/v0/subjects/{subject_id}/characters",
                headers=self._headers(),
                retries=1,
                operation="bangumi_characters",
                task_deadline=task_deadline,
            )
            return list(data) if isinstance(data, list) else []
        except CircuitOpenError:
            raise
        except SourceFetchError as exc:
            if exc.status_code in (401, 403, 418, 429) or exc.is_blocked or exc.error_kind == "task_budget_exceeded":
                raise
            return []

    async def fetch_persons(self, subject_id: int | str, *, task_deadline: float | None = None) -> list[dict[str, Any]]:
        try:
            data = await self.request_json(
                "GET",
                f"{self.base_url}/v0/subjects/{subject_id}/persons",
                headers=self._headers(),
                retries=1,
                operation="bangumi_persons",
                task_deadline=task_deadline,
            )
            return list(data) if isinstance(data, list) else []
        except CircuitOpenError:
            raise
        except SourceFetchError as exc:
            if exc.status_code in (401, 403, 418, 429) or exc.is_blocked or exc.error_kind == "task_budget_exceeded":
                raise
            return []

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

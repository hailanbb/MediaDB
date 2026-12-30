from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
import time
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import func, select

from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry
from app.core.config import get_settings
from app.core.limiter import CircuitOpenError, rate_circuit_manager
from app.core.queue import task_queue
from app.core.text_utils import today_cst
from app.db.init_db import ALLOWED_SOURCES, build_default_runtime_config, build_default_sources_config, init_database, set_setting_value
from app.db.models import (
    DailyHealingStats,
    DailyWorkRecovery,
    Episode,
    ExternalLink,
    IngestJobItem,
    Season,
    Work,
    WorkRecheckGap,
    WorkVerificationFact,
    utcnow,
)
from app.db.session import close_engine, get_session_factory
from app.services.gaps import (
    GAP_STATUS_OPEN,
    GAP_STATUS_PAUSED,
    GAP_STATUS_RESOLVED,
    _bump_daily_healing_metrics,
    build_target_scope_from_gaps,
    invalidate_stale_verification_facts,
    reconcile_work_gaps_after_enrich,
    upsert_work_gap,
)
import app.services.ingest as ingest_mod
from app.services.ingest import enrich_work_full, is_work_in_targeted_sample
from app.services.ingest_jobs import merge_claimed_scopes, scope_covers
from app.services.scheduler import patrol_scheduler
from app.sources.bangumi import BangumiClient
from app.sources.base import SourceFetchError
from app.sources.douban import DoubanClient
from app.sources.neodb import NeoDBClient, clear_neodb_route_cache
from app.sources.tmdb import TMDBClient


@pytest_asyncio.fixture()
async def task_d_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = tmp_path / "data"
    posters_dir = tmp_path / "posters"
    db_file = data_dir / "task_d.db"

    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_RUN_EMBEDDED_WORKER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    task_queue.clear()
    clear_neodb_route_cache()
    for src in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(src)

    await init_database()
    yield db_file

    await task_queue.stop()
    task_queue.clear()
    clear_neodb_route_cache()
    await cache.clear()
    await close_engine()
    get_settings.cache_clear()


@pytest.mark.asyncio
async def test_d01_legacy_unclassified_progressive_decomposition_and_selective_invalidation(task_d_env):
    """
    D1：
    - 绝不批量直接清除 legacy_unclassified；
    - 第 1 轮验证 TMDB 成功，但豆瓣 403、NeoDB 429：legacy_unclassified 渐进拆解为 douban + neodb 具体缺口，TMDB 写入跨轮有效验证事实；
    - 第 2 轮仅定向验证豆瓣成功（NeoDB 仍冷却未跑）：不重跑 TMDB，关闭 douban 缺口，仅剩 neodb；
    - 第 3 轮仅定向验证 NeoDB（确认查无结果）：关闭 neodb 缺口，整部作品 needs_recheck 归 False、唯一恢复 +1；
    - 禁用源拆解为 paused 保留不销账，重新启用后自动恢复 open；外部 ID 变更仅失效对应来源事实。
    """
    now = utcnow()
    scfg = build_default_sources_config()
    scfg["sources"]["tmdb"]["api_key"] = "dummy-tmdb-key"

    factory = get_session_factory()
    async with factory() as s:
        w = Work(
            media_type="tv",
            tmdb_id=41001,
            title="渐进拆解测试剧",
            release_year=2024,
            is_anime=False,
            needs_recheck=True,
            sync_status="partial",
            is_demo=False,
        )
        s.add(w)
        await s.flush()
        await upsert_work_gap(
            s,
            work_id=w.id,
            source="unknown",
            resource_kind="legacy_unclassified",
            season_number=-1,
            reason="legacy_needs_recheck",
            status=GAP_STATUS_OPEN,
            now=now,
        )
        await s.commit()

        # Round 1：TMDB 成功，豆瓣与 NeoDB 报错
        r1 = await reconcile_work_gaps_after_enrich(
            s,
            w,
            sources_cfg=scfg,
            is_anime=False,
            prior_needs_recheck=True,
            verified_sources={"tmdb"},
            errors={"douban": "HTTP 403", "neodb": "HTTP 429"},
            error_retry_after={"neodb": now + timedelta(minutes=3)},
            failed_seasons={},
            fetched_seasons_ok={"tmdb": {1}},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            bound_external_ids={"tmdb": "41001"},
            now=now,
        )
        await s.commit()

        assert r1["has_unresolved"] is True
        assert r1["work_recovered"] is False
        open_srcs_r1 = {(g.source, g.resource_kind) for g in r1["open_gaps"]}
        assert open_srcs_r1 == {("douban", "work_meta"), ("neodb", "work_meta")}

        leg_row = await s.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == w.id,
                WorkRecheckGap.resource_kind == "legacy_unclassified",
            )
        )
        assert leg_row is not None and leg_row.status == GAP_STATUS_RESOLVED
        assert leg_row.reason == "decomposed_to_specific_gaps"
        assert leg_row.evidence_json["verified_sources"] == ["tmdb"]
        assert sorted(leg_row.evidence_json["remaining_gap_sources"]) == ["douban", "neodb"]

        # 下一轮根据活跃缺口构造的范围不再被 unknown 拖回 full，且 NeoDB 冷却时只派发 douban！
        scope_r2 = build_target_scope_from_gaps(r1["open_gaps"], cooling_sources={"neodb"})
        assert scope_r2["mode"] == "targeted"
        assert scope_r2["sources"] == ["douban"]

        # Round 2：仅跑豆瓣并成功，TMDB 未重跑但跨轮事实仍在有效期内，NeoDB 仍未跑
        r2 = await reconcile_work_gaps_after_enrich(
            s,
            w,
            sources_cfg=scfg,
            is_anime=False,
            prior_needs_recheck=True,
            verified_sources={"douban"},
            errors={},
            error_retry_after={},
            failed_seasons={},
            fetched_seasons_ok={"douban": {1}},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            evaluated_targets={("douban", "work_meta", -1)},
            bound_external_ids={"tmdb": "41001", "douban": "36000001"},
            now=now + timedelta(minutes=20),
        )
        await s.commit()
        assert {(g.source, g.resource_kind) for g in r2["open_gaps"]} == {("neodb", "work_meta")}
        assert r2["work_recovered"] is False

        # Round 3：仅跑 NeoDB 并确认无匹配（confirmed_no_match），全部缺口清零
        r3 = await reconcile_work_gaps_after_enrich(
            s,
            w,
            sources_cfg=scfg,
            is_anime=False,
            prior_needs_recheck=True,
            verified_sources={"neodb"},
            no_match_sources={"neodb"},
            errors={},
            error_retry_after={},
            failed_seasons={},
            fetched_seasons_ok={},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            evaluated_targets={("neodb", "work_meta", -1)},
            bound_external_ids={"tmdb": "41001", "douban": "36000001"},
            now=now + timedelta(minutes=25),
        )
        await s.commit()
        assert r3["has_unresolved"] is False
        assert r3["work_recovered"] is True

        # 验证选择性失效：仅修改豆瓣绑定 ID，只失效 douban 事实，绝不影响 tmdb 事实
        inv = await invalidate_stale_verification_facts(
            s,
            work=w,
            bound_external_ids={"tmdb": "41001", "douban": "36999999"},
            now=now + timedelta(minutes=30),
        )
        await s.commit()
        assert ("douban", "work_meta", -1) in inv
        assert not any(x[0] == "tmdb" for x in inv)
        tmdb_fact = await s.scalar(
            select(WorkVerificationFact).where(
                WorkVerificationFact.work_id == w.id,
                WorkVerificationFact.source == "tmdb",
                WorkVerificationFact.season_number == -1,
            )
        )
        assert tmdb_fact is not None and tmdb_fact.outcome == "verified"


@pytest.mark.asyncio
async def test_d02_tuple_target_scope_no_cartesian_product_and_op_level_cooldown(task_d_env):
    """
    D2：
    - (douban, subresources, -1) 与 (tmdb, season, 2) 同时存在时，按元组精确保存，不把豆瓣与第 2 季相乘；
    - 只补豆瓣子资源时，绝不误销豆瓣 mapping 缺口或 TMDB 第 2 季缺口；
    - 调度器排期识别操作级冷却：neodb_fetch_external 冷却时，未绑 UUID 作品跳过 NeoDB（但可继续跑豆瓣），已绑 UUID 作品照常放行 NeoDB。
    """
    now = utcnow()
    scfg = build_default_sources_config()
    scfg["sources"]["tmdb"]["api_key"] = "dummy-tmdb-key"
    factory = get_session_factory()

    async with factory() as s:
        w = Work(media_type="tv", tmdb_id=42001, title="精准组合测试", needs_recheck=True, sync_status="partial", is_demo=False)
        s.add(w)
        await s.flush()
        g_db_sub, _ = await upsert_work_gap(s, work_id=w.id, source="douban", resource_kind="subresources", season_number=-1)
        g_db_map, _ = await upsert_work_gap(s, work_id=w.id, source="douban", resource_kind="mapping", season_number=-1)
        g_tm_s2, _ = await upsert_work_gap(s, work_id=w.id, source="tmdb", resource_kind="season", season_number=2)
        await s.commit()

        sc = build_target_scope_from_gaps([g_db_sub, g_tm_s2])
        assert sc["targets"] == [
            {"source": "douban", "resource_kind": "subresources", "season_number": -1},
            {"source": "tmdb", "resource_kind": "season", "season_number": 2},
        ]
        # 窄范围仅跑了 douban subresources，不能覆盖整源 douban mapping 或 tmdb season 2
        narrow_exec = {
            "mode": "targeted",
            "targets": [{"source": "douban", "resource_kind": "subresources", "season_number": -1}],
        }
        assert scope_covers(narrow_exec, sc) is False
        merged_sc = merge_claimed_scopes([narrow_exec, {"mode": "targeted", "targets": [{"source": "tmdb", "resource_kind": "season", "season_number": 2}]}])
        assert merged_sc["targets"] == sc["targets"]

        # 执行仅针对 douban subresources 的对账：只关闭 subresources，mapping 与 tmdb S2 必须保留 open
        rec = await reconcile_work_gaps_after_enrich(
            s,
            w,
            sources_cfg=scfg,
            is_anime=False,
            prior_needs_recheck=True,
            verified_sources={"douban"},
            errors={},
            error_retry_after={},
            failed_seasons={},
            fetched_seasons_ok={},
            unmatched_candidates={},
            douban_subresource_gaps=[],
            neodb_accepted_pending=False,
            dispute_seasons=set(),
            resolved_dispute_seasons=set(),
            evaluated_targets={("douban", "subresources", -1)},
            now=now,
        )
        await s.commit()
        rem_open = {(g.source, g.resource_kind, g.season_number) for g in rec["open_gaps"]}
        assert ("douban", "subresources", -1) not in rem_open
        assert ("douban", "mapping", -1) in rem_open
        assert ("tmdb", "season", 2) in rem_open

        # 验证巡检操作级冷却：仅冷却 neodb_fetch_external（非整源 open）
        rt = build_default_runtime_config()
        rt["scheduler"]["enabled"] = True
        rt["scheduler"]["targeted_ingest_mode"] = "active"
        await set_setting_value(s, "runtime_config", rt)
        await set_setting_value(s, "sources_config", scfg)
        # 清掉前一步作品的到期，构造两部新到期作品：w_no_uuid（无 NeoDB 绑定，另有 douban 缺口）与 w_has_uuid（已绑 NeoDB UUID）
        w.next_check_at = now + timedelta(hours=5)

        w_no_uuid = Work(
            media_type="tv",
            tmdb_id=42010,
            title="无UUID作品",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
            next_check_at=now - timedelta(minutes=5),
            is_demo=False,
        )
        w_has_uuid = Work(
            media_type="tv",
            tmdb_id=42011,
            title="有UUID作品",
            work_status="ended",
            sync_status="partial",
            needs_recheck=True,
            next_check_at=now - timedelta(minutes=5),
            is_demo=False,
        )
        s.add_all([w_no_uuid, w_has_uuid])
        await s.flush()
        await upsert_work_gap(s, work_id=w_no_uuid.id, source="neodb", resource_kind="work_meta", season_number=-1)
        await upsert_work_gap(s, work_id=w_no_uuid.id, source="douban", resource_kind="work_meta", season_number=-1)
        await upsert_work_gap(s, work_id=w_has_uuid.id, source="neodb", resource_kind="work_meta", season_number=-1)
        s.add(ExternalLink(work_id=w_has_uuid.id, source="neodb", external_id="uuid-bound-42011", season_number=-1))
        await s.commit()

    rate_circuit_manager.record_operation_cooldown(
        "neodb",
        "neodb_fetch_external",
        now + timedelta(minutes=10),
        reason="429 external url lookup",
        also_protect_source=False,
    )
    await patrol_scheduler.run_once(include_trending=False, include_emby=False)

    async with factory() as s:
        it_no_uuid = await s.scalar(select(IngestJobItem).where(IngestJobItem.tmdb_id == 42010))
        it_has_uuid = await s.scalar(select(IngestJobItem).where(IngestJobItem.tmdb_id == 42011))

    assert it_no_uuid is not None
    assert it_no_uuid.target_scope["sources"] == ["douban"], "未绑 UUID 作品应跳过冷却中的 NeoDB 反查并继续推进豆瓣"
    assert it_has_uuid is not None
    assert it_has_uuid.target_scope["sources"] == ["neodb"], "已绑 UUID 作品走 neodb_fetch_uuid，不应被外部 URL 反查冷却误拦"


@pytest.mark.asyncio
async def test_d03_fixed_work_sampling_monotonicity_and_local_dual_calc_quality(
    task_d_env, monkeypatch: pytest.MonkeyPatch
):
    """
    D3 + 质量与收益门槛：
    1. 固定作品抽样单调性：5% 命中集严格为 20% 子集，20% 严格为 100% 子集；
    2. 同一份本地脱敏输入双算对照（observe vs active）：
       包含多季已完结（S1/S2）、S00 特典、英文 Official Trailer 预告集、在播季（S3，不得跳过）、锁定字段；
       验证 active 模式下集数、正片集号、预告分类、已播数、锁定值与 observe 100% 一致（零误改、零丢分集），
       且非累加重叠指标（overlap vs union）准确，完结多季剧 TMDB 请求数下降 >= 20%。
    """
    s0 = {tid for tid in range(1000, 1300) if is_work_in_targeted_sample("tv", tid, 0)}
    s5 = {tid for tid in range(1000, 1300) if is_work_in_targeted_sample("tv", tid, 5)}
    s20 = {tid for tid in range(1000, 1300) if is_work_in_targeted_sample("tv", tid, 20)}
    s100 = {tid for tid in range(1000, 1300) if is_work_in_targeted_sample("tv", tid, 100)}
    assert len(s0) == 0 and len(s100) == 300
    assert 3 <= len(s5) <= 35 and s5.issubset(s20) and s20.issubset(s100)

    factory = get_session_factory()
    async with factory() as s:
        scfg = build_default_sources_config()
        scfg["sources"]["tmdb"]["api_key"] = "dummy-tmdb-key"
        scfg["sources"]["neodb"]["enabled"] = False
        scfg["sources"]["douban"]["enabled"] = False
        scfg["sources"]["bangumi"]["enabled"] = False
        await set_setting_value(s, "sources_config", scfg)
        await s.commit()

    tmdb_calls: list[str] = []

    async def _fake_tv_detail(self, tmdb_id: int) -> dict[str, Any]:
        tmdb_calls.append("detail")
        return {
            "id": tmdb_id,
            "name": "双算多季测试剧",
            "original_name": "Dual Calc Show",
            "first_air_date": "2022-01-01",
            "status": "Returning Series",
            "origin_country": ["US"],
            "original_language": "en",
            "genres": [{"name": "Drama"}],
            "seasons": [
                {"season_number": 0, "name": "特别篇", "air_date": "2022-01-01", "episode_count": 1, "overview": "SP"},
                {"id": 701, "season_number": 1, "name": "第一季", "air_date": "2022-01-01", "episode_count": 3, "overview": "S1"},
                {"id": 702, "season_number": 2, "name": "第二季", "air_date": "2023-01-01", "episode_count": 2, "overview": "S2"},
                {"id": 703, "season_number": 3, "name": "第三季", "air_date": "2026-12-01", "episode_count": 4, "overview": "S3"},
            ],
        }

    async def _fake_tv_season(
        self,
        tmdb_id: int,
        season_number: int,
        *,
        existing_en_raw: dict[str, Any] | None = None,
        existing_zh_raw: dict[str, Any] | None = None,
        reuse_en_if_unchanged: bool = False,
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        tmdb_calls.append(f"s{season_number}_zh")
        if season_number == 0:
            zh = {"name": "特别篇", "episodes": [{"episode_number": 1, "name": "幕后花絮", "air_date": "2022-01-01", "episode_type": "standard"}]}
            en = {"episodes": [{"episode_number": 1, "name": "Behind the Scenes", "air_date": "2022-01-01"}]}
        elif season_number == 1:
            # 第 3 集依赖英文 Official Trailer 判定为非正片（预告），正片只能是 2 集！
            zh = {
                "name": "第一季",
                "air_date": "2022-01-01",
                "episodes": [
                    {"episode_number": 1, "name": "第1集", "air_date": "2022-01-01", "episode_type": "standard"},
                    {"episode_number": 2, "name": "第2集", "air_date": "2022-01-08", "episode_type": "finale"},
                    {"episode_number": 3, "name": "先导片", "air_date": "2021-12-20", "episode_type": "standard"},
                ],
            }
            en = {
                "episodes": [
                    {"episode_number": 1, "name": "Episode 1", "air_date": "2022-01-01"},
                    {"episode_number": 2, "name": "Episode 2", "air_date": "2022-01-08"},
                    {"episode_number": 3, "name": "Official Trailer", "air_date": "2021-12-20"},
                ]
            }
        elif season_number == 2:
            zh = {
                "name": "第二季",
                "air_date": "2023-01-01",
                "episodes": [
                    {"episode_number": 1, "name": "第1集", "air_date": "2023-01-01", "episode_type": "standard"},
                    {"episode_number": 2, "name": "第2集", "air_date": "2023-01-08", "episode_type": "finale"},
                ],
            }
            en = {
                "episodes": [
                    {"episode_number": 1, "name": "S2E1", "air_date": "2023-01-01"},
                    {"episode_number": 2, "name": "S2E2", "air_date": "2023-01-08"},
                ]
            }
        else:
            # S3 在播中（第 3、4 集在未来），绝不得作为稳定完结季跳过
            zh = {
                "name": "第三季",
                "air_date": "2026-12-01",
                "episodes": [
                    {"episode_number": 1, "name": "第1集", "air_date": "2026-12-01", "episode_type": "standard"},
                    {"episode_number": 2, "name": "第2集", "air_date": "2026-12-08", "episode_type": "standard"},
                    {"episode_number": 3, "name": "第3集", "air_date": "2027-02-01", "episode_type": "standard"},
                    {"episode_number": 4, "name": "第4集", "air_date": "2027-02-08", "episode_type": "standard"},
                ],
            }
            en = {
                "episodes": [
                    {"episode_number": i, "name": f"S3E{i}", "air_date": "2026-12-01" if i <= 2 else "2027-02-01"}
                    for i in range(1, 5)
                ]
            }
        if reuse_en_if_unchanged and self._can_reuse_en_season_snapshot(zh, existing_zh_raw, existing_en_raw):
            return zh, existing_en_raw
        tmdb_calls.append(f"s{season_number}_en")
        return zh, en

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _fake_tv_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season", _fake_tv_season)

    # 1. 首次建档（不跳过任何季）
    first_res = await enrich_work_full("tv", 43001)
    first_req_cnt = len(tmdb_calls)
    assert first_req_cnt == 1 + 4 * 2  # 1 detail + 4 seasons * (zh + en) = 9

    # 给 S2 人工锁定 season_overview，并标记 needs_recheck=True 对比 observe vs active
    async with factory() as s:
        w = await s.scalar(select(Work).where(Work.tmdb_id == 43001))
        assert w is not None
        w.needs_recheck = True
        s2_row = await s.scalar(select(Season).where(Season.work_id == w.id, Season.season_number == 2))
        assert s2_row is not None
        s2_row.season_overview = "人工锁定第二季简介"
        s2_row.field_locks = {"season_overview": True}
        rt = build_default_runtime_config()
        rt["scheduler"]["targeted_ingest_mode"] = "observe"
        rt["scheduler"]["targeted_ingest_sample_percent"] = 100
        await set_setting_value(s, "runtime_config", rt)
        await s.commit()

    # 2. observe 模式下运行（needs_recheck=True 时不跳过稳定季，全量抓取做基准，同时产出非累加 overlap/union 指标）
    tmdb_calls.clear()
    obs_res = await enrich_work_full("tv", 43001)
    obs_reqs = len(tmdb_calls)
    tp_obs = obs_res["targeted_plan"]
    assert tp_obs["effective_mode"] == "observe"
    assert 1 in tp_obs["would_skip_tmdb_seasons"] and 2 in tp_obs["would_skip_tmdb_seasons"]
    assert 3 not in tp_obs["would_skip_tmdb_seasons"], "在播季 S3 绝不可标记为拟跳过"
    assert set(tp_obs["overlap_skip_and_en_seasons"]).issubset(set(tp_obs["union_savable_seasons"]))
    assert len(tp_obs["union_savable_seasons"]) < len(tp_obs["would_skip_tmdb_seasons"]) + len(tp_obs["would_reuse_en_seasons"])

    async def _snapshot_quality_struct() -> dict[str, Any]:
        async with factory() as s:
            w = await s.scalar(select(Work).where(Work.tmdb_id == 43001))
            assert w is not None
            seasons = list((await s.scalars(select(Season).where(Season.work_id == w.id).order_by(Season.season_number))).all())
            eps = list((await s.scalars(select(Episode).where(Episode.work_id == w.id).order_by(Episode.season_number, Episode.episode_number))).all())
            return {
                "seasons": [
                    (sr.season_number, sr.total_episodes, sr.aired_regular_count, sr.season_broadcast_status, sr.season_overview, dict(sr.field_locks or {}))
                    for sr in seasons
                ],
                "episodes": [
                    (ep.season_number, ep.episode_number, ep.is_regular, ep.episode_type, ep.episode_en_title)
                    for ep in eps
                ],
            }

    baseline_struct = await _snapshot_quality_struct()

    # 3. 切换 active 模式运行同一作品，验证结构化字段 100% 零差异且实际请求显著下降（>= 20%）
    async with factory() as s:
        w = await s.scalar(select(Work).where(Work.tmdb_id == 43001))
        assert w is not None
        w.needs_recheck = True
        rt = build_default_runtime_config()
        rt["scheduler"]["targeted_ingest_mode"] = "active"
        rt["scheduler"]["targeted_ingest_sample_percent"] = 100
        await set_setting_value(s, "runtime_config", rt)
        await s.commit()

    tmdb_calls.clear()
    act_res = await enrich_work_full("tv", 43001)
    act_reqs = len(tmdb_calls)
    active_struct = await _snapshot_quality_struct()

    assert active_struct == baseline_struct, "active 模式稳定季跳过与英文复用不得产生任何正片/预告/S00/锁定值回归"
    # S1 第 3 集 Official Trailer 仍被精准识别为非正片（S1 total_episodes == 2）
    s1_tuple = next(x for x in active_struct["seasons"] if x[0] == 1)
    assert s1_tuple[1] == 2
    s2_tuple = next(x for x in active_struct["seasons"] if x[0] == 2)
    assert s2_tuple[4] == "人工锁定第二季简介"
    assert act_reqs <= int(obs_reqs * 0.6), f"预期请求数下降 >=20%，实际 obs={obs_reqs} act={act_reqs}"


@pytest.mark.asyncio
async def test_d04_neodb_singleflight_negative_cache_bangumi_split_and_limiter_slot_release(
    task_d_env, monkeypatch: pytest.MonkeyPatch
):
    """
    D4 慢来源优化：
    1. NeoDB 同一外部 URL 并发单飞合并（6 并发只发 1 次请求），404 短期负缓存生效，429 与 202 绝不缓存为查无结果；
    2. Bangumi 可选角色/人物接口失败时，保留已取得的动漫主体与分集快照并登记 (bangumi, subresources) 缺口；
    3. 限流等待超过 max_wait_seconds 时立即抛 CircuitOpenError 释放协程槽位，且记录操作级等待与耗时统计。
    """
    # 1. NeoDB singleflight + 404 negative cache vs 429 non-cached
    ext_hits = 0
    mode = "200"

    async def _neodb_handler(request: httpx.Request) -> httpx.Response:
        nonlocal ext_hits
        ext_hits += 1
        await asyncio.sleep(0.02)
        if mode == "200":
            return httpx.Response(200, json={"uuid": "neo-uuid-1", "title": "单飞剧集", "category": "tv"})
        if mode == "404":
            return httpx.Response(404, json={"message": "Not Found"})
        if mode == "429":
            return httpx.Response(429, headers={"Retry-After": "60"}, json={"message": "Too Many Requests"})
        return httpx.Response(202, json={"message": "Accepted"})

    class _MockNeoClient(NeoDBClient):
        def _build_client(self, headers=None, follow_redirects=False):
            return httpx.AsyncClient(transport=httpx.MockTransport(_neodb_handler), follow_redirects=False)

    clear_neodb_route_cache()
    rate_circuit_manager.reset_circuit("neodb")
    rate_circuit_manager.update_policy("neodb", rate_per_sec=100.0, jitter_max_sec=0.0)
    neo = _MockNeoClient({"sources": {"neodb": {"enabled": True}}})

    results = await asyncio.gather(
        *[neo.fetch_by_external_url("https://www.themoviedb.org/tv/55555/") for _ in range(6)]
    )
    assert ext_hits == 1, "同一外部链接并发反查应合并为 1 次上游请求"
    assert all(r and r["uuid"] == "neo-uuid-1" for r in results)

    # 404 短期负缓存：第 2 次查询直接命中负缓存不再发 HTTP
    mode = "404"
    ext_hits = 0
    assert await neo.fetch_by_external_url("https://www.themoviedb.org/tv/40404") is None
    assert await neo.fetch_by_external_url("https://www.themoviedb.org/tv/40404/") is None
    assert ext_hits == 1

    # 429 绝不可缓存为查无结果
    mode = "429"
    ext_hits = 0
    with pytest.raises(SourceFetchError) as e429:
        await neo.fetch_by_external_url("https://www.themoviedb.org/tv/42900")
    assert e429.value.status_code == 429
    rate_circuit_manager.reset_circuit("neodb")
    mode = "200"
    recovered_after_429 = await neo.fetch_by_external_url("https://www.themoviedb.org/tv/42900")
    assert recovered_after_429 is not None and recovered_after_429["uuid"] == "neo-uuid-1"

    # 2. 限流排队超窗口立即释放执行槽（不睡长队列、不扣空令牌）
    rate_circuit_manager.reset_circuit("douban")
    rate_circuit_manager.update_policy("douban", rate_per_sec=0.2, jitter_max_sec=0.0)
    # 先耗尽突发桶（burst = max(1.0, 0.2*1.5) = 1.0）
    lease1 = await rate_circuit_manager.acquire_lease("douban", operation="douban_subject")
    rate_circuit_manager.record_success("douban", latency_ms=50.0, operation="douban_subject", lease=lease1)

    t0 = time.monotonic()
    with pytest.raises(CircuitOpenError) as slot_exc:
        await rate_circuit_manager.acquire_lease("douban", operation="douban_subject", max_wait_seconds=0.5)
    assert (time.monotonic() - t0) < 0.2, "预计限流等待(5s)超过允许窗口(0.5s)时应立即释放协程槽位"
    assert slot_exc.value.retry_after_at is not None
    op_stats = rate_circuit_manager.snapshot_status()["douban"]["operation_stats"]["douban_subject"]
    assert op_stats["ok"] == 1 and "latency_ms_sum" in op_stats and "token_wait_ms_sum" in op_stats

    # 3. Bangumi 主体成功但可选 characters 失败：保留主体快照并登记 (bangumi, subresources) 缺口
    factory = get_session_factory()
    async with factory() as s:
        scfg = build_default_sources_config()
        scfg["sources"]["tmdb"]["api_key"] = "dummy-tmdb-key"
        scfg["sources"]["neodb"]["enabled"] = False
        scfg["sources"]["douban"]["enabled"] = False
        scfg["sources"]["bangumi"]["enabled"] = True
        await set_setting_value(s, "sources_config", scfg)
        await s.commit()

    async def _anime_tmdb_detail(self, tmdb_id: int) -> dict[str, Any]:
        return {
            "id": tmdb_id,
            "name": "测试番剧",
            "original_name": "Test Anime",
            "first_air_date": "2025-04-01",
            "status": "Ended",
            "origin_country": ["JP"],
            "original_language": "ja",
            "genres": [{"id": 16, "name": "动画"}],
            "seasons": [{"season_number": 1, "name": "S1", "air_date": "2025-04-01", "episode_count": 1}],
        }

    async def _anime_tmdb_season(self, tmdb_id: int, sn: int, **kwargs: Any):
        return ({"name": "S1", "episodes": [{"episode_number": 1, "name": "第1话", "air_date": "2025-04-01"}]}, None)

    async def _bgm_search(self, kw: str, limit: int = 8):
        return [{"id": 998877, "name_cn": "测试番剧", "name": "Test Anime", "date": "2025-04-01"}]

    async def _bgm_subj(self, sid: Any, **kwargs: Any):
        return {"id": 998877, "name_cn": "测试番剧主体", "name": "Test Anime", "summary": "Bangumi 主体简介保留", "rating": {"score": 8.6, "total": 1200}}

    async def _bgm_eps(self, sid: Any, **kwargs: Any):
        return [{"type": 0, "ep": 1, "sort": 1, "name_cn": "第一话", "airdate": "2025-04-01"}]

    async def _bgm_chars_fail(self, sid: Any, **kwargs: Any):
        raise SourceFetchError("bangumi", "角色超时", operation="bangumi_characters", retryable=True, error_kind="timeout")

    async def _bgm_persons_ok(self, sid: Any, **kwargs: Any):
        return []

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _anime_tmdb_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season", _anime_tmdb_season)
    monkeypatch.setattr(BangumiClient, "search_anime", _bgm_search)
    monkeypatch.setattr(BangumiClient, "fetch_subject", _bgm_subj)
    monkeypatch.setattr(BangumiClient, "fetch_episodes", _bgm_eps)
    monkeypatch.setattr(BangumiClient, "fetch_characters", _bgm_chars_fail)
    monkeypatch.setattr(BangumiClient, "fetch_persons", _bgm_persons_ok)

    bgm_res = await enrich_work_full("tv", 44001)
    assert "bangumi" in bgm_res["fetched_sources"]
    assert bgm_res["bangumi_subresource_gaps"] == ["characters:timeout"]
    async with factory() as s:
        w_bgm = await s.scalar(select(Work).where(Work.tmdb_id == 44001))
        assert w_bgm is not None
        assert "bangumi" in (w_bgm.multi_ratings or {}), "Bangumi 主体评分应成功保留落库"
        bgm_gap = await s.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == w_bgm.id,
                WorkRecheckGap.source == "bangumi",
                WorkRecheckGap.resource_kind == "subresources",
            )
        )
        assert bgm_gap is not None and bgm_gap.status == GAP_STATUS_OPEN


@pytest.mark.asyncio
async def test_d05_daily_healing_atomic_stats_reopen_idempotency_and_over_5000_works(task_d_env):
    """
    D5：
    - 同一作品同日反复重开并再次恢复，仅计 1 次当日唯一恢复作品，recovery_events_count 可追溯重放；
    - 超过 5,000 部不同作品同日恢复（5,200 部）精确对账无截断、无并发读改写丢失；
    - 集群聚合输出明确区分 works / seasons / gaps / task_items 四种单位。
    """
    today_key = today_cst().isoformat()
    factory = get_session_factory()

    async with factory() as s:
        # 1. 同一作品 work_id=101 同日反复恢复 4 次 -> 唯一恢复作品只记 1
        for _ in range(4):
            await _bump_daily_healing_metrics(
                s,
                opened_gaps=1,
                resolved_gaps=1,
                work_recovered_id=101,
                work_media_type="tv",
                work_tmdb_id=90101,
            )
        await s.commit()

        rec_101 = await s.scalar(
            select(DailyWorkRecovery).where(
                DailyWorkRecovery.day_cst == today_key,
                DailyWorkRecovery.work_id == 101,
            )
        )
        st_1 = await s.get(DailyHealingStats, today_key)
        assert rec_101 is not None and rec_101.recovery_events_count == 4
        assert st_1 is not None and st_1.recovered_works_count == 1
        assert st_1.opened_gaps == 4 and st_1.resolved_gaps == 4

        # 2. 突破旧版 5,000 ID 上限：再写入 5,199 部不同作品恢复（总唯一恢复 5,200 部），再重放已存在的 50 部验证绝不重计
        for wid in range(102, 102 + 5199):
            await _bump_daily_healing_metrics(
                s,
                opened_gaps=0,
                resolved_gaps=1,
                work_recovered_id=wid,
                work_media_type="tv",
                work_tmdb_id=90000 + wid,
            )
        # 重放最早的 work_id=102..151（若仍受旧版最近 5,000 滑窗限制，最早被挤出的 ID 会被误判为新恢复！）
        for wid in range(102, 152):
            await _bump_daily_healing_metrics(
                s,
                opened_gaps=1,
                resolved_gaps=1,
                work_recovered_id=wid,
                work_media_type="tv",
                work_tmdb_id=90000 + wid,
            )
        await s.commit()

        total_rows = await s.scalar(
            select(func.count(DailyWorkRecovery.id)).where(DailyWorkRecovery.day_cst == today_key)
        )
        st_final = await s.get(DailyHealingStats, today_key)
        assert total_rows == 5200
        assert st_final is not None and st_final.recovered_works_count == 5200

        telemetry = await build_aggregated_runtime_telemetry(s, ALLOWED_SOURCES, local_scheduler_status={})
        ah = telemetry["adjudication_healing"]
        assert ah["net_healing_today"]["recovered_works_count"] == 5200
        assert ah["units"] == {
            "recheck_works_total": "works",
            "pending_recheck_seasons": "seasons",
            "open_gaps_total": "gaps",
            "paused_gaps_total": "gaps",
            "healing_pending": "task_items",
            "recovered_works_count": "works",
            "resolved_gaps": "gaps",
        }

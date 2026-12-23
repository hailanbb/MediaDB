from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any

from httpx import ASGITransport, AsyncClient
import pytest
import pytest_asyncio
from sqlalchemy import select

from app.core.cache import cache
from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.queue import task_queue
from app.core.text_utils import today_cst
from app.db.init_db import build_default_runtime_config, build_default_sources_config, init_database
from app.db.models import Episode, Season, Work, WorkRecheckGap
from app.db.session import close_engine, get_session_factory
from app.main import app
from app.services.fusion import (
    audit_existing_pt_seasons,
    compute_work_business_fingerprint,
    fuse_work_from_snapshots,
    upsert_source_snapshot,
)
from app.services.gaps import GAP_STATUS_OPEN, GAP_STATUS_RESOLVED, reconcile_work_gaps_after_enrich
from app.services.mediaflow_pt import _extract_torrent_seasons, analyze_pt_torrents_for_episodes


@pytest_asyncio.fixture()
async def task_a_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    data_dir = tmp_path / "data"
    posters_dir = tmp_path / "posters"
    db_file = data_dir / "task_a.db"

    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_ADMIN_USERNAME", "admin")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "TaskATestPass#2026")
    monkeypatch.setenv("MEDIADB_JWT_SECRET", "task-a-jwt-secret-key-2026-mediadb")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "task-a-fernet-secret-key-2026-mediadb")
    monkeypatch.setenv("MEDIADB_API_KEY_PEPPER", "task-a-pepper-2026")
    monkeypatch.setenv("MEDIADB_RUN_EMBEDDED_WORKER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")

    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    task_queue.clear()
    rate_circuit_manager._circuits.clear()
    rate_circuit_manager._buckets.clear()

    await init_database()

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client

    await task_queue.stop()
    await cache.clear()
    await close_engine()
    get_settings.cache_clear()


async def _admin_headers(client: AsyncClient) -> dict[str, str]:
    r = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "TaskATestPass#2026"})
    assert r.status_code == 200
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


async def _seed_disputed_show(
    session,
    *,
    tmdb_id: int,
    title: str = "Overseas Mystery",
    origin_country: list[str] | None = None,
    tmdb_ep: int = 20,
    douban_ep: int = 10,
    tmdb_episodes_list: list[dict[str, Any]] | None = None,
    tmdb_runtime: int | None = None,
    douban_runtime: int | None = None,
    episode_groups_detailed: list[dict[str, Any]] | None = None,
    work_status: str = "returning",
) -> Work:
    countries = origin_country if origin_country is not None else ["US"]
    w = Work(
        media_type="tv",
        tmdb_id=tmdb_id,
        category_group="tv",
        sub_category="国产剧" if "CN" in countries else "欧美剧",
        title=title,
        original_title=title,
        origin_country=countries,
        original_language="zh" if "CN" in countries else "en",
        work_status=work_status,
        seasons_present=[1],
        sync_status="ready",
    )
    session.add(w)
    await session.flush()

    tmdb_w_norm: dict[str, Any] = {
        "title": title,
        "origin_country": countries,
        "work_status": work_status,
        "seasons": [{"season_number": 1, "season_name": "Season 1", "episode_count": tmdb_ep}],
    }
    if tmdb_runtime:
        tmdb_w_norm["episode_run_time"] = tmdb_runtime
    if episode_groups_detailed:
        tmdb_w_norm["episode_groups_detailed"] = episode_groups_detailed

    douban_s1_norm: dict[str, Any] = {"title": title, "total_episodes": douban_ep}
    if douban_runtime:
        douban_s1_norm["episode_run_time"] = douban_runtime

    tmdb_s1_norm: dict[str, Any] = {"season_name": "Season 1", "total_episodes": tmdb_ep}
    if tmdb_episodes_list is not None:
        tmdb_s1_norm["episodes"] = tmdb_episodes_list
    if tmdb_runtime:
        tmdb_s1_norm["episode_run_time"] = tmdb_runtime

    await upsert_source_snapshot(session, w.id, "tmdb", tmdb_w_norm, {}, season_number=-1, external_id=str(tmdb_id))
    await upsert_source_snapshot(session, w.id, "tmdb", tmdb_s1_norm, {}, season_number=1, external_id=f"{tmdb_id}:S1")
    await upsert_source_snapshot(session, w.id, "douban", douban_s1_norm, {}, season_number=1, external_id=f"db_{tmdb_id}")
    return w


# ==================== A01 ~ A14 纯函数与融合最小回归矩阵 ====================

def test_a01_to_a10_pure_adjudication_matrix():
    # A01: 可信同版整季 1-10，明确完结，无反证 -> 确认 10
    r_a01 = analyze_pt_torrents_for_episodes(
        {
            "data": {
                "items": [
                    {
                        "torrent": {"title": "Show.S01E01-E10.Complete.1080p.WEB-DL", "subtitle": "第一季 全10集 完结"},
                        "episode_scope": {
                            "season_number": 1,
                            "scope_kind": "verified_season_pack",
                            "episodes": list(range(1, 11)),
                        },
                    }
                ]
            }
        },
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
    )
    assert r_a01["pt_status"] == "complete_pack_consensus"
    assert r_a01["confirmed_episodes"] == 10
    assert r_a01["tentative_episodes"] is None
    assert r_a01["needs_recheck"] is False

    # A02: 仅 S01E01-E10、[01-10]、区间加“更新至”、或片名自带“全集”的裸区间 -> 观测 10，不确认 10，range_only
    for raw_case in (
        ["Show.S01E01-E10.1080p.WEB-DL"],
        ["[SubGroup][Show][S01][01-10][1080p]"],
        ["Show.S01E01-E10.Complete.更新至10集"],
        ["某某全集.S01E01-E10.1080p"],
    ):
        r_a02 = analyze_pt_torrents_for_episodes(
            raw_case,
            season_number=1,
            tmdb_episodes=20,
            douban_episodes=10,
            work_title="某某全集",
        )
        assert r_a02["confirmed_episodes"] is None
        assert r_a02["observed_max_episode"] == 10
        assert r_a02["needs_recheck"] is True
        assert r_a02["needs_recheck_reason"] == "range_only"

    # A03 (pure part): 仅 10 个单集或仅 E10 -> insufficient_evidence，绝不确认 10
    r_a03 = analyze_pt_torrents_for_episodes(
        [f"Show.S01E{i:02d}.1080p.WEB-DL" for i in range(1, 11)],
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
    )
    assert r_a03["confirmed_episodes"] is None
    assert r_a03["observed_max_episode"] == 10
    assert r_a03["needs_recheck"] is True
    assert r_a03["needs_recheck_reason"] == "insufficient_evidence"

    # A04: PT 全 10，但 TMDB 同版已有正片 E11 已播 -> 不确认 10，暂用 20，higher_regular_episode
    r_a04 = analyze_pt_torrents_for_episodes(
        ["Show.S01E01-E10.Complete.全10集.1080p"],
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
        aired_regular_episodes=list(range(1, 12)),
    )
    assert r_a04["confirmed_episodes"] is None
    assert r_a04["tentative_episodes"] == 20
    assert r_a04["observed_max_episode"] == 11
    assert r_a04["needs_recheck"] is True
    assert r_a04["needs_recheck_reason"] == "higher_regular_episode"

    # A05: 只有已排期未来 E11，尚未播出 -> 不确认 10，不增加已观测/已播数，future_episode_conflict
    r_a05 = analyze_pt_torrents_for_episodes(
        ["Show.S01E01-E10.Complete.全10集.1080p"],
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
        aired_regular_episodes=list(range(1, 11)),
        scheduled_future_episodes=[11],
    )
    assert r_a05["confirmed_episodes"] is None
    assert r_a05["tentative_episodes"] == 20
    assert r_a05["observed_max_episode"] == 10
    assert r_a05["needs_recheck"] is True
    assert r_a05["needs_recheck_reason"] == "future_episode_conflict"

    # A06: 第 11 集仅为预告或 S00，另有 A01 强证据 -> 过滤非正片，仍可确认 10
    r_a06 = analyze_pt_torrents_for_episodes(
        [
            "Show.S01E01-E10.Complete.全10集.1080p",
            "Show.S00E11.Special.1080p",
            "Show.S01E11.Trailer.先导预告.1080p",
        ],
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
        aired_regular_episodes=list(range(1, 11)),
        non_regular_episodes=[11],
    )
    assert r_a06["confirmed_episodes"] == 10
    assert r_a06["needs_recheck"] is False

    # A07: S02E01-E10、跨季包、或结构化季号 S02 与标题 S01 冲突、或无季号无上下文 -> 全部排除，无 S1 确认
    assert _extract_torrent_seasons("Show.S02E01-E10.Complete.1080p") == {2}
    assert _extract_torrent_seasons("Show S02 EP01 1080p") == {2}
    assert _extract_torrent_seasons("Show 第一、二季 全集") == {1, 2}
    r_a07 = analyze_pt_torrents_for_episodes(
        {
            "data": {
                "items": [
                    {"torrent": {"title": "Show.S02E01-E10.Complete.全10集"}},
                    {
                        "torrent": {"title": "Show.S01E01-E10.Complete"},
                        "episode_scope": {"season_number": 2, "scope_kind": "verified_season_pack", "episodes": list(range(1, 11))},
                    },
                    {
                        "torrent": {"title": "Show.S02E01-E10.Complete"},
                        "episode_scope": {"season_number": 1, "scope_kind": "verified_season_pack", "episodes": list(range(1, 11))},
                    },
                    {"torrent": {"title": "Show.E01-E10.Complete.1080p"}},
                ]
            }
        },
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
    )
    assert r_a07["confirmed_episodes"] is None
    assert r_a07["matched_torrents"] == 0
    assert r_a07["needs_recheck_reason"] == "season_mismatch"

    # A08: claimed_pack 的集号只有 1、5、10，或重复同一集 -> 不作完整包，不重复投票
    r_a08 = analyze_pt_torrents_for_episodes(
        {
            "data": {
                "items": [
                    {
                        "torrent": {"title": "Show.S01.Pack.1080p"},
                        "episode_scope": {"season_number": 1, "scope_kind": "claimed_pack", "episodes": [1, 5, 10, 10, 10]},
                    }
                ]
            }
        },
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
    )
    assert r_a08["confirmed_episodes"] is None
    assert r_a08["complete_votes"] == {}
    assert r_a08["observed_max_episode"] == 10
    assert r_a08["needs_recheck_reason"] == "incomplete_pack"

    # A09: 摘要确认 10，明细标题或结构化清单含同版 E11 -> 先合并证据，再排除 10，绝不提前返回
    r_a09 = analyze_pt_torrents_for_episodes(
        {
            "data": {
                "arbiter_summary": {
                    "complete_pack_consensus": {"has_consensus": True, "count": 10, "unit": "集"},
                    "max_observed_episode": 10,
                },
                "items": [
                    {"torrent": {"title": "Show.S01E11.1080p.WEB-DL"}},
                ],
            }
        },
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
    )
    assert r_a09["confirmed_episodes"] is None
    assert r_a09["tentative_episodes"] == 20
    assert r_a09["observed_max_episode"] == 11
    assert r_a09["needs_recheck_reason"] == "higher_regular_episode"

    # A10: 10 集包和 20 集包矛盾，10 集包多次转载 -> 暂挂冲突，不按转载次数决定
    r_a10 = analyze_pt_torrents_for_episodes(
        [
            "[SiteA] Show.S01E01-E10.Complete.全10集.1080p.WEB-DL",
            "[SiteB] Show.S01E01-E10.Complete.全10集.1080p.WEB-DL",
            "Show.S01.Complete.全10集.2160p.WEB-DL-GroupX",
            "Show.S01.Complete.全10集.1080p.HDTV-GroupY",
            "Show.S01E01-E20.Complete.全20集.1080p.WEB-DL-GroupZ",
        ],
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
    )
    assert r_a10["pt_status"] == "consensus_conflict"
    assert r_a10["confirmed_episodes"] is None
    assert r_a10["tentative_episodes"] is None
    assert r_a10["needs_recheck_reason"] == "consensus_conflict"


def test_a11_a13_a14_edition_out_of_range_and_malformed_inputs():
    # A11: 10×90 分钟 vs 20×45 分钟，或上下部分属不同季 -> edition_mismatch
    r_a11_rt = analyze_pt_torrents_for_episodes(
        ["Show.S01E01-E10.Complete.全10集.1080p"],
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
        source_runtimes={"tmdb": 45, "douban": 90},
    )
    assert r_a11_rt["pt_status"] == "edition_mismatch"
    assert r_a11_rt["confirmed_episodes"] is None
    assert r_a11_rt["needs_recheck_reason"] == "edition_mismatch"

    r_a11_split = analyze_pt_torrents_for_episodes(
        ["Show.S01E01-E10.Complete.全10集.1080p"],
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
        has_split_episode_group=True,
    )
    assert r_a11_split["pt_status"] == "edition_mismatch"
    assert r_a11_split["confirmed_episodes"] is None

    # A13: 已核实同版正片 E21（超出 10 和 20）-> out_of_range，两个候选都不确认
    r_a13 = analyze_pt_torrents_for_episodes(
        ["Show.S01E21.1080p.WEB-DL"],
        season_number=1,
        tmdb_episodes=20,
        douban_episodes=10,
    )
    assert r_a13["pt_status"] == "out_of_range"
    assert r_a13["confirmed_episodes"] is None
    assert r_a13["tentative_episodes"] is None
    assert r_a13["verified_episodes"] is None
    assert r_a13["needs_recheck_reason"] == "out_of_range"

    # A14: 非法季号、布尔集号、负数/零、超长列表、空响应、202、超时、未配置均不崩溃
    bad_payload = {
        "data": {
            "items": [
                {"torrent": {"title": "Show.S01"}, "episode_scope": {"season_number": "bad_str", "scope_kind": "verified_season_pack", "episodes": [1, 2]}},
                {"torrent": {"title": "Show.S01"}, "episode_scope": {"season_number": True, "scope_kind": "verified_season_pack", "episodes": [True, False, -5, 0, "x"]}},
                {"torrent": {"title": "Show.S01"}, "episode_scope": {"season_number": 1, "scope_kind": "verified_season_pack", "episodes": list(range(1, 2505))}},
                12345,
                None,
            ]
        }
    }
    r_bad_items = analyze_pt_torrents_for_episodes(bad_payload, season_number=1, tmdb_episodes=20, douban_episodes=10)
    assert r_bad_items["confirmed_episodes"] is None
    assert r_bad_items["observed_max_episode"] == 0

    r_bad_season = analyze_pt_torrents_for_episodes(["Show.S01E01"], season_number="invalid", tmdb_episodes=20, douban_episodes=10)  # type: ignore[arg-type]
    assert r_bad_season["pt_status"] == "invalid_input" and r_bad_season["confirmed_episodes"] is None

    for st in ("pending_202", "timeout", "not_configured"):
        r_st = analyze_pt_torrents_for_episodes({"_pt_status": st}, season_number=1, tmdb_episodes=20, douban_episodes=10)
        assert r_st["pt_status"] == st and r_st["needs_recheck"] is True


@pytest.mark.asyncio
async def test_a03_a11_a12_a14_a15_a16_db_fusion_broadcast_locks_and_audit(task_a_env: AsyncClient):
    client = task_a_env
    headers = await _admin_headers(client)
    factory = get_session_factory()
    today = today_cst()
    sources_cfg = build_default_sources_config()
    runtime_cfg = build_default_runtime_config()

    # 1. A03 + A11 融合与播映判定：华语剧 TMDB=20(含 1..20 分集，前 10 已播、11..20 未定日期) vs 豆瓣=10，PT 仅见 E10
    # 预期：暂用 10，但不宣告 finished（保持 airing），且第 11..20 集分集绝不截断丢失！
    async with factory() as db:
        eps_20 = [
            {
                "episode_number": i,
                "episode_title": f"第 {i} 集",
                "episode_air_date": (today - timedelta(days=20 - i)).isoformat() if i <= 10 else None,
                "is_regular": True,
                "episode_runtime": 45,
            }
            for i in range(1, 21)
        ]
        w_cn = await _seed_disputed_show(
            db,
            tmdb_id=810003,
            title="华语悬疑剧",
            origin_country=["CN"],
            tmdb_ep=20,
            douban_ep=10,
            tmdb_episodes_list=eps_20,
        )
        await fuse_work_from_snapshots(
            db,
            w_cn,
            runtime_cfg=runtime_cfg,
            pt_torrents_override={1: ["华语悬疑剧.S01E10.1080p.WEB-DL"]},
        )
        await db.commit()

        s_cn = await db.scalar(select(Season).where(Season.work_id == w_cn.id, Season.season_number == 1))
        ep_rows_cn = list((await db.scalars(select(Episode).where(Episode.work_id == w_cn.id, Episode.season_number == 1))).all())
        assert s_cn is not None
        assert s_cn.total_episodes == 10
        assert s_cn.adjudication_source == "auto_priority_recheck"
        assert s_cn.aired_regular_count == 10
        assert s_cn.season_broadcast_status == "airing", "暂用 10 且已播 10 不得单凭该等式宣告完结"
        assert len(ep_rows_cn) == 20, "不得截掉第 11-20 集原始分集"
        assert w_cn.needs_recheck is True

    # 2. A12 + A14 + A16 完整状态转移链：
    # (a) 仅观测到 E20 -> tentative 20 (observed_lower_bound)
    # (b) 取得可信整季 1-20 -> confirmed 20 (mediaflow_pt_verified)
    # (c) 遇暂时 PT timeout -> 保留旧确认 20 不清空，但登记取证复验缺口
    # (d) 双方都改为 20 且重复回放两次 -> 转 tmdb_douban_consensus，第二次完全幂等（指纹不变），看板只计入一组
    async with factory() as db:
        w_chain = await _seed_disputed_show(db, tmdb_id=810012, title="State Chain Show", tmdb_ep=20, douban_ep=10)
        await fuse_work_from_snapshots(
            db,
            w_chain,
            runtime_cfg=runtime_cfg,
            pt_torrents_override={1: ["State.Chain.Show.S01E20.1080p.WEB-DL"]},
        )
        s1 = await db.scalar(select(Season).where(Season.work_id == w_chain.id, Season.season_number == 1))
        assert s1 is not None
        assert s1.adjudication_source == "mediaflow_pt_tentative_lower_bound"
        assert s1.total_episodes == 20
        assert s1.pt_evidence["confirmed_episodes"] is None
        assert s1.pt_evidence["tentative_episodes"] == 20

        # (b) 可信整季 1-20 到达 -> 确认 20
        await fuse_work_from_snapshots(
            db,
            w_chain,
            runtime_cfg=runtime_cfg,
            pt_torrents_override={1: ["State.Chain.Show.S01E01-E20.Complete.全20集.1080p.WEB-DL"]},
        )
        assert s1.adjudication_source == "mediaflow_pt_verified"
        assert s1.total_episodes == 20
        assert s1.pt_evidence["confirmed_episodes"] == 20
        assert s1.pt_evidence["tentative_episodes"] is None
        assert w_chain.needs_recheck is False

        # (c) 暂时 timeout -> 保留已确认 20 与 mediaflow_pt_verified，同时标记 needs_recheck=True 供取证重试
        await fuse_work_from_snapshots(
            db,
            w_chain,
            runtime_cfg=runtime_cfg,
            pt_torrents_override={1: {"_pt_status": "timeout"}},
        )
        assert s1.adjudication_source == "mediaflow_pt_verified"
        assert s1.total_episodes == 20
        assert s1.pt_evidence["confirmed_episodes"] == 20
        assert s1.pt_evidence["needs_recheck"] is True
        assert w_chain.needs_recheck is True

        # (d) 豆瓣也更新为 20 -> 转双源一致；重复第二次 -> 幂等无业务指纹抖动
        await upsert_source_snapshot(
            db, w_chain.id, "douban", {"title": "State Chain Show", "total_episodes": 20}, {}, season_number=1, external_id="db_810012"
        )
        await fuse_work_from_snapshots(db, w_chain, runtime_cfg=runtime_cfg, allow_network_pt=False)
        await db.flush()
        assert s1.adjudication_source == "tmdb_douban_consensus"
        assert w_chain.needs_recheck is False
        fp1 = await compute_work_business_fingerprint(db, w_chain, include_assets=False)

        await fuse_work_from_snapshots(db, w_chain, runtime_cfg=runtime_cfg, allow_network_pt=False)
        await db.flush()
        fp2 = await compute_work_business_fingerprint(db, w_chain, include_assets=False)
        assert fp1 == fp2, "相同双源一致结果二次回放必须严格幂等"
        await db.commit()

    # 3. A15: 锁定 10、存在豆瓣演员/子资源缺项 -> 锁定期间不改写且仅关闭集数分歧，保留豆瓣子资源缺口；解锁重跑后重新评估集数分歧
    async with factory() as db:
        w_lock = await _seed_disputed_show(db, tmdb_id=810015, title="Lock Priority Show", tmdb_ep=20, douban_ep=10)
        await fuse_work_from_snapshots(
            db,
            w_lock,
            runtime_cfg=runtime_cfg,
            pt_torrents_override={1: ["Lock.Priority.Show.S01E01-E10.1080p"]},
        )
        await reconcile_work_gaps_after_enrich(
            db,
            w_lock,
            sources_cfg=sources_cfg,
            is_anime=False,
            prior_needs_recheck=False,
            verified_sources={"tmdb", "douban", "neodb"},
            errors={},
            error_retry_after={},
            failed_seasons={},
            fetched_seasons_ok={"tmdb": {1}},
            unmatched_candidates={},
            douban_subresource_gaps=["celebrities"],
            neodb_accepted_pending=False,
            dispute_seasons={1},
            resolved_dispute_seasons=set(),
        )
        w_lock.needs_recheck = True
        await db.commit()
        lock_work_id = int(w_lock.id)

    # 通过管理端接口锁定第 1 季 total_episodes = 10
    patch_lock = await client.patch(
        f"/api/admin/works/{lock_work_id}/seasons/1",
        headers=headers,
        json={"updates": {"total_episodes": 10}, "lock_updated_fields": True, "unlock_fields": []},
    )
    assert patch_lock.status_code == 200
    assert patch_lock.json()["field_locks"]["total_episodes"] is True

    # 锁定期间重跑融合：不得改写 10，集数分歧缺口已关闭为 manual_locked，但豆瓣 subresources 缺口仍在
    async with factory() as db:
        w_l = await db.get(Work, lock_work_id)
        assert w_l is not None
        await fuse_work_from_snapshots(
            db,
            w_l,
            runtime_cfg=runtime_cfg,
            pt_torrents_override={1: ["Lock.Priority.Show.S01E01-E20.Complete.全20集.1080p"]},
        )
        s_l = await db.scalar(select(Season).where(Season.work_id == lock_work_id, Season.season_number == 1))
        assert s_l is not None and s_l.total_episodes == 10
        ep_gap = await db.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == lock_work_id,
                WorkRecheckGap.resource_kind == "episode_dispute",
                WorkRecheckGap.season_number == 1,
            )
        )
        sub_gap = await db.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == lock_work_id,
                WorkRecheckGap.source == "douban",
                WorkRecheckGap.resource_kind == "subresources",
            )
        )
        assert ep_gap is not None and ep_gap.status == GAP_STATUS_RESOLVED and ep_gap.reason == "manual_locked"
        assert sub_gap is not None and sub_gap.status == GAP_STATUS_OPEN
        await db.commit()

    # 只读存量 PT 抽查接口核验：锁定季应归入 locked_skip
    audit_res = await client.get("/api/admin/dashboard/pt-audit", headers=headers)
    assert audit_res.status_code == 200
    audit_json = audit_res.json()
    assert audit_json["counts"]["locked_skip"] >= 1

    # 解锁第 1 季 total_episodes -> 立即重新评估为暂用 20 并重开 episode_dispute，同时豆瓣演员缺项仍在
    patch_unlock = await client.patch(
        f"/api/admin/works/{lock_work_id}/seasons/1",
        headers=headers,
        json={"updates": {}, "lock_updated_fields": False, "unlock_fields": ["total_episodes"]},
    )
    assert patch_unlock.status_code == 200
    assert patch_unlock.json()["season"]["total_episodes"] == 20

    async with factory() as db:
        ep_gap_after = await db.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == lock_work_id,
                WorkRecheckGap.resource_kind == "episode_dispute",
                WorkRecheckGap.season_number == 1,
            )
        )
        sub_gap_after = await db.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == lock_work_id,
                WorkRecheckGap.source == "douban",
                WorkRecheckGap.resource_kind == "subresources",
            )
        )
        assert ep_gap_after is not None and ep_gap_after.status == GAP_STATUS_OPEN
        assert sub_gap_after is not None and sub_gap_after.status == GAP_STATUS_OPEN

        # 验证 shadow 模式不覆盖旧裁决但记录 _shadow_v2，且 audit_existing_pt_seasons 识别裸区间旧确认为 suspect
        shadow_cfg = build_default_runtime_config()
        shadow_cfg["scheduler"]["pt_adjudication_mode"] = "shadow"
        w_sh = await _seed_disputed_show(db, tmdb_id=810099, title="Shadow Test Show", tmdb_ep=20, douban_ep=10)
        await fuse_work_from_snapshots(
            db,
            w_sh,
            runtime_cfg=shadow_cfg,
            pt_torrents_override={1: ["Shadow.Test.Show.S01E01-E10.1080p.WEB-DL"]},
        )
        await db.commit()
        s_sh = await db.scalar(select(Season).where(Season.work_id == w_sh.id, Season.season_number == 1))
        assert s_sh is not None
        assert s_sh.total_episodes == 10 and s_sh.adjudication_source == "mediaflow_pt_verified"
        assert s_sh.pt_evidence["_shadow_v2"]["legacy_confirmed"] == 10
        assert s_sh.pt_evidence["_shadow_v2"]["v2_confirmed"] is None
        assert s_sh.pt_evidence["_shadow_v2"]["v2_reason"] == "range_only"

        audit_after = await audit_existing_pt_seasons(db)
        suspect_items = [x for x in audit_after["items"] if x["tmdb_id"] == 810099]
        assert len(suspect_items) == 1 and suspect_items[0]["category"] == "suspect"

    # A16 看板互斥核对：同一季绝不能同时计入双源一致、PT 已确认或待确认
    dash = (await client.get("/api/admin/dashboard", headers=headers)).json()["adjudication_healing"]
    total_classified = (
        dash["dual_consensus_seasons"]
        + dash["pt_verified_seasons"]
        + dash["single_authority_seasons"]
        + dash["pending_recheck_seasons"]
        + dash["manual_locked_seasons"]
        + dash["unknown_adjudication_seasons"]
    )
    assert total_classified == 4  # 810003(pending), 810012(dual), 810015(pending), 810099(pt_verified)

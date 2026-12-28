from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import time
from typing import Any

from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import event, select

from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry, upsert_service_heartbeat
from app.core.config import get_settings
from app.core.limiter import (
    CircuitOpenError,
    SourceRateAndCircuitManager,
    rate_circuit_manager,
)
from app.core.log_archiver import (
    WeeklyRoleFileHandler,
    current_cst_week_key,
    get_shard_archiver,
    replay_log_directory_audit,
)
from app.core.progress import patrol_trend, read_bounded_patrol_records_with_meta
from app.core.queue import task_queue
from app.core.text_utils import TZ_CST, today_cst
from app.db.init_db import ALLOWED_SOURCES, build_default_sources_config, init_database
from app.db.models import (
    DailyHealingStats,
    DailyWorkRecovery,
    EmbyGateDecisionReceipt,
    Episode,
    ExternalLink,
    IngestJob,
    IngestJobItem,
    Season,
    SourceSnapshot,
    Work,
    WorkRecheckGap,
    utcnow,
)
from app.db.session import close_engine, get_engine, get_session_factory
from app.main import app
from app.services.emby_sync import (
    compute_emby_effective_release_allowance,
    evaluate_emby_expansion_gate,
    is_emby_gate_decision_valid_for_auto_release,
)
from app.services.fusion import fuse_work_from_snapshots, upsert_source_snapshot
from app.services.gaps import (
    GAP_STATUS_OPEN,
    ensure_daily_opening_baseline,
    plan_work_gap_schedule,
    reconcile_daily_work_conservation,
    record_work_state_event,
    upsert_work_gap,
)
from app.services.ingest import _is_douban_subject_valid_unexpired
from app.services.ingest_jobs import create_ingest_job_in_tx, process_ingest_target
from app.sources.bangumi import BangumiClient, clear_bangumi_episode_page_cache
from app.sources.base import HttpJsonResult, SourceFetchError
from app.sources.douban import (
    DoubanClient,
    invalidate_douban_double_404_backoff,
    reset_douban_reduction_stats,
)
from app.sources.neodb import NeoDBClient, clear_neodb_route_cache
from app.sources.tmdb import TMDBClient


class _FakeRedis:
    """进程内共享模拟 Redis，支持 eval Lua MAX 写入与 get/set/delete"""

    def __init__(self) -> None:
        self.store: dict[str, tuple[str, float | None]] = {}
        self.write_count: int = 0

    def _alive(self, key: str) -> str | None:
        item = self.store.get(key)
        if not item:
            return None
        val, exp = item
        if exp is not None and exp <= time.time():
            self.store.pop(key, None)
            return None
        return val

    async def get(self, key: str) -> str | None:
        return self._alive(key)

    async def set(self, key: str, value: str, ex: int | None = None, nx: bool = False) -> bool:
        if nx and self._alive(key) is not None:
            return False
        exp = (time.time() + ex) if ex is not None else None
        self.store[key] = (str(value), exp)
        self.write_count += 1
        return True

    async def delete(self, key: str) -> int:
        return 1 if self.store.pop(key, None) is not None else 0

    async def eval(
        self,
        _script: str,
        _numkeys: int,
        key: str,
        new_u_str: str,
        new_g_str: str,
        payload: str,
        ttl_sec: str,
    ) -> int:
        cur = self._alive(key)
        new_u = float(new_u_str)
        new_g = int(new_g_str)
        if cur is not None:
            parts = cur.split("|", 2)
            old_u = float(parts[0])
            old_g = int(parts[2]) if len(parts) >= 3 else 0
            if new_g < old_g or (new_g == old_g and new_u <= old_u):
                return 0
        self.store[key] = (str(payload), time.time() + int(ttl_sec))
        self.write_count += 1
        return 1


@pytest.fixture()
async def v1215_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "test_v1215.db"
    posters_dir = tmp_path / "posters"
    backups_dir = tmp_path / "backups"
    logs_dir = tmp_path / "logs"
    posters_dir.mkdir(parents=True, exist_ok=True)
    backups_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_POSTERS_DIR", str(posters_dir))
    monkeypatch.setenv("MEDIADB_BACKUP_DIR", str(backups_dir))
    monkeypatch.setenv("MEDIADB_LOG_DIR", str(logs_dir))
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    monkeypatch.setenv("MEDIADB_SEED_DEMO_DATA", "false")
    monkeypatch.setenv("MEDIADB_ADMIN_USERNAME", "admin")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "V1215AdminPass#2026")
    monkeypatch.setenv("MEDIADB_JWT_SECRET", "v1215-jwt-secret-key-for-regression-suite-2026")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "v1215-test-secret-key-for-regression-suite")
    monkeypatch.setenv("MEDIADB_API_KEY", "mdb_v1215_test_key")
    monkeypatch.setenv("MEDIADB_ENABLE_SCHEDULER", "false")
    monkeypatch.setenv("MEDIADB_ENABLE_WORKERS", "false")
    monkeypatch.setenv("MEDIADB_APP_ROLE", "all")

    get_settings.cache_clear()
    await task_queue.stop()
    task_queue.clear()
    await close_engine()
    await cache.clear()
    clear_neodb_route_cache()
    clear_bangumi_episode_page_cache()
    reset_douban_reduction_stats()
    invalidate_douban_double_404_backoff()
    for s in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(s)

    await init_database()
    try:
        yield {"tmp_path": tmp_path, "logs_dir": logs_dir}
    finally:
        await task_queue.stop()
        task_queue.clear()
        await cache.clear()
        await close_engine()
        get_settings.cache_clear()


# ==================== P0-A：跨进程冷却同步、退化保护与发送记账 ====================


@pytest.mark.asyncio
async def test_p0a_cross_process_403_cooldown_monotonic_sync_degraded_and_flush(monkeypatch: pytest.MonkeyPatch):
    fake_redis = _FakeRedis()
    monkeypatch.setattr(cache, "_get_redis_client", lambda: fake_redis)
    monkeypatch.setenv("MEDIADB_REDIS_URL", "redis://127.0.0.1:6379/0")
    get_settings.cache_clear()

    try:
        mgr_a = SourceRateAndCircuitManager()
        mgr_b = SourceRateAndCircuitManager()
        mgr_a.update_policy("douban", rate_per_sec=0.2, cooldown_seconds=900)
        mgr_b.update_policy("douban", rate_per_sec=0.2, cooldown_seconds=900)

        # 1. 无 Retry-After 头的普通 403 必须写入有效绝对截止时间到共享存储，且 flush_pending_shared_writes 可靠落盘
        mgr_a.record_failure(
            "douban",
            "HTTP 403 Forbidden",
            status_code=403,
            immediate_trip=True,
            operation="douban_subject",
        )
        drained = await mgr_a.flush_pending_shared_writes(timeout=3.0)
        assert drained is True
        assert fake_redis.write_count >= 1
        cd_val = await fake_redis.get("mediadb:cooldown:src:douban")
        assert cd_val is not None
        published_until = float(cd_val.split("|", 1)[0])
        assert published_until >= time.time() + 850.0

        # 2. 新进程 mgr_b 强制同步后立即阻断，且仅继承剩余时长（不重置完整周期）
        await mgr_b.sync_shared_cooldown("douban", force=True)
        with pytest.raises(CircuitOpenError) as exc_info:
            await mgr_b.acquire_lease("douban", operation="douban_subject")
        assert 840 <= exc_info.value.retry_after <= 905
        assert mgr_b._circuits["douban"].sent_count == 0

        # 3. 过期/较短截止写入不得缩短已生效的保护截止时间
        await mgr_a._publish_shared_cooldown("douban", source_until=time.time() + 120.0, reason="shorter_stale")
        cd_after_raw = await fake_redis.get("mediadb:cooldown:src:douban") or "0"
        cd_after_shorter = float(cd_after_raw.split("|", 1)[0])
        assert cd_after_shorter >= published_until - 0.1

        # 4. 协调退化时：高敏源 douban 必须自动暂停新增请求，但 tmdb 不受阻塞
        mgr_c = SourceRateAndCircuitManager()
        mgr_c._coordination_degraded = True
        with pytest.raises(CircuitOpenError):
            await mgr_c.acquire_lease("douban", operation="douban_subject")
        tmdb_lease = await mgr_c.acquire_lease("tmdb", operation="tmdb_tv_detail", defer_send_accounting=True)
        mgr_c.cancel_lease_before_send(tmdb_lease, reason="test_cleanup")
    finally:
        monkeypatch.setenv("MEDIADB_REDIS_URL", "")
        get_settings.cache_clear()


@pytest.mark.asyncio
async def test_p0a_transport_send_accounting_cancel_and_business_valid():
    mgr = SourceRateAndCircuitManager()
    mgr.update_policy("bangumi", rate_per_sec=10.0, cooldown_seconds=60)

    # 1. defer_send_accounting=True + 发送前取消：不得累加 sent_count，必须计入 cancelled_before_send
    lease_cancel = await mgr.acquire_lease("bangumi", operation="bgm_characters", defer_send_accounting=True)
    assert mgr._circuits["bangumi"].sent_count == 0
    mgr.cancel_lease_before_send(lease_cancel, reason="task_budget_exceeded")
    snap = mgr.snapshot_status()["bangumi"]
    assert snap["sent_count"] == 0
    assert snap["cancelled_before_send_count"] == 1
    assert snap["operation_stats"]["bgm_characters"]["sent"] == 0
    assert snap["operation_stats"]["bgm_characters"]["cancelled_before_send"] == 1

    # 2. HTTP 202 / 重定向跳（business_valid=False）不得拉高 valid_ok
    lease_202 = await mgr.acquire_lease("bangumi", operation="bgm_subject", defer_send_accounting=True)
    mgr.commit_lease_send(lease_202)
    mgr.record_success("bangumi", latency_ms=42.0, operation="bgm_subject", business_valid=False)
    snap2 = mgr.snapshot_status()["bangumi"]
    assert snap2["sent_count"] == 1
    assert snap2["operation_stats"]["bgm_subject"]["ok"] == 1
    assert snap2["operation_stats"]["bgm_subject"]["valid_ok"] == 0

    # 3. 传输层 200 后业务身份校验拒绝：必须从 valid_ok 回扣并记 semantic_fail
    lease_bad = await mgr.acquire_lease("bangumi", operation="bgm_subject", defer_send_accounting=True)
    mgr.commit_lease_send(lease_bad)
    mgr.record_success("bangumi", latency_ms=30.0, operation="bgm_subject", business_valid=True)
    assert mgr.snapshot_status()["bangumi"]["operation_stats"]["bgm_subject"]["valid_ok"] == 1
    mgr.record_business_rejection("bangumi", operation="bgm_subject", reason="identity_mismatch")
    op_after = mgr.snapshot_status()["bangumi"]["operation_stats"]["bgm_subject"]
    assert op_after["valid_ok"] == 0
    assert op_after["semantic_fail"] == 1


# ==================== P0-B：TMDB / Bangumi / NeoDB 单季与语义完整性 ====================


@pytest.mark.asyncio
async def test_p0b_tmdb_concurrent_seasons_id_preservation_and_validation(monkeypatch: pytest.MonkeyPatch):
    src_cfg = build_default_sources_config()
    src_cfg["sources"]["tmdb"]["api_key"] = "test_key"
    client = TMDBClient(src_cfg)

    # 1. normalize_tv 必须保留季 id/season_id，normalize_season_episodes 保留 episode_id
    norm_tv = client.normalize_tv(
        {
            "id": 9001,
            "name": "并发剧集",
            "seasons": [
                {"id": 1001, "season_number": 1, "name": "第1季", "episode_count": 10, "air_date": "2024-01-01"},
                {"id": 1002, "season_number": 2, "name": "第2季", "episode_count": 10, "air_date": "2025-01-01"},
            ],
        }
    )
    assert [s["season_id"] for s in norm_tv["seasons"]] == [1001, 1002]
    assert [s["id"] for s in norm_tv["seasons"]] == [1001, 1002]

    # 2. 三个季并发抓取且英文全部超时时，每季各自返回 fallback_failed（彻底消除空 dict `or {}` 覆盖丢失）
    async def _fake_request_json(method, url, *, params=None, **_kw):
        lang = (params or {}).get("language")
        sn = int(url.rstrip("/").split("/")[-1])
        if lang == "en-US":
            await asyncio.sleep(0.01 * (4 - sn))
            raise SourceFetchError("tmdb", "timeout", error_kind="timeout", retryable=True)
        return HttpJsonResult(
            status_code=200,
            data={
                "id": 1000 + sn,
                "season_number": sn,
                "name": f"第{sn}季",
                "episodes": [{"id": sn * 100 + 1, "episode_number": 1, "name": f"S{sn}E1", "air_date": "2025-01-01"}],
            },
            headers={},
            final_url=url,
        )

    monkeypatch.setattr(client, "request_json_with_meta", _fake_request_json)
    results = await asyncio.gather(
        client.fetch_tv_season_with_meta(9001, 1, expected_season_id=1001),
        client.fetch_tv_season_with_meta(9001, 2, expected_season_id=1002),
        client.fetch_tv_season_with_meta(9001, 3, expected_season_id=1003),
    )
    for idx, (zh_raw, en_raw, meta) in enumerate(results, start=1):
        assert zh_raw is not None
        assert en_raw is None
        assert meta["status"] == "fallback_failed", f"S{idx} 并发状态丢失: {meta}"
        norm_s = client.normalize_season_episodes(idx, zh_raw, en_raw)
        assert norm_s["season_id"] == 1000 + idx
        assert norm_s["episodes"][0]["episode_id"] == idx * 100 + 1
        ok_c, reason_c = TMDBClient.validate_season_episodes_completeness(
            idx,
            norm_s,
            zh_raw,
            en_raw,
            expected_episode_count=1,
            expected_season_id=1000 + idx,
            en_fetch_status=meta["status"],
        )
        assert ok_c is False
        assert reason_c == "tmdb_en_missing"

    # 3. 季 ID 错配、未知状态、未播空季区分校验
    zh_good = {
        "id": 1001,
        "season_number": 1,
        "episodes": [{"id": 101, "episode_number": 1, "name": "E1", "air_date": "2025-01-01"}],
    }
    norm_good = client.normalize_season_episodes(1, zh_good, None)
    ok_id, r_id = TMDBClient.validate_season_episodes_completeness(
        1, norm_good, zh_good, None, expected_episode_count=1, expected_season_id=9999, en_fetch_status="fetched"
    )
    assert (ok_id, r_id) == (False, "tmdb_season_id_mismatch")

    ok_unk, r_unk = TMDBClient.validate_season_episodes_completeness(
        1, norm_good, zh_good, None, expected_episode_count=1, expected_season_id=1001, en_fetch_status="unknown"
    )
    assert (ok_unk, r_unk) == (False, "tmdb_status_unverified")

    ok_unb, r_unb = TMDBClient.validate_season_episodes_completeness(
        4,
        {"season_number": 4, "episodes": []},
        {"id": 1004, "season_number": 4, "air_date": "2028-05-01", "episodes": []},
        None,
        expected_episode_count=0,
        expected_season_id=1004,
        en_fetch_status="fetched",
        season_air_date="2028-05-01",
        today_iso="2026-12-28",
    )
    assert (ok_unb, r_unb) == (False, "tmdb_unbroadcast_empty_season")


@pytest.mark.asyncio
async def test_p0b_bangumi_2501_resume_and_neodb_category_id_validation(monkeypatch: pytest.MonkeyPatch):
    # 1. Bangumi 2501 集：首轮 25 页取 2500 集并缓存 next_offset=2500，二轮续抓第 26 页补满 2501 集无重复
    clear_bangumi_episode_page_cache()
    src_cfg = build_default_sources_config()
    bgm = BangumiClient(src_cfg)
    pages_requested: list[int] = []

    async def _fake_bgm_req(method, url, *, params=None, **_kw):
        offset = int((params or {}).get("offset", 0))
        limit = int((params or {}).get("limit", 100))
        pages_requested.append(offset)
        end = min(2501, offset + limit)
        data = [{"id": 10000 + i, "sort": i + 1, "ep": i + 1, "type": 0, "name": f"Ep {i + 1}"} for i in range(offset, end)]
        return HttpJsonResult(status_code=200, data={"total": 2501, "data": data}, headers={}, final_url=url)

    monkeypatch.setattr(bgm, "request_json_with_meta", _fake_bgm_req)
    eps1 = await bgm.fetch_episodes("88801", limit=100, subject_version_sig="v1")
    meta1 = bgm.last_episodes_pagination_meta
    assert meta1["complete"] is False
    assert meta1["truncated_pending"] is True
    assert meta1["next_offset"] == 2500
    assert len(eps1) == 2500
    assert len(pages_requested) == 25

    eps2 = await bgm.fetch_episodes("88801", limit=100, subject_version_sig="v1")
    meta2 = bgm.last_episodes_pagination_meta
    assert meta2["complete"] is True
    assert meta2.get("truncated_pending", False) is False
    assert len(eps2) == 2501
    assert len({ep["id"] for ep in eps2}) == 2501
    assert pages_requested[-1] == 2500
    assert len(pages_requested) == 26  # 第二轮仅续抓第 26 页

    # 2. NeoDB 电影请求收到明确 TV 类别或 id 不匹配必须拒绝且不写成功缓存
    clear_neodb_route_cache()
    neo = NeoDBClient(src_cfg)

    async def _fake_neo_wrong_cat(method, url, **_kw):
        return HttpJsonResult(
            status_code=200,
            data={"uuid": "abc123", "category": "tv", "title": "错类剧集"},
            headers={},
            final_url=url,
        )

    monkeypatch.setattr(neo, "request_json_with_meta", _fake_neo_wrong_cat)
    with pytest.raises(SourceFetchError) as exc_nc:
        await neo.fetch_by_uuid("abc123", media_type="movie")
    assert exc_nc.value.error_kind == "media_type_mismatch"

    async def _fake_neo_wrong_id(method, url, **_kw):
        return HttpJsonResult(
            status_code=200,
            data={"id": "https://neodb.social/movie/other999", "category": "movie", "title": "串号电影"},
            headers={},
            final_url=url,
        )

    monkeypatch.setattr(neo, "request_json_with_meta", _fake_neo_wrong_id)
    with pytest.raises(SourceFetchError) as exc_ni:
        await neo.fetch_by_uuid("abc123", media_type="movie")
    assert exc_ni.value.error_kind == "uuid_mismatch"


# ==================== P0-C：豆瓣身份/类型、双404退避、计费、防续期与严格结案 ====================


@pytest.mark.asyncio
async def test_p0c_douban_type_canonical_double404_web_suppress_and_billing(monkeypatch: pytest.MonkeyPatch):
    invalidate_douban_double_404_backoff()
    reset_douban_reduction_stats()
    client = DoubanClient(build_default_sources_config())

    # 1. Frodo TV 请求返回明确电影类型（type="movie", is_tv=False, episodes_count=1）必须拒绝
    async def _fake_frodo_wrong_type(method, url, **_kw):
        if "/rexxar/" in url:
            return HttpJsonResult(
                status_code=200,
                data={"id": "300001", "type": "movie", "is_tv": False, "episodes_count": 1, "title": "其实是电影"},
                headers={},
                final_url=url,
            )
        raise SourceFetchError("douban", "HTTP 404", status_code=404, error_kind="not_found")

    monkeypatch.setattr(client, "request_json_with_meta", _fake_frodo_wrong_type)
    async def _fake_web_404(url, **_kw):
        raise SourceFetchError("douban", "HTTP 404", status_code=404, error_kind="not_found")
    monkeypatch.setattr(client, "request_text", _fake_web_404)

    with pytest.raises(SourceFetchError) as exc_db_type:
        await client.fetch_subject("300001", media_type="tv", force_refresh=True)
    assert exc_db_type.value.error_kind == "media_type_mismatch"

    # 2. 网页回退：canonical 指向另一条 ID，目标 ID 仅出现在推荐区，必须拒绝
    async def _fake_frodo_404(method, url, **_kw):
        raise SourceFetchError("douban", "HTTP 404", status_code=404, error_kind="not_found")

    async def _fake_web_rec_only(url, **_kw):
        html = (
            '<html><head>'
            '<link rel="canonical" href="https://movie.douban.com/subject/999888/" />'
            '<meta property="og:url" content="https://movie.douban.com/subject/999888/" />'
            '<title>别的片子 (豆瓣)</title>'
            '</head><body><div class="recommendations"><a href="https://movie.douban.com/subject/300002/">推荐</a></div></body></html>'
        )
        return (200, html, "https://movie.douban.com/subject/999888/")

    monkeypatch.setattr(client, "request_json_with_meta", _fake_frodo_404)
    monkeypatch.setattr(client, "request_text", _fake_web_rec_only)
    with pytest.raises(SourceFetchError) as exc_web_bad:
        await client.fetch_subject("300002", media_type="movie", force_refresh=True)
    assert exc_web_bad.value.error_kind in ("id_mismatch", "web_identity_mismatch")

    # 3. 重复双 404 进入可失效退避（非 force_refresh 跳过上游），force_refresh 可突破退避
    frodo_calls = 0
    web_calls = 0

    async def _fake_frodo_404_cnt(method, url, **_kw):
        nonlocal frodo_calls
        frodo_calls += 1
        raise SourceFetchError("douban", "HTTP 404", status_code=404, error_kind="not_found")

    async def _fake_web_404_cnt(url, **_kw):
        nonlocal web_calls
        web_calls += 1
        raise SourceFetchError("douban", "HTTP 404", status_code=404, error_kind="not_found")

    monkeypatch.setattr(client, "request_json_with_meta", _fake_frodo_404_cnt)
    monkeypatch.setattr(client, "request_text", _fake_web_404_cnt)

    with pytest.raises(SourceFetchError):
        await client.fetch_subject("300003", media_type="tv", force_refresh=False)
    calls_after_first = (frodo_calls, web_calls)
    assert calls_after_first[0] >= 2  # tv + movie 首次双类型纠错
    # 第二次非强刷命中双 404 退避，零新增请求
    with pytest.raises(SourceFetchError) as exc_backoff:
        await client.fetch_subject("300003", media_type="tv", force_refresh=False)
    assert exc_backoff.value.error_kind == "double_404_backoff"
    assert (frodo_calls, web_calls) == calls_after_first
    # force_refresh=True 突破退避重新核验
    with pytest.raises(SourceFetchError):
        await client.fetch_subject("300003", media_type="tv", force_refresh=True)
    assert frodo_calls > calls_after_first[0]

    # 4. 连续 5 次 Web 404 后自动抑制后续无效网页回退
    invalidate_douban_double_404_backoff()
    web_before = web_calls
    for idx in range(6):
        with pytest.raises(SourceFetchError):
            await client.fetch_subject(f"30010{idx}", media_type="movie", force_refresh=False)
    # 最多尝试 5 次 Web 404，第 6 次自动抑制网页回退
    assert (web_calls - web_before) <= 5

    # 5. 子资源计费按 request_sent 精确对齐：已发 400 锁定不退，未发 task_budget_exceeded 精确退还
    rate_circuit_manager.reset_circuit("douban")
    reset_douban_reduction_stats()

    async def _fake_sub_sent_400(method, url, **_kw):
        raise SourceFetchError("douban", "HTTP 400", status_code=400, error_kind="upstream_4xx", request_sent=True)

    monkeypatch.setattr(client, "request_json_with_meta", _fake_sub_sent_400)
    await client.fetch_subresources_only(
        "300201", {"id": "300201", "title": "测试"}, media_type="tv", only_targets=["celebrities"]
    )
    assert len(rate_circuit_manager._circuits["douban"].optional_budget_events) == 1

    async def _fake_sub_unsent_budget(method, url, **_kw):
        raise SourceFetchError(
            "douban", "task_budget_exceeded", error_kind="task_budget_exceeded", request_sent=False
        )

    monkeypatch.setattr(client, "request_json_with_meta", _fake_sub_unsent_budget)
    await client.fetch_subresources_only(
        "300202", {"id": "300202", "title": "测试"}, media_type="tv", only_targets=["celebrities"]
    )
    # 未发送异常必须退还本次预留，计数保持 1（零净增）
    assert len(rate_circuit_manager._circuits["douban"].optional_budget_events) == 1


@pytest.mark.asyncio
async def test_p0c_anti_renewal_legacy_settlement_and_airing_pt(v1215_env, monkeypatch: pytest.MonkeyPatch):
    now = utcnow()
    # 1. _subject_last_success_at 防无限续期：23h 回写纯复用缓存不续期，超过 24h 准确过期
    t_initial = now - timedelta(hours=25)
    raw_reused = {
        "id": "400001",
        "title": "老剧",
        "_subject_last_success_at": t_initial.isoformat(),
        "_subject_reused_only": True,
    }
    assert (
        _is_douban_subject_valid_unexpired(
            existing_raw=raw_reused,
            existing_fetched_at=now - timedelta(hours=1),  # 哪怕 fetched_at 很新也不得续期
            existing_ext_id="400001",
            target_douban_id="400001",
            sched_cfg={"douban_subject_reuse_hours": 24},
            now_utc=now,
        )
        is False
    )

    async with get_session_factory()() as db:
        w = Work(
            media_type="tv",
            tmdb_id=91501,
            title="防续期测试剧",
            category_group="tv",
            sub_category="国产剧",
            sync_status="partial",
            needs_recheck=True,
        )
        db.add(w)
        await db.flush()

        await upsert_source_snapshot(
            db,
            w.id,
            "douban",
            {"title": "老剧"},
            {"id": "400001", "title": "老剧", "_subject_last_success_at": t_initial.isoformat()},
            season_number=-1,
            external_id="400001",
        )
        snap1 = await db.scalar(
            select(SourceSnapshot).where(
                SourceSnapshot.work_id == w.id,
                SourceSnapshot.source == "douban",
                SourceSnapshot.season_number == -1,
            )
        )
        assert snap1 is not None
        snap1.fetched_at = t_initial
        await db.flush()

        await upsert_source_snapshot(
            db,
            w.id,
            "douban",
            {"title": "老剧"},
            {"id": "400001", "title": "老剧", "_subject_reused_only": True},
            season_number=-1,
            external_id="400001",
            refresh_fetched_at=False,
        )
        snap2 = await db.scalar(
            select(SourceSnapshot).where(
                SourceSnapshot.work_id == w.id,
                SourceSnapshot.source == "douban",
                SourceSnapshot.season_number == -1,
            )
        )
        assert snap2 is not None
        # 不得刷新 fetched_at 且保留原 _subject_last_success_at
        assert snap2.fetched_at.replace(tzinfo=timezone.utc) == t_initial.replace(tzinfo=timezone.utc)
        assert snap2.raw_payload.get("_subject_last_success_at") == t_initial.isoformat()

        # 2. 旧载荷缺少 verified_targets：本任务正常结算，执行期间后到的同目标任务保持 pending（allow_shared=False）
        j1 = await create_ingest_job_in_tx(
            db, job_name="legacy1", source_format="manual", items=[("tv", 91502)]
        )
        await db.commit()

        from app.services import ingest as ingest_mod

        j2_holder: dict[str, int] = {}

        async def _fake_enrich_legacy(media_type, tmdb_id, **_kw):
            # 在 j1 已领取、尚未结算期间插入后到任务 j2，验证缺 verified_targets 时绝不共享结算给后到任务
            async with get_session_factory()() as db_late:
                j2_res = await create_ingest_job_in_tx(
                    db_late, job_name="legacy2", source_format="manual", items=[("tv", 91502)]
                )
                w_new = Work(
                    media_type=media_type,
                    tmdb_id=tmdb_id,
                    title="旧载荷剧",
                    category_group="tv",
                    sub_category="国产剧",
                    sync_status="ready",
                    needs_recheck=False,
                )
                db_late.add(w_new)
                await db_late.commit()
                j2_holder["job_id"] = int(j2_res["job_id"])
                wid_out = w_new.id
            # 模拟旧载荷：无 verified_targets，仅含 enrichment_complete=True
            return {
                "work_id": wid_out,
                "enrichment_complete": True,
                "errors": {},
                "failed_seasons": {},
                "deferred_cooling": False,
            }

        monkeypatch.setattr(ingest_mod, "enrich_work_full", _fake_enrich_legacy)
        await process_ingest_target("tv", 91502, lease_owner="test-w")

        db.expire_all()
        items_j1 = list((await db.scalars(select(IngestJobItem).where(IngestJobItem.job_id == j1["job_id"]))).all())
        items_j2 = list((await db.scalars(select(IngestJobItem).where(IngestJobItem.job_id == j2_holder["job_id"]))).all())
        assert items_j1[0].status == "succeeded"
        assert items_j2[0].status == "pending"  # 禁止缺 verified_targets 时跨任务误结算

        # 3. 在播首季 TMDB 20 集 / 豆瓣 10 集 / PT 仅见 10 集：保留 11-20 集不截断，继续复核
        w_air = Work(
            media_type="tv",
            tmdb_id=91503,
            title="在播二十集剧",
            category_group="tv",
            sub_category="国产剧",
            work_status="airing",
            sync_status="partial",
            needs_recheck=True,
        )
        db.add(w_air)
        await db.flush()
        tmdb_eps = [
            {
                "episode_number": i,
                "episode_title": f"第{i}集",
                "episode_air_date": (datetime(2026, 12, 1) + timedelta(days=i * 2)).strftime("%Y-%m-%d"),
                "is_regular": True,
                "episode_type": "standard",
            }
            for i in range(1, 21)
        ]
        await upsert_source_snapshot(
            db,
            w_air.id,
            "tmdb",
            {
                "media_type": "tv",
                "tmdb_id": 91503,
                "title": "在播二十集剧",
                "work_status": "airing",
                "seasons": [{"season_number": 1, "season_name": "第1季", "total_episodes": 20, "season_air_date": "2026-12-01"}],
            },
            {"id": 91503, "name": "在播二十集剧", "status": "Returning Series"},
            season_number=-1,
            external_id="91503",
        )
        await upsert_source_snapshot(
            db,
            w_air.id,
            "tmdb",
            {"season_number": 1, "season_name": "第1季", "total_episodes": 20, "episodes": tmdb_eps},
            {"season_number": 1, "episodes": tmdb_eps},
            season_number=1,
            external_id="91503:s1",
        )
        await upsert_source_snapshot(
            db,
            w_air.id,
            "douban",
            {"title": "在播二十集剧", "total_episodes": 10},
            {"id": "400503", "title": "在播二十集剧", "episodes_count": 10},
            season_number=-1,
            external_id="400503",
        )
        await upsert_source_snapshot(
            db,
            w_air.id,
            "mediaflow_pt",
            {
                "status": "observed_lower_bound",
                "observed_max_episode": 10,
                "confirmed_total_episodes": None,
            },
            {"status": "observed_lower_bound", "observed_max_episode": 10},
            season_number=1,
            external_id="pt:91503:s1",
        )
        await fuse_work_from_snapshots(db, w_air)
        await db.commit()

        s1_eps = list(
            (await db.scalars(select(Episode).where(Episode.work_id == w_air.id, Episode.season_number == 1))).all()
        )
        s1_row = await db.scalar(select(Season).where(Season.work_id == w_air.id, Season.season_number == 1))
        assert len(s1_eps) == 20
        assert max(e.episode_number for e in s1_eps) == 20
        assert s1_row is not None and s1_row.total_episodes == 20


# ==================== P0-D：派发前后口径、混合排期、跨周分块读取与严格 Emby 闸门 ====================


@pytest.mark.asyncio
async def test_p0d_mixed_gap_schedule_and_cross_week_chunked_history(tmp_path: Path):
    now = datetime(2026, 12, 28, 10, 0, 0, tzinfo=timezone.utc)

    # 1. 未执行且无未来 next_allowed_at 的缺口保留 ref_now（不得被推迟 +12h）
    g_uneval = WorkRecheckGap(
        work_id=1,
        source="douban",
        season_number=-1,
        resource_kind="work_meta",
        status=GAP_STATUS_OPEN,
        reason="source_error_or_cooldown",
        next_allowed_at=None,
        attempt_count=1,
    )
    sched_uneval = plan_work_gap_schedule(
        [g_uneval],
        tmdb_id=91509,
        bound_work_sources={"douban"},
        now=now,
        post_ingest_recheck_hours=12,
        evaluated_gap_keys=set(),
    )
    assert sched_uneval["earliest_next_at"] == now

    # 2. subresources 下两个独立受冷却操作（5m vs 50m）：取最早可运行时间 min（5m，不是 50m）
    g_sub = WorkRecheckGap(
        work_id=1,
        source="douban",
        season_number=-1,
        resource_kind="subresources",
        status=GAP_STATUS_OPEN,
        reason="subresource_budget_deferred",
        next_allowed_at=None,
        attempt_count=1,
    )
    t_5m = now + timedelta(minutes=5)
    t_50m = now + timedelta(minutes=50)
    sched_sub = plan_work_gap_schedule(
        [g_sub],
        tmdb_id=91509,
        bound_work_sources={"douban"},
        op_cooling_map={
            ("douban", "douban_sub_celebrities"): True,
            ("douban", "douban_sub_rating"): True,
            ("douban", "douban_sub_desc_html"): True,
        },
        op_cooldown_untils={
            ("douban", "douban_sub_celebrities"): t_5m,
            ("douban", "douban_sub_rating"): t_50m,
            ("douban", "douban_sub_desc_html"): t_50m,
        },
        now=now,
        post_ingest_recheck_hours=None,
        protection_defer_max_minutes=15,
    )
    # 两个独立可选操作分别受冷却 5m 与 50m，合并后应按较早的 5m(+错峰<=15m) 排期，绝不可被 50m 拖延！
    assert sched_sub["earliest_next_at"] is not None
    assert t_5m <= sched_sub["earliest_next_at"] < t_50m

    # 3. 跨周超过 512 KiB 的周目录 + 平铺根目录分块读取，完整恢复 12h / 24h 与 tv_strict_ready_delta_24h
    w52_dir = tmp_path / "2026-W52"
    w52_dir.mkdir(parents=True, exist_ok=True)
    pad = "x" * 9000  # 每行 ~9.5 KiB，120 行 > 1.1 MiB（远超原 512 KiB 截断上限）
    end_dt = datetime(2026, 12, 28, 10, 0, 0, tzinfo=TZ_CST)
    w52_lines = []
    root_lines = []
    # 过去 25 小时每 15 分钟一条（共 101 条）：前 60 条放 2026-W52，后 41 条放根目录平铺文件
    for i in range(101):
        pt_dt = end_dt - timedelta(minutes=15 * (100 - i))
        rec = {
            "ts_cst": pt_dt.isoformat(),
            "recheck_works_total": 1500 - i,
            "due_recheck_works": 30,
            "pending_recheck_seasons": 100,
            "tv_progress": {"total": 3300, "complete": 2600 + i, "recheck": 700 - i, "other": 0},
            "pad": pad,
        }
        line = json.dumps(rec, ensure_ascii=False)
        if i < 60:
            w52_lines.append(line)
        else:
            root_lines.append(line)
    (w52_dir / "weekly-patrol-history.jsonl").write_text("\n".join(w52_lines) + "\n", encoding="utf-8")
    (tmp_path / "weekly-patrol-history.jsonl").write_text("\n".join(root_lines) + "\n", encoding="utf-8")

    recs, truncated, meta = read_bounded_patrol_records_with_meta(
        tmp_path,
        weeks=["2026-W52", "2026-W53"],
        start_dt=end_dt - timedelta(hours=24, minutes=15),
        end_dt=end_dt,
        include_end=True,
        max_bytes_per_file=6 * 1024 * 1024,
    )
    assert truncated is False
    assert len(recs) >= 96
    assert meta["byte_ceiling_hit"] is False
    assert len(meta["files_read"]) == 2

    trend = patrol_trend(
        tmp_path,
        end_dt,
        {
            "recheck_works_total": 1400,
            "due_recheck_works": 30,
            "pending_recheck_seasons": 100,
            "tv_progress": {"total": 3300, "complete": 2700, "recheck": 600, "other": 0},
        },
    )
    win_hours = {w["hours"]: w for w in trend["windows"]}
    assert 6 in win_hours and 12 in win_hours
    assert win_hours[12]["net_removed"] > 0
    assert trend["tv_strict_ready_delta_24h"] is not None
    assert trend["tv_strict_ready_delta_24h"] > 0
    assert "read_meta" in trend


@pytest.mark.asyncio
async def test_p0d_emby_gate_strict_reject_cap_clamp_and_suggest_execute_parity(v1215_env):
    now = utcnow()
    # 1. 第 6.3 节合成残缺输入（缺少 snapshot_generated_at / roles_freshness / policy_sync / queue.running / recheck_trend）必须被拒
    incomplete_payload = {
        "sources_health": {
            "tmdb": {"enabled": True, "status": "closed"},
            "douban": {"enabled": True, "status": "closed"},
        },
        "adjudication_healing": {"due_recheck_works": 0},
        "queue": {"db_pending_unique_works": 0},
        "missing_roles": [],
        "worker_online": True,
    }
    dec_incomplete = evaluate_emby_expansion_gate(incomplete_payload, None, max_pilot_batch=20, now=now)
    assert dec_incomplete["gate"] == "hold"
    assert dec_incomplete["allowed_batch"] == 0

    # 2. 去掉 sampled_at 后消费前校验必须拒绝
    fake_dec_no_ts = {
        "decision_id": "gate_test_nots",
        "gate": "pilot_ready",
        "allowed_batch": 20,
        "expires_at": (now + timedelta(minutes=15)).isoformat(),
    }
    ok_valid, reasons_valid, allow_valid = is_emby_gate_decision_valid_for_auto_release(fake_dec_no_ts, now=now)
    assert ok_valid is False
    assert allow_valid == 0
    assert any("sampled_at" in r for r in reasons_valid)

    # 3. 6h / 12h 未净减或 24h 电视剧严格完成下降时，即使其余指标健康也不得 pilot_ready
    healthy_tele = {
        "snapshot_generated_at": now.isoformat(),
        "roles_freshness": {"worker": {"alive": True, "stale": False, "age_seconds": 5}},
        "policy_sync": {
            "saved_sources_revision": 2,
            "local_applied_revision": 2,
            "worker_applied_revision": 2,
            "scheduler_applied_revision": 2,
            "worker_alive": True,
            "scheduler_alive": True,
        },
        "sources_health": {
            "tmdb": {"enabled": True, "configured": True, "status": "closed", "telemetry_incomplete": False},
            "douban": {"enabled": True, "configured": True, "status": "closed", "telemetry_incomplete": False},
        },
        "adjudication_healing": {
            "recheck_works_total": 100,
            "due_recheck_works": 0,
            "oldest_overdue_recheck_seconds": 0,
        },
        "queue": {"running": True, "db_pending_unique_works": 0, "worker_online": True},
        "missing_roles": [],
        "worker_online": True,
        "telemetry_incomplete": False,
    }
    bad_trend = {
        "status": "estimated",
        "windows": [
            {"hours": 6, "net_removed": 10},
            {"hours": 12, "net_removed": 20},
        ],
        "tv_strict_ready_delta_24h": -5,
    }
    dec_tv_drop = evaluate_emby_expansion_gate(healthy_tele, bad_trend, max_pilot_batch=20, now=now)
    assert dec_tv_drop["gate"] != "pilot_ready"
    assert dec_tv_drop["allowed_batch"] == 0

    good_trend = {
        "status": "estimated",
        "windows": [
            {"hours": 6, "net_removed": 12},
            {"hours": 12, "net_removed": 30},
        ],
        "tv_strict_ready_delta_24h": 4,
    }
    dec_ok = evaluate_emby_expansion_gate(healthy_tele, good_trend, max_pilot_batch=20, now=now)
    assert dec_ok["gate"] == "pilot_ready"
    assert dec_ok["allowed_batch"] == 20

    # 4. 统一额度计算：daily_release_cap=5 不得被 approved_pilot_stage_cap=20 抬高；零配置不可被正数 override 绕过；24h余额与观察期双端一致
    async with get_session_factory()() as db:
        cfg_cap5 = {
            "pause_new_batches": False,
            "staged_batch_enabled": True,
            "batch_release_limit": 100,
            "approved_pilot_stage_cap": 20,
            "daily_release_cap": 5,
            "post_release_observe_hours": 0,
        }
        al_cap5 = await compute_emby_effective_release_allowance(
            db,
            emby_cfg=cfg_cap5,
            gate_decision=dec_ok,
            eligible_count=50,
            gate_enforced=True,
            triggered_by="scheduler",
            now_dt=now,
        )
        assert al_cap5["allowed_count"] == 5

        cfg_zero = dict(cfg_cap5, batch_release_limit=0)
        al_zero = await compute_emby_effective_release_allowance(
            db,
            emby_cfg=cfg_zero,
            gate_decision=dec_ok,
            eligible_count=50,
            gate_enforced=True,
            triggered_by="scheduler",
            batch_limit_override=15,
            now_dt=now,
        )
        assert al_zero["allowed_count"] == 0

        # 写入一条 2 小时前已放行 3 部的回执，验证 24h 余额扣减与 24h 观察期在建议与执行两端一致拦停
        db.add(
            EmbyGateDecisionReceipt(
                decision_id="gate_prev_rcpt",
                run_uid="run_prev",
                gate="pilot_ready",
                allowed_batch=5,
                enqueued_count=3,
                staged_remaining_count=47,
                consumed_at=now - timedelta(hours=2),
            )
        )
        await db.commit()

        cfg_obs = dict(cfg_cap5, post_release_observe_hours=24)
        al_suggest = await compute_emby_effective_release_allowance(
            db,
            emby_cfg=cfg_obs,
            gate_decision=dec_ok,
            eligible_count=50,
            gate_enforced=True,
            triggered_by="scheduler",
            now_dt=now,
        )
        assert al_suggest["allowed_count"] == 0
        assert al_suggest["remaining_24h"] == 2
        assert al_suggest["observe_remaining_minutes"] > 0


# ==================== P1-A：独立日界期初守恒与分片日志审计 ====================


@pytest.mark.asyncio
async def test_p1a_independent_daily_opening_baseline_and_shard_audit(v1215_env):
    now = utcnow()
    async with get_session_factory()() as db:
        w1 = Work(
            media_type="tv",
            tmdb_id=91601,
            title="守恒测试1",
            category_group="tv",
            sub_category="国产剧",
            sync_status="partial",
            needs_recheck=True,
        )
        w2 = Work(
            media_type="movie",
            tmdb_id=91602,
            title="守恒测试2",
            category_group="movie",
            sub_category="华语电影",
            sync_status="ready",
            needs_recheck=False,
        )
        db.add_all([w1, w2])
        await db.commit()

        # 1. 无独立期初基线时，必须返回 missing_opening_baseline，严禁倒推 0 差额
        rec_missing = await reconcile_daily_work_conservation(db, now=now)
        assert rec_missing["reconciliation_status"] == "missing_opening_baseline"
        assert rec_missing["opening_recheck_works"] is None
        assert rec_missing["discrepancy"] is None

        # 2. 捕获独立期初（当前 1 部待复核）后，模拟同日同一作品恢复两次 + 重开一次
        opening = await ensure_daily_opening_baseline(db, now=now)
        assert opening == 1

        # w1 首次恢复（1 -> 0）
        w1.needs_recheck = False
        await record_work_state_event(
            db,
            event_type="recover",
            work_id=w1.id,
            media_type=w1.media_type,
            tmdb_id=w1.tmdb_id,
            category_group=w1.category_group,
            trigger_type="patrol_recheck",
            before_needs_recheck=True,
            after_needs_recheck=False,
            idempotency_key="ev:1",
            now=now,
        )
        db.add(
            DailyWorkRecovery(
                day_cst=now.astimezone(TZ_CST).date().isoformat(),
                work_id=w1.id,
                media_type=w1.media_type,
                tmdb_id=w1.tmdb_id,
                first_recovered_at=now,
                last_recovered_at=now,
            )
        )
        await db.flush()
        # w1 重开（0 -> 1）
        w1.needs_recheck = True
        await record_work_state_event(
            db,
            event_type="reopen",
            work_id=w1.id,
            media_type=w1.media_type,
            tmdb_id=w1.tmdb_id,
            category_group=w1.category_group,
            trigger_type="patrol_recheck",
            before_needs_recheck=False,
            after_needs_recheck=True,
            idempotency_key="ev:2",
            now=now,
        )
        # w1 同日二次恢复（1 -> 0）：去重恢复作品仍为 1，但恢复事件数为 2！
        w1.needs_recheck = False
        await record_work_state_event(
            db,
            event_type="recover",
            work_id=w1.id,
            media_type=w1.media_type,
            tmdb_id=w1.tmdb_id,
            category_group=w1.category_group,
            trigger_type="patrol_recheck",
            before_needs_recheck=True,
            after_needs_recheck=False,
            idempotency_key="ev:3",
            now=now,
        )
        await db.commit()

        rec_ok = await reconcile_daily_work_conservation(db, now=now)
        assert rec_ok["reconciliation_status"] == "balanced"
        assert rec_ok["opening_recheck_works"] == 1
        assert rec_ok["reopened_works"] == 1
        assert rec_ok["recover_events"] == 2
        assert rec_ok["unique_recovered_works"] == 1
        assert rec_ok["closing_recheck_works"] == 0
        assert rec_ok["expected_ending_recheck"] == 0
        assert rec_ok["discrepancy"] == 0

    # 3. 角色日志写入分片 + replay_log_directory_audit 合并分片、API 日志并检出越界帧
    logs_dir: Path = v1215_env["logs_dir"]
    handler = WeeklyRoleFileHandler(logs_root=logs_dir, role_label="api-blue")
    rec_log = logging.LogRecord(
        name="mediadb.api",
        level=logging.WARNING,
        pathname=__file__,
        lineno=1,
        msg="Dashboard 分段耗时告警: total=1200.0ms",
        args=(),
        exc_info=None,
    )
    handler.emit(rec_log)
    handler.flush()
    handler.close()
    get_shard_archiver().seal_all(logs_root=logs_dir)

    # 写两帧巡检历史：1 帧含历史越界（runnable_now > due），1 帧正常
    wk = current_cst_week_key()
    wk_dir = logs_dir / wk
    wk_dir.mkdir(parents=True, exist_ok=True)
    t1 = datetime(2026, 12, 28, 9, 0, 0, tzinfo=TZ_CST).isoformat()
    t2 = datetime(2026, 12, 28, 9, 5, 0, tzinfo=TZ_CST).isoformat()
    (wk_dir / "weekly-patrol-history.jsonl").write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "ts_cst": t1,
                        "recheck_works_total": 100,
                        "due_recheck_works": 10,
                        "runnable_now_works": 21,  # 越界帧
                        "runnable_unassigned_works": 11,
                        "recheck_due_unassigned": 0,
                        "dispatched": 11,
                    }
                ),
                json.dumps(
                    {
                        "ts_cst": t2,
                        "recheck_works_total": 99,
                        "due_recheck_works": 10,
                        "runnable_now_works": 10,  # 正常帧
                        "runnable_unassigned_works": 0,
                        "recheck_due_unassigned": 0,
                        "dispatched": 5,
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    audit = replay_log_directory_audit(logs_dir)
    assert audit["patrol_frames_count"] == 2
    assert audit["runnable_bounds_violations_count"] == 1
    assert audit["unique_api_records_count"] >= 1
    assert audit["shards_summary"]["events_merged"] >= 1


# ==================== P1-B：看板 SQL 预算、可选证据拆分、派发后防越界与生产短缓存 ====================


@pytest.mark.asyncio
async def test_p1b_dashboard_sql_budget_readiness_split_and_production_cache(
    v1215_env, monkeypatch: pytest.MonkeyPatch
):
    now = utcnow()
    async with get_session_factory()() as db:
        # 1. 严格完成电视剧
        w_strict = Work(
            media_type="tv",
            tmdb_id=91701,
            title="严格完成剧",
            category_group="tv",
            sub_category="国产剧",
            sync_status="ready",
            needs_recheck=False,
        )
        # 2. 仅欠可选（证据完整：有 TMDB 主体、豆瓣主体快照与正片季）
        w_opt_v = Work(
            media_type="tv",
            tmdb_id=91702,
            title="可选已验证剧",
            category_group="tv",
            sub_category="国产剧",
            sync_status="partial",
            needs_recheck=True,
            next_check_at=now - timedelta(minutes=5),
        )
        # 3. 仅欠可选（历史无快照待验证：ready 且无快照）
        w_opt_leg = Work(
            media_type="movie",
            tmdb_id=91703,
            title="历史无快照片",
            category_group="movie",
            sub_category="华语电影",
            sync_status="ready",
            needs_recheck=True,
            next_check_at=now + timedelta(hours=2),
        )
        db.add_all([w_strict, w_opt_v, w_opt_leg])
        await db.flush()

        db.add(
            Season(
                work_id=w_opt_v.id,
                season_number=1,
                season_name="第1季",
                total_episodes=12,
                adjudication_source="tmdb_douban_consensus",
            )
        )
        await upsert_source_snapshot(
            db,
            w_opt_v.id,
            "tmdb",
            {"title": "可选已验证剧"},
            {"id": 91702, "name": "可选已验证剧"},
            season_number=-1,
            external_id="91702",
        )
        await upsert_source_snapshot(
            db,
            w_opt_v.id,
            "douban",
            {"title": "可选已验证剧"},
            {"id": "500702", "title": "可选已验证剧"},
            season_number=-1,
            external_id="500702",
        )
        await upsert_work_gap(
            db,
            work_id=w_opt_v.id,
            source="douban",
            season_number=-1,
            resource_kind="subresources",
            reason="subresource_budget_deferred",
        )
        await upsert_work_gap(
            db,
            work_id=w_opt_leg.id,
            source="douban",
            season_number=-1,
            resource_kind="subresources",
            reason="subresource_budget_deferred",
        )
        # 模拟 w_opt_v 已经排队（due_unassigned == 0），而调度器报告派发前候选为 5
        j = await create_ingest_job_in_tx(
            db, job_name="patrol_q", source_format="scheduler_patrol", items=[("tv", 91702)]
        )
        assert j["job_id"] is not None
        await db.commit()

        # 验证 build_aggregated_runtime_telemetry <= 14 SELECT 且派发后 runnable_now 不越界
        sync_eng = get_engine().sync_engine
        tel_sqls: list[str] = []

        def _count_tel(_conn, _cursor, stmt, _params, _ctx, _execmany):
            if str(stmt).lstrip().upper().startswith("SELECT"):
                tel_sqls.append(str(stmt))

        event.listen(sync_eng, "before_cursor_execute", _count_tel)
        try:
            tele = await build_aggregated_runtime_telemetry(
                db,
                ALLOWED_SOURCES,
                local_scheduler_status={
                    "running": True,
                    "patrol_lane_stats": {
                        "recheck": {
                            "pre_dispatch_candidates": 5,
                            "runnable_unassigned": 0,
                            "scan_exhaustive": True,
                        }
                    },
                },
            )
        finally:
            event.remove(sync_eng, "before_cursor_execute", _count_tel)

        assert len(tel_sqls) <= 14, f"build_aggregated_runtime_telemetry SELECT 过多: {len(tel_sqls)}"
        ah = tele["adjudication_healing"]
        assert set(ah["tv_progress"].keys()) == {"total", "complete", "recheck", "other"}
        assert ah["work_readiness_dual"]["tv"]["optional_only_verified"] == 1
        assert ah["work_readiness_dual"]["tv"]["optional_only_legacy_unverified"] == 0
        assert ah["work_readiness_dual"]["movie"]["optional_only_verified"] == 0
        assert ah["work_readiness_dual"]["movie"]["optional_only_legacy_unverified"] == 1
        # 派发前候选为 5，但派发后到期 1、已排队 1、未派 0 -> runnable_now=1 <= due=1 且 unassigned=0
        assert ah["due_recheck_works"] == 1
        assert ah["runnable_now_works"] == 1
        assert ah["runnable_unassigned_works"] == 0
        assert ah["pre_dispatch_runnable_candidates"] == 5
        assert "telemetry_timings_ms" in tele and tele["telemetry_timings_ms"]["total_ms"] >= 0

    # 验证 GET /api/admin/dashboard <= 22 SELECT，以及生产模式短 TTL 缓存命中与 ?refresh=1 穿透
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        login = await client.post(
            "/api/admin/auth/login",
            json={"username": "admin", "password": "V1215AdminPass#2026"},
        )
        headers = {"Authorization": f"Bearer {login.json()['access_token']}"}

        dash_sqls: list[str] = []

        def _count_dash(_conn, _cursor, stmt, _params, _ctx, _execmany):
            if str(stmt).lstrip().upper().startswith("SELECT"):
                dash_sqls.append(str(stmt))

        sync_eng = get_engine().sync_engine
        event.listen(sync_eng, "before_cursor_execute", _count_dash)
        try:
            r_live = await client.get("/api/admin/dashboard?refresh=1", headers=headers)
        finally:
            event.remove(sync_eng, "before_cursor_execute", _count_dash)

        assert r_live.status_code == 200
        assert len(dash_sqls) <= 22, f"/api/admin/dashboard SELECT 过多: {len(dash_sqls)}"
        body_live = r_live.json()
        assert "telemetry_breakdown_ms" in body_live["diagnostics_timing"]
        assert body_live["snapshot_cache"]["telemetry_cache_hit"] is False

        # 切到 production 模式验证 8s 短缓存命中与 ?refresh=1 强制穿透
        monkeypatch.setenv("MEDIADB_ENV_MODE", "production")
        get_settings.cache_clear()
        await cache.clear()
        try:
            r_p1 = await client.get("/api/admin/dashboard", headers=headers)
            assert r_p1.status_code == 200
            assert r_p1.json()["snapshot_cache"]["telemetry_cache_hit"] is False

            r_p2 = await client.get("/api/admin/dashboard", headers=headers)
            assert r_p2.status_code == 200
            assert r_p2.json()["snapshot_cache"]["telemetry_cache_hit"] is True

            r_p3 = await client.get("/api/admin/dashboard?refresh=1", headers=headers)
            assert r_p3.status_code == 200
            assert r_p3.json()["snapshot_cache"]["telemetry_cache_hit"] is False
        finally:
            monkeypatch.setenv("MEDIADB_ENV_MODE", "development")
            get_settings.cache_clear()
            await cache.clear()

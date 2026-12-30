from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
import io
import json
import logging
import os
from pathlib import Path
import time
from typing import Any

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import event, select

from app.core.cache import cache
from app.core.cluster_state import build_aggregated_runtime_telemetry, upsert_service_heartbeat
from app.core.config import get_settings
from app.core.limiter import CircuitOpenError, SourceRateAndCircuitManager, rate_circuit_manager
from app.core.log_archiver import (
    SensitiveRedactionFilter,
    WeeklyRoleFileHandler,
    current_cst_week_key,
    redact_sensitive_mapping,
    redact_sensitive_text,
    sanitize_exception_message,
    write_weekly_diagnostic_summary,
)
from app.core.security import merge_sources_config_secrets
from app.core.progress import patrol_trend
from app.core.usage_buffer import UsageStatsBuffer, usage_buffer
from app.db.init_db import ALLOWED_SOURCES, CURRENT_SCHEMA_VERSION, init_database, set_setting_value
from app.db.models import (
    Episode,
    ExternalLink,
    IngestJob,
    IngestJobItem,
    Season,
    ServiceHeartbeat,
    SourceDailyUsage,
    SourceSnapshot,
    Work,
    WorkRecheckGap,
    utcnow,
)
from app.db.session import close_engine, get_engine, get_session_factory
from app.main import app
from app.services import ingest as ingest_mod
from app.services import ingest_jobs as jobs_mod
from app.services.poster_storage import (
    _RECONCILE_IN_FLIGHT,
    _STORAGE_STATS_CACHE,
    get_storage_stats,
    invalidate_storage_stats_cache,
)
from app.services.scheduler import PatrolScheduler
from app.sources.base import BaseSourceClient, SourceFetchError, parse_retry_after
from app.sources.douban import DoubanClient, is_douban_placeholder_image
from app.sources.neodb import NeoDBClient, clear_neodb_route_cache
from app.sources.tmdb import TMDBClient


@pytest_asyncio.fixture()
async def v126_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "mediadb_v126.db"
    data_dir = tmp_path / "data"
    poster_dir = tmp_path / "posters"
    log_dir = tmp_path / "logs"
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(data_dir))
    monkeypatch.setenv("MEDIADB_POSTER_DIR", str(poster_dir))
    monkeypatch.setenv("MEDIADB_LOG_DIR", str(log_dir))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", f"sqlite+aiosqlite:///{db_file.as_posix()}")
    monkeypatch.setenv("MEDIADB_SECRET_KEY", "test-v126-secret-key-0123456789abcdef")
    monkeypatch.setenv("MEDIADB_ADMIN_USERNAME", "admin")
    monkeypatch.setenv("MEDIADB_ADMIN_PASSWORD", "AdminPass126!")
    monkeypatch.setenv("MEDIADB_DEFAULT_API_KEY", "md_test_v126_key")
    monkeypatch.setenv("MEDIADB_ENABLE_DOCS", "false")
    monkeypatch.setenv("MEDIADB_ENV_MODE", "development")
    monkeypatch.setenv("MEDIADB_REDIS_URL", "")
    get_settings.cache_clear()
    await close_engine()
    await cache.clear()
    usage_buffer.clear()
    clear_neodb_route_cache()
    for src in ALLOWED_SOURCES:
        rate_circuit_manager.reset_circuit(src)
    await init_database(auto_migrate=True)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client, tmp_path
    await usage_buffer.flush()
    await close_engine()
    get_settings.cache_clear()


async def _login_admin(client: httpx.AsyncClient) -> dict[str, str]:
    r = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "AdminPass126!"})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


# ---------------------------------------------------------------------------
# 1. RFC 9110 Retry-After（秒数 + HTTP-date）与长等待释放、不提前重试
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_retry_after_seconds_and_http_date_and_no_early_retry(v126_env, monkeypatch: pytest.MonkeyPatch):
    now = datetime(2026, 12, 22, 10, 0, 0, tzinfo=timezone.utc)
    sec1, dt1 = parse_retry_after("120", now=now)
    assert sec1 == 120.0 and dt1 == now + timedelta(seconds=120)

    future_http_date = format_datetime(now + timedelta(seconds=90), usegmt=True)
    sec2, dt2 = parse_retry_after(future_http_date, now=now)
    assert sec2 == pytest.approx(90.0, abs=1.0)
    assert dt2 is not None and dt2 > now + timedelta(seconds=85)

    # 模拟长等待 Retry-After=120：必须立即释放 worker（不阻塞睡 10 秒）并登记 operation 级冷却阻止提前重发
    sent_calls = 0

    def _handler_long_429(request: httpx.Request) -> httpx.Response:
        nonlocal sent_calls
        sent_calls += 1
        return httpx.Response(429, headers={"Retry-After": "120"}, json={"error": "rate_limited"})

    class _MockClient(BaseSourceClient):
        source_name = "neodb"

        def _build_client(self, headers=None, follow_redirects=False):
            return httpx.AsyncClient(transport=httpx.MockTransport(_handler_long_429), follow_redirects=False)

    rate_circuit_manager.reset_circuit("neodb")
    rate_circuit_manager.update_policy("neodb", rate_per_sec=50.0, jitter_max_sec=0.0)
    cli = _MockClient({"sources": {"neodb": {"enabled": True}}})

    t0 = time.monotonic()
    with pytest.raises(SourceFetchError) as exc_info:
        await cli.request_json("GET", "https://neodb.social/api/catalog/fetch", retries=2, operation="neodb_fetch_external")
    elapsed = time.monotonic() - t0
    assert elapsed < 2.0, "长等待 Retry-After 应立即释放 worker，不应在请求内长时间睡眠"
    assert sent_calls == 1
    assert exc_info.value.status_code == 429
    assert exc_info.value.retry_after_seconds == pytest.approx(120.0, abs=1.0)
    assert exc_info.value.retry_after_at is not None

    # 早于 Retry-After 截止时间再次发送：必须被 CircuitOpenError 拦截，真实发送数仍为 1
    with pytest.raises(CircuitOpenError):
        await cli.request_json("GET", "https://neodb.social/api/catalog/fetch", retries=0, operation="neodb_fetch_external")
    assert sent_calls == 1


# ---------------------------------------------------------------------------
# 2. 受控重定向：每跳独立计量 + 跨域剥离认证头
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_controlled_redirects_per_hop_and_cross_origin_header_strip(v126_env):
    seen_headers: list[dict[str, str]] = []

    def _redirect_handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append({k.lower(): v for k, v in request.headers.items()})
        if str(request.url) == "https://neodb.social/api/tv/abc":
            return httpx.Response(302, headers={"Location": "https://cdn-other.example.com/api/tv/season/xyz"})
        return httpx.Response(200, json={"uuid": "xyz", "title": "重定向后条目"})

    class _RedirNeo(BaseSourceClient):
        source_name = "neodb"

        def _build_client(self, headers=None, follow_redirects=False):
            return httpx.AsyncClient(transport=httpx.MockTransport(_redirect_handler), follow_redirects=False)

    rate_circuit_manager.reset_circuit("neodb")
    rate_circuit_manager.update_policy("neodb", rate_per_sec=50.0, jitter_max_sec=0.0)
    before = rate_circuit_manager.snapshot_status()["neodb"]
    before_reqs = before["total_requests"]
    before_hops = before["redirect_hops_count"]

    cli = _RedirNeo({"sources": {"neodb": {"enabled": True}}})
    res = await cli.request_json_with_meta(
        "GET",
        "https://neodb.social/api/tv/abc",
        headers={"Authorization": "Bearer TOP_SECRET_TOKEN", "Cookie": "sid=SECRET_COOKIE"},
        operation="neodb_fetch_uuid",
    )
    assert res.status_code == 200
    assert res.redirect_hops == 1
    assert len(seen_headers) == 2
    assert "authorization" in seen_headers[0] and "cookie" in seen_headers[0]
    assert "authorization" not in seen_headers[1], "跨域重定向必须自动剥离 Authorization"
    assert "cookie" not in seen_headers[1], "跨域重定向必须自动剥离 Cookie"

    after = rate_circuit_manager.snapshot_status()["neodb"]
    assert after["total_requests"] - before_reqs == 2, "302 + 200 两跳必须记为 2 次独立放行"
    assert after["redirect_hops_count"] - before_hops == 1


# ---------------------------------------------------------------------------
# 3. NeoDB 202 Accepted 不盲搜 + 单季级路由隔离 + 路由缓存失效
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_neodb_202_no_fuzzy_search_and_route_cache(v126_env, monkeypatch: pytest.MonkeyPatch):
    clear_neodb_route_cache()
    rate_circuit_manager.reset_circuit("neodb")
    rate_circuit_manager.update_policy("neodb", rate_per_sec=50.0, jitter_max_sec=0.0)

    # 3.1 HTTP 202 无 ID 时返回 accepted_pending，ingest 不得降级调用 search_catalog
    def _neo_202_handler(request: httpx.Request) -> httpx.Response:
        if "/api/catalog/fetch" in str(request.url):
            return httpx.Response(202, json={"message": "Fetching in background"})
        return httpx.Response(404, json={"detail": "not found"})

    class _MockNeo202(NeoDBClient):
        def _build_client(self, headers=None, follow_redirects=False):
            return httpx.AsyncClient(transport=httpx.MockTransport(_neo_202_handler), follow_redirects=False)

    neo_cli = _MockNeo202({"sources": {"neodb": {"enabled": True}}})
    r202 = await neo_cli.fetch_by_external_url("https://www.themoviedb.org/tv/12345")
    assert isinstance(r202, dict) and r202.get("_neodb_status") == "accepted_pending"

    # 验证 enrich_work_full 遇到 NeoDB 202 时绝不调用 search_catalog，且登记 accepted_pending 缺口
    factory = get_session_factory()
    async with factory() as db:
        await set_setting_value(
            db,
            "sources_config",
            {
                "sources": {
                    "tmdb": {"enabled": False, "api_key": ""},
                    "douban": {"enabled": False},
                    "bangumi": {"enabled": False},
                    "neodb": {"enabled": True},
                }
            },
        )
        w = Work(media_type="tv", tmdb_id=881001, title="202测试剧", sync_status="skeleton")
        db.add(w)
        await db.commit()
        wid = int(w.id)

    search_called = False

    async def _fake_fetch_ext(self, external_url: str):
        return {"_neodb_status": "accepted_pending", "external_url": external_url, "message": "queued"}

    async def _forbid_search(self, *args, **kwargs):
        nonlocal search_called
        search_called = True
        return [{"uuid": "wrong-fuzzy-hit", "title": "202测试剧"}]

    monkeypatch.setattr(NeoDBClient, "fetch_by_external_url", _fake_fetch_ext)
    monkeypatch.setattr(NeoDBClient, "search_catalog", _forbid_search)

    res = await ingest_mod.enrich_work_full("tv", 881001, sources_filter=["neodb"])
    assert search_called is False, "HTTP 202 处理中禁止降级调用模糊搜索"
    assert res["neodb_accepted_pending"] is True
    assert res["enrichment_complete"] is False
    async with factory() as db:
        gap = await db.scalar(
            select(WorkRecheckGap).where(
                WorkRecheckGap.work_id == wid,
                WorkRecheckGap.source == "neodb",
                WorkRecheckGap.resource_kind == "accepted_pending",
            )
        )
        assert gap is not None and gap.status == "open"

    # 3.2 NeoDB fetch_by_uuid 302 路由缓存与 404 自动失效
    calls_log: list[str] = []
    fail_season_404 = False

    def _route_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        calls_log.append(path)
        if path == "/api/tv/u-season-1":
            return httpx.Response(302, headers={"Location": "/api/tv/season/u-season-1"})
        if path == "/api/tv/season/u-season-1":
            if fail_season_404:
                return httpx.Response(404, json={"detail": "gone"})
            return httpx.Response(200, json={"uuid": "u-season-1", "category": "tv_season", "season_number": 2, "title": "第二季"})
        return httpx.Response(404)

    class _MockNeoRoute(NeoDBClient):
        def _build_client(self, headers=None, follow_redirects=False):
            return httpx.AsyncClient(transport=httpx.MockTransport(_route_handler), follow_redirects=False)

    rc = _MockNeoRoute({"sources": {"neodb": {"enabled": True}}})
    d1 = await rc.fetch_by_uuid("u-season-1", media_type="tv")
    assert d1 is not None and d1["_neodb_resource_kind"] == "tv_season"
    assert calls_log == ["/api/tv/u-season-1", "/api/tv/season/u-season-1"]

    calls_log.clear()
    d2 = await rc.fetch_by_uuid("u-season-1", media_type="tv")
    assert d2 is not None
    assert calls_log == ["/api/tv/season/u-season-1"], "二次读取应命中受控最终路由缓存，免去 302 跳转"

    # 模拟路由失效返回 404 时，应自动清除缓存并回退标准路径验证
    calls_log.clear()
    fail_season_404 = True
    d3 = await rc.fetch_by_uuid("u-season-1", media_type="tv")
    assert d3 is None
    assert "/api/tv/u-season-1" in calls_log


# ---------------------------------------------------------------------------
# 4. 豆瓣子资源独立纳管计量、保护短路、缺口追踪与占位头像过滤
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_douban_subresources_metered_short_circuit_and_placeholder_filter(v126_env):
    assert is_douban_placeholder_image("https://img1.doubanio.com/f/personage/abc/pics/personage-default-medium.png") is True
    assert is_douban_placeholder_image("https://img1.doubanio.com/view/celebrity/raw/public/p12345.jpg") is False

    # 4.1 正常场景：主请求 + celebrities + desc_html + rating(缺 stats) = 4 次全计入限流器
    rate_circuit_manager.reset_circuit("douban")
    rate_circuit_manager.update_policy("douban", rate_per_sec=50.0, jitter_max_sec=0.0)
    before_reqs = rate_circuit_manager.snapshot_status()["douban"]["total_requests"]

    hit_paths: list[str] = []

    def _db_ok_handler(request: httpx.Request) -> httpx.Response:
        p = request.url.path
        hit_paths.append(p)
        if p.endswith("/celebrities"):
            return httpx.Response(
                200,
                json={
                    "directors": [],
                    "actors": [
                        {
                            "id": "1001",
                            "name": "占位头像演员",
                            "avatar": {"normal": "https://img1.doubanio.com/f/personage/xxx/personage-default-medium.png"},
                        }
                    ],
                },
            )
        if p.endswith("/desc"):
            return httpx.Response(200, text="<table><tr><td>编剧</td><td>测试编剧</td></tr></table>")
        if p.endswith("/rating"):
            return httpx.Response(200, json={"stats": [0.1, 0.1, 0.2, 0.3, 0.3]})
        return httpx.Response(200, json={"id": "3500001", "title": "测试剧", "rating": {"value": 8.4, "count": 100}})

    class _MockDbOk(DoubanClient):
        def _build_client(self, headers=None, follow_redirects=False):
            return httpx.AsyncClient(transport=httpx.MockTransport(_db_ok_handler), follow_redirects=False)

    db_ok = _MockDbOk({"sources": {"douban": {"enabled": True, "enable_frodo_api": True}}})
    res_ok = await db_ok.fetch_subject("3500001", media_type="tv")
    after_reqs = rate_circuit_manager.snapshot_status()["douban"]["total_requests"]
    assert after_reqs - before_reqs == 4, f"主请求+3子资源必须全部计入限流器，实得 {after_reqs - before_reqs}"
    assert res_ok["normalized"]["subresource_gaps"] == []
    assert res_ok["normalized"]["credits"][0]["avatar_source_url"] is None, "占位头像应被过滤为 None"

    # 4.2 子请求首个遇到 429 时立即短路停止后续子请求，并记录结构化 subresource_gaps
    rate_circuit_manager.reset_circuit("douban")
    rate_circuit_manager.update_policy("douban", rate_per_sec=50.0, jitter_max_sec=0.0)
    short_paths: list[str] = []

    def _db_sub_429_handler(request: httpx.Request) -> httpx.Response:
        p = request.url.path
        short_paths.append(p)
        if p.endswith("/celebrities"):
            return httpx.Response(429, headers={"Retry-After": "120"}, json={"msg": "too fast"})
        if p.endswith("/desc") or p.endswith("/rating"):
            raise AssertionError("首个子资源触发 429 保护后，不应继续发出后续子资源请求")
        return httpx.Response(200, json={"id": "3500002", "title": "子资源限流剧", "rating": {"value": 7.9, "count": 50}})

    class _MockDb429(DoubanClient):
        def _build_client(self, headers=None, follow_redirects=False):
            return httpx.AsyncClient(transport=httpx.MockTransport(_db_sub_429_handler), follow_redirects=False)

    db_429 = _MockDb429({"sources": {"douban": {"enabled": True, "enable_frodo_api": True}}})
    res_429 = await db_429.fetch_subject("3500002", media_type="tv")
    assert len(short_paths) == 2, f"主请求 + 1次 429 后必须立即短路，实发: {short_paths}"
    assert any("celebrities:429" in g for g in res_429["normalized"]["subresource_gaps"])
    assert res_429["normalized"]["subresource_status"]["desc_html"] == "skipped_protected"


# ---------------------------------------------------------------------------
# 5. 半开探测取消安全释放、超时过期回收与 200 风控拦截分列
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_half_open_probe_cancel_release_and_risk_split():
    mgr = SourceRateAndCircuitManager()
    mgr.update_policy("douban", rate_per_sec=50.0, jitter_max_sec=0.0, cooldown_seconds=1)
    mgr._policies["douban"].failure_threshold = 1
    mgr._policies["douban"].half_open_probe_timeout_sec = 0.2

    # HTTP 200 跳转 sec.douban.com 仅计入 risk_block_count，不污染 http_403_418_count
    mgr.record_failure("douban", "跳转 sec.douban.com", immediate_trip=True, status_code=200, is_risk_block=True)
    snap = mgr.snapshot_status()["douban"]
    assert snap["status"] == "open"
    assert snap["risk_block_count"] == 1
    assert snap["http_403_418_count"] == 0, "HTTP 200 风控跳转不得混计入 http_403_418_count"

    # 进入 half_open 后在探测阶段被取消，必须立刻释放探测资格，下一次探测可正常进入
    mgr._circuits["douban"].opened_at = time.monotonic() - 5.0
    lease = await mgr.acquire_lease("douban", operation="probe_cancel_test")
    assert lease.is_probe is True
    with pytest.raises(CircuitOpenError):
        mgr.check_circuit("douban", claim_probe=True)
    mgr.release_probe("douban", lease=lease)
    lease2 = await mgr.acquire_lease("douban", operation="probe_after_cancel")
    assert lease2.is_probe is True

    # 超时过期自动回收：模拟探测挂死超过 half_open_probe_timeout_sec 后可自动回收放行
    await asyncio.sleep(0.25)
    lease3 = await mgr.acquire_lease("douban", operation="probe_after_timeout")
    assert lease3.is_probe is True
    mgr.record_success("douban", lease=lease3, latency_ms=120.0)
    assert mgr.snapshot_status()["douban"]["status"] == "closed"


# ---------------------------------------------------------------------------
# 6. 统一脱敏：文件、控制台、周快照、测试连接接口 & 保留 &language=zh-CN
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_unified_redaction_and_safe_source_test(v126_env, monkeypatch: pytest.MonkeyPatch):
    client, tmp_path = v126_env
    headers = await _login_admin(client)

    raw_line = (
        'GET https://api.themoviedb.org/3/tv/1399?api_key=TMDB_FAKE_999&language=zh-CN '
        'Cookie: bid=AAA111; dbcl2=BBB222; ck=CCC333 '
        '{"access_token": "NEO_FAKE_TOKEN", "custom_proxy": "http://u1:p1@10.0.0.1:7890"}'
    )
    cleaned = redact_sensitive_text(raw_line)
    assert "TMDB_FAKE_999" not in cleaned
    assert "&language=zh-CN" in cleaned, "脱敏 URL 参数时不得吞掉后续 &language=zh-CN"
    assert "AAA111" not in cleaned and "BBB222" not in cleaned and "CCC333" not in cleaned
    assert "NEO_FAKE_TOKEN" not in cleaned
    assert "p1" not in cleaned

    nested = redact_sensitive_mapping(
        {
            "nested": {
                "cookie": "bid=1; dbcl2=2",
                "custom_proxy": "http://user:pass@proxy.local:7890",
                "safe_lang": "zh-CN",
            }
        }
    )
    assert nested["nested"]["cookie"] == "***REDACTED***"
    assert nested["nested"]["custom_proxy"] == "configured_proxy"
    assert nested["nested"]["safe_lang"] == "zh-CN"

    # 控制台 Handler 挂载 SensitiveRedactionFilter 后同步脱敏
    buf = io.StringIO()
    stream_h = logging.StreamHandler(buf)
    stream_h.addFilter(SensitiveRedactionFilter())
    tlog = logging.getLogger("mediadb.test_console_redact")
    tlog.setLevel(logging.INFO)
    tlog.addHandler(stream_h)
    try:
        tlog.warning("Leaked cookie: bid=X1; dbcl2=Y2 token=SECRET_Z3")
    finally:
        tlog.removeHandler(stream_h)
    console_out = buf.getvalue()
    assert "X1" not in console_out and "Y2" not in console_out and "SECRET_Z3" not in console_out

    # 周快照原子写入 + 滚动时序历史
    diag = write_weekly_diagnostic_summary(
        {"proxy": "http://u:SecretProxyPass@1.2.3.4:7890", "note": "api_key=K999&language=zh-CN"},
        logs_root=tmp_path / "logs",
        instance_id="sched-test-1",
    )
    assert diag is not None and diag.exists()
    diag_txt = diag.read_text(encoding="utf-8")
    assert "SecretProxyPass" not in diag_txt and "K999" not in diag_txt
    assert "&language=zh-CN" in diag_txt
    assert (diag.parent / "weekly-patrol-history.jsonl").exists()

    # sanitize_exception_message 不得出现空白 ReadTimeout
    msg_to = sanitize_exception_message(httpx.ReadTimeout(""))
    assert "ReadTimeout" in msg_to

    # POST /api/admin/sources/neodb/test 绝不暴露原始代理地址
    async with get_session_factory()() as db:
        await set_setting_value(
            db,
            "sources_config",
            {
                "global_proxy": "http://proxyuser:SuperSecretProxy@10.20.30.40:7890",
                "sources": {
                    "neodb": {"enabled": True, "proxy_mode": "global", "rate_per_sec": 2.0, "jitter_max_sec": 0.1},
                },
            },
        )
        await db.commit()

    async def _fake_hc(self):
        return {"ok": True, "operation": "neodb_health", "sample_hits": 2}

    monkeypatch.setattr(NeoDBClient, "health_check", _fake_hc)
    r_test = await client.post("/api/admin/sources/neodb/test", headers=headers)
    assert r_test.status_code == 200
    body = r_test.json()
    assert body["ok"] is True
    assert body["exit_mode"] == "global_proxy"
    assert "proxy" not in body
    assert "SuperSecretProxy" not in json.dumps(body)
    assert "10.20.30.40" not in json.dumps(body)


# ---------------------------------------------------------------------------
# 7. 禁用源不误清旧复核标记 + 人工锁保护 + 定向采集 observe/active 与英文复用
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_disabled_source_pause_and_targeted_ingest_modes(v126_env, monkeypatch: pytest.MonkeyPatch):
    factory = get_session_factory()
    async with factory() as db:
        await set_setting_value(
            db,
            "sources_config",
            {
                "sources": {
                    "tmdb": {"enabled": True, "api_key": "fake-tmdb"},
                    "douban": {"enabled": False},
                    "bangumi": {"enabled": False},
                    "neodb": {"enabled": False},
                }
            },
        )
        await set_setting_value(
            db,
            "runtime_config",
            {"scheduler": {"enabled": True, "targeted_ingest_mode": "active", "recheck_interval_hours": 12}},
        )
        w = Work(
            media_type="tv",
            tmdb_id=882001,
            title="人工锁定剧名",
            field_locks={"title": True},
            work_status="ended",
            needs_recheck=True,
            sync_status="partial",
        )
        db.add(w)
        await db.flush()
        wid = int(w.id)
        for sn in (1, 2, 3, 4):
            s = Season(
                work_id=wid,
                season_number=sn,
                season_name=f"第 {sn} 季",
                total_episodes=10,
                season_broadcast_status="finished",
                adjudication_source="tmdb_douban_consensus",
                pt_evidence={"_completeness": {
                    "complete": True, "failed_sources": [], "last_complete_sync_at": utcnow().isoformat(),
                    "tmdb_overview_sig": ingest_mod._compute_tmdb_season_overview_sig({
                        "tmdb_id": 882001, "id": 700 + sn, "season_number": sn, "name": f"S{sn}",
                        "air_date": "2020-01-01", "episode_count": 10, "overview": "",
                    }),
                }},
            )
            db.add(s)
            eps = [{"episode_number": i, "episode_title": f"第{i}集", "episode_en_title": f"Ep {i}", "is_regular": True} for i in range(1, 11)]
            db.add(
                SourceSnapshot(
                    work_id=wid,
                    season_number=sn,
                    source="tmdb",
                    external_id=f"882001:S{sn}",
                    normalized_data={"season_number": sn, "total_episodes": 10, "episodes": eps},
                    raw_payload={"zh": {"episodes": [{"episode_number": i, "name": f"第{i}集"} for i in range(1, 11)]}, "en": {"episodes": [{"episode_number": i, "name": f"Ep {i}"} for i in range(1, 11)]}},
                )
            )
        # 历史存在豆瓣未解决缺口
        db.add(
            WorkRecheckGap(
                work_id=wid,
                source="douban",
                resource_kind="work_meta",
                season_number=-1,
                reason="source_error_or_cooldown",
                status="open",
            )
        )
        await db.commit()

    tmdb_season_calls: list[int] = []

    async def _fake_tv_detail(self, tmdb_id: int):
        return {
            "id": tmdb_id,
            "name": "上游覆盖标题",
            "original_name": "Four Season Show",
            "first_air_date": "2020-01-01",
            "status": "Ended",
            "origin_country": ["US"],
            "genres": [{"id": 18, "name": "剧情"}],
            "external_ids": {},
            "credits": {"cast": [], "crew": []},
            "seasons": [{"id": 700 + sn, "season_number": sn, "name": f"S{sn}", "air_date": "2020-01-01", "episode_count": 10} for sn in (1, 2, 3, 4)],
        }

    async def _fake_tv_season(self, tmdb_id: int, season_number: int, **kwargs):
        tmdb_season_calls.append(season_number)
        return ({"season_number": season_number, "episodes": [{"episode_number": 1, "name": "E1"}]}, None)

    monkeypatch.setattr(TMDBClient, "fetch_tv_detail", _fake_tv_detail)
    monkeypatch.setattr(TMDBClient, "fetch_tv_season", _fake_tv_season)

    res = await ingest_mod.enrich_work_full("tv", 882001)
    assert tmdb_season_calls == [], f"active 模式下 4 个稳定完结季应 0 次 TMDB 分季请求，实得: {tmdb_season_calls}"
    assert res["targeted_plan"]["actual_skipped_tmdb_seasons"] == [1, 2, 3, 4]
    assert res["gaps"]["work_recovered"] is False

    async with factory() as db:
        w_after = await db.get(Work, wid)
        assert w_after is not None
        assert w_after.title == "人工锁定剧名", "人工锁定字段绝不能被覆盖"
        assert w_after.needs_recheck is True, "豆瓣已禁用时，TMDB 成功绝不能清除旧豆瓣待复核标记"
        g_db = await db.scalar(
            select(WorkRecheckGap).where(WorkRecheckGap.work_id == wid, WorkRecheckGap.source == "douban")
        )
        assert g_db is not None and g_db.status == "paused", "禁用源缺口应转为 paused 而非 resolved"

    # 验证英文 Official Trailer 分类证据保护不回归
    tmdb_c = TMDBClient({"sources": {"tmdb": {"enabled": True, "api_key": "k"}}})
    norm_s = tmdb_c.normalize_season_episodes(
        1,
        {"episodes": [{"episode_number": 1, "name": "Episode 1", "episode_type": "standard"}]},
        {"episodes": [{"episode_number": 1, "name": "Official Trailer", "episode_type": "standard"}]},
    )
    assert norm_s["episodes"][0]["is_regular"] is False, "英文 Official Trailer 必须仍被判为非正片预告"


# ---------------------------------------------------------------------------
# 8. 任务范围共享结算隔离：窄范围补抓绝不得顺带结算全量任务
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_targeted_scope_shared_settlement_isolation(v126_env):
    factory = get_session_factory()
    async with factory() as db:
        res_narrow = await jobs_mod.enqueue_system_enrich_in_tx(
            db,
            items=[("tv", 883001)],
            source_origin="scheduler_patrol",
            priority="high",
            item_scopes={("tv", 883001): {"mode": "targeted", "sources": ["douban"], "seasons": [], "resource_kinds": ["subresources"]}},
        )
        await db.commit()

    claimed = await jobs_mod._claim_items_tx("tv", 883001, lease_owner="worker-narrow", lease_seconds=120)
    assert len(claimed) == 1
    assert claimed[0]["target_scope"]["mode"] == "targeted"

    # 在窄范围任务执行期间，新到达一条全量任务
    async with factory() as db:
        res_full = await jobs_mod.create_ingest_job_in_tx(
            db,
            job_name="后到全量任务",
            source_format="text",
            items=[("tv", 883001)],
            priority="high",
        )
        await db.commit()
        full_job_id = res_full["job_id"]

    # 窄范围任务结算成功：绝不能顺带结算全量任务
    settle = await jobs_mod._settle_items_tx(
        [claimed[0]["id"]],
        media_type="tv",
        tmdb_id=883001,
        lease_owner="worker-narrow",
        lease_generations={claimed[0]["id"]: claimed[0]["lease_generation"]},
        claimed_at=claimed[0]["claimed_at"],
        executed_scope=claimed[0]["target_scope"],
        outcome="succeeded",
    )
    assert settle["settled_count"] == 1

    async with factory() as db:
        full_item = await db.scalar(select(IngestJobItem).where(IngestJobItem.job_id == full_job_id))
        assert full_item is not None and full_item.status == "pending", "窄范围任务绝不得顺带结算全量任务！"


# ---------------------------------------------------------------------------
# 9. 看板 600 待复核零 500 分片查询 + 冷启动零 os.walk + 跨进程 latency_sum_5m
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_dashboard_sql_converged_and_cold_storage_zero_walk(v126_env, monkeypatch: pytest.MonkeyPatch):
    client, tmp_path = v126_env
    headers = await _login_admin(client)
    now = utcnow()

    factory = get_session_factory()
    async with factory() as db:
        works = [
            Work(
                media_type="tv",
                tmdb_id=950000 + i,
                title=f"压力作品{i}",
                category_group="tv",
                sub_category="国产剧",
                needs_recheck=True,
                next_check_at=now + timedelta(hours=2 if i >= 30 else -1),
                is_demo=False,
                adjudication_summary="S1: TMDB与豆瓣一致(12集)自动采纳",
            )
            for i in range(600)
        ]
        db.add_all(works)
        await db.flush()
        # 仅给前 10 部登记真实的 neodb 缺口，验证不会因摘要含“豆瓣”把 600 部全算成外部源异常
        for w in works[:10]:
            db.add(
                WorkRecheckGap(
                    work_id=w.id,
                    source="neodb",
                    resource_kind="work_meta",
                    season_number=-1,
                    reason="source_error_or_cooldown",
                    status="open",
                )
            )
        # 写入一条远端 worker 心跳测试 latency_sum_5m 跨进程聚合回写
        db.add(
            ServiceHeartbeat(
                service_key="worker-v126",
                role="worker",
                instance_id="worker-remote-999",
                status="ok",
                updated_at=now,
                last_success_at=now,
                meta_json={
                    "applied_sources_revision": 3,
                    "sources_health": {
                        "bangumi": {
                            "status": "closed",
                            "sent_5m": 4,
                            "completed_5m": 2,
                            "latency_sum_5m": 600.0,
                            "p95_latency_ms_5m": 380.0,
                            "risk_block_count": 0,
                        }
                    },
                },
            )
        )
        await db.commit()

    # 清除内存与持久化海报统计快照，验证冷启动主请求零 os.walk
    invalidate_storage_stats_cache()
    persist_f = get_settings().resolved_data_dir / ".poster_storage_stats.json"
    if persist_f.exists():
        persist_f.unlink()

    main_thread_walks = 0
    real_walk = os.walk

    def _spy_walk(*args, **kwargs):
        nonlocal main_thread_walks
        import threading
        if threading.current_thread() is threading.main_thread():
            main_thread_walks += 1
        return real_walk(*args, **kwargs)

    monkeypatch.setattr(os, "walk", _spy_walk)

    # 监听 get_dashboard 期间的所有 SELECT 语句条数
    select_sqls: list[str] = []
    engine = get_engine()

    def _before_exec(_conn, _cursor, statement, _parameters, _context, _executemany):
        if str(statement).lstrip().upper().startswith("SELECT"):
            select_sqls.append(str(statement))

    event.listen(engine.sync_engine, "before_cursor_execute", _before_exec)
    try:
        r = await client.get("/api/admin/dashboard", headers=headers)
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _before_exec)

    assert r.status_code == 200, r.text
    dash = r.json()
    assert main_thread_walks == 0, "冷启动主请求内 os.walk 必须严格为 0"
    assert dash["adjudication_healing"]["recheck_works_total"] == 600
    assert sum(dash["adjudication_healing"]["open_gap_kinds"].values()) == dash["adjudication_healing"]["open_gaps_total"]
    assert dash["adjudication_healing"]["recheck_reasons"]["source_cooldown_or_error"] == 10, (
        "复核原因必须与结构化缺口台账对账，不得把正常摘要含'豆瓣'的作品误计入外部源异常"
    )
    assert dash["sources_health"]["bangumi"]["avg_latency_ms"] == 300.0
    assert dash["sources_health"]["bangumi"]["latency_sum_5m"] == 600.0, "跨进程聚合必须回写 latency_sum_5m"
    # 确认没有出现按 tmdb_id IN (...) 的 500 分片查询（600 部作品总 SELECT 条数严格收敛）
    in_chunk_queries = [s for s in select_sqls if "tmdb_id in (" in s.lower()]
    assert len(in_chunk_queries) == 0, f"不应再存在按 tmdb_id IN 分片查询: {in_chunk_queries}"
    assert len(select_sqls) <= 22, f"看板总 SELECT 次数应显著收敛，实得 {len(select_sqls)}"


def test_patrol_projection_across_weeks_and_interruptions(tmp_path: Path):
    now = datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc)
    current = {"recheck_works_total": 600, "due_recheck_works": 120, "pending_recheck_seasons": 4}
    for n in range(144, 0, -1):
        stamp = now - timedelta(minutes=n * 5)
        path = tmp_path / current_cst_week_key(stamp) / "weekly-patrol-history.jsonl"
        path.parent.mkdir(exist_ok=True)
        with path.open("a", encoding="utf-8") as file:
            file.write(json.dumps({
                "ts_cst": stamp.isoformat(), "recheck_works_total": 600 + n,
                "due_recheck_works": 90, "pending_recheck_seasons": 7,
            }) + "\n")
    with path.open("a", encoding="utf-8") as file:
        file.write('{"ts_cst":')
    trend = patrol_trend(tmp_path, now, current)
    assert trend["status"] == "estimated"
    assert [s["hours"] for s in trend["windows"]] == [3, 6, 12]
    assert trend["windows"][1]["due_change"] == 30
    assert trend["windows"][1]["pending_seasons_change"] == -3
    assert trend["windows"][1]["projected_hours"] == 50
    assert patrol_trend(tmp_path, now + timedelta(hours=1), current)["status"] == "insufficient"
    assert patrol_trend(tmp_path, now, {**current, "recheck_works_total": 660})["status"] == "stalled"
    assert patrol_trend(tmp_path, now, {**current, "recheck_works_total": 0})["status"] == "empty"


@pytest.mark.asyncio
async def test_progress_counts_and_drilldown(v126_env):
    client, _ = v126_env
    headers = await _login_admin(client)
    async with get_session_factory()() as db:
        tv = Work(media_type="tv", tmdb_id=711, title="待复核", category_group="tv", sync_status="ready",
                  needs_recheck=True, next_check_at=utcnow() - timedelta(hours=1))
        job = IngestJob(job_name="历史批次", status="failed")
        db.add_all([
            tv, job,
            Work(media_type="tv", tmdb_id=712, category_group="tv", title="已完成", sync_status="ready"),
            Work(media_type="tv", tmdb_id=713, category_group="tv", title="样本", sync_status="ready", is_demo=True),
            Work(media_type="tv", tmdb_id=714, category_group="anime", title="动漫", sync_status="ready"),
            Work(media_type="tv", tmdb_id=715, category_group="tv", title="建档中", sync_status="enriching"),
        ])
        await db.flush()
        for sn, kind in enumerate(("auto_priority_recheck", "auto_priority_recheck",
                                   "mediaflow_pt_tentative_lower_bound", "mediaflow_pt_verified", "mediaflow_pt_verified")):
            db.add(Season(work_id=tv.id, season_number=sn, adjudication_source=kind,
                          field_locks={"total_episodes": True} if sn == 4 else {},
                          pt_evidence={"tmdb": 12, "douban": 24, "samples": ["DO_NOT_EXPORT"]}))
        for tid, code in ((712, "network"), (716, "not_found")):
            db.add(IngestJobItem(job_id=job.id, media_type="tv", tmdb_id=tid, status="failed",
                                 error_message="DO_NOT_EXPORT", error_category=code,
                                 result_summary={"error_source": "tmdb", "note": "DO_NOT_EXPORT"}))
        await db.commit()
    dash = (await client.get("/api/admin/dashboard", headers=headers)).json()
    adj = dash["adjudication_healing"]
    assert adj["tv_progress"] == {"total": 3, "complete": 1, "recheck": 1, "other": 1}
    assert adj["pending_season_progress"] == {"tentative": 1, "fallback": 1, "due": 2, "future": 0, "unscheduled": 0, "works": 1}
    assert adj["pt_verified_seasons"] == 1
    assert dash["queue"]["failed_by_category"] == {"network": 1, "not_found": 1}
    for kind, tid in (("complete", 712), ("incomplete", 715), ("needs_recheck", 711)):
        works = (await client.get(f"/api/admin/works?category_group=tv&recheck_filter={kind}", headers=headers)).json()
        assert [r["tmdb_id"] for r in works["items"]] == [tid]
    url = "/api/admin/dashboard/items"
    assert (await client.get(url + "?kind=failed")).status_code in (401, 403)
    for kind, count in (("failed", 2), ("pending", 2), ("verified", 1)):
        response = await client.get(f"{url}?kind={kind}", headers=headers)
        assert response.status_code == 200 and "DO_NOT_EXPORT" not in response.text
        assert len(response.json()["items"]) == count
    page = (await client.get(url + "?kind=failed&page_size=1", headers=headers)).json()
    assert page["has_more"] and page["items"][0]["title"] is None
    page = (await client.get(url + "?kind=failed&page_size=1&page=2", headers=headers)).json()
    assert not page["has_more"] and page["items"][0]["sync_status"] == "ready"


# ---------------------------------------------------------------------------
# 10. UsageStatsBuffer 跨午夜北京时间分桶 + 单事务多源幂等冲刷
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_usage_buffer_cst_midnight_bucketing_and_idempotent_flush(v126_env):
    buf = UsageStatsBuffer(flush_threshold=999, auto_flush_interval_sec=60.0)
    # 2026-12-21 15:59:59 UTC == 2026-12-21 23:59:59 CST
    t_before = datetime(2026, 12, 21, 15, 59, 59, tzinfo=timezone.utc)
    # 2026-12-21 16:00:01 UTC == 2026-12-22 00:00:01 CST
    t_after = datetime(2026, 12, 21, 16, 0, 1, tzinfo=timezone.utc)

    buf.record_source_request("tmdb", 3, event_dt=t_before)
    buf.record_source_request("tmdb", 5, event_dt=t_after)
    buf.record_source_request("douban", 2, event_dt=t_after)

    res1 = await buf.flush()
    assert res1["source_buckets_flushed"] == 3

    # 验证跨午夜两个 CST 日期桶分别精确落库
    factory = get_session_factory()
    async with factory() as db:
        rows = (await db.execute(select(SourceDailyUsage.day_cst, SourceDailyUsage.source, SourceDailyUsage.request_count))).all()
        usage_map = {(str(d), str(s)): int(c) for d, s, c in rows}
    assert usage_map[("2026-12-21", "tmdb")] == 3
    assert usage_map[("2026-12-22", "tmdb")] == 5
    assert usage_map[("2026-12-22", "douban")] == 2

    # 模拟重复提交同一 batch_id（例如上次提交结果不明后重试）：必须幂等不重复累加
    async with factory() as db:
        written = await buf._flush_one_source_batch(
            db,
            f"{buf._instance_id}:1",
            {("2026-12-22", "tmdb"): 5},
            is_sqlite=True,
            now=utcnow(),
        )
        await db.commit()
        assert written is False
        cnt = await db.scalar(
            select(SourceDailyUsage.request_count).where(
                SourceDailyUsage.day_cst == "2026-12-22",
                SourceDailyUsage.source == "tmdb",
            )
        )
        assert int(cnt or 0) == 5


# ---------------------------------------------------------------------------
# 11. 调度器冷却感知跳过、全暂停跳过与在播追更份额预留防饥饿
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_scheduler_cooling_skip_paused_skip_and_airing_quota(v126_env):
    factory = get_session_factory()
    now = utcnow()
    async with factory() as db:
        await set_setting_value(
            db,
            "runtime_config",
            {"scheduler": {"enabled": True, "patrol_batch_limit": 10, "targeted_ingest_mode": "active"}},
        )
        # 1) 1 部仅缺暂停豆瓣的作品（应跳过）
        w_paused = Work(
            media_type="tv",
            tmdb_id=961001,
            title="全暂停剧",
            work_status="ended",
            needs_recheck=True,
            next_check_at=now - timedelta(hours=3),
        )
        # 2) 1 部仅缺正在冷却的豆瓣作品（应跳过）
        w_cool = Work(
            media_type="tv",
            tmdb_id=961002,
            title="豆瓣冷却剧",
            work_status="ended",
            needs_recheck=True,
            next_check_at=now - timedelta(hours=3),
        )
        db.add_all([w_paused, w_cool])
        # 3) 10 部可执行的 NeoDB 待复核作品
        recheck_ws = [
            Work(
                media_type="tv",
                tmdb_id=962000 + i,
                title=f"可复核剧{i}",
                work_status="ended",
                needs_recheck=True,
                next_check_at=now - timedelta(hours=2),
            )
            for i in range(10)
        ]
        # 4) 5 部在播追更作品
        airing_ws = [
            Work(
                media_type="tv",
                tmdb_id=963000 + i,
                title=f"在播追更剧{i}",
                work_status="returning",
                needs_recheck=False,
                next_check_at=now - timedelta(minutes=30),
            )
            for i in range(5)
        ]
        db.add_all(recheck_ws + airing_ws)
        await db.flush()
        db.add(WorkRecheckGap(work_id=w_paused.id, source="douban", resource_kind="work_meta", season_number=-1, status="paused"))
        db.add(WorkRecheckGap(work_id=w_cool.id, source="douban", resource_kind="work_meta", season_number=-1, status="open"))
        for rw in recheck_ws:
            db.add(WorkRecheckGap(work_id=rw.id, source="neodb", resource_kind="work_meta", season_number=-1, status="open"))
        await db.commit()

    # 触发豆瓣冷却
    rate_circuit_manager.reset_circuit("neodb")
    rate_circuit_manager.reset_circuit("tmdb")
    rate_circuit_manager.record_failure("douban", "403 冷却", immediate_trip=True, status_code=403, is_risk_block=True)

    sched = PatrolScheduler()
    res = await sched.run_once(include_trending=False, include_emby=False)
    assert res["skipped_paused"] == 1
    assert res["skipped_cooling"] == 1
    assert res["dispatched"] == 10

    async with factory() as db:
        dispatched_items = list((await db.scalars(select(IngestJobItem))).all())
        dispatched_ids = {int(it.tmdb_id) for it in dispatched_items}
    assert 961001 not in dispatched_ids, "全暂停作品不得被派发"
    assert 961002 not in dispatched_ids, "纯冷却源作品不得在冷却期内空转派发"
    airing_dispatched = [tid for tid in dispatched_ids if 963000 <= tid < 963010]
    assert len(airing_dispatched) >= 3, f"应至少为在播追更预留 35% 名额防饥饿，实得 {len(airing_dispatched)}"
    # active 模式下 NeoDB 待复核任务应带精准 target_scope
    neo_items = [it for it in dispatched_items if 962000 <= int(it.tmdb_id) < 962020]
    assert neo_items and all(it.target_scope.get("sources") == ["neodb"] for it in neo_items)


# ---------------------------------------------------------------------------
# 12. 设置页配置安全合并、前置校验、单源分区保存与修订乐观锁
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_settings_partial_merge_validation_and_revision_lock(v126_env):
    client, _ = v126_env
    headers = await _login_admin(client)

    # 12.1 merge_sources_config_secrets 局部提交只传 neodb 速率不丢豆瓣与 neodb 已有开关
    existing = {
        "global_proxy": "http://127.0.0.1:7890",
        "sources": {
            "douban": {"enabled": True, "cookie": "SECRET_COOKIE", "rate_per_sec": 0.2},
            "neodb": {"enabled": True, "access_token": "NEO_TOK", "rate_per_sec": 3.0},
        },
    }
    merged = merge_sources_config_secrets({"sources": {"neodb": {"rate_per_sec": 0.8}}}, existing)
    assert "douban" in merged["sources"] and merged["sources"]["douban"]["cookie"] == "SECRET_COOKIE"
    assert merged["sources"]["neodb"]["enabled"] is True
    assert merged["sources"]["neodb"]["access_token"] == "NEO_TOK"
    assert merged["sources"]["neodb"]["rate_per_sec"] == 0.8

    # 12.2 非法速率在提交数据库前直接 422 拦截，允许精细 0.15
    cfg0 = (await client.get("/api/admin/settings", headers=headers)).json()
    rev0 = int(cfg0["sources_config_revision"])

    r_bad = await client.patch(
        "/api/admin/settings/sources/douban",
        headers=headers,
        json={"expected_revision": rev0, "source_config": {"rate_per_sec": 0}},
    )
    assert r_bad.status_code == 422

    r_ok = await client.patch(
        "/api/admin/settings/sources/douban",
        headers=headers,
        json={"expected_revision": rev0, "source_config": {"rate_per_sec": 0.15, "jitter_max_sec": 1.5}},
    )
    assert r_ok.status_code == 200, r_ok.text
    rev1 = int(r_ok.json()["revision"])
    assert rev1 == rev0 + 1
    assert r_ok.json()["source_config"]["rate_per_sec"] == 0.15

    # 12.3 使用过期修订号再次保存触发 409 乐观锁冲突
    r_conflict = await client.patch(
        "/api/admin/settings/sources/neodb",
        headers=headers,
        json={"expected_revision": rev0, "source_config": {"rate_per_sec": 1.0}},
    )
    assert r_conflict.status_code == 409


# ---------------------------------------------------------------------------
# 13. 系统公开图标、Web Manifest 与第三方通过网页链接自动抓取兼容性验证
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_public_system_icons_and_manifest_discovery(v126_env):
    client, _ = v126_env

    # 13.1 全部常用图标路径与别名无需登录鉴权即可 GET/HEAD 获取，且具备准确 MIME 与 CORS
    expected_assets = [
        ("/favicon.ico", "image/x-icon", b"\x00\x00\x01\x00"),
        ("/favicon.svg", "image/svg+xml", b"<svg"),
        ("/favicon-16x16.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/favicon-32x32.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/apple-touch-icon.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/apple-touch-icon-precomposed.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/apple-touch-icon-120x120.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/icon-192.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/icon-512.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/icon-512-maskable.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/logo.svg", "image/svg+xml", b"<svg"),
        ("/icon.svg", "image/svg+xml", b"<svg"),
        ("/logo.png", "image/png", b"\x89PNG\r\n\x1a\n"),
        ("/icon.png", "image/png", b"\x89PNG\r\n\x1a\n"),
    ]
    for path, mime_prefix, magic in expected_assets:
        r_get = await client.get(path)
        assert r_get.status_code == 200, f"GET {path} 失败: {r_get.status_code}"
        assert r_get.headers.get("content-type", "").startswith(mime_prefix), f"{path} MIME 错误: {r_get.headers.get('content-type')}"
        assert r_get.headers.get("access-control-allow-origin") == "*"
        assert "public" in (r_get.headers.get("cache-control") or "")
        assert r_get.content.startswith(magic), f"{path} 文件头签名异常"

        r_head = await client.head(path)
        assert r_head.status_code == 200, f"HEAD {path} 必须返回 200 供第三方探测"
        assert r_head.headers.get("content-type", "").startswith(mime_prefix)

    # 13.2 site.webmanifest 与 manifest.json 均返回合法 JSON 与多规格图标声明
    for m_path in ("/site.webmanifest", "/manifest.json"):
        r_m = await client.get(m_path)
        assert r_m.status_code == 200
        assert "application/manifest+json" in (r_m.headers.get("content-type") or "")
        assert r_m.headers.get("access-control-allow-origin") == "*"
        manifest = r_m.json()
        assert manifest.get("short_name") == "MediaDB"
        srcs = {it.get("src") for it in manifest.get("icons", [])}
        assert {"/favicon.svg", "/icon-192.png", "/icon-512.png", "/icon-512-maskable.png"}.issubset(srcs)

    # 13.3 未知图片/图标后缀必须返回 404，绝不能回退到 index.html 误导第三方图标抓取器
    for missing in ("/nonexistent-icon.png", "/unknown.ico", "/missing.svg"):
        r_404 = await client.get(missing)
        assert r_404.status_code == 404, f"{missing} 应返回 404 而非回退 HTML"

    # 13.4 首页 HTML (GET/HEAD) 无鉴权可访问，包含完整图标标签供网页抓取工具自动发现
    r_home_head = await client.head("/")
    assert r_home_head.status_code == 200
    r_home = await client.get("/")
    assert r_home.status_code == 200
    if "text/html" in (r_home.headers.get("content-type") or ""):
        html = r_home.text
        for marker in (
            'href="/favicon.ico"',
            'href="/favicon.svg"',
            'href="/apple-touch-icon.png"',
            'href="/site.webmanifest"',
            'content="/icon-512.png"',
        ):
            assert marker in html, f"首页 HTML 缺少 {marker}"


# ---------------------------------------------------------------------------
# 14. 首页 API 文档说明：MD 与 Proto3 契约定义鉴权下载及内容完整性验证
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_v126_admin_download_api_docs_markdown_and_proto(v126_env):
    client, _ = v126_env

    # 未登录禁止下载（不扩大未鉴权暴露面）
    assert (await client.get("/api/admin/api-docs/markdown")).status_code == 401
    assert (await client.get("/api/admin/api-docs/proto")).status_code == 401

    headers = await _login_admin(client)

    # 14.1 下载 Markdown 接入文档（含来源 origin 规范化与防注入校验）
    r_md = await client.get(
        "/api/admin/api-docs/markdown",
        params={"base_url": "https://mdb.example.com:8920/some/path?x=1"},
        headers=headers,
    )
    assert r_md.status_code == 200
    assert "text/markdown" in (r_md.headers.get("content-type") or "")
    assert 'filename="mediadb-api-v1.md"' in (r_md.headers.get("content-disposition") or "")
    md_text = r_md.text
    assert "https://mdb.example.com:8920/api/v1" in md_text
    assert "/some/path" not in md_text
    for route in (
        "/api/v1/works/{media_type}/{tmdb_id}",
        "/api/v1/works/tv/{tmdb_id}/seasons/{season_number}",
        "/api/v1/works/batch-summary",
        "/api/v1/changes",
        "/api/v1/search",
        "/api/v1/lookup/external",
        "/api/v1/ingest/batch",
        "/api/v1/ingest/jobs/{job_id}",
    ):
        assert route in md_text, f"Markdown 文档缺少接口说明: {route}"

    # 14.2 下载 Proto3 契约定义（标准 proto3 语法、花括号平衡、全量 RPC 与核心消息）
    r_proto = await client.get(
        "/api/admin/api-docs/proto",
        params={"base_url": "https://mdb.example.com:8920"},
        headers=headers,
    )
    assert r_proto.status_code == 200
    assert "text/plain" in (r_proto.headers.get("content-type") or "")
    assert 'filename="mediadb_v1.proto"' in (r_proto.headers.get("content-disposition") or "")
    proto_text = r_proto.text
    assert 'syntax = "proto3";' in proto_text
    assert "package mediadb.v1;" in proto_text
    assert "https://mdb.example.com:8920/api/v1" in proto_text
    assert proto_text.count("{") == proto_text.count("}"), "Proto3 定义花括号不平衡"
    for symbol in (
        "service MediaDbService",
        "rpc GetWorkDetail(",
        "rpc GetSeasonDetail(",
        "rpc BatchWorksSummary(",
        "rpc GetIncrementalChanges(",
        "rpc SearchWorks(",
        "rpc LookupExternal(",
        "rpc BatchIngestWorks(",
        "rpc GetIngestJobStatus(",
        "message WorkDetail",
        "message SeasonDetail",
        "message EpisodeDetail",
        "message BatchSummaryResponse",
        "message IncrementalChangesResponse",
        "message IngestJobStatus",
    ):
        assert symbol in proto_text, f"Proto3 定义缺少关键符号: {symbol}"

    # 14.3 含换行/非法字符的恶意 base_url 自动回退安全默认，不得注入文档
    r_inject = await client.get(
        "/api/admin/api-docs/proto",
        params={"base_url": "https://evil.test\nservice Evil {}"},
        headers=headers,
    )
    assert r_inject.status_code == 200
    assert "service Evil" not in r_inject.text

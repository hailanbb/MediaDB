from __future__ import annotations

import asyncio
import json
from pathlib import Path
import re

import httpx
import pytest
from sqlalchemy import select

from app import APP_VERSION
from app.core.cache import MemoryTTLCache, cache
from app.core.config import PROJECT_ROOT, Settings, get_settings
from app.core.queue import task_queue
from app.core.security import mask_proxy_url, mask_secret_value
from app.core.usage_buffer import usage_buffer
from app.db.init_db import CURRENT_SCHEMA_VERSION, get_setting_value, init_database, set_setting_value
from app.db.maintenance import audit_database, inspect_effective_config, sync_runtime_public_base_url
from app.db.session import close_engine, configure_database, get_session_factory
from app.main import app
from app.services.poster_storage import invalidate_storage_stats_cache
from app.services.scheduler import PatrolScheduler


@pytest.fixture()
async def p2_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_file = tmp_path / "p2_test.db"
    db_url = f"sqlite+aiosqlite:///{db_file.as_posix()}"
    monkeypatch.setenv("MEDIADB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("MEDIADB_DATABASE_URL", db_url)
    get_settings.cache_clear()
    usage_buffer.clear()
    invalidate_storage_stats_cache()
    await cache.clear()
    await task_queue.stop()
    task_queue.clear()
    await close_engine()
    configure_database(db_url)
    await init_database()

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as ac:
        yield ac, tmp_path

    usage_buffer.clear()
    invalidate_storage_stats_cache()
    await task_queue.stop()
    task_queue.clear()
    await close_engine()
    get_settings.cache_clear()


async def _login_admin(client: httpx.AsyncClient) -> dict[str, str]:
    resp = await client.post("/api/admin/auth/login", json={"username": "admin", "password": "mediadb-admin"})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['access_token']}"}


# ==================== G.1：版本号统一校验 ====================

@pytest.mark.asyncio
async def test_p2_g1_unified_version_across_backend_and_frontend(p2_env):
    client, _ = p2_env
    pyproject_text = (PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    m = re.search(r'^version\s*=\s*"([^"]+)"', pyproject_text, re.MULTILINE)
    assert m is not None and m.group(1) == APP_VERSION

    pkg = json.loads((PROJECT_ROOT / "frontend" / "package.json").read_text(encoding="utf-8"))
    assert pkg["version"] == APP_VERSION

    lock_pkg = json.loads((PROJECT_ROOT / "frontend" / "package-lock.json").read_text(encoding="utf-8"))
    assert lock_pkg["version"] == APP_VERSION
    assert lock_pkg["packages"][""]["version"] == APP_VERSION

    assert app.version == APP_VERSION
    h = (await client.get("/health")).json()
    assert h["version"] == APP_VERSION and h["schema_version"] == CURRENT_SCHEMA_VERSION


# ==================== G.4：密钥掩码、留空保原值、显式清空与覆盖检测 ====================

@pytest.mark.asyncio
async def test_p2_g4_settings_secret_masking_and_safe_roundtrip(p2_env, monkeypatch: pytest.MonkeyPatch):
    client, _ = p2_env
    headers = await _login_admin(client)

    fake_tmdb = "tmdb_synthetic_secret_987654"
    fake_cookie = "bid=synthetic_douban_cookie_abc123"
    fake_bgm = "bgm_synthetic_token_xyz789"
    fake_neo = "neo_synthetic_token_uvw456"
    fake_mf = "mf_live_synthetic_secret_112233"
    fake_emby = "emby_synthetic_secret_445566"
    fake_proxy = "http://proxyuser:proxypass123@127.0.0.1:7890"

    assert mask_secret_value(fake_tmdb) != fake_tmdb and "****" in mask_secret_value(fake_tmdb)
    assert "proxypass123" not in mask_proxy_url(fake_proxy) and "***:***@" in mask_proxy_url(fake_proxy)

    factory = get_session_factory()
    async with factory() as session:
        src = await get_setting_value(session, "sources_config")
        src["global_proxy"] = fake_proxy
        src["sources"]["tmdb"]["api_key"] = fake_tmdb
        src["sources"]["douban"]["cookie"] = fake_cookie
        src["sources"]["bangumi"]["access_token"] = fake_bgm
        src["sources"]["neodb"]["access_token"] = fake_neo
        await set_setting_value(session, "sources_config", src)

        rt = await get_setting_value(session, "runtime_config")
        rt["public_base_url"] = "http://legacy-db.local:8000"
        rt["mediaflow"]["enabled"] = True
        rt["mediaflow"]["base_url"] = "http://127.0.0.1:18080"
        rt["mediaflow"]["api_key"] = fake_mf
        rt["emby"]["enabled"] = True
        rt["emby"]["base_url"] = "http://127.0.0.1:8096"
        rt["emby"]["api_key"] = fake_emby
        await set_setting_value(session, "runtime_config", rt)
        await session.commit()

    # 1. GET /api/admin/settings 绝不返回任何明文密钥或代理口令
    r_get = await client.get("/api/admin/settings", headers=headers)
    assert r_get.status_code == 200
    raw_text = r_get.text
    for secret in (fake_tmdb, fake_cookie, fake_bgm, fake_neo, fake_mf, fake_emby, "proxypass123"):
        assert secret not in raw_text, f"响应泄露了明文凭据: {secret}"

    body = r_get.json()
    assert body["sources_config"]["sources"]["tmdb"]["api_key_configured"] is True
    assert body["runtime_config"]["mediaflow"]["api_key_configured"] is True
    assert body["runtime_config"]["emby"]["api_key_configured"] is True
    assert body["effective_sources"]["public_base_url"]["db_override"] is True

    # 2. 原样回传掩码值 + 置空部分密钥，保存后原密钥全部保留且不写入 *_configured 冗余键
    src_put = body["sources_config"]
    src_put["sources"]["tmdb"]["api_key"] = ""  # 留空保持原值
    src_put["sources"]["tmdb"]["rate_per_sec"] = 25.0
    assert (await client.put("/api/admin/settings/sources", headers=headers, json=src_put)).status_code == 200

    rt_put = body["runtime_config"]
    rt_put["mediaflow"]["api_key"] = ""  # 留空保持原值
    rt_put["scheduler"]["airing_interval_hours"] = 4
    assert (await client.put("/api/admin/settings/runtime", headers=headers, json=rt_put)).status_code == 200

    async with factory() as session:
        src_saved = await get_setting_value(session, "sources_config")
        assert src_saved["global_proxy"] == fake_proxy
        assert src_saved["sources"]["tmdb"]["api_key"] == fake_tmdb
        assert src_saved["sources"]["douban"]["cookie"] == fake_cookie
        assert src_saved["sources"]["bangumi"]["access_token"] == fake_bgm
        assert src_saved["sources"]["neodb"]["access_token"] == fake_neo
        assert "api_key_configured" not in src_saved["sources"]["tmdb"]

        rt_saved = await get_setting_value(session, "runtime_config")
        assert rt_saved["mediaflow"]["api_key"] == fake_mf
        assert rt_saved["emby"]["api_key"] == fake_emby
        assert rt_saved["scheduler"]["airing_interval_hours"] == 4
        assert "api_key_configured" not in rt_saved["mediaflow"]

    # 3. 显式 clear_secrets 清空指定密钥，不影响其他密钥
    rt_clear = dict(rt_put)
    rt_clear["clear_secrets"] = ["mediaflow.api_key"]
    assert (await client.put("/api/admin/settings/runtime", headers=headers, json=rt_clear)).status_code == 200
    async with factory() as session:
        rt_after = await get_setting_value(session, "runtime_config")
        assert rt_after["mediaflow"]["api_key"] == ""
        assert rt_after["emby"]["api_key"] == fake_emby

    # 4. 非敏感生效配置与 DB 覆盖定向同步（H4）
    eff = (await client.get("/api/admin/config/effective", headers=headers)).json()
    assert eff["db_override_detected"] is True
    assert eff["public_base_url"] == "http://legacy-db.local:8000"

    ins = await inspect_effective_config()
    assert ins["db_override_detected"] is True
    sync_res = await sync_runtime_public_base_url("https://mediadb.example.com/", apply=True)
    assert sync_res["mode"] == "applied" and sync_res["new_public_base_url"] == "https://mediadb.example.com"
    async with factory() as session:
        rt_final = await get_setting_value(session, "runtime_config")
        assert rt_final["public_base_url"] == "https://mediadb.example.com"
        assert rt_final["emby"]["api_key"] == fake_emby  # 保留其他后台配置


# ==================== G.3 / H3.3：/readyz 就绪探针、角色拆分、安全检查、对账与锁 ====================

@pytest.mark.asyncio
async def test_p2_g3_readyz_roles_audit_and_leader_lock(p2_env, monkeypatch: pytest.MonkeyPatch):
    client, _ = p2_env

    # 1. /readyz 正常返回 200 并真实探测数据库与结构版本
    r_ok = await client.get("/readyz")
    assert r_ok.status_code == 200, r_ok.text
    rj = r_ok.json()
    assert rj["status"] == "ready"
    assert rj["checks"]["database"]["ok"] is True
    assert rj["checks"]["database"]["applied_schema_version"] == CURRENT_SCHEMA_VERSION

    # 2. 数据库故障时 /readyz 必须返回 503
    from app import main as main_mod

    def _broken_factory():
        raise RuntimeError("db unavailable")

    monkeypatch.setattr(main_mod, "get_session_factory", _broken_factory)
    r_fail = await client.get("/readyz")
    assert r_fail.status_code == 503
    assert r_fail.json()["status"] == "not_ready"
    assert r_fail.json()["checks"]["database"]["ok"] is False
    monkeypatch.setattr(main_mod, "get_session_factory", get_session_factory)

    # 3. APP_ROLE 角色拆分规则验证（含蓝绿 candidate 模式）
    s_cand = Settings(app_role="candidate", enable_workers=True, enable_scheduler=True, auto_migrate=True)
    assert s_cand.effective_auto_migrate is False
    assert s_cand.effective_enable_workers is False
    assert s_cand.effective_enable_scheduler is False

    s_api = Settings(app_role="api", enable_workers=True, enable_scheduler=True)
    assert s_api.effective_enable_workers is False and s_api.effective_enable_scheduler is False

    s_worker = Settings(app_role="worker", enable_workers=False, enable_scheduler=True)
    assert s_worker.effective_enable_workers is True and s_worker.effective_enable_scheduler is False

    s_sched = Settings(app_role="scheduler", enable_workers=True, enable_scheduler=False)
    assert s_sched.effective_enable_workers is False and s_sched.effective_enable_scheduler is True

    # 生产安全基线告警
    s_prod_weak = Settings(env_mode="production")
    assert len(s_prod_weak.production_security_warnings()) == 3
    s_prod_strong = Settings(
        env_mode="production",
        admin_password="strong_synthetic_pwd",
        secret_key="strong_synthetic_secret_key",
        default_api_key="md_live_synthetic_key",
    )
    assert s_prod_strong.production_security_warnings() == []

    # 4. 跨引擎全库对账摘要（audit_database）
    headers = await _login_admin(client)
    assert (await client.post("/api/admin/demo/load", headers=headers)).status_code == 200
    audit = await audit_database()
    assert audit["counts"]["works"] == 4
    assert audit["change_cursor_seq"] >= 4
    assert len(audit["work_keys_version_sha256"]) == 64
    assert audit["posters"]["missing_work_posters"] == 0

    # 5. MemoryTTLCache 跨事件循环锁安全 & ping_backend
    c = MemoryTTLCache()
    await c.set("k1", {"v": 1}, ttl_seconds=60)
    assert await c.get("k1") == {"v": 1}
    ping_ok, backend_name = await c.ping_backend()
    assert ping_ok is True and backend_name == "memory_lru"

    def _other_loop():
        async def _inner():
            await c.set("k2", 2, ttl_seconds=60)
            return await c.get("k2")
        return asyncio.run(_inner())

    assert await asyncio.to_thread(_other_loop) == 2

    # 6. 调度器分布式 Leader 锁冲突时安全跳过
    sched = PatrolScheduler()

    async def _held_lock(_session):
        return False, "redis", "other"

    monkeypatch.setattr(sched, "_try_acquire_leader_lock", _held_lock)
    res_skip = await sched.run_once()
    assert res_skip["skipped"] is True and res_skip["reason"] == "leader_lock_held"


# ==================== H：Docker 套件与 mediadb.sh 交付静态验收 ====================

def test_p2_h_docker_suite_and_mediadb_sh_integrity():
    required_files = [
        "Dockerfile",
        ".dockerignore",
        "docker-compose.yml",
        "docker-compose.prod.yml",
        ".env.production.example",
        "mediadb.sh",
        "doc/PRODUCTION_DEPLOYMENT.md",
        "backend/app/worker_main.py",
    ]
    for rel in required_files:
        p = PROJECT_ROOT / rel
        assert p.exists() and p.stat().st_size > 0, f"缺少工作包 H 交付文件: {rel}"

    # .env.production.example 不得包含开发默认凭据
    env_prod = (PROJECT_ROOT / ".env.production.example").read_text(encoding="utf-8")
    assert "md_dev_mediaflow_key_2026" not in env_prod
    assert "mediadb-admin" not in env_prod

    # mediadb.sh 必须为纯 LF 换行且包含完整 10 项菜单、flock、直连切换、脱敏日志、双模式回滚与游标提醒
    sh_bytes = (PROJECT_ROOT / "mediadb.sh").read_bytes()
    assert b"\r\n" not in sh_bytes, "mediadb.sh 必须使用 LF 换行符以适配 Ubuntu"
    sh_text = sh_bytes.decode("utf-8")
    assert sh_text.startswith("#!/usr/bin/env bash\n")
    for required_snippet in (
        "1. 🚀 首次安装 / 一键部署",
        "2. ⬆️  一键安全升级",
        "3. ⚙️  修改配置参数",
        "4. 🔄 重启服务",
        "5. ⏹️  停止服务",
        "6. 📋 查看实时日志",
        "7. 💾 手动备份数据库",
        "8. ⏪ 回滚到历史备份版本",
        "9. 🔍 查看详细状态与访问地址",
        "0. 🚪 退出",
        "flock -n",
        "direct_replace_api",
        "--resume) resume_direct",
        "--no-build --pull never --no-deps app-blue worker scheduler",
        "/readyz",
        "***REDACTED***",
        "仅回滚应用版本",
        "恢复历史数据库及匹配应用",
        "MediaFlow 游标对账",
    ):
        assert required_snippet in sh_text, f"mediadb.sh 缺少关键功能段: {required_snippet}"

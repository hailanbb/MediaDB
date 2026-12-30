from __future__ import annotations

from typing import Any

from sqlalchemy import DateTime, bindparam, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.security import hash_password
from app.db.models import (
    AdminUser,
    ApiKey,
    Base,
    ChangeStreamCursor,
    SchemaMigration,
    SystemSetting,
    WorkChangeLog,
    utcnow,
)
from app.db.session import get_engine, get_session_factory

ALLOWED_SOURCES = ("tmdb", "douban", "bangumi", "neodb")
LEGACY_SCHEMA_VERSION_01 = "20261220_01_p0_changelog_and_job_items"
LEGACY_SCHEMA_VERSION_02 = "20261220_02_r1_r2_r4_leases_and_heartbeats"
LEGACY_SCHEMA_VERSION_03 = "20261222_03_v126_gaps_scope_and_usage_batches"
LEGACY_SCHEMA_VERSION_04 = "20261222_04_v128_evidence_healing_and_emby_staged"
LEGACY_SCHEMA_VERSION_05 = "20261224_05_v1211_first_due_and_mediaflow_coop"
LEGACY_SCHEMA_VERSION_06 = "20261227_06_v1214_state_events_and_strict_verification"
CURRENT_SCHEMA_VERSION = "20261228_07_v1215_daily_opening_baseline_and_indices"
CURRENT_SCHEMA_DESCRIPTION = (
    "向前兼容增量升级：按日独立期初待复核基线与恢复事件计数、总览聚合核心复合索引"
)


def build_default_sources_config() -> dict[str, Any]:
    s = get_settings()
    return {
        "global_proxy": s.global_proxy,
        "sources": {
            "tmdb": {
                "enabled": True,
                "api_key": s.tmdb_api_key,
                "base_url": "https://api.themoviedb.org/3",
                "image_base_url": "https://image.tmdb.org/t/p",
                "proxy_mode": "global",
                "custom_proxy": "",
                "rate_per_sec": 30.0,
                "jitter_max_sec": 0.0,
                "cooldown_seconds": 60,
            },
            "douban": {
                "enabled": True,
                "cookie": s.douban_cookie,
                "prefer_neodb_offload": True,
                "enable_frodo_api": True,
                "enable_web_fallback": True,
                "proxy_mode": "custom" if s.douban_proxy else "direct",
                "custom_proxy": s.douban_proxy,
                "rate_per_sec": 0.2,
                "jitter_max_sec": 1.5,
                "cooldown_seconds": 900,
            },
            "bangumi": {
                "enabled": True,
                "access_token": s.bangumi_access_token,
                "base_url": "https://api.bgm.tv",
                "user_agent": "MediaDB/1.0 (https://github.com/mediadb)",
                "proxy_mode": "global",
                "custom_proxy": "",
                "rate_per_sec": 5.0,
                "jitter_max_sec": 0.1,
                "cooldown_seconds": 120,
            },
            "neodb": {
                "enabled": True,
                "access_token": s.neodb_access_token,
                "base_url": "https://neodb.social",
                "proxy_mode": "global",
                "custom_proxy": "",
                "rate_per_sec": 3.0,
                "jitter_max_sec": 0.15,
                "cooldown_seconds": 180,
            },
        },
    }


def build_default_runtime_config() -> dict[str, Any]:
    s = get_settings()
    return {
        "public_base_url": s.public_base_url.rstrip("/"),
        "mediaflow": {
            "enabled": bool(s.mediaflow_url),
            "base_url": s.mediaflow_url.rstrip("/") if s.mediaflow_url else "",
            "api_key": s.mediaflow_api_key,
            "search_endpoint": "/api/open/v1/pt/search",
            "site_policy": "mp_default",
            "timeout_seconds": 25,
            "mapping_mode": "off",
            "mapping_endpoint": "/api/open/v1/metadata/cache/lookup",
            "mapping_sample_percent": 5,
            "mapping_allow_movie": False,
            "mapping_timeout_seconds": 5,
        },
        "emby": {
            "enabled": bool(s.emby_url and s.emby_api_key),
            "base_url": s.emby_url.rstrip("/") if s.emby_url else "",
            "api_key": s.emby_api_key,
            "selected_library_ids": [],
            "resolve_imdb_fallback": True,
            "auto_sync_enabled": False,
            "auto_sync_interval_hours": 12,
            "staged_batch_enabled": True,
            "batch_release_limit": 100,
            "pause_new_batches": False,
            "staged_reeval_mode": "suggest_only",
            "staged_reeval_interval_minutes": 30,
            "approved_pilot_stage_cap": 20,
            "post_release_observe_hours": 24,
            "daily_release_cap": 40,
        },
        "scheduler": {
            "enabled": s.enable_scheduler,
            "auto_trending_enabled": False,
            "airing_interval_hours": 6,
            "recheck_interval_hours": 12,
            "upcoming_interval_hours": 12,
            "trending_interval_hours": 12,
            "ended_refresh_days": 45,
            "patrol_batch_limit": 50,
            "targeted_ingest_mode": "observe",
            "targeted_ingest_sample_percent": 100,
            "tmdb_history_season_mode": "inherit",
            "tmdb_history_season_percent": 0,
            "pt_adjudication_mode": "active",
            "queue_fair_wake_enabled": True,
            "douban_subresource_reuse_days": 7,
            "douban_airing_subresource_reuse_days": 3,
            "douban_rating_reuse_hours": 24,
            "recheck_stagger_max_minutes": 60,
            "douban_search_ramp_duration_seconds": 600,
            "douban_search_ramp_interval_seconds": 120,
            "protection_defer_max_minutes": 120,
            "freshness_floor_quota": 2,
            "freshness_floor_min_age_seconds": 1800,
        },
        "fusion": {
            "short_drama_max_minutes": 20,
        },
    }


async def get_setting_value(session: AsyncSession, key: str, default: Any = None) -> Any:
    row = await session.get(SystemSetting, key)
    return row.value if row is not None else default


async def set_setting_value(session: AsyncSession, key: str, value: Any) -> SystemSetting:
    row = await session.get(SystemSetting, key)
    if row is None:
        row = SystemSetting(key=key, value=value)
        session.add(row)
    else:
        row.value = value
    await session.flush()
    return row


async def apply_rate_policies_from_db(session: AsyncSession) -> int:
    cfg = await get_setting_value(session, "sources_config")
    rev_raw = await get_setting_value(session, "sources_config_revision")
    revision = int(rev_raw.get("revision", 1)) if isinstance(rev_raw, dict) else 1
    if not isinstance(cfg, dict):
        rate_circuit_manager.set_applied_sources_revision(revision)
        return revision
    sources = cfg.get("sources", {})
    for source_name, scfg in sources.items():
        if source_name in ALLOWED_SOURCES and isinstance(scfg, dict):
            rate_circuit_manager.update_policy(
                source_name,
                rate_per_sec=scfg.get("rate_per_sec"),
                jitter_max_sec=scfg.get("jitter_max_sec"),
                cooldown_seconds=scfg.get("cooldown_seconds"),
            )
    rate_circuit_manager.set_applied_sources_revision(revision)
    return revision


async def _has_applied_schema_version(conn: Any, is_sqlite: bool, version: str) -> bool:
    if is_sqlite:
        tbl = (
            await conn.execute(
                text("SELECT name FROM sqlite_master WHERE type='table' AND name='schema_migrations'")
            )
        ).fetchone()
        if not tbl:
            return False
    else:
        tbl = (
            await conn.execute(
                text("SELECT to_regclass('public.schema_migrations')")
            )
        ).scalar()
        if not tbl:
            return False

    row = (
        await conn.execute(
            text("SELECT version FROM schema_migrations WHERE version = :v"),
            {"v": version},
        )
    ).fetchone()
    return row is not None


async def _rebuild_legacy_sqlite_changelog_if_needed(conn: Any) -> bool:
    """无损重建旧版 SQLite work_change_log：脱离 works 外键级联删除、启用 AUTOINCREMENT 并保留 100% 历史记录"""
    tbl_sql_row = (
        await conn.execute(
            text("SELECT sql FROM sqlite_master WHERE type='table' AND name='work_change_log'")
        )
    ).fetchone()
    if not tbl_sql_row or not tbl_sql_row[0]:
        return False

    ddl_upper = str(tbl_sql_row[0]).upper()
    cols = {row[1] for row in (await conn.execute(text("PRAGMA table_info(work_change_log)"))).fetchall()}
    needs_rebuild = (
        "FOREIGN KEY" in ddl_upper
        or "AUTOINCREMENT" not in ddl_upper
        or "action" not in cols
        or "data_version" not in cols
    )
    if not needs_rebuild:
        return False

    await conn.execute(
        text(
            """
            CREATE TABLE work_change_log__new (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                work_id INTEGER,
                media_type VARCHAR(10) NOT NULL,
                tmdb_id INTEGER NOT NULL,
                action VARCHAR(20) NOT NULL DEFAULT 'upsert',
                data_version BIGINT,
                change_scope VARCHAR(32) NOT NULL DEFAULT 'metadata',
                summary TEXT NOT NULL DEFAULT '',
                changed_at DATETIME NOT NULL
            )
            """
        )
    )
    action_expr = "action" if "action" in cols else "CASE WHEN change_scope = 'deleted' THEN 'deleted' ELSE 'upsert' END"
    ver_expr = "data_version" if "data_version" in cols else "seq"
    await conn.execute(
        text(
            f"""
            INSERT INTO work_change_log__new (
                seq, work_id, media_type, tmdb_id, action, data_version, change_scope, summary, changed_at
            )
            SELECT seq, work_id, media_type, tmdb_id, {action_expr}, {ver_expr}, change_scope, summary, changed_at
            FROM work_change_log
            ORDER BY seq ASC
            """
        )
    )
    await conn.execute(text("DROP TABLE work_change_log"))
    await conn.execute(text("ALTER TABLE work_change_log__new RENAME TO work_change_log"))
    await conn.execute(text("CREATE INDEX IF NOT EXISTS idx_changelog_work ON work_change_log (work_id)"))
    await conn.execute(
        text("CREATE INDEX IF NOT EXISTS idx_changelog_media_tmdb ON work_change_log (media_type, tmdb_id)")
    )
    return True


async def apply_non_destructive_schema_upgrade(conn: Any, is_sqlite: bool) -> list[str]:
    """
    严格无损、版本化结构升级（绝不删旧表、绝不删旧列、绝不改写业务数据行）：
    - 仅创建缺失新表、追加缺失新列；
    - 仅无损重建旧版 work_change_log 以解除外键级联删除；
    - 写入版本记录后，后续日常启动将直接跳过所有 DDL。
    """
    actions: list[str] = []
    await conn.run_sync(Base.metadata.create_all)

    # (col_name, sqlite_ddl, pg_ddl) 显式按方言定义，杜绝把整数 DEFAULT 0 误替换为 DEFAULT FALSE
    additive_columns: dict[str, list[tuple[str, str, str]]] = {
        "works": [
            ("category_group", "VARCHAR(16) NOT NULL DEFAULT 'tv'", "VARCHAR(16) NOT NULL DEFAULT 'tv'"),
            ("sub_category", "VARCHAR(24) NOT NULL DEFAULT '其他'", "VARCHAR(24) NOT NULL DEFAULT '其他'"),
            ("needs_recheck", "BOOLEAN NOT NULL DEFAULT 0", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("adjudication_summary", "TEXT NOT NULL DEFAULT ''", "TEXT NOT NULL DEFAULT ''"),
            ("first_due_at", "DATETIME", "TIMESTAMPTZ"),
        ],
        "seasons": [
            ("adjudication_source", "VARCHAR(36) NOT NULL DEFAULT 'single_authority'", "VARCHAR(36) NOT NULL DEFAULT 'single_authority'"),
            ("pt_evidence", "JSON NOT NULL DEFAULT '{}'", "JSONB NOT NULL DEFAULT '{}'::jsonb"),
        ],
        "episodes": [
            ("episode_air_time_precision", "VARCHAR(16) NOT NULL DEFAULT 'date'", "VARCHAR(16) NOT NULL DEFAULT 'date'"),
        ],
        "people": [
            ("avatar_local_path", "TEXT", "TEXT"),
            ("douban_person_id", "VARCHAR(32)", "VARCHAR(32)"),
        ],
        "search_documents": [
            ("credits_text", "TEXT NOT NULL DEFAULT ''", "TEXT NOT NULL DEFAULT ''"),
        ],
        "ingest_jobs": [
            ("job_kind", "VARCHAR(24) NOT NULL DEFAULT 'user_batch'", "VARCHAR(24) NOT NULL DEFAULT 'user_batch'"),
            ("source_format", "VARCHAR(24) NOT NULL DEFAULT 'text'", "VARCHAR(24) NOT NULL DEFAULT 'text'"),
            ("priority", "VARCHAR(16) NOT NULL DEFAULT 'bulk'", "VARCHAR(16) NOT NULL DEFAULT 'bulk'"),
            ("submitted_count", "INTEGER NOT NULL DEFAULT 0", "INTEGER NOT NULL DEFAULT 0"),
            ("duplicate_count", "INTEGER NOT NULL DEFAULT 0", "INTEGER NOT NULL DEFAULT 0"),
            ("skipped_count", "INTEGER NOT NULL DEFAULT 0", "INTEGER NOT NULL DEFAULT 0"),
            ("partial_count", "INTEGER NOT NULL DEFAULT 0", "INTEGER NOT NULL DEFAULT 0"),
            ("needs_reconciliation", "BOOLEAN NOT NULL DEFAULT 0", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("updated_at", "DATETIME", "TIMESTAMPTZ"),
        ],
        "ingest_job_items": [
            ("lease_generation", "INTEGER NOT NULL DEFAULT 0", "INTEGER NOT NULL DEFAULT 0"),
            ("claimed_at", "DATETIME", "TIMESTAMPTZ"),
            ("source_origin", "VARCHAR(32) NOT NULL DEFAULT 'batch_import'", "VARCHAR(32) NOT NULL DEFAULT 'batch_import'"),
            ("target_scope", "JSON NOT NULL DEFAULT '{}'", "JSONB NOT NULL DEFAULT '{}'::jsonb"),
        ],
        "work_change_log": [
            ("action", "VARCHAR(20) NOT NULL DEFAULT 'upsert'", "VARCHAR(20) NOT NULL DEFAULT 'upsert'"),
            ("data_version", "BIGINT", "BIGINT"),
        ],
        "work_recheck_gaps": [
            ("evidence_json", "JSON NOT NULL DEFAULT '{}'", "JSONB NOT NULL DEFAULT '{}'::jsonb"),
            ("opened_at", "DATETIME", "TIMESTAMPTZ"),
        ],
        "daily_healing_stats": [
            ("opening_recheck_works", "INTEGER", "INTEGER"),
            ("opening_captured_at", "DATETIME", "TIMESTAMPTZ"),
            ("recovered_events_count", "BIGINT NOT NULL DEFAULT 0", "BIGINT NOT NULL DEFAULT 0"),
            ("first_entered_works", "BIGINT NOT NULL DEFAULT 0", "BIGINT NOT NULL DEFAULT 0"),
            ("reopened_works", "BIGINT NOT NULL DEFAULT 0", "BIGINT NOT NULL DEFAULT 0"),
            ("scope_delta_works", "BIGINT NOT NULL DEFAULT 0", "BIGINT NOT NULL DEFAULT 0"),
            ("stats_schema_version", "VARCHAR(24) NOT NULL DEFAULT 'v1.2.15'", "VARCHAR(24) NOT NULL DEFAULT 'v1.2.15'"),
        ],
    }

    for table_name, cols in additive_columns.items():
        if is_sqlite:
            res = await conn.execute(text(f"PRAGMA table_info({table_name})"))
            existing_cols = {row[1] for row in res.fetchall()}
            for col_name, sqlite_ddl, _pg_ddl in cols:
                if col_name not in existing_cols:
                    await conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {sqlite_ddl}"))
                    actions.append(f"ADD COLUMN {table_name}.{col_name}")
        else:
            for col_name, _sqlite_ddl, pg_ddl in cols:
                await conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {col_name} {pg_ddl}"))
                actions.append(f"ADD COLUMN IF NOT EXISTS {table_name}.{col_name}")

    if is_sqlite:
        rebuilt = await _rebuild_legacy_sqlite_changelog_if_needed(conn)
        if rebuilt:
            actions.append("REBUILD work_change_log (detach CASCADE FK + AUTOINCREMENT)")
    else:
        # PostgreSQL：若旧版 work_change_log 存在外键约束，安全移除约束并将 work_id 设为可空
        fk_rows = (
            await conn.execute(
                text(
                    """
                    SELECT conname FROM pg_constraint
                    WHERE conrelid = 'work_change_log'::regclass AND contype = 'f'
                    """
                )
            )
        ).fetchall()
        for (conname,) in fk_rows:
            await conn.execute(text(f'ALTER TABLE work_change_log DROP CONSTRAINT IF EXISTS "{conname}"'))
            actions.append(f"DROP CONSTRAINT work_change_log.{conname}")
        await conn.execute(text("ALTER TABLE work_change_log ALTER COLUMN work_id DROP NOT NULL"))

    await conn.execute(
        text(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_people_douban_id_uq "
            "ON people(douban_person_id) WHERE douban_person_id IS NOT NULL"
        )
    )
    # v1.2.15 P1-B：总览高热聚合查询覆盖索引（无损幂等 IF NOT EXISTS）
    for idx_ddl in (
        "CREATE INDEX IF NOT EXISTS idx_wrg_work_status_rkind ON work_recheck_gaps(work_id, status, resource_kind)",
        "CREATE INDEX IF NOT EXISTS idx_seasons_work_snum_adj ON seasons(work_id, season_number, adjudication_source)",
        "CREATE INDEX IF NOT EXISTS idx_snaps_work_src_snum ON source_snapshots(work_id, source, season_number)",
        "CREATE INDEX IF NOT EXISTS idx_iji_status_target ON ingest_job_items(status, media_type, tmdb_id)",
        "CREATE INDEX IF NOT EXISTS idx_works_demo_recheck_cat ON works(is_demo, needs_recheck, category_group)",
    ):
        await conn.execute(text(idx_ddl))

    # 初始化或对齐全局单调游标水位（不覆盖更大的已发布序号；显式使用带时区 datetime 绑定兼容 asyncpg/PG17）
    max_seq = int((await conn.execute(text("SELECT COALESCE(MAX(seq), 0) FROM work_change_log"))).scalar() or 0)
    cur_row = (await conn.execute(text("SELECT last_seq FROM change_stream_cursor WHERE id = 1"))).fetchone()
    now_dt = utcnow()
    ts_bind = bindparam("ts", type_=DateTime(timezone=True))
    if cur_row is None:
        stmt = text(
            "INSERT INTO change_stream_cursor (id, last_seq, purged_before_seq, updated_at) "
            "VALUES (1, :last_seq, 0, :ts)"
        ).bindparams(ts_bind)
        await conn.execute(stmt, {"last_seq": max_seq, "ts": now_dt})
        actions.append(f"INIT change_stream_cursor(last_seq={max_seq})")
    elif int(cur_row[0]) < max_seq:
        stmt = text(
            "UPDATE change_stream_cursor SET last_seq = :last_seq, updated_at = :ts WHERE id = 1"
        ).bindparams(ts_bind)
        await conn.execute(stmt, {"last_seq": max_seq, "ts": now_dt})
        actions.append(f"SYNC change_stream_cursor(last_seq={max_seq})")

    if not await _has_applied_schema_version(conn, is_sqlite, CURRENT_SCHEMA_VERSION):
        stmt = text(
            "INSERT INTO schema_migrations (version, description, applied_at) "
            "VALUES (:v, :d, :ts)"
        ).bindparams(ts_bind)
        await conn.execute(stmt, {"v": CURRENT_SCHEMA_VERSION, "d": CURRENT_SCHEMA_DESCRIPTION, "ts": now_dt})
        actions.append(f"RECORD schema_migrations({CURRENT_SCHEMA_VERSION})")

    return actions


async def init_database(*, auto_migrate: bool | None = None, read_only_check: bool | None = None) -> dict[str, Any]:
    """
    轻量级日常启动初始化：
    - 仅校验版本与必要依赖；若数据库尚未升级且允许自动迁移，仅执行无损结构升级；
    - 候选预热角色 (candidate) 或 read_only_check=True 时严格只读检验版本并加载限流策略，绝不执行 DDL 或补写默认数据；
    - 严禁在日常启动中删旧表、删旧列、全量归并人物、全量回填分类或清理历史数据；
    - 连续两次普通启动对所有业务表零改写、零全表维护。
    """
    settings = get_settings()
    settings.ensure_dirs()
    is_read_only = (settings.normalized_app_role == "candidate") if read_only_check is None else bool(read_only_check)
    effective_auto_migrate = False if is_read_only else (settings.auto_migrate if auto_migrate is None else auto_migrate)

    engine = get_engine()
    schema_actions: list[str] = []
    async with engine.begin() as conn:
        already_current = await _has_applied_schema_version(conn, settings.is_sqlite, CURRENT_SCHEMA_VERSION)
        if not already_current:
            if not effective_auto_migrate:
                raise RuntimeError(
                    f"数据库结构版本未达标（期望 {CURRENT_SCHEMA_VERSION}），"
                    "请先运行 `python -m app.db.maintenance migrate-schema --apply` 完成版本化迁移。"
                )
            schema_actions = await apply_non_destructive_schema_upgrade(conn, settings.is_sqlite)

    seeded_keys: list[str] = []
    factory = get_session_factory()
    async with factory() as session:
        if is_read_only:
            await apply_rate_policies_from_db(session)
            return {
                "schema_version": CURRENT_SCHEMA_VERSION,
                "schema_actions": schema_actions,
                "seeded": seeded_keys,
                "read_only_check": True,
            }
        changed = False

        # 1. 仅首次初始化写入默认管理员账号
        existing_admin = await session.scalar(select(AdminUser.id).limit(1))
        if existing_admin is None:
            session.add(
                AdminUser(
                    username=settings.admin_username,
                    password_hash=hash_password(settings.admin_password),
                )
            )
            seeded_keys.append("admin_user")
            changed = True

        # 2. 仅首次初始化写入默认下游 API Key
        existing_key = await session.scalar(select(ApiKey.id).limit(1))
        if existing_key is None:
            session.add(
                ApiKey(
                    name="MediaFlow 默认 API Key",
                    key_value=settings.default_api_key,
                    scopes=["v1"],
                    is_active=True,
                )
            )
            seeded_keys.append("default_api_key")
            changed = True

        # 3. 仅首次或缺少核心源键时初始化 sources_config（已完备时不重复写入）
        src_row = await session.get(SystemSetting, "sources_config")
        if src_row is None:
            session.add(SystemSetting(key="sources_config", value=build_default_sources_config()))
            seeded_keys.append("sources_config")
            changed = True
        elif isinstance(src_row.value, dict):
            old_sources = src_row.value.get("sources")
            if not isinstance(old_sources, dict) or any(k not in old_sources for k in ALLOWED_SOURCES):
                default_src_cfg = build_default_sources_config()
                merged_sources = {
                    k: {**default_src_cfg["sources"][k], **(old_sources.get(k) or {})}
                    for k in ALLOWED_SOURCES
                } if isinstance(old_sources, dict) else default_src_cfg["sources"]
                src_row.value = {
                    "global_proxy": src_row.value.get("global_proxy", default_src_cfg["global_proxy"]),
                    "sources": merged_sources,
                }
                seeded_keys.append("sources_config_merged")
                changed = True

        # 4. 仅首次或缺少顶层配置段时初始化 runtime_config（已完备时不重复写入）
        rt_row = await session.get(SystemSetting, "runtime_config")
        if rt_row is None:
            session.add(SystemSetting(key="runtime_config", value=build_default_runtime_config()))
            seeded_keys.append("runtime_config")
            changed = True
        elif isinstance(rt_row.value, dict):
            required_sections = ("public_base_url", "mediaflow", "emby", "scheduler", "fusion")
            if any(sec not in rt_row.value for sec in required_sections):
                default_rt_cfg = build_default_runtime_config()
                old_rt = dict(rt_row.value)
                merged_mf = {**default_rt_cfg["mediaflow"], **(old_rt.get("mediaflow") or {})}
                if merged_mf.get("search_endpoint") == "/api/v1/pt/search":
                    merged_mf["search_endpoint"] = "/api/open/v1/pt/search"
                rt_row.value = {
                    "public_base_url": old_rt.get("public_base_url") or default_rt_cfg["public_base_url"],
                    "mediaflow": merged_mf,
                    "emby": {**default_rt_cfg["emby"], **(old_rt.get("emby") or {})},
                    "scheduler": {**default_rt_cfg["scheduler"], **(old_rt.get("scheduler") or {})},
                    "fusion": {
                        "short_drama_max_minutes": int(
                            (old_rt.get("fusion") or {}).get("short_drama_max_minutes", 20)
                        ),
                    },
                }
                seeded_keys.append("runtime_config_merged")
                changed = True

        # 5. 确保单调变更游标单行记录存在（缺失时才写入）
        cursor = await session.get(ChangeStreamCursor, 1)
        if cursor is None:
            max_seq = int(await session.scalar(select(func.max(WorkChangeLog.seq))) or 0)
            session.add(ChangeStreamCursor(id=1, last_seq=max_seq, purged_before_seq=0, updated_at=utcnow()))
            seeded_keys.append("change_stream_cursor")
            changed = True

        if changed:
            await session.commit()

        await apply_rate_policies_from_db(session)

    return {
        "schema_version": CURRENT_SCHEMA_VERSION,
        "schema_actions": schema_actions,
        "seeded": seeded_keys,
    }

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from typing import Any
from urllib.parse import unquote, urlsplit, urlunsplit

from sqlalchemy import delete, func, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_settings
from app.core.security import mask_proxy_url
from app.core.taxonomy import apply_work_classification
from app.core.text_utils import contains_japanese_kana, to_simplified
from app.db.init_db import (
    CURRENT_SCHEMA_VERSION,
    LEGACY_SCHEMA_VERSION_01,
    LEGACY_SCHEMA_VERSION_02,
    LEGACY_SCHEMA_VERSION_03,
    apply_non_destructive_schema_upgrade,
    build_default_runtime_config,
    build_default_sources_config,
    get_setting_value,
    set_setting_value,
)
from app.db.models import (
    ChangeStreamCursor,
    Episode,
    ExternalLink,
    IngestJob,
    Person,
    SchemaMigration,
    Season,
    SourceSnapshot,
    SystemSetting,
    Work,
    WorkChangeLog,
    WorkCredit,
)
from app.db.session import close_engine, get_engine, get_session_factory
from app.services.poster_storage import resolve_local_poster_file

LEGACY_TABLES = ("conflict_tickets", "discovery_staging")
LEGACY_COLUMNS: dict[str, list[str]] = {
    "works": ["review_status", "backdrop_source_url", "clearlogo_source_url", "landscape_source_url"],
    "seasons": ["review_status", "alt_total_episodes", "season_poster_local_path", "season_poster_source_url"],
    "episodes": [
        "episode_still_source_url",
        "airs_before_season",
        "airs_before_episode",
        "airs_after_season",
        "absolute_number",
    ],
    "work_credits": ["role_avatar_url"],
}
_JP_SHINJITAI = str.maketrans(
    {"沢": "泽", "辺": "边", "瀬": "濑", "斎": "斋", "斉": "齐", "栄": "荣", "塩": "盐", "児": "儿", "髙": "高", "﨑": "崎"}
)


def resolve_sqlite_db_path(database_url: str | None = None) -> Path:
    settings = get_settings()
    url = database_url or settings.resolved_database_url
    if not url.startswith("sqlite"):
        raise ValueError("当前工具仅针对 SQLite 数据库路径解析；PostgreSQL 请使用 pg_dump/pg_restore 流程。")
    for prefix in ("sqlite+aiosqlite:///", "sqlite:///"):
        if url.startswith(prefix):
            raw = unquote(url.removeprefix(prefix))
            return Path(raw).resolve()
    raise ValueError(f"无法解析 SQLite 数据库 URL: {url}")


def _hash_rows(rows: list[Any]) -> str:
    encoded = json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def collect_sqlite_audit_snapshot(db_path: Path, posters_dir: Path | None = None) -> dict[str, Any]:
    """收集用于备份恢复对账的完整实体指纹：作品、季、集、外部绑定、字段锁、人物关联、变更游标与海报清单"""
    conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
    try:
        cur = conn.cursor()
        integrity = cur.execute("PRAGMA integrity_check").fetchone()

        def _table_exists(name: str) -> bool:
            return cur.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
            ).fetchone() is not None

        works_rows = (
            cur.execute(
                "SELECT id, media_type, tmdb_id, category_group, sub_category, title, data_version, field_locks, poster_local_path "
                "FROM works ORDER BY id ASC"
            ).fetchall()
            if _table_exists("works")
            else []
        )
        seasons_rows = (
            cur.execute(
                "SELECT id, work_id, season_number, total_episodes, season_broadcast_status, field_locks "
                "FROM seasons ORDER BY id ASC"
            ).fetchall()
            if _table_exists("seasons")
            else []
        )
        episodes_rows = (
            cur.execute(
                "SELECT id, work_id, season_number, episode_number, is_regular, episode_type, field_locks "
                "FROM episodes ORDER BY id ASC"
            ).fetchall()
            if _table_exists("episodes")
            else []
        )
        ext_rows = (
            cur.execute(
                "SELECT id, work_id, season_number, source, external_id, is_locked "
                "FROM external_links ORDER BY id ASC"
            ).fetchall()
            if _table_exists("external_links")
            else []
        )
        people_rows = (
            cur.execute(
                "SELECT id, tmdb_person_id, bangumi_person_id, douban_person_id, name, avatar_local_path "
                "FROM people ORDER BY id ASC"
            ).fetchall()
            if _table_exists("people")
            else []
        )
        credits_rows = (
            cur.execute(
                "SELECT id, work_id, person_id, credit_type, role_name, display_order "
                "FROM work_credits ORDER BY id ASC"
            ).fetchall()
            if _table_exists("work_credits")
            else []
        )

        cursor_state: dict[str, Any] = {"last_seq": 0, "purged_before_seq": 0, "log_count": 0, "max_log_seq": 0}
        if _table_exists("change_stream_cursor"):
            c_row = cur.execute("SELECT last_seq, purged_before_seq FROM change_stream_cursor WHERE id = 1").fetchone()
            if c_row:
                cursor_state["last_seq"] = int(c_row[0])
                cursor_state["purged_before_seq"] = int(c_row[1])
        if _table_exists("work_change_log"):
            log_stat = cur.execute("SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM work_change_log").fetchone()
            if log_stat:
                cursor_state["log_count"] = int(log_stat[0])
                cursor_state["max_log_seq"] = int(log_stat[1])

        schema_ver = ""
        if _table_exists("schema_migrations"):
            s_row = cur.execute("SELECT version FROM schema_migrations ORDER BY applied_at DESC LIMIT 1").fetchone()
            if s_row and s_row[0]:
                schema_ver = str(s_row[0])
        max_data_version = max((int(r[6] or 0) for r in works_rows), default=0)

        work_locks = [(r[0], r[7]) for r in works_rows if r[7] and str(r[7]) not in ("{}", "null")]
        season_locks = [(r[0], r[5]) for r in seasons_rows if r[5] and str(r[5]) not in ("{}", "null")]
        ep_locks = [(r[0], r[6]) for r in episodes_rows if r[6] and str(r[6]) not in ("{}", "null")]

        posters_manifest: list[dict[str, Any]] = []
        if posters_dir and posters_dir.exists():
            for p in sorted(posters_dir.rglob("*")):
                if p.is_file():
                    rel = p.relative_to(posters_dir).as_posix()
                    posters_manifest.append({"path": rel, "size": p.stat().st_size})

        return {
            "integrity_ok": bool(integrity and str(integrity[0]).lower() == "ok"),
            "schema_version": schema_ver,
            "max_data_version": max_data_version,
            "counts": {
                "works": len(works_rows),
                "seasons": len(seasons_rows),
                "episodes": len(episodes_rows),
                "external_links": len(ext_rows),
                "people": len(people_rows),
                "work_credits": len(credits_rows),
                "work_field_locks": len(work_locks),
                "season_field_locks": len(season_locks),
                "episode_field_locks": len(ep_locks),
                "poster_files": len(posters_manifest),
            },
            "checksums": {
                "works": _hash_rows([list(r) for r in works_rows]),
                "seasons": _hash_rows([list(r) for r in seasons_rows]),
                "episodes": _hash_rows([list(r) for r in episodes_rows]),
                "external_links": _hash_rows([list(r) for r in ext_rows]),
                "field_locks": _hash_rows([work_locks, season_locks, ep_locks]),
                "people": _hash_rows([list(r) for r in people_rows]),
                "work_credits": _hash_rows([list(r) for r in credits_rows]),
                "posters": _hash_rows(posters_manifest),
            },
            "change_cursor": cursor_state,
            "posters_manifest": posters_manifest,
        }
    finally:
        conn.close()


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _compatible_schema_versions() -> set[str]:
    return {
        CURRENT_SCHEMA_VERSION,
        LEGACY_SCHEMA_VERSION_03,
        LEGACY_SCHEMA_VERSION_02,
        LEGACY_SCHEMA_VERSION_01,
    }


def create_online_sqlite_backup(
    *,
    source_db_path: Path | None = None,
    backup_path: Path | None = None,
    posters_dir: Path | None = None,
    note: str = "",
) -> dict[str, Any]:
    """使用 SQLite 在线备份 API 生成一致性副本并从同一恢复点原子写入脱敏校验清单"""
    settings = get_settings()
    src_db = (source_db_path or resolve_sqlite_db_path()).resolve()
    if not src_db.exists():
        raise FileNotFoundError(f"源数据库不存在: {src_db}")

    p_dir = (posters_dir or settings.posters_dir).resolve()
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dst_db = (backup_path or (settings.backups_dir / f"mediadb_backup_{ts}.db")).resolve()
    dst_db.parent.mkdir(parents=True, exist_ok=True)
    tmp_db = dst_db.with_suffix(dst_db.suffix + ".tmp")

    src_conn = sqlite3.connect(str(src_db), timeout=30.0)
    dst_conn = sqlite3.connect(str(tmp_db))
    try:
        src_conn.backup(dst_conn)
        dst_conn.commit()
    finally:
        dst_conn.close()
        src_conn.close()

    if not tmp_db.exists() or tmp_db.stat().st_size <= 0:
        raise RuntimeError(f"SQLite 备份产物异常（空文件或未写入）: {tmp_db}")

    shutil.move(str(tmp_db), str(dst_db))
    if not dst_db.exists() or dst_db.stat().st_size <= 0:
        raise RuntimeError(f"备份文件落盘移动失败: {dst_db}")

    file_sha256 = _sha256_file(dst_db)
    audit = collect_sqlite_audit_snapshot(dst_db, posters_dir=p_dir)
    if not audit["integrity_ok"]:
        raise RuntimeError(f"刚生成的 SQLite 备份完整性校验失败: {dst_db}")

    manifest = {
        "ok": True,
        "db_mode": "sqlite_wal",
        "backup_file": str(dst_db),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "schema_version": audit["schema_version"] or CURRENT_SCHEMA_VERSION,
        "max_data_version": audit["max_data_version"],
        "note": note,
        "db_size_bytes": dst_db.stat().st_size,
        "db_sha256": file_sha256,
        "integrity_ok": audit["integrity_ok"],
        "counts": audit["counts"],
        "checksums": audit["checksums"],
        "change_cursor": audit["change_cursor"],
    }
    manifest_path = dst_db.with_suffix(dst_db.suffix + ".manifest.json")
    manifest_tmp = manifest_path.with_suffix(".json.tmp")
    manifest_tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    shutil.move(str(manifest_tmp), str(manifest_path))
    return {**manifest, "manifest_file": str(manifest_path)}


def verify_sqlite_backup_self(
    backup_db_path: Path,
    *,
    manifest_path: Path | None = None,
    require_manifest: bool = True,
) -> dict[str, Any]:
    """
    R6 备份自检（对照同一恢复点 manifest，绝不因为线上库后续有新写入而误判历史备份无效）：
    - 校验文件存在、大小、SHA-256、manifest 合法性；
    - 在隔离临时目录用 sqlite3.backup 恢复副本并核对 PRAGMA integrity_check、表计数、表校验和与游标。
    """
    bkp_db = backup_db_path.resolve()
    m_path = (manifest_path or bkp_db.with_suffix(bkp_db.suffix + ".manifest.json")).resolve()
    errors: list[str] = []
    diffs: dict[str, Any] = {}

    if not bkp_db.exists() or not bkp_db.is_file() or bkp_db.stat().st_size <= 0:
        return {
            "ok": False,
            "mode": "backup_self_check",
            "backup_file": str(bkp_db),
            "integrity_ok": False,
            "sha256_ok": False,
            "manifest_ok": False,
            "errors": [f"备份文件不存在或为空: {bkp_db}"],
            "diffs": {},
        }

    manifest: dict[str, Any] | None = None
    manifest_ok = False
    sha256_ok = False
    actual_size = bkp_db.stat().st_size
    actual_sha256 = _sha256_file(bkp_db)

    if m_path.exists() and m_path.is_file():
        try:
            loaded = json.loads(m_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and loaded.get("db_sha256") and isinstance(loaded.get("counts"), dict):
                manifest = loaded
                manifest_ok = True
            else:
                errors.append(f"清单缺少必要校验字段(db_sha256/counts): {m_path}")
        except Exception as exc:
            errors.append(f"无法解析备份清单 JSON: {exc}")
    elif require_manifest:
        errors.append(f"缺少同恢复点校验清单: {m_path}")

    if manifest is not None:
        exp_sha = str(manifest.get("db_sha256") or "")
        exp_size = manifest.get("db_size_bytes")
        sha256_ok = bool(exp_sha and exp_sha == actual_sha256)
        if not sha256_ok:
            errors.append("备份文件 SHA-256 与清单不一致（文件可能损坏或被篡改）")
            diffs["db_sha256"] = {"manifest": exp_sha, "actual": actual_sha256}
        if exp_size is not None and int(exp_size) != actual_size:
            errors.append("备份文件大小与清单不一致")
            diffs["db_size_bytes"] = {"manifest": int(exp_size), "actual": actual_size}
    elif not require_manifest:
        sha256_ok = True

    restored_snap: dict[str, Any] | None = None
    try:
        with tempfile.TemporaryDirectory(prefix="mediadb_self_verify_") as td:
            restored_db = Path(td) / "restored.db"
            b_conn = sqlite3.connect(str(bkp_db))
            r_conn = sqlite3.connect(str(restored_db))
            try:
                b_conn.backup(r_conn)
                r_conn.commit()
            finally:
                r_conn.close()
                b_conn.close()
            restored_snap = collect_sqlite_audit_snapshot(restored_db, posters_dir=None)
    except Exception as exc:
        errors.append(f"隔离目录恢复 SQLite 失败: {exc}")

    integrity_ok = bool(restored_snap and restored_snap.get("integrity_ok"))
    if not integrity_ok:
        errors.append("隔离恢复库 PRAGMA integrity_check 未通过")

    if manifest is not None and restored_snap is not None:
        m_counts = manifest.get("counts") or {}
        for k, m_val in m_counts.items():
            if k == "poster_files":
                continue
            r_val = restored_snap["counts"].get(k)
            if int(m_val) != int(r_val if r_val is not None else -1):
                diffs[f"count.{k}"] = {"manifest": m_val, "restored": r_val}
        m_checksums = manifest.get("checksums") or {}
        for k, m_val in m_checksums.items():
            if k == "posters":
                continue
            r_val = restored_snap["checksums"].get(k)
            if str(m_val) != str(r_val):
                diffs[f"checksum.{k}"] = {"manifest": m_val, "restored": r_val}
        m_cursor = manifest.get("change_cursor")
        if isinstance(m_cursor, dict) and m_cursor != restored_snap["change_cursor"]:
            diffs["change_cursor"] = {"manifest": m_cursor, "restored": restored_snap["change_cursor"]}
        if diffs:
            errors.append("隔离恢复库业务快照与同恢复点清单存在差异")

    ok = bool(integrity_ok and sha256_ok and (manifest_ok or not require_manifest) and not diffs and not errors)
    return {
        "ok": ok,
        "mode": "backup_self_check",
        "backup_file": str(bkp_db),
        "manifest_file": str(m_path) if m_path.exists() else "",
        "integrity_ok": integrity_ok,
        "sha256_ok": sha256_ok,
        "manifest_ok": manifest_ok,
        "db_sha256": actual_sha256,
        "db_size_bytes": actual_size,
        "schema_version": (restored_snap or {}).get("schema_version") or (manifest or {}).get("schema_version", ""),
        "max_data_version": (restored_snap or {}).get("max_data_version", 0),
        "counts": (restored_snap or {}).get("counts", {}),
        "change_cursor": (restored_snap or {}).get("change_cursor", {}),
        "diffs": diffs,
        "errors": errors,
    }


def diff_sqlite_backup_vs_current(
    backup_db_path: Path,
    *,
    source_db_path: Path | None = None,
    posters_dir: Path | None = None,
    require_manifest: bool = True,
) -> dict[str, Any]:
    """
    R6 回滚差异对账：
    1. 先对目标历史备份做自检（损坏或缺失清单直接返回 ok=False）；
    2. 再比较目标备份与当前在线库的作品数、最大版本、人工锁与变更游标差异；
    3. 历史备份与当前库有新增写入差异属正常业务现象，只要备份有效且结构兼容即 ok=True 并明示差异。
    """
    settings = get_settings()
    src_db = (source_db_path or resolve_sqlite_db_path()).resolve()
    p_dir = (posters_dir or settings.posters_dir).resolve()
    self_check = verify_sqlite_backup_self(backup_db_path, require_manifest=require_manifest)
    if not self_check["ok"]:
        return {
            "ok": False,
            "mode": "rollback_diff",
            "backup_valid": False,
            "schema_compatible": False,
            "self_check": self_check,
            "errors": self_check["errors"],
        }

    current_snap = collect_sqlite_audit_snapshot(src_db, posters_dir=p_dir)
    bkp_counts = self_check["counts"]
    cur_counts = current_snap["counts"]
    bkp_seq = int((self_check.get("change_cursor") or {}).get("last_seq") or 0)
    cur_seq = int((current_snap.get("change_cursor") or {}).get("last_seq") or 0)
    bkp_ver = int(self_check.get("max_data_version") or 0)
    cur_ver = int(current_snap.get("max_data_version") or 0)
    bkp_schema = str(self_check.get("schema_version") or "")
    schema_compatible = (not bkp_schema) or (bkp_schema in _compatible_schema_versions())

    works_delta = int(cur_counts.get("works", 0)) - int(bkp_counts.get("works", 0))
    locks_cur = (
        int(cur_counts.get("work_field_locks", 0))
        + int(cur_counts.get("season_field_locks", 0))
        + int(cur_counts.get("episode_field_locks", 0))
    )
    locks_bkp = (
        int(bkp_counts.get("work_field_locks", 0))
        + int(bkp_counts.get("season_field_locks", 0))
        + int(bkp_counts.get("episode_field_locks", 0))
    )
    cursor_delta = cur_seq - bkp_seq
    has_diff = bool(works_delta != 0 or cur_ver != bkp_ver or locks_cur != locks_bkp or cursor_delta != 0)
    errors = [] if schema_compatible else [f"目标备份结构版本 {bkp_schema} 与当前程序({CURRENT_SCHEMA_VERSION})不兼容"]

    return {
        "ok": bool(self_check["ok"] and schema_compatible),
        "mode": "rollback_diff",
        "backup_valid": True,
        "schema_compatible": schema_compatible,
        "backup_schema_version": bkp_schema,
        "current_schema_version": current_snap.get("schema_version") or CURRENT_SCHEMA_VERSION,
        "has_diff": has_diff,
        "delta": {
            "works": works_delta,
            "current_works": int(cur_counts.get("works", 0)),
            "backup_works": int(bkp_counts.get("works", 0)),
            "max_data_version_delta": cur_ver - bkp_ver,
            "current_max_data_version": cur_ver,
            "backup_max_data_version": bkp_ver,
            "field_locks_delta": locks_cur - locks_bkp,
            "current_field_locks": locks_cur,
            "backup_field_locks": locks_bkp,
            "change_cursor_delta": cursor_delta,
            "current_change_cursor_seq": cur_seq,
            "backup_change_cursor_seq": bkp_seq,
        },
        "mediaflow_full_resync_required": cursor_delta > 0,
        "impact_notice": (
            f"回滚将丢失备份后新增/变更的 {works_delta} 部作品及 {cursor_delta} 条变更流事件，且需在 MediaFlow 侧执行全量对账"
            if has_diff
            else "目标备份与当前在线库核心数据一致"
        ),
        "self_check": self_check,
        "errors": errors,
    }


def verify_backup_restore(
    backup_db_path: Path,
    *,
    source_db_path: Path | None = None,
    posters_dir: Path | None = None,
) -> dict[str, Any]:
    """在独立临时目录演练副本恢复并与源库输出逐项差异报告（保留旧测试兼容；CLI 失败时返回非零退出码）"""
    settings = get_settings()
    src_db = (source_db_path or resolve_sqlite_db_path()).resolve()
    bkp_db = backup_db_path.resolve()
    p_dir = (posters_dir or settings.posters_dir).resolve()
    if not bkp_db.exists():
        raise FileNotFoundError(f"备份文件不存在: {bkp_db}")

    self_check = verify_sqlite_backup_self(bkp_db, require_manifest=False)

    with tempfile.TemporaryDirectory(prefix="mediadb_restore_verify_") as td:
        restored_db = Path(td) / "restored.db"
        b_conn = sqlite3.connect(str(bkp_db))
        r_conn = sqlite3.connect(str(restored_db))
        try:
            b_conn.backup(r_conn)
            r_conn.commit()
        finally:
            r_conn.close()
            b_conn.close()

        source_snap = collect_sqlite_audit_snapshot(src_db, posters_dir=p_dir)
        restored_snap = collect_sqlite_audit_snapshot(restored_db, posters_dir=p_dir)

    diffs: dict[str, Any] = {}
    for k, src_val in source_snap["counts"].items():
        rst_val = restored_snap["counts"].get(k)
        if src_val != rst_val:
            diffs[f"count.{k}"] = {"source": src_val, "restored": rst_val}
    for k, src_val in source_snap["checksums"].items():
        rst_val = restored_snap["checksums"].get(k)
        if src_val != rst_val:
            diffs[f"checksum.{k}"] = {"source": src_val, "restored": rst_val}
    if source_snap["change_cursor"] != restored_snap["change_cursor"]:
        diffs["change_cursor"] = {
            "source": source_snap["change_cursor"],
            "restored": restored_snap["change_cursor"],
        }

    return {
        "ok": bool(restored_snap["integrity_ok"] and not diffs),
        "backup_self_check_ok": bool(self_check["ok"]),
        "integrity_ok": restored_snap["integrity_ok"],
        "diffs": diffs,
        "source_counts": source_snap["counts"],
        "restored_counts": restored_snap["counts"],
        "change_cursor": restored_snap["change_cursor"],
    }


async def run_schema_migration(*, apply: bool = False) -> dict[str, Any]:
    """版本化无损结构迁移（支持 --dry-run 预览与幂等执行）"""
    settings = get_settings()
    engine = get_engine()
    if not apply:
        async with engine.connect() as conn:
            applied_versions: list[str] = []
            try:
                rows = (await conn.execute(text("SELECT version FROM schema_migrations ORDER BY applied_at ASC"))).fetchall()
                applied_versions = [str(r[0]) for r in rows]
            except Exception:
                applied_versions = []
        pending = [] if CURRENT_SCHEMA_VERSION in applied_versions else [CURRENT_SCHEMA_VERSION]
        return {
            "mode": "dry_run",
            "applied_versions": applied_versions,
            "pending_versions": pending,
        }

    async with engine.begin() as conn:
        actions = await apply_non_destructive_schema_upgrade(conn, settings.is_sqlite)
    return {
        "mode": "applied",
        "target_version": CURRENT_SCHEMA_VERSION,
        "actions": actions,
    }


async def backfill_work_categories(
    *,
    apply: bool = False,
    batch_size: int = 200,
    resume: bool = True,
    reset_checkpoint: bool = False,
) -> dict[str, Any]:
    """可预览、可断点续跑的作品分类回填维护（严格尊重 category_group / sub_category 字段锁）"""
    checkpoint_key = "maint_checkpoint:backfill_categories"
    factory = get_session_factory()
    scanned = 0
    would_change: list[dict[str, Any]] = []
    skipped_locked = 0
    last_id = 0

    async with factory() as session:
        runtime_cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
        if resume and not reset_checkpoint:
            cp = await get_setting_value(session, checkpoint_key) or {}
            last_id = int(cp.get("last_work_id") or 0)
        elif reset_checkpoint and apply:
            await set_setting_value(session, checkpoint_key, {"last_work_id": 0})
            await session.commit()

        while True:
            works = list(
                (
                    await session.scalars(
                        select(Work).where(Work.id > last_id).order_by(Work.id.asc()).limit(max(1, batch_size))
                    )
                ).all()
            )
            if not works:
                break

            batch_updated = 0
            for w in works:
                scanned += 1
                last_id = int(w.id)
                locks = w.field_locks or {}
                if locks.get("category_group") and locks.get("sub_category"):
                    skipped_locked += 1
                    continue

                prev_cg, prev_sub = w.category_group, w.sub_category
                if apply:
                    new_cg, new_sub = apply_work_classification(w, runtime_cfg=runtime_cfg, respect_locks=True)
                else:
                    # 预览模式：在临时快照对象上计算，绝不改写 ORM 持久化实例
                    class _TempWork:
                        pass

                    tw = _TempWork()
                    tw.media_type = w.media_type
                    tw.is_anime = w.is_anime
                    tw.origin_country = w.origin_country
                    tw.original_language = w.original_language
                    tw.genres = w.genres
                    tw.tags = w.tags
                    tw.episode_run_time = w.episode_run_time
                    tw.category_group = w.category_group
                    tw.sub_category = w.sub_category
                    tw.field_locks = locks
                    new_cg, new_sub = apply_work_classification(tw, runtime_cfg=runtime_cfg, respect_locks=True)

                if new_cg != prev_cg or new_sub != prev_sub:
                    batch_updated += 1
                    would_change.append(
                        {
                            "work_id": w.id,
                            "tmdb_id": w.tmdb_id,
                            "title": w.title,
                            "from": f"{prev_cg}/{prev_sub}",
                            "to": f"{new_cg}/{new_sub}",
                        }
                    )

            if apply:
                await set_setting_value(
                    session,
                    checkpoint_key,
                    {"last_work_id": last_id, "updated_at": datetime.now(timezone.utc).isoformat()},
                )
                await session.commit()

    return {
        "mode": "applied" if apply else "dry_run",
        "scanned": scanned,
        "skipped_locked": skipped_locked,
        "changed_count": len(would_change),
        "last_work_id": last_id,
        "changes": would_change[:100],
    }


def _can_safely_merge_people(
    primary: Person,
    dup: Person,
    work_credits_by_person: dict[int, set[tuple[int, str]]],
) -> tuple[bool, str]:
    """
    保守人物归并判定：
    - 同平台 ID 冲突：严禁合并；
    - 缺乏可靠跨源关联（无互补平台 ID 或无共同参演作品同职责）：视为同名异人，保留独立记录！
    """
    if primary.tmdb_person_id and dup.tmdb_person_id and primary.tmdb_person_id != dup.tmdb_person_id:
        return False, "conflicting_tmdb_id"
    if primary.bangumi_person_id and dup.bangumi_person_id and primary.bangumi_person_id != dup.bangumi_person_id:
        return False, "conflicting_bangumi_id"
    if primary.douban_person_id and dup.douban_person_id and primary.douban_person_id != dup.douban_person_id:
        return False, "conflicting_douban_id"

    # 检查是否存在互补跨源平台 ID（例如一条仅有 TMDB ID，另一条仅有豆瓣或 Bangumi ID）
    has_complementary_id = any(
        [
            bool(primary.tmdb_person_id) != bool(dup.tmdb_person_id),
            bool(primary.bangumi_person_id) != bool(dup.bangumi_person_id),
            bool(primary.douban_person_id) != bool(dup.douban_person_id),
        ]
    )
    if not has_complementary_id:
        return False, "no_complementary_platform_id"

    # 必须至少在一部相同作品中以相同职责（director / writer / cast）共同出现，防止同名不同人误合并
    shared_work_roles = work_credits_by_person.get(primary.id, set()) & work_credits_by_person.get(dup.id, set())
    if not shared_work_roles:
        return False, "no_shared_work_credit"

    return True, "verified_shared_work_complementary_ids"


async def merge_duplicate_people(*, apply: bool = False) -> dict[str, Any]:
    """保守版重复人物归并维护（可预览，同名缺乏可靠关联时严格保留独立记录）"""
    factory = get_session_factory()
    planned_merges: list[dict[str, Any]] = []
    skipped_ambiguous: list[dict[str, Any]] = []

    async with factory() as session:
        all_people = list((await session.scalars(select(Person).order_by(Person.id.asc()))).all())
        if len(all_people) < 2:
            return {"mode": "applied" if apply else "dry_run", "merged_count": 0, "merges": [], "skipped_ambiguous": []}

        credit_rows = (await session.execute(select(WorkCredit.person_id, WorkCredit.work_id, WorkCredit.credit_type))).all()
        work_credits_by_person: dict[int, set[tuple[int, str]]] = {}
        for pid, wid, ctype in credit_rows:
            work_credits_by_person.setdefault(int(pid), set()).add((int(wid), str(ctype)))

        by_key: dict[str, list[Person]] = {}
        for p in all_people:
            keys: set[str] = set()
            if p.name.strip():
                keys.add(f"n:{to_simplified(p.name.strip()).translate(_JP_SHINJITAI).lower()}")
            if p.original_name.strip():
                keys.add(f"o:{p.original_name.strip().lower()}")
                keys.add(f"n:{to_simplified(p.original_name.strip()).translate(_JP_SHINJITAI).lower()}")
            for k in keys:
                by_key.setdefault(k, []).append(p)

        removed_ids: set[int] = set()
        seen_pairs: set[tuple[int, int]] = set()

        for group in by_key.values():
            active = [p for p in group if p.id not in removed_ids]
            if len(active) < 2:
                continue
            active.sort(key=lambda x: (0 if x.avatar_local_path else 1, x.id))
            primary = active[0]
            for dup in active[1:]:
                if dup.id in removed_ids or dup.id == primary.id:
                    continue
                pair = (min(primary.id, dup.id), max(primary.id, dup.id))
                if pair in seen_pairs:
                    continue
                seen_pairs.add(pair)

                ok, reason = _can_safely_merge_people(primary, dup, work_credits_by_person)
                if not ok:
                    skipped_ambiguous.append(
                        {"primary_id": primary.id, "candidate_id": dup.id, "name": primary.name, "reason": reason}
                    )
                    continue

                planned_merges.append(
                    {
                        "primary_id": primary.id,
                        "merged_id": dup.id,
                        "name": primary.name,
                        "reason": reason,
                    }
                )
                removed_ids.add(dup.id)
                if not apply:
                    continue

                dup_tmdb, dup_bgm, dup_db = dup.tmdb_person_id, dup.bangumi_person_id, dup.douban_person_id
                dup_name, dup_orig = dup.name, dup.original_name
                dup_avatar_src, dup_avatar_local = dup.avatar_source_url, dup.avatar_local_path

                dup.tmdb_person_id = None
                dup.bangumi_person_id = None
                dup.douban_person_id = None
                await session.flush()

                if not primary.tmdb_person_id and dup_tmdb:
                    primary.tmdb_person_id = dup_tmdb
                if not primary.bangumi_person_id and dup_bgm:
                    primary.bangumi_person_id = dup_bgm
                if not primary.douban_person_id and dup_db:
                    primary.douban_person_id = dup_db
                if (
                    (contains_japanese_kana(primary.name) or any(ch in primary.name for ch in "沢辺瀬斎斉栄塩児"))
                    and dup_name
                    and not contains_japanese_kana(dup_name)
                    and not any(ch in dup_name for ch in "沢辺瀬斎斉栄塩児")
                ):
                    primary.name = to_simplified(dup_name)
                if not primary.original_name and dup_orig:
                    primary.original_name = dup_orig
                if not primary.avatar_source_url and dup_avatar_src:
                    primary.avatar_source_url = dup_avatar_src
                if not primary.avatar_local_path and dup_avatar_local:
                    primary.avatar_local_path = dup_avatar_local
                elif primary.avatar_local_path and dup_avatar_local and primary.avatar_local_path != dup_avatar_local:
                    try:
                        f = resolve_local_poster_file(dup_avatar_local)
                        if f.exists():
                            f.unlink()
                    except Exception:
                        pass

                work_credits_by_person.setdefault(primary.id, set()).update(work_credits_by_person.get(dup.id, set()))
                await session.execute(
                    update(WorkCredit).where(WorkCredit.person_id == dup.id).values(person_id=primary.id)
                )
                await session.delete(dup)
                await session.flush()

        if apply and planned_merges:
            await session.commit()

    return {
        "mode": "applied" if apply else "dry_run",
        "merged_count": len(planned_merges),
        "merges": planned_merges,
        "skipped_ambiguous_count": len(skipped_ambiguous),
        "skipped_ambiguous": skipped_ambiguous[:100],
    }


async def _drop_sqlite_indexes_using_column(conn: Any, table_name: str, col_name: str) -> None:
    idx_rows = (await conn.execute(text(f"PRAGMA index_list({table_name})"))).fetchall()
    for idx_row in idx_rows:
        idx_name = idx_row[1]
        origin = idx_row[3] if len(idx_row) > 3 else "c"
        if origin != "c" or str(idx_name).startswith("sqlite_autoindex"):
            continue
        info_rows = (await conn.execute(text(f'PRAGMA index_info("{idx_name}")'))).fetchall()
        idx_cols = {r[2] for r in info_rows}
        if col_name in idx_cols:
            await conn.execute(text(f'DROP INDEX IF EXISTS "{idx_name}"'))


async def cleanup_legacy_data(*, apply: bool = False, approve_destructive: bool = False) -> dict[str, Any]:
    """清理 v1.0 废弃旧表、旧列及非动漫遗留 Bangumi 数据（破坏性清理必须显式审批 --approve-destructive）"""
    if apply and not approve_destructive:
        raise PermissionError("旧数据清理包含删表、删列与删除记录操作，必须显式传入 --approve-destructive 审批")

    settings = get_settings()
    engine = get_engine()
    found_legacy_tables: list[str] = []
    found_legacy_columns: dict[str, list[str]] = {}

    async with engine.begin() as conn:
        for old_tbl in LEGACY_TABLES:
            if settings.is_sqlite:
                exists = (
                    await conn.execute(
                        text("SELECT name FROM sqlite_master WHERE type='table' AND name=:n"),
                        {"n": old_tbl},
                    )
                ).fetchone()
            else:
                exists = (await conn.execute(text("SELECT to_regclass(:n)"), {"n": f"public.{old_tbl}"})).scalar()
            if exists:
                found_legacy_tables.append(old_tbl)
                if apply:
                    await conn.execute(text(f"DROP TABLE IF EXISTS {old_tbl}"))

        for tbl, cols in LEGACY_COLUMNS.items():
            if settings.is_sqlite:
                existing_cols = {r[1] for r in (await conn.execute(text(f"PRAGMA table_info({tbl})"))).fetchall()}
            else:
                existing_cols = {
                    r[0]
                    for r in (
                        await conn.execute(
                            text("SELECT column_name FROM information_schema.columns WHERE table_name = :t"),
                            {"t": tbl},
                        )
                    ).fetchall()
                }
            matched = [c for c in cols if c in existing_cols]
            if matched:
                found_legacy_columns[tbl] = matched
                if apply:
                    for c in matched:
                        if settings.is_sqlite:
                            await _drop_sqlite_indexes_using_column(conn, tbl, c)
                            await conn.execute(text(f"ALTER TABLE {tbl} DROP COLUMN {c}"))
                        else:
                            await conn.execute(text(f"ALTER TABLE {tbl} DROP COLUMN IF EXISTS {c}"))

    factory = get_session_factory()
    async with factory() as session:
        deprecated_ext_cnt = int(
            await session.scalar(
                select(func.count(ExternalLink.id)).where(
                    ExternalLink.source.notin_(("imdb", "douban", "neodb", "bangumi"))
                )
            )
            or 0
        )
        non_anime_ids = list(
            (
                await session.scalars(
                    select(Work.id).where(Work.is_anime.is_(False), Work.category_group != "anime")
                )
            ).all()
        )
        non_anime_bgm_links = 0
        non_anime_bgm_snaps = 0
        if non_anime_ids:
            non_anime_bgm_links = int(
                await session.scalar(
                    select(func.count(ExternalLink.id)).where(
                        ExternalLink.work_id.in_(non_anime_ids), ExternalLink.source == "bangumi"
                    )
                )
                or 0
            )
            non_anime_bgm_snaps = int(
                await session.scalar(
                    select(func.count(SourceSnapshot.id)).where(
                        SourceSnapshot.work_id.in_(non_anime_ids), SourceSnapshot.source == "bangumi"
                    )
                )
                or 0
            )

        if apply:
            if deprecated_ext_cnt:
                await session.execute(
                    delete(ExternalLink).where(ExternalLink.source.notin_(("imdb", "douban", "neodb", "bangumi")))
                )
            if non_anime_ids:
                await session.execute(
                    delete(ExternalLink).where(
                        ExternalLink.work_id.in_(non_anime_ids), ExternalLink.source == "bangumi"
                    )
                )
                await session.execute(
                    delete(SourceSnapshot).where(
                        SourceSnapshot.work_id.in_(non_anime_ids), SourceSnapshot.source == "bangumi"
                    )
                )
            await session.commit()

    return {
        "mode": "applied" if apply else "dry_run",
        "legacy_tables": found_legacy_tables,
        "legacy_columns": found_legacy_columns,
        "deprecated_external_links": deprecated_ext_cnt,
        "non_anime_bangumi_links": non_anime_bgm_links,
        "non_anime_bangumi_snapshots": non_anime_bgm_snaps,
    }


async def _audit_session(session: Any, db_mode: str) -> dict[str, Any]:
    works_rows = (
        await session.execute(
            select(Work.media_type, Work.tmdb_id, Work.data_version, Work.field_locks, Work.poster_local_path)
            .order_by(Work.media_type.asc(), Work.tmdb_id.asc())
        )
    ).all()
    seasons_cnt = int(await session.scalar(select(func.count(Season.id))) or 0)
    episodes_cnt = int(await session.scalar(select(func.count(Episode.id))) or 0)
    links_cnt = int(await session.scalar(select(func.count(ExternalLink.id))) or 0)
    people_cnt = int(await session.scalar(select(func.count(Person.id))) or 0)
    credits_cnt = int(await session.scalar(select(func.count(WorkCredit.id))) or 0)
    jobs_cnt = int(await session.scalar(select(func.count(IngestJob.id))) or 0)
    cursor_row = await session.get(ChangeStreamCursor, 1)
    latest_mig = await session.scalar(
        select(SchemaMigration.version).order_by(SchemaMigration.applied_at.desc()).limit(1)
    )
    season_locks_rows = (
        await session.scalars(select(Season.field_locks).where(Season.field_locks.is_not(None)))
    ).all()
    ep_locks_rows = (
        await session.scalars(select(Episode.field_locks).where(Episode.field_locks.is_not(None)))
    ).all()

    work_keys_digest = _hash_rows([(r[0], int(r[1]), int(r[2])) for r in works_rows])
    max_data_version = max((int(r[2] or 0) for r in works_rows), default=0)
    locked_works = sum(1 for r in works_rows if isinstance(r[3], dict) and any(r[3].values()))
    locked_seasons = sum(1 for fl in season_locks_rows if isinstance(fl, dict) and any(fl.values()))
    locked_episodes = sum(1 for fl in ep_locks_rows if isinstance(fl, dict) and any(fl.values()))
    poster_paths = [str(r[4]) for r in works_rows if r[4]]
    missing_posters = 0
    for rel in poster_paths:
        try:
            if not resolve_local_poster_file(rel).exists():
                missing_posters += 1
        except ValueError:
            missing_posters += 1

    return {
        "db_mode": db_mode,
        "schema_version": str(latest_mig or ""),
        "max_data_version": max_data_version,
        "change_cursor_seq": int(cursor_row.last_seq) if cursor_row else 0,
        "purged_before_seq": int(cursor_row.purged_before_seq) if cursor_row else 0,
        "counts": {
            "works": len(works_rows),
            "seasons": seasons_cnt,
            "episodes": episodes_cnt,
            "external_links": links_cnt,
            "people": people_cnt,
            "work_credits": credits_cnt,
            "ingest_jobs": jobs_cnt,
            "locked_works": locked_works,
            "locked_seasons": locked_seasons,
            "locked_episodes": locked_episodes,
            "seasons_with_lock_field": locked_seasons,
        },
        "work_keys_version_sha256": work_keys_digest,
        "posters": {
            "referenced_work_posters": len(poster_paths),
            "missing_work_posters": missing_posters,
        },
    }


async def audit_database() -> dict[str, Any]:
    """跨引擎（SQLite / PostgreSQL）全库对账快照：主键与版本校验和、季集、外链、字段锁、变更游标与海报抽样"""
    settings = get_settings()
    factory = get_session_factory()
    async with factory() as session:
        return await _audit_session(session, "sqlite_wal" if settings.is_sqlite else "postgresql")


def _parse_pg_conn(database_url: str) -> dict[str, Any]:
    norm = database_url.replace("postgresql+asyncpg://", "postgresql://").replace("postgres://", "postgresql://")
    parts = urlsplit(norm)
    if parts.scheme != "postgresql":
        raise ValueError(f"当前数据库并非 PostgreSQL: {database_url}")
    return {
        "host": parts.hostname or "127.0.0.1",
        "port": str(parts.port or 5432),
        "user": unquote(parts.username or "mediadb"),
        "password": unquote(parts.password or ""),
        "dbname": (parts.path or "/mediadb").lstrip("/") or "mediadb",
        "parts": parts,
    }


def _build_pg_async_url(pg_info: dict[str, Any], target_dbname: str) -> str:
    parts = pg_info["parts"]
    return urlunsplit(("postgresql+asyncpg", parts.netloc, f"/{target_dbname}", parts.query, ""))


async def _restore_pg_dump_into_temp_and_audit(dump_path: Path, database_url: str) -> dict[str, Any]:
    """在隔离临时 PostgreSQL 库中执行真实 pg_restore 并运行业务对账后立即销毁临时库"""
    pg = _parse_pg_conn(database_url)
    env = dict(os.environ)
    if pg["password"]:
        env["PGPASSWORD"] = pg["password"]
    tmp_db = f"mediadb_verify_{secrets.token_hex(6)}"
    base_psql = ["psql", "-h", pg["host"], "-p", pg["port"], "-U", pg["user"], "-d", "postgres", "-v", "ON_ERROR_STOP=1"]

    create_proc = subprocess.run(
        [*base_psql, "-c", f'CREATE DATABASE "{tmp_db}"'],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if create_proc.returncode != 0:
        raise RuntimeError(f"创建 PostgreSQL 隔离验证库失败: {(create_proc.stderr or create_proc.stdout).strip()[:300]}")

    temp_engine = None
    try:
        restore_proc = subprocess.run(
            [
                "pg_restore",
                "--no-owner",
                "--no-privileges",
                "-h",
                pg["host"],
                "-p",
                pg["port"],
                "-U",
                pg["user"],
                "-d",
                tmp_db,
                str(dump_path),
            ],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if restore_proc.returncode != 0:
            raise RuntimeError(
                f"PostgreSQL 隔离恢复失败(exit={restore_proc.returncode}): "
                f"{(restore_proc.stderr or restore_proc.stdout).strip()[:400]}"
            )

        temp_url = _build_pg_async_url(pg, tmp_db)
        temp_engine = create_async_engine(temp_url, pool_pre_ping=True)
        temp_factory = async_sessionmaker(temp_engine, expire_on_commit=False)
        async with temp_factory() as session:
            audit = await _audit_session(session, "postgresql")
        return audit
    finally:
        if temp_engine is not None:
            await temp_engine.dispose()
        subprocess.run(
            [*base_psql, "-c", f'DROP DATABASE IF EXISTS "{tmp_db}" WITH (FORCE)'],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )


async def create_pg_backup(
    *,
    backup_path: Path | None = None,
    note: str = "",
) -> dict[str, Any]:
    """PostgreSQL 在线备份：pg_dump 后从同一一致性 dump 恢复至临时库生成精确 manifest（不另读在线库）"""
    settings = get_settings()
    pg = _parse_pg_conn(settings.resolved_database_url)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dst_dump = (backup_path or (settings.backups_dir / f"mediadb_pg_{ts}.dump")).resolve()
    dst_dump.parent.mkdir(parents=True, exist_ok=True)
    tmp_dump = dst_dump.with_suffix(dst_dump.suffix + ".tmp")

    env = dict(os.environ)
    if pg["password"]:
        env["PGPASSWORD"] = pg["password"]

    dump_proc = subprocess.run(
        [
            "pg_dump",
            "--format=custom",
            "--no-owner",
            "--no-privileges",
            "-h",
            pg["host"],
            "-p",
            pg["port"],
            "-U",
            pg["user"],
            "-d",
            pg["dbname"],
            "-f",
            str(tmp_dump),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if dump_proc.returncode != 0 or not tmp_dump.exists() or tmp_dump.stat().st_size <= 0:
        if tmp_dump.exists():
            tmp_dump.unlink(missing_ok=True)
        return {
            "ok": False,
            "db_mode": "postgresql",
            "error": f"pg_dump 失败: {(dump_proc.stderr or dump_proc.stdout).strip()[:400]}",
        }

    shutil.move(str(tmp_dump), str(dst_dump))
    file_sha256 = _sha256_file(dst_dump)
    try:
        audit = await _restore_pg_dump_into_temp_and_audit(dst_dump, settings.resolved_database_url)
    except Exception as exc:
        return {
            "ok": False,
            "db_mode": "postgresql",
            "backup_file": str(dst_dump),
            "error": str(exc)[:400],
        }

    manifest = {
        "ok": True,
        "db_mode": "postgresql",
        "backup_file": str(dst_dump),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "schema_version": audit["schema_version"] or CURRENT_SCHEMA_VERSION,
        "max_data_version": audit["max_data_version"],
        "note": note,
        "db_size_bytes": dst_dump.stat().st_size,
        "db_sha256": file_sha256,
        "integrity_ok": True,
        "counts": audit["counts"],
        "work_keys_version_sha256": audit["work_keys_version_sha256"],
        "change_cursor": {
            "last_seq": audit["change_cursor_seq"],
            "purged_before_seq": audit["purged_before_seq"],
        },
    }
    manifest_path = dst_dump.with_suffix(dst_dump.suffix + ".manifest.json")
    manifest_tmp = manifest_path.with_suffix(".json.tmp")
    manifest_tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    shutil.move(str(manifest_tmp), str(manifest_path))
    return {**manifest, "manifest_file": str(manifest_path)}


async def verify_pg_backup_self(
    backup_dump_path: Path,
    *,
    manifest_path: Path | None = None,
    require_manifest: bool = True,
) -> dict[str, Any]:
    """PostgreSQL 备份真实恢复自检（在隔离临时库执行 pg_restore 并逐项核对同恢复点 manifest）"""
    settings = get_settings()
    dump_file = backup_dump_path.resolve()
    m_path = (manifest_path or dump_file.with_suffix(dump_file.suffix + ".manifest.json")).resolve()
    errors: list[str] = []
    diffs: dict[str, Any] = {}

    if not dump_file.exists() or not dump_file.is_file() or dump_file.stat().st_size <= 0:
        return {
            "ok": False,
            "mode": "pg_backup_self_check",
            "backup_file": str(dump_file),
            "errors": [f"PostgreSQL 备份文件不存在或为空: {dump_file}"],
        }

    actual_size = dump_file.stat().st_size
    actual_sha256 = _sha256_file(dump_file)
    manifest: dict[str, Any] | None = None
    manifest_ok = False
    sha256_ok = False

    if m_path.exists() and m_path.is_file():
        try:
            loaded = json.loads(m_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and loaded.get("db_sha256") and isinstance(loaded.get("counts"), dict):
                manifest = loaded
                manifest_ok = True
            else:
                errors.append(f"清单缺少必要字段: {m_path}")
        except Exception as exc:
            errors.append(f"清单 JSON 解析失败: {exc}")
    elif require_manifest:
        errors.append(f"缺少同恢复点清单: {m_path}")

    if manifest is not None:
        exp_sha = str(manifest.get("db_sha256") or "")
        sha256_ok = bool(exp_sha and exp_sha == actual_sha256)
        if not sha256_ok:
            errors.append("PostgreSQL 备份文件 SHA-256 与清单不匹配")
            diffs["db_sha256"] = {"manifest": exp_sha, "actual": actual_sha256}
        if manifest.get("db_size_bytes") is not None and int(manifest["db_size_bytes"]) != actual_size:
            errors.append("PostgreSQL 备份文件大小与清单不匹配")
    elif not require_manifest:
        sha256_ok = True

    audit: dict[str, Any] | None = None
    try:
        audit = await _restore_pg_dump_into_temp_and_audit(dump_file, settings.resolved_database_url)
    except Exception as exc:
        errors.append(str(exc)[:400])

    if manifest is not None and audit is not None:
        for k, mv in (manifest.get("counts") or {}).items():
            rv = audit["counts"].get(k)
            if int(mv) != int(rv if rv is not None else -1):
                diffs[f"count.{k}"] = {"manifest": mv, "restored": rv}
        if manifest.get("work_keys_version_sha256") and manifest["work_keys_version_sha256"] != audit["work_keys_version_sha256"]:
            diffs["work_keys_version_sha256"] = {
                "manifest": manifest["work_keys_version_sha256"],
                "restored": audit["work_keys_version_sha256"],
            }
        m_cur = manifest.get("change_cursor") or {}
        if "last_seq" in m_cur and int(m_cur["last_seq"]) != int(audit["change_cursor_seq"]):
            diffs["change_cursor_seq"] = {"manifest": int(m_cur["last_seq"]), "restored": int(audit["change_cursor_seq"])}
        if diffs:
            errors.append("PostgreSQL 临时恢复库业务对账与清单不一致")

    ok = bool(audit is not None and sha256_ok and (manifest_ok or not require_manifest) and not diffs and not errors)
    return {
        "ok": ok,
        "mode": "pg_backup_self_check",
        "backup_file": str(dump_file),
        "manifest_file": str(m_path) if m_path.exists() else "",
        "sha256_ok": sha256_ok,
        "manifest_ok": manifest_ok,
        "schema_version": (audit or {}).get("schema_version", ""),
        "max_data_version": (audit or {}).get("max_data_version", 0),
        "counts": (audit or {}).get("counts", {}),
        "change_cursor_seq": (audit or {}).get("change_cursor_seq", 0),
        "diffs": diffs,
        "errors": errors,
    }


async def diff_pg_backup_vs_current(
    backup_dump_path: Path,
    *,
    require_manifest: bool = True,
) -> dict[str, Any]:
    """PostgreSQL 回滚差异对比：先真实临时库自检，再对比当前在线库差异"""
    self_check = await verify_pg_backup_self(backup_dump_path, require_manifest=require_manifest)
    if not self_check["ok"]:
        return {
            "ok": False,
            "mode": "pg_rollback_diff",
            "backup_valid": False,
            "schema_compatible": False,
            "self_check": self_check,
            "errors": self_check["errors"],
        }

    cur_audit = await audit_database()
    bkp_counts = self_check["counts"]
    cur_counts = cur_audit["counts"]
    bkp_seq = int(self_check.get("change_cursor_seq") or 0)
    cur_seq = int(cur_audit.get("change_cursor_seq") or 0)
    bkp_ver = int(self_check.get("max_data_version") or 0)
    cur_ver = int(cur_audit.get("max_data_version") or 0)
    bkp_schema = str(self_check.get("schema_version") or "")
    schema_compatible = (not bkp_schema) or (bkp_schema in _compatible_schema_versions())
    works_delta = int(cur_counts.get("works", 0)) - int(bkp_counts.get("works", 0))
    locks_cur = (
        int(cur_counts.get("locked_works", 0))
        + int(cur_counts.get("locked_seasons", 0))
        + int(cur_counts.get("locked_episodes", 0))
    )
    locks_bkp = (
        int(bkp_counts.get("locked_works", 0))
        + int(bkp_counts.get("locked_seasons", 0))
        + int(bkp_counts.get("locked_episodes", 0))
    )
    cursor_delta = cur_seq - bkp_seq
    has_diff = bool(works_delta != 0 or cur_ver != bkp_ver or locks_cur != locks_bkp or cursor_delta != 0)
    errors = [] if schema_compatible else [f"目标备份结构版本 {bkp_schema} 与当前程序({CURRENT_SCHEMA_VERSION})不兼容"]

    return {
        "ok": bool(self_check["ok"] and schema_compatible),
        "mode": "pg_rollback_diff",
        "backup_valid": True,
        "schema_compatible": schema_compatible,
        "backup_schema_version": bkp_schema,
        "current_schema_version": cur_audit.get("schema_version") or CURRENT_SCHEMA_VERSION,
        "has_diff": has_diff,
        "delta": {
            "works": works_delta,
            "current_works": int(cur_counts.get("works", 0)),
            "backup_works": int(bkp_counts.get("works", 0)),
            "max_data_version_delta": cur_ver - bkp_ver,
            "field_locks_delta": locks_cur - locks_bkp,
            "change_cursor_delta": cursor_delta,
            "current_change_cursor_seq": cur_seq,
            "backup_change_cursor_seq": bkp_seq,
        },
        "mediaflow_full_resync_required": cursor_delta > 0,
        "self_check": self_check,
        "errors": errors,
    }


async def inspect_effective_config() -> dict[str, Any]:
    """逐项检测 .env 环境变量与数据库 SystemSetting 间的真实生效值与覆盖关系（脱敏代理凭据）"""
    settings = get_settings()
    factory = get_session_factory()
    async with factory() as session:
        rt = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
        sc = await get_setting_value(session, "sources_config") or build_default_sources_config()

    db_public_base = str((rt or {}).get("public_base_url") or "").strip()
    env_public_base = str(settings.public_base_url or "").strip()
    db_global_proxy = str((sc or {}).get("global_proxy") or "").strip()
    env_global_proxy = str(settings.global_proxy or "").strip()
    db_douban_proxy = str((((sc or {}).get("sources") or {}).get("douban") or {}).get("custom_proxy") or "").strip()
    env_douban_proxy = str(settings.douban_proxy or "").strip()
    db_tmdb_key = bool(str((((sc or {}).get("sources") or {}).get("tmdb") or {}).get("api_key") or "").strip())
    env_tmdb_key = bool(str(settings.tmdb_api_key or "").strip())
    db_mf_url = str(((rt or {}).get("mediaflow") or {}).get("base_url") or "").strip()
    env_mf_url = str(settings.mediaflow_url or "").strip()
    db_emby_url = str(((rt or {}).get("emby") or {}).get("base_url") or "").strip()
    env_emby_url = str(settings.emby_url or "").strip()
    db_sched_enabled = ((rt or {}).get("scheduler") or {}).get("enabled")

    items: dict[str, dict[str, Any]] = {
        "MEDIADB_PUBLIC_BASE_URL": {
            "env": env_public_base,
            "db": db_public_base,
            "effective": db_public_base or env_public_base,
            "source": "db_runtime_config" if db_public_base else "env",
            "db_override": bool(db_public_base and db_public_base != env_public_base),
        },
        "MEDIADB_ENV_MODE": {
            "env": settings.env_mode,
            "db": None,
            "effective": settings.env_mode,
            "source": "env",
            "db_override": False,
        },
        "MEDIADB_CORS_ORIGINS": {
            "env": settings.cors_origins,
            "db": None,
            "effective": settings.cors_origins,
            "source": "env",
            "db_override": False,
        },
        "MEDIADB_ENABLE_DOCS": {
            "env": bool(settings.enable_docs),
            "db": None,
            "effective": bool(settings.enable_docs),
            "source": "env",
            "db_override": False,
        },
        "MEDIADB_FAST_WORKERS": {
            "env": int(settings.fast_workers),
            "db": None,
            "effective": int(settings.fast_workers),
            "source": "env",
            "db_override": False,
        },
        "MEDIADB_BULK_WORKERS": {
            "env": int(settings.bulk_workers),
            "db": None,
            "effective": int(settings.bulk_workers),
            "source": "env",
            "db_override": False,
        },
        "MEDIADB_ENABLE_SCHEDULER": {
            "env": bool(settings.enable_scheduler),
            "db": bool(db_sched_enabled) if db_sched_enabled is not None else None,
            "effective": bool(db_sched_enabled) if db_sched_enabled is not None else bool(settings.enable_scheduler),
            "source": "db_runtime_config" if db_sched_enabled is not None else "env",
            "db_override": bool(db_sched_enabled is not None and bool(db_sched_enabled) != bool(settings.enable_scheduler)),
        },
        "MEDIADB_GLOBAL_PROXY": {
            "env": mask_proxy_url(env_global_proxy),
            "db": mask_proxy_url(db_global_proxy),
            "effective": mask_proxy_url(db_global_proxy or env_global_proxy),
            "source": "db_sources_config" if db_global_proxy else "env",
            "db_override": bool(db_global_proxy and db_global_proxy != env_global_proxy),
        },
        "MEDIADB_DOUBAN_PROXY": {
            "env": mask_proxy_url(env_douban_proxy),
            "db": mask_proxy_url(db_douban_proxy),
            "effective": mask_proxy_url(db_douban_proxy or env_douban_proxy),
            "source": "db_sources_config" if db_douban_proxy else "env",
            "db_override": bool(db_douban_proxy and db_douban_proxy != env_douban_proxy),
        },
        "MEDIADB_TMDB_API_KEY": {
            "env": "configured" if env_tmdb_key else "empty",
            "db": "configured" if db_tmdb_key else "empty",
            "effective": "configured" if (db_tmdb_key or env_tmdb_key) else "empty",
            "source": "db_sources_config" if db_tmdb_key else "env",
            "db_override": bool(db_tmdb_key and not env_tmdb_key),
        },
        "MEDIADB_MEDIAFLOW_URL": {
            "env": env_mf_url,
            "db": db_mf_url,
            "effective": db_mf_url or env_mf_url,
            "source": "db_runtime_config" if db_mf_url else "env",
            "db_override": bool(db_mf_url and db_mf_url != env_mf_url),
        },
        "MEDIADB_EMBY_URL": {
            "env": env_emby_url,
            "db": db_emby_url,
            "effective": db_emby_url or env_emby_url,
            "source": "db_runtime_config" if db_emby_url else "env",
            "db_override": bool(db_emby_url and db_emby_url != env_emby_url),
        },
    }
    overridden_keys = [k for k, v in items.items() if v["db_override"]]
    return {
        "ok": True,
        "db_mode": "sqlite_wal" if settings.is_sqlite else "postgresql",
        "env_public_base_url": env_public_base,
        "db_public_base_url": db_public_base,
        "effective_public_base_url": db_public_base or env_public_base,
        "public_base_url_source": "db_runtime_config" if db_public_base else "env",
        "db_override_detected": bool(overridden_keys),
        "overridden_keys": overridden_keys,
        "items": items,
    }


async def sync_runtime_public_base_url(new_url: str, *, apply: bool = False) -> dict[str, Any]:
    """仅同步数据库 runtime_config.public_base_url，严格保留其他后台持久化设置"""
    cleaned = (new_url or "").strip().rstrip("/")
    factory = get_session_factory()
    async with factory() as session:
        rt = dict(await get_setting_value(session, "runtime_config") or build_default_runtime_config())
        old_val = str(rt.get("public_base_url") or "")
        if apply:
            rt["public_base_url"] = cleaned
            await set_setting_value(session, "runtime_config", rt)
            await session.commit()
    return {
        "mode": "applied" if apply else "dry_run",
        "old_public_base_url": old_val,
        "new_public_base_url": cleaned,
    }


async def _run_cli(args: argparse.Namespace) -> dict[str, Any]:
    try:
        if args.command == "backup":
            return create_online_sqlite_backup(
                backup_path=Path(args.output) if args.output else None,
                note=args.note or "",
            )
        if args.command == "verify-backup":
            return verify_sqlite_backup_self(
                Path(args.backup_file),
                require_manifest=not bool(args.allow_missing_manifest),
            )
        if args.command == "diff-backup":
            return diff_sqlite_backup_vs_current(
                Path(args.backup_file),
                require_manifest=not bool(args.allow_missing_manifest),
            )
        if args.command == "verify-restore":
            return verify_backup_restore(Path(args.backup_file))
        if args.command == "pg-backup":
            return await create_pg_backup(
                backup_path=Path(args.output) if args.output else None,
                note=args.note or "",
            )
        if args.command == "pg-verify-backup":
            return await verify_pg_backup_self(
                Path(args.backup_file),
                require_manifest=not bool(args.allow_missing_manifest),
            )
        if args.command == "pg-diff-backup":
            return await diff_pg_backup_vs_current(
                Path(args.backup_file),
                require_manifest=not bool(args.allow_missing_manifest),
            )
        if args.command == "reconcile-orphans":
            from app.services.ingest_jobs import reconcile_orphaned_enriching_works

            factory = get_session_factory()
            async with factory() as session:
                return await reconcile_orphaned_enriching_works(
                    session,
                    min_age_seconds=args.min_age_seconds,
                    enqueue=bool(args.apply),
                    limit=args.limit,
                )
        if args.command == "audit-db":
            return await audit_database()
        if args.command == "inspect-config":
            return await inspect_effective_config()
        if args.command == "sync-public-url":
            return await sync_runtime_public_base_url(args.url, apply=args.apply)
        if args.command == "migrate-schema":
            return await run_schema_migration(apply=args.apply)
        if args.command == "backfill-categories":
            return await backfill_work_categories(
                apply=args.apply,
                batch_size=args.batch_size,
                resume=not args.no_resume,
                reset_checkpoint=args.reset_checkpoint,
            )
        if args.command == "merge-people":
            return await merge_duplicate_people(apply=args.apply)
        if args.command == "cleanup-legacy":
            return await cleanup_legacy_data(apply=args.apply, approve_destructive=args.approve_destructive)
        raise ValueError(f"未知维护命令: {args.command}")
    finally:
        await close_engine()


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m app.db.maintenance",
        description="MediaDB 独立版本化数据库迁移、在线备份演练与数据维护工具（默认预览模式）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_bkp = sub.add_parser("backup", help="执行一致性 SQLite 在线备份并生成同恢复点校验清单")
    p_bkp.add_argument("--output", default="", help="指定备份输出路径（可选）")
    p_bkp.add_argument("--note", default="", help="备份备注")

    p_vb = sub.add_parser("verify-backup", help="对照同恢复点清单做 SQLite 隔离恢复自检（失败返回非零退出码）")
    p_vb.add_argument("backup_file", help="待自检的备份 .db 文件路径")
    p_vb.add_argument("--allow-missing-manifest", action="store_true", help="允许缺少 manifest 时仅做完整性自检")

    p_db = sub.add_parser("diff-backup", help="自检 SQLite 备份并输出与当前在线库的作品/版本/锁/游标差异")
    p_db.add_argument("backup_file", help="目标历史备份 .db 文件路径")
    p_db.add_argument("--allow-missing-manifest", action="store_true", help="允许缺少 manifest")

    p_ver = sub.add_parser("verify-restore", help="在隔离临时库演练恢复并与当前在线库对比（存在差异或损坏返回非零）")
    p_ver.add_argument("backup_file", help="待演练验证的备份 .db 文件路径")

    p_pg_bkp = sub.add_parser("pg-backup", help="执行 PostgreSQL 在线备份并经临时库真实恢复生成同恢复点清单")
    p_pg_bkp.add_argument("--output", default="", help="指定 .dump 输出路径（可选）")
    p_pg_bkp.add_argument("--note", default="", help="备份备注")

    p_pg_vb = sub.add_parser("pg-verify-backup", help="在隔离临时 PG 库执行真实 pg_restore 与清单业务对账")
    p_pg_vb.add_argument("backup_file", help="待自检的 PostgreSQL .dump 文件路径")
    p_pg_vb.add_argument("--allow-missing-manifest", action="store_true", help="允许缺少 manifest")

    p_pg_diff = sub.add_parser("pg-diff-backup", help="真实自检 PostgreSQL 备份并对比当前在线库差异")
    p_pg_diff.add_argument("backup_file", help="目标历史 PostgreSQL .dump 文件路径")
    p_pg_diff.add_argument("--allow-missing-manifest", action="store_true", help="允许缺少 manifest")

    p_orph = sub.add_parser("reconcile-orphans", help="只读对账长期处于 enriching 且无活跃任务的孤儿作品，可选按主键去重补投")
    p_orph.add_argument("--min-age-seconds", type=int, default=300, help="最短滞留秒数阈值")
    p_orph.add_argument("--limit", type=int, default=500, help="单次最多扫描/补投数量")
    p_orph.add_argument("--apply", action="store_true", help="去重补投持久化补齐任务（省略则严格只读）")

    sub.add_parser("audit-db", help="跨引擎（SQLite/PG）输出全库对账摘要、游标与海报抽样")
    sub.add_parser("inspect-config", help="逐项检查 .env 与数据库持久化配置的生效来源与覆盖关系")

    p_sync_url = sub.add_parser("sync-public-url", help="定向同步 runtime_config.public_base_url（保留其他后台设置）")
    p_sync_url.add_argument("--url", required=True, help="目标对外访问基址")
    p_sync_url.add_argument("--apply", action="store_true", help="写入数据库（省略则仅预览）")

    p_mig = sub.add_parser("migrate-schema", help="预览或执行无损版本化结构迁移")
    p_mig.add_argument("--apply", action="store_true", help="真正执行迁移（省略则仅预览）")

    p_cat = sub.add_parser("backfill-categories", help="可断点续跑的分类回填（尊重字段锁）")
    p_cat.add_argument("--apply", action="store_true", help="真正写库（省略则仅预览）")
    p_cat.add_argument("--batch-size", type=int, default=200, help="每批扫描作品数")
    p_cat.add_argument("--no-resume", action="store_true", help="忽略上次断点从头开始")
    p_cat.add_argument("--reset-checkpoint", action="store_true", help="重置断点后执行")

    p_ppl = sub.add_parser("merge-people", help="保守归并跨源重复人物（同名缺乏可靠关联时保留独立记录）")
    p_ppl.add_argument("--apply", action="store_true", help="真正执行合并（省略则仅预览）")

    p_cln = sub.add_parser("cleanup-legacy", help="清理废弃旧表/旧列与非动漫遗留数据（需单独审批）")
    p_cln.add_argument("--apply", action="store_true", help="执行清理")
    p_cln.add_argument("--approve-destructive", action="store_true", help="显式确认批准破坏性清理")

    args = parser.parse_args()
    result = asyncio.run(_run_cli(args))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    strict_check_cmds = {
        "verify-backup",
        "diff-backup",
        "verify-restore",
        "pg-backup",
        "pg-verify-backup",
        "pg-diff-backup",
    }
    if args.command in strict_check_cmds and result.get("ok") is False:
        sys.exit(2)


if __name__ == "__main__":
    main()

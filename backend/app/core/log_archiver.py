from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import shutil
import threading
from typing import Any

from app.core.config import get_settings

CST_TZ = timezone(timedelta(hours=8))
WEEK_DIR_RE = re.compile(r"^(\d{4})-W(\d{2})$")

_URI_CRED_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:/\s@\"']+:)(?!\*\*\*)([^@\s\"']+)(@)")
_QUERY_SECRET_RE = re.compile(
    r"([?&](?:api_key|apikey|token|access_token|password|passwd|secret|secret_key|cookie)=)([^&\s\"']+)",
    re.IGNORECASE,
)
_HEADER_OR_KV_SECRET_RE = re.compile(
    r"((?:authorization|x-api-key|x-emby-token|cookie|douban_cookie|tmdb_api_key|mediaflow_api_key|emby_api_key|"
    r"bangumi_access_token|neodb_access_token|postgres_password|secret_key|api_key|access_token|password)"
    r"\s*[:=]\s*(?:['\"]?)(?:Bearer\s+)?)"
    r"([^\s,\"';}\]]+)",
    re.IGNORECASE,
)

_HANDLER_LOCK = threading.Lock()


def redact_sensitive_text(raw: str) -> str:
    """落盘前统一脱敏 URL 查询参数、认证头、数据库/代理账密与配置密钥，确保周志可直接安全外发分析"""
    if not raw:
        return ""
    s = _URI_CRED_RE.sub(r"\1***REDACTED***\3", raw)
    s = _QUERY_SECRET_RE.sub(r"\1***REDACTED***", s)
    s = _HEADER_OR_KV_SECRET_RE.sub(r"\1***REDACTED***", s)
    return s


def current_cst_week_key(dt: datetime | None = None) -> str:
    """按北京时间（UTC+8）计算 ISO 周目录名，如 2026-W52（周一 00:00 自动切换新目录）"""
    now = dt.astimezone(CST_TZ) if dt is not None else datetime.now(CST_TZ)
    iso = now.isocalendar()
    return f"{iso.year:04d}-W{iso.week:02d}"


def _week_key_monday_date(week_key: str) -> datetime | None:
    m = WEEK_DIR_RE.match(week_key)
    if not m:
        return None
    year, week = int(m.group(1)), int(m.group(2))
    try:
        d = datetime.fromisocalendar(year, week, 1)
        return d.replace(tzinfo=CST_TZ)
    except ValueError:
        return None


def prune_expired_week_dirs(logs_root: Path, retention_weeks: int = 12, *, ref_dt: datetime | None = None) -> list[str]:
    """按保留周数自动清理过期周志目录（默认保留最近 12 周 ≈ 3 个月）"""
    keep_weeks = max(1, int(retention_weeks or 12))
    if not logs_root.exists():
        return []
    now_cst = ref_dt.astimezone(CST_TZ) if ref_dt is not None else datetime.now(CST_TZ)
    cur_iso = now_cst.isocalendar()
    cur_monday = datetime.fromisocalendar(cur_iso.year, cur_iso.week, 1).replace(tzinfo=CST_TZ)
    cutoff_monday = cur_monday - timedelta(weeks=keep_weeks - 1)

    removed: list[str] = []
    try:
        for child in sorted(logs_root.iterdir()):
            if not child.is_dir():
                continue
            monday = _week_key_monday_date(child.name)
            if monday is not None and monday < cutoff_monday:
                shutil.rmtree(child, ignore_errors=True)
                removed.append(child.name)
    except OSError:
        pass
    return removed


class WeeklyRoleFileHandler(logging.Handler):
    """
    面向多容器与 NAS 共享目录的按周脱敏日志处理器：
    - 按角色分文件（api.log / worker.log / scheduler.log），跨容器零写锁冲突；
    - 周一 00:00（北京时间）自动切入新周目录 YYYY-Www/，无需 rename 正在打开的文件（兼容 SMB/NFS）；
    - 单文件超过 max_part_bytes（默认 50MB）自动切分 part2/part3；
    - WARNING 及以上级别同步追加至 warnings-errors-<role>.jsonl，方便后续快速诊断分析。
    """

    _mediadb_weekly_handler = True

    def __init__(
        self,
        logs_root: Path,
        role_label: str,
        *,
        retention_weeks: int = 12,
        max_part_bytes: int = 50 * 1024 * 1024,
    ) -> None:
        super().__init__(level=logging.INFO)
        self.logs_root = logs_root
        self.role_label = re.sub(r"[^a-zA-Z0-9_-]+", "_", (role_label or "app").strip().lower()) or "app"
        self.retention_weeks = max(1, int(retention_weeks or 12))
        self.max_part_bytes = max(1024 * 1024, int(max_part_bytes))
        self._write_lock = threading.Lock()
        self._last_pruned_week = ""
        self.setFormatter(logging.Formatter("%(message)s"))

    def _select_part_file(self, week_dir: Path) -> Path:
        base = week_dir / f"{self.role_label}.log"
        try:
            if not base.exists() or base.stat().st_size < self.max_part_bytes:
                return base
        except OSError:
            return base
        for idx in range(2, 100):
            cand = week_dir / f"{self.role_label}.part{idx}.log"
            try:
                if not cand.exists() or cand.stat().st_size < self.max_part_bytes:
                    return cand
            except OSError:
                return cand
        return week_dir / f"{self.role_label}.part99.log"

    def emit(self, record: logging.LogRecord) -> None:
        try:
            now_cst = datetime.fromtimestamp(record.created, tz=CST_TZ)
            week_key = current_cst_week_key(now_cst)
            week_dir = self.logs_root / week_key
            ts_str = now_cst.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + "+08:00"

            raw_msg = record.getMessage()
            clean_msg = redact_sensitive_text(raw_msg)
            exc_text = ""
            if record.exc_info:
                formatter = self.formatter or logging.Formatter()
                exc_text = redact_sensitive_text(formatter.formatException(record.exc_info))

            line = f"{ts_str} {record.levelname:<7} [{self.role_label}:{record.name}] {clean_msg}"
            if exc_text:
                line = f"{line}\n{exc_text}"

            with self._write_lock:
                week_dir.mkdir(parents=True, exist_ok=True)
                if self._last_pruned_week != week_key:
                    self._last_pruned_week = week_key
                    prune_expired_week_dirs(self.logs_root, self.retention_weeks, ref_dt=now_cst)

                target_file = self._select_part_file(week_dir)
                with target_file.open("a", encoding="utf-8") as fp:
                    fp.write(line + "\n")

                if record.levelno >= logging.WARNING:
                    jsonl_file = week_dir / f"warnings-errors-{self.role_label}.jsonl"
                    entry: dict[str, Any] = {
                        "ts": ts_str,
                        "week": week_key,
                        "role": self.role_label,
                        "level": record.levelname,
                        "logger": record.name,
                        "message": clean_msg,
                    }
                    if exc_text:
                        entry["exception"] = exc_text
                    with jsonl_file.open("a", encoding="utf-8") as jfp:
                        jfp.write(json.dumps(entry, ensure_ascii=False) + "\n")
        except Exception:
            # 日志归档异常绝不影响主业务线程
            pass


def setup_weekly_file_logging(role_label: str | None = None) -> Path:
    """幂等挂载按周文件日志处理器，返回当前周志目录路径"""
    settings = get_settings()
    logs_root = settings.logs_dir
    eff_role = role_label or settings.normalized_app_role or "app"
    if settings.slot_name and eff_role == "api":
        eff_role = f"api-{settings.slot_name}"

    root_logger = logging.getLogger()
    if root_logger.level > logging.INFO or root_logger.level == logging.NOTSET:
        root_logger.setLevel(logging.INFO)

    with _HANDLER_LOCK:
        if not any(not getattr(h, "_mediadb_weekly_handler", False) for h in root_logger.handlers):
            console = logging.StreamHandler()
            console.setLevel(logging.INFO)
            console.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
            root_logger.addHandler(console)

        to_remove = [h for h in root_logger.handlers if getattr(h, "_mediadb_weekly_handler", False)]
        for old_h in to_remove:
            root_logger.removeHandler(old_h)
            try:
                old_h.close()
            except Exception:
                pass

        handler = WeeklyRoleFileHandler(
            logs_root=logs_root,
            role_label=eff_role,
            retention_weeks=settings.log_retention_weeks,
        )
        root_logger.addHandler(handler)

    week_dir = logs_root / current_cst_week_key()
    try:
        week_dir.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    return week_dir


def write_weekly_diagnostic_summary(
    summary: dict[str, Any],
    *,
    logs_root: Path | None = None,
    dt: datetime | None = None,
) -> Path | None:
    """写入/刷新本周全景诊断快照 weekly-diagnostic-summary.json（自动脱敏，便于直接发给 AI 分析）"""
    root = logs_root or get_settings().logs_dir
    now_cst = dt.astimezone(CST_TZ) if dt is not None else datetime.now(CST_TZ)
    week_key = current_cst_week_key(now_cst)
    week_dir = root / week_key
    target = week_dir / "weekly-diagnostic-summary.json"
    payload = {
        "generated_at_cst": now_cst.strftime("%Y-%m-%d %H:%M:%S+08:00"),
        "week": week_key,
        **summary,
    }
    serialized = redact_sensitive_text(json.dumps(payload, ensure_ascii=False, indent=2))
    try:
        week_dir.mkdir(parents=True, exist_ok=True)
        tmp = week_dir / f".weekly-summary.{os.getpid()}.tmp"
        tmp.write_text(serialized, encoding="utf-8")
        try:
            os.replace(tmp, target)
        except OSError:
            tmp.unlink(missing_ok=True)
            target.write_text(serialized, encoding="utf-8")
        return target
    except OSError:
        return None


def list_weekly_log_archives(logs_root: Path | None = None) -> dict[str, Any]:
    """枚举当前周志目录及历史周归档清单"""
    root = logs_root or get_settings().logs_dir
    cur_week = current_cst_week_key()
    weeks: list[dict[str, Any]] = []
    if root.exists():
        for child in sorted(root.iterdir(), key=lambda p: p.name, reverse=True):
            if not child.is_dir() or not WEEK_DIR_RE.match(child.name):
                continue
            files_info = []
            total_bytes = 0
            for f in sorted(child.iterdir()):
                if not f.is_file() or f.name.startswith("."):
                    continue
                try:
                    sz = int(f.stat().st_size)
                except OSError:
                    sz = 0
                total_bytes += sz
                files_info.append({"name": f.name, "size_bytes": sz, "size_kb": round(sz / 1024.0, 1)})
            weeks.append(
                {
                    "week": child.name,
                    "is_current": child.name == cur_week,
                    "total_kb": round(total_bytes / 1024.0, 1),
                    "files": files_info,
                }
            )
    return {
        "logs_root": str(root),
        "current_week": cur_week,
        "retention_weeks": get_settings().log_retention_weeks,
        "weeks": weeks,
    }

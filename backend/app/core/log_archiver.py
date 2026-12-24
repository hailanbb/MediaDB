from __future__ import annotations

from collections import deque
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import shutil
import threading
import time
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
import uuid

from app.core.config import get_settings

CST_TZ = timezone(timedelta(hours=8))
WEEK_DIR_RE = re.compile(r"^(\d{4})-W(\d{2})$")

REDACTED = "***REDACTED***"

_SENSITIVE_KEY_NAMES = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "x-api-key",
        "x-emby-token",
        "cookie",
        "set-cookie",
        "douban_cookie",
        "tmdb_api_key",
        "mediaflow_api_key",
        "emby_api_key",
        "bangumi_access_token",
        "neodb_access_token",
        "postgres_password",
        "secret_key",
        "secret",
        "api_key",
        "apikey",
        "access_token",
        "refresh_token",
        "token",
        "password",
        "passwd",
        "auth",
    }
)

_PROXY_KEY_NAMES = frozenset(
    {
        "global_proxy",
        "custom_proxy",
        "proxy",
        "proxy_url",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    }
)

# 1. URL 中 user:pass@host 凭据
_URI_CRED_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:/\s@\"']+:)(?!\*\*\*)([^@\s\"']+)(@)")

# 2. URL 查询参数中的敏感键（仅脱敏当前参数值，严格保留 &language=zh-CN 等后续参数）
_QUERY_SECRET_RE = re.compile(
    r"([?&](?:api_key|apikey|token|access_token|refresh_token|password|passwd|secret|secret_key|cookie|auth|x-emby-token|x-api-key)=)([^&\s\"'#]+)",
    re.IGNORECASE,
)

# 3. 整行/头部中的多段 Cookie / Set-Cookie（含多个分号段，直到换行/引号闭合/括号闭合）
_COOKIE_HEADER_RE = re.compile(
    r"((?:^|[\s,{])['\"]?(?:cookie|set-cookie|douban_cookie)['\"]?\s*[:=]\s*)"
    r"(?:"
    r"\"([^\"\r\n]*)\""
    r"|'([^'\r\n]*)'"
    r"|([^\r\n}\]]+)"
    r")",
    re.IGNORECASE | re.MULTILINE,
)

# 4. JSON 键值形式 "secret_key": "value"（支持值中含空格/分号/Bearer，完整脱敏整个值）
_JSON_SECRET_KV_RE = re.compile(
    r"([\"'](?:authorization|proxy-authorization|x-api-key|x-emby-token|cookie|set-cookie|douban_cookie|"
    r"tmdb_api_key|mediaflow_api_key|emby_api_key|bangumi_access_token|neodb_access_token|"
    r"postgres_password|secret_key|secret|api_key|apikey|access_token|refresh_token|token|password|passwd)[\"']"
    r"\s*:\s*[\"'])"
    r"(?:Bearer\s+)?"
    r"([^\"'\r\n]*)"
    r"([\"'])",
    re.IGNORECASE,
)

# 5. 非 JSON 头部与普通 KV（排除 &，避免吞掉 URL 后续查询参数）
_HEADER_OR_KV_SECRET_RE = re.compile(
    r"((?:authorization|proxy-authorization|x-api-key|x-emby-token|douban_cookie|tmdb_api_key|"
    r"mediaflow_api_key|emby_api_key|bangumi_access_token|neodb_access_token|postgres_password|"
    r"secret_key|api_key|apikey|access_token|refresh_token|password|passwd)"
    r"\s*[:=]\s*(?:['\"]?)(?:Bearer\s+)?)"
    r"([^\s&,\"';}\]]+)",
    re.IGNORECASE,
)

# 6. Bearer 令牌兜底
_BEARER_TOKEN_RE = re.compile(r"(Bearer\s+)([A-Za-z0-9._~+/=-]{8,})", re.IGNORECASE)

_HANDLER_LOCK = threading.Lock()
_ACTIVE_WEEKLY_HANDLER: WeeklyRoleFileHandler | None = None


def _mask_cookie_match(m: re.Match[str]) -> str:
    prefix = m.group(1)
    if m.group(2) is not None:
        return f'{prefix}"{REDACTED}"'
    if m.group(3) is not None:
        return f"{prefix}'{REDACTED}'"
    return f"{prefix}{REDACTED}"


def redact_sensitive_text(raw: str) -> str:
    """
    统一敏感信息脱敏（文件日志、控制台、异常栈、心跳、周快照、管理端错误响应共用）：
    - 脱敏 URL 中的 user:pass@ 凭据；
    - 脱敏 URL 查询串中的敏感参数，严格保留 &language=zh-CN 等非敏感参数；
    - 完整脱敏多段 Cookie / Set-Cookie（含多个分号键值）；
    - 脱敏 JSON 对象及普通键值/请求头中的令牌、密钥与密码。
    """
    if not raw:
        return ""
    s = str(raw)
    s = _URI_CRED_RE.sub(rf"\1{REDACTED}\3", s)
    s = _QUERY_SECRET_RE.sub(rf"\1{REDACTED}", s)
    s = _JSON_SECRET_KV_RE.sub(rf"\1{REDACTED}\3", s)
    s = _COOKIE_HEADER_RE.sub(_mask_cookie_match, s)
    s = _HEADER_OR_KV_SECRET_RE.sub(rf"\1{REDACTED}", s)
    s = _BEARER_TOKEN_RE.sub(rf"\1{REDACTED}", s)
    return s


def sanitize_url_for_log(url: str, *, include_query_values: bool = False) -> str:
    """将 URL 清洗为适合日志/诊断记录的安全形式（剥离账密，脱敏敏感 query，可选仅保留路径与非敏感参数）"""
    if not url:
        return ""
    try:
        parts = urlsplit(str(url))
        host_port = parts.hostname or ""
        if ":" in host_port and not host_port.startswith("["):
            host_port = f"[{host_port}]"
        if parts.port:
            host_port = f"{host_port}:{parts.port}"
        safe_netloc = host_port
        if parts.username or parts.password:
            safe_netloc = f"{REDACTED}@{host_port}"
        safe_query = ""
        if parts.query:
            q_items = parse_qsl(parts.query, keep_blank_values=True)
            cleaned_pairs: list[tuple[str, str]] = []
            for k, v in q_items:
                kl = k.lower()
                if kl in _SENSITIVE_KEY_NAMES or any(tok in kl for tok in ("key", "token", "secret", "pass", "cookie", "auth")):
                    cleaned_pairs.append((k, REDACTED))
                elif include_query_values:
                    cleaned_pairs.append((k, redact_sensitive_text(v)))
                else:
                    cleaned_pairs.append((k, redact_sensitive_text(v)))
            safe_query = urlencode(cleaned_pairs, doseq=True)
        return urlunsplit((parts.scheme, safe_netloc, parts.path, safe_query, ""))
    except Exception:
        return redact_sensitive_text(str(url))


def redact_sensitive_mapping(obj: Any, *, hide_proxy_values: bool = True) -> Any:
    """递归脱敏任意 JSON 友好对象（dict / list / str），确保嵌套结构中无凭据/Cookie/敏感代理泄露"""
    if obj is None or isinstance(obj, (bool, int, float)):
        return obj
    if isinstance(obj, str):
        return redact_sensitive_text(obj)
    if isinstance(obj, list):
        return [redact_sensitive_mapping(item, hide_proxy_values=hide_proxy_values) for item in obj]
    if isinstance(obj, tuple):
        return [redact_sensitive_mapping(item, hide_proxy_values=hide_proxy_values) for item in obj]
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            ks = str(k)
            kl = ks.lower().strip()
            if kl in _SENSITIVE_KEY_NAMES:
                out[ks] = REDACTED if v not in (None, "") else ""
            elif hide_proxy_values and kl in _PROXY_KEY_NAMES:
                if not v or str(v).strip().lower() == "direct":
                    out[ks] = "direct"
                else:
                    out[ks] = "configured_proxy"
            elif kl in ("headers", "request_headers", "response_headers") and isinstance(v, dict):
                out[ks] = {
                    str(hk): (REDACTED if str(hk).lower() in _SENSITIVE_KEY_NAMES else redact_sensitive_text(str(hv)))
                    for hk, hv in v.items()
                }
            else:
                out[ks] = redact_sensitive_mapping(v, hide_proxy_values=hide_proxy_values)
        return out
    return redact_sensitive_text(str(obj))


def sanitize_exception_message(exc: BaseException, *, max_len: int = 300) -> str:
    """将异常转为带异常类名且严格脱敏的可读文本（杜绝 str(ReadTimeout)=='' 造成空白错误）"""
    cls_name = type(exc).__name__
    raw_msg = redact_sensitive_text(str(exc or "")).strip()
    if raw_msg:
        if cls_name.lower() in raw_msg.lower():
            return raw_msg[:max_len]
        return f"{cls_name}: {raw_msg}"[:max_len]
    return cls_name[:max_len]


class SensitiveRedactionFilter(logging.Filter):
    """统一日志脱敏过滤器：挂在控制台与文件所有处理器上，同时清洗消息与异常堆栈"""

    _mediadb_redaction_filter = True

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
            cleaned = redact_sensitive_text(rendered)
            record.msg = cleaned
            record.args = ()
            if record.exc_info and not record.exc_text:
                fmt = logging.Formatter()
                record.exc_text = redact_sensitive_text(fmt.formatException(record.exc_info))
            elif record.exc_text:
                record.exc_text = redact_sensitive_text(record.exc_text)
        except Exception:
            pass
        return True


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
    面向多容器与 NAS 共享目录的异步有界按周脱敏日志处理器：
    - 按角色分文件（api-blue.log / worker.log / scheduler.log），跨容器零写锁冲突；
    - 有界双队列（告警优先队列 + 常规 INFO 队列）+ 后台单线程批量冲刷，消除 NAS 逐行 open/write/close 阻塞；
    - 周一 00:00（北京时间）自动切入新周目录 YYYY-Www/；单文件超 max_part_bytes 自动切 partN；
    - WARNING 及以上同步写入 warnings-errors-<role>.jsonl，优先保障不丢告警；
    - 记录积压深度、丢弃数与写盘异常数，可供监控诊断查询。
    """

    _mediadb_weekly_handler = True

    def __init__(
        self,
        logs_root: Path,
        role_label: str,
        *,
        retention_weeks: int = 12,
        max_part_bytes: int = 50 * 1024 * 1024,
        max_info_queue: int = 2048,
        max_warn_queue: int = 1024,
        flush_interval_sec: float = 0.25,
        batch_size: int = 64,
    ) -> None:
        super().__init__(level=logging.INFO)
        self.logs_root = logs_root
        self.role_label = re.sub(r"[^a-zA-Z0-9_-]+", "_", (role_label or "app").strip().lower()) or "app"
        self.retention_weeks = max(1, int(retention_weeks or 12))
        self.max_part_bytes = max(1024 * 1024, int(max_part_bytes))
        self._max_info_queue = max(32, int(max_info_queue))
        self._max_warn_queue = max(32, int(max_warn_queue))
        self._flush_interval_sec = max(0.05, float(flush_interval_sec))
        self._batch_size = max(1, int(batch_size))

        self._queue_cond = threading.Condition()
        self._warn_queue: deque[tuple[str, datetime, str, dict[str, Any]]] = deque()
        self._info_queue: deque[tuple[str, datetime, str]] = deque()
        self._write_lock = threading.Lock()
        self._last_pruned_week = ""
        self._closed = False

        # 诊断统计指标
        self._dropped_info = 0
        self._dropped_warn = 0
        self._write_errors = 0
        self._last_write_error = ""
        self._flushed_records = 0

        self.setFormatter(logging.Formatter("%(message)s"))
        self.addFilter(SensitiveRedactionFilter())

        self._worker = threading.Thread(
            target=self._writer_loop,
            name=f"mediadb-log-{self.role_label}",
            daemon=True,
        )
        self._worker.start()

    def stats(self) -> dict[str, Any]:
        with self._queue_cond:
            pending_warn = len(self._warn_queue)
            pending_info = len(self._info_queue)
        return {
            "role": self.role_label,
            "pending_warn": pending_warn,
            "pending_info": pending_info,
            "pending_total": pending_warn + pending_info,
            "dropped_info": self._dropped_info,
            "dropped_warn": self._dropped_warn,
            "write_errors": self._write_errors,
            "last_write_error": self._last_write_error,
            "flushed_records": self._flushed_records,
        }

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
        if self._closed:
            return
        try:
            now_cst = datetime.fromtimestamp(record.created, tz=CST_TZ)
            week_key = current_cst_week_key(now_cst)
            ts_str = now_cst.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + "+08:00"

            clean_msg = redact_sensitive_text(record.getMessage())
            exc_text = ""
            if record.exc_text:
                exc_text = redact_sensitive_text(record.exc_text)
            elif record.exc_info:
                formatter = self.formatter or logging.Formatter()
                exc_text = redact_sensitive_text(formatter.formatException(record.exc_info))

            line = f"{ts_str} {record.levelname:<7} [{self.role_label}:{record.name}] {clean_msg}"
            if exc_text:
                line = f"{line}\n{exc_text}"

            is_warn = record.levelno >= logging.WARNING
            jsonl_entry: dict[str, Any] | None = None
            if is_warn:
                jsonl_entry = {
                    "ts": ts_str,
                    "week": week_key,
                    "role": self.role_label,
                    "level": record.levelname,
                    "logger": record.name,
                    "message": clean_msg,
                }
                if exc_text:
                    jsonl_entry["exception"] = exc_text

            with self._queue_cond:
                if is_warn and jsonl_entry is not None:
                    if len(self._warn_queue) >= self._max_warn_queue:
                        self._warn_queue.popleft()
                        self._dropped_warn += 1
                    self._warn_queue.append((week_key, now_cst, line, jsonl_entry))
                else:
                    if len(self._info_queue) >= self._max_info_queue:
                        self._info_queue.popleft()
                        self._dropped_info += 1
                    self._info_queue.append((week_key, now_cst, line))
                if len(self._warn_queue) + len(self._info_queue) >= self._batch_size or is_warn:
                    self._queue_cond.notify()
        except Exception:
            # 日志归档异常绝不影响主业务线程
            pass

    def _drain_batch_locked(self, max_items: int) -> tuple[
        list[tuple[str, datetime, str, dict[str, Any]]],
        list[tuple[str, datetime, str]],
    ]:
        warns: list[tuple[str, datetime, str, dict[str, Any]]] = []
        infos: list[tuple[str, datetime, str]] = []
        remaining = max_items
        while self._warn_queue and remaining > 0:
            warns.append(self._warn_queue.popleft())
            remaining -= 1
        while self._info_queue and remaining > 0:
            infos.append(self._info_queue.popleft())
            remaining -= 1
        return warns, infos

    def _write_batch(
        self,
        warns: list[tuple[str, datetime, str, dict[str, Any]]],
        infos: list[tuple[str, datetime, str]],
    ) -> None:
        if not warns and not infos:
            return
        lines_by_week: dict[str, tuple[datetime, list[str]]] = {}
        jsonl_by_week: dict[str, tuple[datetime, list[str]]] = {}

        for wk, dt, line, entry in warns:
            lines_by_week.setdefault(wk, (dt, []))[1].append(line)
            jsonl_by_week.setdefault(wk, (dt, []))[1].append(json.dumps(entry, ensure_ascii=False))
        for wk, dt, line in infos:
            lines_by_week.setdefault(wk, (dt, []))[1].append(line)

        with self._write_lock:
            for wk, (ref_dt, lines) in lines_by_week.items():
                week_dir = self.logs_root / wk
                try:
                    week_dir.mkdir(parents=True, exist_ok=True)
                    if self._last_pruned_week != wk:
                        self._last_pruned_week = wk
                        prune_expired_week_dirs(self.logs_root, self.retention_weeks, ref_dt=ref_dt)
                    target_file = self._select_part_file(week_dir)
                    with target_file.open("a", encoding="utf-8") as fp:
                        fp.write("\n".join(lines) + "\n")
                    self._flushed_records += len(lines)
                except OSError as exc:
                    self._write_errors += 1
                    self._last_write_error = sanitize_exception_message(exc, max_len=200)

            for wk, (_, jlines) in jsonl_by_week.items():
                week_dir = self.logs_root / wk
                try:
                    week_dir.mkdir(parents=True, exist_ok=True)
                    jsonl_file = week_dir / f"warnings-errors-{self.role_label}.jsonl"
                    with jsonl_file.open("a", encoding="utf-8") as jfp:
                        jfp.write("\n".join(jlines) + "\n")
                except OSError as exc:
                    self._write_errors += 1
                    self._last_write_error = sanitize_exception_message(exc, max_len=200)

    def _writer_loop(self) -> None:
        while True:
            with self._queue_cond:
                if not self._warn_queue and not self._info_queue:
                    if self._closed:
                        return
                    self._queue_cond.wait(timeout=self._flush_interval_sec)
                warns, infos = self._drain_batch_locked(self._batch_size * 4)
            if warns or infos:
                self._write_batch(warns, infos)

    def flush(self) -> None:
        while True:
            with self._queue_cond:
                warns, infos = self._drain_batch_locked(self._batch_size * 8)
            if not warns and not infos:
                break
            self._write_batch(warns, infos)

    def close(self) -> None:
        with self._queue_cond:
            self._closed = True
            self._queue_cond.notify_all()
        if self._worker.is_alive() and threading.current_thread() is not self._worker:
            self._worker.join(timeout=3.0)
        self.flush()
        super().close()


def _attach_redaction_filter(handler: logging.Handler) -> None:
    if not any(getattr(f, "_mediadb_redaction_filter", False) for f in handler.filters):
        handler.addFilter(SensitiveRedactionFilter())


def get_weekly_log_writer_stats() -> dict[str, Any]:
    h = _ACTIVE_WEEKLY_HANDLER
    return h.stats() if h is not None else {}


def flush_weekly_logs() -> None:
    h = _ACTIVE_WEEKLY_HANDLER
    if h is not None:
        h.flush()


def setup_weekly_file_logging(role_label: str | None = None) -> Path:
    """幂等挂载按周异步脱敏文件日志处理器，统一为控制台挂脱敏过滤器并默认降噪 httpx INFO"""
    global _ACTIVE_WEEKLY_HANDLER
    settings = get_settings()
    logs_root = settings.logs_dir
    eff_role = role_label or settings.normalized_app_role or "app"
    if settings.slot_name and eff_role == "api":
        eff_role = f"api-{settings.slot_name}"

    root_logger = logging.getLogger()
    if root_logger.level > logging.INFO or root_logger.level == logging.NOTSET:
        root_logger.setLevel(logging.INFO)

    # 默认将 httpx / httpcore 常规 INFO 降到 WARNING，减少海量流水对 NAS 与日志配额的噪声；支持环境变量临时排障
    httpx_lvl_name = (os.getenv("MEDIADB_HTTPX_LOG_LEVEL") or "WARNING").strip().upper()
    httpx_lvl = getattr(logging, httpx_lvl_name, logging.WARNING)
    for noisy_name in ("httpx", "httpcore"):
        logging.getLogger(noisy_name).setLevel(httpx_lvl)

    with _HANDLER_LOCK:
        if not any(not getattr(h, "_mediadb_weekly_handler", False) for h in root_logger.handlers):
            console = logging.StreamHandler()
            console.setLevel(logging.INFO)
            console.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
            root_logger.addHandler(console)

        # 为现有所有控制台/第三方 handler 统一挂载敏感脱敏过滤器
        for existing_h in root_logger.handlers:
            if not getattr(existing_h, "_mediadb_weekly_handler", False):
                _attach_redaction_filter(existing_h)
        for uvi_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
            uvi_logger = logging.getLogger(uvi_name)
            for uh in uvi_logger.handlers:
                _attach_redaction_filter(uh)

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
        _ACTIVE_WEEKLY_HANDLER = handler

    week_dir = logs_root / current_cst_week_key()
    try:
        week_dir.mkdir(parents=True, exist_ok=True)
    except OSError:
        pass
    return week_dir


def _trim_jsonl_tail(file_path: Path, max_lines: int) -> None:
    try:
        if not file_path.exists():
            return
        lines = file_path.read_text(encoding="utf-8").splitlines()
        if len(lines) <= max_lines:
            return
        kept = lines[-max_lines:]
        tmp = file_path.with_name(f".{file_path.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
        tmp.write_text("\n".join(kept) + "\n", encoding="utf-8")
        try:
            os.replace(tmp, file_path)
        except OSError:
            tmp.unlink(missing_ok=True)
    except OSError:
        pass


def write_weekly_diagnostic_summary(
    summary: dict[str, Any],
    *,
    logs_root: Path | None = None,
    dt: datetime | None = None,
    instance_id: str | None = None,
    append_history: bool = True,
    max_history_lines: int = 2000,
) -> Path | None:
    """
    原子写入本周全景诊断快照 weekly-diagnostic-summary.json，并追加滚动时序摘要：
    - 递归映射脱敏 + 文本脱敏双保险；
    - 临时文件含唯一实例标识，os.replace 失败时保留上一份有效快照不破坏原文件；
    - 同步追加单行精简摘要到 weekly-patrol-history.jsonl（定长保留），便于连续 24 小时净改善分析。
    """
    root = logs_root or get_settings().logs_dir
    now_cst = dt.astimezone(CST_TZ) if dt is not None else datetime.now(CST_TZ)
    week_key = current_cst_week_key(now_cst)
    week_dir = root / week_key
    target = week_dir / "weekly-diagnostic-summary.json"
    safe_summary = redact_sensitive_mapping(summary, hide_proxy_values=True)
    payload = {
        "generated_at_cst": now_cst.strftime("%Y-%m-%d %H:%M:%S+08:00"),
        "week": week_key,
        "log_writer": get_weekly_log_writer_stats(),
        **safe_summary,
    }
    serialized = redact_sensitive_text(json.dumps(payload, ensure_ascii=False, indent=2))
    inst_tag = re.sub(r"[^a-zA-Z0-9_-]+", "_", str(instance_id or f"p{os.getpid()}"))[:24]
    tmp = week_dir / f".weekly-summary.{inst_tag}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        week_dir.mkdir(parents=True, exist_ok=True)
        tmp.write_text(serialized, encoding="utf-8")
        try:
            os.replace(tmp, target)
        except OSError:
            # 替换失败保留上一份有效快照，绝不破坏原文件
            tmp.unlink(missing_ok=True)
            return None

        if append_history:
            hist_file = week_dir / "weekly-patrol-history.jsonl"
            adj = safe_summary.get("adjudication_healing") or {}
            lpr = safe_summary.get("last_patrol_result") or {}
            q_info = safe_summary.get("queue") or {}
            sh = safe_summary.get("sources_health") or {}
            proc_id = safe_summary.get("process_identity") or {}
            hist_entry = {
                "ts_cst": payload["generated_at_cst"],
                "app_version": proc_id.get("app_version"),
                "instance_id": proc_id.get("instance_id") or inst_tag,
                "dispatched": int(lpr.get("dispatched") or 0),
                "skipped_cooling": int(lpr.get("skipped_cooling") or 0),
                "oldest_overdue_seconds": int(lpr.get("oldest_overdue_seconds") or 0),
                "oldest_overdue_kind": lpr.get("oldest_overdue_kind") or "",
                "recheck_oldest_overdue_seconds": int(
                    lpr.get("recheck_oldest_overdue_seconds")
                    if lpr.get("recheck_oldest_overdue_seconds") is not None
                    else (adj.get("oldest_overdue_recheck_seconds") or 0)
                ),
                "recheck_works_total": int(adj.get("recheck_works_total") or 0),
                "due_recheck_works": int(adj.get("due_recheck_works") or 0),
                "eligible_now_works": int(adj.get("eligible_now_works") if adj.get("eligible_now_works") is not None else (adj.get("due_recheck_works") or 0)),
                "planned_due_works": int(adj["planned_due_works"]) if adj.get("has_first_due_baseline") else None,
                "recheck_due_intersection": adj.get("recheck_due_intersection") or {},
                "tv_progress": adj.get("tv_progress"),
                "pending_recheck_seasons": adj.get("pending_recheck_seasons"),
                "pt_verified_seasons": adj.get("pt_verified_seasons"),
                "failed_by_category": q_info.get("failed_by_category"),
                "recheck_stages": adj.get("recheck_stages") or {},
                "db_pending_unique": int(q_info.get("db_pending_unique_works") or 0),
                "db_claimed": int(q_info.get("db_claimed_items") or 0),
                "operation_deltas": safe_summary.get("operation_deltas") or {},
                "sources_5m": {
                    k: {
                        "status": v.get("status"),
                        "sent_5m": int(v.get("sent_5m") or 0),
                        "http_429": int(v.get("http_429_count") or 0),
                        "risk_blocks": int(v.get("risk_block_count") or 0),
                        "http_400_isolated": int(v.get("http_400_item_isolated_count") or 0),
                        "avg_latency_ms": v.get("avg_latency_ms"),
                        "operation_cooldowns": sorted((v.get("operation_cooldowns") or {}).keys()) if isinstance(v.get("operation_cooldowns"), dict) else [],
                        "rate_per_sec": v.get("rate_per_sec"),
                        "sampled_roles": v.get("sampled_roles"),
                    }
                    for k, v in sh.items()
                    if isinstance(v, dict)
                },
            }
            try:
                with hist_file.open("a", encoding="utf-8") as hfp:
                    hfp.write(redact_sensitive_text(json.dumps(hist_entry, ensure_ascii=False)) + "\n")
                _trim_jsonl_tail(hist_file, max(100, int(max_history_lines)))
            except OSError:
                pass
        return target
    except OSError:
        tmp.unlink(missing_ok=True)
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
        "writer_stats": get_weekly_log_writer_stats(),
        "weeks": weeks,
    }

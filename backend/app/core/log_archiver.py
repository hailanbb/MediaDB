from __future__ import annotations

from collections import deque
from datetime import datetime, timedelta, timezone
import hashlib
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
_SHARD_LOCK = threading.Lock()


class AppendOnlyShardArchiver:
    """
    v1.2.14 P1-1：按日期、角色、实例、连续序号追加写分片归档器：
    - 路径：<logs_root>/<YYYY-Www>/shards/<YYYY-MM-DD>/<role>_<instance>_<seq:04d>.jsonl；
    - 封片后生成同名 .manifest.json（包含 size_bytes、line_count、sha256、first_ts、last_ts）；
    - 每条事件具备唯一 event_id 且严格脱敏，决不落盘原始令牌、Cookie 或完整上游响应。
    """

    def __init__(self, *, max_shard_bytes: int = 4 * 1024 * 1024) -> None:
        self.max_shard_bytes = max(4096, int(max_shard_bytes))
        self._lock = threading.Lock()
        self._state_by_stream: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.write_errors = 0
        self.dropped_records = 0
        self.unflushed_records = 0
        self.flushed_records = 0
        self.sealed_shards_count = 0
        self.last_write_error = ""
        self.last_checkpoint_seq = 0

    def stats(self) -> dict[str, Any]:
        with self._lock:
            active_files = [
                str(st.get("active_name") or "")
                for st in self._state_by_stream.values()
                if st.get("active_path") is not None and not st.get("sealed")
            ]
            active_bounds = [
                {
                    "shard_file": str(st.get("active_name") or ""),
                    "day_cst": st.get("day_cst"),
                    "seq": int(st.get("seq") or 0),
                    "first_ts": st.get("first_ts"),
                    "last_ts": st.get("last_ts"),
                    "line_count": int(st.get("line_count") or 0),
                }
                for st in self._state_by_stream.values()
                if st.get("active_path") is not None and not st.get("sealed")
            ]
            return {
                "write_errors": self.write_errors,
                "dropped_records": self.dropped_records,
                "unflushed_records": self.unflushed_records,
                "flushed_records": self.flushed_records,
                "sealed_shards_count": self.sealed_shards_count,
                "last_write_error": self.last_write_error,
                "last_checkpoint_seq": self.last_checkpoint_seq,
                "active_shards": active_files,
                "active_shard_bounds": active_bounds,
            }

    def _seal_stream_locked(self, st: dict[str, Any], now_cst: datetime) -> Path | None:
        active_path: Path | None = st.get("active_path")
        if active_path is None or st.get("sealed") or not active_path.exists():
            st["sealed"] = True
            return None
        try:
            raw_bytes = active_path.read_bytes()
            lines = [ln for ln in raw_bytes.splitlines() if ln.strip()]
            sha_hex = hashlib.sha256(raw_bytes).hexdigest()
            manifest_path = active_path.with_suffix(".manifest.json")
            manifest = {
                "shard_file": active_path.name,
                "week": st.get("week_key"),
                "day_cst": st.get("day_cst"),
                "role": st.get("role"),
                "instance_id": st.get("inst_tag"),
                "seq": int(st.get("seq") or 1),
                "size_bytes": len(raw_bytes),
                "line_count": len(lines),
                "sha256": sha_hex,
                "first_ts": st.get("first_ts"),
                "last_ts": st.get("last_ts"),
                "sealed_at_cst": now_cst.strftime("%Y-%m-%d %H:%M:%S+08:00"),
            }
            manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
            st["sealed"] = True
            self.sealed_shards_count += 1
            return manifest_path
        except OSError as exc:
            self.write_errors += 1
            self.last_write_error = sanitize_exception_message(exc, max_len=200)
            return None

    def append_event(
        self,
        logs_root: Path,
        *,
        role: str,
        instance_id: str,
        kind: str,
        payload: dict[str, Any],
        dt: datetime | None = None,
        event_id: str | None = None,
        max_shard_bytes: int | None = None,
    ) -> Path | None:
        now_cst = dt.astimezone(CST_TZ) if dt is not None else datetime.now(CST_TZ)
        week_key = current_cst_week_key(now_cst)
        day_cst = now_cst.strftime("%Y-%m-%d")
        ts_cst = now_cst.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + "+08:00"
        clean_role = re.sub(r"[^a-zA-Z0-9_-]+", "_", (role or "app").strip().lower())[:24] or "app"
        inst_tag = re.sub(r"[^a-zA-Z0-9_-]+", "_", (instance_id or f"p{os.getpid()}").strip())[:24] or "inst"
        eff_max_bytes = max(512, int(max_shard_bytes or self.max_shard_bytes))

        safe_payload = redact_sensitive_mapping(payload, hide_proxy_values=True)
        ev_id = str(event_id or safe_payload.get("event_id") or "").strip()
        if not ev_id:
            digest_seed = json.dumps(safe_payload, ensure_ascii=False, sort_keys=True, default=str)
            ev_id = f"{kind}_{clean_role}_{inst_tag}_{now_cst.strftime('%Y%m%d%H%M%S%f')}_{hashlib.sha256(digest_seed.encode('utf-8')).hexdigest()[:8]}"

        with self._lock:
            stream_key = (str(logs_root), clean_role, inst_tag)
            st = self._state_by_stream.get(stream_key)
            shard_dir = logs_root / week_key / "shards" / day_cst
            try:
                shard_dir.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                self.write_errors += 1
                self.unflushed_records += 1
                self.last_write_error = sanitize_exception_message(exc, max_len=200)
                return None

            need_new = False
            next_seq = 1
            if st is None:
                existing_seqs: list[int] = []
                prefix = f"{clean_role}_{inst_tag}_"
                try:
                    for f in shard_dir.iterdir():
                        if f.name.startswith(prefix) and f.name.endswith(".jsonl"):
                            tail = f.name[len(prefix) : -len(".jsonl")]
                            if tail.isdigit():
                                existing_seqs.append(int(tail))
                except OSError:
                    pass
                next_seq = (max(existing_seqs) + 1) if existing_seqs else 1
                need_new = True
            else:
                if st.get("day_cst") != day_cst or st.get("week_key") != week_key:
                    self._seal_stream_locked(st, now_cst)
                    next_seq = 1
                    need_new = True
                else:
                    ap: Path | None = st.get("active_path")
                    cur_sz = int(st.get("size_bytes") or 0)
                    if ap is None or st.get("sealed") or cur_sz >= eff_max_bytes:
                        self._seal_stream_locked(st, now_cst)
                        next_seq = int(st.get("seq") or 0) + 1
                        need_new = True

            if need_new:
                active_name = f"{clean_role}_{inst_tag}_{next_seq:04d}.jsonl"
                st = {
                    "week_key": week_key,
                    "day_cst": day_cst,
                    "role": clean_role,
                    "inst_tag": inst_tag,
                    "seq": next_seq,
                    "active_name": active_name,
                    "active_path": shard_dir / active_name,
                    "size_bytes": 0,
                    "line_count": 0,
                    "first_ts": None,
                    "last_ts": None,
                    "sealed": False,
                }
                self._state_by_stream[stream_key] = st

            assert st is not None
            rec_seq = int(st.get("line_count") or 0) + 1
            envelope = {
                "event_id": ev_id,
                "ts_cst": ts_cst,
                "day_cst": day_cst,
                "week": week_key,
                "role": clean_role,
                "instance_id": inst_tag,
                "shard_seq": int(st["seq"]),
                "record_seq": rec_seq,
                "kind": kind,
                "data": safe_payload,
            }
            line_str = json.dumps(redact_sensitive_mapping(envelope, hide_proxy_values=True), ensure_ascii=False) + "\n"
            line_bytes = line_str.encode("utf-8")

            # 若写入本行后超出封片阈值且当前分片非空，先封旧片再开新序号分片
            if int(st.get("line_count") or 0) > 0 and (int(st.get("size_bytes") or 0) + len(line_bytes)) > eff_max_bytes:
                self._seal_stream_locked(st, now_cst)
                next_seq = int(st["seq"]) + 1
                active_name = f"{clean_role}_{inst_tag}_{next_seq:04d}.jsonl"
                st = {
                    "week_key": week_key,
                    "day_cst": day_cst,
                    "role": clean_role,
                    "inst_tag": inst_tag,
                    "seq": next_seq,
                    "active_name": active_name,
                    "active_path": shard_dir / active_name,
                    "size_bytes": 0,
                    "line_count": 0,
                    "first_ts": None,
                    "last_ts": None,
                    "sealed": False,
                }
                self._state_by_stream[stream_key] = st
                envelope["shard_seq"] = next_seq
                envelope["record_seq"] = 1
                line_str = json.dumps(redact_sensitive_mapping(envelope, hide_proxy_values=True), ensure_ascii=False) + "\n"
                line_bytes = line_str.encode("utf-8")

            target_path: Path = st["active_path"]
            try:
                with target_path.open("ab") as fp:
                    fp.write(line_bytes)
                st["size_bytes"] = int(st.get("size_bytes") or 0) + len(line_bytes)
                st["line_count"] = int(st.get("line_count") or 0) + 1
                if st["first_ts"] is None:
                    st["first_ts"] = ts_cst
                st["last_ts"] = ts_cst
                self.flushed_records += 1
                self.last_checkpoint_seq = int(st["seq"]) * 100000 + int(st["line_count"])
                return target_path
            except OSError as exc:
                self.write_errors += 1
                self.unflushed_records += 1
                self.last_write_error = sanitize_exception_message(exc, max_len=200)
                return None

    def seal_all(self, *, logs_root: Path | None = None, dt: datetime | None = None) -> list[Path]:
        now_cst = dt.astimezone(CST_TZ) if dt is not None else datetime.now(CST_TZ)
        sealed_manifests: list[Path] = []
        with self._lock:
            for (r_str, _role, _inst), st in list(self._state_by_stream.items()):
                if logs_root is not None and r_str != str(logs_root):
                    continue
                mp = self._seal_stream_locked(st, now_cst)
                if mp is not None:
                    sealed_manifests.append(mp)
        return sealed_manifests


_SHARD_ARCHIVER = AppendOnlyShardArchiver()


def get_shard_archiver() -> AppendOnlyShardArchiver:
    return _SHARD_ARCHIVER


def read_merged_log_shards(
    logs_root: Path,
    *,
    kind: str | None = None,
    prefer_sealed_only: bool = False,
) -> dict[str, Any]:
    """
    读取追加分片并按 event_id 幂等合并（支持同步冲突副本合并、封片校验与活动文件尾行半行待补读跳过）。
    """
    events_by_id: dict[str, dict[str, Any]] = {}
    ordered_ids: list[str] = []
    sealed_verified = 0
    sealed_corrupted = 0
    active_files_read = 0
    partial_lines_skipped = 0
    duplicate_events_merged = 0

    if not logs_root.exists():
        return {
            "events": [],
            "sealed_verified": 0,
            "sealed_corrupted": 0,
            "active_files_read": 0,
            "partial_lines_skipped": 0,
            "duplicate_events_merged": 0,
        }

    shard_files = sorted(
        {
            sf.resolve()
            for sf in logs_root.rglob("*.jsonl")
            if sf.is_file() and "shards" in sf.parts
        }
    )
    for sf in shard_files:
        manifest_file = sf.with_suffix(".manifest.json")
        # 兼容 NAS 同步冲突副本（如 *_RemoveLocalConflict.jsonl），无 manifest 但仍按行合并去重
        is_sealed = manifest_file.is_file()
        if prefer_sealed_only and not is_sealed:
            continue
        try:
            raw_bytes = sf.read_bytes()
        except OSError:
            continue

        if is_sealed:
            try:
                m_obj = json.loads(manifest_file.read_text(encoding="utf-8"))
                exp_sha = str(m_obj.get("sha256") or "")
                act_sha = hashlib.sha256(raw_bytes).hexdigest()
                if exp_sha and exp_sha == act_sha:
                    sealed_verified += 1
                else:
                    sealed_corrupted += 1
            except (OSError, ValueError):
                sealed_corrupted += 1
        else:
            active_files_read += 1

        if not raw_bytes:
            continue
        ends_with_nl = raw_bytes.endswith(b"\n")
        raw_lines = raw_bytes.splitlines()
        if not is_sealed and not ends_with_nl and raw_lines:
            # 活动分片最末未换行半行：留待下次补读，绝不解析报错或丢弃前序已完整落盘行
            raw_lines = raw_lines[:-1]
            partial_lines_skipped += 1

        for raw_ln in raw_lines:
            if not raw_ln.strip():
                continue
            try:
                ev = json.loads(raw_ln.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                partial_lines_skipped += 1
                continue
            if not isinstance(ev, dict):
                continue
            if kind and ev.get("kind") != kind:
                continue
            ev_id = str(ev.get("event_id") or "").strip()
            if not ev_id:
                ev_id = hashlib.sha256(raw_ln).hexdigest()
            if ev_id in events_by_id:
                duplicate_events_merged += 1
                continue
            events_by_id[ev_id] = ev
            ordered_ids.append(ev_id)

    events = [events_by_id[eid] for eid in ordered_ids]
    events.sort(key=lambda x: (str(x.get("ts_cst") or ""), int(x.get("shard_seq") or 0), int(x.get("record_seq") or 0)))
    return {
        "events": events,
        "sealed_verified": sealed_verified,
        "sealed_corrupted": sealed_corrupted,
        "active_files_read": active_files_read,
        "partial_lines_skipped": partial_lines_skipped,
        "duplicate_events_merged": duplicate_events_merged,
    }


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


def prune_expired_week_dirs(
    logs_root: Path,
    retention_weeks: int = 12,
    *,
    ref_dt: datetime | None = None,
    shard_retention_days: int = 14,
) -> list[str]:
    """按保留周数自动清理过期周志目录（默认保留最近 12 周），并限制高基数 shards 明细保留期（默认 14 天）"""
    keep_weeks = max(1, int(retention_weeks or 12))
    if not logs_root.exists():
        return []
    now_cst = ref_dt.astimezone(CST_TZ) if ref_dt is not None else datetime.now(CST_TZ)
    cur_iso = now_cst.isocalendar()
    cur_monday = datetime.fromisocalendar(cur_iso.year, cur_iso.week, 1).replace(tzinfo=CST_TZ)
    cutoff_monday = cur_monday - timedelta(weeks=keep_weeks - 1)
    shard_cutoff_day = (now_cst - timedelta(days=max(1, int(shard_retention_days or 14)))).strftime("%Y-%m-%d")

    removed: list[str] = []
    try:
        for child in sorted(logs_root.iterdir()):
            if not child.is_dir():
                continue
            monday = _week_key_monday_date(child.name)
            if monday is not None and monday < cutoff_monday:
                shutil.rmtree(child, ignore_errors=True)
                removed.append(child.name)
                continue
            shards_dir = child / "shards"
            if shards_dir.is_dir():
                for day_dir in sorted(shards_dir.iterdir()):
                    if day_dir.is_dir() and re.match(r"^\d{4}-\d{2}-\d{2}$", day_dir.name) and day_dir.name < shard_cutoff_day:
                        shutil.rmtree(day_dir, ignore_errors=True)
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
        try:
            from app import APP_VERSION as _app_ver
            from app.core.cluster_state import get_process_instance_id as _get_inst_id

            self._instance_id = _get_inst_id(self.role_label)
            self._app_version = str(_app_ver or "")
        except Exception:
            self._instance_id = f"{self.role_label}-{os.getpid()}"
            self._app_version = ""
        try:
            _ident = get_settings().effective_build_identity()
            self._build_commit = str(_ident.get("build_commit") or "")
        except Exception:
            self._build_commit = ""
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

            is_warn = record.levelno >= logging.WARNING
            ev_id_src = f"{self.role_label}|{self._instance_id}|{ts_str}|{record.levelname}|{record.name}|{clean_msg}"
            ev_uid = f"log_{hashlib.sha256(ev_id_src.encode('utf-8')).hexdigest()[:20]}"
            exec_key_val = str(getattr(record, "exec_key", "") or "").strip()
            if not exec_key_val:
                m_ek = re.search(r"\bexec_key=([^\s,;]+)", clean_msg)
                if m_ek:
                    exec_key_val = m_ek.group(1)
            # v1.2.18 P1-3：在普通日志与告警 JSONL 保留完全一致的共同 event_id，保障跨文件精确关联去重
            if is_warn and "event_id=" not in clean_msg:
                clean_msg = f"{clean_msg} event_id={ev_uid}"

            line = f"{ts_str} {record.levelname:<7} [{self.role_label}:{record.name}] {clean_msg}"
            if exc_text:
                line = f"{line}\n{exc_text}"

            jsonl_entry: dict[str, Any] | None = None
            if is_warn:
                jsonl_entry = {
                    "event_id": ev_uid,
                    "ts": ts_str,
                    "week": week_key,
                    "role": self.role_label,
                    "instance_id": self._instance_id,
                    "app_version": self._app_version,
                    "build_commit": self._build_commit,
                    "level": record.levelname,
                    "logger": record.name,
                    "message": clean_msg,
                }
                if exec_key_val:
                    jsonl_entry["exec_key"] = exec_key_val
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

            # v1.2.15 P1-A：所有角色告警同步落盘至只追加不可变分片（带 instance_id / build_commit 与 SHA-256 封片校验）
            for _wk, dt, _line, entry in warns:
                _SHARD_ARCHIVER.append_event(
                    self.logs_root,
                    role=self.role_label,
                    instance_id=self._instance_id,
                    kind="warn_error",
                    payload=entry,
                    dt=dt,
                    event_id=str(entry.get("event_id") or "") or None,
                )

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
    base = h.stats() if h is not None else {}
    return {
        **base,
        "shards": _SHARD_ARCHIVER.stats(),
    }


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
            lane_stats = lpr.get("patrol_lane_stats") if isinstance(lpr.get("patrol_lane_stats"), dict) else {}
            rec_lane = lane_stats.get("recheck") if isinstance(lane_stats.get("recheck"), dict) else {}
            due_inter = adj.get("recheck_due_intersection") if isinstance(adj.get("recheck_due_intersection"), dict) else {}
            # v1.2.15 P0-D：归档层直接写入聚合层一致的派发后最终快照，禁止再次叠加派发前候选数导致越界
            runnable_unassigned_val = (
                int(adj["runnable_unassigned_works"])
                if isinstance(adj.get("runnable_unassigned_works"), int)
                else None
            )
            runnable_now_val = (
                int(adj["runnable_now_works"])
                if isinstance(adj.get("runnable_now_works"), int)
                else None
            )
            pre_dispatch_candidates_val = (
                int(adj["pre_dispatch_runnable_candidates"])
                if isinstance(adj.get("pre_dispatch_runnable_candidates"), int)
                else (
                    int(rec_lane["pre_dispatch_candidates"])
                    if isinstance(rec_lane.get("pre_dispatch_candidates"), int)
                    else None
                )
            )

            raw_op_deltas = safe_summary.get("operation_deltas")
            op_deltas_out = raw_op_deltas if isinstance(raw_op_deltas, dict) else None
            emby_gate_info = safe_summary.get("emby_expansion_gate") if isinstance(safe_summary.get("emby_expansion_gate"), dict) else {}
            emby_rcpt_info = safe_summary.get("last_emby_receipt") if isinstance(safe_summary.get("last_emby_receipt"), dict) else {}
            frame_event_id = f"patrol_{proc_id.get('instance_id') or inst_tag}_{now_cst.strftime('%Y%m%d%H%M%S%f')}"

            hist_entry = {
                "event_id": frame_event_id,
                "ts_cst": payload["generated_at_cst"],
                "app_version": proc_id.get("app_version"),
                "instance_id": proc_id.get("instance_id") or inst_tag,
                "sampled_instance_sig": proc_id.get("sampled_instance_sig"),
                "dispatched": int(lpr.get("dispatched") or 0),
                "skipped_cooling": int(lpr.get("skipped_cooling") or 0),
                "skipped_paused": int(lpr.get("skipped_paused") or 0),
                "skipped_inflight": int(lpr.get("skipped_inflight") or 0),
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
                "runnable_now_works": runnable_now_val,
                "runnable_unassigned_works": runnable_unassigned_val,
                "pre_dispatch_runnable_candidates": pre_dispatch_candidates_val,
                "runnable_scan_exhaustive": rec_lane.get("scan_exhaustive") if isinstance(rec_lane.get("scan_exhaustive"), bool) else None,
                "runnable_scan_time": rec_lane.get("scan_time") or adj.get("runnable_scan_time"),
                "planned_due_works": int(adj["planned_due_works"]) if adj.get("has_first_due_baseline") else None,
                "recheck_due_intersection": due_inter,
                "first_due_plan_matrix": adj.get("first_due_plan_matrix") or {},
                "tv_progress": adj.get("tv_progress"),
                "pending_recheck_seasons": adj.get("pending_recheck_seasons"),
                "pt_verified_seasons": adj.get("pt_verified_seasons"),
                "failed_by_category": q_info.get("failed_by_category"),
                "recheck_stages": adj.get("recheck_stages") or {},
                "db_pending_unique": int(q_info.get("db_pending_unique_works") or 0),
                "db_claimed": int(q_info.get("db_claimed_items") or 0),
                "patrol_lane_stats": lane_stats,
                "budget_exhausted_sources": lpr.get("budget_exhausted_sources") or [],
                "timings_ms": lpr.get("timings_ms") or {},
                "emby_gate": emby_gate_info.get("gate"),
                "emby_gate_decision_id": emby_gate_info.get("decision_id"),
                "emby_receipt_run_id": emby_rcpt_info.get("run_id"),
                "emby_receipt_decision_id": emby_rcpt_info.get("decision_id"),
                "net_healing_today": adj.get("net_healing_today") or {},
                "patrol_audit": safe_summary.get("patrol_audit") or {},
                "operation_first_seen_sent": safe_summary.get("operation_first_seen_sent") or {},
                "neodb_reduction": safe_summary.get("neodb_reduction") or {},
                "gap_counts": {k: adj.get(k) for k in ("open_gaps_total", "paused_gaps_total", "open_gap_kinds")},
                "emby_gate_reasons": emby_gate_info.get("reasons") or [],
                "emby_receipt": emby_rcpt_info,
                "operation_deltas": op_deltas_out,
                "operation_deltas_reset_reason": safe_summary.get("operation_deltas_reset_reason"),
                "sources_5m": {
                    k: {
                        "status": v.get("status"),
                        "pending_business_recovery_op": v.get("pending_business_recovery_op") or "",
                        "business_recoveries": v.get("business_recoveries"),
                        "sent_5m": int(v.get("sent_5m") or 0),
                        "http_429": int(v.get("http_429_count") or 0),
                        "http_429_total": int(v.get("http_429_count") or 0),
                        "risk_blocks": int(v.get("risk_block_count") or 0),
                        "risk_blocks_total": int(v.get("risk_block_count") or 0),
                        "http_400_isolated": int(v.get("http_400_item_isolated_count") or 0),
                        "avg_latency_ms": v.get("avg_latency_ms"),
                        "operation_cooldowns": sorted((v.get("operation_cooldowns") or {}).keys()) if isinstance(v.get("operation_cooldowns"), dict) else [],
                        "rate_per_sec": v.get("rate_per_sec"),
                        "sampled_roles": v.get("sampled_roles"),
                        "counter_semantics": {
                            "sent_5m": "rolling_5m_window",
                            "http_429_total": "process_cumulative",
                            "risk_blocks_total": "process_cumulative",
                        },
                    }
                    for k, v in sh.items()
                    if isinstance(v, dict)
                },
            }
            try:
                with hist_file.open("a", encoding="utf-8") as hfp:
                    hfp.write(json.dumps(redact_sensitive_mapping(hist_entry, hide_proxy_values=True), ensure_ascii=False) + "\n")
                _trim_jsonl_tail(hist_file, max(100, int(max_history_lines)))
            except OSError:
                pass
            _SHARD_ARCHIVER.append_event(
                root,
                role="scheduler",
                instance_id=str(proc_id.get("instance_id") or inst_tag),
                kind="patrol_frame",
                payload=hist_entry,
                dt=now_cst,
                event_id=frame_event_id,
            )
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


_TEXT_LOG_LINE_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}[+-]\d{2}:\d{2})\s+"
    r"(?P<level>[A-Z]+)\s+\[(?P<role>[^:\]]+):(?P<logger>[^\]]+)\]\s+(?P<msg>.*)$"
)


_CONFLICT_FILE_RE = re.compile(r"_(?:RemoveLocal|Download|Upload)?Conflict(?=\.|$)", re.IGNORECASE)


def replay_log_directory_audit(logs_dir: Path, *, extra_import_paths: list[Path] | None = None) -> dict[str, Any]:
    """
    v1.2.14 P1-1 日志目录复播与幂等去重对账：
    - 兼容单目录平铺归档（如 8 份导出的日志快照）与 YYYY-Www 周目录/shards 分片；
    - 还原唯一巡检历史帧、调度日志与历史帧 <=2s 配对及单侧缺行点、独立 Worker 记录（合并冲突副本并幂等去重）；
    - 支持重复导入（extra_import_paths）验证零翻倍。
    """
    candidate_files: list[Path] = []
    if logs_dir.exists():
        for p in sorted(logs_dir.rglob("*")):
            if p.is_file() and not p.name.startswith("."):
                candidate_files.append(p)
    for ep in extra_import_paths or []:
        if ep.is_file():
            candidate_files.append(ep)
        elif ep.is_dir():
            for p in sorted(ep.rglob("*")):
                if p.is_file() and not p.name.startswith("."):
                    candidate_files.append(p)

    patrol_frames_by_ts: dict[str, dict[str, Any]] = {}
    scheduler_patrol_dts: list[tuple[str, datetime]] = []
    seen_sched_lines: set[str] = set()
    worker_unique_records: dict[tuple[str, str, str, str, str], dict[str, str]] = {}
    worker_raw_entries = 0
    worker_duplicates_removed = 0
    api_unique_records: dict[tuple[str, str, str, str, str], dict[str, str]] = {}
    api_raw_entries = 0
    api_duplicates_removed = 0
    seen_shard_event_ids: set[str] = set()
    files_scanned = 0
    conflict_files_detected = 0

    for fp in candidate_files:
        fname = fp.name
        if fname.endswith(".manifest.json"):
            continue
        if "shards" in fp.parts:
            # shards/ 统一通过 read_merged_log_shards 按封片校验 + 尾半行跳过 + event_id 幂等合并
            continue
        files_scanned += 1
        if _CONFLICT_FILE_RE.search(fname):
            conflict_files_detected += 1
        try:
            text_content = fp.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue

        if "weekly-patrol-history" in fname and fname.endswith(".jsonl"):
            for ln in text_content.splitlines():
                if not ln.strip():
                    continue
                try:
                    obj = json.loads(ln)
                except ValueError:
                    continue
                if isinstance(obj, dict) and isinstance(obj.get("ts_cst"), str):
                    patrol_frames_by_ts[obj["ts_cst"]] = obj
        elif fname.startswith("scheduler") and ".log" in fname:
            for ln in text_content.splitlines():
                s_ln = ln.strip()
                if not s_ln or s_ln in seen_sched_lines:
                    continue
                seen_sched_lines.add(s_ln)
                m = _TEXT_LOG_LINE_RE.match(s_ln)
                if m and "Patrol cycle finished:" in m.group("msg"):
                    ts_s = m.group("ts")
                    try:
                        scheduler_patrol_dts.append((ts_s, datetime.fromisoformat(ts_s)))
                    except ValueError:
                        pass
        elif fname.startswith("warnings-errors-worker") and fname.endswith(".jsonl"):
            for ln in text_content.splitlines():
                if not ln.strip():
                    continue
                try:
                    obj = json.loads(ln)
                except ValueError:
                    continue
                if not isinstance(obj, dict):
                    continue
                worker_raw_entries += 1
                w_key = (
                    str(obj.get("ts") or ""),
                    str(obj.get("role") or "worker"),
                    str(obj.get("level") or ""),
                    str(obj.get("logger") or ""),
                    str(obj.get("message") or ""),
                )
                if w_key in worker_unique_records:
                    worker_duplicates_removed += 1
                else:
                    worker_unique_records[w_key] = {
                        "ts": w_key[0],
                        "role": w_key[1],
                        "level": w_key[2],
                        "logger": w_key[3],
                        "message": w_key[4],
                    }
        elif fname.startswith("worker") and ".log" in fname:
            for ln in text_content.splitlines():
                m = _TEXT_LOG_LINE_RE.match(ln.strip())
                if not m:
                    continue
                worker_raw_entries += 1
                w_key = (
                    m.group("ts"),
                    m.group("role"),
                    m.group("level"),
                    m.group("logger"),
                    m.group("msg"),
                )
                if w_key in worker_unique_records:
                    worker_duplicates_removed += 1
                else:
                    worker_unique_records[w_key] = {
                        "ts": w_key[0],
                        "role": w_key[1],
                        "level": w_key[2],
                        "logger": w_key[3],
                        "message": w_key[4],
                    }
        elif fname.startswith("warnings-errors-api") and fname.endswith(".jsonl"):
            for ln in text_content.splitlines():
                if not ln.strip():
                    continue
                try:
                    obj = json.loads(ln)
                except ValueError:
                    continue
                if not isinstance(obj, dict):
                    continue
                api_raw_entries += 1
                a_key = (
                    str(obj.get("ts") or ""),
                    str(obj.get("role") or "api"),
                    str(obj.get("level") or ""),
                    str(obj.get("logger") or ""),
                    str(obj.get("message") or ""),
                )
                if a_key in api_unique_records:
                    api_duplicates_removed += 1
                else:
                    api_unique_records[a_key] = {
                        "ts": a_key[0],
                        "role": a_key[1],
                        "level": a_key[2],
                        "logger": a_key[3],
                        "message": a_key[4],
                    }
        elif fname.startswith("api") and ".log" in fname:
            for ln in text_content.splitlines():
                m = _TEXT_LOG_LINE_RE.match(ln.strip())
                if not m:
                    continue
                api_raw_entries += 1
                a_key = (
                    m.group("ts"),
                    m.group("role"),
                    m.group("level"),
                    m.group("logger"),
                    m.group("msg"),
                )
                if a_key in api_unique_records:
                    api_duplicates_removed += 1
                else:
                    api_unique_records[a_key] = {
                        "ts": a_key[0],
                        "role": a_key[1],
                        "level": a_key[2],
                        "logger": a_key[3],
                        "message": a_key[4],
                    }

    # v1.2.15 P1-A：接入只追加分片（shards/）并幂等合并巡检帧、Worker 与 API 告警事件
    shard_roots: list[Path] = [logs_dir]
    for ep in extra_import_paths or []:
        if ep.is_dir():
            shard_roots.append(ep)
    shard_summary = {
        "events_merged": 0,
        "sealed_verified": 0,
        "sealed_corrupted": 0,
        "active_files_read": 0,
        "partial_lines_skipped": 0,
        "duplicate_events_merged": 0,
    }
    seen_shard_roots: set[str] = set()
    for sr in shard_roots:
        r_key = str(sr.resolve()) if sr.exists() else str(sr)
        if r_key in seen_shard_roots:
            continue
        seen_shard_roots.add(r_key)
        sm = read_merged_log_shards(sr)
        shard_summary["sealed_verified"] += int(sm["sealed_verified"])
        shard_summary["sealed_corrupted"] += int(sm["sealed_corrupted"])
        shard_summary["active_files_read"] += int(sm["active_files_read"])
        shard_summary["partial_lines_skipped"] += int(sm["partial_lines_skipped"])
        shard_summary["duplicate_events_merged"] += int(sm["duplicate_events_merged"])
        for ev in sm["events"]:
            ev_id = str(ev.get("event_id") or "")
            if ev_id:
                if ev_id in seen_shard_event_ids:
                    shard_summary["duplicate_events_merged"] += 1
                    continue
                seen_shard_event_ids.add(ev_id)
            shard_summary["events_merged"] += 1
            ev_kind = str(ev.get("kind") or "")
            ev_role = str(ev.get("role") or "")
            ev_payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            if ev_kind == "patrol_frame" and isinstance(ev_payload.get("ts_cst"), str):
                patrol_frames_by_ts.setdefault(ev_payload["ts_cst"], ev_payload)
            elif ev_kind == "warn_error" and ev_payload:
                rec_key = (
                    str(ev_payload.get("ts") or ev.get("ts_cst") or ""),
                    str(ev_payload.get("role") or ev_role),
                    str(ev_payload.get("level") or "WARNING"),
                    str(ev_payload.get("logger") or ""),
                    str(ev_payload.get("message") or ""),
                )
                if ev_role.startswith("worker"):
                    worker_raw_entries += 1
                    if rec_key in worker_unique_records:
                        worker_duplicates_removed += 1
                    else:
                        worker_unique_records[rec_key] = {
                            "ts": rec_key[0],
                            "role": rec_key[1],
                            "level": rec_key[2],
                            "logger": rec_key[3],
                            "message": rec_key[4],
                        }
                elif ev_role.startswith("api"):
                    api_raw_entries += 1
                    if rec_key in api_unique_records:
                        api_duplicates_removed += 1
                    else:
                        api_unique_records[rec_key] = {
                            "ts": rec_key[0],
                            "role": rec_key[1],
                            "level": rec_key[2],
                            "logger": rec_key[3],
                            "message": rec_key[4],
                        }

    hist_dts: list[tuple[str, datetime]] = []
    runnable_bounds_violations_count = 0
    for ts_k in sorted(patrol_frames_by_ts.keys()):
        frame_obj = patrol_frames_by_ts[ts_k]
        try:
            hist_dts.append((ts_k, datetime.fromisoformat(ts_k)))
        except ValueError:
            pass
        due_v = frame_obj.get("due_recheck_works")
        rn_v = frame_obj.get("runnable_now_works")
        ru_v = frame_obj.get("runnable_unassigned_works")
        due_inter_f = frame_obj.get("recheck_due_intersection") if isinstance(frame_obj.get("recheck_due_intersection"), dict) else {}
        unassigned_v = due_inter_f.get("unassigned")
        viol_rn = isinstance(rn_v, int) and isinstance(due_v, int) and rn_v > due_v
        viol_ru = isinstance(ru_v, int) and isinstance(unassigned_v, int) and ru_v > unassigned_v
        if viol_rn or viol_ru:
            runnable_bounds_violations_count += 1
    scheduler_patrol_dts.sort(key=lambda x: x[1])

    # 双指针按 <= 2.0s 配对 scheduler.log 与 weekly-patrol-history.jsonl，统计单侧缺行点
    matched_pairs = 0
    only_in_scheduler: list[str] = []
    only_in_history: list[str] = []
    i_s = 0
    i_h = 0
    while i_s < len(scheduler_patrol_dts) and i_h < len(hist_dts):
        s_str, s_dt = scheduler_patrol_dts[i_s]
        h_str, h_dt = hist_dts[i_h]
        diff = (s_dt - h_dt).total_seconds()
        if abs(diff) <= 2.0:
            matched_pairs += 1
            i_s += 1
            i_h += 1
        elif s_dt < h_dt:
            only_in_scheduler.append(s_str)
            i_s += 1
        else:
            only_in_history.append(h_str)
            i_h += 1
    while i_s < len(scheduler_patrol_dts):
        only_in_scheduler.append(scheduler_patrol_dts[i_s][0])
        i_s += 1
    while i_h < len(hist_dts):
        only_in_history.append(hist_dts[i_h][0])
        i_h += 1

    return {
        "files_scanned": files_scanned,
        "conflict_files_detected": conflict_files_detected,
        "patrol_frames_count": len(patrol_frames_by_ts),
        "scheduler_patrol_lines_count": len(scheduler_patrol_dts),
        "matched_patrol_pairs": matched_pairs,
        "one_sided_missing_points_count": len(only_in_scheduler) + len(only_in_history),
        "only_in_scheduler": only_in_scheduler,
        "only_in_history": only_in_history,
        "runnable_bounds_violations_count": runnable_bounds_violations_count,
        "unique_worker_records_count": len(worker_unique_records),
        "worker_raw_entries": worker_raw_entries,
        "worker_duplicates_removed": worker_duplicates_removed,
        "unique_api_records_count": len(api_unique_records),
        "api_raw_entries": api_raw_entries,
        "api_duplicates_removed": api_duplicates_removed,
        "shards_summary": shard_summary,
        "coverage_start": hist_dts[0][0] if hist_dts else None,
        "coverage_end": hist_dts[-1][0] if hist_dts else None,
        "role_coverage": {
            "scheduler_patrol_frames": len(patrol_frames_by_ts),
            "worker_unique_records": len(worker_unique_records),
            "api_unique_records": len(api_unique_records),
        },
    }

from __future__ import annotations

import hashlib
import hmac
import secrets
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import jwt

from app.core.config import get_settings

PBKDF2_ITERATIONS = 200_000


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt}${dk.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        algo, iters_s, salt, digest_hex = stored_hash.split("$", 3)
        if algo != "pbkdf2_sha256":
            return False
        dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), int(iters_s))
        return hmac.compare_digest(dk.hex(), digest_hex)
    except Exception:
        return False


def create_access_token(subject: str, expires_hours: int = 24 * 7) -> str:
    settings = get_settings()
    now = datetime.now(timezone.utc)
    payload: dict[str, Any] = {
        "sub": subject,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(hours=expires_hours)).timestamp()),
    }
    return jwt.encode(payload, settings.secret_key, algorithm="HS256")


def decode_access_token(token: str) -> dict[str, Any] | None:
    settings = get_settings()
    try:
        return jwt.decode(token, settings.secret_key, algorithms=["HS256"])
    except jwt.PyJWTError:
        return None


def generate_api_key(prefix: str = "md_live") -> str:
    return f"{prefix}_{secrets.token_urlsafe(24)}"


SECRET_MASK_SENTINEL = "••••••••"
_PROXY_MASK_MARKER = "***:***"


def mask_secret_value(val: Any) -> str:
    """将敏感凭据掩码化用于管理接口只读回显，绝不返回明文密钥"""
    s = str(val or "").strip()
    if not s:
        return ""
    if len(s) <= 8:
        return "****"
    return f"{s[:3]}****{s[-3:]}"


def is_masked_secret(val: Any) -> bool:
    if not isinstance(val, str):
        return False
    s = val.strip()
    return bool(s) and ("****" in s or s == SECRET_MASK_SENTINEL)


def mask_proxy_url(url: Any) -> str:
    """仅掩码代理地址中的 user:pass 认证段，无账号密码的代理地址保持原样可读"""
    s = str(url or "").strip()
    if not s or "@" not in s:
        return s
    try:
        parts = urlsplit(s)
        if not parts.username and not parts.password:
            return s
        host_port = parts.hostname or ""
        if ":" in host_port and not host_port.startswith("["):
            host_port = f"[{host_port}]"
        if parts.port:
            host_port = f"{host_port}:{parts.port}"
        return urlunsplit((parts.scheme, f"{_PROXY_MASK_MARKER}@{host_port}", parts.path, parts.query, parts.fragment))
    except Exception:
        return s


def is_masked_proxy_url(url: Any) -> bool:
    return isinstance(url, str) and f"{_PROXY_MASK_MARKER}@" in url


def mask_sources_config(cfg: dict[str, Any]) -> dict[str, Any]:
    out = deepcopy(cfg or {})
    out["global_proxy"] = mask_proxy_url(out.get("global_proxy", ""))
    sources = out.get("sources")
    if isinstance(sources, dict):
        for src_cfg in sources.values():
            if not isinstance(src_cfg, dict):
                continue
            for secret_key in ("api_key", "access_token", "cookie"):
                if secret_key in src_cfg:
                    raw_val = str(src_cfg.get(secret_key) or "").strip()
                    src_cfg[f"{secret_key}_configured"] = bool(raw_val)
                    src_cfg[secret_key] = mask_secret_value(raw_val)
            if "custom_proxy" in src_cfg:
                src_cfg["custom_proxy"] = mask_proxy_url(src_cfg.get("custom_proxy", ""))
    return out


def merge_sources_config_secrets(
    incoming: dict[str, Any],
    existing: dict[str, Any] | None,
) -> dict[str, Any]:
    """合并数据源配置：留空或保持掩码时自动保留数据库既有密钥，仅在显式声明 clear_secrets 时清空"""
    out = deepcopy(incoming or {})
    prev = existing if isinstance(existing, dict) else {}
    clear_set = {str(x).strip() for x in (out.pop("clear_secrets", None) or []) if str(x).strip()}

    if is_masked_proxy_url(out.get("global_proxy")) and "global_proxy" not in clear_set:
        out["global_proxy"] = prev.get("global_proxy", "")

    prev_sources = prev.get("sources") if isinstance(prev.get("sources"), dict) else {}
    sources = out.get("sources")
    if isinstance(sources, dict):
        for src_name, src_cfg in sources.items():
            if not isinstance(src_cfg, dict):
                continue
            prev_src = prev_sources.get(src_name) if isinstance(prev_sources.get(src_name), dict) else {}
            for secret_key in ("api_key", "access_token", "cookie"):
                src_cfg.pop(f"{secret_key}_configured", None)
                clear_flag = bool(src_cfg.pop(f"{secret_key}_clear", False)) or (
                    f"sources.{src_name}.{secret_key}" in clear_set
                )
                if secret_key not in src_cfg:
                    continue
                new_val = str(src_cfg.get(secret_key) or "").strip()
                if clear_flag:
                    src_cfg[secret_key] = ""
                elif not new_val or is_masked_secret(new_val):
                    src_cfg[secret_key] = str(prev_src.get(secret_key) or "")
                else:
                    src_cfg[secret_key] = new_val
            if "custom_proxy" in src_cfg:
                if is_masked_proxy_url(src_cfg.get("custom_proxy")) and f"sources.{src_name}.custom_proxy" not in clear_set:
                    src_cfg["custom_proxy"] = prev_src.get("custom_proxy", "")
    return out


def mask_runtime_config(cfg: dict[str, Any]) -> dict[str, Any]:
    out = deepcopy(cfg or {})
    for section in ("mediaflow", "emby"):
        sec = out.get(section)
        if isinstance(sec, dict) and "api_key" in sec:
            raw_val = str(sec.get("api_key") or "").strip()
            sec["api_key_configured"] = bool(raw_val)
            sec["api_key"] = mask_secret_value(raw_val)
    return out


def merge_runtime_config_secrets(
    incoming: dict[str, Any],
    existing: dict[str, Any] | None,
) -> dict[str, Any]:
    """合并运行配置：保留未提交分区（防局部保存丢失 emby/mediaflow/scheduler），且留空或掩码时保留既有密钥"""
    prev = existing if isinstance(existing, dict) else {}
    out = deepcopy(prev)
    inc = deepcopy(incoming or {})
    clear_set = {str(x).strip() for x in (inc.pop("clear_secrets", None) or []) if str(x).strip()}

    for key, val in inc.items():
        if isinstance(val, dict) and isinstance(out.get(key), dict):
            merged_sec = dict(out[key])
            merged_sec.update(val)
            out[key] = merged_sec
        else:
            out[key] = val

    for section in ("mediaflow", "emby"):
        sec = out.get(section)
        prev_sec = prev.get(section) if isinstance(prev.get(section), dict) else {}
        if not isinstance(sec, dict):
            continue
        sec.pop("api_key_configured", None)
        clear_flag = bool(sec.pop("api_key_clear", False)) or (f"{section}.api_key" in clear_set)
        if "api_key" not in sec:
            if "api_key" in prev_sec and not clear_flag:
                sec["api_key"] = str(prev_sec.get("api_key") or "")
            continue
        new_val = str(sec.get("api_key") or "").strip()
        if clear_flag:
            sec["api_key"] = ""
        elif not new_val or is_masked_secret(new_val):
            sec["api_key"] = str(prev_sec.get("api_key") or "")
        else:
            sec["api_key"] = new_val
    return out


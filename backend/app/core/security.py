from __future__ import annotations

import hashlib
import hmac
import math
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
    """
    安全深度合并数据源配置：
    - 保留未提交源及同源内未提交字段（彻底修复局部提交丢源/丢开关问题）；
    - 密钥留空或保持掩码时保留数据库既有密钥，仅在显式声明 clear_secrets 时清空；
    - 代理掩码保持原值。
    """
    prev = deepcopy(existing) if isinstance(existing, dict) else {}
    inc = deepcopy(incoming or {})
    clear_set = {str(x).strip() for x in (inc.pop("clear_secrets", None) or []) if str(x).strip()}
    inc.pop("expected_revision", None)
    inc.pop("revision", None)

    out = deepcopy(prev)
    if "global_proxy" in inc:
        gp = inc["global_proxy"]
        if is_masked_proxy_url(gp) and "global_proxy" not in clear_set:
            out["global_proxy"] = prev.get("global_proxy", "")
        else:
            out["global_proxy"] = str(gp or "").strip()
    elif "global_proxy" not in out:
        out["global_proxy"] = ""

    prev_sources = prev.get("sources") if isinstance(prev.get("sources"), dict) else {}
    out_sources = deepcopy(prev_sources)
    inc_sources = inc.get("sources")
    if isinstance(inc_sources, dict):
        for src_name, inc_src in inc_sources.items():
            if not isinstance(inc_src, dict):
                continue
            prev_src = prev_sources.get(src_name) if isinstance(prev_sources.get(src_name), dict) else {}
            merged_src = deepcopy(prev_src)
            for k, v in inc_src.items():
                merged_src[k] = v
            for secret_key in ("api_key", "access_token", "cookie"):
                merged_src.pop(f"{secret_key}_configured", None)
                clear_flag = bool(merged_src.pop(f"{secret_key}_clear", False)) or (
                    f"sources.{src_name}.{secret_key}" in clear_set
                )
                if secret_key not in inc_src and not clear_flag:
                    if secret_key in prev_src:
                        merged_src[secret_key] = str(prev_src.get(secret_key) or "")
                    continue
                new_val = str(merged_src.get(secret_key) or "").strip()
                if clear_flag:
                    merged_src[secret_key] = ""
                elif not new_val or is_masked_secret(new_val):
                    merged_src[secret_key] = str(prev_src.get(secret_key) or "")
                else:
                    merged_src[secret_key] = new_val
            if "custom_proxy" in inc_src:
                if is_masked_proxy_url(merged_src.get("custom_proxy")) and f"sources.{src_name}.custom_proxy" not in clear_set:
                    merged_src["custom_proxy"] = prev_src.get("custom_proxy", "")
                else:
                    merged_src["custom_proxy"] = str(merged_src.get("custom_proxy") or "").strip()
            out_sources[src_name] = merged_src
    out["sources"] = out_sources
    return out


_ALLOWED_PROXY_SCHEMES = frozenset({"http", "https", "socks5", "socks5h"})
_ALLOWED_PROXY_MODES = frozenset({"direct", "global", "custom"})


def _validate_proxy_url_str(val: Any, label: str) -> str:
    s = str(val or "").strip()
    if not s:
        return ""
    parts = urlsplit(s)
    if (parts.scheme or "").lower() not in _ALLOWED_PROXY_SCHEMES or not parts.hostname:
        raise ValueError(f"{label} 格式无效，必须以 http://、https:// 或 socks5:// 开头且包含主机名")
    return s


def validate_sources_config_payload(cfg: dict[str, Any], allowed_sources: tuple[str, ...] | list[str]) -> dict[str, Any]:
    """提交数据库前严格校验四大数据源配置（速率、抖动、冷却、代理模式与地址均需合法有限值）"""
    if not isinstance(cfg, dict):
        raise ValueError("数据源配置必须为对象")
    cfg["global_proxy"] = _validate_proxy_url_str(cfg.get("global_proxy", ""), "全局代理 global_proxy")
    sources = cfg.get("sources")
    if not isinstance(sources, dict):
        raise ValueError("sources 字段必须为对象")
    allowed_set = set(allowed_sources)
    for src_name, scfg in list(sources.items()):
        if src_name not in allowed_set:
            continue
        if not isinstance(scfg, dict):
            raise ValueError(f"数据源 {src_name} 配置必须为对象")
        if "enabled" in scfg:
            scfg["enabled"] = bool(scfg["enabled"])
        if "proxy_mode" in scfg:
            pm = str(scfg.get("proxy_mode") or "").strip().lower()
            if pm not in _ALLOWED_PROXY_MODES:
                raise ValueError(f"{src_name}.proxy_mode 必须为 direct / global / custom")
            scfg["proxy_mode"] = pm
        if "custom_proxy" in scfg:
            scfg["custom_proxy"] = _validate_proxy_url_str(scfg.get("custom_proxy", ""), f"{src_name}.custom_proxy")
        if scfg.get("proxy_mode") == "custom" and not str(scfg.get("custom_proxy") or "").strip():
            raise ValueError(f"{src_name} 选择专属代理模式 (custom) 时，custom_proxy 不能为空")
        if "base_url" in scfg and str(scfg.get("base_url") or "").strip():
            bu = str(scfg.get("base_url")).strip()
            bparts = urlsplit(bu)
            if (bparts.scheme or "").lower() not in ("http", "https") or not bparts.hostname:
                raise ValueError(f"{src_name}.base_url 必须为合法 http(s) 地址")
            scfg["base_url"] = bu.rstrip("/")
        if "rate_per_sec" in scfg and scfg["rate_per_sec"] is not None:
            raw_r = scfg["rate_per_sec"]
            if isinstance(raw_r, bool):
                raise ValueError(f"{src_name}.rate_per_sec 必须为正数")
            try:
                r = float(raw_r)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{src_name}.rate_per_sec 必须为有效数字") from exc
            if not math.isfinite(r) or r < 0.05 or r > 100.0:
                raise ValueError(f"{src_name}.rate_per_sec 必须在 0.05 ~ 100.0 之间")
            scfg["rate_per_sec"] = round(r, 4)
        if "jitter_max_sec" in scfg and scfg["jitter_max_sec"] is not None:
            raw_j = scfg["jitter_max_sec"]
            if isinstance(raw_j, bool):
                raise ValueError(f"{src_name}.jitter_max_sec 必须为非负数")
            try:
                j = float(raw_j)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{src_name}.jitter_max_sec 必须为有效数字") from exc
            if not math.isfinite(j) or j < 0.0 or j > 60.0:
                raise ValueError(f"{src_name}.jitter_max_sec 必须在 0 ~ 60 秒之间")
            scfg["jitter_max_sec"] = round(j, 4)
        if "cooldown_seconds" in scfg and scfg["cooldown_seconds"] is not None:
            raw_c = scfg["cooldown_seconds"]
            if isinstance(raw_c, bool):
                raise ValueError(f"{src_name}.cooldown_seconds 必须为整数")
            try:
                c = int(raw_c)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{src_name}.cooldown_seconds 必须为整数") from exc
            if c < 10 or c > 86400:
                raise ValueError(f"{src_name}.cooldown_seconds 必须在 10 ~ 86400 秒之间")
            scfg["cooldown_seconds"] = c
    return cfg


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


from __future__ import annotations

from typing import Any

from fastapi import Depends, HTTPException, Query, Request, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.security import decode_access_token
from app.core.usage_buffer import usage_buffer
from app.db.init_db import build_default_runtime_config, get_setting_value
from app.db.models import AdminUser, ApiKey
from app.db.session import get_db


async def get_runtime_context(session: AsyncSession) -> tuple[str, dict[str, Any]]:
    cfg = await get_setting_value(session, "runtime_config") or build_default_runtime_config()
    settings = get_settings()
    public_base = (cfg.get("public_base_url") or settings.public_base_url).rstrip("/")
    return public_base, cfg


def _extract_api_key(request: Request, api_key_query: str | None) -> str | None:
    if api_key_query:
        return api_key_query.strip()
    auth = request.headers.get("Authorization") or ""
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    header_key = request.headers.get("X-API-Key")
    if header_key:
        return header_key.strip()
    return None


async def require_api_key(
    request: Request,
    api_key: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db),
) -> ApiKey:
    """统一校验下游 API Key（同时兼容 ?api_key=、Authorization: Bearer <KEY> 与 X-API-Key）"""
    token = _extract_api_key(request, api_key)
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="缺少 API Key（请通过 ?api_key=、X-API-Key 或 Authorization: Bearer 传递）",
        )
    row = await session.scalar(select(ApiKey).where(ApiKey.key_value == token, ApiKey.is_active.is_(True)))
    if row is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="API Key 无效或已停用")
    # 实时校验有效性后仅写入内存缓冲计数，消除热点读接口逐次写盘与锁争用
    usage_buffer.record_api_key_use(int(row.id))
    return row


async def require_admin(
    request: Request,
    session: AsyncSession = Depends(get_db),
) -> AdminUser:
    auth = request.headers.get("Authorization") or ""
    token = auth[7:].strip() if auth.lower().startswith("bearer ") else request.cookies.get("mediadb_admin_token")
    if not token:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="请先登录管理后台")
    payload = decode_access_token(token)
    if not payload or not payload.get("sub"):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="登录会话已失效，请重新登录")
    user = await session.scalar(select(AdminUser).where(AdminUser.username == payload["sub"], AdminUser.is_active.is_(True)))
    if user is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="管理员账号不存在或已禁用")
    return user

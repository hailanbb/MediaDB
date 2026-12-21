from __future__ import annotations

import asyncio
from typing import Any

import httpx

from app.core.limiter import CircuitOpenError, rate_circuit_manager


class SourceFetchError(RuntimeError):
    def __init__(self, source: str, message: str, status_code: int | None = None, is_blocked: bool = False) -> None:
        self.source = source
        self.status_code = status_code
        self.is_blocked = is_blocked
        super().__init__(f"[{source}] {message}")


def resolve_source_proxy(sources_config: dict[str, Any], source_name: str) -> str | None:
    """按源解析代理：支持 direct（直连）/ global（跟随全局代理）/ custom（源专属独立代理）"""
    global_proxy = (sources_config.get("global_proxy") or "").strip()
    scfg = sources_config.get("sources", {}).get(source_name, {})
    mode = scfg.get("proxy_mode", "global")
    if mode == "direct":
        return None
    if mode == "custom":
        p = (scfg.get("custom_proxy") or "").strip()
        return p or None
    return global_proxy or None


def is_source_enabled(sources_config: dict[str, Any], source_name: str) -> bool:
    scfg = sources_config.get("sources", {}).get(source_name, {})
    return bool(scfg.get("enabled", True))


class BaseSourceClient:
    source_name: str = "unknown"

    def __init__(self, sources_config: dict[str, Any], timeout: float = 20.0) -> None:
        self.sources_config = sources_config
        self.cfg: dict[str, Any] = sources_config.get("sources", {}).get(self.source_name, {})
        self.proxy = resolve_source_proxy(sources_config, self.source_name)
        self.timeout = timeout

    def _build_client(self, headers: dict[str, str] | None = None, follow_redirects: bool = True) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            proxy=self.proxy,
            timeout=httpx.Timeout(self.timeout, connect=10.0),
            headers=headers or {},
            follow_redirects=follow_redirects,
        )

    async def request_json(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        retries: int = 2,
    ) -> dict[str, Any] | list[Any]:
        last_err: Exception | None = None
        for attempt in range(retries + 1):
            await rate_circuit_manager.acquire(self.source_name)
            try:
                async with self._build_client(headers=headers) as client:
                    resp = await client.request(method, url, params=params, json=json_body)
            except httpx.HTTPError as exc:
                last_err = exc
                rate_circuit_manager.record_failure(self.source_name, f"网络错误: {exc}")
                if attempt < retries:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                raise SourceFetchError(self.source_name, f"网络请求失败: {exc}") from exc

            if resp.status_code == 429:
                retry_after = int(resp.headers.get("Retry-After", "2") or 2)
                if attempt < retries:
                    await asyncio.sleep(min(retry_after, 10))
                    continue
                rate_circuit_manager.record_failure(self.source_name, f"触发 429 频控 (Retry-After={retry_after})")
                raise SourceFetchError(self.source_name, "触发上游 429 速率限制", status_code=429)

            if resp.status_code == 404:
                rate_circuit_manager.record_success(self.source_name)
                raise SourceFetchError(self.source_name, "目标资源不存在 (404)", status_code=404)

            if resp.status_code in (401, 403, 418):
                is_douban_block = self.source_name == "douban"
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"HTTP {resp.status_code} 鉴权失败或风控拦截",
                    immediate_trip=is_douban_block,
                )
                raise SourceFetchError(
                    self.source_name,
                    f"HTTP {resp.status_code}: {resp.text[:200]}",
                    status_code=resp.status_code,
                    is_blocked=is_douban_block,
                )

            if resp.status_code >= 500:
                rate_circuit_manager.record_failure(self.source_name, f"上游服务异常 HTTP {resp.status_code}")
                if attempt < retries:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                raise SourceFetchError(self.source_name, f"上游 HTTP {resp.status_code}", status_code=resp.status_code)

            if resp.status_code >= 400:
                raise SourceFetchError(self.source_name, f"HTTP {resp.status_code}: {resp.text[:200]}", status_code=resp.status_code)

            try:
                data = resp.json()
            except Exception as exc:
                raise SourceFetchError(self.source_name, f"JSON 解析失败: {exc}") from exc

            rate_circuit_manager.record_success(self.source_name)
            return data

        raise SourceFetchError(self.source_name, f"请求重试后失败: {last_err}")

    async def request_text(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        follow_redirects: bool = True,
    ) -> tuple[int, str, str]:
        await rate_circuit_manager.acquire(self.source_name)
        try:
            async with self._build_client(headers=headers, follow_redirects=follow_redirects) as client:
                resp = await client.get(url)
        except httpx.HTTPError as exc:
            rate_circuit_manager.record_failure(self.source_name, f"网络错误: {exc}")
            raise SourceFetchError(self.source_name, f"网络请求失败: {exc}") from exc

        final_url = str(resp.url)
        if self.source_name == "douban" and ("sec.douban.com" in final_url or resp.status_code in (403, 418)):
            rate_circuit_manager.record_failure(self.source_name, f"触发豆瓣风控拦截 ({resp.status_code} / {final_url})", immediate_trip=True)
            raise SourceFetchError(self.source_name, f"触发豆瓣风控拦截 ({final_url})", status_code=resp.status_code, is_blocked=True)

        if resp.status_code >= 400:
            rate_circuit_manager.record_failure(self.source_name, f"HTTP {resp.status_code}")
            raise SourceFetchError(self.source_name, f"HTTP {resp.status_code}", status_code=resp.status_code)

        rate_circuit_manager.record_success(self.source_name)
        return resp.status_code, final_url, resp.text


__all__ = ["BaseSourceClient", "CircuitOpenError", "SourceFetchError", "is_source_enabled", "resolve_source_proxy"]

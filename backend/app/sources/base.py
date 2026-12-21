from __future__ import annotations

import asyncio
import time
from typing import Any

import httpx

from app.core.limiter import CircuitOpenError, rate_circuit_manager
from app.core.log_archiver import redact_sensitive_text


class SourceFetchError(RuntimeError):
    def __init__(
        self,
        source: str,
        message: str,
        status_code: int | None = None,
        is_blocked: bool = False,
        *,
        operation: str = "",
        retryable: bool | None = None,
    ) -> None:
        self.source = source
        self.status_code = status_code
        self.is_blocked = is_blocked
        self.operation = operation
        self.retryable = retryable
        safe_msg = redact_sensitive_text(message)
        super().__init__(f"[{source}] {safe_msg}")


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
        operation: str = "",
    ) -> dict[str, Any] | list[Any]:
        last_err: Exception | None = None
        for attempt in range(retries + 1):
            gen = await rate_circuit_manager.acquire(self.source_name)
            t0 = time.perf_counter()
            try:
                async with self._build_client(headers=headers) as client:
                    resp = await client.request(method, url, params=params, json=json_body)
            except asyncio.CancelledError:
                rate_circuit_manager.release_probe(self.source_name, gen)
                raise
            except httpx.HTTPError as exc:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                last_err = exc
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"网络错误: {exc}",
                    generation=gen,
                    is_timeout=isinstance(exc, httpx.TimeoutException),
                    latency_ms=elapsed_ms,
                )
                if attempt < retries:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                raise SourceFetchError(
                    self.source_name,
                    f"网络请求失败: {exc}",
                    operation=operation,
                    retryable=True,
                ) from exc

            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            final_url = str(resp.url)

            if self.source_name == "douban" and "sec.douban.com" in final_url:
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"触发豆瓣风控跳转 ({resp.status_code} / sec.douban.com)",
                    immediate_trip=True,
                    generation=gen,
                    status_code=resp.status_code,
                    is_risk_block=True,
                    latency_ms=elapsed_ms,
                )
                raise SourceFetchError(
                    self.source_name,
                    "触发豆瓣风控拦截 (sec.douban.com)",
                    status_code=resp.status_code,
                    is_blocked=True,
                    operation=operation,
                    retryable=True,
                )

            if resp.status_code == 429:
                try:
                    retry_after = max(1, int(resp.headers.get("Retry-After", "2") or 2))
                except ValueError:
                    retry_after = 2
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"触发 429 频控 (Retry-After={retry_after}s)",
                    generation=gen,
                    status_code=429,
                    latency_ms=elapsed_ms,
                )
                if attempt < retries:
                    await asyncio.sleep(min(retry_after, 10))
                    continue
                raise SourceFetchError(
                    self.source_name,
                    f"触发上游 429 速率限制 (Retry-After={retry_after}s)",
                    status_code=429,
                    operation=operation,
                    retryable=True,
                )

            if resp.status_code == 404:
                rate_circuit_manager.record_success(
                    self.source_name,
                    generation=gen,
                    latency_ms=elapsed_ms,
                    is_404=True,
                )
                raise SourceFetchError(
                    self.source_name,
                    "目标资源不存在 (404)",
                    status_code=404,
                    operation=operation,
                    retryable=False,
                )

            if resp.status_code in (401, 403, 418):
                is_douban_block = self.source_name == "douban" and resp.status_code in (403, 418)
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"HTTP {resp.status_code} 鉴权失败或风控拦截",
                    immediate_trip=is_douban_block,
                    generation=gen,
                    status_code=resp.status_code,
                    is_risk_block=is_douban_block,
                    latency_ms=elapsed_ms,
                )
                raise SourceFetchError(
                    self.source_name,
                    f"HTTP {resp.status_code} 鉴权失败或风控拦截",
                    status_code=resp.status_code,
                    is_blocked=is_douban_block,
                    operation=operation,
                    retryable=is_douban_block,
                )

            if resp.status_code >= 500:
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"上游服务异常 HTTP {resp.status_code}",
                    generation=gen,
                    status_code=resp.status_code,
                    latency_ms=elapsed_ms,
                )
                if attempt < retries:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                raise SourceFetchError(
                    self.source_name,
                    f"上游 HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    operation=operation,
                    retryable=True,
                )

            if resp.status_code >= 400:
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"HTTP {resp.status_code}",
                    generation=gen,
                    status_code=resp.status_code,
                    latency_ms=elapsed_ms,
                )
                raise SourceFetchError(
                    self.source_name,
                    f"HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    operation=operation,
                    retryable=False,
                )

            try:
                data = resp.json()
            except Exception as exc:
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"JSON 解析失败: {exc}",
                    generation=gen,
                    latency_ms=elapsed_ms,
                )
                raise SourceFetchError(
                    self.source_name,
                    f"JSON 解析失败: {exc}",
                    operation=operation,
                    retryable=False,
                ) from exc

            rate_circuit_manager.record_success(
                self.source_name,
                generation=gen,
                latency_ms=elapsed_ms,
            )
            return data

        raise SourceFetchError(
            self.source_name,
            f"请求重试后失败: {last_err}",
            operation=operation,
            retryable=True,
        )

    async def request_text(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        follow_redirects: bool = True,
        operation: str = "",
    ) -> tuple[int, str, str]:
        gen = await rate_circuit_manager.acquire(self.source_name)
        t0 = time.perf_counter()
        try:
            async with self._build_client(headers=headers, follow_redirects=follow_redirects) as client:
                resp = await client.get(url)
        except asyncio.CancelledError:
            rate_circuit_manager.release_probe(self.source_name, gen)
            raise
        except httpx.HTTPError as exc:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            rate_circuit_manager.record_failure(
                self.source_name,
                f"网络错误: {exc}",
                generation=gen,
                is_timeout=isinstance(exc, httpx.TimeoutException),
                latency_ms=elapsed_ms,
            )
            raise SourceFetchError(
                self.source_name,
                f"网络请求失败: {exc}",
                operation=operation,
                retryable=True,
            ) from exc

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        final_url = str(resp.url)
        if self.source_name == "douban" and ("sec.douban.com" in final_url or resp.status_code in (403, 418)):
            rate_circuit_manager.record_failure(
                self.source_name,
                f"触发豆瓣风控拦截 (HTTP {resp.status_code})",
                immediate_trip=True,
                generation=gen,
                status_code=resp.status_code,
                is_risk_block=True,
                latency_ms=elapsed_ms,
            )
            raise SourceFetchError(
                self.source_name,
                f"触发豆瓣风控拦截 (HTTP {resp.status_code})",
                status_code=resp.status_code,
                is_blocked=True,
                operation=operation,
                retryable=True,
            )

        if resp.status_code == 404:
            rate_circuit_manager.record_success(
                self.source_name,
                generation=gen,
                latency_ms=elapsed_ms,
                is_404=True,
            )
            raise SourceFetchError(
                self.source_name,
                "目标资源不存在 (404)",
                status_code=404,
                operation=operation,
                retryable=False,
            )

        if resp.status_code == 429:
            rate_circuit_manager.record_failure(
                self.source_name,
                "触发上游 429 速率限制",
                generation=gen,
                status_code=429,
                latency_ms=elapsed_ms,
            )
            raise SourceFetchError(
                self.source_name,
                "触发上游 429 速率限制",
                status_code=429,
                operation=operation,
                retryable=True,
            )

        if resp.status_code >= 400:
            rate_circuit_manager.record_failure(
                self.source_name,
                f"HTTP {resp.status_code}",
                generation=gen,
                status_code=resp.status_code,
                latency_ms=elapsed_ms,
            )
            raise SourceFetchError(
                self.source_name,
                f"HTTP {resp.status_code}",
                status_code=resp.status_code,
                operation=operation,
                retryable=resp.status_code >= 500,
            )

        rate_circuit_manager.record_success(
            self.source_name,
            generation=gen,
            latency_ms=elapsed_ms,
        )
        return resp.status_code, final_url, resp.text


__all__ = ["BaseSourceClient", "CircuitOpenError", "SourceFetchError", "is_source_enabled", "resolve_source_proxy"]

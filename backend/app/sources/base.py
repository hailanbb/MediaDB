from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import logging
import random
import time
from typing import Any
from urllib.parse import urljoin, urlsplit
import weakref

import httpx

from app.core.limiter import AcquireLease, CircuitOpenError, rate_circuit_manager
from app.core.log_archiver import redact_sensitive_text, sanitize_exception_message, sanitize_url_for_log

logger = logging.getLogger("mediadb.sources")

REDIRECT_STATUS_CODES = frozenset({301, 302, 303, 307, 308})
SENSITIVE_REDIRECT_HEADERS = frozenset({"authorization", "proxy-authorization", "cookie", "x-api-key", "x-emby-token"})

# 按事件循环隔离的异步连接池复用表，避免跨 loop/测试冲突并防止跨账号串用 header
_LOOP_CLIENT_POOLS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple[str, str, float], httpx.AsyncClient]] = (
    weakref.WeakKeyDictionary()
)


@dataclass
class HttpJsonResult:
    status_code: int
    data: Any
    final_url: str
    redirect_hops: int = 0
    headers: dict[str, str] = field(default_factory=dict)
    token_wait_ms: float = 0.0
    http_elapsed_ms: float = 0.0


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
        error_kind: str = "",
        retry_after_seconds: float | None = None,
        retry_after_at: datetime | None = None,
        attempts: int = 1,
        redirect_hops: int = 0,
        token_wait_ms: float = 0.0,
        http_elapsed_ms: float = 0.0,
        final_url: str = "",
        request_sent: bool = True,
    ) -> None:
        self.source = source
        self.status_code = status_code
        self.is_blocked = is_blocked
        self.operation = operation
        self.retryable = retryable
        self.error_kind = error_kind or ("risk_blocked" if is_blocked else ("rate_limited" if status_code == 429 else "http_error"))
        self.retry_after_seconds = retry_after_seconds
        self.retry_after_at = retry_after_at
        self.attempts = max(1, int(attempts))
        self.redirect_hops = max(0, int(redirect_hops))
        self.token_wait_ms = round(float(token_wait_ms or 0.0), 2)
        self.http_elapsed_ms = round(float(http_elapsed_ms or 0.0), 2)
        self.final_url = sanitize_url_for_log(final_url) if final_url else ""
        self.request_sent = bool(request_sent)
        safe_msg = redact_sensitive_text(message)
        super().__init__(f"[{source}] {safe_msg}")


_SEMANTIC_REJECT_ERROR_KINDS = frozenset(
    {
        "id_mismatch",
        "uuid_mismatch",
        "media_type_mismatch",
        "ownership_mismatch",
        "season_mismatch",
        "season_id_mismatch",
        "missing_season_number",
        "missing_uuid",
        "invalid_payload",
        "invalid_web_html",
        "missing_required_fields",
        "parse_error",
        "incomplete_season",
        "duplicate_episode_number",
    }
)


def classify_failure_kind(exc: BaseException) -> str:
    """区分四类来源失败/跳过口径：not_sent / transport_error / semantic_reject / upstream_error。"""
    if isinstance(exc, CircuitOpenError):
        return "not_sent"
    if isinstance(exc, SourceFetchError):
        if not exc.request_sent:
            return "not_sent"
        ek = str(exc.error_kind or "").strip().lower()
        if ek in _SEMANTIC_REJECT_ERROR_KINDS:
            return "semantic_reject"
        if ek in ("timeout", "network", "task_budget_exceeded") or (exc.status_code is None and exc.retryable):
            return "transport_error"
        if exc.status_code is not None and exc.status_code >= 500:
            return "transport_error"
        return "upstream_error"
    if isinstance(exc, (httpx.HTTPError, TimeoutError, OSError)):
        return "transport_error"
    return "upstream_error"


def parse_retry_after(
    header_val: str | None,
    *,
    now: datetime | None = None,
) -> tuple[float | None, datetime | None]:
    """
    严格按 RFC 9110 第 10.2.3 节解析 Retry-After 响应头：
    - 支持非负整数/浮点秒数（如 '120'）；
    - 支持标准 HTTP-date（如 'Wed, 21 Oct 2026 07:28:00 GMT'），按响应接收时刻 now 精确换算；
    - 无法解析时返回 (None, None)，由调用方使用带抖动的指数退避。
    """
    raw = str(header_val or "").strip()
    if not raw:
        return None, None
    ref_now = (now.astimezone(timezone.utc) if now.tzinfo else now.replace(tzinfo=timezone.utc)) if now else datetime.now(timezone.utc)

    # 1. delay-seconds
    try:
        secs = float(raw)
        if secs >= 0 and secs != float("inf") and secs == secs:
            wait = max(0.0, secs)
            return wait, ref_now + timedelta(seconds=wait)
    except ValueError:
        pass

    # 2. HTTP-date
    try:
        dt = parsedate_to_datetime(raw)
        if dt is not None:
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone(timezone.utc)
            wait = max(0.0, (dt - ref_now).total_seconds())
            return wait, dt
    except (TypeError, ValueError, OverflowError):
        pass
    return None, None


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


def resolve_source_exit_mode(sources_config: dict[str, Any], source_name: str) -> str:
    """返回脱敏的出口模式标识（绝不暴露原始代理地址或凭据）"""
    global_proxy = (sources_config.get("global_proxy") or "").strip()
    scfg = sources_config.get("sources", {}).get(source_name, {})
    mode = str(scfg.get("proxy_mode", "global") or "global").strip().lower()
    if mode == "direct":
        return "direct"
    if mode == "custom":
        return "custom_proxy" if (scfg.get("custom_proxy") or "").strip() else "direct"
    return "global_proxy" if global_proxy else "direct"


def is_source_enabled(sources_config: dict[str, Any], source_name: str) -> bool:
    scfg = sources_config.get("sources", {}).get(source_name, {})
    return bool(scfg.get("enabled", True))


def _origin_tuple(url: str) -> tuple[str, str, int]:
    p = urlsplit(url)
    scheme = (p.scheme or "").lower()
    host = (p.hostname or "").lower()
    port = p.port or (443 if scheme == "https" else 80)
    return scheme, host, port


def _strip_sensitive_headers(headers: dict[str, str]) -> dict[str, str]:
    return {k: v for k, v in headers.items() if k.lower() not in SENSITIVE_REDIRECT_HEADERS}


async def close_shared_source_clients() -> None:
    """安全关闭当前事件循环复用的所有外部源异步客户端连接池"""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    pool = _LOOP_CLIENT_POOLS.pop(loop, None)
    if not pool:
        return
    for client in list(pool.values()):
        try:
            await client.aclose()
        except Exception:
            pass


class BaseSourceClient:
    source_name: str = "unknown"
    inline_retry_max_seconds: float = 15.0
    max_token_wait_seconds: float | None = None

    def __init__(self, sources_config: dict[str, Any], timeout: float = 20.0) -> None:
        self.sources_config = sources_config
        self.cfg: dict[str, Any] = sources_config.get("sources", {}).get(self.source_name, {})
        self.proxy = resolve_source_proxy(sources_config, self.source_name)
        self.exit_mode = resolve_source_exit_mode(sources_config, self.source_name)
        self.timeout = max(2.0, float(timeout))

    def _build_client(self, headers: dict[str, str] | None = None, follow_redirects: bool = False) -> httpx.AsyncClient:
        # 显式关闭 trust_env，避免 proxy=None 时被容器环境变量隐式劫持出口；默认禁用隐式重定向改由受控循环逐跳计量
        t_connect = min(10.0, self.timeout)
        return httpx.AsyncClient(
            proxy=self.proxy,
            timeout=httpx.Timeout(self.timeout, connect=t_connect, read=self.timeout, write=self.timeout, pool=t_connect),
            limits=httpx.Limits(max_connections=24, max_keepalive_connections=12, keepalive_expiry=30.0),
            headers=headers or {},
            follow_redirects=follow_redirects,
            trust_env=False,
        )

    def _get_pooled_client(self) -> tuple[httpx.AsyncClient, bool]:
        """按事件循环与 (source, proxy, timeout) 复用连接池；若子类覆写了 _build_client 则尊重之"""
        if type(self)._build_client is not BaseSourceClient._build_client:
            return self._build_client(headers={}, follow_redirects=False), True
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return self._build_client(headers={}, follow_redirects=False), True
        pool = _LOOP_CLIENT_POOLS.setdefault(loop, {})
        key = (self.source_name, self.proxy or "", round(self.timeout, 1))
        client = pool.get(key)
        if client is None or client.is_closed:
            client = self._build_client(headers={}, follow_redirects=False)
            pool[key] = client
        return client, False

    async def _send_with_controlled_redirects(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        operation: str = "",
        attempt: int = 0,
        max_redirects: int = 3,
        allow_redirects: bool = True,
        task_deadline: float | None = None,
    ) -> tuple[httpx.Response, AcquireLease, float, int, str]:
        """
        受控重定向循环：
        - 每跳独立通过 rate_circuit_manager.acquire_lease 申请配额与计量；
        - 任意异常或取消均按代次安全释放半开探测租约；
        - 跨域跳转自动剥离 Authorization/Cookie 等认证头；
        - 命中风控跳转（如 sec.douban.com）立即熔断抛错，绝不跟随。
        """
        cur_method = method.upper()
        cur_url = url
        cur_params = dict(params) if params else None
        cur_json = json_body
        cur_headers = dict(headers or {})
        total_hops = 0

        client, should_close = self._get_pooled_client()
        try:
            while True:
                if task_deadline is not None and time.monotonic() >= task_deadline:
                    raise SourceFetchError(
                        self.source_name,
                        f"任务时间预算已耗尽 (op={operation or '-'})",
                        operation=operation,
                        retryable=True,
                        error_kind="task_budget_exceeded",
                        attempts=attempt + 1,
                        redirect_hops=total_hops,
                        request_sent=False,
                    )

                eff_max_wait: float | None = self.max_token_wait_seconds
                if task_deadline is not None:
                    rem_budget = max(0.0, task_deadline - time.monotonic())
                    eff_max_wait = rem_budget if eff_max_wait is None else min(eff_max_wait, rem_budget)
                lease = await rate_circuit_manager.acquire_lease(
                    self.source_name,
                    operation=operation,
                    is_redirect_hop=(total_hops > 0),
                    is_retry=(attempt > 0 and total_hops == 0),
                    max_wait_seconds=eff_max_wait,
                    defer_send_accounting=True,
                )
                req_kwargs: dict[str, Any] = {
                    "params": cur_params,
                    "json": cur_json,
                    "headers": cur_headers,
                }
                if task_deadline is not None:
                    rem_after_wait = task_deadline - time.monotonic()
                    if rem_after_wait <= 0.35:
                        rate_circuit_manager.cancel_lease_before_send(lease, reason="task_budget_exceeded")
                        raise SourceFetchError(
                            self.source_name,
                            f"令牌等待后任务剩余时间预算不足 ({rem_after_wait:.2f}s, op={operation or '-'})",
                            operation=operation,
                            retryable=True,
                            error_kind="task_budget_exceeded",
                            attempts=attempt + 1,
                            redirect_hops=total_hops,
                            token_wait_ms=lease.token_wait_ms,
                            final_url=cur_url,
                            request_sent=False,
                        )
                    tight_timeout = min(float(self.timeout), max(0.5, rem_after_wait - 0.15))
                    if tight_timeout < float(self.timeout):
                        req_kwargs["timeout"] = tight_timeout
                # 真正发起网络传输边界才累加发送账本（与响应/失败/在途取消严格对账）
                rate_circuit_manager.commit_lease_send(lease)
                t0 = time.perf_counter()
                try:
                    resp = await client.request(
                        cur_method,
                        cur_url,
                        **req_kwargs,
                    )
                except asyncio.CancelledError:
                    rate_circuit_manager.record_in_flight_cancel(lease)
                    raise
                except httpx.HTTPError as exc:
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    is_to = isinstance(exc, httpx.TimeoutException)
                    err_desc = sanitize_exception_message(exc, max_len=240)
                    rate_circuit_manager.record_failure(
                        self.source_name,
                        f"网络错误({operation or '-'}): {err_desc}",
                        generation=lease.generation,
                        is_timeout=is_to,
                        latency_ms=elapsed_ms,
                        operation=operation,
                        lease=lease,
                    )
                    raise SourceFetchError(
                        self.source_name,
                        f"网络请求失败({operation or '-'}): {err_desc}",
                        operation=operation,
                        retryable=True,
                        error_kind="timeout" if is_to else "network_error",
                        attempts=attempt + 1,
                        redirect_hops=total_hops,
                        token_wait_ms=lease.token_wait_ms,
                        http_elapsed_ms=elapsed_ms,
                        final_url=cur_url,
                        request_sent=True,
                    ) from exc
                except BaseException:
                    rate_circuit_manager.record_in_flight_cancel(lease)
                    raise

                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                final_url = str(resp.url)

                if allow_redirects and resp.status_code in REDIRECT_STATUS_CODES:
                    location = (resp.headers.get("Location") or "").strip()
                    if not location:
                        return resp, lease, elapsed_ms, total_hops, final_url

                    next_url = urljoin(final_url, location)
                    next_scheme = (urlsplit(next_url).scheme or "").lower()
                    if next_scheme not in ("http", "https"):
                        rate_circuit_manager.record_failure(
                            self.source_name,
                            f"非法重定向协议: {next_scheme or 'empty'}",
                            generation=lease.generation,
                            status_code=resp.status_code,
                            latency_ms=elapsed_ms,
                            operation=operation,
                            lease=lease,
                        )
                        raise SourceFetchError(
                            self.source_name,
                            f"拒绝非法重定向协议 ({next_scheme or 'empty'})",
                            status_code=resp.status_code,
                            operation=operation,
                            retryable=False,
                            error_kind="invalid_redirect",
                            attempts=attempt + 1,
                            redirect_hops=total_hops,
                            token_wait_ms=lease.token_wait_ms,
                            http_elapsed_ms=elapsed_ms,
                            final_url=next_url,
                        )

                    if self.source_name == "douban" and "sec.douban.com" in next_url.lower():
                        rate_circuit_manager.record_failure(
                            self.source_name,
                            f"触发豆瓣风控跳转 ({resp.status_code} -> sec.douban.com)",
                            immediate_trip=True,
                            generation=lease.generation,
                            status_code=resp.status_code,
                            is_risk_block=True,
                            latency_ms=elapsed_ms,
                            operation=operation,
                            lease=lease,
                        )
                        raise SourceFetchError(
                            self.source_name,
                            "触发豆瓣风控拦截 (sec.douban.com)",
                            status_code=resp.status_code,
                            is_blocked=True,
                            operation=operation,
                            retryable=True,
                            error_kind="risk_blocked",
                            attempts=attempt + 1,
                            redirect_hops=total_hops,
                            token_wait_ms=lease.token_wait_ms,
                            http_elapsed_ms=elapsed_ms,
                            final_url=next_url,
                        )

                    if total_hops >= max_redirects:
                        rate_circuit_manager.record_failure(
                            self.source_name,
                            f"重定向超过上限 ({max_redirects} 跳)",
                            generation=lease.generation,
                            status_code=resp.status_code,
                            latency_ms=elapsed_ms,
                            operation=operation,
                            lease=lease,
                        )
                        raise SourceFetchError(
                            self.source_name,
                            f"重定向超过上限 ({max_redirects} 跳)",
                            status_code=resp.status_code,
                            operation=operation,
                            retryable=False,
                            error_kind="redirect_limit",
                            attempts=attempt + 1,
                            redirect_hops=total_hops,
                            token_wait_ms=lease.token_wait_ms,
                            http_elapsed_ms=elapsed_ms,
                            final_url=next_url,
                        )

                    # 当前跳转已完成，释放本跳探测态并计一次连接正常跳转（非业务 valid_ok）；下一跳将重新申请配额
                    rate_circuit_manager.record_success(
                        self.source_name,
                        generation=lease.generation,
                        latency_ms=elapsed_ms,
                        business_valid=False,
                        operation=operation,
                        lease=lease,
                    )
                    if _origin_tuple(final_url) != _origin_tuple(next_url):
                        cur_headers = _strip_sensitive_headers(cur_headers)
                    if resp.status_code == 303 or (resp.status_code in (301, 302) and cur_method == "POST"):
                        cur_method = "GET"
                        cur_json = None
                    cur_url = next_url
                    cur_params = None
                    total_hops += 1
                    continue

                return resp, lease, elapsed_ms, total_hops, final_url
        finally:
            if should_close:
                try:
                    await client.aclose()
                except Exception:
                    pass

    async def request_json_with_meta(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        retries: int = 2,
        operation: str = "",
        max_redirects: int = 3,
        task_deadline: float | None = None,
        inline_retry_max_seconds: float | None = None,
        target_key: str = "",
    ) -> HttpJsonResult:
        if target_key and operation:
            iso_hit, iso_until = rate_circuit_manager.is_item_isolated(self.source_name, operation, target_key)
            if iso_hit:
                raise SourceFetchError(
                    self.source_name,
                    f"单条参数异常已隔离至 {iso_until.isoformat() if iso_until else '-'}",
                    status_code=400,
                    operation=operation,
                    retryable=False,
                    error_kind="item_400_isolated",
                    retry_after_at=iso_until,
                    request_sent=False,
                )
        max_inline = self.inline_retry_max_seconds if inline_retry_max_seconds is None else max(0.0, float(inline_retry_max_seconds))
        last_err: Exception | None = None

        for attempt in range(max(0, int(retries)) + 1):
            try:
                resp, lease, elapsed_ms, hops, final_url = await self._send_with_controlled_redirects(
                    method,
                    url,
                    params=params,
                    json_body=json_body,
                    headers=headers,
                    operation=operation,
                    attempt=attempt,
                    max_redirects=max_redirects,
                    allow_redirects=True,
                    task_deadline=task_deadline,
                )
            except SourceFetchError as exc:
                last_err = exc
                if exc.retryable and exc.error_kind in ("timeout", "network_error") and attempt < retries:
                    backoff = min(15.0, (1.5 ** attempt) + random.uniform(0.2, 0.8))
                    if task_deadline is None or (time.monotonic() + backoff + 1.0) < task_deadline:
                        await asyncio.sleep(backoff)
                        continue
                raise

            if self.source_name == "douban" and "sec.douban.com" in final_url.lower():
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"触发豆瓣风控跳转 ({resp.status_code} / sec.douban.com)",
                    immediate_trip=True,
                    generation=lease.generation,
                    status_code=resp.status_code,
                    is_risk_block=True,
                    latency_ms=elapsed_ms,
                    operation=operation,
                    lease=lease,
                )
                raise SourceFetchError(
                    self.source_name,
                    "触发豆瓣风控拦截 (sec.douban.com)",
                    status_code=resp.status_code,
                    is_blocked=True,
                    operation=operation,
                    retryable=True,
                    error_kind="risk_blocked",
                    attempts=attempt + 1,
                    redirect_hops=hops,
                    token_wait_ms=lease.token_wait_ms,
                    http_elapsed_ms=elapsed_ms,
                    final_url=final_url,
                )

            if resp.status_code == 429:
                recv_now = datetime.now(timezone.utc)
                ra_secs, ra_at = parse_retry_after(resp.headers.get("Retry-After"), now=recv_now)
                ra_source = "header"
                if ra_secs is None or ra_at is None:
                    ra_source = "local_fallback"
                    ra_secs = min(30.0, (2.0 ** attempt) + random.uniform(0.25, 1.0))
                    ra_at = recv_now + timedelta(seconds=ra_secs)
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"触发 429 频控 (op={operation or '-'}, Retry-After={ra_secs:.1f}s, src={ra_source})",
                    generation=lease.generation,
                    status_code=429,
                    latency_ms=elapsed_ms,
                    operation=operation,
                    retry_after_at=ra_at,
                    lease=lease,
                    retry_after_source=ra_source,
                )
                # 短等待且有剩余重试机会且未超预算：足额等待到上游允许时刻后再试，绝不早于 Retry-After 发送
                can_wait_inline = (
                    attempt < retries
                    and ra_secs <= max_inline
                    and (task_deadline is None or (time.monotonic() + ra_secs) < task_deadline)
                )
                if can_wait_inline:
                    while True:
                        rem_sleep = (ra_at - datetime.now(timezone.utc)).total_seconds()
                        if rem_sleep <= 0:
                            break
                        await asyncio.sleep(rem_sleep + 0.005)
                    continue
                raise SourceFetchError(
                    self.source_name,
                    f"触发上游 429 速率限制 (Retry-After={ra_secs:.1f}s, src={ra_source})",
                    status_code=429,
                    operation=operation,
                    retryable=True,
                    error_kind="rate_limited",
                    retry_after_seconds=round(ra_secs, 2),
                    retry_after_at=ra_at,
                    attempts=attempt + 1,
                    redirect_hops=hops,
                    token_wait_ms=lease.token_wait_ms,
                    http_elapsed_ms=elapsed_ms,
                    final_url=final_url,
                )

            if resp.status_code == 404:
                rate_circuit_manager.record_success(
                    self.source_name,
                    generation=lease.generation,
                    latency_ms=elapsed_ms,
                    is_404=True,
                    operation=operation,
                    lease=lease,
                )
                raise SourceFetchError(
                    self.source_name,
                    "目标资源不存在 (404)",
                    status_code=404,
                    operation=operation,
                    retryable=False,
                    error_kind="not_found",
                    attempts=attempt + 1,
                    redirect_hops=hops,
                    token_wait_ms=lease.token_wait_ms,
                    http_elapsed_ms=elapsed_ms,
                    final_url=final_url,
                )

            if resp.status_code in (401, 403, 418):
                is_douban_block = self.source_name == "douban" and resp.status_code in (403, 418)
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"HTTP {resp.status_code} 鉴权失败或风控拦截 (op={operation or '-'})",
                    immediate_trip=is_douban_block,
                    generation=lease.generation,
                    status_code=resp.status_code,
                    is_risk_block=is_douban_block,
                    latency_ms=elapsed_ms,
                    operation=operation,
                    lease=lease,
                )
                raise SourceFetchError(
                    self.source_name,
                    f"HTTP {resp.status_code} 鉴权失败或风控拦截",
                    status_code=resp.status_code,
                    is_blocked=is_douban_block,
                    operation=operation,
                    retryable=is_douban_block,
                    error_kind="risk_blocked" if is_douban_block else "auth_error",
                    attempts=attempt + 1,
                    redirect_hops=hops,
                    token_wait_ms=lease.token_wait_ms,
                    http_elapsed_ms=elapsed_ms,
                    final_url=final_url,
                )

            if resp.status_code >= 500:
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"上游服务异常 HTTP {resp.status_code} (op={operation or '-'})",
                    generation=lease.generation,
                    status_code=resp.status_code,
                    latency_ms=elapsed_ms,
                    operation=operation,
                    lease=lease,
                )
                if attempt < retries:
                    backoff = min(15.0, (1.5 ** attempt) + random.uniform(0.2, 0.8))
                    if task_deadline is None or (time.monotonic() + backoff) < task_deadline:
                        await asyncio.sleep(backoff)
                        continue
                raise SourceFetchError(
                    self.source_name,
                    f"上游 HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    operation=operation,
                    retryable=True,
                    error_kind="upstream_5xx",
                    attempts=attempt + 1,
                    redirect_hops=hops,
                    token_wait_ms=lease.token_wait_ms,
                    http_elapsed_ms=elapsed_ms,
                    final_url=final_url,
                )

            if resp.status_code >= 400:
                eff_err_cls = "item_400_isolated" if (resp.status_code == 400 and target_key) else ("unknown_400" if resp.status_code == 400 else "http_4xx")
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"HTTP {resp.status_code} (op={operation or '-'})",
                    generation=lease.generation,
                    status_code=resp.status_code,
                    latency_ms=elapsed_ms,
                    operation=operation,
                    lease=lease,
                    target_key=target_key if resp.status_code == 400 else "",
                    error_class=eff_err_cls,
                )
                raise SourceFetchError(
                    self.source_name,
                    f"HTTP {resp.status_code}",
                    status_code=resp.status_code,
                    operation=operation,
                    retryable=False,
                    error_kind=eff_err_cls,
                    attempts=attempt + 1,
                    redirect_hops=hops,
                    token_wait_ms=lease.token_wait_ms,
                    http_elapsed_ms=elapsed_ms,
                    final_url=final_url,
                )

            if resp.status_code == 202:
                try:
                    data_202 = resp.json() if resp.content else {}
                except Exception:
                    data_202 = {"message": (resp.text or "")[:200]}
                rate_circuit_manager.record_success(
                    self.source_name,
                    generation=lease.generation,
                    latency_ms=elapsed_ms,
                    business_valid=False,
                    operation=operation,
                    lease=lease,
                )
                return HttpJsonResult(
                    status_code=202,
                    data=data_202,
                    final_url=final_url,
                    redirect_hops=hops,
                    headers={k.lower(): v for k, v in resp.headers.items()},
                    token_wait_ms=lease.token_wait_ms,
                    http_elapsed_ms=elapsed_ms,
                )

            try:
                data = resp.json()
            except Exception as exc:
                err_desc = sanitize_exception_message(exc, max_len=200)
                rate_circuit_manager.record_failure(
                    self.source_name,
                    f"JSON 解析失败({operation or '-'}): {err_desc}",
                    generation=lease.generation,
                    status_code=resp.status_code,
                    latency_ms=elapsed_ms,
                    operation=operation,
                    lease=lease,
                )
                raise SourceFetchError(
                    self.source_name,
                    f"JSON 解析失败: {err_desc}",
                    status_code=resp.status_code,
                    operation=operation,
                    retryable=False,
                    error_kind="parse_error",
                    attempts=attempt + 1,
                    redirect_hops=hops,
                    token_wait_ms=lease.token_wait_ms,
                    http_elapsed_ms=elapsed_ms,
                    final_url=final_url,
                ) from exc

            rate_circuit_manager.record_success(
                self.source_name,
                generation=lease.generation,
                latency_ms=elapsed_ms,
                operation=operation,
                lease=lease,
                defer_business=operation in {"douban_subject", "douban_search", "tmdb_detail",
                                             "tmdb_season_zh", "tmdb_season_en", "bangumi_subject",
                                             "bangumi_persons", "bangumi_characters", "bangumi_episodes"},
            )
            return HttpJsonResult(
                status_code=resp.status_code,
                data=data,
                final_url=final_url,
                redirect_hops=hops,
                headers={k.lower(): v for k, v in resp.headers.items()},
                token_wait_ms=lease.token_wait_ms,
                http_elapsed_ms=elapsed_ms,
            )

        raise SourceFetchError(
            self.source_name,
            f"请求重试后失败: {sanitize_exception_message(last_err) if last_err else 'unknown'}",
            operation=operation,
            retryable=True,
            error_kind="retry_exhausted",
            attempts=max(1, int(retries) + 1),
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
        max_redirects: int = 3,
        task_deadline: float | None = None,
        target_key: str = "",
    ) -> dict[str, Any] | list[Any]:
        res = await self.request_json_with_meta(
            method,
            url,
            params=params,
            json_body=json_body,
            headers=headers,
            retries=retries,
            operation=operation,
            max_redirects=max_redirects,
            task_deadline=task_deadline,
            target_key=target_key,
        )
        return res.data

    async def request_text(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        follow_redirects: bool = True,
        operation: str = "",
        max_redirects: int = 3,
        task_deadline: float | None = None,
        target_key: str = "",
    ) -> tuple[int, str, str]:
        if target_key and operation:
            iso_hit, iso_until = rate_circuit_manager.is_item_isolated(self.source_name, operation, target_key)
            if iso_hit:
                raise SourceFetchError(
                    self.source_name,
                    f"单条参数异常已隔离至 {iso_until.isoformat() if iso_until else '-'}",
                    status_code=400,
                    operation=operation,
                    retryable=False,
                    error_kind="item_400_isolated",
                    retry_after_at=iso_until,
                    request_sent=False,
                )
        resp, lease, elapsed_ms, hops, final_url = await self._send_with_controlled_redirects(
            "GET",
            url,
            headers=headers,
            operation=operation,
            attempt=0,
            max_redirects=max_redirects,
            allow_redirects=follow_redirects,
            task_deadline=task_deadline,
        )

        if self.source_name == "douban" and ("sec.douban.com" in final_url.lower() or resp.status_code in (403, 418)):
            rate_circuit_manager.record_failure(
                self.source_name,
                f"触发豆瓣风控拦截 (HTTP {resp.status_code})",
                immediate_trip=True,
                generation=lease.generation,
                status_code=resp.status_code,
                is_risk_block=True,
                latency_ms=elapsed_ms,
                operation=operation,
                lease=lease,
            )
            raise SourceFetchError(
                self.source_name,
                f"触发豆瓣风控拦截 (HTTP {resp.status_code})",
                status_code=resp.status_code,
                is_blocked=True,
                operation=operation,
                retryable=True,
                error_kind="risk_blocked",
                redirect_hops=hops,
                token_wait_ms=lease.token_wait_ms,
                http_elapsed_ms=elapsed_ms,
                final_url=final_url,
            )

        if resp.status_code == 404:
            rate_circuit_manager.record_success(
                self.source_name,
                generation=lease.generation,
                latency_ms=elapsed_ms,
                is_404=True,
                operation=operation,
                lease=lease,
            )
            raise SourceFetchError(
                self.source_name,
                "目标资源不存在 (404)",
                status_code=404,
                operation=operation,
                retryable=False,
                error_kind="not_found",
                redirect_hops=hops,
                token_wait_ms=lease.token_wait_ms,
                http_elapsed_ms=elapsed_ms,
                final_url=final_url,
            )

        if resp.status_code == 429:
            recv_now = datetime.now(timezone.utc)
            ra_secs, ra_at = parse_retry_after(resp.headers.get("Retry-After"), now=recv_now)
            ra_source = "header"
            if ra_secs is None or ra_at is None:
                ra_source = "local_fallback"
                ra_secs = 5.0
                ra_at = recv_now + timedelta(seconds=ra_secs)
            rate_circuit_manager.record_failure(
                self.source_name,
                f"触发上游 429 速率限制 (Retry-After={ra_secs:.1f}s, src={ra_source})",
                generation=lease.generation,
                status_code=429,
                latency_ms=elapsed_ms,
                operation=operation,
                retry_after_at=ra_at,
                lease=lease,
                retry_after_source=ra_source,
            )
            raise SourceFetchError(
                self.source_name,
                f"触发上游 429 速率限制 (Retry-After={ra_secs:.1f}s)",
                status_code=429,
                operation=operation,
                retryable=True,
                error_kind="rate_limited",
                retry_after_seconds=round(ra_secs, 2),
                retry_after_at=ra_at,
                redirect_hops=hops,
                token_wait_ms=lease.token_wait_ms,
                http_elapsed_ms=elapsed_ms,
                final_url=final_url,
            )

        if resp.status_code >= 400:
            eff_err_cls = (
                "upstream_5xx"
                if resp.status_code >= 500
                else ("item_400_isolated" if (resp.status_code == 400 and target_key) else ("unknown_400" if resp.status_code == 400 else "http_4xx"))
            )
            rate_circuit_manager.record_failure(
                self.source_name,
                f"HTTP {resp.status_code} (op={operation or '-'})",
                generation=lease.generation,
                status_code=resp.status_code,
                latency_ms=elapsed_ms,
                operation=operation,
                lease=lease,
                target_key=target_key if resp.status_code == 400 else "",
                error_class=eff_err_cls,
            )
            raise SourceFetchError(
                self.source_name,
                f"HTTP {resp.status_code}",
                status_code=resp.status_code,
                operation=operation,
                retryable=resp.status_code >= 500,
                error_kind=eff_err_cls,
                redirect_hops=hops,
                token_wait_ms=lease.token_wait_ms,
                http_elapsed_ms=elapsed_ms,
                final_url=final_url,
            )

        body = resp.text
        if operation == "douban_web_subject" and (
            "sec.douban.com" in body.lower() or "检测到有异常请求" in body or "<title>禁止访问</title>" in body
        ):
            rate_circuit_manager.record_failure(
                self.source_name, "豆瓣网页端返回风控拦截页", status_code=resp.status_code,
                immediate_trip=True, is_risk_block=True, operation=operation, latency_ms=elapsed_ms, lease=lease,
            )
            raise SourceFetchError(self.source_name, "豆瓣网页拦截", status_code=resp.status_code,
                                   is_blocked=True, operation=operation, retryable=True, error_kind="risk_blocked")
        rate_circuit_manager.record_success(
            self.source_name,
            generation=lease.generation,
            latency_ms=elapsed_ms,
            operation=operation,
            lease=lease,
            defer_business=operation == "douban_web_subject",
        )
        return resp.status_code, final_url, body


__all__ = [
    "BaseSourceClient",
    "CircuitOpenError",
    "HttpJsonResult",
    "SourceFetchError",
    "close_shared_source_clients",
    "is_source_enabled",
    "parse_retry_after",
    "resolve_source_exit_mode",
    "resolve_source_proxy",
]

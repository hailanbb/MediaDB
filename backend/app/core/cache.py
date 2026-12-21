from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import time
from collections import OrderedDict
from typing import Any
import weakref

from app.core.config import get_settings


class MemoryTTLCache:
    """进程内异步 LRU + TTL 缓存（支持 Redis 与无 Redis 共享目录跨进程版本戳失效，锁按事件循环隔离）"""

    def __init__(self, max_entries: int = 8000) -> None:
        self._max_entries = max_entries
        self._store: OrderedDict[str, tuple[float, int, Any]] = OrderedDict()
        self._locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()
        self._hits = 0
        self._misses = 0
        self._redis_clients: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = weakref.WeakKeyDictionary()
        self._redis_url_seen: str = ""

    def _epoch_file(self) -> Path:
        return get_settings().resolved_data_dir / ".cache_epoch"

    def _read_shared_epoch_ns(self) -> int:
        p = self._epoch_file()
        try:
            st = p.stat()
            return int(st.st_mtime_ns)
        except OSError:
            return 0

    def _bump_shared_epoch(self) -> int:
        """无 Redis 拆分部署（如 SQLite 共享卷多进程）通过单调递增 epoch 文件通知其他进程立即失效本地缓存"""
        p = self._epoch_file()
        try:
            p.parent.mkdir(parents=True, exist_ok=True)
            prev_ns = 0
            try:
                prev_ns = int(p.stat().st_mtime_ns)
            except OSError:
                pass
            now_ns = max(time.time_ns(), prev_ns + 1_000_000)
            p.write_text(str(now_ns), encoding="utf-8")
            os.utime(p, ns=(now_ns, now_ns))
            return now_ns
        except OSError:
            return time.time_ns()

    def _get_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[loop] = lock
        return lock

    def _get_redis_client(self) -> Any | None:
        url = (get_settings().redis_url or "").strip()
        if not url:
            return None
        try:
            import redis.asyncio as redis_async  # type: ignore[import-untyped]
        except ImportError:
            return None
        loop = asyncio.get_running_loop()
        if self._redis_url_seen != url:
            self._redis_clients.clear()
            self._redis_url_seen = url
        client = self._redis_clients.get(loop)
        if client is None:
            client = redis_async.from_url(url, encoding="utf-8", decode_responses=True, socket_connect_timeout=1.5, socket_timeout=1.5)
            self._redis_clients[loop] = client
        return client

    async def ping_backend(self) -> tuple[bool, str]:
        url = (get_settings().redis_url or "").strip()
        if not url:
            return True, "memory_lru"
        client = self._get_redis_client()
        if client is None:
            return False, "redis package not installed"
        try:
            ok = await client.ping()
            return bool(ok), "redis" if ok else "ping failed"
        except Exception as exc:
            return False, str(exc)[:160]

    async def get(self, key: str) -> Any | None:
        client = self._get_redis_client()
        if client is not None:
            try:
                raw = await client.get(f"mediadb:cache:{key}")
                if raw is not None:
                    self._hits += 1
                    return json.loads(raw)
                self._misses += 1
                return None
            except Exception:
                pass
        shared_epoch = self._read_shared_epoch_ns()
        async with self._get_lock():
            item = self._store.get(key)
            if item is None:
                self._misses += 1
                return None
            expires_at, stored_epoch, value = item
            if expires_at < time.monotonic() or (shared_epoch > 0 and stored_epoch < shared_epoch):
                self._store.pop(key, None)
                self._misses += 1
                return None
            self._store.move_to_end(key)
            self._hits += 1
            return value

    async def set(self, key: str, value: Any, ttl_seconds: int = 300) -> None:
        client = self._get_redis_client()
        if client is not None:
            try:
                await client.set(f"mediadb:cache:{key}", json.dumps(value, ensure_ascii=False, default=str), ex=max(1, int(ttl_seconds)))
                return
            except Exception:
                pass
        shared_epoch = self._read_shared_epoch_ns()
        async with self._get_lock():
            expires_at = time.monotonic() + ttl_seconds
            self._store[key] = (expires_at, shared_epoch, value)
            self._store.move_to_end(key)
            while len(self._store) > self._max_entries:
                self._store.popitem(last=False)

    async def delete(self, key: str) -> None:
        client = self._get_redis_client()
        if client is not None:
            try:
                await client.delete(f"mediadb:cache:{key}")
            except Exception:
                pass
        else:
            self._bump_shared_epoch()
        async with self._get_lock():
            self._store.pop(key, None)

    async def delete_prefix(self, prefix: str) -> int:
        removed = 0
        client = self._get_redis_client()
        if client is not None:
            try:
                rkeys = [k async for k in client.scan_iter(match=f"mediadb:cache:{prefix}*", count=200)]
                if rkeys:
                    removed += int(await client.delete(*rkeys))
            except Exception:
                pass
        else:
            self._bump_shared_epoch()
        async with self._get_lock():
            keys = [k for k in self._store if k.startswith(prefix)]
            for k in keys:
                self._store.pop(k, None)
            removed += len(keys)
        return removed

    async def clear(self) -> None:
        client = self._get_redis_client()
        if client is not None:
            try:
                rkeys = [k async for k in client.scan_iter(match="mediadb:cache:*", count=500)]
                if rkeys:
                    await client.delete(*rkeys)
            except Exception:
                pass
        else:
            self._bump_shared_epoch()
        async with self._get_lock():
            self._store.clear()

    def stats(self) -> dict[str, Any]:
        backend = "redis" if (get_settings().redis_url or "").strip() else "memory_lru"
        return {
            "backend": backend,
            "entries": len(self._store),
            "max_entries": self._max_entries,
            "hits": self._hits,
            "misses": self._misses,
        }


cache = MemoryTTLCache(max_entries=10000)

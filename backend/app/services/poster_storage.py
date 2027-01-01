from __future__ import annotations

from contextlib import contextmanager
import io
import json
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any
from urllib.parse import urlsplit
import uuid

import httpx
from PIL import Image, ImageDraw

from app.core.config import get_settings
from app.core.limiter import rate_circuit_manager
from app.core.log_archiver import sanitize_exception_message, sanitize_url_for_log
from app.sources.base import resolve_source_proxy
from app.sources.douban import is_douban_placeholder_image

logger = logging.getLogger(__name__)

_STATS_LOCK = threading.Lock()
_STORAGE_STATS_CACHE: dict[str, dict[str, int]] = {}
_RECONCILE_IN_FLIGHT: set[str] = set()
_LAST_RECONCILE_DURATION_MS: float | None = None
_LAST_ATTEMPTS: dict[str, dict[str, Any]] = {}
_POSTER_VERSIONS: dict[tuple[str, str], str] = {}
_VERSION_SEQ = 0


def get_last_reconcile_duration_ms() -> float | None:
    with _STATS_LOCK:
        if _LAST_RECONCILE_DURATION_MS is not None:
            return _LAST_RECONCILE_DURATION_MS
    persisted = _load_persisted_storage_stats()
    if persisted is not None and persisted.get("reconcile_duration_ms") is not None:
        return float(persisted["reconcile_duration_ms"])
    return None


def get_reconcile_status() -> dict[str, Any]:
    """返回海报存储盘点状态（上次盘点耗时与时间戳），零磁盘遍历开销。"""
    root_key = _posters_root_key()
    with _STATS_LOCK:
        entry = dict(_STORAGE_STATS_CACHE[root_key]) if root_key in _STORAGE_STATS_CACHE else None
        is_scanning = root_key in _RECONCILE_IN_FLIGHT
        last_dur = _LAST_RECONCILE_DURATION_MS
    if entry is None:
        entry = _load_persisted_storage_stats()
        if entry is not None:
            with _STATS_LOCK:
                _STORAGE_STATS_CACHE.setdefault(root_key, dict(entry))
    dur_ms = last_dur
    if dur_ms is None and entry is not None and entry.get("reconcile_duration_ms") is not None:
        dur_ms = float(entry["reconcile_duration_ms"])
    reconciled_at = None
    if entry is not None:
        reconciled_at = entry.get("last_reconciled_at")
    return {
        "last_attempt": _LAST_ATTEMPTS.get(root_key),
        "last_delta_at": (entry or {}).get("last_delta_at"),
        "last_reconcile_duration_ms": dur_ms,
        "last_reconciled_at": int(reconciled_at) if reconciled_at is not None else None,
        "scanning": is_scanning,
    }


def needs_periodic_reconcile(max_age_seconds: int = 86400) -> bool:
    """v1.2.16 P1-4：若持久化快照在 max_age_seconds（默认 24h）内已校准，冷启动免全盘 stat，仅依赖增量统计与低频校准。"""
    st = get_reconcile_status()
    if st.get("scanning"):
        return False
    last_ts = st.get("last_reconciled_at")
    if last_ts is None or int(last_ts) <= 0:
        return True
    return (time.time() - float(last_ts)) >= max(300.0, float(max_age_seconds))


def _posters_root() -> Path:
    return get_settings().posters_dir.resolve()


def _posters_root_key() -> str:
    return str(_posters_root())


def _stats_persist_file() -> Path:
    return get_settings().resolved_data_dir / ".poster_storage_stats.json"


@contextmanager
def _stats_write_guard():
    """Linux 容器在本机共享数据卷序列化快照读改写，不在 NAS 上加锁。"""
    with _STATS_LOCK:
        if os.name != "posix":
            yield
            return
        import fcntl
        path = _stats_persist_file().with_suffix(".lock")
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield


def _persist_storage_stats_entry(entry: dict[str, int]) -> None:
    """将海报存储统计原子持久化到 data_dir 隐藏快照文件（唯一临时文件名防多线程/Windows 争抢）"""
    p = _stats_persist_file()
    tmp = p.with_name(f".poster_storage_stats.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(
            json.dumps({"posters_root": _posters_root_key(), **entry}, ensure_ascii=False),
            encoding="utf-8",
        )
        os.replace(tmp, p)
    except OSError:
        tmp.unlink(missing_ok=True)


def _load_persisted_storage_stats() -> dict[str, int] | None:
    p = _stats_persist_file()
    if not p.exists() or not p.is_file():
        return None
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or data.get("posters_root") != _posters_root_key():
            return None
        out_entry: dict[str, int] = {
            "work_posters_count": max(0, int(data.get("work_posters_count", 0))),
            "people_posters_count": max(0, int(data.get("people_posters_count", 0))),
            "poster_bytes": max(0, int(data.get("poster_bytes", 0))),
            "checked_at": int(data.get("checked_at", int(time.time()))),
        }
        if data.get("last_reconciled_at") is not None:
            out_entry["last_reconciled_at"] = int(data["last_reconciled_at"])
        if data.get("reconcile_duration_ms") is not None:
            out_entry["reconcile_duration_ms"] = int(data["reconcile_duration_ms"])
        if data.get("last_delta_at") is not None:
            out_entry["last_delta_at"] = int(data["last_delta_at"])
        return out_entry
    except Exception:
        return None


def _is_people_rel(rel_path: str) -> bool:
    cleaned = rel_path.lstrip("/").replace("\\", "/")
    return cleaned == "people" or cleaned.startswith("people/")


def _bump_file_mtime_monotonic(dest: Path, prev_mtime_ns: int) -> str:
    """写盘后保证文件 mtime_ns 严格单调递增，使跨进程读取与重启后的 ?v= 版本戳始终一致且变化可见"""
    try:
        st = dest.stat()
        cur_ns = int(st.st_mtime_ns)
        if prev_mtime_ns > 0 and cur_ns <= prev_mtime_ns:
            new_ns = prev_mtime_ns + 1_000_000
            os.utime(dest, ns=(new_ns, new_ns))
            st = dest.stat()
        return f"{int(st.st_mtime_ns)}_{int(st.st_size)}"
    except OSError:
        return ""


def _record_poster_version(rel_path: str, explicit_ver: str = "") -> str:
    global _VERSION_SEQ
    cleaned = rel_path.lstrip("/").replace("\\", "/")
    with _STATS_LOCK:
        _VERSION_SEQ += 1
        ver = explicit_ver or f"{int(time.time() * 1000)}_{_VERSION_SEQ}"
        _POSTER_VERSIONS[(_posters_root_key(), cleaned)] = ver
    return ver


def _trigger_background_reconcile(*, on_done: Any = None) -> bool:
    """后台守护线程单飞触发磁盘盘点，绝不在主 HTTP/巡检协程内同步等待海量 NAS 遍历（v1.2.12 H7）"""
    root_key = _posters_root_key()
    with _STATS_LOCK:
        if root_key in _RECONCILE_IN_FLIGHT:
            return False
        _RECONCILE_IN_FLIGHT.add(root_key)

    def _run() -> None:
        try:
            reconcile_storage_stats()
        except Exception as exc:
            logger.warning("后台海报目录盘点异常: %s", sanitize_exception_message(exc, max_len=200))
        finally:
            with _STATS_LOCK:
                _RECONCILE_IN_FLIGHT.discard(root_key)
            if callable(on_done):
                try:
                    on_done()
                except Exception:
                    pass

    t = threading.Thread(target=_run, name="mediadb-poster-reconcile", daemon=True)
    t.start()
    return True


async def trigger_background_reconcile_async(*, lock_ttl_seconds: int = 1800) -> bool:
    """
    v1.2.12 H7：异步非阻塞触发后台海报目录对账（进程内单飞 + 多实例 Redis 互斥锁）：
    - 绝不 await 等待盘点完成，调度器主循环可严格按 300s 节拍推进；
    - 多实例部署时借助 Redis NX 锁防止重复遍历 NAS；盘点结束后异步释放锁。
    """
    import asyncio
    from app.core.cache import cache

    root_key = _posters_root_key()
    with _STATS_LOCK:
        if root_key in _RECONCILE_IN_FLIGHT:
            return False

    lock_key = "mediadb:poster_reconcile:lock"
    lock_token = f"{os.getpid()}:{uuid.uuid4().hex[:8]}"
    redis_client = cache._get_redis_client() if (get_settings().redis_url or "").strip() else None
    redis_acquired = False
    if redis_client is not None:
        try:
            redis_acquired = bool(await redis_client.set(lock_key, lock_token, nx=True, ex=max(60, int(lock_ttl_seconds))))
            if not redis_acquired:
                return False
        except Exception:
            redis_acquired = False

    loop = asyncio.get_running_loop()

    def _release_redis() -> None:
        if not redis_acquired or redis_client is None:
            return

        async def _del_lock() -> None:
            try:
                lua = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"
                await redis_client.eval(lua, 1, lock_key, lock_token)
            except Exception:
                pass

        try:
            loop.call_soon_threadsafe(lambda: asyncio.create_task(_del_lock()))
        except RuntimeError:
            pass

    started = _trigger_background_reconcile(on_done=_release_redis)
    if not started and redis_acquired:
        _release_redis()
    return started


def _apply_storage_delta(is_people: bool, delta_count: int, delta_bytes: int) -> None:
    if delta_count == 0 and delta_bytes == 0:
        return
    root_key = _posters_root_key()
    with _stats_write_guard():
        entry = dict(_load_persisted_storage_stats() or _STORAGE_STATS_CACHE.get(root_key) or {}) or None
        if entry is None:
            entry = {
                "work_posters_count": 0,
                "people_posters_count": 0,
                "poster_bytes": 0,
                "checked_at": int(time.time()),
            }
            _STORAGE_STATS_CACHE[root_key] = entry
        if is_people:
            entry["people_posters_count"] = max(0, entry["people_posters_count"] + delta_count)
        else:
            entry["work_posters_count"] = max(0, entry["work_posters_count"] + delta_count)
        entry["poster_bytes"] = max(0, entry["poster_bytes"] + delta_bytes)
        entry["checked_at"] = int(time.time())
        entry["last_delta_at"] = time.time_ns()
        _STORAGE_STATS_CACHE[root_key] = entry
        _persist_storage_stats_entry(dict(entry))


def bucket_work_dir(media_type: str, tmdb_id: int) -> Path:
    """作品海报数字分桶目录：depth=2 兼容默认路径；depth>=3 支持亿级 ID 且单目录恒定 ≤ 100"""
    depth = max(2, int(get_settings().poster_bucket_depth or 2))
    if depth >= 3:
        b1 = f"b1_{tmdb_id // 1_000_000:02d}"
        b2 = f"b2_{(tmdb_id // 10_000) % 100:02d}"
        b3 = f"b3_{(tmdb_id // 100) % 100:02d}"
        return Path(media_type) / b1 / b2 / b3 / str(tmdb_id)
    b1 = f"b1_{tmdb_id // 100000:02d}"
    b2 = f"b2_{(tmdb_id // 1000) % 100:02d}"
    return Path(media_type) / b1 / b2 / str(tmdb_id)


def poster_rel_path(media_type: str, tmdb_id: int, ext: str = "jpg") -> str:
    return (bucket_work_dir(media_type, tmdb_id) / f"poster.{ext}").as_posix()


def person_avatar_rel_path(person_id: int, ext: str = "jpg") -> str:
    """演职员海报数字分桶目录：全局去重存储，兼容 2 级与 3 级分桶"""
    depth = max(2, int(get_settings().poster_bucket_depth or 2))
    if depth >= 3:
        b1 = f"b1_{person_id // 1_000_000:02d}"
        b2 = f"b2_{(person_id // 10_000) % 100:02d}"
        b3 = f"b3_{(person_id // 100) % 100:02d}"
        return (Path("people") / b1 / b2 / b3 / f"{person_id}.{ext}").as_posix()
    b1 = f"b1_{person_id // 10000:02d}"
    b2 = f"b2_{(person_id // 100) % 100:02d}"
    return (Path("people") / b1 / b2 / f"{person_id}.{ext}").as_posix()


def resolve_local_poster_file(rel_path: str) -> Path:
    root_dir = _posters_root()
    cleaned = rel_path.lstrip("/").replace("\\", "/")
    target = (root_dir / cleaned).resolve()
    try:
        target.relative_to(root_dir)
    except ValueError as exc:
        raise ValueError("非法海报路径") from exc
    return target


def validate_image_bytes(raw_bytes: bytes) -> tuple[str, tuple[int, int]]:
    """使用 Pillow 校验下载或上传的图片合法性并返回真实扩展名与尺寸"""
    if not raw_bytes or len(raw_bytes) < 64:
        raise ValueError("图片内容为空或损坏")
    with Image.open(io.BytesIO(raw_bytes)) as img:
        img.verify()
    with Image.open(io.BytesIO(raw_bytes)) as img2:
        fmt = (img2.format or "JPEG").upper()
        size = img2.size
    ext_map = {"JPEG": "jpg", "JPG": "jpg", "PNG": "png", "WEBP": "webp"}
    return ext_map.get(fmt, "jpg"), size


def delete_local_poster(rel_path: str | None) -> bool:
    """安全删除本地海报/头像文件并增量扣减存储统计缓存"""
    if not rel_path:
        return False
    cleaned = rel_path.lstrip("/").replace("\\", "/")
    try:
        target = resolve_local_poster_file(cleaned)
    except ValueError:
        return False
    if not target.exists() or not target.is_file():
        return False
    try:
        old_size = target.stat().st_size
        target.unlink()
    except OSError:
        return False
    with _STATS_LOCK:
        _POSTER_VERSIONS.pop((_posters_root_key(), cleaned), None)
    _apply_storage_delta(_is_people_rel(cleaned), -1, -old_size)
    return True


def save_poster_bytes(
    media_type: str,
    tmdb_id: int,
    raw_bytes: bytes,
    *,
    previous_rel_path: str | None = None,
) -> tuple[str, tuple[int, int]]:
    """持久化保存作品主海报，增量维护存储统计并更新版本戳"""
    ext, size = validate_image_bytes(raw_bytes)
    rel = poster_rel_path(media_type, tmdb_id, ext=ext)
    dest = resolve_local_poster_file(rel)
    dest.parent.mkdir(parents=True, exist_ok=True)

    delta_count = 0
    delta_bytes = 0
    prev_mtime_ns = 0
    if dest.exists() and dest.is_file():
        try:
            st_old = dest.stat()
            delta_bytes -= st_old.st_size
            prev_mtime_ns = int(st_old.st_mtime_ns)
        except OSError:
            pass
    else:
        delta_count += 1

    for old_ext in ("jpg", "png", "webp"):
        old_file = dest.parent / f"poster.{old_ext}"
        if old_file != dest and old_file.exists():
            try:
                old_sz = old_file.stat().st_size
                old_file.unlink()
                delta_count -= 1
                delta_bytes -= old_sz
            except OSError:
                pass

    dest.write_bytes(raw_bytes)
    disk_ver = _bump_file_mtime_monotonic(dest, prev_mtime_ns)
    delta_bytes += len(raw_bytes)
    _apply_storage_delta(False, delta_count, delta_bytes)
    _record_poster_version(rel, explicit_ver=disk_ver)

    if previous_rel_path and previous_rel_path.lstrip("/").replace("\\", "/") != rel:
        delete_local_poster(previous_rel_path)

    return rel, size


def save_person_avatar_bytes(
    person_id: int,
    raw_bytes: bytes,
    *,
    previous_rel_path: str | None = None,
) -> tuple[str, tuple[int, int]]:
    """持久化保存演职员海报（头像），增量维护存储统计并更新版本戳"""
    ext, size = validate_image_bytes(raw_bytes)
    rel = person_avatar_rel_path(person_id, ext=ext)
    dest = resolve_local_poster_file(rel)
    dest.parent.mkdir(parents=True, exist_ok=True)

    delta_count = 0
    delta_bytes = 0
    prev_mtime_ns = 0
    if dest.exists() and dest.is_file():
        try:
            st_old = dest.stat()
            delta_bytes -= st_old.st_size
            prev_mtime_ns = int(st_old.st_mtime_ns)
        except OSError:
            pass
    else:
        delta_count += 1

    for old_ext in ("jpg", "png", "webp"):
        old_file = dest.parent / f"{person_id}.{old_ext}"
        if old_file != dest and old_file.exists():
            try:
                old_sz = old_file.stat().st_size
                old_file.unlink()
                delta_count -= 1
                delta_bytes -= old_sz
            except OSError:
                pass

    dest.write_bytes(raw_bytes)
    disk_ver = _bump_file_mtime_monotonic(dest, prev_mtime_ns)
    delta_bytes += len(raw_bytes)
    _apply_storage_delta(True, delta_count, delta_bytes)
    _record_poster_version(rel, explicit_ver=disk_ver)

    if previous_rel_path and previous_rel_path.lstrip("/").replace("\\", "/") != rel:
        delete_local_poster(previous_rel_path)

    return rel, size


def infer_source_from_url(url: str) -> str:
    lower = url.lower()
    if "tmdb.org" in lower:
        return "tmdb"
    if "doubanio.com" in lower or "douban.com" in lower:
        return "douban"
    if "bgm.tv" in lower or "bangumi.tv" in lower:
        return "bangumi"
    if "neodb.social" in lower:
        return "neodb"
    return "tmdb"


def build_remote_headers(url: str) -> dict[str, str]:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    }
    lower = url.lower()
    if "doubanio.com" in lower or "douban.com" in lower:
        headers["Referer"] = "https://movie.douban.com/"
    elif "bgm.tv" in lower or "bangumi.tv" in lower:
        headers["Referer"] = "https://bgm.tv/"
    return headers


async def download_and_persist_poster(
    media_type: str,
    tmdb_id: int,
    source_url: str,
    sources_config: dict[str, Any],
) -> str | None:
    """下载作品主海报并永久落盘本地两级分桶目录（过滤占位图，独立记录图片 CDN 统计）"""
    if not source_url or not source_url.startswith(("http://", "https://")):
        return None
    if is_douban_placeholder_image(source_url):
        rate_circuit_manager.record_image_request(urlsplit(source_url).hostname or "douban", is_placeholder=True)
        return None
    src = infer_source_from_url(source_url)
    host = urlsplit(source_url).hostname or src
    proxy = resolve_source_proxy(sources_config, src)
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=25.0, follow_redirects=True, trust_env=False) as client:
            resp = await client.get(source_url, headers=build_remote_headers(source_url))
            if resp.status_code != 200 or not resp.content:
                rate_circuit_manager.record_image_request(host, ok=False, status_code=resp.status_code)
                logger.warning(
                    "下载作品海报失败 (%s:%s, HTTP %s): %s",
                    media_type,
                    tmdb_id,
                    resp.status_code,
                    sanitize_url_for_log(source_url),
                )
                return None
            rate_circuit_manager.record_image_request(host, ok=True, status_code=200)
            rel, _ = save_poster_bytes(media_type, tmdb_id, resp.content)
            return rel
    except Exception as exc:
        rate_circuit_manager.record_image_request(host, ok=False)
        logger.warning(
            "下载作品海报异常 (%s:%s): %s (%s)",
            media_type,
            tmdb_id,
            sanitize_exception_message(exc, max_len=200),
            sanitize_url_for_log(source_url),
        )
        return None


async def download_and_persist_person_avatar(
    person_id: int,
    source_url: str,
    sources_config: dict[str, Any],
) -> str | None:
    """下载演职员海报（头像）并永久落盘本地人物分桶目录（过滤已知豆瓣占位头像，独立记账图片主机）"""
    if not source_url or not source_url.startswith(("http://", "https://")):
        return None
    if is_douban_placeholder_image(source_url):
        rate_circuit_manager.record_image_request(urlsplit(source_url).hostname or "douban", is_placeholder=True)
        return None
    src = infer_source_from_url(source_url)
    host = urlsplit(source_url).hostname or src
    proxy = resolve_source_proxy(sources_config, src)
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=20.0, follow_redirects=True, trust_env=False) as client:
            resp = await client.get(source_url, headers=build_remote_headers(source_url))
            if resp.status_code != 200 or not resp.content:
                rate_circuit_manager.record_image_request(host, ok=False, status_code=resp.status_code)
                logger.warning(
                    "下载演职员头像失败 (person=%s, HTTP %s): %s",
                    person_id,
                    resp.status_code,
                    sanitize_url_for_log(source_url),
                )
                return None
            rate_circuit_manager.record_image_request(host, ok=True, status_code=200)
            rel, _ = save_person_avatar_bytes(person_id, resp.content)
            return rel
    except Exception as exc:
        rate_circuit_manager.record_image_request(host, ok=False)
        logger.warning(
            "下载演职员头像异常 (person=%s): %s (%s)",
            person_id,
            sanitize_exception_message(exc, max_len=200),
            sanitize_url_for_log(source_url),
        )
        return None


def generate_demo_card_bytes(
    bg_top: tuple[int, int, int],
    bg_bottom: tuple[int, int, int],
    width: int = 360,
    height: int = 540,
) -> bytes:
    """为离线演示样本生成渐变本地海报图，确保无代理/未配 Key 时演示界面同样完整不裂图"""
    img = Image.new("RGB", (width, height), bg_top)
    draw = ImageDraw.Draw(img)
    for y in range(height):
        ratio = y / max(1, height - 1)
        r = int(bg_top[0] * (1 - ratio) + bg_bottom[0] * ratio)
        g = int(bg_top[1] * (1 - ratio) + bg_bottom[1] * ratio)
        b = int(bg_top[2] * (1 - ratio) + bg_bottom[2] * ratio)
        draw.line([(0, y), (width, y)], fill=(r, g, b))
    # 装饰框线
    pad = max(12, width // 22)
    draw.rectangle([pad, pad, width - pad, height - pad], outline=(255, 255, 255), width=2)
    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=88)
    return buf.getvalue()


def build_local_poster_url(
    public_base: str,
    rel_path: str | None,
    *,
    version: str | None = None,
) -> str | None:
    if not rel_path:
        return None
    base = public_base.rstrip("/")
    cleaned = rel_path.lstrip("/").replace("\\", "/")
    url = f"{base}/posters/{cleaned}" if base else f"/posters/{cleaned}"
    ver = version
    if ver is None:
        # 优先基于磁盘文件真实 mtime_ns+size 生成持久化版本戳：worker 换图后 API 立即可见，重启后仍保留
        try:
            target = resolve_local_poster_file(cleaned)
            if target.exists() and target.is_file():
                st = target.stat()
                ver = f"{int(st.st_mtime_ns)}_{int(st.st_size)}"
        except (ValueError, OSError):
            ver = None
        if not ver:
            with _STATS_LOCK:
                ver = _POSTER_VERSIONS.get((_posters_root_key(), cleaned))
    if ver:
        return f"{url}?v={ver}"
    return url


def _format_stats_payload(entry: dict[str, int], *, scanning: bool = False, source: str = "cache") -> dict[str, Any]:
    work_posters = entry["work_posters_count"]
    people_posters = entry["people_posters_count"]
    poster_bytes = entry["poster_bytes"]
    return {
        "posters_count": work_posters + people_posters,
        "work_posters_count": work_posters,
        "people_posters_count": people_posters,
        "posters_mb": round(poster_bytes / (1024 * 1024), 2),
        "checked_at": entry.get("checked_at"),
        "scanning": scanning,
        "source": source,
    }


def _detect_fs_type(root_dir: Path) -> str:
    """只读识别海报目录文件系统类型（如 nfs/cifs/ext4），不输出宿主机绝对路径或敏感信息。"""
    if os.name != "posix":
        return "local"
    try:
        st_dev = root_dir.stat().st_dev
        major_minor = f"{os.major(st_dev)}:{os.minor(st_dev)}"
        with open("/proc/self/mountinfo", "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                parts = line.split(" - ", 1)
                if len(parts) != 2:
                    continue
                left = parts[0].split()
                right = parts[1].split()
                if len(left) >= 3 and left[2] == major_minor and right:
                    return str(right[0])[:24]
    except Exception:
        pass
    return "posix"


def reconcile_storage_stats() -> dict[str, Any]:
    """扫描磁盘校对并刷新海报存储统计缓存（v1.2.12 H7 + v1.2.18 P1-4：记录目录数、文件读取速率与文件系统类型）"""
    global _LAST_RECONCILE_DURATION_MS
    t0 = time.perf_counter()
    root_dir = _posters_root()
    root_key = str(root_dir)
    work_posters = 0
    people_posters = 0
    poster_bytes = 0
    dirs_scanned = 0
    baseline = _load_persisted_storage_stats() or _STORAGE_STATS_CACHE.get(root_key) or {}
    fs_type = _detect_fs_type(root_dir)
    errors = 0
    if not root_dir.is_dir():
        errors += 1
    else:
        stack: list[tuple[str, bool]] = [(root_key, False)]
        while stack:
            cur_dir, cur_is_people = stack.pop()
            dirs_scanned += 1
            try:
                with os.scandir(cur_dir) as it:
                    for entry in it:
                        try:
                            if entry.is_dir(follow_symlinks=False):
                                child_is_people = cur_is_people or (cur_dir == root_key and entry.name == "people")
                                stack.append((entry.path, child_is_people))
                            elif entry.is_file(follow_symlinks=False):
                                fsize = entry.stat(follow_symlinks=False).st_size
                                poster_bytes += fsize
                                if cur_is_people:
                                    people_posters += 1
                                else:
                                    work_posters += 1
                        except OSError:
                            errors += 1
            except OSError:
                errors += 1
    dur_s = max(0.001, time.perf_counter() - t0)
    dur_ms = round(dur_s * 1000.0, 1)
    files_scanned = work_posters + people_posters
    read_rate_fps = round(files_scanned / dur_s, 1)
    now_ts = int(time.time())
    entry = {
        "work_posters_count": work_posters,
        "people_posters_count": people_posters,
        "poster_bytes": poster_bytes,
        "checked_at": now_ts,
        "last_reconciled_at": now_ts,
        "reconcile_duration_ms": int(round(dur_ms)),
    }
    with _stats_write_guard():
        latest = _load_persisted_storage_stats() or _STORAGE_STATS_CACHE.get(root_key) or {}
        changed = latest.get("last_delta_at") != baseline.get("last_delta_at")
        empty_mount = work_posters + people_posters == 0 and bool(latest.get("poster_bytes"))
        attempt = {
            "at": now_ts,
            "duration_ms": dur_ms,
            "dirs_scanned": dirs_scanned,
            "files_scanned": files_scanned,
            "read_rate_files_per_sec": read_rate_fps,
            "fs_type": fs_type,
            "read_errors": errors,
            "changed_during_scan": changed,
            "unexpected_empty": empty_mount,
            "complete": not (errors or changed or empty_mount),
        }
        _LAST_ATTEMPTS[root_key] = attempt
        if not attempt["complete"]:
            logger.warning("海报盘点未完成，保留可信基线 %s", attempt)
            return {**_format_stats_payload(latest or entry, source="partial"), **attempt}
        attempt["corrections"] = {key: entry[key] - latest.get(key, 0)
                                  for key in ("poster_bytes", "people_posters_count", "work_posters_count")}
        if latest.get("last_delta_at"):
            entry["last_delta_at"] = latest["last_delta_at"]
        _STORAGE_STATS_CACHE[root_key] = entry
        _LAST_RECONCILE_DURATION_MS = dur_ms
        _persist_storage_stats_entry(entry)
    out = _format_stats_payload(entry, scanning=False, source="reconciled")
    out["reconcile_duration_ms"] = dur_ms
    return out


def invalidate_storage_stats_cache() -> None:
    root_key = _posters_root_key()
    with _STATS_LOCK:
        _STORAGE_STATS_CACHE.pop(root_key, None)


def get_storage_stats() -> dict[str, Any]:
    """
    读取海报存储统计（主请求内严格零 os.walk）：
    1. 优先返回内存缓存；
    2. 次优加载持久化快照文件 .poster_storage_stats.json；
    3. 两级缓存均缺失（冷启动）时立即返回非阻塞「统计中」状态并在后台守护线程触发一次异步盘点。
    """
    root_key = _posters_root_key()
    with _STATS_LOCK:
        entry = _STORAGE_STATS_CACHE.get(root_key)
        is_scanning = root_key in _RECONCILE_IN_FLIGHT
    persisted = _load_persisted_storage_stats()
    if entry and (not persisted or entry == persisted):
        return _format_stats_payload(entry, scanning=is_scanning, source="memory")
    if persisted is not None:
        with _STATS_LOCK:
            _STORAGE_STATS_CACHE[root_key] = persisted
            is_scanning = root_key in _RECONCILE_IN_FLIGHT
        return _format_stats_payload(persisted, scanning=is_scanning, source="persisted_snapshot")
    _trigger_background_reconcile()
    return {
        "posters_count": 0,
        "work_posters_count": 0,
        "people_posters_count": 0,
        "posters_mb": 0.0,
        "checked_at": None,
        "scanning": True,
        "source": "initializing",
    }

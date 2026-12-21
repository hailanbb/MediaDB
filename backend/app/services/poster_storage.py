from __future__ import annotations

import io
import json
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any

import httpx
from PIL import Image, ImageDraw

from app.core.config import get_settings
from app.sources.base import resolve_source_proxy

logger = logging.getLogger(__name__)

_STATS_LOCK = threading.Lock()
_STORAGE_STATS_CACHE: dict[str, dict[str, int]] = {}
_POSTER_VERSIONS: dict[tuple[str, str], str] = {}
_VERSION_SEQ = 0


def _posters_root() -> Path:
    return get_settings().posters_dir.resolve()


def _posters_root_key() -> str:
    return str(_posters_root())


def _stats_persist_file() -> Path:
    return get_settings().resolved_data_dir / ".poster_storage_stats.json"


def _persist_storage_stats_entry(entry: dict[str, int]) -> None:
    """将海报存储统计持久化到 data_dir 隐藏快照文件（不在 posters_dir 内），重启与跨进程免冷启动 os.walk"""
    p = _stats_persist_file()
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps({"posters_root": _posters_root_key(), **entry}, ensure_ascii=False),
            encoding="utf-8",
        )
        os.replace(tmp, p)
    except OSError:
        pass


def _load_persisted_storage_stats() -> dict[str, int] | None:
    p = _stats_persist_file()
    if not p.exists() or not p.is_file():
        return None
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or data.get("posters_root") != _posters_root_key():
            return None
        return {
            "work_posters_count": max(0, int(data.get("work_posters_count", 0))),
            "people_posters_count": max(0, int(data.get("people_posters_count", 0))),
            "poster_bytes": max(0, int(data.get("poster_bytes", 0))),
            "checked_at": int(data.get("checked_at", int(time.time()))),
        }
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


def _apply_storage_delta(is_people: bool, delta_count: int, delta_bytes: int) -> None:
    if delta_count == 0 and delta_bytes == 0:
        return
    root_key = _posters_root_key()
    updated_entry: dict[str, int] | None = None
    with _STATS_LOCK:
        entry = _STORAGE_STATS_CACHE.get(root_key)
        if entry is None:
            entry = _load_persisted_storage_stats()
            if entry is not None:
                _STORAGE_STATS_CACHE[root_key] = entry
        if entry is not None:
            if is_people:
                entry["people_posters_count"] = max(0, entry["people_posters_count"] + delta_count)
            else:
                entry["work_posters_count"] = max(0, entry["work_posters_count"] + delta_count)
            entry["poster_bytes"] = max(0, entry["poster_bytes"] + delta_bytes)
            entry["checked_at"] = int(time.time())
            updated_entry = dict(entry)
    if updated_entry is not None:
        _persist_storage_stats_entry(updated_entry)
    else:
        # 尚未建立内存缓存与磁盘快照时，首次写入后立刻校对落盘，确保后续重启与跨进程冷读零 os.walk
        reconcile_storage_stats()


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
    """下载作品主海报并永久落盘本地两级分桶目录"""
    if not source_url or not source_url.startswith(("http://", "https://")):
        return None
    src = infer_source_from_url(source_url)
    proxy = resolve_source_proxy(sources_config, src)
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=25.0, follow_redirects=True) as client:
            resp = await client.get(source_url, headers=build_remote_headers(source_url))
            if resp.status_code != 200 or not resp.content:
                logger.warning("下载作品海报失败 (%s:%s, HTTP %s): %s", media_type, tmdb_id, resp.status_code, source_url)
                return None
            rel, _ = save_poster_bytes(media_type, tmdb_id, resp.content)
            return rel
    except Exception as exc:
        logger.warning("下载作品海报异常 (%s:%s): %s (%s)", media_type, tmdb_id, exc, source_url)
        return None


async def download_and_persist_person_avatar(
    person_id: int,
    source_url: str,
    sources_config: dict[str, Any],
) -> str | None:
    """下载演职员海报（头像）并永久落盘本地人物分桶目录"""
    if not source_url or not source_url.startswith(("http://", "https://")):
        return None
    src = infer_source_from_url(source_url)
    proxy = resolve_source_proxy(sources_config, src)
    try:
        async with httpx.AsyncClient(proxy=proxy, timeout=20.0, follow_redirects=True) as client:
            resp = await client.get(source_url, headers=build_remote_headers(source_url))
            if resp.status_code != 200 or not resp.content:
                logger.warning("下载演职员头像失败 (person=%s, HTTP %s): %s", person_id, resp.status_code, source_url)
                return None
            rel, _ = save_person_avatar_bytes(person_id, resp.content)
            return rel
    except Exception as exc:
        logger.warning("下载演职员头像异常 (person=%s): %s (%s)", person_id, exc, source_url)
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


def _format_stats_payload(entry: dict[str, int]) -> dict[str, Any]:
    work_posters = entry["work_posters_count"]
    people_posters = entry["people_posters_count"]
    poster_bytes = entry["poster_bytes"]
    return {
        "posters_count": work_posters + people_posters,
        "work_posters_count": work_posters,
        "people_posters_count": people_posters,
        "posters_mb": round(poster_bytes / (1024 * 1024), 2),
        "checked_at": entry["checked_at"],
    }


def reconcile_storage_stats() -> dict[str, Any]:
    """扫描磁盘校对并刷新海报存储统计缓存（仅供首次预热或定时维护调用）"""
    root_dir = _posters_root()
    root_key = str(root_dir)
    work_posters = 0
    people_posters = 0
    poster_bytes = 0
    for root, _, filenames in os.walk(root_dir):
        rel_root = Path(root).relative_to(root_dir).as_posix()
        is_people = rel_root == "people" or rel_root.startswith("people/")
        for fn in filenames:
            p = Path(root) / fn
            try:
                fsize = p.stat().st_size
                poster_bytes += fsize
                if is_people:
                    people_posters += 1
                else:
                    work_posters += 1
            except OSError:
                continue
    entry = {
        "work_posters_count": work_posters,
        "people_posters_count": people_posters,
        "poster_bytes": poster_bytes,
        "checked_at": int(time.time()),
    }
    with _STATS_LOCK:
        _STORAGE_STATS_CACHE[root_key] = entry
    _persist_storage_stats_entry(entry)
    return _format_stats_payload(entry)


def invalidate_storage_stats_cache() -> None:
    root_key = _posters_root_key()
    with _STATS_LOCK:
        _STORAGE_STATS_CACHE.pop(root_key, None)


def get_storage_stats() -> dict[str, Any]:
    """读取海报存储统计：优先内存缓存 → 持久化快照文件（跨进程/重启零 os.walk）→ 缺失时全盘校对并落盘"""
    root_key = _posters_root_key()
    with _STATS_LOCK:
        entry = _STORAGE_STATS_CACHE.get(root_key)
        if entry is not None:
            return _format_stats_payload(entry)
    persisted = _load_persisted_storage_stats()
    if persisted is not None:
        with _STATS_LOCK:
            _STORAGE_STATS_CACHE[root_key] = persisted
        return _format_stats_payload(persisted)
    return reconcile_storage_stats()

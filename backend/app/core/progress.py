"""从定时巡检记录推算复核存量变化并按需读取四源历史趋势。统一使用有界尾部解析与北京时间口径。"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
from math import ceil
from pathlib import Path
import threading
import time
from typing import Any

from app.core.log_archiver import CST_TZ, current_cst_week_key

SOURCE_HISTORY_MAX_POINTS = 2000
SOURCE_HISTORY_GAP_SECONDS = 900
_HISTORY_CACHE_LOCK = threading.Lock()
_HISTORY_CACHE: dict[tuple[str, str, str], tuple[float, tuple[tuple[str, int, int], ...], dict[str, Any]]] = {}
_BACKLOG_HISTORY_CACHE: dict[tuple[str, str], tuple[float, tuple[tuple[str, int, int], ...], dict[str, Any]]] = {}


def _classify_history_status(raw_status: Any) -> str:
    st = str(raw_status or "closed").strip().lower()
    if st in ("open", "half_open", "closed"):
        return st
    return "closed"


def read_bounded_patrol_records(
    root: Path,
    *,
    weeks: list[str],
    max_bytes_per_file: int = 512 * 1024,
    start_dt: datetime | None = None,
    end_dt: datetime | None = None,
    include_end: bool = False,
    max_points: int = SOURCE_HISTORY_MAX_POINTS,
) -> tuple[list[tuple[datetime, dict[str, Any]]], bool]:
    """
    从指定周归档目录尾部有界读取 weekly-patrol-history.jsonl：
    - 处理跨周、seek 截断首行、未写完尾行、缺文件、重复时间戳与非法字段；
    - 统一换算至北京时间（+08:00），按时间升序排列，超上限时保留最近 max_points 条并标记 truncated=True。
    """
    by_stamp: dict[datetime, dict[str, Any]] = {}
    hit_byte_ceiling = False

    seen_weeks: list[str] = []
    for w in weeks:
        if w and w not in seen_weeks:
            seen_weeks.append(w)

    for week in seen_weeks:
        hist_path = root / week / "weekly-patrol-history.jsonl"
        try:
            with hist_path.open("rb") as stream:
                file_size = stream.seek(0, 2)
                offset = max(0, file_size - max_bytes_per_file)
                if offset > 0:
                    hit_byte_ceiling = True
                stream.seek(offset)
                chunk = stream.read(max_bytes_per_file)
                lines = chunk.splitlines()
                if offset > 0 and lines:
                    # 丢弃可能被字节偏移切断的首行残片
                    lines = lines[1:]
        except OSError:
            continue

        for raw_line in lines:
            if not raw_line:
                continue
            try:
                record = json.loads(raw_line)
                if not isinstance(record, dict):
                    continue
                raw_ts = record.get("ts_cst")
                if not isinstance(raw_ts, str):
                    continue
                stamp = datetime.fromisoformat(raw_ts)
                if stamp.tzinfo is None:
                    continue
                stamp_cst = stamp.astimezone(CST_TZ)
                if start_dt is not None and stamp_cst < start_dt:
                    continue
                if end_dt is not None:
                    if include_end and stamp_cst > end_dt:
                        continue
                    if not include_end and stamp_cst >= end_dt:
                        continue
                by_stamp[stamp_cst] = record
            except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                continue

    ordered = sorted(by_stamp.items(), key=lambda x: x[0])
    truncated = hit_byte_ceiling
    if max_points > 0 and len(ordered) > max_points:
        ordered = ordered[-max_points:]
        truncated = True
    return ordered, truncated


def _patrol_points(root: Path, now: datetime) -> dict[datetime, dict[str, int]]:
    now_cst = now.astimezone(CST_TZ) if now.tzinfo is not None else now.replace(tzinfo=CST_TZ)
    start = now_cst - timedelta(hours=12, minutes=15)
    weeks = sorted({current_cst_week_key(start), current_cst_week_key(now_cst)})
    records, _ = read_bounded_patrol_records(
        root,
        weeks=weeks,
        max_bytes_per_file=512 * 1024,
        start_dt=start,
        end_dt=now_cst,
        include_end=False,
        max_points=600,
    )
    points: dict[datetime, dict[str, int]] = {}
    for stamp_cst, record in records:
        keys = ("recheck_works_total", "due_recheck_works")
        if not all(type(record.get(k)) is int and record[k] >= 0 for k in keys):
            continue
        if record["due_recheck_works"] > record["recheck_works_total"]:
            continue
        points[stamp_cst] = record
    return points


def patrol_trend(root: Path, now: datetime, current: dict[str, Any]) -> dict[str, Any]:
    """用 6h、12h 两个实际窗口估算存量消化时间，剔除中断期和不再下降的样本。"""
    now_ref = now.astimezone(CST_TZ) if now.tzinfo is not None else now.replace(tzinfo=CST_TZ)
    points = _patrol_points(root, now_ref)
    stamps = sorted(points)
    total = current["recheck_works_total"]
    trend: dict[str, Any] = {"as_of": now.isoformat(), "baseline": total, "status": "insufficient", "windows": []}
    if not total:
        trend["status"] = "empty"
        return trend
    stalled_any = False
    for hours in (3, 6, 12):
        target = now_ref - timedelta(hours=hours)
        if not stamps:
            break
        first = min(stamps, key=lambda t: abs(t - target))
        if abs(first - target) > timedelta(minutes=12):
            break
        times = [t for t in stamps if t >= first] + [now_ref]
        if len(times) < hours * 4 or any(b - a > timedelta(minutes=20) for a, b in zip(times, times[1:])):
            break
        old = points[first]
        removed = old["recheck_works_total"] - total
        rate = removed * 3600 / (now_ref - first).total_seconds()
        sample = {
            "hours": hours,
            "net_removed": removed,
            "net_per_hour": round(rate, 1),
            "due_change": current["due_recheck_works"] - old["due_recheck_works"],
        }
        previous = old.get("pending_recheck_seasons")
        if type(previous) is int and previous >= 0:
            sample["pending_seasons_change"] = current["pending_recheck_seasons"] - previous
        trend["windows"].append(sample)
        if removed <= 0:
            stalled_any = True
            continue
        if hours == 3:
            continue
        if not stalled_any:
            sample["projected_hours"] = ceil(total / rate)
            trend["status"] = "estimated"
    if stalled_any:
        trend["status"] = "stalled"
        for s in trend["windows"]:
            s.pop("projected_hours", None)

    # 原方案 2.2 节 & 复审 5.2–5.3 节：计算到期净消化速度、双 30 分钟窗趋势与防假达标指标（零破坏原有 status 契约）
    cur_due = int(current.get("due_recheck_works") or 0)
    cur_recheck_oldest = int(current.get("oldest_overdue_recheck_seconds") or 0)
    due_drain_rate_3h: float | None = None
    w3 = next((w for w in trend["windows"] if w.get("hours") == 3), None)
    if w3 is not None:
        due_drain_rate_3h = round((-float(w3.get("due_change") or 0)) / 3.0, 1)

    recent_two_30m_due_rising = False
    oldest_overdue_rising = False
    queue_sudden_drop_cooling = False
    if stamps:
        t30 = min(stamps, key=lambda t: abs(t - (now_ref - timedelta(minutes=30))))
        t60 = min(stamps, key=lambda t: abs(t - (now_ref - timedelta(minutes=60))))
        if abs(t30 - (now_ref - timedelta(minutes=30))) <= timedelta(minutes=12) and abs(t60 - (now_ref - timedelta(minutes=60))) <= timedelta(minutes=12):
            due_60 = int(points[t60].get("due_recheck_works") or 0)
            due_30 = int(points[t30].get("due_recheck_works") or 0)
            if due_30 >= due_60 and cur_due >= due_30 and (cur_due > due_60 or cur_due > 300):
                recent_two_30m_due_rising = True
            old_30 = points[t30].get("recheck_oldest_overdue_seconds")
            if type(old_30) is int and cur_recheck_oldest > old_30 + 60:
                oldest_overdue_rising = True

        # 检测“队列突降伴随豆瓣冷却延后”防误判（如 632 -> 50 但待复核总量未降）
        recent_15 = [points[t] for t in stamps if (now_ref - t) <= timedelta(minutes=20)]
        if len(recent_15) >= 2:
            max_q = max((int(r.get("db_pending_unique") or 0) for r in recent_15 if type(r.get("db_pending_unique")) is int), default=0)
            last_r = recent_15[-1]
            last_q = int(last_r.get("db_pending_unique") or 0) if type(last_r.get("db_pending_unique")) is int else 0
            db_st = str(((last_r.get("sources_5m") or {}).get("douban") or {}).get("status") or "closed")
            if max_q >= 200 and last_q <= 100 and (max_q - last_q) >= 150 and db_st in ("open", "half_open"):
                queue_sudden_drop_cooling = True

    due_congested = bool(
        cur_recheck_oldest > 3600
        or (cur_due > 300 and (recent_two_30m_due_rising or (w3 is not None and int(w3.get("due_change") or 0) > 0)))
    )
    trend["due_pressure"] = {
        "due_recheck_works": cur_due,
        "due_drain_rate_per_hour": due_drain_rate_3h,
        "recent_two_30m_due_rising": recent_two_30m_due_rising,
        "oldest_overdue_rising": oldest_overdue_rising,
        "queue_sudden_drop_cooling": queue_sudden_drop_cooling,
        "due_congested": due_congested,
        "recommended_hide_eta": bool(stalled_any or due_congested or oldest_overdue_rising),
    }
    return trend


def _recent_two_week_keys(root: Path, ref_cst: datetime) -> list[str]:
    cur_w = current_cst_week_key(ref_cst)
    prev_w = current_cst_week_key(ref_cst - timedelta(days=7))
    keys = sorted({prev_w, cur_w})
    if root.exists():
        try:
            existing = sorted(
                p.name
                for p in root.iterdir()
                if p.is_dir() and (p / "weekly-patrol-history.jsonl").is_file()
            )
            if existing:
                for w in existing[-2:]:
                    if w not in keys:
                        keys.append(w)
                keys = sorted(keys)[-2:]
        except OSError:
            pass
    return keys


def _files_signature(root: Path, weeks: list[str]) -> tuple[tuple[str, int, int], ...]:
    sigs: list[tuple[str, int, int]] = []
    for w in weeks:
        p = root / w / "weekly-patrol-history.jsonl"
        try:
            st = p.stat()
            sigs.append((w, int(st.st_mtime_ns), int(st.st_size)))
        except OSError:
            sigs.append((w, 0, 0))
    return tuple(sigs)


def query_source_patrol_history(
    root: Path,
    *,
    source: str,
    range_key: str = "6h",
    now: datetime | None = None,
    max_points: int = SOURCE_HISTORY_MAX_POINTS,
) -> dict[str, Any]:
    """
    按需读取单个数据源的巡检历史曲线（1h / 6h / available）：
    - 单次最多返回 2,000 点，超限标记 truncated=True；
    - 识别超过 15 分钟的长断点（gap_before=True，前端断开折线不插零）；
    - 识别进程重启导致的 429/风控累计读数回退（restart_reset=True，绝不产生负增量）。
    """
    now_cst = (now.astimezone(CST_TZ) if now.tzinfo is not None else now.replace(tzinfo=CST_TZ)) if now else datetime.now(CST_TZ)
    weeks = _recent_two_week_keys(root, now_cst)
    file_sig = _files_signature(root, weeks)
    cache_key = (str(root), source, range_key)

    if now is None:
        with _HISTORY_CACHE_LOCK:
            cached = _HISTORY_CACHE.get(cache_key)
            if cached is not None and (time.monotonic() - cached[0]) <= 8.0 and cached[1] == file_sig:
                return {**cached[2], "as_of": now_cst.isoformat()}

    start_dt: datetime | None = None
    if range_key == "1h":
        start_dt = now_cst - timedelta(hours=1)
    elif range_key == "6h":
        start_dt = now_cst - timedelta(hours=6)

    records, truncated = read_bounded_patrol_records(
        root,
        weeks=weeks,
        max_bytes_per_file=2 * 1024 * 1024,
        start_dt=start_dt,
        end_dt=now_cst,
        include_end=True,
        max_points=max_points,
    )

    points: list[dict[str, Any]] = []
    status_counts = {"closed": 0, "open": 0, "half_open": 0}
    counter_resets = 0
    prev_epoch: int | None = None
    prev_429: int | None = None
    prev_risk: int | None = None

    for stamp_cst, rec in records:
        s5m_all = rec.get("sources_5m")
        if not isinstance(s5m_all, dict):
            continue
        s_entry = s5m_all.get(source)
        if not isinstance(s_entry, dict):
            continue

        raw_sent = s_entry.get("sent_5m")
        if isinstance(raw_sent, bool) or not isinstance(raw_sent, int) or raw_sent < 0:
            continue

        st = _classify_history_status(s_entry.get("status"))
        status_counts[st] += 1

        raw_lat = s_entry.get("avg_latency_ms")
        avg_lat = round(float(raw_lat), 1) if isinstance(raw_lat, (int, float)) and not isinstance(raw_lat, bool) and raw_lat >= 0 else None

        raw_429 = s_entry.get("http_429")
        h429 = int(raw_429) if isinstance(raw_429, int) and not isinstance(raw_429, bool) and raw_429 >= 0 else 0

        raw_risk = s_entry.get("risk_blocks")
        risk_b = int(raw_risk) if isinstance(raw_risk, int) and not isinstance(raw_risk, bool) and raw_risk >= 0 else 0

        epoch_s = int(stamp_cst.timestamp())
        gap_before = bool(prev_epoch is not None and (epoch_s - prev_epoch) > SOURCE_HISTORY_GAP_SECONDS)
        restart_reset = bool(
            (prev_429 is not None and h429 < prev_429)
            or (prev_risk is not None and risk_b < prev_risk)
            or (s_entry.get("restart_reset") is True)
        )
        if restart_reset:
            counter_resets += 1

        op_cd = s_entry.get("operation_cooldowns")
        op_cd_list = [str(x) for x in op_cd if isinstance(x, str)] if isinstance(op_cd, list) else None
        raw_rps = s_entry.get("rate_per_sec")
        rps_val = float(raw_rps) if isinstance(raw_rps, (int, float)) and not isinstance(raw_rps, bool) and raw_rps > 0 else None
        raw_roles = s_entry.get("sampled_roles")
        roles_list = [str(x) for x in raw_roles if isinstance(x, str)] if isinstance(raw_roles, list) else None

        points.append(
            {
                "ts_cst": stamp_cst.isoformat(),
                "time_label": stamp_cst.strftime("%H:%M:%S"),
                "epoch": epoch_s,
                "status": st,
                "sent_5m": raw_sent,
                "avg_latency_ms": avg_lat,
                "http_429": h429,
                "risk_blocks": risk_b,
                "operation_cooldowns": op_cd_list,
                "rate_per_sec": rps_val,
                "sampled_roles": roles_list,
                "restart_reset": restart_reset,
                "gap_before": gap_before,
            }
        )
        prev_epoch = epoch_s
        prev_429 = h429
        prev_risk = risk_b

    from_iso = points[0]["ts_cst"] if points else (start_dt.isoformat() if start_dt else None)
    to_iso = points[-1]["ts_cst"] if points else None
    result = {
        "source": source,
        "range": range_key,
        "from": from_iso,
        "to": to_iso,
        "as_of": now_cst.isoformat(),
        "truncated": truncated,
        "total_points": len(points),
        "gap_break_seconds": SOURCE_HISTORY_GAP_SECONDS,
        "status_counts": status_counts,
        "counter_resets": counter_resets,
        "points": points,
    }
    if now is None:
        with _HISTORY_CACHE_LOCK:
            _HISTORY_CACHE[cache_key] = (time.monotonic(), file_sig, result)
    return result


def query_backlog_patrol_history(
    root: Path,
    *,
    range_key: str = "24h",
    now: datetime | None = None,
    max_points: int = SOURCE_HISTORY_MAX_POINTS,
) -> dict[str, Any]:
    """
    按需读取全库积压巡检历史三线趋势（6h / 24h / available）：
    - 蓝线 recheck_works_total（全库待复核总量）
    - 橙线 due_recheck_works（按计划已到期作品）
    - 绿线 db_pending_unique（数据库全队列去重等待作品，旧日志缺字段时返回 null 不插零）
    - 超过 15 分钟长断点标记 gap_before=True，前端断开折线不插零。
    """
    now_cst = (now.astimezone(CST_TZ) if now.tzinfo is not None else now.replace(tzinfo=CST_TZ)) if now else datetime.now(CST_TZ)
    weeks = _recent_two_week_keys(root, now_cst)
    file_sig = _files_signature(root, weeks)
    cache_key = (str(root), range_key)

    if now is None:
        with _HISTORY_CACHE_LOCK:
            cached = _BACKLOG_HISTORY_CACHE.get(cache_key)
            if cached is not None and (time.monotonic() - cached[0]) <= 8.0 and cached[1] == file_sig:
                return {**cached[2], "as_of": now_cst.isoformat()}

    start_dt: datetime | None = None
    if range_key == "6h":
        start_dt = now_cst - timedelta(hours=6)
    elif range_key == "24h":
        start_dt = now_cst - timedelta(hours=24)

    records, truncated = read_bounded_patrol_records(
        root,
        weeks=weeks,
        max_bytes_per_file=2 * 1024 * 1024,
        start_dt=start_dt,
        end_dt=now_cst,
        include_end=True,
        max_points=max_points,
    )

    points: list[dict[str, Any]] = []
    prev_epoch: int | None = None

    def _opt_nonneg_int(val: Any) -> int | None:
        if type(val) is int and val >= 0:
            return val
        return None

    for stamp_cst, rec in records:
        total_w = _opt_nonneg_int(rec.get("recheck_works_total"))
        due_w = _opt_nonneg_int(rec.get("due_recheck_works"))
        if total_w is None or due_w is None or due_w > total_w:
            continue
        epoch_s = int(stamp_cst.timestamp())
        gap_before = bool(prev_epoch is not None and (epoch_s - prev_epoch) > SOURCE_HISTORY_GAP_SECONDS)
        planned_due_val = _opt_nonneg_int(rec.get("planned_due_works"))
        eligible_now_val = _opt_nonneg_int(rec.get("eligible_now_works"))
        if eligible_now_val is None:
            eligible_now_val = due_w
        db_st_hist = str(((rec.get("sources_5m") or {}).get("douban") or {}).get("status") or "")
        points.append(
            {
                "ts_cst": stamp_cst.isoformat(),
                "time_label": stamp_cst.strftime("%H:%M:%S"),
                "epoch": epoch_s,
                "recheck_works_total": total_w,
                "due_recheck_works": due_w,
                "planned_due_works": planned_due_val,
                "eligible_now_works": eligible_now_val,
                "db_pending_unique": _opt_nonneg_int(rec.get("db_pending_unique")),
                "dispatched": _opt_nonneg_int(rec.get("dispatched")),
                "oldest_overdue_seconds": _opt_nonneg_int(rec.get("oldest_overdue_seconds")),
                "recheck_oldest_overdue_seconds": _opt_nonneg_int(rec.get("recheck_oldest_overdue_seconds")),
                "pending_recheck_seasons": _opt_nonneg_int(rec.get("pending_recheck_seasons")),
                "douban_status": db_st_hist or None,
                "app_version": str(rec.get("app_version") or "") or None,
                "gap_before": gap_before,
            }
        )
        prev_epoch = epoch_s

    from_iso = points[0]["ts_cst"] if points else (start_dt.isoformat() if start_dt else None)
    to_iso = points[-1]["ts_cst"] if points else None
    delta: dict[str, int] | None = None
    if len(points) >= 2:
        delta = {
            "recheck_works_total": points[-1]["recheck_works_total"] - points[0]["recheck_works_total"],
            "due_recheck_works": points[-1]["due_recheck_works"] - points[0]["due_recheck_works"],
        }

    result = {
        "range": range_key,
        "from": from_iso,
        "to": to_iso,
        "as_of": now_cst.isoformat(),
        "truncated": truncated,
        "total_points": len(points),
        "gap_break_seconds": SOURCE_HISTORY_GAP_SECONDS,
        "delta": delta,
        "points": points,
    }
    if now is None:
        with _HISTORY_CACHE_LOCK:
            _BACKLOG_HISTORY_CACHE[cache_key] = (time.monotonic(), file_sig, result)
    return result

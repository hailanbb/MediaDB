"""从定时巡检记录推算复核存量变化并按需读取四源历史趋势。统一使用有界尾部解析与北京时间口径。"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
from math import ceil
from pathlib import Path
import re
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


def read_bounded_patrol_records_with_meta(
    root: Path,
    *,
    weeks: list[str],
    max_bytes_per_file: int = 6 * 1024 * 1024,
    chunk_bytes: int = 512 * 1024,
    start_dt: datetime | None = None,
    end_dt: datetime | None = None,
    include_end: bool = False,
    max_points: int = SOURCE_HISTORY_MAX_POINTS,
) -> tuple[list[tuple[datetime, dict[str, Any]]], bool, dict[str, Any]]:
    """
    v1.2.15 P0-D：按目标时间窗从尾部向前分块读取 weekly-patrol-history.jsonl：
    - 彻底消除固定 512 KiB 尾部截断导致跨周 12h/24h 窗口丢失的问题；
    - 同时兼容周目录 root/<YYYY-Www>/weekly-patrol-history.jsonl 与平铺根目录 root/weekly-patrol-history.jsonl；
    - 正确处理跨块换行拼接、未写完尾行跳过、重复时间戳去重，并输出可观测 read_meta。
    """
    by_stamp: dict[datetime, dict[str, Any]] = {}
    hit_byte_ceiling = False
    total_bytes_read = 0
    malformed_lines_skipped = 0
    files_read: list[str] = []

    seen_paths: list[Path] = []
    seen_path_strs: set[str] = set()
    for w in weeks:
        if w:
            cand = root / w / "weekly-patrol-history.jsonl"
            s_cand = str(cand)
            if s_cand not in seen_path_strs and cand.is_file():
                seen_path_strs.add(s_cand)
                seen_paths.append(cand)
    flat_cand = root / "weekly-patrol-history.jsonl"
    if str(flat_cand) not in seen_path_strs and flat_cand.is_file():
        seen_paths.append(flat_cand)

    eff_max_bytes = max(64 * 1024, int(max_bytes_per_file))
    eff_chunk = max(32 * 1024, min(eff_max_bytes, int(chunk_bytes)))

    for hist_path in seen_paths:
        try:
            with hist_path.open("rb") as stream:
                file_size = stream.seek(0, 2)
                if file_size <= 0:
                    continue
                files_read.append(hist_path.name if hist_path.parent == root else f"{hist_path.parent.name}/{hist_path.name}")
                read_limit_start = max(0, file_size - eff_max_bytes)
                cursor = file_size
                carry_right = b""
                earliest_in_file: datetime | None = None
                file_hit_ceiling = False
                is_very_tail = True

                while cursor > read_limit_start:
                    next_pos = max(read_limit_start, cursor - eff_chunk)
                    to_read = cursor - next_pos
                    stream.seek(next_pos)
                    buf = stream.read(to_read)
                    total_bytes_read += len(buf)
                    combined = buf + carry_right
                    raw_lines = combined.splitlines()

                    # 最末块若不以换行结尾，末尾可能为写入中的半行残片：安全跳过，绝不报错
                    if is_very_tail and combined and not combined.endswith(b"\n") and raw_lines:
                        raw_lines = raw_lines[:-1]
                        malformed_lines_skipped += 1
                    is_very_tail = False

                    if next_pos > 0 and raw_lines:
                        # 首行被块边界切断，留给前一块拼接；若即将触达文件字节上限则丢弃残片
                        carry_right = raw_lines[0]
                        lines_to_parse = raw_lines[1:]
                    else:
                        carry_right = b""
                        lines_to_parse = raw_lines

                    for raw_line in lines_to_parse:
                        if not raw_line:
                            continue
                        try:
                            record = json.loads(raw_line)
                            if not isinstance(record, dict):
                                malformed_lines_skipped += 1
                                continue
                            raw_ts = record.get("ts_cst")
                            if not isinstance(raw_ts, str):
                                malformed_lines_skipped += 1
                                continue
                            stamp = datetime.fromisoformat(raw_ts)
                            if stamp.tzinfo is None:
                                malformed_lines_skipped += 1
                                continue
                            stamp_cst = stamp.astimezone(CST_TZ)
                            if earliest_in_file is None or stamp_cst < earliest_in_file:
                                earliest_in_file = stamp_cst
                            if start_dt is not None and stamp_cst < start_dt:
                                continue
                            if end_dt is not None:
                                if include_end and stamp_cst > end_dt:
                                    continue
                                if not include_end and stamp_cst >= end_dt:
                                    continue
                            by_stamp[stamp_cst] = record
                        except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                            malformed_lines_skipped += 1
                            continue

                    cursor = next_pos
                    if start_dt is not None and earliest_in_file is not None and earliest_in_file <= start_dt:
                        break
                    if cursor == read_limit_start and read_limit_start > 0:
                        file_hit_ceiling = True
                        break
                if file_hit_ceiling:
                    hit_byte_ceiling = True
        except OSError:
            continue

    ordered = sorted(by_stamp.items(), key=lambda x: x[0])
    truncated = hit_byte_ceiling
    if max_points > 0 and len(ordered) > max_points:
        ordered = ordered[-max_points:]
        truncated = True
    meta = {
        "files_read": files_read,
        "bytes_read": total_bytes_read,
        "max_bytes_per_file": eff_max_bytes,
        "byte_ceiling_hit": hit_byte_ceiling,
        "malformed_lines_skipped": malformed_lines_skipped,
        "coverage_start": ordered[0][0].isoformat() if ordered else None,
        "coverage_end": ordered[-1][0].isoformat() if ordered else None,
        "points_loaded": len(ordered),
    }
    return ordered, truncated, meta


def read_bounded_patrol_records(
    root: Path,
    *,
    weeks: list[str],
    max_bytes_per_file: int = 6 * 1024 * 1024,
    start_dt: datetime | None = None,
    end_dt: datetime | None = None,
    include_end: bool = False,
    max_points: int = SOURCE_HISTORY_MAX_POINTS,
) -> tuple[list[tuple[datetime, dict[str, Any]]], bool]:
    """向后兼容封装：从指定周目录按时间窗向前分块读取巡检历史。"""
    ordered, truncated, _ = read_bounded_patrol_records_with_meta(
        root,
        weeks=weeks,
        max_bytes_per_file=max_bytes_per_file,
        start_dt=start_dt,
        end_dt=end_dt,
        include_end=include_end,
        max_points=max_points,
    )
    return ordered, truncated


def _patrol_points_with_meta(root: Path, now: datetime) -> tuple[dict[datetime, dict[str, Any]], dict[str, Any]]:
    now_cst = now.astimezone(CST_TZ) if now.tzinfo is not None else now.replace(tzinfo=CST_TZ)
    start = now_cst - timedelta(hours=24, minutes=15)
    weeks = sorted({current_cst_week_key(start), current_cst_week_key(now_cst)})
    records, truncated, read_meta = read_bounded_patrol_records_with_meta(
        root,
        weeks=weeks,
        max_bytes_per_file=6 * 1024 * 1024,
        start_dt=start,
        end_dt=now_cst,
        include_end=False,
        max_points=1200,
    )
    points: dict[datetime, dict[str, Any]] = {}
    for stamp_cst, record in records:
        keys = ("recheck_works_total", "due_recheck_works")
        if not all(type(record.get(k)) is int and record[k] >= 0 for k in keys):
            continue
        if record["due_recheck_works"] > record["recheck_works_total"]:
            continue
        points[stamp_cst] = record
    read_meta["truncated"] = truncated
    return points, read_meta


def _patrol_points(root: Path, now: datetime) -> dict[datetime, dict[str, Any]]:
    pts, _ = _patrol_points_with_meta(root, now)
    return pts


def patrol_trend(root: Path, now: datetime, current: dict[str, Any]) -> dict[str, Any]:
    """用 6h、12h 两个实际窗口估算存量消化时间，并联合 1h/3h/6h/12h 与 24h 电视剧严格完成检测波动与扩库趋势门槛。"""
    now_ref = now.astimezone(CST_TZ) if now.tzinfo is not None else now.replace(tzinfo=CST_TZ)
    points, read_meta = _patrol_points_with_meta(root, now_ref)
    stamps = sorted(points)
    total = current["recheck_works_total"]

    # 计算近 24h / 6h 电视剧严格完成、全库严格完成与全库主体可用各自独立净变化（供扩库门槛与首页分别展示）
    tv_strict_delta_24h: int | None = None
    strict_complete_delta_24h: int | None = None
    core_ready_delta_24h: int | None = None
    strict_complete_delta_6h: int | None = None
    core_ready_delta_6h: int | None = None
    cur_tv_comp = (current.get("tv_progress") or {}).get("complete") if isinstance(current.get("tv_progress"), dict) else None
    cur_all_dual = (current.get("work_readiness_dual") or {}).get("all") if isinstance(current.get("work_readiness_dual"), dict) else None
    cur_all_strict = cur_all_dual.get("complete") if isinstance(cur_all_dual, dict) and type(cur_all_dual.get("complete")) is int else None
    cur_all_core = cur_all_dual.get("core_ready") if isinstance(cur_all_dual, dict) and type(cur_all_dual.get("core_ready")) is int else None
    if stamps:
        target_24h = now_ref - timedelta(hours=24)
        p24 = min(stamps, key=lambda t: abs(t - target_24h))
        if abs(p24 - target_24h) <= timedelta(minutes=20):
            if type(cur_tv_comp) is int:
                old_tv = points[p24].get("tv_progress")
                if isinstance(old_tv, dict) and type(old_tv.get("complete")) is int:
                    tv_strict_delta_24h = int(cur_tv_comp) - int(old_tv["complete"])
            old_dual_24 = (points[p24].get("work_readiness_dual") or {}).get("all") if isinstance(points[p24].get("work_readiness_dual"), dict) else None
            if isinstance(old_dual_24, dict):
                if cur_all_strict is not None and type(old_dual_24.get("complete")) is int:
                    strict_complete_delta_24h = int(cur_all_strict) - int(old_dual_24["complete"])
                if cur_all_core is not None and type(old_dual_24.get("core_ready")) is int:
                    core_ready_delta_24h = int(cur_all_core) - int(old_dual_24["core_ready"])
        target_6h = now_ref - timedelta(hours=6)
        p6 = min(stamps, key=lambda t: abs(t - target_6h))
        if abs(p6 - target_6h) <= timedelta(minutes=12):
            old_dual_6 = (points[p6].get("work_readiness_dual") or {}).get("all") if isinstance(points[p6].get("work_readiness_dual"), dict) else None
            if isinstance(old_dual_6, dict):
                if cur_all_strict is not None and type(old_dual_6.get("complete")) is int:
                    strict_complete_delta_6h = int(cur_all_strict) - int(old_dual_6["complete"])
                if cur_all_core is not None and type(old_dual_6.get("core_ready")) is int:
                    core_ready_delta_6h = int(cur_all_core) - int(old_dual_6["core_ready"])

    trend: dict[str, Any] = {
        "as_of": now.isoformat(),
        "baseline": total,
        "status": "insufficient",
        "windows": [],
        "tv_strict_ready_delta_24h": tv_strict_delta_24h,
        "strict_complete_delta_24h": strict_complete_delta_24h,
        "core_ready_delta_24h": core_ready_delta_24h,
        "strict_complete_delta_6h": strict_complete_delta_6h,
        "core_ready_delta_6h": core_ready_delta_6h,
        "read_meta": read_meta,
    }
    if not total:
        trend["status"] = "empty"
        trend["eta_guard"] = {
            "hide_primary_eta": False,
            "reason": "empty",
            "display_text": "当前无待复核存量",
            "denominator_works": 0,
            "rate_divergence_ratio": None,
            "window_1h": None,
            "scenarios": [],
        }
        return trend

    def _measure_window(hours: int) -> dict[str, Any] | None:
        if not stamps:
            return None
        target = now_ref - timedelta(hours=hours)
        first = min(stamps, key=lambda t: abs(t - target))
        if abs(first - target) > timedelta(minutes=12):
            return None
        times = [t for t in stamps if t >= first] + [now_ref]
        if len(times) < hours * 4 or any(b - a > timedelta(minutes=20) for a, b in zip(times, times[1:])):
            return None
        old = points[first]
        removed = old["recheck_works_total"] - total
        rate = removed * 3600 / (now_ref - first).total_seconds()
        sample: dict[str, Any] = {
            "hours": hours,
            "net_removed": removed,
            "net_per_hour": round(rate, 1),
            "due_change": current["due_recheck_works"] - old["due_recheck_works"],
        }
        previous = old.get("pending_recheck_seasons")
        if type(previous) is int and previous >= 0 and type(current.get("pending_recheck_seasons")) is int:
            sample["pending_seasons_change"] = current["pending_recheck_seasons"] - previous
        return sample

    window_1h = _measure_window(1)
    stalled_any = False
    for hours in (3, 6, 12):
        sample = _measure_window(hours)
        if sample is None:
            break
        removed = int(sample["net_removed"])
        rate = float(sample["net_per_hour"])
        trend["windows"].append(sample)
        if removed <= 0 or rate <= 0:
            stalled_any = True
            continue
        if hours == 3:
            continue
        if not stalled_any:
            exact_rate = removed * 3600 / (now_ref - min(stamps, key=lambda t: abs(t - (now_ref - timedelta(hours=hours))))).total_seconds()
            sample["projected_hours"] = ceil(total / exact_rate)
            trend["status"] = "estimated"
    if stalled_any:
        trend["status"] = "stalled"
        for s in trend["windows"]:
            s.pop("projected_hours", None)

    # v1.2.14 P1-4：联合检查 1h、3h、6h、12h 短窗反增、样本断档与速率两倍以上分叉
    all_checked_windows = ([window_1h] if window_1h is not None else []) + list(trend["windows"])
    short_1h_rebound = bool(window_1h is not None and int(window_1h["net_removed"]) <= 0)
    sample_gap_detected = bool(window_1h is None or len(trend["windows"]) < 2)
    positive_rates = [float(w["net_per_hour"]) for w in all_checked_windows if float(w["net_per_hour"]) > 0]
    rate_divergence_ratio: float | None = None
    if len(positive_rates) >= 2 and min(positive_rates) > 0:
        rate_divergence_ratio = round(max(positive_rates) / min(positive_rates), 2)
    has_non_positive_checked = any(int(w["net_removed"]) <= 0 for w in all_checked_windows)
    eta_volatile = bool(
        short_1h_rebound
        or has_non_positive_checked
        or (rate_divergence_ratio is not None and rate_divergence_ratio > 2.0)
    )
    scenarios: list[dict[str, Any]] = []
    for w_s in all_checked_windows:
        r_hr = float(w_s["net_per_hour"])
        scenarios.append(
            {
                "hours": int(w_s["hours"]),
                "net_removed": int(w_s["net_removed"]),
                "net_per_hour": r_hr,
                "denominator_works": total,
                "scenario_hours": ceil(total / r_hr) if r_hr > 0 else None,
            }
        )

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
    hide_eta = bool(stalled_any or due_congested or oldest_overdue_rising or eta_volatile or sample_gap_detected)
    eta_reason = (
        "short_window_rebound"
        if short_1h_rebound
        else (
            "speed_volatile"
            if eta_volatile
            else (
                "stalled"
                if stalled_any
                else ("sample_gap" if sample_gap_detected else ("due_congested" if due_congested else "ok"))
            )
        )
    )
    trend["window_1h"] = window_1h
    trend["eta_guard"] = {
        "hide_primary_eta": hide_eta,
        "volatility_detected": eta_volatile,
        "short_1h_rebound": short_1h_rebound,
        "sample_gap_detected": sample_gap_detected,
        "rate_divergence_ratio": rate_divergence_ratio,
        "denominator_works": total,
        "reason": eta_reason,
        "display_text": "速度波动，暂不估算" if (eta_volatile or short_1h_rebound) else ("样本不足，暂不估算" if sample_gap_detected else ""),
        "window_1h": window_1h,
        "scenarios": scenarios,
    }
    trend["due_pressure"] = {
        "due_recheck_works": cur_due,
        "due_drain_rate_per_hour": due_drain_rate_3h,
        "recent_two_30m_due_rising": recent_two_30m_due_rising,
        "oldest_overdue_rising": oldest_overdue_rising,
        "queue_sudden_drop_cooling": queue_sudden_drop_cooling,
        "due_congested": due_congested,
        "volatility_hide_eta": eta_volatile,
        "recommended_hide_eta": hide_eta,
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

    records, truncated, read_meta = read_bounded_patrol_records_with_meta(
        root,
        weeks=weeks,
        max_bytes_per_file=8 * 1024 * 1024,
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
        "read_meta": read_meta,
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

    records, truncated, read_meta = read_bounded_patrol_records_with_meta(
        root,
        weeks=weeks,
        max_bytes_per_file=8 * 1024 * 1024,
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
        runnable_now_val = _opt_nonneg_int(rec.get("runnable_now_works"))
        runnable_unassigned_val = _opt_nonneg_int(rec.get("runnable_unassigned_works"))
        scan_exh = rec.get("runnable_scan_exhaustive") if isinstance(rec.get("runnable_scan_exhaustive"), bool) else None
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
                "runnable_now_works": runnable_now_val,
                "runnable_unassigned_works": runnable_unassigned_val,
                "runnable_scan_exhaustive": scan_exh,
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
        "read_meta": read_meta,
        "total_points": len(points),
        "gap_break_seconds": SOURCE_HISTORY_GAP_SECONDS,
        "delta": delta,
        "points": points,
    }
    if now is None:
        with _HISTORY_CACHE_LOCK:
            _BACKLOG_HISTORY_CACHE[cache_key] = (time.monotonic(), file_sig, result)
    return result

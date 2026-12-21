from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from typing import Any
import xml.etree.ElementTree as ET
import zipfile

IMPORT_PARSER_VERSION = "2026-12-20.v2"
MAX_TMDB_ID = 2_147_483_647
DEFAULT_MAX_UPLOAD_BYTES = 10 * 1024 * 1024
DEFAULT_MAX_XLSX_UNCOMPRESSED_BYTES = 50 * 1024 * 1024
DEFAULT_MAX_IMPORT_ROWS = 50_000

MOVIE_ALIASES = {"movie", "movies", "film", "电影", "剧场版", "影片"}
TV_ALIASES = {"tv", "show", "series", "anime", "电视剧", "剧集", "动漫", "动漫剧", "番剧", "综艺", "纪录片", "短剧"}
_PREFIX_ALT = "|".join(sorted(MOVIE_ALIASES | TV_ALIASES, key=len, reverse=True))

TMDB_URL_RE = re.compile(r"https?://(?:www\.)?themoviedb\.org/(movie|tv)/(\d{1,9})(?:[^\s,，;；]*)|themoviedb\.org/(movie|tv)/(\d{1,9})", re.IGNORECASE)
EXPLICIT_PREFIX_RE = re.compile(rf"(?<![\w])({_PREFIX_ALT})\s*[:：#=\t|/]\s*([+-]?\d{{1,10}})\b", re.IGNORECASE)
SINGLE_PREFIX_SPACE_RE = re.compile(rf"^\s*({_PREFIX_ALT})\s+([+-]?\d{{1,10}})\s*$", re.IGNORECASE)
TAGGED_ID_RE = re.compile(r"(?:\[|\{)?\b(?:tmdbid|tmdb)\s*[:：=\-_]\s*([+-]?\d{1,10})\b(?:\]|\})?", re.IGNORECASE)
PURE_NUM_LIST_RE = re.compile(r"^\s*[+-]?\d+(?:[\s,;，；、|]+[+-]?\d+)*\s*$")
NUM_TOKEN_RE = re.compile(r"[+-]?\d+")


def compute_import_preview_digest(
    raw_bytes: bytes,
    default_media_type: str,
    *,
    parser_version: str = IMPORT_PARSER_VERSION,
) -> tuple[str, str]:
    """返回 (file_sha256, preview_digest)，确保预览与正式上传的文件内容、默认类型与解析版本严格一致"""
    file_sha = hashlib.sha256(raw_bytes).hexdigest()
    mt = default_media_type if default_media_type in ("tv", "movie") else "tv"
    digest = hashlib.sha256(f"{parser_version}:{mt}:{file_sha}".encode("utf-8")).hexdigest()
    return file_sha, digest


def validate_positive_tmdb_id(val: Any) -> int | None:
    """统一正整数 TMDB ID 校验（拒绝布尔、0、负数、小数与超限整数）"""
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, int):
        return val if 1 <= val <= MAX_TMDB_ID else None
    if isinstance(val, float):
        if val.is_integer() and 1 <= int(val) <= MAX_TMDB_ID:
            return int(val)
        return None
    s = str(val).strip()
    if not s:
        return None
    if s.endswith(".0") and s[:-2].lstrip("+-").isdigit():
        s = s[:-2]
    if not re.fullmatch(r"[+-]?\d+", s):
        return None
    n = int(s)
    return n if 1 <= n <= MAX_TMDB_ID else None


def normalize_media_type(val: Any, default_media_type: str = "tv") -> str:
    if not val:
        return default_media_type
    s = str(val).strip().lower()
    if s in MOVIE_ALIASES:
        return "movie"
    if s in TV_ALIASES:
        return "tv"
    return default_media_type


def _overlaps(span: tuple[int, int], used: list[tuple[int, int]]) -> bool:
    s0, e0 = span
    return any(not (e0 <= s1 or s0 >= e1) for s1, e1 in used)


def parse_single_tmdb_input(raw_input: str, media_type_hint: str = "auto") -> tuple[str, int] | None:
    """
    严格解析单部「即时抓取入库」输入（杜绝把片名中的年份或季号当成 TMDB ID）：
    1. TMDB 官方链接（https://www.themoviedb.org/tv/304083 或 /movie/129）；
    2. 显式类型前缀（movie:129、tv:85937、电影 129、剧集:304083）；
    3. 显式标签（[tmdbid=304083]、{tmdb-85937}、tmdb:85937）；
    4. 整段输入为纯正整数 ID（如 129、1399、85937）。
    """
    s = (raw_input or "").strip()
    if not s:
        return None

    url_m = TMDB_URL_RE.search(s)
    if url_m:
        mt = (url_m.group(1) or url_m.group(3) or "").lower()
        tid = validate_positive_tmdb_id(url_m.group(2) or url_m.group(4))
        return (mt, tid) if tid else None

    pref_m = EXPLICIT_PREFIX_RE.search(s) or SINGLE_PREFIX_SPACE_RE.match(s)
    if pref_m:
        tid = validate_positive_tmdb_id(pref_m.group(2))
        return (normalize_media_type(pref_m.group(1), "tv"), tid) if tid else None

    tag_m = TAGGED_ID_RE.search(s)
    if tag_m:
        tid = validate_positive_tmdb_id(tag_m.group(1))
        return (media_type_hint, tid) if tid else None

    if re.fullmatch(r"\d{1,10}", s):
        tid = validate_positive_tmdb_id(s)
        return (media_type_hint, tid) if tid else None

    return None


def parse_smart_text_report(
    raw_text: str,
    default_media_type: str = "tv",
    *,
    max_rows: int = DEFAULT_MAX_IMPORT_ROWS,
) -> dict[str, Any]:
    """
    带行号与错因的结构化文本解析：
    - 同一行完整提取所有 TMDB 链接、类型前缀（如 movie:129 tv:85937）和 tmdb 标签；
    - 仅当整行完全符合纯数字列表语法时才接受无标签数字（合法 4 位 ID 正常录入，混排标题年份如“庆余年 2019 第 2 季”不误入队并明确报错）；
    - 统计有效数、重复数与拒绝明细。
    """
    items: list[tuple[str, int]] = []
    seen: set[tuple[str, int]] = set()
    duplicates = 0
    rejected: list[dict[str, Any]] = []
    lines = (raw_text or "").splitlines()
    if len(lines) > max_rows:
        raise ValueError(f"输入行数 ({len(lines)}) 超出上限 ({max_rows})")

    def _record_item(mt: str, raw_tid: Any, line_no: int, line_s: str) -> None:
        nonlocal duplicates
        tid = validate_positive_tmdb_id(raw_tid)
        if tid is None:
            rejected.append({"line_no": line_no, "raw": line_s[:120], "reason": f"非法 TMDB ID（仅支持正整数）: {raw_tid}"})
            return
        key = (mt, tid)
        if key in seen:
            duplicates += 1
            return
        seen.add(key)
        items.append(key)

    for line_no, raw_line in enumerate(lines, start=1):
        line_s = raw_line.strip()
        if not line_s or line_s.startswith("#"):
            continue

        used_spans: list[tuple[int, int]] = []
        matched_explicit = False

        # 1. 提取本行全部 TMDB URL
        for m in TMDB_URL_RE.finditer(line_s):
            used_spans.append(m.span())
            matched_explicit = True
            mt = (m.group(1) or m.group(3) or default_media_type).lower()
            raw_id = m.group(2) or m.group(4)
            _record_item(mt, raw_id, line_no, line_s)

        # 2. 提取本行全部显式类型前缀（支持同一行 movie:129 tv:85937 多条混排）
        for m in EXPLICIT_PREFIX_RE.finditer(line_s):
            if _overlaps(m.span(), used_spans):
                continue
            used_spans.append(m.span())
            matched_explicit = True
            mt = normalize_media_type(m.group(1), default_media_type)
            _record_item(mt, m.group(2), line_no, line_s)

        if not matched_explicit:
            sp_m = SINGLE_PREFIX_SPACE_RE.match(line_s)
            if sp_m:
                matched_explicit = True
                mt = normalize_media_type(sp_m.group(1), default_media_type)
                _record_item(mt, sp_m.group(2), line_no, line_s)

        # 3. 提取本行全部显式标签（{tmdb-85937} / [tmdbid=209867] / tmdb:85937）
        for m in TAGGED_ID_RE.finditer(line_s):
            if _overlaps(m.span(), used_spans):
                continue
            used_spans.append(m.span())
            matched_explicit = True
            _record_item(default_media_type, m.group(1), line_no, line_s)

        if matched_explicit:
            continue

        # 4. 仅当整行完全匹配纯数字列表语法时才接受无标签数字（杜绝把片名年份/季号当 ID）
        if PURE_NUM_LIST_RE.match(line_s):
            for tok in NUM_TOKEN_RE.findall(line_s):
                _record_item(default_media_type, tok, line_no, line_s)
        else:
            rejected.append(
                {
                    "line_no": line_no,
                    "raw": line_s[:120],
                    "reason": "缺少明确 TMDB 链接/前缀/标签，且整行不符合纯数字列表语法（已忽略以防年份或季号误收录）",
                }
            )

    return {
        "items": items,
        "valid_count": len(items),
        "duplicate_count": duplicates,
        "rejected_count": len(rejected),
        "rejected": rejected[:200],
    }


def parse_smart_text_items(raw_text: str, default_media_type: str = "tv") -> list[tuple[str, int]]:
    return parse_smart_text_report(raw_text, default_media_type=default_media_type)["items"]


def parse_json_report(
    raw_bytes: bytes,
    default_media_type: str = "tv",
    *,
    max_rows: int = DEFAULT_MAX_IMPORT_ROWS,
) -> dict[str, Any]:
    """支持 JSON 数组、对象数组、字典包装及 JSONL，统一执行正整数校验并输出拒绝明细"""
    text = _decode_bytes_smart(raw_bytes).strip()
    if not text:
        return {"items": [], "valid_count": 0, "duplicate_count": 0, "rejected_count": 0, "rejected": []}

    items: list[tuple[str, int]] = []
    seen: set[tuple[str, int]] = set()
    duplicates = 0
    rejected: list[dict[str, Any]] = []
    visited = 0

    def _add(mt: str, raw_tid: Any, row_no: int, raw_preview: str) -> None:
        nonlocal duplicates
        tid = validate_positive_tmdb_id(raw_tid)
        if tid is None:
            rejected.append({"line_no": row_no, "raw": raw_preview[:120], "reason": f"非法 TMDB ID（仅支持正整数）: {raw_tid}"})
            return
        key = (mt, tid)
        if key in seen:
            duplicates += 1
            return
        seen.add(key)
        items.append(key)

    def _consume_obj(obj: Any, inherited_mt: str, row_no: int) -> None:
        nonlocal visited, duplicates
        visited += 1
        if visited > max_rows * 4:
            raise ValueError(f"JSON 条目数超出上限 ({max_rows})")
        if isinstance(obj, bool):
            rejected.append({"line_no": row_no, "raw": str(obj), "reason": "布尔值不是有效 TMDB ID"})
        elif isinstance(obj, (int, float)):
            _add(inherited_mt, obj, row_no, str(obj))
        elif isinstance(obj, str):
            rep = parse_smart_text_report(obj, default_media_type=inherited_mt, max_rows=max_rows)
            for mt, tid in rep["items"]:
                _add(mt, tid, row_no, obj)
            duplicates += rep["duplicate_count"]
            for rej in rep["rejected"]:
                rejected.append({"line_no": row_no, "raw": rej["raw"], "reason": rej["reason"]})
        elif isinstance(obj, list):
            if len(obj) > max_rows:
                raise ValueError(f"JSON 数组长度 ({len(obj)}) 超出上限 ({max_rows})")
            for idx, item in enumerate(obj, start=1):
                _consume_obj(item, inherited_mt, idx if row_no == 0 else row_no)
        elif isinstance(obj, dict):
            mt = normalize_media_type(
                obj.get("media_type") or obj.get("type") or obj.get("category") or obj.get("类型"),
                inherited_mt,
            )
            matched_key = False
            for k in ("tmdb_id", "tmdbid", "TMDB_ID", "id"):
                if k in obj:
                    matched_key = True
                    _add(mt, obj.get(k), row_no or 1, json.dumps(obj, ensure_ascii=False))
                    break
            for list_key in ("tmdb_ids", "ids", "items", "works", "data", "results"):
                if isinstance(obj.get(list_key), list):
                    matched_key = True
                    _consume_obj(obj[list_key], mt, 0)
            if not matched_key:
                rejected.append(
                    {"line_no": row_no or 1, "raw": json.dumps(obj, ensure_ascii=False)[:120], "reason": "对象缺少 tmdb_id 字段"}
                )

    try:
        parsed = json.loads(text)
        _consume_obj(parsed, default_media_type, 0)
    except json.JSONDecodeError:
        lines = text.splitlines()
        if len(lines) > max_rows:
            raise ValueError(f"JSONL 行数 ({len(lines)}) 超出上限 ({max_rows})")
        for line_no, line in enumerate(lines, start=1):
            ls = line.strip()
            if not ls:
                continue
            try:
                _consume_obj(json.loads(ls), default_media_type, line_no)
            except json.JSONDecodeError:
                rep = parse_smart_text_report(ls, default_media_type=default_media_type, max_rows=max_rows)
                for mt, tid in rep["items"]:
                    _add(mt, tid, line_no, ls)
                duplicates += rep["duplicate_count"]
                for rej in rep["rejected"]:
                    rejected.append({"line_no": line_no, "raw": rej["raw"], "reason": rej["reason"]})

    return {
        "items": items,
        "valid_count": len(items),
        "duplicate_count": duplicates,
        "rejected_count": len(rejected),
        "rejected": rejected[:200],
    }


def parse_json_items(raw_bytes: bytes, default_media_type: str = "tv") -> list[tuple[str, int]]:
    return parse_json_report(raw_bytes, default_media_type=default_media_type)["items"]


def parse_tabular_rows_report(
    rows: list[list[str]],
    default_media_type: str = "tv",
    *,
    max_rows: int = DEFAULT_MAX_IMPORT_ROWS,
) -> dict[str, Any]:
    """统一解析 Excel / CSV 二维单元格行，返回有效项、重复数及行号错因"""
    clean_rows = [
        (idx + 1, [str(c).strip() if c is not None else "" for c in r])
        for idx, r in enumerate(rows)
        if any(str(c or "").strip() for c in r)
    ]
    if not clean_rows:
        return {"items": [], "valid_count": 0, "duplicate_count": 0, "rejected_count": 0, "rejected": []}
    if len(clean_rows) > max_rows + 1:
        raise ValueError(f"表格有效行数 ({len(clean_rows)}) 超出上限 ({max_rows})")

    id_col: int | None = None
    type_col: int | None = None
    start_idx = 0

    header = [h.lower().strip() for h in clean_rows[0][1]]
    id_headers = {"tmdb_id", "tmdbid", "tmdb", "tmdb id", "id", "编号"}
    type_headers = {"media_type", "type", "category", "媒体类型", "类型", "分类", "品类"}

    for idx, h in enumerate(header):
        if id_col is None and h in id_headers:
            id_col = idx
        elif type_col is None and h in type_headers:
            type_col = idx

    if id_col is not None:
        start_idx = 1
    else:
        first_cell = clean_rows[0][1][0]
        if validate_positive_tmdb_id(first_cell) is None and not TMDB_URL_RE.search(first_cell) and not EXPLICIT_PREFIX_RE.search(first_cell):
            start_idx = 1

    items: list[tuple[str, int]] = []
    seen: set[tuple[str, int]] = set()
    duplicates = 0
    rejected: list[dict[str, Any]] = []

    for row_no, r in clean_rows[start_idx:]:
        row_mt = default_media_type
        if type_col is not None and type_col < len(r) and r[type_col]:
            row_mt = normalize_media_type(r[type_col], default_media_type)
        elif id_col is None and len(r) >= 2:
            if r[0].lower() in (MOVIE_ALIASES | TV_ALIASES):
                row_mt = normalize_media_type(r[0], default_media_type)
            elif r[1].lower() in (MOVIE_ALIASES | TV_ALIASES):
                row_mt = normalize_media_type(r[1], default_media_type)

        candidate_cells = [r[id_col]] if (id_col is not None and id_col < len(r)) else r
        found_in_row = False
        for cell in candidate_cells:
            if not cell:
                continue
            parsed_one = parse_single_tmdb_input(cell, media_type_hint=row_mt)
            if parsed_one is None:
                # 兼容 Excel 数值字符串 "85937.0"
                tid_num = validate_positive_tmdb_id(cell)
                if tid_num is not None:
                    parsed_one = (row_mt, tid_num)
            if parsed_one is not None:
                mt, tid = parsed_one
                if mt == "auto":
                    mt = row_mt
                key = (mt, tid)
                if key in seen:
                    duplicates += 1
                else:
                    seen.add(key)
                    items.append(key)
                found_in_row = True
                break

        if not found_in_row:
            rejected.append(
                {
                    "line_no": row_no,
                    "raw": " | ".join(c for c in r[:4] if c)[:120],
                    "reason": "未在该行识别到有效的正整数 TMDB ID 或 TMDB 链接",
                }
            )

    return {
        "items": items,
        "valid_count": len(items),
        "duplicate_count": duplicates,
        "rejected_count": len(rejected),
        "rejected": rejected[:200],
    }


def parse_tabular_rows(rows: list[list[str]], default_media_type: str = "tv") -> list[tuple[str, int]]:
    return parse_tabular_rows_report(rows, default_media_type=default_media_type)["items"]


def parse_csv_report(
    raw_bytes: bytes,
    default_media_type: str = "tv",
    *,
    max_rows: int = DEFAULT_MAX_IMPORT_ROWS,
) -> dict[str, Any]:
    text = _decode_bytes_smart(raw_bytes)
    reader = csv.reader(io.StringIO(text))
    rows: list[list[str]] = []
    for row in reader:
        rows.append(row)
        if len(rows) > max_rows + 2:
            raise ValueError(f"CSV 行数超出上限 ({max_rows})")
    return parse_tabular_rows_report(rows, default_media_type=default_media_type, max_rows=max_rows)


def parse_csv_items(raw_bytes: bytes, default_media_type: str = "tv") -> list[tuple[str, int]]:
    return parse_csv_report(raw_bytes, default_media_type=default_media_type)["items"]


def _col_letters_to_index(cell_ref: str) -> int:
    letters = "".join(ch for ch in cell_ref if ch.isalpha()).upper()
    idx = 0
    for ch in letters:
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return max(0, idx - 1)


def parse_xlsx_report(
    raw_bytes: bytes,
    default_media_type: str = "tv",
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_XLSX_UNCOMPRESSED_BYTES,
    max_rows: int = DEFAULT_MAX_IMPORT_ROWS,
) -> dict[str, Any]:
    """原生流式解析 OpenXML .xlsx（带 ZIP 展开体积炸弹防护与行数上限）"""
    try:
        zf = zipfile.ZipFile(io.BytesIO(raw_bytes))
    except zipfile.BadZipFile as exc:
        raise ValueError("无效的 Excel (.xlsx) 文件格式") from exc

    with zf:
        total_uncompressed = sum(int(info.file_size or 0) for info in zf.infolist())
        if total_uncompressed > max_uncompressed_bytes:
            raise ValueError(
                f"Excel 解压后体积 ({total_uncompressed // (1024 * 1024)} MB) 超出安全上限 ({max_uncompressed_bytes // (1024 * 1024)} MB)"
            )

        main_ns = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
        tag_si = f"{{{main_ns}}}si"
        tag_t = f"{{{main_ns}}}t"
        tag_row = f"{{{main_ns}}}row"
        tag_c = f"{{{main_ns}}}c"
        tag_v = f"{{{main_ns}}}v"

        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            with zf.open("xl/sharedStrings.xml") as ss_fp:
                for _ev, elem in ET.iterparse(ss_fp, events=("end",)):
                    if elem.tag == tag_si:
                        shared_strings.append("".join(t.text or "" for t in elem.iter(tag_t)))
                        elem.clear()

        sheet_names = sorted(
            n for n in zf.namelist() if n.startswith("xl/worksheets/sheet") and n.endswith(".xml")
        )
        all_items: list[tuple[str, int]] = []
        seen: set[tuple[str, int]] = set()
        duplicates = 0
        rejected: list[dict[str, Any]] = []
        total_rows_seen = 0

        for sname in sheet_names:
            rows_out: list[list[str]] = []
            with zf.open(sname) as s_fp:
                for _ev, elem in ET.iterparse(s_fp, events=("end",)):
                    if elem.tag != tag_row:
                        continue
                    total_rows_seen += 1
                    if total_rows_seen > max_rows + 5:
                        raise ValueError(f"Excel 总行数超出上限 ({max_rows})")
                    cells_dict: dict[int, str] = {}
                    max_col = -1
                    for c_idx, c_el in enumerate(elem.findall(tag_c)):
                        ref = c_el.attrib.get("r", "")
                        col_i = _col_letters_to_index(ref) if ref else c_idx
                        max_col = max(max_col, col_i)
                        ctype = c_el.attrib.get("t", "")
                        val_str = ""
                        if ctype == "s":
                            v_el = c_el.find(tag_v)
                            if v_el is not None and v_el.text and v_el.text.isdigit():
                                s_idx = int(v_el.text)
                                if 0 <= s_idx < len(shared_strings):
                                    val_str = shared_strings[s_idx]
                        elif ctype == "inlineStr":
                            val_str = "".join(t.text or "" for t in c_el.iter(tag_t))
                        else:
                            v_el = c_el.find(tag_v)
                            val_str = (v_el.text or "") if v_el is not None else ""
                        cells_dict[col_i] = val_str.strip()
                    if max_col >= 0:
                        rows_out.append([cells_dict.get(i, "") for i in range(max_col + 1)])
                    elem.clear()

            rep = parse_tabular_rows_report(rows_out, default_media_type=default_media_type, max_rows=max_rows)
            duplicates += rep["duplicate_count"]
            rejected.extend(rep["rejected"])
            for item in rep["items"]:
                if item in seen:
                    duplicates += 1
                else:
                    seen.add(item)
                    all_items.append(item)

        return {
            "items": all_items,
            "valid_count": len(all_items),
            "duplicate_count": duplicates,
            "rejected_count": len(rejected),
            "rejected": rejected[:200],
        }


def parse_xlsx_items(raw_bytes: bytes, default_media_type: str = "tv") -> list[tuple[str, int]]:
    return parse_xlsx_report(raw_bytes, default_media_type=default_media_type)["items"]


def parse_uploaded_import_report(
    filename: str,
    raw_bytes: bytes,
    default_media_type: str = "tv",
    *,
    max_upload_bytes: int = DEFAULT_MAX_UPLOAD_BYTES,
    max_xlsx_uncompressed_bytes: int = DEFAULT_MAX_XLSX_UNCOMPRESSED_BYTES,
    max_rows: int = DEFAULT_MAX_IMPORT_ROWS,
) -> tuple[str, dict[str, Any]]:
    if len(raw_bytes) > max_upload_bytes:
        raise ValueError(
            f"上传文件体积 ({len(raw_bytes) // (1024 * 1024)} MB) 超出上限 ({max_upload_bytes // (1024 * 1024)} MB)"
        )
    lower = (filename or "").lower()
    if lower.endswith(".xlsx"):
        return "xlsx", parse_xlsx_report(
            raw_bytes,
            default_media_type=default_media_type,
            max_uncompressed_bytes=max_xlsx_uncompressed_bytes,
            max_rows=max_rows,
        )
    if lower.endswith((".json", ".jsonl")):
        return "json", parse_json_report(raw_bytes, default_media_type=default_media_type, max_rows=max_rows)
    if lower.endswith((".csv", ".tsv")):
        return "csv", parse_csv_report(raw_bytes, default_media_type=default_media_type, max_rows=max_rows)
    text = _decode_bytes_smart(raw_bytes)
    if text.lstrip().startswith(("[", "{")):
        return "json", parse_json_report(raw_bytes, default_media_type=default_media_type, max_rows=max_rows)
    return "text", parse_smart_text_report(text, default_media_type=default_media_type, max_rows=max_rows)


def parse_uploaded_import_file(
    filename: str,
    raw_bytes: bytes,
    default_media_type: str = "tv",
) -> tuple[str, list[tuple[str, int]]]:
    fmt, rep = parse_uploaded_import_report(filename, raw_bytes, default_media_type=default_media_type)
    return fmt, rep["items"]


def generate_import_template(fmt: str) -> tuple[bytes, str, str]:
    """生成标准批量导入模板（xlsx / csv / json）"""
    sample_rows = [
        ["tmdb_id", "media_type", "作品参考名（导入时自动忽略本列）"],
        ["85937", "tv", "鬼灭之刃（动漫剧）"],
        ["95519", "tv", "庆余年（电视剧）"],
        ["129", "movie", "千与千寻（电影）"],
        ["157336", "movie", "星际穿越（电影）"],
    ]

    if fmt == "json":
        payload = [
            {"tmdb_id": 85937, "media_type": "tv", "note": "鬼灭之刃"},
            {"tmdb_id": 95519, "media_type": "tv", "note": "庆余年"},
            {"tmdb_id": 129, "media_type": "movie", "note": "千与千寻"},
        ]
        return (
            json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
            "application/json; charset=utf-8",
            "mediadb_import_template.json",
        )

    if fmt == "csv":
        sio = io.StringIO()
        writer = csv.writer(sio)
        writer.writerows(sample_rows)
        return (
            ("\ufeff" + sio.getvalue()).encode("utf-8"),
            "text/csv; charset=utf-8",
            "mediadb_import_template.csv",
        )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            "</Types>",
        )
        zf.writestr(
            "_rels/.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
            "</Relationships>",
        )
        zf.writestr(
            "xl/workbook.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            '<sheets><sheet name="TMDB批量导入清单" sheetId="1" r:id="rId1"/></sheets>'
            "</workbook>",
        )
        zf.writestr(
            "xl/_rels/workbook.xml.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
            "</Relationships>",
        )

        row_xml_parts: list[str] = []
        col_letters = ["A", "B", "C"]
        for r_idx, row in enumerate(sample_rows, start=1):
            c_parts = []
            for c_idx, val in enumerate(row):
                ref = f"{col_letters[c_idx]}{r_idx}"
                if r_idx > 1 and c_idx == 0 and val.isdigit():
                    c_parts.append(f'<c r="{ref}"><v>{val}</v></c>')
                else:
                    esc = (
                        val.replace("&", "&amp;")
                        .replace("<", "&lt;")
                        .replace(">", "&gt;")
                        .replace('"', "&quot;")
                    )
                    c_parts.append(f'<c r="{ref}" t="inlineStr"><is><t>{esc}</t></is></c>')
            row_xml_parts.append(f'<row r="{r_idx}">{"".join(c_parts)}</row>')

        zf.writestr(
            "xl/worksheets/sheet1.xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            f'<sheetData>{"".join(row_xml_parts)}</sheetData>'
            "</worksheet>",
        )

    return (
        buf.getvalue(),
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "mediadb_import_template.xlsx",
    )


def _decode_bytes_smart(raw_bytes: bytes) -> str:
    for enc in ("utf-8-sig", "utf-8", "gb18030", "latin-1"):
        try:
            return raw_bytes.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw_bytes.decode("utf-8", errors="ignore")

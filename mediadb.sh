#!/usr/bin/env bash
# ==============================================================================
# MediaDB · Ubuntu 交互式部署与运维脚本 (v1.2.12)
# 适用系统：Ubuntu 22.04 / 24.04 LTS (Bash 5 + Docker Compose v2)
# 特性：
#   - 可单文件下载直接安装，安装后从任意工作目录运行均定位同一套服务与数据
#   - 10 项中文运维菜单：安装、候选预热后直连升级、交互改配置与回读回滚、
#     优雅重启/停止、脱敏实时日志(Ctrl+C 返回菜单)、一致性在线备份、双模式回滚、状态面板
#   - 写操作 flock 互斥锁 + 中断恢复识别；只读状态/日志可多终端并行查看
# ==============================================================================

set -u
set -o pipefail

SCRIPT_VERSION="1.2.12"
DEFAULT_REPO_URL="${MEDIADB_REPO_URL:-https://github.com/hailanbb/MediaDB.git}"
DEFAULT_INSTALL_DIR="${MEDIADB_INSTALL_DIR:-/root/docker/MediaDB}"
DEFAULT_DATA_DIR="${MEDIADB_DEFAULT_DATA_DIR:-./data}"
DEFAULT_POSTER_DIR="${MEDIADB_DEFAULT_POSTER_DIR:-/mnt/nasvideo/MediaDB/posters}"
DEFAULT_BACKUP_DIR="${MEDIADB_DEFAULT_BACKUP_DIR:-/mnt/nasvideo/MediaDB/backups}"
DEFAULT_LOG_DIR="${MEDIADB_DEFAULT_LOG_DIR:-/mnt/nasvideo/MediaDB/logs}"
DEFAULT_HOST_PORT=5217
QUICK_INSTALL=0

# 颜色与输出辅助
if [[ -t 1 ]]; then
  C_RESET=$'\033[0m'
  C_BOLD=$'\033[1m'
  C_RED=$'\033[31m'
  C_GREEN=$'\033[32m'
  C_YELLOW=$'\033[33m'
  C_CYAN=$'\033[36m'
  C_DIM=$'\033[2m'
else
  C_RESET="" C_BOLD="" C_RED="" C_GREEN="" C_YELLOW="" C_CYAN="" C_DIM=""
fi

info()  { printf "%s[信息]%s %s\n" "$C_CYAN" "$C_RESET" "$*"; }
ok()    { printf "%s[成功]%s %s\n" "$C_GREEN" "$C_RESET" "$*"; }
warn()  { printf "%s[警告]%s %s\n" "$C_YELLOW" "$C_RESET" "$*"; }
err()   { printf "%s[错误]%s %s\n" "$C_RED" "$C_RESET" "$*" >&2; }

now_ms() {
  local ms
  ms=$(date +%s%3N 2>/dev/null || true)
  if [[ "$ms" =~ ^[0-9]+$ ]]; then
    printf "%s" "$ms"
  else
    printf "%s000" "$(date +%s)"
  fi
}

now_iso() {
  TZ="Asia/Shanghai" date "+%Y-%m-%dT%H:%M:%S+08:00"
}

pause_return() {
  printf "\n%s按回车键返回主菜单...%s" "$C_DIM" "$C_RESET"
  read -r _ || true
}

confirm_yn() {
  local prompt="$1"
  local default_ans="${2:-N}"
  local hint="[y/N]"
  [[ "$default_ans" == "Y" || "$default_ans" == "y" ]] && hint="[Y/n]"
  local ans=""
  printf "%s %s: " "$prompt" "$hint"
  read -r ans || true
  ans="${ans:-$default_ans}"
  [[ "$ans" == "y" || "$ans" == "Y" || "$ans" == "yes" || "$ans" == "YES" ]]
}

# ==================== 安装定位与状态目录 ====================

POINTER_FILE=""
INSTALL_DIR=""
ENV_FILE=""
STATE_DIR=""
LOCK_FILE=""
LAST_OP_FILE=""
UPGRADE_LOG_FILE=""
INSTALL_STATE_FILE=""
INSTALL_STATE="not_installed"  # not_installed | partial | ready
INSTALLED=0

resolve_pointer_file() {
  if [[ -f "/etc/mediadb/install.conf" ]]; then
    POINTER_FILE="/etc/mediadb/install.conf"
  elif [[ -f "${HOME}/.config/mediadb/install.conf" ]]; then
    POINTER_FILE="${HOME}/.config/mediadb/install.conf"
  elif [[ ${EUID:-$(id -u)} -eq 0 ]]; then
    POINTER_FILE="/etc/mediadb/install.conf"
  else
    POINTER_FILE="${HOME}/.config/mediadb/install.conf"
  fi
}

load_install_context() {
  resolve_pointer_file
  INSTALLED=0
  INSTALL_STATE="not_installed"
  INSTALL_DIR=""

  if [[ -f "$POINTER_FILE" ]]; then
    # 仅安全读取已知键值，不直接 source 任意代码
    INSTALL_DIR=$(grep -E '^INSTALL_DIR=' "$POINTER_FILE" | head -n1 | cut -d'=' -f2- | tr -d '"' || true)
  fi

  # 若未记录指针但当前目录或脚本所在目录就是完整 MediaDB 仓库，自动识别
  if [[ -z "$INSTALL_DIR" ]]; then
    local script_dir=""
    script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" 2>/dev/null && pwd || true)"
    if [[ -n "$script_dir" && -f "${script_dir}/docker-compose.yml" && -f "${script_dir}/Dockerfile" && -f "${script_dir}/.env" ]]; then
      INSTALL_DIR="$script_dir"
    elif [[ -f "./docker-compose.yml" && -f "./Dockerfile" && -f "./.env" ]]; then
      INSTALL_DIR="$(pwd)"
    fi
  fi

  if [[ -n "$INSTALL_DIR" && -d "$INSTALL_DIR" && -f "${INSTALL_DIR}/docker-compose.yml" ]]; then
    ENV_FILE="${INSTALL_DIR}/.env"
    STATE_DIR="${INSTALL_DIR}/.mediadb-state"
    LOCK_FILE="${STATE_DIR}/ops.lock"
    LAST_OP_FILE="${STATE_DIR}/last_op.json"
    UPGRADE_LOG_FILE="${STATE_DIR}/upgrades.log"
    INSTALL_STATE_FILE="${STATE_DIR}/install.state"
    mkdir -p "$STATE_DIR" 2>/dev/null || true

    if [[ -f "$ENV_FILE" ]]; then
      local state_mark=""
      [[ -f "$INSTALL_STATE_FILE" ]] && state_mark="$(tr -d '[:space:]' < "$INSTALL_STATE_FILE" 2>/dev/null || true)"
      if [[ "$state_mark" == "ready" ]]; then
        INSTALL_STATE="ready"
        INSTALLED=1
      elif [[ "$state_mark" == "in_progress" || "$state_mark" == "partial" ]]; then
        INSTALL_STATE="partial"
        INSTALLED=0
      else
        # 兼容旧版未写 install.state 的已安装环境：检查是否已有数据库或容器运行，否则视作 partial
        local port_chk
        port_chk="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT" "$ENV_FILE")"
        if curl -fsS --max-time 1 "http://127.0.0.1:${port_chk}/health" >/dev/null 2>&1 \
           || [[ -f "$(resolve_abs_path "$(env_get MEDIADB_DATA_DIR ./data "$ENV_FILE")")/mediadb.db" ]]; then
          INSTALL_STATE="ready"
          INSTALLED=1
        else
          INSTALL_STATE="partial"
          INSTALLED=0
        fi
      fi
    fi
  fi
}

set_install_state() {
  local st="$1"
  [[ -n "$STATE_DIR" ]] || return 0
  mkdir -p "$STATE_DIR" 2>/dev/null || true
  printf "%s\n" "$st" > "${STATE_DIR}/install.state"
  INSTALL_STATE="$st"
  [[ "$st" == "ready" ]] && INSTALLED=1 || INSTALLED=0
}

save_install_pointer() {
  local target_dir="$1"
  local repo_url="$2"
  resolve_pointer_file
  local pdir
  pdir="$(dirname "$POINTER_FILE")"
  mkdir -p "$pdir" 2>/dev/null || sudo mkdir -p "$pdir"
  local tmp_ptr
  tmp_ptr="$(mktemp)"
  cat > "$tmp_ptr" <<EOF
INSTALL_DIR=${target_dir}
REPO_URL=${repo_url}
UPDATED_AT=$(now_iso)
EOF
  if [[ -w "$pdir" ]]; then
    mv "$tmp_ptr" "$POINTER_FILE"
    chmod 644 "$POINTER_FILE"
  else
    sudo mv "$tmp_ptr" "$POINTER_FILE"
    sudo chmod 644 "$POINTER_FILE"
  fi
}

# ==================== 安全 .env 读写工具 ====================

env_get() {
  local key="$1"
  local default_val="${2:-}"
  local file="${3:-$ENV_FILE}"
  if [[ -z "$file" || ! -f "$file" ]]; then
    printf "%s" "$default_val"
    return 0
  fi
  local line
  line=$(grep -E "^[[:space:]]*${key}=" "$file" | tail -n1 || true)
  if [[ -z "$line" ]]; then
    printf "%s" "$default_val"
    return 0
  fi
  local val="${line#*=}"
  val="${val%$'\r'}"
  # 去掉成对单双引号
  if [[ "$val" =~ ^\".*\"$ ]] || [[ "$val" =~ ^\'.*\'$ ]]; then
    val="${val:1:${#val}-2}"
  fi
  printf "%s" "$val"
}

# 保留原文件注释与未知项，原地/原子更新单个键值
env_set_in_file() {
  local file="$1"
  local key="$2"
  local val="$3"
  python3 - "$file" "$key" "$val" <<'PYEOF'
import pathlib, re, sys
path = pathlib.Path(sys.argv[1])
key = sys.argv[2]
val = sys.argv[3]
lines = path.read_text(encoding="utf-8").splitlines(keepends=True) if path.exists() else []
pat = re.compile(rf"^\s*{re.escape(key)}=")
if any(c in val for c in (" ", "#", '"', "'")):
    safe_val = '"' + val.replace("\\", "\\\\").replace('"', '\\"') + '"'
else:
    safe_val = val
new_line = f"{key}={safe_val}\n"
replaced = False
out = []
for ln in lines:
    if not replaced and pat.match(ln):
        out.append(new_line)
        replaced = True
    else:
        out.append(ln)
if not replaced:
    if out and not out[-1].endswith("\n"):
        out[-1] += "\n"
    out.append(new_line)
path.write_text("".join(out), encoding="utf-8")
PYEOF
}

mask_val() {
  local v="$1"
  if [[ -z "$v" ]]; then
    printf "(未设置)"
  elif [[ ${#v} -le 8 ]]; then
    printf "****"
  else
    printf "%s****%s" "${v:0:3}" "${v: -3}"
  fi
}

# 代理地址专用脱敏：仅掩码 user:pass@ 认证部分，无认证代理保持原样可读
mask_proxy_val() {
  local raw="$1"
  if [[ -z "$raw" ]]; then
    printf "(未设置)"
    return 0
  fi
  python3 - "$raw" <<'PYEOF'
import sys
from urllib.parse import urlsplit, urlunsplit
s = sys.argv[1].strip()
if "@" not in s:
    print(s, end="")
    sys.exit(0)
try:
    parts = urlsplit(s)
    if not parts.username and not parts.password:
        print(s, end="")
        sys.exit(0)
    hp = parts.hostname or ""
    if ":" in hp and not hp.startswith("["):
        hp = f"[{hp}]"
    if parts.port:
        hp = f"{hp}:{parts.port}"
    print(urlunsplit((parts.scheme, f"***:***@{hp}", parts.path, parts.query, parts.fragment)), end="")
except Exception:
    print("***REDACTED_PROXY***", end="")
PYEOF
}

gen_secret() {
  local bytes="${1:-32}"
  if command -v openssl >/dev/null 2>&1; then
    openssl rand -hex "$bytes"
  else
    python3 -c "import secrets; print(secrets.token_hex($bytes))"
  fi
}

# ==================== Compose 封装与路径解析 ====================

compose_cmd() {
  local mode
  mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"
  local files=(-f "${INSTALL_DIR}/docker-compose.yml")
  if [[ "$mode" == "postgres" ]]; then
    files+=(-f "${INSTALL_DIR}/docker-compose.prod.yml")
  fi
  (cd "$INSTALL_DIR" && docker compose --env-file "$ENV_FILE" "${files[@]}" "$@")
}

active_slot_name() {
  local slot
  slot="$(env_get MEDIADB_ACTIVE_SLOT blue)"
  [[ "$slot" == "green" ]] && printf "green" || printf "blue"
}

inactive_slot_name() {
  [[ "$(active_slot_name)" == "blue" ]] && printf "green" || printf "blue"
}

active_app_service() {
  printf "app-%s" "$(active_slot_name)"
}

resolve_abs_path() {
  local p="$1"
  if [[ "$p" = /* ]]; then
    printf "%s" "$p"
  else
    printf "%s/%s" "$INSTALL_DIR" "${p#./}"
  fi
}

backup_root_dir() {
  local raw
  raw="$(env_get MEDIADB_BACKUP_DIR "$DEFAULT_BACKUP_DIR")"
  resolve_abs_path "$raw"
}

data_root_dir() {
  local raw
  raw="$(env_get MEDIADB_DATA_DIR ./data)"
  resolve_abs_path "$raw"
}

poster_root_dir() {
  local raw
  raw="$(env_get MEDIADB_POSTER_DIR "$DEFAULT_POSTER_DIR")"
  resolve_abs_path "$raw"
}

log_root_dir() {
  local raw
  raw="$(env_get MEDIADB_LOG_DIR "$DEFAULT_LOG_DIR")"
  resolve_abs_path "$raw"
}

# ==================== 互斥锁与中断恢复追踪 ====================

LOCK_FD=""

acquire_op_lock() {
  local op_name="$1"
  mkdir -p "$STATE_DIR"
  exec {LOCK_FD}>"$LOCK_FILE"
  if ! flock -n "$LOCK_FD"; then
    err "检测到另一个终端正在执行互斥维护操作，请等待其结束后再试。"
    if [[ -f "$LAST_OP_FILE" ]]; then
      warn "当前锁记录：$(cat "$LAST_OP_FILE")"
    fi
    return 1
  fi
  python3 - "$LAST_OP_FILE" "$op_name" "$$" "$(now_iso)" <<'PYEOF'
import json, pathlib, sys
pathlib.Path(sys.argv[1]).write_text(
    json.dumps({"op": sys.argv[2], "pid": int(sys.argv[3]), "status": "in_progress", "started_at": sys.argv[4]}, ensure_ascii=False),
    encoding="utf-8",
)
PYEOF
  return 0
}

release_op_lock() {
  local final_status="${1:-done}"
  local detail="${2:-}"
  if [[ -n "$LAST_OP_FILE" && -f "$LAST_OP_FILE" ]]; then
    python3 - "$LAST_OP_FILE" "$final_status" "$detail" "$(now_iso)" <<'PYEOF'
import json, pathlib, sys
p = pathlib.Path(sys.argv[1])
try:
    d = json.loads(p.read_text(encoding="utf-8"))
except Exception:
    d = {}
d["status"] = sys.argv[2]
d["detail"] = sys.argv[3]
d["finished_at"] = sys.argv[4]
p.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
PYEOF
  fi
  if [[ -n "$LOCK_FD" ]]; then
    flock -u "$LOCK_FD" 2>/dev/null || true
    exec {LOCK_FD}>&- || true
    LOCK_FD=""
  fi
}

check_interrupted_operation_notice() {
  [[ -n "$LAST_OP_FILE" && -f "$LAST_OP_FILE" ]] || return 0
  python3 - "$LAST_OP_FILE" <<'PYEOF'
import json, os, pathlib, sys
p = pathlib.Path(sys.argv[1])
try:
    d = json.loads(p.read_text(encoding="utf-8"))
except Exception:
    sys.exit(0)
if d.get("status") == "in_progress":
    pid = int(d.get("pid") or 0)
    alive = False
    if pid > 0:
        try:
            os.kill(pid, 0)
            alive = True
        except OSError:
            alive = False
    if alive:
        print(f"RUNNING|{d.get('op')}|{pid}|{d.get('started_at')}")
    else:
        print(f"INTERRUPTED|{d.get('op')}|{pid}|{d.get('started_at')}")
PYEOF
}

# ==================== 探针与查询辅助 ====================

probe_port_listening() {
  local port="$1"
  if command -v ss >/dev/null 2>&1; then
    ss -ltn 2>/dev/null | awk '{print $4}' | grep -Eq "(:|\\])${port}$"
  elif command -v lsof >/dev/null 2>&1; then
    lsof -iTCP:"$port" -sTCP:LISTEN -Pn >/dev/null 2>&1
  else
    return 1
  fi
}

wait_http_ready() {
  local url="$1"
  local max_sec="${2:-60}"
  local elapsed=0
  while (( elapsed < max_sec )); do
    if curl -fsS --max-time 3 "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
    ((elapsed++))
  done
  return 1
}

wait_container_readyz() {
  local svc="$1"
  local max_sec="${2:-60}"
  local elapsed=0
  while (( elapsed < max_sec )); do
    if compose_cmd exec -T "$svc" curl -fsS --max-time 3 "http://127.0.0.1:8000/readyz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
    ((elapsed++))
  done
  return 1
}

# 只恢复已经完成数据库初始化的安装，使用本机镜像和原配置。
resume_direct() {
  load_install_context
  [[ -f "$ENV_FILE" && -f "$INSTALL_STATE_FILE" ]] || { err "找不到已初始化的安装目录，请使用菜单 1。"; return 1; }
  [[ "$(active_slot_name)" == blue ]] || { err "当前部署不是蓝槽，需先核对原部署。"; return 1; }
  local port tag commit op_status=failed
  port=$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")
  tag=$(env_get MEDIADB_BLUE_RELEASE_TAG)
  commit=$(env_get MEDIADB_BLUE_BUILD_COMMIT)
  acquire_op_lock resume_direct || return 1
  trap 'trap - RETURN; release_op_lock "$op_status" ""' RETURN
  local services
  services=$(compose_cmd config --services) || return 1
  [[ "$services" == *app-blue* && "$services" != *nginx* ]] || { err "请先更新为直连编排。"; return 1; }
  compose_cmd up -d --no-build --pull never --no-deps app-blue worker scheduler || return 1
  wait_http_ready "http://127.0.0.1:${port}/readyz" 90 &&
    verify_http_entry_identity host "http://127.0.0.1:${port}" "$tag" "$commit" blue || {
      err "入口核验未通过，请检查 app-blue、worker 和 scheduler 日志。"; return 1;
    }
  set_install_state ready
  op_status=done
  ok "直连服务已就绪，端口 $port。已保留原数据库、备份及配置。"
}

# 绿色候选仅在容器内预热，蓝色服务独占宿主机端口。
direct_replace_api() {
  local image="$1" tag="$2" commit="$3" port="$4"
  MEDIADB_BLUE_IMAGE="$image" MEDIADB_BLUE_ROLE=api MEDIADB_BLUE_RELEASE_TAG="$tag" MEDIADB_BLUE_BUILD_COMMIT="$commit"     compose_cmd up -d --no-deps --no-build --pull never --force-recreate app-blue &&
    wait_http_ready "http://127.0.0.1:${port}/readyz" 60 &&
    verify_http_entry_identity host "http://127.0.0.1:${port}" "$tag" "$commit" blue
}

restore_direct_api() {
  local port="$1"
  compose_cmd up -d --no-deps --no-build --pull never --force-recreate app-blue &&
    wait_http_ready "http://127.0.0.1:${port}/readyz" 60 &&
    verify_http_entry_identity host "http://127.0.0.1:${port}" "$(env_get MEDIADB_BLUE_RELEASE_TAG)" "$(env_get MEDIADB_BLUE_BUILD_COMMIT)" blue || {
      err "原版本恢复未通过核验，请检查 app-blue 日志。"; return 1;
    }
  ok "原应用已恢复，数据库未回退。"
}

# 精确校验指定入口（容器内或宿主机端口）的 /health、/readyz JSON 身份与静态首页资源
verify_http_entry_identity() {
  local mode="$1"        # host | container
  local target="$2"      # http://127.0.0.1:8000 | app-green
  local expected_tag="$3"
  local expected_commit="${4:-}"
  local expected_slot="${5:-}"
  local health_json="" ready_json="" index_html=""

  if [[ "$mode" == "container" ]]; then
    health_json=$(compose_cmd exec -T "$target" curl -fsS --max-time 4 "http://127.0.0.1:8000/health" 2>/dev/null || true)
    ready_json=$(compose_cmd exec -T "$target" curl -fsS --max-time 4 "http://127.0.0.1:8000/readyz" 2>/dev/null || true)
    index_html=$(compose_cmd exec -T "$target" curl -fsS --max-time 4 "http://127.0.0.1:8000/" 2>/dev/null || true)
  else
    health_json=$(curl -fsS --max-time 4 "${target}/health" 2>/dev/null || true)
    ready_json=$(curl -fsS --max-time 4 "${target}/readyz" 2>/dev/null || true)
    index_html=$(curl -fsS --max-time 4 "${target}/" 2>/dev/null || true)
  fi

  local asset_path=""
  asset_path=$(python3 - "$health_json" "$ready_json" "$index_html" "$expected_tag" "$expected_commit" "$expected_slot" <<'PYEOF'
import json, re, sys
h_raw, r_raw, html, exp_tag, exp_commit, exp_slot = sys.argv[1:]
try:
    h = json.loads(h_raw)
    r = json.loads(r_raw)
except Exception as exc:
    sys.stderr.write(f"health/readyz 非合法 JSON: {exc}\n")
    sys.exit(2)
if r.get("status") != "ready" or not (r.get("checks") or {}).get("database", {}).get("schema_ok", False):
    sys.stderr.write(f"/readyz 未就绪或结构版本不达标: {r_raw[:240]}\n")
    sys.exit(3)
if exp_tag and str(h.get("release_tag") or "") != exp_tag:
    sys.stderr.write(f"release_tag 不一致: 实际={h.get('release_tag')!r}, 期望={exp_tag!r}\n")
    sys.exit(4)
if exp_commit and str(h.get("build_commit") or "") != exp_commit:
    sys.stderr.write(f"build_commit 不一致: 实际={h.get('build_commit')!r}, 期望={exp_commit!r}\n")
    sys.exit(5)
if exp_slot and str(h.get("slot") or "") != exp_slot:
    sys.stderr.write(f"slot 不一致: 实际={h.get('slot')!r}, 期望={exp_slot!r}\n")
    sys.exit(6)
if not html or ("<html" not in html.lower() and "mediadb" not in html.lower()):
    sys.stderr.write("首页响应异常（非 HTML/管理台页面）\n")
    sys.exit(7)
m = re.search(r'(?:src|href)="(/assets/[^"]+\.(?:js|css))"', html)
print(m.group(1) if m else "")
PYEOF
  ) || return 1

  if [[ -n "$asset_path" ]]; then
    if [[ "$mode" == "container" ]]; then
      compose_cmd exec -T "$target" curl -fsS --max-time 4 -o /dev/null "http://127.0.0.1:8000${asset_path}" 2>/dev/null || {
        err "容器 ${target} 静态资源校验失败: ${asset_path}"
        return 1
      }
    else
      curl -fsS --max-time 4 -o /dev/null "${target}${asset_path}" 2>/dev/null || {
        err "入口 ${target} 静态资源校验失败: ${asset_path}"
        return 1
      }
    fi
  fi
  return 0
}

get_latest_backup_time() {
  if [[ "$INSTALLED" -ne 1 ]]; then
    printf "暂无"
    return 0
  fi
  local bdir
  bdir="$(backup_root_dir)"
  if [[ ! -d "$bdir" ]]; then
    printf "暂无"
    return 0
  fi
  local latest_manifest
  latest_manifest=$(find "$bdir" -maxdepth 2 -name "manifest.json" -type f 2>/dev/null | sort -r | head -n1 || true)
  if [[ -z "$latest_manifest" ]]; then
    printf "暂无"
    return 0
  fi
  python3 - "$latest_manifest" <<'PYEOF'
import json, pathlib, sys
try:
    d = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
    ts = str(d.get("created_at") or "")
    print(ts[:19].replace("T", " ") if ts else "未知")
except Exception:
    print("未知")
PYEOF
}

get_header_summary() {
  local ver="未安装"
  local st="未安装"
  local last_bkp="暂无"
  if [[ "$INSTALL_STATE" == "partial" ]]; then
    ver="$(env_get MEDIADB_RELEASE_TAG v${SCRIPT_VERSION})"
    st="安装中断(可续装)"
  elif [[ "$INSTALLED" -eq 1 ]]; then
    local port
    port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
    last_bkp="$(get_latest_backup_time)"
    local health_json=""
    health_json=$(curl -fsS --max-time 2 "http://127.0.0.1:${port}/health" 2>/dev/null || true)
    if [[ -n "$health_json" ]]; then
      ver=$(python3 -c "import json,sys; d=json.loads(sys.argv[1]); print(d.get('release_tag') or ('v'+str(d.get('version','?'))))" "$health_json" 2>/dev/null || echo "v${SCRIPT_VERSION}")
      if curl -fsS --max-time 2 "http://127.0.0.1:${port}/readyz" >/dev/null 2>&1; then
        st="运行中 ($(active_slot_name))"
      else
        st="降级/未就绪"
      fi
    else
      ver="$(env_get MEDIADB_RELEASE_TAG v${SCRIPT_VERSION})"
      st="已停止"
    fi
  fi
  printf "%s|%s|%s" "$ver" "$st" "$last_bkp"
}

# ==================== 共享核心：一致性在线备份（R6 统一 /app/backups + 同恢复点自检清单） ====================

run_maint_in_container() {
  local svc="$1"
  shift
  local out=""
  if compose_cmd ps --status running --services 2>/dev/null | grep -qx "$svc"; then
    compose_cmd exec -T "$svc" python -m app.db.maintenance "$@"
    return $?
  fi
  local -a prof_args=()
  [[ "$svc" == "app-green" ]] && prof_args+=(--profile green)
  compose_cmd "${prof_args[@]}" run --rm --no-deps "$svc" python -m app.db.maintenance "$@"
}

perform_backup_core() {
  local note="${1:-手动备份}"
  local include_posters="${2:-no}"
  local bdir ddir
  bdir="$(backup_root_dir)"
  ddir="$(data_root_dir)"
  mkdir -p "$bdir"

  # 空间预检（至少保留 512MB 可用空间）
  local avail_mb
  avail_mb=$(df -Pm "$bdir" | awk 'NR==2 {print $4}')
  if [[ -n "$avail_mb" && "$avail_mb" -lt 512 ]]; then
    err "备份目录可用空间仅 ${avail_mb} MB（低于 512 MB 安全阈值），已取消备份且未覆盖任何历史备份。"
    return 1
  fi

  local bkp_id
  bkp_id="bkp_$(TZ='Asia/Shanghai' date +%Y%m%d_%H%M%S)"
  local stage_dir="${bdir}/.staging_${bkp_id}"
  local final_dir="${bdir}/${bkp_id}"
  mkdir -p "$stage_dir"

  local mode active_svc active_image git_commit release_tag
  mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"
  active_svc="$(active_app_service)"
  if [[ "$(active_slot_name)" == "green" ]]; then
    active_image="$(env_get MEDIADB_GREEN_IMAGE mediadb-app:latest)"
  else
    active_image="$(env_get MEDIADB_BLUE_IMAGE mediadb-app:latest)"
  fi
  git_commit="$(cd "$INSTALL_DIR" && git rev-parse HEAD 2>/dev/null || env_get MEDIADB_BUILD_COMMIT unknown)"
  release_tag="$(env_get MEDIADB_RELEASE_TAG v${SCRIPT_VERSION})"

  local db_file="" db_manifest_json="" verify_json="" verify_ok="false"

  info "正在执行数据库一致性在线备份与同恢复点自检（模式：${mode}，挂载点：/app/backups）..."
  if [[ "$mode" == "postgres" ]]; then
    db_file="${stage_dir}/database.pgdump"
    local container_bkp="/app/backups/.staging_${bkp_id}/database.pgdump"
    if ! db_manifest_json=$(run_maint_in_container "$active_svc" pg-backup --output "$container_bkp" --note "$note"); then
      rm -rf "$stage_dir"
      err "PostgreSQL 一致性备份与临时库恢复自检失败，已清理临时目录并保留全部历史备份。"
      [[ -n "$db_manifest_json" ]] && err "详情：${db_manifest_json}"
      return 1
    fi
    if ! python3 -c "import json,sys; d=json.loads(sys.argv[1]); assert d.get('ok') is True and d.get('integrity_ok') is True" "$db_manifest_json" 2>/dev/null; then
      rm -rf "$stage_dir"
      err "PostgreSQL 备份结果未通过结构化校验：${db_manifest_json}"
      return 1
    fi
    verify_ok="true"
  else
    db_file="${stage_dir}/database.sqlite.db"
    local container_bkp="/app/backups/.staging_${bkp_id}/database.sqlite.db"
    if ! db_manifest_json=$(run_maint_in_container "$active_svc" backup --output "$container_bkp" --note "$note"); then
      rm -rf "$stage_dir"
      err "SQLite 在线备份失败，已清理临时目录并保留全部历史备份。"
      [[ -n "$db_manifest_json" ]] && err "详情：${db_manifest_json}"
      return 1
    fi
    # 严格对照同恢复点清单做隔离恢复自检（校验退出码与 JSON ok==true）
    if ! verify_json=$(run_maint_in_container "$active_svc" verify-backup "$container_bkp"); then
      rm -rf "$stage_dir"
      err "SQLite 备份同恢复点自检失败（退出码非 0），已中止并清理临时目录。"
      [[ -n "$verify_json" ]] && err "自检详情：${verify_json}"
      return 1
    fi
    if ! python3 -c "import json,sys; d=json.loads(sys.argv[1]); assert d.get('ok') is True and d.get('integrity_ok') is True and d.get('sha256_ok') is True" "$verify_json" 2>/dev/null; then
      rm -rf "$stage_dir"
      err "SQLite 备份结构化自检字段未通过：${verify_json}"
      return 1
    fi
    verify_ok="true"
  fi

  if [[ ! -f "$db_file" || ! -s "$db_file" ]]; then
    rm -rf "$stage_dir"
    err "备份文件未正确落盘或大小为 0：${db_file}（请核对 MEDIADB_BACKUP_DIR 挂载一致性）。"
    return 1
  fi

  # 按真实独立海报目录（MEDIADB_POSTER_DIR）记录文件清单与可选归档，杜绝硬编码 data_root_dir/posters
  local posters_dir
  posters_dir="$(poster_root_dir)"
  local posters_manifest="${stage_dir}/posters_manifest.txt"
  local posters_readable="false"
  if [[ -d "$posters_dir" && -r "$posters_dir" ]]; then
    posters_readable="true"
    (cd "$posters_dir" && find . -type f | sed 's|^\./||' | sort) > "$posters_manifest"
  else
    : > "$posters_manifest"
    warn "海报目录不存在或不可读：${posters_dir}（请核对 MEDIADB_POSTER_DIR 与 NAS 挂载状态）。"
  fi
  local posters_count
  posters_count=$(wc -l < "$posters_manifest" | tr -d ' ')
  local posters_archived="false"
  local posters_sha=""
  local posters_layout=""
  if [[ "$include_posters" == "yes" ]]; then
    if [[ "$posters_readable" != "true" ]]; then
      rm -rf "$stage_dir"
      err "已要求归档海报，但海报目录不存在或不可读：${posters_dir}，已中止备份以防生成空归档。"
      return 1
    fi
    info "正在归档独立海报目录 ${posters_dir}（共 ${posters_count} 个文件）..."
    if tar -czf "${stage_dir}/posters.tar.gz" -C "$posters_dir" . && tar -tzf "${stage_dir}/posters.tar.gz" >/dev/null 2>&1; then
      posters_archived="true"
      posters_layout="root_contents"
      posters_sha=$(sha256sum "${stage_dir}/posters.tar.gz" | awk '{print $1}')
    else
      rm -rf "$stage_dir"
      err "海报归档或自检校验失败（源目录：${posters_dir}）。"
      return 1
    fi
  fi

  # 生成受保护的脱敏配置快照（含密码、密钥与代理认证段脱敏）
  python3 - "$ENV_FILE" "${stage_dir}/env_redacted.txt" <<'PYEOF'
import pathlib, re, sys
from urllib.parse import urlsplit, urlunsplit
src = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").splitlines()
secret_re = re.compile(r"(PASSWORD|SECRET|API_KEY|TOKEN|COOKIE|MASTER_KEY)", re.IGNORECASE)
proxy_re = re.compile(r"PROXY", re.IGNORECASE)
out = []
for ln in src:
    if "=" in ln and not ln.lstrip().startswith("#"):
        k, v = ln.split("=", 1)
        if secret_re.search(k) and v.strip():
            out.append(f"{k}=***REDACTED***")
            continue
        if proxy_re.search(k) and "@" in v:
            raw = v.strip().strip('"').strip("'")
            try:
                p = urlsplit(raw)
                hp = p.hostname or ""
                if p.port:
                    hp = f"{hp}:{p.port}"
                masked = urlunsplit((p.scheme, f"***:***@{hp}", p.path, p.query, p.fragment))
                out.append(f"{k}={masked}")
                continue
            except Exception:
                out.append(f"{k}=***REDACTED_PROXY***")
                continue
    out.append(ln)
pathlib.Path(sys.argv[2]).write_text("\n".join(out) + "\n", encoding="utf-8")
PYEOF

  local db_sha db_size
  db_sha=$(sha256sum "$db_file" | awk '{print $1}')
  db_size=$(stat -c%s "$db_file" 2>/dev/null || wc -c < "$db_file")

  # 从同恢复点产物 db_manifest_json 生成目录级 manifest.json（不另读在线库，确保游标 100% 精确对应备份时刻）
  if ! python3 - "${stage_dir}/manifest.json" "$bkp_id" "$(now_iso)" "$git_commit" "$release_tag" \
    "$active_image" "$mode" "$(basename "$db_file")" "$db_sha" "$db_size" \
    "$verify_ok" "$posters_count" "$posters_archived" "$posters_dir" "$posters_layout" "$posters_sha" "$note" "$db_manifest_json" <<'PYEOF'
import json, pathlib, sys
(
    out_path, bkp_id, created_at, commit, release_tag, image, db_type, db_fname,
    db_sha, db_size, verify_ok, posters_cnt, posters_archived, posters_dir, posters_layout, posters_sha, note, bkp_meta_raw
) = sys.argv[1:]
meta = json.loads(bkp_meta_raw)
if meta.get("db_sha256") and str(meta["db_sha256"]) != db_sha:
    raise SystemExit("备份文件落盘后 SHA-256 与同恢复点清单不一致")
cursor_obj = meta.get("change_cursor") or {}
cursor_seq = int(cursor_obj.get("last_seq", meta.get("change_cursor_seq", 0)) or 0)
manifest = {
    "backup_id": bkp_id,
    "created_at": created_at,
    "timezone": "Asia/Shanghai",
    "git_commit": commit,
    "release_tag": release_tag,
    "image": image,
    "db_type": db_type,
    "db_file": db_fname,
    "db_sha256": db_sha,
    "db_size_bytes": int(db_size),
    "verified": verify_ok == "true",
    "schema_version": meta.get("schema_version", ""),
    "max_data_version": int(meta.get("max_data_version") or 0),
    "change_cursor_seq": cursor_seq,
    "counts": meta.get("counts") or {},
    "work_keys_version_sha256": meta.get("work_keys_version_sha256", ""),
    "posters_source_dir": posters_dir,
    "posters_count": int(posters_cnt),
    "posters_included": posters_archived == "true",
    "posters_archive_layout": posters_layout,
    "posters_sha256": posters_sha,
    "note": note,
}
pathlib.Path(out_path).write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
PYEOF
  then
    rm -rf "$stage_dir"
    err "备份清单生成与哈希复核失败，已清理临时目录。"
    return 1
  fi

  if ! mv "$stage_dir" "$final_dir"; then
    rm -rf "$stage_dir"
    err "发布备份目录失败（mv ${stage_dir} -> ${final_dir}）。"
    return 1
  fi

  LAST_CREATED_BACKUP_ID="$bkp_id"
  LAST_CREATED_BACKUP_DIR="$final_dir"
  ok "备份完成并通过同恢复点自检：${bkp_id}"
  printf "  位置: %s\n  数据库: %s (%s 字节, SHA256=%s...)\n  校验: %s | 海报归档: %s (清单 %s 项)\n" \
    "$final_dir" "$mode" "$db_size" "${db_sha:0:12}" "$verify_ok" "$posters_archived" "$posters_count"
  if [[ "$posters_archived" != "true" ]]; then
    warn "提示：本次仅备份了数据库与海报清单，未归档海报图片文件；如海报文件丢失，无法仅靠数据库备份恢复图片。"
  fi
  return 0
}

# 入口脚本留在上传目录，Git 工作树放在独立子目录，Docker 只接收 MediaDB。
fetch_mediadb_source() {
  local base="$1" url="$2" branch="$3" checkout="$1/app" required
  mkdir -p -- "$base" || return 1
  if [[ ! -e "$checkout" ]]; then
    git clone --depth 1 --branch "$branch" -- "$url" "$checkout" || return 1
  elif [[ ! -d "$checkout/.git" || "$(git -C "$checkout" remote get-url origin 2>/dev/null)" != "$url" ]]; then
    err "目标目录已存在且来源不匹配，已保留原目录：$checkout"
    return 1
  fi
  for required in Dockerfile docker-compose.yml .env.production.example backend/app/main.py frontend/package-lock.json; do
    [[ -f "$checkout/$required" ]] || { err "源码不完整，缺少 $required"; return 1; }
  done
  FETCHED_APP_DIR="$checkout"
}

# ==================== 选项 1：首次安装 / 一键部署（R4 单次迁移优先 + 互斥锁 + 中断续装） ====================

action_install() {
  local t0
  t0=$(now_ms)
  printf "\n%s=== 1. 首次安装 / 一键部署 MediaDB ===%s\n" "$C_BOLD" "$C_RESET"

  if [[ "$INSTALL_STATE" == "ready" && "$INSTALLED" -eq 1 ]]; then
    if (( QUICK_INSTALL )); then
      info "已有安装，保留当前配置。使用不带参数的菜单管理服务。"
      action_status
      return
    fi
    warn "检测到已就绪的安装目录：${INSTALL_DIR}"
    info "为保护现有配置与数据库，重复安装不会覆盖 .env 或 data 目录。"
    if ! confirm_yn "是否基于现有目录核验迁移并启动全套服务（保留所有数据与配置）" "Y"; then
      return 0
    fi
    acquire_op_lock "install_resume" || return 1
    local op_st="failed"
    trap 'trap - RETURN; release_op_lock "$op_st" ""' RETURN
    local mode port
    mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"
    port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
    if [[ "$mode" == "postgres" ]]; then
      compose_cmd up -d postgres redis || return 1
    fi
    compose_cmd run --rm --no-deps "$(active_app_service)" python -m app.db.maintenance migrate-schema --apply >/dev/null || {
      err "数据库结构迁移校验失败，已中止启动。"
      return 1
    }
    local -a prof_args=()
    [[ "$(active_slot_name)" == "green" ]] && prof_args+=(--profile green)
    compose_cmd "${prof_args[@]}" up -d "$(active_app_service)" worker scheduler || return 1
    if wait_http_ready "http://127.0.0.1:${port}/readyz" 60; then
      ok "现有安装已就绪！管理台：http://127.0.0.1:${port}"
      op_st="done"
    else
      err "服务未在 60 秒内通过 /readyz，请通过菜单 6 查看日志。"
      return 1
    fi
    return 0
  fi

  local resume_partial=0
  if [[ "$INSTALL_STATE" == "partial" && -n "$INSTALL_DIR" && -f "$ENV_FILE" ]]; then
    warn "检测到上次安装中断（目录：${INSTALL_DIR}，已有 .env 但尚未完成就绪验收）。"
    if (( QUICK_INSTALL )) || confirm_yn "是否保留现有 .env 从构建与迁移步骤继续完成安装" "Y"; then
      resume_partial=1
    else
      return 0
    fi
  fi

  # 1. 环境预检
  info "步骤 1/5：执行宿主机环境预检..."
  local os_pretty="Unknown"
  [[ -f /etc/os-release ]] && os_pretty=$(grep '^PRETTY_NAME=' /etc/os-release | cut -d'=' -f2- | tr -d '"')
  local arch
  arch="$(uname -m)"
  info "系统：${os_pretty} | 架构：${arch} | 当前用户：$(whoami)"

  local missing_deps=() cmd
  for cmd in git curl python3; do
    command -v "$cmd" >/dev/null 2>&1 || missing_deps+=("$cmd")
  done
  command -v flock >/dev/null 2>&1 || missing_deps+=(util-linux)
  command -v ss >/dev/null 2>&1 || missing_deps+=(iproute2)
  if ! command -v docker >/dev/null 2>&1; then
    missing_deps+=(docker.io docker-compose-v2)
  elif ! docker compose version >/dev/null 2>&1; then
    err "已安装 Docker，但缺少 Compose v2。请按当前 Docker 的安装来源补齐 Compose 插件后重试。"
    return 1
  fi
  if [[ ${#missing_deps[@]} -gt 0 ]]; then
    warn "缺少必要依赖：${missing_deps[*]}"
    if [[ "$EUID" != 0 ]] || ! command -v apt-get >/dev/null 2>&1; then
      err "请先安装所列依赖，或在 Ubuntu 上以 root 运行安装。"
      return 1
    fi
    if (( ! QUICK_INSTALL )); then confirm_yn "是否通过 apt 安装所列 Ubuntu 软件包" "N" || return 1; fi
    apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-remove ca-certificates "${missing_deps[@]}" || {
      err "依赖安装未完成。请检查 Ubuntu 软件源与 Docker Compose v2 后重试。"
      return 1
    }
  fi
  docker compose version >/dev/null 2>&1 || { err "未找到 Docker Compose v2。"; return 1; }
  if ! docker info >/dev/null 2>&1; then
    err "无法访问 Docker 守护进程（请启动 docker 服务或将当前用户加入 docker 组）。"
    return 1
  fi

  local target_dir="$INSTALL_DIR"
  local repo_url="local" deploy_mode="sqlite" bind_host="0.0.0.0" port="$DEFAULT_HOST_PORT" public_url=""
  local data_dir="$DEFAULT_DATA_DIR" poster_dir="$DEFAULT_POSTER_DIR" bkp_dir="$DEFAULT_BACKUP_DIR" log_dir="$DEFAULT_LOG_DIR"

  if (( resume_partial == 0 )); then
    # 2. 引导配置参数
    info "步骤 2/5：引导配置安装路径、代码来源与运行模式..."
    local script_dir=""
    script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" 2>/dev/null && pwd || true)"
    local default_dir="$DEFAULT_INSTALL_DIR"
    if [[ -f "${script_dir}/Dockerfile" && -f "${script_dir}/docker-compose.yml" && -z "${MEDIADB_INSTALL_DIR:-}" ]]; then
      default_dir="$script_dir"
    fi

    if (( ! QUICK_INSTALL )); then read -rp "安装目录 [${default_dir}]: " target_dir || return 1; fi
    target_dir="${target_dir:-$default_dir}"
    mkdir -p -- "$target_dir" || return 1
    target_dir="$(cd "$target_dir" && pwd -P)" || return 1
    if (( QUICK_INSTALL )) && probe_port_listening "$port"; then
      err "端口 $port 已占用，未中止其他服务或改换端口。"
      return 1
    fi

    local avail_gb
    mkdir -p "$(dirname "$target_dir")" 2>/dev/null || true
    avail_gb=$(df -BG "$(dirname "$target_dir")" 2>/dev/null | awk 'NR==2 {gsub(/G/,"",$4); print $4}')
    if [[ -n "$avail_gb" && "$avail_gb" -lt 3 ]]; then
      warn "目标磁盘剩余空间仅 ${avail_gb} GB（推荐 ≥ 5 GB）。"
      (( ! QUICK_INSTALL )) && confirm_yn "空间偏低，是否仍继续安装" "N" || return 1
    fi

    local branch="main"
    if [[ -f "${target_dir}/Dockerfile" && -f "${target_dir}/docker-compose.yml" ]]; then
      info "检测到目标目录已包含 MediaDB 源码，将直接复用本地代码。"
      repo_url=$(cd "$target_dir" && git remote get-url origin 2>/dev/null || echo "local")
    else
      repo_url="$DEFAULT_REPO_URL"
      if (( ! QUICK_INSTALL )); then
        read -rp "Git 仓库地址 [${DEFAULT_REPO_URL}]: " repo_url || return 1
        repo_url="${repo_url:-$DEFAULT_REPO_URL}"
        read -rp "分支或发布标签 [${branch}]: " branch || return 1
      fi
      branch="${branch:-main}"
      info "正在拉取代码到 ${target_dir}..."
      if ! fetch_mediadb_source "$target_dir" "$repo_url" "$branch"; then
        err "代码拉取失败，请核对仓库地址、网络/代理或分支名称。"
        return 1
      fi
      target_dir="$FETCHED_APP_DIR"
    fi
    if [[ -e "$target_dir/.env" ]]; then
      err "找到已有配置，未覆盖。请从 $target_dir 运行该目录内的 mediadb.sh 检查安装状态。"
      return 1
    fi

    printf "选择数据库模式：\n  1) SQLite WAL 轻量单机（默认，内存占用低）\n  2) PostgreSQL 17 + Redis 7 生产栈（高并发推荐）\n"
    local mode_choice=""
    if (( ! QUICK_INSTALL )); then read -rp "请选择 [1-2，默认 1]: " mode_choice || return 1; fi
    [[ "$mode_choice" == "2" ]] && deploy_mode="postgres"

    while (( ! QUICK_INSTALL )); do
      read -rp "对外监听端口 [${port}]: " input_port
      port="${input_port:-$port}"
      if ! [[ "$port" =~ ^[0-9]+$ ]] || (( port < 1 || port > 65535 )); then
        warn "端口必须为 1–65535 的整数。"
        port="$DEFAULT_HOST_PORT"
        continue
      fi
      if probe_port_listening "$port"; then
        warn "端口 ${port} 已被本机其他服务占用，请改选其他端口。"
        port=$((port + 1))
        continue
      fi
      break
    done

    local host_ip
    host_ip=$(hostname -I 2>/dev/null | awk '{print $1}' || echo "127.0.0.1")
    local default_public="${MEDIADB_PUBLIC_BASE_URL:-http://${host_ip:-127.0.0.1}:${port}}"
    if (( ! QUICK_INSTALL )); then read -rp "对外访问基址 MEDIADB_PUBLIC_BASE_URL [${default_public}]: " public_url || return 1; fi
    public_url="${public_url:-$default_public}"
    public_url="${public_url%/}"

    local in_data="" in_poster="" in_bkp="" in_log="" tmdb_key=""
    if (( ! QUICK_INSTALL )); then
      read -rp "本机数据目录（存放 DB 元数据） [${data_dir}]: " in_data || return 1
      data_dir="${in_data:-$data_dir}"
      read -rp "海量海报存储目录（支持 NAS） [${poster_dir}]: " in_poster || return 1
      poster_dir="${in_poster:-$poster_dir}"
      read -rp "数据库备份目录（支持 NAS） [${bkp_dir}]: " in_bkp || return 1
      bkp_dir="${in_bkp:-$bkp_dir}"
      read -rp "每周系统日志目录（支持 NAS） [${log_dir}]: " in_log || return 1
      log_dir="${in_log:-$log_dir}"
      printf "可选配置 TMDB API Key（回车跳过，稍后在后台填写，输入不回显）: "
      read -rs tmdb_key || return 1
      printf "\n"
    fi

    local admin_pwd secret_key api_key pg_pwd
    admin_pwd="mdadm_$(gen_secret 8)"
    secret_key="$(gen_secret 32)"
    api_key="md_live_$(gen_secret 18)"
    pg_pwd="mdpg_$(gen_secret 12)"

    printf "\n%s--- 部署配置摘要（已脱敏） ---%s\n" "$C_BOLD" "$C_RESET"
    printf "  安装目录     : %s\n" "$target_dir"
    printf "  数据库模式   : %s\n" "$deploy_mode"
    printf "  监听地址     : %s:%s\n" "$bind_host" "$port"
    printf "  对外访问基址 : %s\n" "$public_url"
    printf "  本机数据目录 : %s\n" "$data_dir"
    printf "  海报存储目录 : %s\n" "$poster_dir"
    printf "  数据库备份   : %s\n" "$bkp_dir"
    printf "  按周系统日志 : %s\n" "$log_dir"
    printf "  TMDB Key     : %s\n" "$(mask_val "$tmdb_key")"
    printf "  初始凭据     : 自动生成高熵随机密码与密钥（写入 %s/.env，权限 600）\n" "$target_dir"
    if (( ! QUICK_INSTALL )); then confirm_yn "确认开始构建并部署 MediaDB" "Y" || return 0; fi

    INSTALL_DIR="$target_dir"
    ENV_FILE="${INSTALL_DIR}/.env"
    STATE_DIR="${INSTALL_DIR}/.mediadb-state"
    LOCK_FILE="${STATE_DIR}/ops.lock"
    LAST_OP_FILE="${STATE_DIR}/last_op.json"
    UPGRADE_LOG_FILE="${STATE_DIR}/upgrades.log"
    INSTALL_STATE_FILE="${STATE_DIR}/install.state"
    mkdir -p "$STATE_DIR"
    acquire_op_lock "install" || return 1
    local op_status="failed"
    trap 'trap - RETURN; release_op_lock "$op_status" ""' RETURN
    set_install_state "in_progress"

    # 3. 写入 .env（绝不覆盖已有 .env）
    info "步骤 3/5：生成安全 .env 配置..."
    if [[ ! -f "$ENV_FILE" ]]; then
      install -m 600 "${INSTALL_DIR}/.env.production.example" "$ENV_FILE" || return 1
      local commit_full commit_short init_tag
      commit_full=$(cd "$INSTALL_DIR" && git rev-parse HEAD 2>/dev/null || echo "local")
      commit_short="${commit_full:0:12}"
      init_tag="v${SCRIPT_VERSION}-${commit_short}"
      env_set_in_file "$ENV_FILE" "MEDIADB_DEPLOY_MODE" "$deploy_mode"
      env_set_in_file "$ENV_FILE" "MEDIADB_ACTIVE_SLOT" "blue"
      env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_ROLE" "api"
      env_set_in_file "$ENV_FILE" "MEDIADB_GREEN_ROLE" "candidate"
      env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_IMAGE" "mediadb-app:${init_tag}"
      env_set_in_file "$ENV_FILE" "MEDIADB_GREEN_IMAGE" "mediadb-app:${init_tag}"
      env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_RELEASE_TAG" "$init_tag"
      env_set_in_file "$ENV_FILE" "MEDIADB_GREEN_RELEASE_TAG" "$init_tag"
      env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_BUILD_COMMIT" "$commit_full"
      env_set_in_file "$ENV_FILE" "MEDIADB_GREEN_BUILD_COMMIT" "$commit_full"
      env_set_in_file "$ENV_FILE" "MEDIADB_WORKER_IMAGE" "mediadb-app:${init_tag}"
      env_set_in_file "$ENV_FILE" "MEDIADB_SCHEDULER_IMAGE" "mediadb-app:${init_tag}"
      env_set_in_file "$ENV_FILE" "MEDIADB_BUILD_COMMIT" "$commit_full"
      env_set_in_file "$ENV_FILE" "MEDIADB_RELEASE_TAG" "$init_tag"
      env_set_in_file "$ENV_FILE" "MEDIADB_AUTO_MIGRATE" "false"
      env_set_in_file "$ENV_FILE" "MEDIADB_BIND_HOST" "$bind_host"
      env_set_in_file "$ENV_FILE" "MEDIADB_PORT" "$port"
      env_set_in_file "$ENV_FILE" "MEDIADB_PUBLIC_BASE_URL" "$public_url"
      env_set_in_file "$ENV_FILE" "MEDIADB_DATA_DIR" "$data_dir"
      env_set_in_file "$ENV_FILE" "MEDIADB_POSTER_DIR" "$poster_dir"
      env_set_in_file "$ENV_FILE" "MEDIADB_BACKUP_DIR" "$bkp_dir"
      env_set_in_file "$ENV_FILE" "MEDIADB_LOG_DIR" "$log_dir"
      env_set_in_file "$ENV_FILE" "MEDIADB_ADMIN_PASSWORD" "$admin_pwd"
      env_set_in_file "$ENV_FILE" "MEDIADB_SECRET_KEY" "$secret_key"
      env_set_in_file "$ENV_FILE" "MEDIADB_DEFAULT_API_KEY" "$api_key"
      env_set_in_file "$ENV_FILE" "MEDIADB_TMDB_API_KEY" "$tmdb_key"
      if [[ "$deploy_mode" == "postgres" ]]; then
        env_set_in_file "$ENV_FILE" "POSTGRES_PASSWORD" "$pg_pwd"
        env_set_in_file "$ENV_FILE" "MEDIADB_DATABASE_URL" "postgresql+asyncpg://mediadb:${pg_pwd}@postgres:5432/mediadb"
        env_set_in_file "$ENV_FILE" "MEDIADB_REDIS_URL" "redis://redis:6379/0"
      fi
    fi
    save_install_pointer "$INSTALL_DIR" "$repo_url" || { err "安装位置保存失败，已停止。"; return 1; }
  else
    acquire_op_lock "install_resume" || return 1
    local op_status="failed"
    trap 'trap - RETURN; release_op_lock "$op_status" ""' RETURN
    set_install_state "in_progress"
    deploy_mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"
    port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
    public_url="$(env_get MEDIADB_PUBLIC_BASE_URL "http://127.0.0.1:${port}")"
  fi

  mkdir -p "$(data_root_dir)" "$(poster_root_dir)" "$(backup_root_dir)" "$(log_root_dir)"

  # 4. 构建镜像（写入只读 build-manifest.json）
  info "步骤 4/5：构建生产镜像（多阶段 Vue3 + Python 3.11）..."
  local build_commit release_tag
  build_commit="$(env_get MEDIADB_BUILD_COMMIT local)"
  release_tag="$(env_get MEDIADB_RELEASE_TAG v${SCRIPT_VERSION})"
  if ! (cd "$INSTALL_DIR" && docker build \
      --build-arg "MEDIADB_BUILD_COMMIT=${build_commit}" \
      --build-arg "MEDIADB_RELEASE_TAG=${release_tag}" \
      --build-arg "MEDIADB_BUILD_TIME=$(now_iso)" \
      -t "mediadb-app:${release_tag}" .); then
    set_install_state "partial"
    err "镜像构建失败（状态已标记为 partial，可修复网络后重进选项 1 续装，不会丢失 .env）。"
    return 1
  fi

  # 5. 先启动数据库依赖 -> 运行单次迁移与默认初始化 -> 成功后才启动 API / worker / scheduler（杜绝并发初始化竞争）
  info "步骤 5/5：先执行单次数据库迁移与初始化，完成后启动全套服务栈..."
  if [[ "$deploy_mode" == "postgres" ]]; then
    compose_cmd up -d postgres redis || { set_install_state "partial"; err "PostgreSQL/Redis 启动失败。"; return 1; }
    local pg_user pg_db wait_pg=0
    pg_user="$(env_get POSTGRES_USER mediadb)"
    pg_db="$(env_get POSTGRES_DB mediadb)"
    while (( wait_pg < 45 )); do
      if compose_cmd exec -T postgres pg_isready -U "$pg_user" -d "$pg_db" >/dev/null 2>&1 \
         && compose_cmd exec -T redis redis-cli ping >/dev/null 2>&1; then
        break
      fi
      sleep 1
      ((wait_pg++))
    done
    if (( wait_pg >= 45 )); then
      set_install_state "partial"
      err "PostgreSQL 或 Redis 未在 45 秒内就绪。"
      return 1
    fi
  fi

  if ! compose_cmd run --rm --no-deps -e MEDIADB_AUTO_MIGRATE=true app-blue \
      python -c "import asyncio; from app.db.init_db import init_database; print(asyncio.run(init_database(auto_migrate=True, read_only_check=False)))"; then
    set_install_state "partial"
    err "单次数据库迁移与初始化失败！未启动应用与后台角色。"
    return 1
  fi

  compose_cmd up -d app-blue worker scheduler || {
    set_install_state "partial"
    err "服务栈启动失败。"
    return 1
  }

  if wait_http_ready "http://127.0.0.1:${port}/readyz" 90 \
     && verify_http_entry_identity host "http://127.0.0.1:${port}" "$release_tag" "$build_commit" "blue"; then
    set_install_state "ready"
    op_status="done"
    local elapsed_s=$(( ($(now_ms) - t0) / 1000 ))
    ok "MediaDB 安装部署成功并通过入口与静态资源核验（耗时 ${elapsed_s}s）！"
    printf "  本机管理台 : http://127.0.0.1:%s\n" "$port"
    printf "  对外基址   : %s（尚未做外网连通探测）\n" "$public_url"
    printf "  API 入口   : %s/api/v1\n" "$public_url"
    printf "  初始凭据   : 已安全写入 %s（权限 600，请使用 cat/grep 自行查阅并在首次登录后修改密码）\n" "$ENV_FILE"
  else
    set_install_state "partial"
    err "服务未在 90 秒内通过 /readyz 或入口静态资源校验，状态保持为 partial，请通过菜单 6 查看日志。"
    return 1
  fi
}

# 选项 2：候选预热与直连升级

action_upgrade() {
  local total_t0
  total_t0=$(now_ms)
  printf "\n%s=== 2. 一键安全升级（预构建 + 自动备库 + 预热后直连重启） ===%s\n" "$C_BOLD" "$C_RESET"

  acquire_op_lock "upgrade" || return 1
  local op_status="failed"
  local op_detail=""
  trap 'trap - RETURN; release_op_lock "$op_status" "$op_detail"' RETURN

  local old_slot new_slot old_svc new_svc port old_ver
  old_slot="$(active_slot_name)"
  [[ "$old_slot" == blue ]] || { err "直连模式需要蓝色主服务，请核对安装状态。"; return 1; }
  new_slot="$(inactive_slot_name)"
  old_svc="app-${old_slot}"
  new_svc="app-${new_slot}"
  port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
  old_ver="$(env_get MEDIADB_RELEASE_TAG v${SCRIPT_VERSION})"

  info "当前运行槽位：${old_slot} | 当前版本：${old_ver}"

  local target_ref=""
  if [[ -d "${INSTALL_DIR}/.git" ]]; then
    info "正在从远端获取最新提交与标签..."
    git -C "$INSTALL_DIR" fetch --tags --prune origin || { err "仓库更新失败，保持原服务。"; return 1; }
    read -rp "输入目标分支/标签/提交号（回车默认当前分支最新提交）: " target_ref
    target_ref="${target_ref//[[:space:]]/}"
  else
    warn "当前目录非 Git 仓库，将直接使用当前源码目录构建新版本镜像。"
  fi

  local build_src="$INSTALL_DIR"
  local staging_src=""
  local target_commit_full=""
  local target_commit_short=""
  if [[ -d "${INSTALL_DIR}/.git" ]]; then
    staging_src="${STATE_DIR}/build_stage_$(date +%s)"
    local git_ref=""
    if [[ -n "$target_ref" ]]; then
      if ! target_commit_full=$(cd "$INSTALL_DIR" && git rev-parse --verify "${target_ref}^{commit}" 2>/dev/null); then
        op_detail="invalid_git_ref"
        err "目标引用「${target_ref}」无效，已立即中止升级（绝不静默回退 HEAD）！"
        return 1
      fi
      git_ref="$target_commit_full"
    else
      if target_commit_full=$(cd "$INSTALL_DIR" && git rev-parse --verify "FETCH_HEAD^{commit}" 2>/dev/null); then
        git_ref="$target_commit_full"
      elif target_commit_full=$(cd "$INSTALL_DIR" && git rev-parse --verify "HEAD^{commit}" 2>/dev/null); then
        git_ref="$target_commit_full"
      else
        op_detail="git_head_missing"
        err "无法解析当前仓库提交，已中止升级。"
        return 1
      fi
    fi
    target_commit_short="${target_commit_full:0:12}"
    mkdir -p "$staging_src"
    if ! (git -C "$INSTALL_DIR" archive "$git_ref" | tar -x -C "$staging_src") || [[ ! -f "$staging_src/Dockerfile" ]]; then
      rm -rf "$staging_src"
      op_detail="git_archive_failed"
      err "导出目标提交 ${target_commit_full} 代码失败，已中止升级。"
      return 1
    fi
    build_src="$staging_src"
  else
    target_commit_full="local_$(date +%Y%m%d%H%M%S)"
    target_commit_short="$target_commit_full"
  fi

  local target_app_ver="$SCRIPT_VERSION"
  if [[ -f "${build_src}/backend/app/__init__.py" ]]; then
    local parsed_ver
    parsed_ver=$(python3 - "${build_src}/backend/app/__init__.py" <<'PYEOF' 2>/dev/null || true
import pathlib, re, sys
m = re.search(r'APP_VERSION\s*=\s*["\']([^"\']+)["\']', pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
if m:
    print(m.group(1).strip())
PYEOF
    )
    [[ -n "$parsed_ver" ]] && target_app_ver="$parsed_ver"
  fi
  local new_tag="v${target_app_ver}-${target_commit_short}-$(date +%H%M%S)"
  local new_image="mediadb-app:${new_tag}"
  printf "  目标提交 : %s (应用版本 v%s)\n" "$target_commit_full" "$target_app_ver"
  printf "  升级路径 : %s  -->  %s (内部预热槽位: %s)\n" "$old_ver" "$new_tag" "$new_slot"
  printf "  切换机制 : 独立构建 → 强制备库 → 迁移预检 → 同步编排 → 候选预热(只读+静态资源) → 重建直连 API（短暂中断） → 后台心跳交接\n"
  confirm_yn "确认执行安全升级" "Y" || { op_status="cancelled"; rm -rf "$staging_src"; return 0; }

  # 若新提交更新了编排配置，先备份原编排，且必须等到备份与迁移预检通过后再应用；升级失败时自动还原原编排
  local cfg_bak_dir=""
  local compose_applied=0
  restore_compose_backup() {
    if (( compose_applied == 1 )) && [[ -n "$cfg_bak_dir" && -d "$cfg_bak_dir" ]]; then
      for f_rel in docker-compose.yml docker-compose.prod.yml; do
        [[ -f "${cfg_bak_dir}/${f_rel}" ]] && cp -f "${cfg_bak_dir}/${f_rel}" "${INSTALL_DIR}/${f_rel}" 2>/dev/null || true
      done
      compose_applied=0
      warn "已还原升级前的 docker-compose 编排配置（来自 ${cfg_bak_dir}）。"
    fi
  }
  if [[ -n "$staging_src" ]]; then
    local cfg_changed=0
    for f_rel in docker-compose.yml docker-compose.prod.yml; do
      if [[ -f "${staging_src}/${f_rel}" ]] && ! cmp -s "${staging_src}/${f_rel}" "${INSTALL_DIR}/${f_rel}" 2>/dev/null; then
        cfg_changed=1
      fi
    done
    if (( cfg_changed == 1 )); then
      cfg_bak_dir="${STATE_DIR}/compose_bak_$(date +%Y%m%d_%H%M%S)"
      mkdir -p "${cfg_bak_dir}"
      cp -f "${INSTALL_DIR}/docker-compose.yml" "${cfg_bak_dir}/docker-compose.yml" 2>/dev/null || true
      cp -f "${INSTALL_DIR}/docker-compose.prod.yml" "${cfg_bak_dir}/docker-compose.prod.yml" 2>/dev/null || true
      info "检测到目标版本更新了编排文件，将在备库与迁移预检通过后同步（原配置已备份至 ${cfg_bak_dir}）。"
    fi
  fi

  # Step 1: 独立目录构建候选镜像（写入只读 build-manifest.json，旧版持续服务）
  local build_t0
  build_t0=$(now_ms)
  info "[1/5] 正在独立构建候选镜像 ${new_image}（旧版 ${old_svc} 继续对外服务）..."
  if ! docker build \
      --build-arg "MEDIADB_BUILD_COMMIT=${target_commit_full}" \
      --build-arg "MEDIADB_RELEASE_TAG=${new_tag}" \
      --build-arg "MEDIADB_BUILD_TIME=$(now_iso)" \
      -t "$new_image" "$build_src"; then
    rm -rf "$staging_src"
    op_detail="candidate_build_failed"
    err "候选镜像构建失败！旧版 ${old_svc} (${old_ver}) 路由未变，继续正常服务。"
    return 1
  fi
  local image_digest
  image_digest=$(docker image inspect --format='{{.Id}}' "$new_image" 2>/dev/null || echo "unknown")
  local build_ms=$(( $(now_ms) - build_t0 ))
  ok "候选镜像构建完成（耗时 $((build_ms / 1000))s | 摘要 ${image_digest}）。"

  # Step 2: 强制执行升级前在线备份与同恢复点自检（先备库再碰编排文件）
  info "[2/5] 正在执行升级前强制在线备份与同恢复点自检..."
  if ! perform_backup_core "pre-upgrade-${old_ver}-to-${new_tag}" "no"; then
    rm -rf "$staging_src"
    op_detail="pre_upgrade_backup_failed"
    err "升级前备份失败，已立即中止升级！旧版 ${old_svc} (${old_ver}) 与原编排均未修改。"
    return 1
  fi
  local bkp_id="${LAST_CREATED_BACKUP_ID:-unknown}"

  mkdir -p "$(data_root_dir)" "$(poster_root_dir)" "$(backup_root_dir)" "$(log_root_dir)" 2>/dev/null || true

  # 严格解析数据库结构迁移预检（解析 pending_versions JSON 并检查退出码，失败即止）
  info "正在预检并应用数据库兼容结构迁移..."
  local mig_preview=""
  if ! mig_preview=$(docker run --rm --env-file "$ENV_FILE" \
      --network "mediadb_mediadb-net" \
      -e MEDIADB_DATA_DIR=/app/data \
      -e MEDIADB_POSTER_DIR=/app/posters \
      -e MEDIADB_BACKUP_DIR=/app/backups \
      -e MEDIADB_LOG_DIR=/app/logs \
      -v "$(data_root_dir):/app/data" \
      -v "$(poster_root_dir):/app/posters" \
      -v "$(backup_root_dir):/app/backups" \
      -v "$(log_root_dir):/app/logs" \
      "$new_image" python -m app.db.maintenance migrate-schema); then
    rm -rf "$staging_src"
    op_detail="schema_preview_failed"
    err "数据库结构迁移预检失败，已中止升级并保留旧版 ${old_svc} 继续服务！"
    return 1
  fi
  local pending_cnt="0"
  if ! pending_cnt=$(python3 - "$mig_preview" <<'PYEOF'
import json, sys
d = json.loads(sys.argv[1])
p = d.get("pending_versions")
if not isinstance(p, list):
    raise SystemExit("migrate-schema 输出缺少 pending_versions 列表")
print(len(p))
PYEOF
  ); then
    rm -rf "$staging_src"
    op_detail="schema_preview_parse_failed"
    err "无法解析迁移预检 JSON：${mig_preview}，已中止升级！"
    return 1
  fi

  if (( pending_cnt > 0 )); then
    info "检测到 ${pending_cnt} 项待执行无损兼容结构迁移，正在应用..."
    local mig_apply_out=""
    if ! mig_apply_out=$(docker run --rm --env-file "$ENV_FILE" \
        --network "mediadb_mediadb-net" \
        -e MEDIADB_DATA_DIR=/app/data \
        -e MEDIADB_POSTER_DIR=/app/posters \
        -e MEDIADB_BACKUP_DIR=/app/backups \
        -e MEDIADB_LOG_DIR=/app/logs \
        -v "$(data_root_dir):/app/data" \
        -v "$(poster_root_dir):/app/posters" \
        -v "$(backup_root_dir):/app/backups" \
        -v "$(log_root_dir):/app/logs" \
        "$new_image" python -m app.db.maintenance migrate-schema --apply); then
      rm -rf "$staging_src"
      op_detail="schema_apply_failed"
      err "数据库结构迁移执行失败！已中止升级，原服务与备份 ${bkp_id} 均保持安全。"
      [[ -n "$mig_apply_out" ]] && err "迁移输出：${mig_apply_out}"
      return 1
    fi
    if ! python3 -c "import json,sys; d=json.loads(sys.argv[1]); assert d.get('mode') == 'applied'" "$mig_apply_out" 2>/dev/null; then
      rm -rf "$staging_src"
      op_detail="schema_apply_invalid_output"
      err "数据库结构迁移返回异常：${mig_apply_out}，已中止升级。"
      return 1
    fi
    ok "数据库无损结构迁移已完成。"
  else
    info "数据库结构已是最新版本，无需执行迁移。"
  fi

  # 备库与迁移均通过后再同步新版编排，随后清理暂存源码目录
  if [[ -n "$cfg_bak_dir" && -n "$staging_src" ]]; then
    for f_rel in docker-compose.yml docker-compose.prod.yml; do
      [[ -f "${staging_src}/${f_rel}" ]] && cp -f "${staging_src}/${f_rel}" "${INSTALL_DIR}/${f_rel}"
    done
    compose_applied=1
  fi
  rm -rf "$staging_src"

  # Step 3: 预热候选槽位（独立槽位身份变量 + 只读预热 + 精确 JSON 与静态资源校验）
  info "[3/5] 正在预热候选槽位 ${new_svc}（candidate 只读预热模式）..."
  if [[ "$new_slot" == "green" ]]; then
    MEDIADB_GREEN_IMAGE="$new_image" \
    MEDIADB_GREEN_ROLE="candidate" \
    MEDIADB_GREEN_RELEASE_TAG="$new_tag" \
    MEDIADB_GREEN_BUILD_COMMIT="$target_commit_full" \
      compose_cmd --profile green up -d --force-recreate app-green || {
        restore_compose_backup
        op_detail="candidate_start_failed"
        err "启动候选槽位 app-green 失败，旧版继续服务。"
        return 1
      }
  else
    MEDIADB_BLUE_IMAGE="$new_image" \
    MEDIADB_BLUE_ROLE="candidate" \
    MEDIADB_BLUE_AUTO_MIGRATE="false" \
    MEDIADB_BLUE_RELEASE_TAG="$new_tag" \
    MEDIADB_BLUE_BUILD_COMMIT="$target_commit_full" \
      compose_cmd up -d --force-recreate app-blue || {
        restore_compose_backup
        op_detail="candidate_start_failed"
        err "启动候选槽位 app-blue 失败，旧版继续服务。"
        return 1
      }
  fi

  if ! wait_container_readyz "$new_svc" 60; then
    compose_cmd --profile green stop "$new_svc" >/dev/null 2>&1 || true
    restore_compose_backup
    op_detail="candidate_readyz_failed"
    err "候选实例 ${new_svc} 未通过 /readyz 预热检查！已停止候选实例，旧版 ${old_svc} 继续正常服务。"
    return 1
  fi

  if ! verify_http_entry_identity container "$new_svc" "$new_tag" "$target_commit_full" "$new_slot"; then
    compose_cmd --profile green stop "$new_svc" >/dev/null 2>&1 || true
    restore_compose_backup
    op_detail="candidate_identity_or_static_failed"
    err "候选实例 ${new_svc} 未通过 JSON 版本身份/静态资源预热核验，已中止切换。"
    return 1
  fi
  ok "候选实例 ${new_svc} 通过 /readyz、精确版本身份与前端静态资源预热检查。"

  info "[4/5] 切换直连 API，期间可能短暂中断..."
  mkdir -p "${STATE_DIR}/probes"
  local probe_archive="${STATE_DIR}/probes/upgrade_${new_tag}.log"
  local probe_stop="${probe_archive}.stop"
  rm -f "$probe_archive" "$probe_stop"
  (
    while [[ ! -f "$probe_stop" ]]; do
      local t_req_start t_req_end raw_resp code body_part parsed_meta
      t_req_start="$(now_ms)"
      raw_resp=$(curl -sS --max-time 1.5 -w "\n%{http_code}" "http://127.0.0.1:${port}/health" 2>/dev/null || printf "\n000")
      t_req_end="$(now_ms)"
      code="${raw_resp##*$'\n'}"
      body_part="${raw_resp%$'\n'*}"
      parsed_meta=$(python3 - "$body_part" <<'PYEOF'
import json, sys
try:
    d = json.loads(sys.argv[1])
    print(f"{d.get('release_tag','')}|{d.get('slot','')}|{d.get('build_commit','')}")
except Exception:
    print("||")
PYEOF
      )
      printf "%s %s %s %s\n" "$t_req_start" "$t_req_end" "$code" "$parsed_meta" >> "$probe_archive"
      sleep 0.06
    done
  ) &
  local probe_pid=$!

  sleep 0.25
  local cutover_start_ms
  cutover_start_ms=$(now_ms)
  if ! direct_replace_api "$new_image" "$new_tag" "$target_commit_full" "$port"; then
    touch "$probe_stop"
    wait "$probe_pid" 2>/dev/null || true
    rm -f "$probe_stop"
    compose_cmd --profile green stop "$new_svc" >/dev/null 2>&1 || true
    op_detail="api_replace_failed"
    err "新应用启动失败，尝试恢复原版本。"
    restore_direct_api "$port"
    return 1
  fi

  # 观察 4 秒验证入口持续稳定返回新实例
  sleep 4
  touch "$probe_stop"
  wait "$probe_pid" 2>/dev/null || true
  rm -f "$probe_stop"

  local probe_summary
  probe_summary=$(python3 - "$probe_archive" "$cutover_start_ms" "$new_tag" blue <<'PYEOF'
import pathlib, sys
lines = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").splitlines()
start_ms = int(sys.argv[2])
target_tag = sys.argv[3]
target_slot = sys.argv[4]
first_new_end_ms = None
failed = 0
max_down_ms = 0
down_start = None
total_after = 0
new_hits = 0
for ln in lines:
    parts = ln.split(" ", 3)
    if len(parts) < 4:
        continue
    t_start, t_end, code, meta = int(parts[0]), int(parts[1]), parts[2], parts[3]
    meta_parts = meta.split("|")
    tag = meta_parts[0] if len(meta_parts) > 0 else ""
    slot = meta_parts[1] if len(meta_parts) > 1 else ""
    if t_end < start_ms:
        continue
    total_after += 1
    if code == "200":
        if down_start is not None:
            max_down_ms = max(max_down_ms, t_end - down_start)
            down_start = None
        if tag == target_tag and (not target_slot or slot == target_slot):
            new_hits += 1
            if first_new_end_ms is None:
                first_new_end_ms = t_end
    else:
        failed += 1
        if down_start is None:
            down_start = t_start
if down_start is not None and lines:
    last_end = int(lines[-1].split(" ", 2)[1])
    max_down_ms = max(max_down_ms, last_end - down_start)
cutover_ms = (first_new_end_ms - start_ms) if first_new_end_ms is not None else -1
print(f"{cutover_ms}|{failed}|{max_down_ms}|{total_after}|{new_hits}")
PYEOF
  )

  local cutover_ms failed_reqs max_down_ms total_probes new_hits
  IFS='|' read -r cutover_ms failed_reqs max_down_ms total_probes new_hits <<< "$probe_summary"

  # 从用户入口核验新实例身份、/readyz 与静态资源；异常自动回切旧应用（严禁还原旧库）
  if (( cutover_ms < 0 )) || ! verify_http_entry_identity host "http://127.0.0.1:${port}" "$new_tag" "$target_commit_full" blue; then
    warn "切换后用户入口校验异常（cutover_ms=${cutover_ms}, failed=${failed_reqs}, new_hits=${new_hits}），正在自动回切旧槽位 ${old_svc}（保留数据库最新写入，绝不还原旧库）..."
    compose_cmd --profile green stop "$new_svc" >/dev/null 2>&1 || true
    restore_compose_backup
    op_detail="post_cutover_auto_reverted"
    restore_direct_api "$port"
    return 1
  fi

  info "[5/5] 直连入口已核验，交接后台服务..."
  compose_cmd --profile green stop app-green || warn "请检查候选容器状态"
  env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_IMAGE" "$new_image"
  env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_ROLE" "api"
  env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_RELEASE_TAG" "$new_tag"
  env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_BUILD_COMMIT" "$target_commit_full"
  env_set_in_file "$ENV_FILE" "MEDIADB_WORKER_IMAGE" "$new_image"
  env_set_in_file "$ENV_FILE" "MEDIADB_SCHEDULER_IMAGE" "$new_image"
  env_set_in_file "$ENV_FILE" "MEDIADB_BUILD_COMMIT" "$target_commit_full"
  env_set_in_file "$ENV_FILE" "MEDIADB_RELEASE_TAG" "$new_tag"

  # 优雅停旧后台角色（排空在途任务）再启新版后台角色，确保单调度者零双跑
  compose_cmd stop -t 20 scheduler || warn "停止旧 scheduler 超时，继续重建以强制单实例切换。"
  compose_cmd stop -t 35 worker || warn "停止旧 worker 超时，继续重建。"
  if ! compose_cmd up -d --force-recreate worker scheduler; then
    op_detail="background_handover_failed"
    err "新版 worker / scheduler 启动失败！当前新版 Web 入口保持运行且保留全部数据库写入，请用菜单 6 排查后台日志。"
    return 1
  fi

  # 等待并验证新版 worker 与 scheduler 写入共享心跳
  local bg_wait=0 bg_ok=0
  while (( bg_wait < 30 )); do
    local ch_json=""
    ch_json=$(curl -fsS --max-time 3 "http://127.0.0.1:${port}/cluster-health" 2>/dev/null || true)
    if [[ -n "$ch_json" ]] && python3 - "$ch_json" "$target_commit_full" <<'PYEOF'
import json, sys
d = json.loads(sys.argv[1])
exp_c = sys.argv[2]
svcs = d.get("services") or {}
w = svcs.get("worker") or {}
s = svcs.get("scheduler") or {}
ok = (
    d.get("worker_alive") is True
    and d.get("scheduler_alive") is True
    and (not exp_c or w.get("build_commit") == exp_c)
    and (not exp_c or s.get("build_commit") == exp_c)
)
sys.exit(0 if ok else 1)
PYEOF
    then
      bg_ok=1
      break
    fi
    sleep 1
    ((bg_wait++))
  done

  if (( bg_ok == 0 )); then
    op_detail="background_heartbeat_unverified"
    warn "新版 worker / scheduler 在 30 秒内未全部回报匹配提交的新心跳，请立即查看菜单 9 与菜单 6！"
    return 1
  fi

  local total_s=$(( ($(now_ms) - total_t0) / 1000 ))
  local sla_label="直连重建实测"

  printf "%s | %s -> %s | commit=%s | digest=%s | slot=%s | backup=%s | cutover=%sms | failed=%s/%s | max_down=%sms | total=%ss\n" \
    "$(now_iso)" "$old_ver" "$new_tag" "$target_commit_short" "${image_digest:0:19}" blue "$bkp_id" "$cutover_ms" "$failed_reqs" "$total_probes" "$max_down_ms" "$total_s" \
    >> "$UPGRADE_LOG_FILE"

  op_status="done"
  op_detail="upgraded_to_${new_tag}"
  ok "安全升级完成！"
  printf "  版本变更   : %s -> %s (直连)\n" "$old_ver" "$new_tag"
  printf "  完整提交   : %s | 镜像摘要: %s\n" "$target_commit_full" "$image_digest"
  printf "  备份编号   : %s\n" "$bkp_id"
  printf "  切换窗口   : %s ms [%s] | 失败探针: %s/%s | 新版命中: %s | 最长中断: %s ms\n" \
    "$cutover_ms" "$sla_label" "$failed_reqs" "$total_probes" "$new_hits" "$max_down_ms"
  printf "  原始探针   : %s | 升级总耗时: %s 秒\n" "$probe_archive" "$total_s"
}

# ==================== 选项 3：交互式修改配置并逐项核验/双回滚（菜单 3 + 代理脱敏） ====================

action_configure() {
  printf "\n%s=== 3. 修改配置参数（交互式编辑 .env 并逐项核验生效） ===%s\n" "$C_BOLD" "$C_RESET"

  acquire_op_lock "configure" || return 1
  local op_status="failed"
  local op_detail=""
  trap 'trap - RETURN; release_op_lock "$op_status" "$op_detail"' RETURN

  printf "配置分类（提示：修改存储目录前请先手动同步好已有文件，避免挂载空目录）：\n"
  printf "  1) 访问与网络（端口、监听地址、对外基址、CORS、接口文档开关）\n"
  printf "  2) 并发与存储（并发数、分桶深度、海报/备份/周志目录路径）\n"
  printf "  3) 四大核心数据源与代理（TMDB/豆瓣/Bangumi/NeoDB 及代理）\n"
  printf "  4) 外部联动（MediaFlow PT / Emby 连接参数）\n"
  printf "  0) 返回主菜单\n"
  local cat_choice=""
  read -rp "请选择分类 [0-4]: " cat_choice
  [[ "$cat_choice" == "0" || -z "$cat_choice" ]] && { op_status="cancelled"; return 0; }

  # 每项格式: KEY|显示名|脱敏模式(0普通/1全秘密/2代理隐藏账密)|默认值|校验类型
  local -a fields=()
  case "$cat_choice" in
    1)
      fields=(
        "MEDIADB_BIND_HOST|宿主机监听地址|0|0.0.0.0|str"
        "MEDIADB_PORT|宿主机访问端口|0|5217|port"
        "MEDIADB_PUBLIC_BASE_URL|对外访问基址|0|http://127.0.0.1:5217|url"
        "MEDIADB_CORS_ORIGINS|CORS 允许源(*或逗号分隔)|0|*|str"
        "MEDIADB_ENABLE_DOCS|启用公开 Swagger/OpenAPI 文档(true将暴露/docs /redoc /openapi.json，生产建议false)|0|false|bool"
      )
      ;;
    2)
      fields=(
        "MEDIADB_FAST_WORKERS|实时高优队列并发数|0|3|int"
        "MEDIADB_BULK_WORKERS|批量低优队列并发数|0|2|int"
        "MEDIADB_POSTER_BUCKET_DEPTH|海报分桶深度(2或3)|0|2|int"
        "MEDIADB_MAX_IMPORT_UPLOAD_BYTES|单文件上传上限(字节)|0|10485760|int"
        "MEDIADB_POSTER_DIR|海量海报存储目录|0|${DEFAULT_POSTER_DIR}|str"
        "MEDIADB_BACKUP_DIR|数据库备份目录|0|${DEFAULT_BACKUP_DIR}|str"
        "MEDIADB_LOG_DIR|按周系统日志目录|0|${DEFAULT_LOG_DIR}|str"
        "MEDIADB_LOG_RETENTION_WEEKS|周志保留周数|0|12|int"
      )
      ;;
    3)
      fields=(
        "MEDIADB_GLOBAL_PROXY|全局代理地址|2||str"
        "MEDIADB_DOUBAN_PROXY|豆瓣专属代理地址|2||str"
        "MEDIADB_TMDB_API_KEY|TMDB API Key|1||str"
        "MEDIADB_DOUBAN_COOKIE|豆瓣 Cookie|1||str"
        "MEDIADB_BANGUMI_ACCESS_TOKEN|Bangumi Token|1||str"
        "MEDIADB_NEODB_ACCESS_TOKEN|NeoDB Token|1||str"
      )
      ;;
    4)
      fields=(
        "MEDIADB_MEDIAFLOW_URL|MediaFlow 地址|0||url_opt"
        "MEDIADB_MEDIAFLOW_API_KEY|MediaFlow Open API Key|1||str"
        "MEDIADB_EMBY_URL|Emby 服务器地址|0||url_opt"
        "MEDIADB_EMBY_API_KEY|Emby API Key|1||str"
      )
      ;;
    *)
      warn "无效选项。"
      op_status="cancelled"
      return 0
      ;;
  esac

  local tmp_env="${ENV_FILE}.candidate.$$"
  cp "$ENV_FILE" "$tmp_env"
  chmod 600 "$tmp_env"
  local -a diff_lines=()
  local -a changed_keys=()
  local changed=0
  local public_url_changed=""

  info "操作说明：直接回车保留当前值；输入 __CLEAR__ 可显式清空（需二次确认）。"
  for item in "${fields[@]}"; do
    local key label is_sec def_val vtype cur_val show_cur input_val=""
    IFS='|' read -r key label is_sec def_val vtype <<< "$item"
    cur_val="$(env_get "$key" "$def_val")"
    if [[ "$is_sec" == "1" ]]; then
      show_cur="$(mask_val "$cur_val")"
      printf "\n%s (%s)\n  当前值: %s | 默认值: %s\n  输入新值（不回显，回车保留）: " "$label" "$key" "$show_cur" "${def_val:-空}"
      read -rs input_val || true
      printf "\n"
    elif [[ "$is_sec" == "2" ]]; then
      show_cur="$(mask_proxy_val "$cur_val")"
      printf "\n%s (%s)\n  当前值: %s | 默认值: %s\n  输入新值（账密自动脱敏，不回显，回车保留）: " "$label" "$key" "$show_cur" "${def_val:-空}"
      read -rs input_val || true
      printf "\n"
    else
      printf "\n%s (%s)\n  当前值: %s | 默认值: %s\n  输入新值（回车保留）: " "$label" "$key" "${cur_val:-空}" "${def_val:-空}"
      read -r input_val || true
    fi

    [[ -z "$input_val" ]] && continue
    if [[ "$input_val" == "__CLEAR__" ]]; then
      confirm_yn "确认清空 ${key}" "N" || continue
      input_val=""
    else
      case "$vtype" in
        port)
          if ! [[ "$input_val" =~ ^[0-9]+$ ]] || (( input_val < 1 || input_val > 65535 )); then
            warn "无效端口 ${input_val}，已跳过。"
            continue
          fi
          if [[ "$input_val" != "$cur_val" ]] && probe_port_listening "$input_val"; then
            warn "端口 ${input_val} 已被占用，已跳过。"
            continue
          fi
          ;;
        int)
          if ! [[ "$input_val" =~ ^[0-9]+$ ]] || (( input_val < 1 )); then
            warn "${key} 必须为正整数，已跳过。"
            continue
          fi
          ;;
        bool)
          if [[ "$input_val" != "true" && "$input_val" != "false" ]]; then
            warn "${key} 仅支持 true 或 false，已跳过。"
            continue
          fi
          ;;
        url)
          if ! [[ "$input_val" =~ ^https?:// ]]; then
            warn "${key} 必须以 http:// 或 https:// 开头，已跳过。"
            continue
          fi
          input_val="${input_val%/}"
          ;;
        url_opt)
          if [[ -n "$input_val" ]] && ! [[ "$input_val" =~ ^https?:// ]]; then
            warn "${key} 必须以 http:// 或 https:// 开头，已跳过。"
            continue
          fi
          input_val="${input_val%/}"
          ;;
      esac
    fi

    env_set_in_file "$tmp_env" "$key" "$input_val"
    changed=1
    changed_keys+=("$key")
    [[ "$key" == "MEDIADB_PUBLIC_BASE_URL" ]] && public_url_changed="$input_val"
    if [[ "$is_sec" == "1" ]]; then
      diff_lines+=("  ${key}: $(mask_val "$cur_val") -> $(mask_val "$input_val")")
    elif [[ "$is_sec" == "2" ]]; then
      diff_lines+=("  ${key}: $(mask_proxy_val "$cur_val") -> $(mask_proxy_val "$input_val")")
    else
      diff_lines+=("  ${key}: ${cur_val:-空} -> ${input_val:-空}")
    fi
  done

  if (( changed == 0 )); then
    rm -f "$tmp_env"
    info "未修改任何配置项。"
    op_status="done"
    return 0
  fi

  printf "\n%s--- 即将生效的配置差异（已脱敏） ---%s\n" "$C_BOLD" "$C_RESET"
  printf "%s\n" "${diff_lines[@]}"
  if ! confirm_yn "确认保存并自动应用以上变更" "Y"; then
    rm -f "$tmp_env"
    op_status="cancelled"
    return 0
  fi

  local env_bak="${STATE_DIR}/env.bak.$(date +%Y%m%d_%H%M%S)"
  cp "$ENV_FILE" "$env_bak"
  chmod 600 "$env_bak"
  mv "$tmp_env" "$ENV_FILE"
  chmod 600 "$ENV_FILE"

  local active_svc port
  active_svc="$(active_app_service)"
  port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
  local -a prof_args=()
  [[ "$(active_slot_name)" == "green" ]] && prof_args+=(--profile green)

  local -a targets=("$active_svc" worker scheduler)

  rollback_config_change() {
    local old_db_url="${1:-}"
    err "配置核验失败，正在自动回滚 .env${old_db_url:+ 与数据库 public_base_url}..."
    cp "$env_bak" "$ENV_FILE"
    chmod 600 "$ENV_FILE"
    compose_cmd "${prof_args[@]}" up -d --force-recreate "${targets[@]}" >/dev/null 2>&1 || true
    if [[ -n "$old_db_url" ]]; then
      compose_cmd exec -T "$active_svc" python -m app.db.maintenance sync-public-url --url "$old_db_url" --apply >/dev/null 2>&1 || true
    fi
    local old_port
    old_port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
    wait_http_ready "http://127.0.0.1:${old_port}/readyz" 45 || true
    op_detail="config_reverted"
  }

  info "正在应用变更并重建受影响容器..."
  if ! compose_cmd "${prof_args[@]}" up -d --force-recreate "${targets[@]}" || ! wait_http_ready "http://127.0.0.1:${port}/readyz" 60; then
    rollback_config_change ""
    err "新配置未能通过 /readyz 校验，已恢复旧配置，请检查参数后重试。"
    return 1
  fi

  # 逐项核验配置实际生效来源（读取失败不得回退空对象报成功！）
  local eff_json=""
  if ! eff_json=$(compose_cmd exec -T "$active_svc" python -m app.db.maintenance inspect-config); then
    rollback_config_change ""
    err "无法从运行实例回读实际生效配置 (inspect-config 失败)，已回滚至旧配置。"
    return 1
  fi

  local old_db_public_url=""
  if [[ -n "$public_url_changed" ]]; then
    local need_db_sync=""
    need_db_sync=$(python3 - "$eff_json" <<'PYEOF'
import json, sys
d = json.loads(sys.argv[1])
it = (d.get("items") or {}).get("MEDIADB_PUBLIC_BASE_URL") or {}
if it.get("db_override"):
    print(it.get("db") or "")
PYEOF
    ) || { rollback_config_change ""; err "解析生效配置 JSON 失败，已回滚。"; return 1; }
    if [[ -n "$need_db_sync" ]]; then
      warn "检测到数据库持久化配置中存在旧的 public_base_url (${need_db_sync})，正在覆盖 .env 中的 ${public_url_changed}！"
      if confirm_yn "是否同步更新数据库 runtime_config.public_base_url 为 ${public_url_changed}（保留其他后台设置）" "Y"; then
        old_db_public_url="$need_db_sync"
        if ! compose_cmd exec -T "$active_svc" python -m app.db.maintenance sync-public-url --url "$public_url_changed" --apply >/dev/null; then
          rollback_config_change "$old_db_public_url"
          err "同步数据库 public_base_url 失败，已回滚 .env 与数据库改动。"
          return 1
        fi
        eff_json=$(compose_cmd exec -T "$active_svc" python -m app.db.maintenance inspect-config) || {
          rollback_config_change "$old_db_public_url"
          err "同步后复查生效配置失败，已回滚 .env 与本次数据库 public_base_url 修改。"
          return 1
        }
      fi
    fi
  fi

  # 逐项汇报本次修改项的真实生效状态与是否被数据库覆盖
  local live_health=""
  if ! live_health=$(curl -fsS --max-time 4 "http://127.0.0.1:${port}/health"); then
    rollback_config_change "$old_db_public_url"
    err "入口 /health 回读失败，已回滚 .env${old_db_public_url:+ 与本次数据库修改}。"
    return 1
  fi

  printf "\n%s--- 逐项生效核验报告 ---%s\n" "$C_BOLD" "$C_RESET"
  python3 - "$eff_json" "$live_health" "${changed_keys[@]}" <<'PYEOF'
import json, sys
eff = json.loads(sys.argv[1])
health = json.loads(sys.argv[2])
keys = sys.argv[3:]
items = eff.get("items") or {}
any_override = False
for k in keys:
    if k in items:
        it = items[k]
        status = "未生效(被数据库覆盖，请在 Web 后台修改)" if it.get("db_override") else "已生效"
        if it.get("db_override"):
            any_override = True
        print(f"  {k}: {status} | 来源={it.get('source')} | 当前生效={it.get('effective')}")
    else:
        print(f"  {k}: 已写入容器环境变量并重启生效")
print(f"  入口健康: status={health.get('status')} | docs_enabled={health.get('docs_enabled')} | version={health.get('release_tag') or health.get('version')}")
if any_override:
    print("  [提示] 存在被数据库持久化设置覆盖的配置项，以上已明确标出。")
PYEOF

  ok "配置已保存并完成运行实例逐项回读校验！"
  op_status="done"
  op_detail="config_updated"
}

# ==================== 选项 4：优雅重启服务（默认恢复含后台完整核心服务） ====================

action_restart() {
  local t0
  t0=$(now_ms)
  printf "\n%s=== 4. 重启服务 ===%s\n" "$C_BOLD" "$C_RESET"
  acquire_op_lock "restart" || return 1
  local op_status="failed"
  trap 'trap - RETURN; release_op_lock "$op_status" ""' RETURN

  local active_svc port mode
  active_svc="$(active_app_service)"
  port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
  mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"

  # 显示当前集群持久化队列与在途任务数
  local cluster_json=""
  cluster_json=$(curl -fsS --max-time 3 "http://127.0.0.1:${port}/cluster-health" 2>/dev/null || true)
  if [[ -n "$cluster_json" ]]; then
    python3 - "$cluster_json" <<'PYEOF'
import json, sys
try:
    d = json.loads(sys.argv[1])
    dq = d.get("db_queue") or {}
    print(f"[信息] 当前持久化队列：待处理 {dq.get('pending_items', 0)}，执行中 {dq.get('claimed_items', 0)} | worker_alive={d.get('worker_alive')} | scheduler_alive={d.get('scheduler_alive')}")
except Exception:
    pass
PYEOF
  else
    info "检测到服务当前未运行，默认选项将拉起完整核心服务（API + worker + scheduler）。"
  fi

  printf "选择重启范围：\n"
  printf "  1) 启动/重启整套核心服务 (%s + worker + scheduler，默认)\n" "$active_svc"
  printf "  2) 仅重启应用 API (%s)\n" "$active_svc"
  printf "  3) 仅重启后台任务 (worker + scheduler)\n"
  printf "  4) 重启全栈（含数据库/缓存基础设施）\n"
  printf "  0) 取消\n"
  local sc=""
  read -rp "请选择 [0-4，默认 1]: " sc
  sc="${sc:-1}"
  [[ "$sc" == "0" ]] && { op_status="cancelled"; return 0; }

  local -a extra_args=()
  [[ "$(active_slot_name)" == "green" ]] && extra_args+=(--profile green)

  case "$sc" in
    1)
      if [[ "$mode" == "postgres" ]]; then
        compose_cmd up -d postgres redis || return 1
      fi
      compose_cmd stop -t 20 scheduler || true
      compose_cmd stop -t 35 worker || true
      compose_cmd "${extra_args[@]}" up -d --force-recreate "$active_svc" worker scheduler || return 1
      ;;
    2)
      compose_cmd "${extra_args[@]}" up -d --force-recreate "$active_svc" || return 1
      ;;
    3)
      compose_cmd stop -t 20 scheduler || true
      compose_cmd stop -t 35 worker || true
      compose_cmd up -d --force-recreate worker scheduler || return 1
      ;;
    4)
      if [[ "$mode" == "postgres" ]]; then
        compose_cmd up -d --force-recreate postgres redis || return 1
      fi
      compose_cmd stop -t 20 scheduler || true
      compose_cmd stop -t 35 worker || true
      compose_cmd "${extra_args[@]}" up -d --force-recreate "$active_svc" worker scheduler || return 1
      ;;
    *)
      warn "无效选项。"
      op_status="cancelled"
      return 0
      ;;
  esac

  if ! wait_http_ready "http://127.0.0.1:${port}/readyz" 60; then
    err "等待 /readyz 超时！请通过菜单 6 查看失败组件日志。"
    return 1
  fi

  # 若涉及完整核心/后台重启，核验 worker 与 scheduler 确实已启动并心跳活跃
  if [[ "$sc" == "1" || "$sc" == "3" || "$sc" == "4" ]]; then
    local w_sec=0 bg_ready=0
    while (( w_sec < 25 )); do
      local ch=""
      ch=$(curl -fsS --max-time 3 "http://127.0.0.1:${port}/cluster-health" 2>/dev/null || true)
      if [[ -n "$ch" ]] && python3 -c "import json,sys; d=json.loads(sys.argv[1]); assert d.get('worker_alive') is True and d.get('scheduler_alive') is True" "$ch" 2>/dev/null; then
        bg_ready=1
        break
      fi
      sleep 1
      ((w_sec++))
    done
    if (( bg_ready == 0 )); then
      err "API 已就绪，但 worker 或 scheduler 未在 25 秒内上报正常心跳！请检查菜单 9 与菜单 6。"
      return 1
    fi
  fi

  ok "服务重启并就绪（API + 后台心跳核验通过，耗时 $(( ($(now_ms) - t0) / 1000 ))s）。"
  op_status="done"
}

# ==================== 选项 5：优雅停止服务（核查真实容器状态与残留在途任务） ====================

action_stop() {
  printf "\n%s=== 5. 停止服务 ===%s\n" "$C_BOLD" "$C_RESET"
  acquire_op_lock "stop" || return 1
  local op_status="failed"
  local op_detail=""
  trap 'trap - RETURN; release_op_lock "$op_status" "$op_detail"' RETURN

  local port mode active_svc
  port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
  mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"
  active_svc="$(active_app_service)"

  info "将按安全依赖顺序优雅停止：scheduler → worker（排空在途任务）→ ${active_svc}${mode:+, 数据库(${mode})}"
  info "保障：保留所有数据卷、本地海报、.env 配置与历史备份，绝不终止其他无关进程。"
  confirm_yn "确认停止 MediaDB 服务" "N" || { op_status="cancelled"; return 0; }

  local -a failed_stops=()
  info "正在暂停调度与后台任务并等待写入完成..."
  compose_cmd stop -t 20 scheduler || failed_stops+=("scheduler")
  compose_cmd stop -t 35 worker || failed_stops+=("worker")
  info "正在停止Web 实例..."
  compose_cmd --profile green stop -t 20 app-blue app-green || failed_stops+=("web")

  local stop_infra=0
  if [[ "$mode" == "postgres" ]]; then
    if confirm_yn "是否同时停止 PostgreSQL 与 Redis 容器" "Y"; then
      stop_infra=1
      compose_cmd stop -t 20 postgres redis || failed_stops+=("postgres/redis")
    fi
  fi

  # 停止后核查实际仍在运行的组件
  local still_running=""
  still_running=$(compose_cmd --profile green ps --status running --services 2>/dev/null || true)
  if (( stop_infra == 0 )) && [[ "$mode" == "postgres" ]]; then
    still_running=$(printf "%s\n" "$still_running" | grep -Ev '^(postgres|redis)$' || true)
  fi

  if [[ ${#failed_stops[@]} -gt 0 || -n "$still_running" ]]; then
    op_status="partial_stop"
    op_detail="remaining:${still_running//$'\n'/,}"
    warn "服务进入【部分停止】状态！"
    [[ ${#failed_stops[@]} -gt 0 ]] && warn "  停止命令报错组件: ${failed_stops[*]}"
    [[ -n "$still_running" ]] && warn "  仍在运行组件: ${still_running//$'\n'/, }"
    # 若数据库仍可访问，列出尚未排空的在途任务
    local inflight_dump=""
    inflight_dump=$(compose_cmd run --rm --no-deps "$active_svc" python -c "import asyncio, json; from sqlalchemy import select; from app.db.models import IngestJobItem; from app.db.session import get_session_factory, close_engine;
async def main():
  try:
    async with get_session_factory()() as s:
      rows = (await s.scalars(select(IngestJobItem).where(IngestJobItem.status=='claimed').limit(20))).all()
      print(json.dumps([{'id':r.id,'target':f'{r.media_type}:{r.tmdb_id}','owner':r.lease_owner,'gen':r.lease_generation} for r in rows], ensure_ascii=False))
  finally:
    await close_engine()
asyncio.run(main())" 2>/dev/null || true)
    [[ -n "$inflight_dump" && "$inflight_dump" != "[]" ]] && warn "  未排空在途任务(claimed): ${inflight_dump}"
    return 1
  fi

  ok "MediaDB 目标组件已全部优雅停止并核实无残留（数据、海报、配置与备份完整保留；随时可通过选项 4 重启）。"
  op_status="done"
}

# ==================== 选项 6：脱敏实时日志（Ctrl+C 仅返回菜单，含代理认证段脱敏） ====================

action_logs() {
  printf "\n%s=== 6. 查看实时日志（按 Ctrl+C 返回主菜单，不影响服务运行） ===%s\n" "$C_BOLD" "$C_RESET"
  local active_svc mode
  active_svc="$(active_app_service)"
  mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"

  info "按周持久化脱敏日志归档目录：$(log_root_dir)"
  printf "选择实时日志范围：\n  1) 全部服务\n  2) 应用 API (%s)\n  3) 后台任务 (worker + scheduler)\n" "$active_svc"
  [[ "$mode" == "postgres" ]] && printf "  4) 数据库与缓存 (postgres + redis)\n"
  printf "  0) 返回主菜单\n"

  local lc=""
  read -rp "请选择 [0-4，默认 1]: " lc
  lc="${lc:-1}"
  [[ "$lc" == "0" ]] && return 0

  local -a svcs=()
  case "$lc" in
    1) svcs=() ;;
    2) svcs=("$active_svc") ;;
    3) svcs=(worker scheduler) ;;
    4) [[ "$mode" == "postgres" ]] && svcs=(postgres redis) || { warn "当前为 SQLite 模式。"; return 0; } ;;
    *) warn "无效选项。"; return 0 ;;
  esac

  info "正在跟踪最近 100 行并持续输出（已启用凭据与代理账密实时脱敏，按 Ctrl+C 返回主菜单）..."
  local interrupted=0
  trap 'interrupted=1' INT
  compose_cmd logs --tail=100 -f "${svcs[@]}" 2>&1 | sed -u -E \
    -e 's/([Aa]uthorization:[[:space:]]*[Bb]earer[[:space:]]+)[^[:space:]"]+/\1***REDACTED***/g' \
    -e 's/([Xx]-[Aa][Pp][Ii]-[Kk]ey:[[:space:]]*)[^[:space:]"]+/\1***REDACTED***/g' \
    -e 's|(://)[^[:space:]:/@"]+:[^[:space:]@"]+@|\1***:***@|g' \
    -e 's/((api_key|token|password|secret_key|access_token|cookie|POSTGRES_PASSWORD)[=:][[:space:]]*["'\'']?)[^[:space:]"&'\'',}]+/\1***REDACTED***/Ig' \
    || true
  trap - INT
  printf "\n"
  (( interrupted == 1 )) && info "已结束日志跟踪并返回主菜单，后台服务继续运行。"
}

# ==================== 选项 7：手动备份数据库 ====================

action_backup() {
  printf "\n%s=== 7. 手动备份数据库 ===%s\n" "$C_BOLD" "$C_RESET"
  acquire_op_lock "backup" || return 1
  local op_status="failed"
  trap 'trap - RETURN; release_op_lock "$op_status" ""' RETURN

  local note=""
  read -rp "请输入备份备注（可选，回车默认「手动备份」）: " note
  note="${note:-手动备份}"

  local include_posters="no"
  if confirm_yn "是否一并打包本地海报目录（可能较耗时，仅备数据库无法恢复丢失图片）" "N"; then
    include_posters="yes"
  fi

  if perform_backup_core "$note" "$include_posters"; then
    op_status="done"
  fi
}

# ==================== 选项 8：回滚到历史备份版本（H2 #8 & H5） ====================

action_rollback() {
  printf "\n%s=== 8. 回滚到历史备份版本 ===%s\n" "$C_BOLD" "$C_RESET"
  acquire_op_lock "rollback" || return 1
  local op_status="failed"
  local op_detail=""
  trap 'trap - RETURN; release_op_lock "$op_status" "$op_detail"' RETURN

  local bdir
  bdir="$(backup_root_dir)"
  if [[ ! -d "$bdir" ]]; then
    warn "尚未找到任何历史备份目录（${bdir}）。"
    op_status="cancelled"
    return 0
  fi

  local -a manifests=()
  while IFS= read -r mf; do
    [[ -n "$mf" ]] && manifests+=("$mf")
  done < <(find "$bdir" -maxdepth 2 -name "manifest.json" -type f 2>/dev/null | sort -r)

  if [[ ${#manifests[@]} -eq 0 ]]; then
    warn "当前无可用历史备份。"
    op_status="cancelled"
    return 0
  fi

  printf "\n可用历史备份（按时间倒序）：\n"
  local idx=1
  for mf in "${manifests[@]}"; do
    python3 - "$idx" "$mf" <<'PYEOF'
import json, pathlib, sys
i = sys.argv[1]
d = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding="utf-8"))
cnt = d.get("counts") or {}
print(
    f"  {i}) {d.get('backup_id')} | {str(d.get('created_at',''))[:19]} | 版本 {d.get('release_tag')} "
    f"| {d.get('db_type')} | 作品 {cnt.get('works','?')} | 游标 {d.get('change_cursor_seq','?')} "
    f"| 海报包:{'有' if d.get('posters_included') else '无'} | 备注: {d.get('note','')}"
)
PYEOF
    ((idx++))
  done

  local sel=""
  read -rp "请选择目标备份编号 [1-$((idx - 1))]（0 取消）: " sel
  [[ -z "$sel" || "$sel" == "0" ]] && { op_status="cancelled"; return 0; }
  if ! [[ "$sel" =~ ^[0-9]+$ ]] || (( sel < 1 || sel >= idx )); then
    warn "无效选择。"
    op_status="cancelled"
    return 0
  fi

  local target_manifest="${manifests[$((sel - 1))]}"
  local target_bkp_dir
  target_bkp_dir="$(dirname "$target_manifest")"

  local bkp_info
  bkp_info=$(python3 - "$target_manifest" <<'PYEOF'
import json, pathlib, sys
d = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
print("|".join([
    str(d.get("backup_id","")),
    str(d.get("release_tag","")),
    str(d.get("git_commit","")),
    str(d.get("image","")),
    str(d.get("db_type","")),
    str(d.get("db_file","")),
    str(d.get("db_sha256","")),
    str(d.get("change_cursor_seq",0)),
    str(d.get("created_at","")),
    "yes" if d.get("posters_included") else "no",
]))
PYEOF
  )
  local bkp_id bkp_tag bkp_commit bkp_image bkp_db_type bkp_db_file bkp_sha bkp_cursor bkp_time bkp_has_posters
  IFS='|' read -r bkp_id bkp_tag bkp_commit bkp_image bkp_db_type bkp_db_file bkp_sha bkp_cursor bkp_time bkp_has_posters <<< "$bkp_info"

  printf "\n选择回滚方式：\n"
  printf "  1) 仅回滚应用版本（复用当前数据库与海报，保留升级后新增及编辑数据）\n"
  printf "  2) 恢复历史数据库及匹配应用（回退至 %s，后续写入将丢失；先检差异与镜像再完整停写备份）\n" "$bkp_time"
  printf "  0) 取消\n"
  local rb_mode=""
  read -rp "请选择 [0-2]: " rb_mode
  [[ -z "$rb_mode" || "$rb_mode" == "0" ]] && { op_status="cancelled"; return 0; }

  local old_slot new_slot old_svc new_svc port cur_mode
  old_slot="$(active_slot_name)"
  [[ "$old_slot" == blue ]] || { err "直连模式需要蓝色主服务，请核对安装状态。"; return 1; }
  new_slot="$(inactive_slot_name)"
  old_svc="app-${old_slot}"
  new_svc="app-${new_slot}"
  port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
  cur_mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"

  if [[ "$rb_mode" == "1" ]]; then
    if ! docker image inspect "$bkp_image" >/dev/null 2>&1; then
      err "本地未找到历史镜像 ${bkp_image}，无法直接回滚应用版本（保留当前实例不变）。"
      return 1
    fi
    info "正在预热目标应用镜像 ${bkp_image} 至槽位 ${new_svc}..."
    if [[ "$new_slot" == "green" ]]; then
      MEDIADB_GREEN_IMAGE="$bkp_image" MEDIADB_GREEN_ROLE="candidate" MEDIADB_GREEN_RELEASE_TAG="$bkp_tag" MEDIADB_GREEN_BUILD_COMMIT="$bkp_commit" \
        compose_cmd --profile green up -d --force-recreate app-green || return 1
    else
      MEDIADB_BLUE_IMAGE="$bkp_image" MEDIADB_BLUE_ROLE="candidate" MEDIADB_BLUE_AUTO_MIGRATE="false" MEDIADB_BLUE_RELEASE_TAG="$bkp_tag" MEDIADB_BLUE_BUILD_COMMIT="$bkp_commit" \
        compose_cmd up -d --force-recreate app-blue || return 1
    fi
    if ! wait_container_readyz "$new_svc" 60 || ! verify_http_entry_identity container "$new_svc" "$bkp_tag" "" "$new_slot"; then
      compose_cmd --profile green stop "$new_svc" >/dev/null 2>&1 || true
      err "目标镜像未通过 /readyz 或版本身份校验，已保留当前可用实例不变。"
      return 1
    fi
    if ! direct_replace_api "$bkp_image" "$bkp_tag" "$bkp_commit" "$port"; then
      compose_cmd --profile green stop app-green || true
      restore_direct_api "$port"
      return 1
    fi
    compose_cmd --profile green stop app-green || warn "候选容器尚未停止"
    env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_IMAGE" "$bkp_image"
    env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_ROLE" "api"
    env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_RELEASE_TAG" "$bkp_tag"
    env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_BUILD_COMMIT" "$bkp_commit"
    env_set_in_file "$ENV_FILE" "MEDIADB_WORKER_IMAGE" "$bkp_image"
    env_set_in_file "$ENV_FILE" "MEDIADB_SCHEDULER_IMAGE" "$bkp_image"
    env_set_in_file "$ENV_FILE" "MEDIADB_RELEASE_TAG" "$bkp_tag"
    env_set_in_file "$ENV_FILE" "MEDIADB_BUILD_COMMIT" "$bkp_commit"
    compose_cmd stop -t 20 scheduler || true
    compose_cmd stop -t 35 worker || true
    compose_cmd up -d --force-recreate worker scheduler || return 1
    ok "已完成【仅回滚应用版本】至 ${bkp_tag}（用户入口已核验），当前数据库与海报完整保留！"
    op_status="done"
    op_detail="rollback_app_only_${bkp_tag}"
    return 0
  fi

  if [[ "$rb_mode" != "2" ]]; then
    warn "无效选项。"
    op_status="cancelled"
    return 0
  fi

  # Mode B：恢复历史数据库 + 匹配应用（R6 先验镜像/自检/差异 -> 完整停写 -> 安全备份 -> 可逆切换 -> 失败自动恢复原库）
  if [[ "$bkp_db_type" != "$cur_mode" ]]; then
    err "备份数据库类型 (${bkp_db_type}) 与当前运行模式 (${cur_mode}) 不匹配，已拒绝恢复并保留当前实例。"
    return 1
  fi
  local full_db_file="${target_bkp_dir}/${bkp_db_file}"
  if [[ ! -f "$full_db_file" ]]; then
    err "备份文件缺失：${full_db_file}，保留当前实例不变。"
    return 1
  fi
  local actual_sha
  actual_sha=$(sha256sum "$full_db_file" | awk '{print $1}')
  if [[ "$actual_sha" != "$bkp_sha" ]]; then
    err "备份文件 SHA-256 校验失败（文件可能已损坏），已拒绝恢复并保留当前可用实例！"
    return 1
  fi

  # 停写前先检查目标镜像可用性
  local use_bkp_image=0
  if docker image inspect "$bkp_image" >/dev/null 2>&1; then
    use_bkp_image=1
  else
    err "本地缺少匹配该备份的应用镜像 ${bkp_image}，为防止结构/版本错配，已中止整库回滚（原库与服务未受影响）。"
    return 1
  fi

  # 停写前执行同恢复点自检 + 与当前在线库的差异对账（明确展示如 100 vs 103 差异 3 部）
  info "[0/4] 正在对历史备份执行自检与回滚差异对账..."
  local container_rel_bkp="/app/backups/${bkp_id}/${bkp_db_file}"
  local diff_json=""
  if [[ "$cur_mode" == "sqlite" ]]; then
    if ! diff_json=$(run_maint_in_container "$old_svc" diff-backup "$container_rel_bkp"); then
      err "目标 SQLite 备份自检或结构兼容性校验失败，已中止回滚并保留当前库！"
      [[ -n "$diff_json" ]] && err "详情：${diff_json}"
      return 1
    fi
  else
    if ! diff_json=$(run_maint_in_container "$old_svc" pg-diff-backup "$container_rel_bkp"); then
      err "目标 PostgreSQL 备份隔离恢复自检或结构兼容性校验失败，已中止回滚并保留当前库！"
      [[ -n "$diff_json" ]] && err "详情：${diff_json}"
      return 1
    fi
  fi

  local cur_cursor="0"
  cur_cursor=$(python3 - "$diff_json" <<'PYEOF'
import json, sys
d = json.loads(sys.argv[1])
if not d.get("ok") or not d.get("backup_valid") or not d.get("schema_compatible"):
    raise SystemExit(2)
dl = d.get("delta") or {}
sys.stderr.write(
    f"  差异报告：当前作品 {dl.get('current_works','?')} 部 vs 备份 {dl.get('backup_works','?')} 部 (差异 {dl.get('works',0):+d}) | "
    f"锁差异 {dl.get('field_locks_delta',0):+d} | 游标 {dl.get('current_change_cursor_seq',0)} -> {dl.get('backup_change_cursor_seq',0)}\n"
)
print(int(dl.get("current_change_cursor_seq") or 0))
PYEOF
  ) || { err "目标备份未通过差异与兼容性校验，已拒绝回滚。"; return 1; }

  warn "即将把数据库回退至 ${bkp_time}（备份 ${bkp_id}，变更游标 ${cur_cursor} -> ${bkp_cursor}），该时间之后的写入将被回滚！"
  local typed_id=""
  read -rp "请输入目标备份编号「${bkp_id}」以确认执行停写与整库回滚: " typed_id
  if [[ "$typed_id" != "$bkp_id" ]]; then
    info "输入不匹配，已取消回滚。"
    op_status="cancelled"
    return 0
  fi

  # 备份当前 .env 以便就绪失败时完整还原
  local pre_rb_env="${STATE_DIR}/env.pre_rollback.$(date +%Y%m%d_%H%M%S)"
  cp "$ENV_FILE" "$pre_rb_env"
  chmod 600 "$pre_rb_env"
  local -a prof_args=()
  [[ "$old_slot" == "green" ]] && prof_args+=(--profile green)

  info "[1/4] 完整停写（切断应用入口 + 排空后台 + 停 Web 实例）并制作当前态安全备份..."
  if ! compose_cmd stop -t 20 "$old_svc" \
     || ! compose_cmd stop -t 20 scheduler \
     || ! compose_cmd stop -t 35 worker \
     || ! compose_cmd --profile green stop -t 20 app-blue app-green; then
    err "停写阶段有组件未能优雅停止！正在恢复原服务并中止回滚，原库未被改动。"
    compose_cmd "${prof_args[@]}" up -d "$old_svc" worker scheduler >/dev/null 2>&1 || true
    return 1
  fi

  if ! perform_backup_core "pre-rollback-safety-before-${bkp_id}" "no"; then
    err "停写后当前态安全备份失败！正在恢复原服务并中止回滚，原库未被改动。"
    compose_cmd "${prof_args[@]}" up -d "$old_svc" worker scheduler >/dev/null 2>&1 || true
    return 1
  fi

  local rb_ts
  rb_ts="$(date +%Y%m%d_%H%M%S)"
  local ddir
  ddir="$(data_root_dir)"
  local sqlite_orig_dir="${ddir}/.pre_rollback_${rb_ts}"
  local pg_old_bak=""

  restore_original_db_and_services() {
    err "回滚切换或就绪校验失败！正在自动恢复原库、原配置与原服务..."
    compose_cmd stop -t 15 scheduler worker >/dev/null 2>&1 || true
    compose_cmd --profile green stop -t 20 app-blue app-green >/dev/null 2>&1 || true
    cp "$pre_rb_env" "$ENV_FILE"
    chmod 600 "$ENV_FILE"
    if [[ "$cur_mode" == "sqlite" && -f "${sqlite_orig_dir}/mediadb.db" ]]; then
      rm -f "${ddir}/mediadb.db-wal" "${ddir}/mediadb.db-shm"
      cp -f "${sqlite_orig_dir}/mediadb.db" "${ddir}/mediadb.db.restore_orig" \
        && mv -f "${ddir}/mediadb.db.restore_orig" "${ddir}/mediadb.db" || true
      [[ -f "${sqlite_orig_dir}/mediadb.db-wal" ]] && cp -f "${sqlite_orig_dir}/mediadb.db-wal" "${ddir}/mediadb.db-wal" || true
      [[ -f "${sqlite_orig_dir}/mediadb.db-shm" ]] && cp -f "${sqlite_orig_dir}/mediadb.db-shm" "${ddir}/mediadb.db-shm" || true
    elif [[ "$cur_mode" == "postgres" && -n "$pg_old_bak" ]]; then
      local pgu pgd
      pgu="$(env_get POSTGRES_USER mediadb)"
      pgd="$(env_get POSTGRES_DB mediadb)"
      compose_cmd exec -T postgres psql -U "$pgu" -d postgres -v ON_ERROR_STOP=1 \
        -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname IN ('${pgd}', '${pg_old_bak}') AND pid <> pg_backend_pid();" \
        -c "DROP DATABASE IF EXISTS \"${pgd}_failed_${rb_ts}\";" \
        -c "ALTER DATABASE \"${pgd}\" RENAME TO \"${pgd}_failed_${rb_ts}\";" \
        -c "ALTER DATABASE \"${pg_old_bak}\" RENAME TO \"${pgd}\";" >/dev/null 2>&1 || true
    fi
    compose_cmd "${prof_args[@]}" up -d --force-recreate "$old_svc" worker scheduler >/dev/null 2>&1 || true
    if wait_http_ready "http://127.0.0.1:${port}/readyz" 45; then
      warn "已成功恢复原库与原服务，原业务数据保持可访问！"
    else
      err "自动恢复原服务后 /readyz 仍异常，请立即检查 ${sqlite_orig_dir} / ${pg_old_bak} 与菜单 6 日志！"
    fi
  }

  info "[2/4] 正在隔离目录准备目标恢复副本并保留原库完整一致副本..."
  if [[ "$cur_mode" == "sqlite" ]]; then
    mkdir -p "$sqlite_orig_dir" || { restore_original_db_and_services; return 1; }
    # 完整保留原库及 WAL/SHM 一致副本
    cp -f "${ddir}/mediadb.db" "${sqlite_orig_dir}/mediadb.db" || { restore_original_db_and_services; return 1; }
    [[ -f "${ddir}/mediadb.db-wal" ]] && cp -f "${ddir}/mediadb.db-wal" "${sqlite_orig_dir}/mediadb.db-wal" || true
    [[ -f "${ddir}/mediadb.db-shm" ]] && cp -f "${ddir}/mediadb.db-shm" "${sqlite_orig_dir}/mediadb.db-shm" || true

    local stage_restore="${ddir}/.restoring_${rb_ts}.db"
    if ! cp -f "$full_db_file" "$stage_restore"; then
      restore_original_db_and_services
      return 1
    fi
    info "[3/4] 原子切换 SQLite 主库文件..."
    rm -f "${ddir}/mediadb.db-wal" "${ddir}/mediadb.db-shm"
    if ! mv -f "$stage_restore" "${ddir}/mediadb.db"; then
      rm -f "$stage_restore"
      restore_original_db_and_services
      return 1
    fi
  else
    local pg_user pg_db tmp_db
    pg_user="$(env_get POSTGRES_USER mediadb)"
    pg_db="$(env_get POSTGRES_DB mediadb)"
    tmp_db="mediadb_restore_${rb_ts}"
    pg_old_bak="${pg_db}_pre_rb_${rb_ts}"
    if ! compose_cmd exec -T postgres psql -U "$pg_user" -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"${tmp_db}\";" >/dev/null; then
      restore_original_db_and_services
      return 1
    fi
    if ! compose_cmd exec -T postgres pg_restore -U "$pg_user" -d "$tmp_db" --no-owner --no-privileges < "$full_db_file" >/dev/null 2>&1; then
      compose_cmd exec -T postgres psql -U "$pg_user" -d postgres -c "DROP DATABASE IF EXISTS \"${tmp_db}\" WITH (FORCE);" >/dev/null 2>&1 || true
      restore_original_db_and_services
      return 1
    fi
    info "[3/4] 受控切换已验证的 PostgreSQL 临时库为主库（原库保留为 ${pg_old_bak}）..."
    if ! compose_cmd exec -T postgres psql -U "$pg_user" -d postgres -v ON_ERROR_STOP=1 \
      -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='${pg_db}' AND pid <> pg_backend_pid();" \
      -c "ALTER DATABASE \"${pg_db}\" RENAME TO \"${pg_old_bak}\";" \
      -c "ALTER DATABASE \"${tmp_db}\" RENAME TO \"${pg_db}\";" >/dev/null; then
      compose_cmd exec -T postgres psql -U "$pg_user" -d postgres -c "DROP DATABASE IF EXISTS \"${tmp_db}\" WITH (FORCE);" >/dev/null 2>&1 || true
      restore_original_db_and_services
      return 1
    fi
  fi

  if [[ "$bkp_has_posters" == "yes" && -f "${target_bkp_dir}/posters.tar.gz" ]]; then
    local pdir
    pdir="$(poster_root_dir)"
    if confirm_yn "该备份包含海报归档，是否同时恢复到海报目录 (${pdir})" "N"; then
      local poster_stage="${STATE_DIR}/poster_restore_${rb_ts}"
      rm -rf "$poster_stage"
      mkdir -p "$poster_stage"
      # 先在隔离目录校验归档无路径穿越且结构合法，再同步到实际海报根（兼容旧 posters/ 包装层与新平铺格式，杜绝双层 posters/posters）
      if python3 - "${target_bkp_dir}/posters.tar.gz" "$poster_stage" <<'PYEOF'
import os, pathlib, sys, tarfile
arc_path, out_dir = sys.argv[1], pathlib.Path(sys.argv[2]).resolve()
with tarfile.open(arc_path, "r:gz") as tf:
    for m in tf.getmembers():
        if m.islnk() or m.issym():
            raise SystemExit(f"海报归档包含不安全链接项: {m.name}")
        target = (out_dir / m.name).resolve()
        if target != out_dir and out_dir not in target.parents:
            raise SystemExit(f"海报归档存在路径穿越风险: {m.name}")
    tf.extractall(out_dir)
PYEOF
      then
        if mkdir -p "$pdir" && [[ -w "$pdir" ]]; then
          if [[ -d "${poster_stage}/posters" ]]; then
            cp -a "${poster_stage}/posters/." "${pdir}/" || warn "恢复海报目录（兼容旧格式）时出现警告，请复核 ${pdir}。"
          else
            cp -a "${poster_stage}/." "${pdir}/" || warn "恢复海报目录时出现警告，请复核 ${pdir}。"
          fi
          ok "已将海报归档安全恢复至独立海报目录：${pdir}"
        else
          warn "海报目标目录不可写：${pdir}，已跳过海报文件恢复（数据库已恢复）。"
        fi
      else
        warn "海报归档安全校验或解包失败，已跳过海报恢复（请人工检查 ${target_bkp_dir}/posters.tar.gz）。"
      fi
      rm -rf "$poster_stage"
    fi
  fi

  # 清理跨进程缓存 epoch 与旧海报统计快照（PG/Redis 模式同时清理 Redis 缓存键）
  rm -f "${ddir}/.cache_epoch" "${ddir}/.poster_storage_stats.json"
  if [[ "$cur_mode" == "postgres" ]]; then
    compose_cmd exec -T redis redis-cli FLUSHDB >/dev/null 2>&1 || true
  fi

  info "[4/4] 正在启动匹配应用并核对版本、数据与变更游标..."
  if (( use_bkp_image == 1 )); then
    if [[ "$old_slot" == "green" ]]; then
      env_set_in_file "$ENV_FILE" "MEDIADB_GREEN_IMAGE" "$bkp_image"
      env_set_in_file "$ENV_FILE" "MEDIADB_GREEN_RELEASE_TAG" "$bkp_tag"
      env_set_in_file "$ENV_FILE" "MEDIADB_GREEN_BUILD_COMMIT" "$bkp_commit"
    else
      env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_IMAGE" "$bkp_image"
      env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_RELEASE_TAG" "$bkp_tag"
      env_set_in_file "$ENV_FILE" "MEDIADB_BLUE_BUILD_COMMIT" "$bkp_commit"
    fi
    env_set_in_file "$ENV_FILE" "MEDIADB_WORKER_IMAGE" "$bkp_image"
    env_set_in_file "$ENV_FILE" "MEDIADB_SCHEDULER_IMAGE" "$bkp_image"
    env_set_in_file "$ENV_FILE" "MEDIADB_RELEASE_TAG" "$bkp_tag"
    env_set_in_file "$ENV_FILE" "MEDIADB_BUILD_COMMIT" "$bkp_commit"
  fi
  if ! compose_cmd "${prof_args[@]}" up -d --force-recreate "$old_svc" worker scheduler \
     || ! wait_http_ready "http://127.0.0.1:${port}/readyz" 60 \
     || ! verify_http_entry_identity host "http://127.0.0.1:${port}" "$bkp_tag" "" "$old_slot"; then
    restore_original_db_and_services
    op_detail="rollback_reverted_to_original_db"
    return 1
  fi

  local post_audit
  post_audit=$(run_maint_in_container "$old_svc" audit-db 2>/dev/null || echo "{}")
  ok "数据库与应用回滚成功并已通过 /readyz 与入口核验！"
  printf "  恢复后对账摘要：%s\n" "$post_audit"
  if (( cur_cursor > bkp_cursor )); then
    printf "\n%s[重要提醒 · MediaFlow 游标对账]%s\n" "$C_YELLOW" "$C_RESET"
    printf "  变更流游标已从 %s 回退至 %s！请通知 MediaFlow 执行一次全量主键与版本对账（POST /api/v1/works/batch-summary），\n" "$cur_cursor" "$bkp_cursor"
    printf "  并将 MediaFlow 增量游标重置为 %s，避免下游继续沿用未来游标导致漏同步。\n" "$bkp_cursor"
  fi
  op_status="done"
  op_detail="rollback_full_${bkp_id}"
}

# ==================== 选项 9：查看详细状态与访问地址（期望 vs 实际版本 + 集群共享心跳） ====================

action_status() {
  printf "\n%s=== 9. MediaDB 详细运行状态与访问地址 ===%s\n" "$C_BOLD" "$C_RESET"
  if [[ "$INSTALL_STATE" == "partial" ]]; then
    warn "检测到上次安装中断（目录：${INSTALL_DIR}，状态：partial）。请运行选项 1 续装完成部署。"
    return 0
  fi
  if [[ "$INSTALLED" -ne 1 ]]; then
    warn "MediaDB 尚未安装。请运行选项 1 完成首次安装。"
    return 0
  fi

  local port bind_host public_url mode active_slot docs_enabled expected_tag expected_commit
  port="$(env_get MEDIADB_PORT "$DEFAULT_HOST_PORT")"
  bind_host="$(env_get MEDIADB_BIND_HOST 0.0.0.0)"
  public_url="$(env_get MEDIADB_PUBLIC_BASE_URL "http://127.0.0.1:${port}")"
  mode="$(env_get MEDIADB_DEPLOY_MODE sqlite)"
  active_slot="$(active_slot_name)"
  docs_enabled="$(env_get MEDIADB_ENABLE_DOCS false)"
  expected_tag="$(env_get MEDIADB_RELEASE_TAG v${SCRIPT_VERSION})"
  expected_commit="$(env_get MEDIADB_BUILD_COMMIT unknown)"

  local live_health_json="" live_tag="不可达" live_commit="" live_slot=""
  live_health_json=$(curl -sS --max-time 3 "http://127.0.0.1:${port}/health" 2>/dev/null || true)
  if [[ -n "$live_health_json" ]]; then
    IFS='|' read -r live_tag live_commit live_slot < <(python3 - "$live_health_json" <<'PYEOF'
import json, sys
try:
    d = json.loads(sys.argv[1])
    print(f"{d.get('release_tag') or ('v'+str(d.get('version','?')))}|{d.get('build_commit','')}|{d.get('slot','')}")
except Exception:
    print("异常响应||")
PYEOF
    )
  fi

  printf "  安装目录     : %s\n" "$INSTALL_DIR"
  printf "  部署模式     : %s | 期望槽位: %s | 入口实际槽位: %s\n" "$mode" "$active_slot" "${live_slot:-不可达}"
  printf "  期望版本(.env): %s (%s)\n" "$expected_tag" "${expected_commit:0:12}"
  printf "  实际服务版本  : %s (%s)\n" "$live_tag" "${live_commit:0:12}"
  if [[ "$live_tag" != "不可达" && "$live_tag" != "$expected_tag" ]]; then
    warn "  [版本漂移警告] 入口实际服务版本 (${live_tag}) 与 .env 期望版本 (${expected_tag}) 不一致！"
  fi
  printf "  监听映射     : %s:%s -> app-blue:8000\n" "$bind_host" "$port"
  printf "  海报存储目录 : %s\n" "$(poster_root_dir)"
  printf "  按周日志目录 : %s\n" "$(log_root_dir)"
  printf "  磁盘余量     : %s\n" "$(df -h "$(poster_root_dir)" 2>/dev/null | awk 'NR==2 {print $4" 可用 / "$2" 总量 (已用 "$5")"}' || df -h "$(data_root_dir)" 2>/dev/null | awk 'NR==2 {print $4" 可用 / "$2" 总量 (已用 "$5")"}')"
  printf "  最近备份     : %s\n" "$(get_latest_backup_time)"
  if [[ -f "$UPGRADE_LOG_FILE" ]]; then
    printf "  最近升级     : %s\n" "$(tail -n1 "$UPGRADE_LOG_FILE")"
  else
    printf "  最近升级     : 暂无\n"
  fi

  local op_notice
  op_notice="$(check_interrupted_operation_notice || true)"
  if [[ -n "$op_notice" ]]; then
    local kind op_n op_p op_t
    IFS='|' read -r kind op_n op_p op_t <<< "$op_notice"
    if [[ "$kind" == "RUNNING" ]]; then
      info "并发提示：另一终端正在执行「${op_n}」(PID=${op_p}，开始于 ${op_t})。"
    else
      warn "中断检测：上次操作「${op_n}」(PID=${op_p}，开始于 ${op_t}) 可能因 SSH 断开未正常结束，请核对下方容器状态或备份点。"
    fi
  fi

  printf "\n%s--- 容器组件状态 ---%s\n" "$C_BOLD" "$C_RESET"
  compose_cmd --profile green ps 2>/dev/null || warn "无法读取容器状态"

  printf "\n%s--- 就绪探针 (/readyz) 与集群后台心跳 (/cluster-health) ---%s\n" "$C_BOLD" "$C_RESET"
  local ready_json="" cluster_json=""
  ready_json=$(curl -sS --max-time 3 "http://127.0.0.1:${port}/readyz" 2>/dev/null || true)
  cluster_json=$(curl -sS --max-time 3 "http://127.0.0.1:${port}/cluster-health" 2>/dev/null || true)
  if [[ -n "$ready_json" ]]; then
    python3 - "$ready_json" "${cluster_json:-{}}" <<'PYEOF'
import json, sys
try:
    d = json.loads(sys.argv[1])
except Exception:
    print("  非 JSON 响应:", sys.argv[1][:200])
    sys.exit(0)
chk = d.get("checks") or {}
db = chk.get("database") or {}
rd = chk.get("redis") or {}
print(f"  本机入口 : {d.get('status')} | 角色={d.get('app_role')} | 槽位={d.get('slot') or '-'}")
print(f"  数据库   : ok={db.get('ok')} (schema_ok={db.get('schema_ok')}, {d.get('db_mode')}, {db.get('latency_ms')}ms, schema={db.get('applied_schema_version') or 'missing'})")
if db.get("error"):
    print(f"  数据库错误: {db.get('error')}")
print(f"  Redis    : {rd.get('status')}")
try:
    ch = json.loads(sys.argv[2])
except Exception:
    ch = {}
if ch:
    dq = ch.get("db_queue") or {}
    svcs = ch.get("services") or {}
    w = svcs.get("worker") or {}
    s = svcs.get("scheduler") or {}
    print(f"  持久队列 : 待处理={dq.get('pending_items', 0)} | 执行中={dq.get('claimed_items', 0)} | 最老等待={dq.get('oldest_pending_wait_seconds', 0)}s")
    print(f"  Worker   : alive={ch.get('worker_alive')} | stalled={ch.get('worker_stalled')} | status={w.get('status', 'unknown')} | 最近成功={w.get('last_success_at') or '暂无'} | 错误={w.get('last_error') or '无'}")
    print(f"  Scheduler: alive={ch.get('scheduler_alive')} | stalled={ch.get('scheduler_stalled')} | status={s.get('status', 'unknown')} | 最近成功={s.get('last_success_at') or '暂无'} | 错误={s.get('last_error') or '无'}")
    if ch.get("worker_stalled") or ch.get("scheduler_stalled") or ch.get("status") != "ok":
        print("  [后台异常告警] 检测到后台角色停滞或异常，请使用菜单 6 查看 worker/scheduler 日志！")
PYEOF
  else
    warn "本机端口 ${port} 无响应（服务可能已停止）。"
  fi

  printf "\n%s--- 访问地址 ---%s\n" "$C_BOLD" "$C_RESET"
  printf "  [本机地址]（已通过本机探针实测）\n"
  printf "    管理控制台 : http://127.0.0.1:%s/\n" "$port"
  printf "    对外 API   : http://127.0.0.1:%s/api/v1\n" "$port"
  printf "    健康/集群  : http://127.0.0.1:%s/health | /readyz | /cluster-health\n" "$port"
  [[ "$docs_enabled" == "true" ]] && printf "    接口文档   : http://127.0.0.1:%s/docs\n" "$port"
  printf "  [配置对外地址]（外网未验证，请确保防火墙/反代已放行）\n"
  printf "    管理控制台 : %s/\n" "${public_url%/}"
  printf "    对外 API   : %s/api/v1\n" "${public_url%/}"
  printf "    健康检查   : %s/health\n" "${public_url%/}"
  [[ "$docs_enabled" == "true" ]] && printf "    接口文档   : %s/docs\n" "${public_url%/}"
}

# ==================== 主菜单循环（H1） ====================

print_main_menu() {
  load_install_context
  local hdr ver st last_bkp
  hdr="$(get_header_summary)"
  IFS='|' read -r ver st last_bkp <<< "$hdr"

  printf "\n%s======================================================================%s\n" "$C_CYAN" "$C_RESET"
  printf "%sMediaDB · Ubuntu 部署与运维%s\n" "$C_BOLD" "$C_RESET"
  printf "当前版本  %-16s  服务状态  %-14s  最近备份  %s\n" "$ver" "$st" "$last_bkp"
  printf "%s======================================================================%s\n\n" "$C_CYAN" "$C_RESET"
  printf "  1. 🚀 首次安装 / 一键部署（拉取代码 + 引导配置 + 启动）\n"
  printf "  2. ⬆️  一键安全升级（预构建 + 自动备库 + 预热后直连重启）\n"
  printf "  3. ⚙️  修改配置参数（交互式修改 .env 并自动生效）\n"
  printf "  4. 🔄 重启服务\n"
  printf "  5. ⏹️  停止服务\n"
  printf "  6. 📋 查看实时日志（按 Ctrl+C 返回菜单）\n"
  printf "  7. 💾 手动备份数据库\n"
  printf "  8. ⏪ 回滚到历史备份版本\n"
  printf "  9. 🔍 查看详细状态与访问地址\n"
  printf "  0. 🚪 退出\n\n"
}

main_loop() {
  while true; do
    print_main_menu
    local choice=""
    printf "请输入选项 [0–9]："
    read -r choice || { printf "\n"; break; }
    choice="${choice//[[:space:]]/}"

    if [[ "$INSTALLED" -ne 1 && "$choice" =~ ^[2-8]$ ]]; then
      warn "MediaDB 尚未安装，当前仅开放选项 1（安装）、9（状态）和 0（退出）。"
      pause_return
      continue
    fi

    case "$choice" in
      1) action_install; pause_return ;;
      2) action_upgrade; pause_return ;;
      3) action_configure; pause_return ;;
      4) action_restart; pause_return ;;
      5) action_stop; pause_return ;;
      6) action_logs ;;
      7) action_backup; pause_return ;;
      8) action_rollback; pause_return ;;
      9) action_status; pause_return ;;
      0)
        info "已退出 MediaDB 运维菜单（后台服务保持运行，配置未做任何修改）。"
        break
        ;;
      *)
        warn "无效选项「${choice}」，请输入 0–9 之间的数字。"
        ;;
    esac
  done
}

# 支持非交互健康检查参数（用于 CI / 自动化校验），默认进入交互菜单
case "${1:-}" in
  --resume) resume_direct ;;
  --install)
    QUICK_INSTALL=1
    load_install_context
    action_install
    ;;
  --version)
    printf "mediadb.sh v%s\n" "$SCRIPT_VERSION"
    ;;
  --status)
    load_install_context
    action_status
    ;;
  *)
    main_loop
    ;;
esac

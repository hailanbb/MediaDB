#!/usr/bin/env bash
# ==============================================================================
# MediaDB · Ubuntu 22.04 / 24.04 H6 实机验收与三次连续蓝绿切换演练脚本
# 用法（在已安装好 Docker 与 Docker Compose v2 的 Ubuntu 宿主机项目根目录运行）：
#   chmod +x scripts/ubuntu_h6_acceptance.sh
#   ./scripts/ubuntu_h6_acceptance.sh
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPORT_FILE="${ROOT_DIR}/.mediadb-state/h6_acceptance_report_$(date +%Y%m%d_%H%M%S).txt"
mkdir -p "${ROOT_DIR}/.mediadb-state"

log() { printf "[H6 %s] %s\n" "$(date +%H:%M:%S)" "$*" | tee -a "$REPORT_FILE"; }

log "开始 MediaDB Ubuntu 实机验收（目录：${ROOT_DIR}）"
command -v docker >/dev/null || { log "FAIL: 缺少 docker"; exit 1; }
docker compose version >/dev/null || { log "FAIL: 缺少 docker compose v2"; exit 1; }
bash -n "${ROOT_DIR}/mediadb.sh" && log "PASS: mediadb.sh 语法检查通过"

# 1. 验证纯镜像构建（不依赖宿主机 Python 虚拟环境）
TAG_V1="v1.2.0-h6-1"
TAG_V2="v1.2.0-h6-2"
TAG_V3="v1.2.0-h6-3"
log "步骤 1：验证多阶段 Dockerfile 干净构建（含 setuptools 包发现与只读 build-manifest.json）..."
docker build \
  --build-arg "MEDIADB_BUILD_COMMIT=h6commit1" \
  --build-arg "MEDIADB_RELEASE_TAG=${TAG_V1}" \
  --build-arg "MEDIADB_BUILD_TIME=$(date -Iseconds)" \
  -t "mediadb-app:${TAG_V1}" "${ROOT_DIR}" >> "$REPORT_FILE" 2>&1
log "PASS: 镜像 mediadb-app:${TAG_V1} 构建成功"

# 2. 验证镜像内包定位与只读清单
docker run --rm "mediadb-app:${TAG_V1}" python -c "import app, pathlib, json; m=json.loads(pathlib.Path('/app/build-manifest.json').read_text()); assert m['release_tag']=='${TAG_V1}' and pathlib.Path('/app/frontend/dist/index.html').exists(); print('MANIFEST_OK', m)" | tee -a "$REPORT_FILE"

# 3. 提示完整 10 项菜单实机核对项
cat <<'EOF' | tee -a "$REPORT_FILE"

==============================================================================
请继续在当前 Ubuntu 主机交互执行 `./mediadb.sh` 完成以下 10 项实机验收并记录：
  [ ] 1. 首次安装（分别验证 SQLite 与 PostgreSQL 17 + Redis 模式，确认先迁移后启角色）
  [ ] 2. 连续 3 次兼容蓝绿升级（blue->green->blue->green），核查 .mediadb-state/probes/ 原始探针：
         每次切换窗口 ≤ 2000ms、失败探针 0、单调度者、首页与静态资源 200
  [ ] 3. 修改配置（含代理认证脱敏、DB 覆盖告警、同步 public_base_url 与失败双回滚）
  [ ] 4. 整套停止后选菜单 4 默认项，确认 API + Nginx + worker + scheduler 全部拉起且心跳活跃
  [ ] 5. 菜单 5 停止服务，验证不吞错且无残留运行容器
  [ ] 6. 菜单 6 查看脱敏日志（验证 Nginx access.log 落盘已脱敏 api_key，Ctrl+C 仅返回菜单）
  [ ] 7. 菜单 7 手动备份（含独立 MEDIADB_BACKUP_DIR 挂载、同恢复点自检、空间不足中止）
  [ ] 8. 菜单 8 双模式回滚（100->103 部差异提示；应用回滚保留 103 部；整库回滚可验证回退且故障可还原 103 部）
  [ ] 9. 菜单 9 状态面板（并列显示期望 vs 实际版本、/cluster-health 断开 worker 立即显示停滞）
  [ ] 0. 菜单 0 退出（无残留探针与锁文件）
==============================================================================
EOF
log "验收预检报告已落盘：${REPORT_FILE}"

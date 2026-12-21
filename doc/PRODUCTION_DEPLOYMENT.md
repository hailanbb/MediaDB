# MediaDB Ubuntu 生产部署、平滑升级与灾备手册

**适用版本**：`v1.2.0` 及以上  
**核心入口**：[`mediadb.sh`](../mediadb.sh)  
**编排文件**：[`Dockerfile`](../Dockerfile)、[`docker-compose.yml`](../docker-compose.yml)、[`docker-compose.prod.yml`](../docker-compose.prod.yml)

---

## 一、架构与角色拆分

MediaDB 直接对外提供 HTTP 服务，主应用、内部预热实例和两个后台角色分别运行（由 `MEDIADB_APP_ROLE` 控制）：

| 容器 / 角色 | `MEDIADB_APP_ROLE` | 职责 |
| --- | --- | --- |
| `app-blue` / `app-green` | `api` / `candidate` | 无状态 HTTP API 与 Vue 控制台；候选实例以 `candidate` 预热（禁用自动迁移、消费与调度） |
| `worker` | `worker` | 持久化任务消费（`IngestJobItem` 租约领取、SIGTERM 优雅排空在途任务） |
| `scheduler` | `scheduler` | 单例巡检与播映刷新（PostgreSQL Advisory Lock / Redis NX 分布式防双跑） |

轻量单机模式使用 `docker-compose.yml`（SQLite WAL）；生产高并发模式叠加 `docker-compose.prod.yml`（PostgreSQL 17 + Redis 7 + 可选 Meilisearch）。

---

## 二、快速安装与日常运维

在 Ubuntu 22.04 / 24.04 上以 root 将单个 `mediadb.sh` 上传到 `/root/docker/MediaDB/`。脚本需要能访问 GitHub、Docker 镜像源、npm 和 PyPI。建议先准备可运行的 Docker 与 Compose v2。缺少基础工具或整套 Docker 时，快捷安装会尝试用 Ubuntu 软件源补齐依赖。已有 Docker 但缺 Compose v2 时需先按现有安装来源补齐插件。

```bash
cd /root/docker/MediaDB
bash mediadb.sh --install
```

快捷安装使用 SQLite WAL。脚本保留在上传目录，源码克隆至 `app/`，服务器配置为 `app/.env`，数据及备份分别放在 `data/` 和 `backups/`。安装位置记录在 `/etc/mediadb/install.conf`。再次使用 `--install` 会识别已完成的安装或续装，不覆盖已有配置。需要其他数据库或自定义目录时，首次执行 `bash mediadb.sh` 后选择菜单 1。

默认监听宿主机 `0.0.0.0:5217`，直接映射到 app-blue 的 8000 端口，由 FastAPI 提供管理台、API 与海报。安装完成后检查 `curl -fsS http://127.0.0.1:5217/readyz` 并在菜单 9 查看后台角色。脚本不会修改服务器防火墙。管理台地址为 `http://服务器IP:5217`，管理员账号为 `admin`，随机密码见服务器配置中的 `MEDIADB_ADMIN_PASSWORD`。请勿上传该文件。

如果服务器存在多个 IP 或使用反向代理，可在首次执行前指定对外地址，例如 `MEDIADB_PUBLIC_BASE_URL=https://media.example.org bash mediadb.sh --install`。已安装时通过菜单 3 修改并核对海报链接。日常运维运行 `bash /root/docker/MediaDB/mediadb.sh`。

### 已完成数据库初始化的中断安装

确认在原项目源码目录执行 `git pull --ff-only origin main`，用新版脚本替换部署目录中的旧入口。执行 `bash mediadb.sh --install` 可重新构建并沿用已有配置。若只需恢复启动且原镜像、数据库和缓存均已就绪，可用 `bash mediadb.sh --resume`，仅启动 API、worker 和 scheduler，不拉取镜像。直连切换需要重新绑定端口，会短暂中断。

### 10 项菜单概览

1. **首次安装 / 一键部署**：预检系统/架构/磁盘/端口/Git/Docker/Compose，引导配置模式、端口、对外地址与高熵随机密钥，构建镜像并验证 `/readyz`。
2. **一键安全升级**：独立构建候选镜像 → 强制先备库校验 → 预热内部绿色槽位（`candidate`）→ 重建主应用并检查访问地址（短暂中断）→ 优雅交接 `worker` / `scheduler` → 入口异常尝试恢复旧镜像且保留新写入。
3. **修改配置参数**：分类展示当前值/来源/默认值，隐藏敏感输入，保留 `.env` 注释与未知项，变更前自动快照，应用后自动检测数据库持久化覆盖（如 `public_base_url`）并从运行实例回读核验，失败自动恢复旧配置。
4. **重启服务**：支持仅重启应用 / 后台任务 / 整套服务；服务已停止时直接启动；重启前检查在途任务。
5. **停止服务**：展示服务范围与在途队列，按依赖顺序优雅停机，保留全部数据卷、海报、配置与备份。
6. **查看实时日志**：支持全部或按组件筛选，自动脱敏凭据字段，捕获 `Ctrl+C` 仅返回主菜单而不影响服务。
7. **手动备份数据库**：SQLite 走一致性在线备份（`maintenance.py backup`），PostgreSQL 走 `pg_dump -Fc`，可选打包海报，生成含 SHA-256、游标、结构版本与镜像标识的 `manifest.json`。
8. **回滚到历史备份版本**：明确区分**仅回滚应用版本**（保留新写入数据）与**恢复历史数据库及匹配应用**（停写 → 先备份当前态 → 隔离验证 → 切换 → 若变更游标倒退则输出 MediaFlow 全量对账提示）。
9. **查看详细状态与访问地址**：输出版本、提交号、组件健康、磁盘余量、数据库连接、队列积压、调度心跳、最近备份/升级记录及本机/对外访问入口。
0. **退出**：仅结束菜单会话，不停止服务、不遗留后台进程。

---

## 三、PostgreSQL 17 迁移与对账清单（G.2）

1. 在停写前先对现有 SQLite 执行备份与对账快照：
   ```bash
   python -m app.db.maintenance backup --note "pre-pg-migration"
   python -m app.db.maintenance audit-db > pre_pg_audit.json
   ```
2. 启动 PostgreSQL 17 并在目标库初始化结构：
   ```bash
   python -m app.db.maintenance migrate-schema --apply
   ```
3. 导入业务数据后在目标 PostgreSQL 上再次执行：
   ```bash
   python -m app.db.maintenance audit-db > post_pg_audit.json
   ```
4. 逐项核对 `counts`（works/seasons/episodes/external_links/people/work_credits/locked_works）、`change_cursor_seq`、`work_keys_version_sha256` 与 `posters.missing_work_posters == 0`，全部一致且抽样核验 `/api/v1/works/*`、`/api/v1/works/batch-summary`、`/api/v1/changes` 后再切流量。

---

## 四、MediaFlow 游标倒退对账指引（H5）

当使用“恢复历史数据库”使 `change_cursor_seq` 回退至早于下游已消费游标时：
1. 在恢复完成后检查 `GET /api/v1/changes?since_seq=<旧游标>` 返回状态；
2. 通知 MediaFlow 执行一次全量主键与 `data_version` 对账（调用 `POST /api/v1/works/batch-summary` 比对版本号），并将 MediaFlow 增量游标重置为恢复后的 `latest_seq`。

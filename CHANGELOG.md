# Changelog

All notable changes to MediaDB are documented in this file.

## [v1.2.3] - 2026-12-21

### Added
- **按周脱敏系统日志与每周诊断快照（`MEDIADB_LOG_DIR`）**：支持独立挂载 `/mnt/nasvideo/MediaDB/logs`，按北京时间 ISO 周自动归档 `YYYY-Www/api.log`、`worker.log`、`scheduler.log`、`warnings-errors-<role>.jsonl` 与 `weekly-diagnostic-summary.json`；落盘前自动脱敏所有 API Key、Token、密码、数据库与代理凭据，默认保留最近 12 周并自动清理过期周目录。
- **海量海报目录独立挂载（`MEDIADB_POSTER_DIR`）**：支持将 PostgreSQL/Redis 运行数据保留在本机磁盘（`MEDIADB_DATA_DIR=./data`），而将海量海报、备份与按周日志分别独立挂载至远程 SMB/NFS NAS（`/mnt/nasvideo/MediaDB/{posters,backups,logs}`），且不在 `mediadb.sh` 菜单内置停写迁移流程。
- **全自动裁决与周期自愈实时进度**：在「平台运行总览 -> 数据处理进度、异步采集队列与定时巡检」卡片中新增季级智能裁决分布（双源一致直通 / MediaFlow PT 印证 / 单权威源 / 分歧暂定待复核）、待周期自愈作品数、已到期待派发数、自愈重抓队列执行中/排队中/累计完成次数与下次最近复核时间。

## [v1.2.2] - 2026-12-21

### Fixed
- **Emby 差量同步防重复排队**：`scan_emby_inventory_delta` 新增在途持久化队列（`pending` / `claimed`）分批去重并持久化 `emby_auto_sync_state` 时间戳，彻底修复上一批任务未跑完或调度容器重启时重复创建数万部重叠同步任务的问题。
- **跨容器风控与队列遥测聚合**：独立 `worker` 与 `scheduler` 心跳实时上报四大核心数据源限流/熔断/最近错误及队列状态，结合持久化 `SourceDailyUsage` 汇总并支持跨进程重置熔断信号，解决拆分部署下总览看板“累计请求 / 失败 / 最近错误”无数据的问题。
- **东八区时间统一展示**：批量导入任务创建时间与自动巡检时间统一按北京时间（`Asia/Shanghai`）格式化展示。

### Added
- 左上角 `MediaDB` 品牌栏及登录卡片增加当前运行版本号徽标（动态同步 `/health` 版本）。
- 「平台运行总览」增加实时数据处理总进度条、待处理去重作品数、正在抓取数及 8 秒自动轮询；「批量导入与同步」增加百分比进度条、5 秒自动轮询、**一键清理跨任务重复排队项**与单任务取消剩余排队按钮。

## [v1.2.1] - 2026-12-21

### Fixed
- 管理台接口（`/api/admin/works`、`/api/admin/works/{id}` 及海报/头像上传接口）统一返回同源相对路径 `/posters/...`，彻底解决 `MEDIADB_PUBLIC_BASE_URL` 配置为内网 IP 或反向代理协议不一致时管理台海报全部裂图的问题；下游 MediaFlow `/api/v1/*` 接口保持完整绝对地址不变。
- `enrich_work_full` 增加多源海报下载回退：当首选源海报（如豆瓣）拉取失败时自动尝试 TMDB 等其他源快照海报，并在 `poster_storage.py` 中记录失败告警日志。

### Added
- 影视资料库底部分页栏支持手动切换单页显示作品数（`12 / 24 / 48 / 60 / 100` 部，自动记忆到本地存储）、首页/末页与智能页码直达按钮，以及手动输入页码跳转（支持回车确认与越界自动修正）。
- 新增管理台相对路径海报与 `v1` 绝对路径海报回归测试，以及资料库分页交互回归校验。

## [v1.2.0] - 2026-12-21

### Added
- 完整多源（TMDB + 豆瓣 + Bangumi + NeoDB + MediaFlow PT 裁决）影视资料中台与三级分类看板。
- 跨进程持久化任务队列、原子租约续租守卫、统一播期日期/时间戳与字段锁保护。
- Docker 多角色拆分部署、Ubuntu 交互式部署运维脚本 `mediadb.sh`（默认 `5217` 端口直连应用、安全升级、在线备份自检与历史回滚）。

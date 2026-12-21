# Changelog

All notable changes to MediaDB are documented in this file.

## [v1.2.5] - 2026-12-21

### Added
- **作品维护面板全量抓取数据编辑与展示闭环**：
  - **演职员与声优编目编辑及锁定（`credits`）**：「基础资料修改」新增导演、编剧/原作、主演/声优及外文原名、饰演/配音角色的增删改与顺序调整，保存后自动启用 `credits` 字段锁防重抓覆写，自动同步本地检索索引，且对跨作品共享影人自动隔离防污染。
  - **独立首播/上映年份（`release_year`）编辑与锁定**：支持无具体月日的作品单独修改并锁定年份，填写首播日期时智能联动且尊重年份锁。
  - **分集东八区精确播出时刻（`HH:mm` / `episode_air_timestamp`）直接编辑**：「分集明细修正」支持直接输入或清空东八区 `HH:mm` 精确播出时刻并独立锁定/解锁。
  - **TMDB 替代剧集分组顺序（`episode_groups`）与全字段快照 JSON 查阅**：「基础资料修改」增加流媒体/DVD/绝对集序分组折叠明细；「多源原始快照对比」扩展为 12+ 维全字段同屏对比，并支持展开查看各源完整 `normalized_data` 与按需加载上游原始响应 `raw_payload`。
- **首页内置「API 文档说明」详细介绍弹窗**：将总览页右上角「API 文档已关闭」升级为「API 文档说明」，点击即可打开完整中文 REST API v1 接入指南（涵盖三种 API Key 鉴权方式、东八区时间与本地海报直连约定、7 大业务接口参数表、一键复制 `curl` 示例、免鉴权运维探针及在线 `/docs` 开关说明）。

## [v1.2.4] - 2026-12-21

### Fixed
- **跨容器风控与实时速率遥测（E02 / E16 / E17）**：以进程级启动实例 ID 替代 PID 比较，彻底修复 Docker 容器 PID-1 冲突导致独立 `worker`/`scheduler` 的豆瓣熔断、失败数与实时速率在管理总览中被静默丢弃的问题；公开 `/cluster-health` 剥离内部 `meta`/`last_error`，敏感诊断迁移至鉴权接口 `/api/admin/cluster-health`；重写 `RateCircuitManager` 状态机（sleep 醒来复检、open 不被迟到成功关闭、`half_open` 单探针并发锁、300 秒 O(1) 滑动窗口统计实测 `RPS/RPM/平均耗时` 及持久化风控审计记录）。
- **Emby 差量同步防重叠、严格范围与失败隔离（E07 / E08 / E11 / E15）**：`sync_from_emby_server` 增加进程锁 + PostgreSQL 事务级咨询锁，将二次去重、原子建批与 `emby_auto_sync_state` 回执写入合并为单一事务（异常回滚不推进回执）；媒体库为空或失效时严格返回 `empty_scope`/`invalid_scope`，杜绝降级全服扫描；按作品终态记录对已确认 TMDB 404 隔离 30 天、其他失败隔离 24 小时；IMDb 映射改用公平时间轮转队列与 7 天负缓存 TTL，429/5xx 上抛不写负缓存，影剧类型冲突记录待复核而不自动互切。
- **外部源风控穿透、局部刷新保护与租约防绕过（E09 / E10 / E14）**：豆瓣 `search_subject()`、NeoDB、Bangumi 及 TMDB IMDb 查询不再将熔断/403/418/429 吞为空结果；局部源刷新不再误清未解决的 `needs_recheck`/`partial`；`process_ingest_target` 移除宽泛 `except TypeError` 回退，杜绝内部异常绕过 `lease_guard`。
- **字段锁、分项设置与裁决统计纠偏（E03 / E05 / E13）**：`end_date`/`release_year` 字段锁与 `work_status` 锁彻底解耦；`PUT /api/admin/settings/runtime` 改为深度合并，局部保存调度/Emby/MediaFlow 配置互不覆盖；`mediaflow_pt_tentative_lower_bound` 归入待复核季并排除演示数据，修复周期自愈状态分布计数。
- **`mediadb.sh` 独立 NAS 海报备份/回滚与升级保护**：在线备份与回滚全面改用 `$(poster_root_dir)` 并支持 tar 完整性、路径穿越/软链安全校验与新旧目录结构兼容；安全升级读取目标源码真实版本并在任何前置步骤失败时自动恢复 compose 备份。

### Added
- **总览看板与调度设置全面升级**：`/docs` 链接按后端 `docs_enabled` 精确门控；剧集规模拆分为「正片季 / 正片集」与「S00 特典 / 非正片」（零历史改写）；新增待周期自愈作品生命周期分解、原因分布、最早逾期/下个计划展示及一键穿透资料库筛选；批次结果升级为中文语义徽标；数据源健康表新增实测平均速率/耗时与豆瓣风控明细；设置页拆出独立「定时追更、自愈复核与后台巡检调度策略」卡片。
- **导入任务明细分页与安全幂等重试（E06）**：新增 `GET /api/admin/imports/jobs/{id}/items` 游标分页接口（支持第 201+ 条与已完结批次查阅）及 `POST /api/admin/imports/jobs/{id}/retry-failed` 预览与 `idempotency_key` 幂等重试，前端「批量导入与同步」新增任务明细抽屉、Emby 最近同步回执与隔离失败摘要。
- **作品详情页顶部维护抽屉与全字段编辑**：将「编辑 / 多源快照」维护面板置顶并移除高危「删除」按钮；补齐全部可写字段、乐观锁 `expected_data_version` 校验、电影/剧集通用作品级外部 ID 绑定/解锁/解绑（`DELETE /api/admin/works/{id}/external-links`），以及单季/分集全字段编辑与安全海报上传。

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

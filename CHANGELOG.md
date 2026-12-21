# Changelog

All notable changes to MediaDB are documented in this file.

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

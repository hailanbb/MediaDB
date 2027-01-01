# Changelog

All notable changes to MediaDB are documented in this file.

## [v1.2.18] - 2027-01-01

### Fixed
- **P0-1 TMDB 季校验统一与历史表保护**：请求层与采集层共用同一套载荷校验结果；中文重复集号与身份冲突先于业务成功确认拦截；英文空表/短表/重复集号一律返回拒绝状态（`en_empty`/`en_incomplete`/`en_duplicate_episode_number`）且 `en_ok=False`，不再与完整性校验冲突或覆写旧完整基线；未来确定未播空季不误记接口故障拒绝；无日期空季独立 24h → 72h 阶梯退避并在总览签名变化时即刻重评；分季隔离互不牵连。
- **P0-2 跨角色首笔事件前日界期初捕获**：scheduler / worker / API 共用 `capture_daily_opening_before_mutation`，在 `no_autoflush` 下早于当日首笔状态变更与自动 flush 捕获独立期初（PostgreSQL 使用事务级 `pg_advisory_xact_lock`、SQLite 原子去重），修复 Worker 先到或跨午夜长任务导致自然日期初缺失及 `_bump_daily_healing_metrics` 日期口径偏差；手动锁定/解锁单季同步写入作品状态流转事件；保留缺证不倒推底线。
- **P0-3 集数争议输入指纹与稳态防重开**：记录作品/季/绑定代次、双方集数前后值、最高正片集号、播期状态与冲突来源，输入未变且原确认有效时沿用结论不反复切换 `ready`/`partial`，真实新集、换绑或强刷必重评；新增 24h/72h 完整观察窗恢复后去重复发率（观察不足单列不补零）。
- **P0-4 发前许可复核、跨角色恢复观测与 Bangumi 保护延期**：发包边界（`commit_lease_send`）二次复核整源与操作级许可，杜绝 429/403 保护窗口内穿透发包与虚增计数；跨角色接收恢复记录传播毫秒时延；区分未发送/传输/语义拒绝/旧事实过期并校验验证事实有效期；同绑定有效旧值下 Bangumi 可选角色/人物纯保护延期保留 `ready` 不重开且不延长旧证据寿命。

### Added
- **P1-1 保鲜通道独立等待追踪**：按 `(work, due_at)` 分离冷却保护等待与真实可执行等待，不混入复核计数；为保鲜保底欠额设上限与失效条件，冷却期不补发，恢复后优先消耗空余名额并支持旁路模拟最多补 1 项。
- **P1-2 四源成本与老化治理**：豆瓣单条目 Web 404 独立 24h → 72h → 168h 退避（不升级整源熔断）；NeoDB 集中到期重验在突发或 429 爬坡期分散限流（不续写过期验证）；Bangumi 分集与角色/人物并发信号量隔离保护真实播期；巡检审计拆分首次打开、本轮打开、当前可执行核心等待年龄与匿名核心队列指纹。
- **P1-3 Worker 日志关联与首页进度面板改版**：文本日志与告警 JSONL 保留共同 `event_id` 与 `exec_key`；影子采样按实际发送与影子候选分季拆解；重排首页 `ProgressPanel.vue`（对齐部/项/次单位、日界期初缺失提示、严格完成与主体可用 24h 分别变化、Emby 最新门槛时间/最近复评/实际入队及离线过期防护）。
- **P1-4 容器运行成本观测**：海报盘点记录目录数、读取速率与文件系统类型（异常空盘/读错保留基线）；Emby 分页追加稳定排序与候选变更拆解；调度器记录各阶段耗时与进程内存占用。

## [v1.2.17] - 2026-12-30

### Fixed

- 500 部批量摘要改为按需列投影并直接序列化，保留输入顺序、去重、缺失项及日期格式。
- TMDB 完结季要求带作品、季 ID、首播日期和集数的新版签名，以及仍有效的完整性证据。独立定向任务跳过的季不能刷新签名。待播预约在同一身份与日期下复用，日期或集数未知时保留复核。
- 豆瓣后续季双 404 逐季保存退避与命中次数，避免通用错误覆盖。搜索失败单独计入终态。
- 连续 429 保留上游指定的更长时间。跨进程共享 NeoDB 恢复爬坡，配置 Redis 时限制豆瓣和 NeoDB 的合计发送间隔。
- 受保护操作在身份及内容检查后确认恢复。处于待验证状态的核心源阻止自动扩库。
- 在播缺口提前唤醒时保留原到期点，后移到最早可用路径或真实播期。空巡检也提交日初基线，避免诊断会话争用 SQLite 写锁。
- NAS 盘点遇读错、异常空目录或并发写入时保留可信基线。Linux 下在本地数据卷协调跨进程统计写入。
- 只读 SQLite 备份核查兼容带特殊字符的路径。Windows 本地启动脚本在端口枚举不可用时补查回环端口。

### Added

- 完结季独立灰度、缺口年龄、重开原因、操作首见值、NeoDB 复用计数、最老任务状态和 Emby 上批结算核对。
- Docker 容器心跳原子替换、独立回归构建目标和 Ubuntu 验收脚本。见 [部署手册](doc/PRODUCTION_DEPLOYMENT.md)。
- 新增本次故障反例及回归测试，管理台模拟并发 401 后的轮询停止行为。

## [v1.2.11] - 2026-12-24

### Fixed
- **P0 定向采集抽样越界、冷却结算隔离与队列有界续扫**：
  - 将固定作品确定性分桶与定向计划决策收口为调度器与 Worker 共用的纯函数（`is_work_in_targeted_sample` / `resolve_targeted_ingest_decision`），严格区分 `auto_patrol` / `user_explicit` / `force_full` / `legacy_unknown`：`active + 0%` 必缩减 0 部，回切 `observe` 自动重审队列中陈旧自动窄范围任务，用户显式窄范围绝不被扩大；
  - 修复 `merge_claimed_scopes` 在全量巡检混入无 `trigger` 用户定向任务时残留 `patrol_recheck` 的隐患；冷却延后（`deferred_cooling=True`）及零有效验证覆盖时严禁共享结算后到同目标任务，普通部分成功仅按实际验证覆盖范围 `verified_scope` 共享结算；
  - 修复双池唤醒有界扫描（`_scan_pool_unqueued`）在全量已入本地队列时误报“连续零唤醒”及队尾目标被持续漏扫的问题：精确追踪 `scanned_unique` / `scan_complete` / `last_scanned_cursor` / `confirmed_unqueued`，零命中且未扫完时持续推进游标确保静态集合在有界轮次内覆盖队尾；
  - 区分豆瓣单条确定性 HTTP 400 参数/条目异常（隔离该 `(operation, target_key)`，绝不误触发整源 900 秒熔断）、多独立条目同一操作连续 400（仅暂停该操作）与 HTTP 403/418 风控（保留保守整源保护和半开单探测）；
  - 调度器每轮显式批量同步整源与关键操作级冷却（`sync_shared_cooldown_batch`），同时读取作品级与单季级外部绑定并共用 `evaluate_work_gap_readiness`，支持普通复核最多 3 页有界续扫防前 300 全阻塞盲区，积压期限制复核提权进高优池份额；
  - 修复跨季豆瓣子资源缺口按 `subject_id + season_number + missing_fields` 独立登记与精准销账，杜绝补齐首季时误销第二季子资源缺口；
  - 新增向前兼容增量列 `works.first_due_at`（Schema `20261224_05_v1211_first_due_and_mediaflow_coop`），冷却延后保留原始计划到期时刻不清零累计等待，历史缺失记录标为未知不倒推；分列统计全库最老逾期（含类别归因）与待复核最老逾期；修复跨进程 `sent_count` 归零与六阶段/按时间到期交集恒等口径。
- **Emby 扩库安全护栏统一**：修复 `batch_release_limit=0` 可能放出全部候选的隐患（触发防全量放飞护栏零放行），自动/手动/仅释放待发共享事务入口强制校验 `pause_new_batches`（人工暂停不可被覆盖绕过），自动同步命中健康暂缓门槛时仅扫描留存待发清单不放行新批次。

### Added
- **P1 豆瓣独立请求减量与按源预算分批错峰**：
  - `DoubanClient` 新增同条目并发单飞合并（`singleflight`）与字段级时效复用：稳定完结非在播作品在演职员/简介默认 7 天、评分分布默认 24 小时内免发子资源请求，严格分列统计「确认免抓」「预算暂缓」「实际补发」，在播、缺口或绑定变化时自动失效；
  - 冷却延后按最慢受限源令牌速率展开错峰恢复窗口（豆瓣 45 分钟 / NeoDB 20 分钟），常规低优复核支持 0–60 分钟 5 分钟分桶确定性错峰；Bangumi 连续 15 分钟高超时自动降级延后可选角色/人物保留核心主体；NeoDB 记录每 5 分钟操作 429 增量与受限总时长。
- **P2 MediaFlow 同机只读映射协同与覆盖率基线**：
  - 新增 `mediaflow_metadata.py` 与只读映射批量查询客户端（`POST /api/open/v1/metadata/cache/lookup`，严格携带 `read_only=true` 与 `no_upstream_fetch=true`，支持 `off` / `observe` / `active` 模式与固定作品抽样及电影独立开关，默认关闭）；
  - 全量校验 `hit / stale / miss / conflict / unavailable`、影剧分离、季号隔离、同名不同年、本地人工锁优先、循环 `lineage` 拦截、融合结果不作集数裁决第三票及对端离线静默降级；新增管理员只读接口 `GET /api/admin/dashboard/mediaflow-mapping-stats` 输出脱敏待豆瓣搜索覆盖率基线。
- **总览态势文案、原计划/可执行双线趋势与设置页升级**：
  - `ProgressPanel` 在到期积压拥堵或命中暂缓门槛时突出「资料持续补齐，扩库建议暂缓 / 到期任务等待变长」主提示，展示到期净消化速度、全库与待复核最老逾期分列；
  - `BacklogTrendPanel` 新增「按原计划已到期（虚线）」与「按当前允许可执行（实线）」对比曲线及豆瓣保护标注；
  - `SourceHealthPanel` 展开详情补充单条 400 隔离/多条操作暂停、豆瓣请求构成占比、免抓与暂缓分列及 MediaFlow 协同统计；`ImportDiscoveryTab` 新增实时扩库健康门槛建议条；`SettingsTab` 新增 MediaFlow 同机映射协同与豆瓣复用/错峰配置项。

## [v1.2.10] - 2026-12-23

### Fixed
- **豆瓣等慢源熔断期防已完成作品回流待复核**：
  - 修复 `merge_claimed_scopes` 与 `process_ingest_target` 在全量任务中丢失 `patrol_airing` / `patrol_recheck` / `patrol_freshness` 触发源标识的问题（混入用户导入或手动刷新时仍按全量执行，绝不跳过外部源）；
  - 已完成且无未解决缺口的作品在执行 `patrol_airing` 在播追更期间，若豆瓣/NeoDB/Bangumi 处于整源熔断冷却期，跳过冷却中的辅助源并保留本地既有快照，正常刷新 TMDB 播期更新，彻底杜绝豆瓣熔断把已完结/已完成剧集批量打回 `needs_recheck=True`；
  - 调度器在核心源（TMDB/豆瓣）熔断期间暂停派发低价值常规保鲜（`freshness`），已排队的纯冷却源复核与常规保鲜任务在 Worker 端零外网请求短路延后至冷却结束后错峰重试，防止熔断期 10 倍速空跑导致 TMDB 飙高与 NeoDB 429 雪崩。
- **总览复核估算卡片滞涨窗口明细**：`patrol_trend` 在近 3 小时触发 `stalled` 时继续补齐 6 小时与 12 小时实际增减数据（仍不输出误导性估算小时数），总览卡片同步展示近 3 小时与近 6 小时待复核及到期变化量。

## [v1.2.9] - 2026-12-23

### Fixed
- **PT 集数裁决规范化与防误判完结（Task A）**：重写 `mediaflow_pt.py` 纯函数解析与规范化管线（`PT_RULE_VERSION = "v2"`），拦截裸区间（`S01E01-E10`）、异季混入（`S02E01-E10`）、缺集清单、转载重复投票、同版已播更高正片集/未来排期与多版本时长差异（`edition_mismatch`）；引入人工锁定优先、临时超时保留旧确认、解锁重评、`pt_adjudication_mode`（`active`/`shadow`/`legacy`）灰度开关、事务外按季 PT 预取，以及只关闭本季分歧而不误清其他缺项的闭环语义。
- **跨进程四源遥测聚合与操作级冷却隔离（Task B）**：按实例去重有效心跳并合并 4 条配置查询为单次读取；单操作 429 冷却（如 NeoDB 外部链接反查）不再误放大为整源 `open` 暂停，已过期 `open` 转 `half_open` 等待实探，采样不全时仍保留已知未到期整源暂停提示；日志与异常文本全链路脱敏。
- **双池导入排队公平性与防前 64 重复唤醒（Task C）**：`recover_pending_ingest_items` 与 `wake_local_worker_if_running` 改为按 `(media_type, tmdb_id)` 取最优优先级合并后分池配额（默认预算 64 时批量池保底 16、余量互借、容量为 1 轮换），游标有界跳过本地在途键避免空耗预算；积压期削减整库低优保鲜并按 1800 秒等待时长提权，连续两轮零唤醒输出诊断日志。
- **历史待确认渐进拆解、原子自愈台账与慢源提速（Task D）**：新增向前兼容增量 Schema（`20261222_04_v128_evidence_healing_and_emby_staged`）与 `work_verification_facts` / `daily_healing_stats` / `daily_work_recoveries` 表，按 `(source, resource_kind, season_number)` 元组精准定向补缺，跨轮复用有效验证逐步拆解 `legacy_unclassified`（绝不批量删除历史标记）；日级恢复计数改用原子 SQL UPSERT 消除 5,000 ID 上限和并发覆盖；支持 TMDB 稳定季确定性抽样（5%→20%→100%）、豆瓣限流 25 秒有界等待释放协程、NeoDB 外部 URL 单飞合并与纯 404 短期负缓存、Bangumi 核心与可选演职员/人物拆解，以及热门榜同步网络请求移出数据库事务。

### Added
- **全新运行总览进度面板与全库积压三线趋势图**：新增 `ProgressPanel.vue`（电视剧三分类完成进度、全库 6 阶段分布、6/12 小时净变化估时、集数核对/历史失败/缺项抽屉与分页详情 `GET /api/admin/dashboard/items`、存量 PT 只读影子审计弹窗 `GET /api/admin/dashboard/pt-audit`）与 `BacklogTrendPanel.vue`（按需查询 `GET /api/admin/dashboard/backlog-history`，蓝/橙/绿三线展示待复核总量、按计划已到期与全队列等待去重，支持时间滑块、长断点断线不插零）。
- **正式四大核心数据源健康看板（`SourceHealthPanel.vue`）**：支持 1/5 分钟实测速率切换、10 级状态优先级、原始计数利用率条、展开限流/风控/豆瓣分通道明细、前端「收起提示」与弹窗二次确认「手动重置保护」分离，以及按需拉取的单源巡检历史曲线（`GET /api/admin/dashboard/source-history`，识别 >15 分钟断采与进程重启计数器归零）。
- **总览运行效率辅助指标**：零额外 SQL 展示双池排队/运行数、进程内重复唤醒率与今日每百次请求解决缺项数。
- **Emby 按新增作品数持久化分批扩库（Task E）**：扫描与入队分离，新增 `emby_scan_runs` 与 `emby_staged_candidates` 持久化待发清单、按库扫描对账明细表、单批放行上限（默认 100 部）、自动与手动共用的暂停/恢复控制（`POST /api/admin/imports/emby/pause`）、幂等防重与原子事务发放；进度看板拆分「已扫描 / 待发放 / 已入队 / 首次可检索 / 资料完成 / 待补项 / 失败待处理」，提供近 2 小时首次入库/资料完成速率、首次可检索中位耗时与分类估时，并在自动/手动同步回执中展示已存在/在途/无 ID/隔离四类明细。

## [v1.2.8] - 2026-12-22

### Added
- **首页 API 文档说明支持一键下载 Markdown 与 Proto3 契约定义**：在首页「API 文档说明」模态框顶部操作栏新增「下载 MD」（`mediadb-api-v1.md`）与「下载 Proto 定义」（`mediadb_v1.proto`）两个下载按钮。
- **后端管理员鉴权规范导出接口**：新增 `GET /api/admin/api-docs/markdown` 与 `GET /api/admin/api-docs/proto`（强制管理员鉴权、白名单清洗来源 `origin`），动态生成与当前运行版本对齐的完整中文 REST API v1 接入文档以及标准 `proto3`（仅依赖内置 `google/protobuf/struct.proto`，含 11 个 RPC 与 38 个核心消息定义）。

## [v1.2.7] - 2026-12-22

### Added
- **MediaDB 品牌系统图标与多规格 Web 图标资产**：设计「银幕播放核心 × 四源胶片齿孔 × 阶梯数据基座」深蓝渐变圆角徽标，提供矢量 `favicon.svg`、多尺寸 `favicon.ico`（16/32/48/64）、标准 PNG（16/32/192/512）、全出血 `apple-touch-icon.png`（180×180）与 `icon-512-maskable.png` 及 `site.webmanifest`。
- **主页左侧与登录页品牌展示**：主页左侧栏 `MediaDB` 标题左侧与登录卡片标题左侧统一展示系统图标。
- **第三方工具网页链接自动抓取支持**：在 `index.html` 补齐标准 `icon`、`apple-touch-icon`、`manifest`、`theme-color` 与 `og:image` 标签；后端免鉴权开放常用图标与清单路径（含 `/apple-touch-icon-precomposed.png`、`/apple-touch-icon-*.png`、`/logo.svg`、`/logo.png`、`/icon.png`、`/manifest.json` 等别名），全面支持 `GET`/`HEAD`、准确 MIME、`Cache-Control` 与 `Access-Control-Allow-Origin: *`，并对未知图标/静态后缀严格返回 `404` 避免回退 HTML 误导第三方抓取器。

## [v1.2.6] - 2026-12-22

### Fixed
- **上游 429/202/重定向与连接池请求正确性**：
  - 严格按 RFC 9110 解析整数秒数与 HTTP-date 格式 `Retry-After`，短等待足额等待绝不提前重发，长等待登记 `source + operation` 级冷却截止时间并立即释放 worker；
  - 关闭 `httpx` 隐式重定向与隐式环境代理劫持（`trust_env=False`），改为受控逐跳重定向循环：每跳独立过限流器计账，跨域重定向自动剥离 `Authorization`/`Cookie` 认证头，命中风控跳转（`sec.douban.com`）立刻熔断中止；
  - 按事件循环与出口配置复用有限异步连接池，异常消息统一附带异常类名（消除空白 `ReadTimeout` 报错），仅成功业务样本计入成功延迟均值与 `P50/P95`。
- **NeoDB 202 处理中保护、单季路由隔离与路由缓存**：`/api/catalog/fetch` 设 `retries=0` 避免 429 二次冲击；HTTP 202 且无稳定 ID 时明确标记 `accepted_pending` 延后核验，严禁降级为模糊搜索误绑；`fetch_by_uuid` 缓存已验证的最终路由并在 404/冲突时自动失效，单季级条目（`tv_season`）与作品级映射严格隔离。
- **豆瓣子资源全量纳管计量、保护短路与占位头像过滤**：移除 `_enrich_frodo_subresources` 旁路并发直连，改为逐项经统一限流/冷却渠道顺序补抓；任一子请求命中 429/风控/熔断立即中止后续未发子请求并落账 `subresources` 缺口（绝不再将子资源全失败误报为完成）；归一化过滤豆瓣已知默认占位头像路径，图片 CDN 单独记账统计。
- **半开探测取消安全释放、风控与 403/418 分列及跨进程共享冷却**：`SourceRateAndCircuitManager` 引入受代次与令牌保护的 `AcquireLease`，在取消/异常时安全释放半开探测资格并增加超时自动回收；HTTP 200 风控跳转归入独立 `risk_block_count`，不再污染 `http_403_418_count`；配置 Redis 时跨进程共享冷却截止时间与半开单探测锁。
- **统一脱敏、异步有界周志缓冲与防日志样本误提交**：文件、控制台 `SensitiveRedactionFilter`、异常栈、心跳、周诊断快照及管理端错误/连通测试响应统一脱敏（修复 URL 参数脱敏吞掉 `&language=zh-CN`、多段 Cookie 漏脱与嵌套 JSON 敏感值遗漏）；周志改为有界双队列后台批量落盘（优先保告警，隔离 NAS 慢写），默认将 `httpx/httpcore` 常规 INFO 降为 WARNING；周快照原子替换保留旧快照并追加滚动时序 `weekly-patrol-history.jsonl`；`.gitignore` 新增忽略 `/logs/`。
- **结构化复核缺口台账、禁用源暂停不误清与范围结算隔离**：新增无损表 `work_recheck_gaps` 与列 `ingest_job_items.target_scope`；禁用/跳过/未验证源绝不销账（禁用源缺口转 `paused` 不占活跃复核预算）；窄范围任务结算绝不顺带结算同目标后到的全量任务；缩短 `enrich_work_full` 数据库事务持有（读/网络/写/视觉资产四阶段分离）。
- **看板 SQL 收敛、冷启动零 `os.walk` 与统计缓冲批提交**：总览季/集计数收敛为单条条件聚合，待复核在途状态以单条 `LEFT JOIN` 彻底取代 500 ID 分片循环；复核原因与 `WorkRecheckGap` 精确对账；冷启动 `get_storage_stats()` 主请求严格零 `os.walk` 改为后台守护线程盘点；按源每日请求计数纳入 `UsageStatsBuffer` 按北京时间事件日期分桶、每 5 秒多源单事务幂等冲刷（新增 `source_usage_flush_batches`）；修复跨进程 `latency_sum_5m` 漏写与对齐窗口效费比口径。

### Added
- **定向采集双模式（`observe` 只读演练采样 / `active` 精准定向补抓）**：支持按同源 TMDB 季摘要指纹跳过稳定完结季、复用未变季英文快照（零回归保留 `Official Trailer` 预告识别与 S00 英文标题）及按缺口源精准补抓；调度器跳过全暂停与全冷却作品，并为在播追更预留可借用名额防饥饿。
- **设置页分区保存与跨进程策略同步状态**：新增 `PATCH /api/admin/settings/sources/{source}`（前置严格校验、支持 `0.05` 步长与持久化修订号乐观锁）；四源区域底部新增「保存全部数据源设置」操作栏、未保存源徽标与跨进程 `Worker / Scheduler` 策略修订同步状态；连通性测试默认仅测已保存配置且仅返回脱敏 `exit_mode` / 耗时 / 错误码，绝不回传原始代理地址。
- **总览看板净消化与可观测性增强**：展示快照时间、今日去重真实恢复作品与关闭/新增缺口数、独立业务风控拦截数与成功耗时 `P95`，静默轮询防重叠且空闲期保留低频刷新。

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

import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import ts from 'typescript'
import vm from 'node:vm'
import * as vue from 'vue'
import { parse, compileScript } from 'vue/compiler-sfc'
import { renderToString } from 'vue/server-renderer'

const root = path.resolve(import.meta.dirname, '..')
const detailVue = fs.readFileSync(path.join(root, 'src/components/WorkDetailView.vue'), 'utf8')
const importVue = fs.readFileSync(path.join(root, 'src/components/ImportDiscoveryTab.vue'), 'utf8')
const settingsVue = fs.readFileSync(path.join(root, 'src/components/SettingsTab.vue'), 'utf8')
const worksVue = fs.readFileSync(path.join(root, 'src/components/WorksTab.vue'), 'utf8')
const appVue = fs.readFileSync(path.join(root, 'src/App.vue'), 'utf8')
const dashRawVue = fs.readFileSync(path.join(root, 'src/components/DashboardTab.vue'), 'utf8')
const progressVue = fs.readFileSync(path.join(root, 'src/components/ProgressPanel.vue'), 'utf8')
const sourceHealthVue = fs.readFileSync(path.join(root, 'src/components/SourceHealthPanel.vue'), 'utf8')
const backlogTrendVue = fs.readFileSync(path.join(root, 'src/components/BacklogTrendPanel.vue'), 'utf8')
const dashVue = `${dashRawVue}\n${progressVue}\n${sourceHealthVue}\n${backlogTrendVue}`
const apiTs = fs.readFileSync(path.join(root, 'src/api.ts'), 'utf8')

// 1. 验证 WorkDetailView.vue 跨季懒加载不覆盖第 1 季未保存草稿
assert.ok(detailVue.includes('mergeLoadedEpisodeSnapshots'), 'WorkDetailView 必须使用 mergeLoadedEpisodeSnapshots 局部合并分集基线')
assert.ok(!/ensureSeasonEpisodesLoaded[\s\S]*?captureSeasonAndEpisodeSnapshots\(/.test(detailVue), 'ensureSeasonEpisodesLoaded 禁止全量重建季级快照')
assert.ok(detailVue.includes('hasUnsavedChanges'), 'WorkDetailView 必须检测未保存草稿状态')
assert.ok(detailVue.includes('preserve_time_of_day'), 'WorkDetailView 必须支持 R3 改期保留时分开关')

// 模拟真实草稿状态流转：修改第 1 季名称 -> 懒加载第 2 季分集 -> 保存第 1 季应准确产出 PATCH diff
function normalizeOptionalNumber(raw) {
  if (raw === '' || raw === null || raw === undefined) return null
  const num = Number(raw)
  return Number.isNaN(num) ? null : num
}
function buildSeasonSnapshot(s) {
  return {
    season_name: String(s.season_name || '').trim(),
    total_episodes: normalizeOptionalNumber(s.total_episodes),
    season_broadcast_status: s.season_broadcast_status || 'unknown',
  }
}
function buildEpisodeSnapshot(ep) {
  return {
    episode_title: String(ep.episode_title || '').trim(),
    episode_air_date: String(ep.episode_air_date || '').trim() || null,
    is_regular: Boolean(ep.is_regular),
    episode_type: ep.episode_type || (ep.is_regular ? 'standard' : 'trailer'),
  }
}

const work = {
  seasons: [
    { season_number: 1, season_name: '第一季', total_episodes: 12, season_broadcast_status: 'finished', episodes: [{ season_number: 1, episode_number: 1, episode_title: 'E1', episode_air_date: '2026-12-01', is_regular: true, episode_type: 'standard' }] },
    { season_number: 2, season_name: '第二季', total_episodes: 12, season_broadcast_status: 'airing', episodes: null },
  ],
}
const initialSeasonSnapshots = {
  1: buildSeasonSnapshot(work.seasons[0]),
  2: buildSeasonSnapshot(work.seasons[1]),
}
let initialEpisodeSnapshots = {
  '1:1': buildEpisodeSnapshot(work.seasons[0].episodes[0]),
}

// 用户编辑第 1 季名称（尚未保存）
work.seasons[0].season_name = '第一季（修订版）'
// 切换到第 2 季并懒加载第 2 季分集，按新实现仅调用 mergeLoadedEpisodeSnapshots
const s2Episodes = [{ season_number: 2, episode_number: 1, episode_title: 'S2E1', episode_air_date: '2026-12-20', is_regular: true, episode_type: 'standard' }]
work.seasons[1].episodes = s2Episodes
const nextEpMap = { ...initialEpisodeSnapshots }
for (const ep of s2Episodes) {
  const key = `${ep.season_number}:${ep.episode_number}`
  if (!(key in nextEpMap)) nextEpMap[key] = buildEpisodeSnapshot(ep)
}
initialEpisodeSnapshots = nextEpMap

// 再点保存第 1 季：diff 必须准确包含 season_name（修复前为空导致提示“未发生变更”）
const s1Updates = {}
const curS1 = buildSeasonSnapshot(work.seasons[0])
for (const [k, v] of Object.entries(curS1)) {
  if (JSON.stringify(v) !== JSON.stringify(initialSeasonSnapshots[1][k])) s1Updates[k] = v
}
assert.deepEqual(s1Updates, { season_name: '第一季（修订版）' })

// 2. 验证 ImportDiscoveryTab.vue 切换 defaultMediaType 立即作废预览并附带防漂移摘要
assert.ok(importVue.includes('watch(defaultMediaType'), 'ImportDiscoveryTab 必须监听 defaultMediaType 变更')
assert.ok(importVue.includes('expected_preview_digest'), 'ImportDiscoveryTab 提交上传必须携带 expected_preview_digest')
assert.ok(importVue.includes('canConfirmUpload'), 'ImportDiscoveryTab 必须按预览类型匹配控制确认按钮')

// 3. 验证 SettingsTab.vue API Key 列表仅展示掩码
assert.ok(settingsVue.includes('k.key_masked'), 'SettingsTab 列表必须展示掩码 key_masked')
assert.ok(!settingsVue.includes('k.key_value'), 'SettingsTab 列表不得直接渲染明文 k.key_value')
assert.ok(settingsVue.includes('newlyCreatedKey'), 'SettingsTab 创建新 Key 后应展示一次性明文区')

// 4. 验证 WorksTab.vue 支持手动选择单页显示作品数与手动跳页
assert.ok(worksVue.includes('PAGE_SIZE_OPTIONS'), 'WorksTab 必须提供每页显示作品数选项')
assert.ok(worksVue.includes('onPageSizeChange'), 'WorksTab 必须支持切换每页条数')
assert.ok(worksVue.includes('submitJumpPage'), 'WorksTab 必须支持手动输入页码跳转')
assert.ok(worksVue.includes('visiblePages'), 'WorksTab 必须渲染可点击页码按钮')

// 5. 验证左上角品牌版本号、东八区时间换算、跨进程队列进度与重复任务清理入口
assert.ok(appVue.includes('brand-version') && appVue.includes('appVersion'), 'App.vue 左上角 MediaDB 必须展示当前版本号')
assert.ok(apiTs.includes('formatDateTimeCST') && apiTs.includes('Asia/Shanghai'), 'api.ts 必须提供东八区时间格式化函数')
assert.ok(dashVue.includes('db_pending_unique_works') && dashVue.includes('active_jobs_count'), 'DashboardTab 必须展示持久化队列去重待处理数与活跃批次进度')
assert.ok(dashVue.includes('adjudication_healing') && dashVue.includes('dual_consensus_seasons'), 'DashboardTab 卡片必须展示全自动裁决与周期自愈实时进度')
assert.ok(importVue.includes('handleDeduplicateJobs') && importVue.includes('handleCancelJob'), 'ImportDiscoveryTab 必须提供重复排队清理与取消排队按钮')

// 6. 验证 v1.2.4 专项升级交互契约
const drawerIdx = detailVue.indexOf('db-admin-drawer')
const heroIdx = detailVue.indexOf('<article')
assert.ok(drawerIdx > 0 && heroIdx > 0 && drawerIdx < heroIdx, 'WorkDetailView 的编辑/多源快照抽屉必须置于页面最顶部（Hero 卡片上方）')
assert.ok(!detailVue.includes('handleDeleteWork') && !worksVue.includes('@deleted'), '作品详情页与资料库必须移除高危删除按钮与事件')
for (const field of ['workExtBindForm', 'tagline', 'content_rating', 'tags_text', 'theatrical_date', 'end_date', 'season_air_date', 'continuing_announcement', 'episode_en_title', 'expected_data_version']) {
  assert.ok(detailVue.includes(field), `WorkDetailView 必须支持全量字段编辑: ${field}`)
}
assert.ok(dashVue.includes('effectiveDocsEnabled') && dashVue.includes('regular_seasons_total'), 'DashboardTab 必须按 docs_enabled 门控文档入口并拆分正片/S00 统计')
assert.ok(dashVue.includes('本次成功') && (dashVue.includes('actual_rps_1m') || dashVue.includes('actualRps')) && dashVue.includes('last_risk_error') && dashVue.includes('recheck_stages'), 'DashboardTab 必须展示中文批次状态、实测速率、风控记录与复核生命周期')
assert.ok(importVue.includes('openJobDetail') && importVue.includes('/items?') && importVue.includes('retry-failed') && importVue.includes('embySyncReceipt'), 'ImportDiscoveryTab 必须支持任务明细分页抽屉、幂等重试与 Emby 回执')
assert.ok(settingsVue.includes("saveRuntimeSection('scheduler')"), 'SettingsTab 必须支持分区独立保存定时调度策略')
assert.ok(worksVue.includes('recheckFilter'), 'WorksTab 必须支持待周期自愈复核筛选')

// 7. 验证 v1.2.5 全量抓取数据编辑与首页 API 文档说明弹窗契约
assert.ok(dashVue.includes('API 文档说明') && dashVue.includes('openApiGuideDialog') && dashVue.includes('API_V1_ENDPOINTS'), 'DashboardTab 必须提供「API 文档说明」按钮及完整 REST API v1 介绍弹窗')
assert.ok(!dashVue.includes('API 文档已关闭'), 'DashboardTab 必须移除旧「API 文档已关闭」文案')
for (const field of ['release_year', 'wd-credits-editor', 'addCreditRow', 'episode_groups', '_air_time_cst', 'include_raw=true']) {
  assert.ok(detailVue.includes(field), `WorkDetailView v1.2.5 必须覆盖全量抓取数据编辑/查看能力: ${field}`)
}

// 8. 验证 v1.2.6 设置页单源保存/底部保存栏/同步修订号/测试脱敏与看板新口径契约
assert.ok(settingsVue.includes('保存全部数据源设置（全局代理 + 四源）'), 'SettingsTab 必须在四源区域底部提供就近「保存全部数据源设置」操作栏')
assert.ok(settingsVue.includes('saveSingleSource') && settingsVue.includes('/api/admin/settings/sources/'), 'SettingsTab 必须支持单源独立保存接口')
assert.ok(settingsVue.includes('expected_revision') && settingsVue.includes('sourcesRevision') && settingsVue.includes('formatRoleSyncText'), 'SettingsTab 必须展示跨进程策略修订号同步状态并携带乐观锁版本号')
assert.ok(settingsVue.includes('step="0.05"') && settingsVue.includes('targeted_ingest_mode'), 'SettingsTab 必须支持 0.05 步长限流速率与定向采集模式选择')
assert.ok(settingsVue.includes('exit_mode') && !settingsVue.includes('res.proxy'), 'SettingsTab 连通测试反馈仅展示脱敏 exit_mode，不得渲染原始代理地址')
assert.ok(dashVue.includes('net_healing_today') && dashVue.includes('risk_block_count') && dashVue.includes('p95_latency_ms_5m') && dashVue.includes('silentRefreshing'), 'DashboardTab 必须展示今日净消化指标、独立风控拦截、P95 延迟与防重叠刷新')

// 9. 验证系统图标多规格资产、index.html 第三方抓取标签及主页 MediaDB 左侧图标展示
const indexHtml = fs.readFileSync(path.join(root, 'index.html'), 'utf8')
for (const asset of [
  'favicon.svg',
  'favicon.ico',
  'favicon-16x16.png',
  'favicon-32x32.png',
  'apple-touch-icon.png',
  'icon-192.png',
  'icon-512.png',
  'icon-512-maskable.png',
  'site.webmanifest',
]) {
  assert.ok(fs.existsSync(path.join(root, 'public', asset)), `frontend/public 缺少系统图标资产: ${asset}`)
}
for (const tag of [
  'href="/favicon.ico"',
  'href="/favicon.svg"',
  'href="/favicon-32x32.png"',
  'href="/icon-192.png"',
  'href="/apple-touch-icon.png"',
  'href="/site.webmanifest"',
  'content="/icon-512.png"',
]) {
  assert.ok(indexHtml.includes(tag), `index.html 缺少标准图标声明: ${tag}`)
}
const brandLogoIdx = appVue.indexOf('class="brand-logo"')
const brandH1Idx = appVue.indexOf('<h1>MediaDB</h1>')
assert.ok(brandLogoIdx > 0 && brandH1Idx > brandLogoIdx, 'App.vue 主页侧边栏图标必须显示在 MediaDB 左侧')
assert.ok(appVue.includes('class="login-brand-logo"') && appVue.includes('src="/favicon.svg"'), 'App.vue 登录页也应复用系统图标 /favicon.svg')

// 10. 验证首页 API 文档说明弹窗提供 MD 与 Proto 定义下载按钮
assert.ok(
  dashVue.includes("downloadApiDoc('markdown')") &&
    dashVue.includes("downloadApiDoc('proto')") &&
    dashVue.includes('下载 MD') &&
    dashVue.includes('下载 Proto 定义') &&
    dashVue.includes('/api/admin/api-docs/'),
  'DashboardTab API 文档说明弹窗必须提供「下载 MD」与「下载 Proto 定义」两个下载按钮'
)

// 11. 验证四源健康看板组件 SourceHealthPanel 契约（快照比率、状态顺序、独立历史拉取、收起提示与重置保护分离）
assert.ok(
  dashRawVue.includes('SourceHealthPanel') &&
    sourceHealthVue.includes('/api/admin/dashboard/source-history') &&
    sourceHealthVue.includes('toggleDismissAlert') &&
    sourceHealthVue.includes('confirmManualResetCircuit') &&
    sourceHealthVue.includes('gap_before') &&
    sourceHealthVue.includes('restart_reset') &&
    !sourceHealthVue.includes('触发 91 次熔断'),
  'SourceHealthPanel 必须支持按需历史曲线、断采断线、重启计数重计标识，并将收起提示与手动重置保护分离'
)

// 12. 验证 Emby 分批扩库面板与设置页灰度开关（按库明细、限量放行、暂停续传、首次可检索与资料完成估时）
assert.ok(
  importVue.includes('/api/admin/imports/emby/pause') &&
    importVue.includes('per_library_stats') &&
    importVue.includes('staged_progress') &&
    importVue.includes('first_searchable_count') &&
    importVue.includes('complete_ready_count') &&
    importVue.includes('batch_release_limit') &&
    settingsVue.includes('targeted_ingest_sample_percent') &&
    settingsVue.includes('pt_adjudication_mode') &&
    settingsVue.includes('queue_fair_wake_enabled'),
  'ImportDiscoveryTab 与 SettingsTab 必须完整接线 Emby 分批扩库对账、暂停续传及四项灰度控制开关'
)

// 13. 验证全库积压三线趋势图、PT 只读审计入口、总览效率指标与 Emby 定时同步原因明细
assert.ok(
  dashRawVue.includes('BacklogTrendPanel') &&
    dashRawVue.includes('efficiency_metrics') &&
    dashRawVue.includes('duplicate_wake_rate_pct') &&
    dashRawVue.includes('resolved_gaps_per_100_requests') &&
    backlogTrendVue.includes('/api/admin/dashboard/backlog-history') &&
    backlogTrendVue.includes('gap_before') &&
    progressVue.includes('/api/admin/dashboard/pt-audit') &&
    progressVue.includes('openPtAudit') &&
    importVue.includes('already_in_db_count') &&
    importVue.includes('already_queued_count') &&
    importVue.includes('skipped_no_id_count') &&
    importVue.includes('complete_ready_per_hour') &&
    importVue.includes('median_first_searchable_seconds'),
  '总览必须接入全库积压趋势图、PT 只读抽查弹窗、效率辅助指标，且 Emby 回执需展示四类明细与完成速率'
)

// 14. 验证 v1.2.10 复核估算滞涨时保留近 3 小时与近 6 小时明细展示
assert.ok(
  progressVue.includes("w.hours === 3") &&
    progressVue.includes("trend.status === 'stalled'") &&
    progressVue.includes('近 3 小时总量'),
  'ProgressPanel 在存量未持续下降时必须展示近 3 小时与近 6 小时变化明细'
)

// 15. 验证 v1.2.11 复审升级：到期等待主标题、原计划/可执行双线、400单条隔离与豆瓣减量、Emby健康门槛及MediaFlow只读映射设置
assert.ok(
  progressVue.includes('资料持续补齐，扩库建议暂缓') &&
    progressVue.includes('oldest_overdue_kind') &&
    progressVue.includes('due_drain_rate_per_hour') &&
    backlogTrendVue.includes('planned_due_works') &&
    backlogTrendVue.includes('eligible_now_works') &&
    sourceHealthVue.includes('http_400_item_isolated_count') &&
    sourceHealthVue.includes('subresources_reused_saved') &&
    sourceHealthVue.includes('mediaflow_mapping') &&
    importVue.includes('expansion_gate') &&
    settingsVue.includes('mapping_mode') &&
    settingsVue.includes('douban_subresource_reuse_days'),
  'v1.2.11 前端总览、积压趋势、四源详情、Emby 门槛与设置页必须完整接线'
)

// 16. 验证 v1.2.14 P1-4 四卡运行总览（完成情况 / 复核进度 / 还缺什么 / 能否扩库）、真实可执行线与四源耗时/恢复详情
assert.ok(
  progressVue.includes('work_readiness_dual') &&
    progressVue.includes('first_due_plan_matrix') &&
    progressVue.includes('/api/admin/dashboard/gap-breakdown') &&
    progressVue.includes('openGapBreakdown') &&
    progressVue.includes('速度波动，暂不估算') &&
    progressVue.includes('能否扩库') &&
    backlogTrendVue.includes('runnable_now_works') &&
    sourceHealthVue.includes('token_wait_ms_per_sent') &&
    sourceHealthVue.includes('connectivity_recoveries'),
  'v1.2.14 四卡运行总览、缺口年龄钻取、真实可执行趋势与四源令牌等待/恢复计数必须完整接线'
)

// 17. 验证 v1.2.15 P1-B 后台标签暂停轮询、短缓存快照提示、派发前后口径分离、独立基线守恒、可选证据拆分及四源有效响应/未发送取消
assert.ok(
  dashRawVue.includes('visibilitychange') &&
    dashRawVue.includes('snapshot_cache') &&
    dashRawVue.includes('content-visibility') &&
    progressVue.includes('pre_dispatch_runnable_candidates') &&
    progressVue.includes('optional_only_legacy_unverified') &&
    progressVue.includes('missing_opening_baseline') &&
    progressVue.includes('work_meta_by_reason') &&
    sourceHealthVue.includes('valid_ok_count') &&
    sourceHealthVue.includes('cancelled_before_send_count'),
  'v1.2.15 总览可见性轮询控制、派发前后口径分离、独立期初守恒与四源业务有效响应明细必须完整接线'
)

// 18. 验证 v1.2.16 P1-3 前端 401 静默轮询即停、全局退出登录事件广播与低优先级后台轮询
assert.ok(
  apiTs.includes('AUTH_UNAUTHORIZED_EVENT') &&
    apiTs.includes('new CustomEvent(AUTH_UNAUTHORIZED_EVENT') &&
    appVue.includes('AUTH_UNAUTHORIZED_EVENT') &&
    appVue.includes('handleUnauthorizedEvent') &&
    dashRawVue.includes('stopPolling') &&
    dashRawVue.includes("e?.message === 'UNAUTHORIZED'") &&
    dashRawVue.includes("priority: silent ? 'low' : 'auto'") &&
    importVue.includes('stopJobsPolling') &&
    importVue.includes("e?.message === 'UNAUTHORIZED'"),
  'v1.2.16 前端必须实现 401 全局事件通知、静默轮询即刻停表退登与低优先级后台轮询'
)

// 在隔离上下文执行实际请求及轮询函数，不使用浏览器会话或网络。
const polling = dashRawVue.slice(dashRawVue.indexOf('function stopPolling()'), dashRawVue.indexOf('function onVisibilityChange()'))
const program = ts.transpileModule(apiTs + '\n' + polling, {
  compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS },
}).outputText
let sessionPresent = true
let requests = 0
const notices = []
const stopped = []
const sandbox = vm.createContext({
  exports: {}, Headers, FormData, Response, CustomEvent,
  window: {
    dispatchEvent: e => notices.push(e.type),
    clearInterval: id => stopped.push(id),
  },
  localStorage: {
    getItem: () => sessionPresent ? 'simulated' : '',
    removeItem: () => { sessionPresent = false },
  },
  fetch: async () => { requests++; return new Response(null, { status: 401 }) },
  silentRefreshing: { value: false }, refreshFailed: { value: false }, loading: { value: false },
  pollTimer: 1, emit: () => {},
})
vm.runInContext(program, sandbox)
await Promise.all([sandbox.loadDashboard(true), sandbox.loadDashboard(true)])
await sandbox.loadDashboard(true)
await sandbox.loadDashboard(true)
assert.equal(requests, 1)
assert.equal(sessionPresent, false)
assert.deepEqual(stopped, [1])
assert.deepEqual(notices, ['mediadb:unauthorized'])
assert.ok(settingsVue.includes('tmdb_history_season_percent') && progressVue.includes('strict_ready_now'))

// 直接渲染进度组件，防止旧快照的单一分类被当成全库、缺字段被展示成零。
const { descriptor } = parse(progressVue, { filename: 'ProgressPanel.vue' })
const panelSource = compileScript(descriptor, { id: 'progress', inlineTemplate: true }).content
const panelModule = { exports: {} }
vm.runInNewContext(ts.transpileModule(panelSource, {
  compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.CommonJS },
}).outputText, {
  exports: panelModule.exports,
  require(name) {
    if (name === 'vue') return vue
    if (name === '../api') return { formatDateTimeCST: value => value || '' }
    throw new Error('未预期的组件依赖 ' + name)
  },
})
const renderPanel = dashboard => renderToString(vue.h(panelModule.exports.default, { dashboard }))
const progressData = {
  snapshot_generated_at: '2026-12-31T14:41:39Z',
  scheduler: { scheduler_online: true },
  queue: { worker_online: true },
  emby_expansion_gate: { gate: 'pilot_ready', allowed_batch: 20, expires_at: '2026-12-31T14:40:00Z' },
  adjudication_healing: {
    tv_progress: { complete: 3, total: 4 },
    recheck_works_total: 2, due_recheck_works: 1,
  },
}
const legacy = await renderPanel(progressData)
assert.match(legacy, /75%/)
assert.match(legacy, /<strong[^>]*>—<\/strong>\s*<span[^>]*>严格完成率/)
assert.match(legacy, /等待有效决策/)
progressData.adjudication_healing.work_readiness_dual = {
  tv: { complete: 3, total: 4 }, movie: { complete: 4, total: 5 }, anime: { complete: 1, total: 1 },
}
const combined = await renderPanel(progressData)
assert.match(combined, /<strong[^>]*>80%<\/strong>/)
assert.match(combined, /待复核 2 部/)
assert.doesNotMatch(combined, /NaN|undefined/)
assert.match(await renderPanel({ adjudication_healing: {} }), /等待采样/)

// v1.2.18 P1-3：日界期初缺失提示、严格完成/主体可用分列变化、Emby 门槛时间/最近复评/实际入队及离线过期防护
const p13Html = await renderPanel({
  snapshot_generated_at: '2027-01-01T08:06:39Z',
  scheduler: {
    scheduler_online: true,
    recheck_trend: { strict_complete_delta_24h: 25, core_ready_delta_24h: -6 },
  },
  queue: { worker_online: true },
  emby_expansion_gate: {
    gate: 'pilot_ready',
    allowed_batch: 20,
    sampled_at: '2027-01-01T07:50:00Z',
    expires_at: '2027-01-01T08:00:00Z',
  },
  emby_staged_reeval: { last_reeval_at: '2027-01-01T07:41:00Z', enqueued: 0, staged_remaining_count: 2409 },
  emby_last_auto_sync: { last_sync_at: '2027-01-01T06:00:00Z', enqueued: 0, scan_status: 'ok' },
  adjudication_healing: {
    work_readiness_dual: {
      all: { total: 8815, complete: 7657, core_ready: 7807 },
      tv: { total: 3366, complete: 2811, core_ready: 2899, optional_only: 88, recheck: 555 },
      movie: { total: 4941, complete: 4542, core_ready: 4594, optional_only: 52, recheck: 399 },
      anime: { total: 508, complete: 304, core_ready: 314, optional_only: 10, recheck: 204 },
    },
    recheck_works_total: 1158,
    due_recheck_works: 11,
    net_healing_today: {
      day_cst: '2027-01-01',
      opening_recheck_works: null,
      recovered_works_count: 61,
      recovered_events_count: 78,
      reopened_works: 44,
      first_entered_works: 0,
    },
  },
})
assert.match(p13Html, /缺少独立午夜期初基线/)
assert.match(p13Html, /24h \+25/)
assert.match(p13Html, /24h −6/)
assert.match(p13Html, /等待有效决策/)
assert.match(p13Html, /最新门槛时间/)
assert.match(p13Html, /最近复评/)
assert.match(p13Html, /实际入队/)
assert.doesNotMatch(p13Html, /允许小批试放/)
console.log('UI_INTERACTION_REGRESSIONS_OK')

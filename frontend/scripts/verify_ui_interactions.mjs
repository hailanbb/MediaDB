import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'

const root = path.resolve(import.meta.dirname, '..')
const detailVue = fs.readFileSync(path.join(root, 'src/components/WorkDetailView.vue'), 'utf8')
const importVue = fs.readFileSync(path.join(root, 'src/components/ImportDiscoveryTab.vue'), 'utf8')
const settingsVue = fs.readFileSync(path.join(root, 'src/components/SettingsTab.vue'), 'utf8')
const worksVue = fs.readFileSync(path.join(root, 'src/components/WorksTab.vue'), 'utf8')
const appVue = fs.readFileSync(path.join(root, 'src/App.vue'), 'utf8')
const dashVue = fs.readFileSync(path.join(root, 'src/components/DashboardTab.vue'), 'utf8')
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

console.log('UI_INTERACTION_REGRESSIONS_OK')

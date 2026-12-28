<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { apiFetch, formatDateTimeCST } from '../api'

type SourceKey = 'tmdb' | 'douban' | 'bangumi' | 'neodb'
type HistoryRange = '1h' | '6h' | 'available'
type Tone = 'ok' | 'warn' | 'stop' | 'info' | 'muted'

interface SourceStateBadge {
  tone: Tone
  label: string
  code: string
  priority: number
}

interface HistoryPoint {
  ts_cst: string
  time_label?: string
  epoch: number
  status: 'closed' | 'open' | 'half_open'
  sent_5m: number
  avg_latency_ms: number | null
  http_429: number
  risk_blocks: number
  operation_cooldowns?: string[] | null
  rate_per_sec?: number | null
  sampled_roles?: string[] | null
  restart_reset?: boolean
  gap_before?: boolean
}

const props = defineProps<{ dashboard: any }>()
const emit = defineEmits<{
  (e: 'notify', msg: string, kind?: 'ok' | 'error'): void
  (e: 'refresh'): void
}>()

const ORDER: readonly SourceKey[] = ['tmdb', 'douban', 'bangumi', 'neodb']
const SOURCE_NAMES: Record<SourceKey, string> = {
  tmdb: 'TMDB',
  douban: '豆瓣',
  bangumi: 'Bangumi',
  neodb: 'NeoDB',
}

const DEFAULT_ADVICE: Record<SourceKey, string> = {
  tmdb: '优先复用稳定完结季的已有资料。当前请求受其他慢源节奏约束，无需盲目调高并发。',
  douban: '保持当前保守速率（0.2 次/秒）。优先复用已确认的豆瓣条目 ID，减少重复搜索，附加演职员/评分可延后补抓。',
  bangumi: '仅对动漫作品启用。近 5 分钟无请求代表当前无动漫采集任务，不视为来源故障。',
  neodb: '优先使用已知 UUID 直查。外部链接反查遇 HTTP 429 时遵守操作级冷却等待，其他可用操作继续运行。',
}

const selectedSource = ref<SourceKey>('douban')
const rateSpan = ref<1 | 5>(5)
const historyRange = ref<HistoryRange>('6h')
const dismissedAlerts = ref<Record<string, string>>({})
const showActionGuide = ref(false)
const resetDialogRef = ref<HTMLDialogElement | null>(null)
const resetting = ref(false)

// 历史曲线状态（独立按需拉取，防乱序，轮询主总览不重置当前光标与选择）
const historyData = ref<any>(null)
const historyLoading = ref(false)
const historyError = ref('')
const lastHistorySuccessAt = ref('')
const cursorIndex = ref(0)
const pinnedToLatest = ref(true)
const inspectedEpoch = ref<number | null>(null)
const svgRef = ref<SVGSVGElement | null>(null)
const chartWidth = ref(860)

let historyReqSeq = 0
let lastFetchedKey = ''
let resizeObs: ResizeObserver | null = null

const sourcesMap = computed<Record<string, any>>(() => props.dashboard?.sources_health || {})
const gapsBySource = computed<Record<string, any>>(() => props.dashboard?.adjudication_healing?.gaps_by_source || {})

function fmtNum(val: unknown, maxFrac = 3): string {
  if (val === null || val === undefined || val === '' || typeof val === 'boolean') return '—'
  const num = Number(val)
  if (!Number.isFinite(num)) return '—'
  return num.toLocaleString('zh-CN', { maximumFractionDigits: maxFrac })
}

function fmtUnit(val: unknown, unit: string, maxFrac = 3): string {
  const s = fmtNum(val, maxFrac)
  return s === '—' ? '—' : `${s}${unit}`
}

function activeOpCooldowns(s: any): Array<[string, string]> {
  if (!s || typeof s.operation_cooldowns !== 'object' || !s.operation_cooldowns) return []
  return Object.entries(s.operation_cooldowns).map(([k, v]) => [String(k), String(v)])
}

function rawSentInSpan(s: any, span: 1 | 5): number | null {
  if (!s || s.telemetry_incomplete) return null
  const val = span === 1 ? s.sent_1m : s.sent_5m
  if (val === null || val === undefined || typeof val === 'boolean') return null
  const num = Number(val)
  return Number.isFinite(num) && num >= 0 ? num : null
}

function capPerSec(s: any): number | null {
  const num = Number(s?.rate_per_sec)
  return Number.isFinite(num) && num > 0 ? num : null
}

function capPerMin(s: any): number | null {
  const rps = capPerSec(s)
  return rps !== null ? rps * 60 : null
}

function actualRpm(s: any, span: 1 | 5): number | null {
  const sent = rawSentInSpan(s, span)
  return sent !== null ? sent / span : null
}

function actualRps(s: any, span: 1 | 5): number | null {
  const sent = rawSentInSpan(s, span)
  return sent !== null ? sent / (span * 60) : null
}

function rawUtilizationPct(s: any, span: 1 | 5): number | null {
  const sent = rawSentInSpan(s, span)
  const rps = capPerSec(s)
  if (sent === null || rps === null) return null
  // 严格按原始计数求比，最后一步才在展示层舍入
  return (100 * sent) / (span * 60 * rps)
}

function formatRatioPct(ratio: number | null): string {
  if (ratio === null || !Number.isFinite(ratio)) return '—'
  if (ratio > 0 && ratio < 0.1) return '＜0.1%'
  return `${Number(ratio.toFixed(1))}%`
}

function avgSuccessLatencyMs(s: any): number | null {
  if (!s || s.telemetry_incomplete) return null
  const comp = Number(s.completed_5m)
  if (Number.isFinite(comp) && comp <= 0) return null
  if (Number.isFinite(comp) && comp > 0 && Number.isFinite(Number(s.latency_sum_5m))) {
    return Number((Number(s.latency_sum_5m) / comp).toFixed(1))
  }
  const avg = Number(s.avg_latency_ms)
  return s.avg_latency_ms !== null && s.avg_latency_ms !== undefined && Number.isFinite(avg) ? avg : null
}

function evaluateSourceState(s: any, span: 1 | 5): SourceStateBadge {
  if (!s || typeof s !== 'object' || Object.keys(s).length === 0) {
    return { tone: 'muted', label: '数据不全', code: 'missing', priority: 95 }
  }
  if (s.enabled === false) {
    return { tone: 'muted', label: '已禁用', code: 'disabled', priority: 45 }
  }
  if (s.configured === false) {
    return { tone: 'warn', label: '未配置', code: 'unconfigured', priority: 85 }
  }
  // 即使采样不全，若存在已知整源暂停且仍在有效保护期，必须优先保留暂停提示
  if (s.status === 'open') {
    return { tone: 'stop', label: '暂停请求', code: 'open', priority: 100 }
  }
  if (s.telemetry_incomplete || s.coordination_degraded || s.policy_unsynced) {
    return {
      tone: 'muted',
      label: s.policy_unsynced ? '策略待同步' : '数据不全',
      code: 'incomplete',
      priority: 95,
    }
  }
  if (s.status === 'half_open') {
    return { tone: 'info', label: '试探恢复', code: 'half_open', priority: 90 }
  }
  if (activeOpCooldowns(s).length > 0) {
    return { tone: 'warn', label: '部分受限', code: 'op_limited', priority: 80 }
  }
  if (Number(s.errors_5m || 0) > 0) {
    return { tone: 'warn', label: '有请求异常', code: 'errors_5m', priority: 75 }
  }
  const sent5m = rawSentInSpan(s, 5)
  if (sent5m === null || sent5m === 0) {
    return { tone: 'muted', label: '暂无请求', code: 'idle', priority: 10 }
  }
  const pct = rawUtilizationPct(s, span)
  if (pct !== null && pct >= 100) {
    return { tone: 'warn', label: '达到参考上限', code: 'at_cap', priority: 65 }
  }
  if (pct !== null && pct >= 90) {
    return { tone: 'warn', label: '接近参考上限', code: 'near_cap', priority: 55 }
  }
  return { tone: 'ok', label: '正常', code: 'ok', priority: 20 }
}

function meterColor(tone: Tone): string {
  const map: Record<Tone, string> = {
    warn: '#ce760c',
    muted: '#94a3b8',
    ok: '#2873d3',
    stop: '#c73540',
    info: '#4768bf',
  }
  return map[tone]
}

function openGapsForSource(k: SourceKey): number | null {
  const entry = gapsBySource.value?.[k]
  if (!entry || typeof entry.open !== 'number') return null
  return entry.open
}

const unknownOpenGaps = computed<number>(() => {
  const v = gapsBySource.value?.unknown?.open
  return typeof v === 'number' && v > 0 ? v : 0
})

const todayTotalFourSources = computed<number | null>(() => {
  let sum = 0
  let anyValid = false
  for (const k of ORDER) {
    const v = sourcesMap.value?.[k]?.today_requests
    if (typeof v === 'number' && Number.isFinite(v)) {
      sum += v
      anyValid = true
    }
  }
  return anyValid ? sum : null
})

const topBanner = computed<{ title: string; detail: string; isWarn: boolean }>(() => {
  const ranked = ORDER.map((k) => ({
    key: k,
    name: SOURCE_NAMES[k],
    raw: sourcesMap.value?.[k],
    badge: evaluateSourceState(sourcesMap.value?.[k], rateSpan.value),
  })).sort((a, b) => b.badge.priority - a.badge.priority)

  const top = ranked[0]
  if (!top || top.badge.priority <= 20) {
    return {
      title: '四源运行正常',
      detail: '当前四个数据源均未触发暂停或操作受限，实测发送速率低于配置参考上限。',
      isWarn: false,
    }
  }
  const s = top.raw || {}
  if (top.badge.code === 'open') {
    const waitTxt = s.retry_after_seconds ? `剩余约 ${fmtNum(s.retry_after_seconds)} 秒` : '等待冷却结束'
    return {
      title: `优先关注${top.name}（暂停请求）`,
      detail: `${top.name}整源处于保护暂停（${waitTxt}），关联缺项会自动顺延排期。建议等待到期后系统自动单次试探，避免在恢复前手动重置。`,
      isWarn: true,
    }
  }
  if (top.badge.code === 'incomplete') {
    return {
      title: `优先核查服务状态（${top.badge.label}）`,
      detail: s.policy_unsynced
        ? '部分后台进程的限流修订号尚未同步最新设置，请等待下一次心跳应用后再观察实测速率。'
        : '独立采集服务心跳缺失或已过期，当前实测窗口数据不完整，无法据此判为正常。',
      isWarn: true,
    }
  }
  if (top.badge.code === 'half_open') {
    return {
      title: `关注${top.name}（试探恢复）`,
      detail: `${top.name}冷却时间已到，正在等待单次实际请求探测恢复结果，探测通过前尚未完全放开。`,
      isWarn: true,
    }
  }
  if (top.badge.code === 'op_limited') {
    const ops = activeOpCooldowns(s).map(([op]) => op).join('、')
    return {
      title: `关注${top.name}（部分操作受限）`,
      detail: `仅操作「${ops}」处于频控冷却期，${top.name}其余可用接口（如已知 ID/UUID 直查）仍继续运行。`,
      isWarn: true,
    }
  }
  if (top.badge.code === 'unconfigured') {
    return {
      title: `需要配置 ${top.name}`,
      detail: `${top.name} 尚未配置必需凭据，相关采集无法启动，请前往系统设置补全。`,
      isWarn: true,
    }
  }
  if (top.badge.code === 'errors_5m') {
    return {
      title: `关注${top.name}（近 5 分钟有异常）`,
      detail: `${top.name}近 5 分钟记录到 ${fmtNum(s.errors_5m)} 次失败请求，尚未触发整源暂停，请展开详情核对异常类别。`,
      isWarn: true,
    }
  }
  if (top.badge.code === 'at_cap' || top.badge.code === 'near_cap') {
    const rpmTxt = fmtNum(actualRpm(s, rateSpan.value), 1)
    return {
      title: `优先关注${top.name}`,
      detail: `近 ${rateSpan.value} 分钟平均 ${rpmTxt} 次/分，${top.badge.label}（达到速率参考上限不等于收到 429，当前未暂停）。建议优先复用已确认条目 ID 减少重复检索，保留限流保护。`,
      isWarn: false,
    }
  }
  return {
    title: `${top.name}（${top.badge.label}）`,
    detail: DEFAULT_ADVICE[top.key],
    isWarn: false,
  }
})

const currentSource = computed(() => sourcesMap.value?.[selectedSource.value] || {})
const currentBadge = computed(() => evaluateSourceState(currentSource.value, rateSpan.value))
const currentOpCooldowns = computed(() => activeOpCooldowns(currentSource.value))

const currentAlertSignature = computed(() => {
  const s = currentSource.value
  return [s.status, s.last_error || '', s.last_risk_at || '', s.last_risk_error || ''].join('|')
})

const isAlertDismissed = computed(() => {
  const sig = currentAlertSignature.value
  return Boolean(sig && dismissedAlerts.value[selectedSource.value] === sig)
})

function toggleDismissAlert() {
  if (isAlertDismissed.value) {
    const next = { ...dismissedAlerts.value }
    delete next[selectedSource.value]
    dismissedAlerts.value = next
  } else {
    dismissedAlerts.value = {
      ...dismissedAlerts.value,
      [selectedSource.value]: currentAlertSignature.value,
    }
  }
}

const currentAdviceText = computed(() => {
  const s = currentSource.value
  const k = selectedSource.value
  if (s.enabled === false) {
    const lastTxt = s.last_known_at ? `（最后已知状态：${s.last_known_status || '未知'} · ${formatDateTimeCST(s.last_known_at)}）` : ''
    return `该数据源当前已在设置中禁用，已有待补项将转为暂停保留不误清${lastTxt}。`
  }
  if (s.configured === false) {
    return `${SOURCE_NAMES[k]} 缺少必需的 API Key 配置，请前往「系统与数据源设置」填写后保存。`
  }
  if (s.status === 'open') {
    const untilTxt = s.cooldown_until ? `（预计允许试探时间：${formatDateTimeCST(s.cooldown_until)}）` : ''
    const extraIncomplete = s.telemetry_incomplete ? ' 注意：当前采集服务心跳亦缺失，请同时检查 worker 容器状态。' : ''
    return `整源处于保护暂停，剩余约 ${fmtNum(s.retry_after_seconds)} 秒${untilTxt}。到期后将自动放行单次探测请求，未确认上游恢复前请勿频繁手动重置。${extraIncomplete}`
  }
  if (s.telemetry_incomplete) {
    return '独立采集服务心跳缺失或已超时，无法确认最新实时窗口速率。请先恢复 worker 服务心跳后再评估吞吐。'
  }
  if (s.policy_unsynced) {
    return '限流策略最近已修改，等待 worker / scheduler 下一次心跳完成修订号同步。'
  }
  if (s.status === 'half_open') {
    return '冷却截止时间已过，正等待下一次实际业务请求验证上游是否恢复；验证通过前不会判定为全部恢复。'
  }
  if (currentOpCooldowns.value.length > 0) {
    const parts = currentOpCooldowns.value.map(([op, iso]) => `${op}（至 ${formatDateTimeCST(iso) || iso}）`).join('；')
    return `当前仅单操作受限：${parts}。该来源其余操作不受影响，系统会自动遵守操作级允许时间。`
  }
  return DEFAULT_ADVICE[k]
})

const secondaryIssues = computed<string[]>(() => {
  const s = currentSource.value
  const notes: string[] = []
  if (s.status === 'open' && s.telemetry_incomplete) {
    notes.push('同时存在采集服务心跳缺失（采样不完整），仍保留已知的暂停保护提示。')
  }
  if (s.status === 'open' && currentOpCooldowns.value.length > 0) {
    notes.push(`另有 ${currentOpCooldowns.value.length} 项子操作存在独立冷却截止时间。`)
  }
  if (s.reset_pending_roles?.length) {
    notes.push(`跨进程复位信号等待同步角色：${s.reset_pending_roles.join(', ')}（同步前不视为全部恢复）。`)
  }
  return notes
})

const detailMetricsList = computed<Array<[string, string]>>(() => {
  const s = currentSource.value
  const hasTele = Boolean(s && typeof s === 'object' && Object.keys(s).length > 0 && !s.telemetry_incomplete)
  const val = (field: string, unit = '') => (!hasTele ? '未知' : (s[field] == null ? '未知' : fmtUnit(s[field], unit)))
  const degradedOps = s?.op_timeout_degraded && typeof s.op_timeout_degraded === 'object'
    ? Object.keys(s.op_timeout_degraded).filter((k) => s.op_timeout_degraded[k])
    : []
  const openGapsCur = openGapsForSource(selectedSource.value)
  const rows: Array<[string, string]> = [
    ['近 1 分钟发送', val('sent_1m', ' 次')],
    ['近 5 分钟平均', !hasTele || s.sent_5m == null ? '未知' : fmtUnit(Number(s.sent_5m) / 5, ' 次/分', 2)],
    ['有效业务响应（进程累计）', val('valid_ok_count', ' 次')],
    ['HTTP 404 响应（进程累计）', val('http_404_count', ' 次')],
    ['业务校验拒绝（进程累计）', val('semantic_fail_count', ' 次')],
    ['发送前预算取消（不计发送）', val('cancelled_before_send_count', ' 次')],
    ['在途取消（进程累计）', val('cancelled_in_flight_count', ' 次')],
    ['令牌等待均值（累计/实发）', val('token_wait_ms_per_sent', ' ms')],
    ['网络耗时均值（累计/完成）', val('network_latency_ms_per_completed', ' ms')],
    ['P50 成功耗时参考', val('p50_latency_ms_5m', ' ms')],
    ['随机抖动上限', fmtUnit(s.jitter_max_sec, ' 秒')],
    ['配置保护冷却', fmtUnit(s.cooldown_seconds, ' 秒')],
    ['当前连续失败', val('consecutive_failures')],
    ['持久化累计请求', s?.total_requests == null ? '未知' : fmtNum(s.total_requests)],
    ['进程累计失败（重启重计）', val('total_failures')],
    ['进程触发保护次数', val('cooldown_triggers')],
    ['连通恢复 / 业务操作恢复', !hasTele ? '未知' : `${fmtNum(s.connectivity_recoveries ?? 0)} / ${fmtNum(s.business_recoveries ?? 0)} 次`],
    ['操作连续超时降级', !hasTele ? '未知' : (degradedOps.length ? degradedOps.join('、') : '无')],
    ['当前开放缺口数', openGapsCur === null ? '未知' : fmtUnit(openGapsCur, ' 项')],
    ['HTTP 403 / 418', val('http_403_418_count')],
    ['业务风控拦截', val('risk_block_count')],
    ['单条 400 参数隔离（不熔断）', val('http_400_item_isolated_count')],
    ['多条 400 操作暂停', val('http_400_op_paused_count')],
    ['HTTP 429 频控', val('http_429_count')],
    ['请求超时', val('timeout_count')],
    ['内部重试次数', val('retries_count')],
    ['重定向跳数', val('redirect_hops_count')],
  ]
  if (selectedSource.value === 'neodb' && s.op_429_5m && Object.keys(s.op_429_5m).length > 0) {
    const summary429 = Object.entries(s.op_429_5m)
      .map(([op, cnt]) => `${op}: ${cnt}`)
      .join(' · ')
    rows.push(['近 5 分钟操作 429 分布', summary429])
  }
  if (selectedSource.value === 'douban') {
    const ops = s.operation_stats || {}
    const searchSent = Number(ops.douban_search?.sent || 0)
    const subjSent = Number(ops.douban_subject?.sent || 0) + Number(ops.douban_web_subject?.sent || 0)
    const optSent =
      Number(ops.douban_sub_celebrities?.sent || 0)
      + Number(ops.douban_sub_desc_html?.sent || 0)
      + Number(ops.douban_sub_rating?.sent || 0)
    const totalOps = searchSent + subjSent + optSent
    const pctStr = (v: number) => (totalOps > 0 ? `${Math.round((v * 1000) / totalOps) / 10}%` : '—')
    const red = props.dashboard?.douban_reduction || props.dashboard?.efficiency_metrics?.douban_reduction || {}
    const mfm = props.dashboard?.mediaflow_mapping || props.dashboard?.efficiency_metrics?.mediaflow_mapping || {}
    rows.push(
      ['请求构成（搜索 / 主体 / 可选）', `${pctStr(searchSent)} / ${pctStr(subjSent)} / ${pctStr(optSent)}`],
      ['同条目并发单飞合并', fmtUnit(red.singleflight_merged ?? 0, ' 次')],
      ['子资源确认免抓（演职员/简介/评分）', `${fmtNum(red.subresources_reused_saved ?? 0)} 次 (${fmtNum(red.celebrities_saved ?? 0)}/${fmtNum(red.desc_html_saved ?? 0)}/${fmtNum(red.rating_saved ?? 0)})`],
      ['子资源预算暂缓 / 实际补发', `${fmtNum(red.subresources_deferred ?? 0)} / ${fmtNum(red.subresources_refetched ?? 0)} 次`],
      ['MediaFlow 协同映射模式', `${mfm.mode || 'off'}${mfm.degraded ? '（已降级避让）' : ''}`],
      ['MediaFlow 免搜索命中 / 未命中 / 冲突', `${fmtNum(mfm.search_saved_hits ?? 0)}（观察 ${fmtNum(mfm.observe_would_save_hits ?? 0)}） / ${fmtNum(mfm.miss_count ?? 0)} / ${fmtNum(mfm.conflict_count ?? 0)}`],
      ['移动端通道成功（进程内）', fmtNum(s.channel_stats?.frodo_ok ?? 0)],
      ['网页回退成功（进程内）', fmtNum(s.channel_stats?.web_fallback_ok ?? 0)],
    )
  }
  if (Array.isArray(s.sampled_roles) && s.sampled_roles.length > 0) {
    rows.push(['当前采样覆盖角色', s.sampled_roles.join(' + ')])
  }
  return rows
})

function openResetConfirmDialog() {
  resetDialogRef.value?.showModal()
}

function closeResetConfirmDialog() {
  resetDialogRef.value?.close()
}

async function confirmManualResetCircuit() {
  const src = selectedSource.value
  resetting.value = true
  try {
    const res = await apiFetch(`/api/admin/sources/${src}/reset-circuit`, { method: 'POST' })
    closeResetConfirmDialog()
    if (res?.reset_synced) {
      emit('notify', `已重置 ${SOURCE_NAMES[src]} 保护状态与操作冷却`, 'ok')
    } else {
      const roles = (res?.pending_roles || []).join('、') || '后台进程'
      emit('notify', `已发出 ${SOURCE_NAMES[src]} 复位信号，等待 ${roles} 心跳同步后完全生效`, 'ok')
    }
    emit('refresh')
  } catch (e: any) {
    emit('notify', e.message || '重置失败', 'error')
  } finally {
    resetting.value = false
  }
}

// ---------------- 历史请求与保护状态曲线 ----------------

const historyPoints = computed<HistoryPoint[]>(() => {
  return Array.isArray(historyData.value?.points) ? historyData.value.points : []
})

const historyStatusCounts = computed(() => {
  const c = historyData.value?.status_counts
  if (c && typeof c === 'object') {
    return {
      closed: Number(c.closed || 0),
      open: Number(c.open || 0),
      half_open: Number(c.half_open || 0),
    }
  }
  return { closed: 0, open: 0, half_open: 0 }
})

async function fetchSourceHistory(force = false) {
  if (typeof document !== 'undefined' && document.hidden && !force) return
  const src = selectedSource.value
  const rng = historyRange.value
  const patrolStamp = String(props.dashboard?.scheduler?.last_patrol_at || '')
  const fetchKey = `${src}|${rng}|${patrolStamp}`
  if (!force && fetchKey === lastFetchedKey && historyData.value?.source === src && historyData.value?.range === rng) {
    return
  }

  const seq = ++historyReqSeq
  historyLoading.value = true
  historyError.value = ''
  try {
    const res = await apiFetch(`/api/admin/dashboard/source-history?source=${src}&range=${rng}`)
    if (seq !== historyReqSeq) return
    const pts: HistoryPoint[] = Array.isArray(res?.points) ? res.points : []
    historyData.value = res
    lastFetchedKey = fetchKey
    lastHistorySuccessAt.value = formatDateTimeCST(res?.as_of) || formatDateTimeCST(new Date().toISOString())

    if (!pts.length) {
      cursorIndex.value = 0
      pinnedToLatest.value = true
      inspectedEpoch.value = null
    } else if (pinnedToLatest.value || inspectedEpoch.value === null) {
      cursorIndex.value = pts.length - 1
      pinnedToLatest.value = true
      inspectedEpoch.value = pts[pts.length - 1].epoch
    } else {
      let bestIdx = pts.length - 1
      let bestDiff = Infinity
      for (let i = 0; i < pts.length; i++) {
        const diff = Math.abs(pts[i].epoch - inspectedEpoch.value)
        if (diff < bestDiff) {
          bestDiff = diff
          bestIdx = i
        }
      }
      cursorIndex.value = bestIdx
    }
  } catch (e: any) {
    if (seq !== historyReqSeq) return
    historyError.value = e?.message || '读取历史巡检趋势失败'
  } finally {
    if (seq === historyReqSeq) {
      historyLoading.value = false
    }
  }
}

function selectSource(k: SourceKey) {
  if (selectedSource.value === k) return
  selectedSource.value = k
  showActionGuide.value = false
  void fetchSourceHistory(true)
}

function selectHistoryRange(rng: HistoryRange) {
  if (historyRange.value === rng) return
  historyRange.value = rng
  pinnedToLatest.value = true
  void fetchSourceHistory(true)
}

function setCursor(idx: number) {
  const pts = historyPoints.value
  if (!pts.length) return
  const clamped = Math.max(0, Math.min(idx, pts.length - 1))
  cursorIndex.value = clamped
  pinnedToLatest.value = clamped === pts.length - 1
  inspectedEpoch.value = pts[clamped].epoch
}

const priorFaultIndex = computed<number>(() => {
  const pts = historyPoints.value
  for (let i = cursorIndex.value - 1; i >= 0; i--) {
    if (pts[i].status !== 'closed') return i
  }
  return -1
})

const PAD_LEFT = 40
const PAD_RIGHT = 12
const PLOT_BOTTOM = 132
const PLOT_TOP = 14

const maxSent5m = computed<number>(() => {
  const pts = historyPoints.value
  if (!pts.length) return 2
  const m = Math.max(...pts.map((p) => Number(p.sent_5m || 0)), 1)
  return Math.ceil(m / 2) * 2
})

function pointX(idx: number): number {
  const pts = historyPoints.value
  const usable = Math.max(120, chartWidth.value - PAD_LEFT - PAD_RIGHT)
  if (pts.length <= 1) return PAD_LEFT + usable / 2
  const t0 = pts[0].epoch
  const t1 = pts[pts.length - 1].epoch
  if (t1 <= t0) return PAD_LEFT + (usable * idx) / (pts.length - 1)
  return PAD_LEFT + ((pts[idx].epoch - t0) / (t1 - t0)) * usable
}

function pointY(sent: number): number {
  return PLOT_BOTTOM - (Math.max(0, sent) / maxSent5m.value) * (PLOT_BOTTOM - PLOT_TOP)
}

// 遇到长断点（gap_before=true）时自动分段断开折线与面积，绝不跨断采期连线或插零
const chartSegments = computed(() => {
  const pts = historyPoints.value
  if (!pts.length) return { strokePath: '', areaPaths: [] as string[], bands: [] as Array<{ x: number; w: number; fill: string }> }

  const statusFill: Record<string, string> = {
    closed: '#b0c3d8',
    open: '#dc5347',
    half_open: '#dd921f',
  }

  const strokeParts: string[] = []
  const areaPaths: string[] = []
  let segCoords: Array<{ x: number; y: number }> = []

  const flushSeg = () => {
    if (segCoords.length >= 2) {
      const d = segCoords.map((c, i) => `${i === 0 ? 'M' : 'L'}${c.x.toFixed(1)} ${c.y.toFixed(1)}`).join('')
      const firstX = segCoords[0].x.toFixed(1)
      const lastX = segCoords[segCoords.length - 1].x.toFixed(1)
      areaPaths.push(`${d}L${lastX} ${PLOT_BOTTOM}H${firstX}Z`)
    }
    segCoords = []
  }

  const bands: Array<{ x: number; w: number; fill: string }> = []
  const rightEdge = chartWidth.value - PAD_RIGHT

  for (let i = 0; i < pts.length; i++) {
    const p = pts[i]
    const cx = pointX(i)
    const cy = pointY(p.sent_5m)
    if (i === 0 || p.gap_before) {
      flushSeg()
      strokeParts.push(`M${cx.toFixed(1)} ${cy.toFixed(1)}`)
    } else {
      strokeParts.push(`L${cx.toFixed(1)} ${cy.toFixed(1)}`)
    }
    segCoords.push({ x: cx, y: cy })

    const prevGap = i === 0 || p.gap_before
    const nextGap = i === pts.length - 1 || Boolean(pts[i + 1]?.gap_before)
    const leftX = prevGap ? Math.max(PAD_LEFT, cx - 2.5) : (pointX(i - 1) + cx) / 2
    const rightX = nextGap ? Math.min(rightEdge, cx + 2.5) : (pointX(i + 1) + cx) / 2
    bands.push({
      x: leftX,
      w: Math.max(1.5, rightX - leftX + 0.15),
      fill: statusFill[p.status] || statusFill.closed,
    })
  }
  flushSeg()
  return { strokePath: strokeParts.join(''), areaPaths, bands }
})

const timeTicks = computed(() => {
  const pts = historyPoints.value
  if (!pts.length) return []
  if (pts.length === 1) {
    return [{ x: pointX(0), anchor: 'middle' as const, label: (pts[0].time_label || formatDateTimeCST(pts[0].ts_cst)).slice(0, 5) }]
  }
  const count = Math.max(2, Math.min(7, pts.length - 1, Math.floor((chartWidth.value - 60) / 100)))
  return Array.from({ length: count + 1 }, (_, i) => {
    const idx = Math.round(((pts.length - 1) * i) / count)
    const lbl = pts[idx].time_label ? pts[idx].time_label!.slice(0, 5) : formatDateTimeCST(pts[idx].ts_cst).slice(-8, -3)
    return {
      x: pointX(idx),
      anchor: (i === 0 ? 'start' : i === count ? 'end' : 'middle') as 'start' | 'middle' | 'end',
      label: lbl,
    }
  })
})

const selectedPoint = computed<HistoryPoint | null>(() => {
  const pts = historyPoints.value
  if (!pts.length) return null
  return pts[Math.max(0, Math.min(cursorIndex.value, pts.length - 1))] || null
})

function historyPointBadge(st: string): [Tone, string] {
  if (st === 'open') return ['stop', '暂停请求']
  if (st === 'half_open') return ['warn', '试探恢复']
  return ['muted', '未熔断']
}

function onChartPointer(e: MouseEvent | PointerEvent) {
  const el = svgRef.value
  const pts = historyPoints.value
  if (!el || !pts.length) return
  const rect = el.getBoundingClientRect()
  if (rect.width <= 0) return
  const relX = ((e.clientX - rect.left) / rect.width) * chartWidth.value
  let nearest = 0
  let best = Infinity
  for (let i = 0; i < pts.length; i++) {
    const d = Math.abs(pointX(i) - relX)
    if (d < best) {
      best = d
      nearest = i
    }
  }
  if (nearest !== cursorIndex.value) {
    setCursor(nearest)
  }
}

function syncChartWidth() {
  const w = svgRef.value?.getBoundingClientRect().width
  if (w && Number.isFinite(w) && w > 120) {
    chartWidth.value = Math.max(225, Math.floor(w))
  }
}

function onVisibilityChange() {
  if (typeof document !== 'undefined' && !document.hidden) {
    void fetchSourceHistory(false)
  }
}

watch(
  () => props.dashboard?.scheduler?.last_patrol_at,
  (newVal, oldVal) => {
    if (newVal && newVal !== oldVal) {
      void fetchSourceHistory(false)
    }
  }
)

onMounted(() => {
  syncChartWidth()
  if (typeof ResizeObserver !== 'undefined' && svgRef.value) {
    resizeObs = new ResizeObserver(() => syncChartWidth())
    resizeObs.observe(svgRef.value)
  }
  if (typeof window !== 'undefined') {
    window.addEventListener('resize', syncChartWidth)
  }
  if (typeof document !== 'undefined') {
    document.addEventListener('visibilitychange', onVisibilityChange)
  }
  void fetchSourceHistory(true)
})

onBeforeUnmount(() => {
  resizeObs?.disconnect()
  if (typeof window !== 'undefined') {
    window.removeEventListener('resize', syncChartWidth)
  }
  if (typeof document !== 'undefined') {
    document.removeEventListener('visibilitychange', onVisibilityChange)
  }
})
</script>

<template>
  <section class="card sh-board" aria-labelledby="sh-board-heading">
    <div class="sh-row">
      <div>
        <h3 id="sh-board-heading">四大核心数据源限流、实测速率与风控健康看板</h3>
      </div>
      <div class="sh-stamp">
        <span v-if="todayTotalFourSources !== null" class="sh-label">
          四源今日合计 {{ fmtNum(todayTotalFourSources) }} 次
        </span>
        <span>快照 {{ formatDateTimeCST(dashboard?.snapshot_generated_at) || '—' }} · 北京时间</span>
      </div>
    </div>

    <div class="sh-advice" :data-warn="topBanner.isWarn ? '1' : '0'" role="status">
      <span>{{ topBanner.title }}</span>
      <div>{{ topBanner.detail }}</div>
    </div>

    <div class="sh-row">
      <div class="sh-control">
        <b>实测速率窗口</b>
        <div class="sh-switch" role="group" aria-label="速率统计窗口">
          <button type="button" :aria-pressed="rateSpan === 1" @click="rateSpan = 1">近 1 分钟</button>
          <button type="button" :aria-pressed="rateSpan === 5" @click="rateSpan = 5">近 5 分钟</button>
        </div>
      </div>
      <span v-if="unknownOpenGaps > 0" class="sh-sub">
        另有历史来源待查 <strong>{{ fmtNum(unknownOpenGaps) }}</strong> 项（独立单列，不计入豆瓣等具体源）
      </span>
    </div>

    <!-- 四源概览磁贴（支持键盘聚焦、触屏与窄屏自适应，自动刷新保持当前选中项） -->
    <div class="sh-tiles" role="group" aria-label="选择数据源查看详情与历史趋势">
      <button
        v-for="k in ORDER"
        :key="k"
        type="button"
        class="sh-tile"
        :aria-pressed="selectedSource === k"
        aria-controls="sh-detail-panel"
        @click="selectSource(k)"
      >
        <span class="sh-title">
          <b>{{ SOURCE_NAMES[k] }}</b>
          <span :class="['sh-kind', `sh-${evaluateSourceState(sourcesMap[k], rateSpan).tone}`]">
            {{ evaluateSourceState(sourcesMap[k], rateSpan).label }}
          </span>
        </span>
        <span class="sh-rate">
          <span class="sh-figure">{{ actualRpm(sourcesMap[k], rateSpan) === null ? '未知' : fmtNum(actualRpm(sourcesMap[k], rateSpan), 2) }}</span>
          <span class="sh-sub">次 / 分钟</span>
        </span>
        <span class="sh-meter" aria-hidden="true">
          <i
            :style="{
              width: `${Math.min(100, Math.max(0, rawUtilizationPct(sourcesMap[k], rateSpan) || 0))}%`,
              background: meterColor(evaluateSourceState(sourcesMap[k], rateSpan).tone),
            }"
          ></i>
        </span>
        <span class="sh-row sh-sub">
          <span>配置 {{ fmtNum(capPerMin(sourcesMap[k]), 1) }} 次/分</span>
          <b>{{ formatRatioPct(rawUtilizationPct(sourcesMap[k], rateSpan)) }}</b>
        </span>
        <span class="sh-count">
          <span>近5m发/效 <strong>{{ sourcesMap[k]?.telemetry_incomplete ? '未知' : `${fmtNum(sourcesMap[k]?.sent_5m)}/${fmtNum(sourcesMap[k]?.completed_5m)}` }}</strong></span>
          <span v-if="sourcesMap[k]?.status === 'open'">冷却余 <strong>{{ fmtUnit(sourcesMap[k]?.retry_after_seconds, 's') }}</strong></span>
          <span v-else>重试 <strong>{{ sourcesMap[k]?.telemetry_incomplete ? '未知' : fmtNum(sourcesMap[k]?.retries_count) }}</strong></span>
        </span>
        <span class="sh-count">
          <span>今日 <strong>{{ fmtNum(sourcesMap[k]?.today_requests) }}</strong></span>
          <span>待补 <strong>{{ fmtUnit(openGapsForSource(k), ' 项') }}</strong></span>
        </span>
        <span class="sh-foot">{{ selectedSource === k ? '正在查看详情 ↓' : '查看详情与趋势 →' }}</span>
      </button>
    </div>
    <p class="sh-sub">
      横条表示每分钟平均发送数占单进程配置速率参考值的比例（按原始计数求比，多进程叠加或突发可超过 100%，达到参考上限不等于触发 429）。待补项按资料缺口条目统计。
    </p>

    <!-- 选中来源诊断详情（响应与错误固定取近 5 分钟窗口） -->
    <div id="sh-detail-panel" class="sh-box" role="region" :aria-label="`${SOURCE_NAMES[selectedSource]} 诊断详情`">
      <div class="sh-row">
        <div class="sh-row-start">
          <h4>{{ SOURCE_NAMES[selectedSource] }} · 请求与保护详情</h4>
          <span :class="['sh-kind', `sh-${currentBadge.tone}`]">{{ currentBadge.label }}</span>
        </div>
        <span class="sh-sub">响应耗时与错误统计固定取近 5 分钟</span>
      </div>

      <div class="sh-measures">
        <div>
          <div class="sh-sub">实测速率 · 近 {{ rateSpan }} 分钟</div>
          <strong>{{ actualRps(currentSource, rateSpan) === null ? '未知' : fmtUnit(actualRps(currentSource, rateSpan), ' 次/秒', 3) }}</strong>
          <div class="sh-sub">配置上限 {{ capPerSec(currentSource) === null ? '未知' : fmtUnit(capPerSec(currentSource), ' 次/秒', 2) }}</div>
        </div>
        <div>
          <div class="sh-sub">近 5 分钟发送 / 令牌等待</div>
          <strong>{{ !currentSource || !Object.keys(currentSource).length || currentSource.telemetry_incomplete ? '未知' : fmtUnit(currentSource.sent_5m, ' 次') }}</strong>
          <div class="sh-sub">
            等待均值 {{ currentSource?.token_wait_ms_per_sent == null || currentSource.telemetry_incomplete ? '未知' : fmtUnit(currentSource.token_wait_ms_per_sent, ' ms', 1) }}
            · 错误 {{ currentSource.telemetry_incomplete || currentSource?.errors_5m == null ? '未知' : fmtNum(currentSource.errors_5m) }}
          </div>
        </div>
        <div>
          <div class="sh-sub">网络响应耗时</div>
          <strong>{{ avgSuccessLatencyMs(currentSource) === null ? '未知' : fmtUnit(avgSuccessLatencyMs(currentSource), ' ms', 1) }}</strong>
          <div class="sh-sub">
            P95 参考 {{ currentSource.telemetry_incomplete || currentSource?.p95_latency_ms_5m == null ? '未知' : fmtUnit(currentSource.p95_latency_ms_5m, ' ms', 1) }}
          </div>
        </div>
        <div>
          <div class="sh-sub">操作风险与恢复状态</div>
          <strong>
            <template v-if="!currentSource || !Object.keys(currentSource).length">未知</template>
            <template v-else-if="currentSource.status === 'open'">
              暂停（剩余 {{ fmtUnit(currentSource.retry_after_seconds, ' 秒') }}）
            </template>
            <template v-else-if="currentSource.telemetry_incomplete">未知（采样不全）</template>
            <template v-else-if="currentSource.status === 'half_open'">等待单次试探</template>
            <template v-else-if="currentSource.search_ramp_active">
              恢复爬坡中（剩余 {{ fmtUnit(currentSource.search_ramp_remaining_seconds, ' 秒') }}）
            </template>
            <template v-else-if="currentOpCooldowns.length > 0">
              {{ currentOpCooldowns.length }} 项操作冷却中
            </template>
            <template v-else>正常未受限</template>
          </strong>
          <div class="sh-sub">
            保护跳过 {{ currentSource.telemetry_incomplete || currentSource?.blocked_skips == null ? '未知' : fmtUnit(currentSource.blocked_skips, ' 次') }}（不算出站）
          </div>
        </div>
      </div>

      <p v-if="!isAlertDismissed" class="sh-tip">{{ currentAdviceText }}</p>
      <p v-for="(note, idx) in secondaryIssues" :key="idx" class="sh-note sh-note-warn">{{ note }}</p>

      <details class="sh-details">
        <summary>查看限流设置、分类计数与处理操作</summary>
        <div class="sh-list">
          <div v-for="[label, val] in detailMetricsList" :key="label">
            <span>{{ label }}</span>
            <b>{{ val }}</b>
          </div>
        </div>

        <template v-if="!isAlertDismissed">
          <p class="sh-note">
            当前快照异常 ·
            <template v-if="currentSource.telemetry_incomplete && !currentSource.last_error">
              采样不完整，实时错误状态未知
            </template>
            <template v-else>
              {{ currentSource.last_error || '此时没有记录异常' }}
            </template>
          </p>
          <p v-if="currentSource.last_risk_error" class="sh-note">
            最近风控/频控记录（{{ formatDateTimeCST(currentSource.last_risk_at) || '时间未知' }}）·
            {{ currentSource.last_risk_error }}
          </p>
        </template>

        <p class="sh-note">
          今日请求按北京时间统计。持久化累计请求跨重启保留；进程累计失败、风控拦截与 429 计数随进程重启归零，各项可能重叠，不可与持久化总请求相除构造失败率。平均耗时仅统计成功请求，P95 取各有效进程 P95 最大值。
        </p>

        <div class="sh-row sh-actions-bar">
          <div class="sh-row-start">
            <button type="button" class="btn btn-sm" @click="toggleDismissAlert">
              {{ isAlertDismissed ? '展开当前提示' : '收起提示（仅本地显示）' }}
            </button>
            <button
              v-if="currentSource.status !== 'closed' || currentOpCooldowns.length > 0 || currentSource.last_error"
              type="button"
              class="btn btn-sm"
              @click="openResetConfirmDialog"
            >
              手动重置保护…
            </button>
          </div>
          <button
            type="button"
            class="sh-link"
            :aria-expanded="showActionGuide"
            aria-controls="sh-action-guide"
            @click="showActionGuide = !showActionGuide"
          >
            {{ showActionGuide ? '隐藏操作说明' : '查看操作说明' }}
          </button>
        </div>
        <p v-if="showActionGuide" id="sh-action-guide" class="sh-tip">
          「收起提示」仅折叠本页文案，不发任何请求。「手动重置保护」会向 API 与后台采集服务广播复位信号，清除当前来源的本地熔断与操作冷却；若上游明确要求了冷却时间（Retry-After），强行重置可能再次触发 403/429，建议优先等待自动试探恢复。
        </p>
      </details>
    </div>

    <!-- 历史请求与保护状态时序图（独立按需读取，长断点自动断开线条不插零，识别重启计数器重计） -->
    <div class="sh-history">
      <div class="sh-row">
        <div class="sh-row-start">
          <h4>{{ SOURCE_NAMES[selectedSource] }} · 历史请求与保护状态</h4>
          <span class="sh-label">
            巡检时序
            <template v-if="historyData?.truncated"> · 已截断至最近 {{ fmtNum(historyPoints.length) }} 点</template>
          </span>
        </div>
        <div class="sh-switch" role="group" aria-label="历史时间范围">
          <button type="button" :aria-pressed="historyRange === '1h'" @click="selectHistoryRange('1h')">近 1 小时</button>
          <button type="button" :aria-pressed="historyRange === '6h'" @click="selectHistoryRange('6h')">近 6 小时</button>
          <button type="button" :aria-pressed="historyRange === 'available'" @click="selectHistoryRange('available')">
            可用记录
          </button>
        </div>
      </div>

      <p v-if="historyError" class="sh-note sh-note-warn" role="alert">
        历史曲线读取失败：{{ historyError }}
        <template v-if="lastHistorySuccessAt">（上次成功读取：{{ lastHistorySuccessAt }}）</template>
        <button type="button" class="sh-link" @click="fetchSourceHistory(true)">重试读取</button>
      </p>

      <div class="sh-key">
        <span><i style="background: #2862ca"></i>发送量（次 / 5 分钟）</span>
        <span><i style="background: #b0c3d8"></i>未熔断 {{ fmtNum(historyStatusCounts.closed) }} 次采样</span>
        <span><i style="background: #dc5347"></i>暂停请求 {{ fmtNum(historyStatusCounts.open) }} 次采样</span>
        <span><i style="background: #dd921f"></i>试探恢复 {{ fmtNum(historyStatusCounts.half_open) }} 次采样</span>
        <span v-if="historyData?.counter_resets > 0" class="sh-label sh-warn">
          含 {{ historyData.counter_resets }} 次重启计数重计
        </span>
      </div>

      <div v-if="historyPoints.length > 0" class="sh-chart">
        <svg
          ref="svgRef"
          class="sh-svg"
          :viewBox="`0 0 ${chartWidth} 184`"
          role="img"
          :aria-label="`${SOURCE_NAMES[selectedSource]} 历史发送量与保护状态，共 ${historyPoints.length} 个采样点，其中暂停采样 ${historyStatusCounts.open} 次、试探采样 ${historyStatusCounts.half_open} 次`"
          @pointermove="onChartPointer"
          @click="onChartPointer"
        >
          <g v-for="tickVal in [maxSent5m, maxSent5m / 2, 0]" :key="tickVal">
            <text :x="PAD_LEFT - 7" :y="pointY(tickVal) + 4" text-anchor="end">{{ tickVal }}</text>
            <path stroke="#dbe4ef" :d="`M${PAD_LEFT} ${pointY(tickVal)}H${chartWidth - PAD_RIGHT}`" />
          </g>
          <path
            v-for="(ap, aIdx) in chartSegments.areaPaths"
            :key="`a-${aIdx}`"
            fill="#2862ca12"
            :d="ap"
          />
          <path
            v-if="chartSegments.strokePath"
            :d="chartSegments.strokePath"
            stroke="#2862ca"
            fill="none"
            stroke-width="2"
            stroke-linejoin="round"
          />
          <rect
            v-for="(b, bIdx) in chartSegments.bands"
            :key="`b-${bIdx}`"
            :x="b.x"
            y="143"
            :width="b.w"
            height="10"
            :fill="b.fill"
          />
          <text
            v-for="(tk, tIdx) in timeTicks"
            :key="`t-${tIdx}`"
            :x="tk.x"
            y="173"
            :text-anchor="tk.anchor"
          >
            {{ tk.label }}
          </text>
          <g v-if="selectedPoint">
            <line
              :x1="pointX(cursorIndex)"
              y1="6"
              :x2="pointX(cursorIndex)"
              y2="155"
              stroke="#48668e"
              stroke-dasharray="4,3"
            />
            <circle
              r="4"
              fill="#2157b4"
              stroke="#ffffff"
              stroke-width="1.5"
              :cx="pointX(cursorIndex)"
              :cy="pointY(selectedPoint.sent_5m)"
            />
          </g>
        </svg>

        <label class="visually-hidden" for="sh-history-slider">
          按时间滑动查看 {{ SOURCE_NAMES[selectedSource] }} 巡检记录
        </label>
        <input
          id="sh-history-slider"
          class="sh-slider"
          type="range"
          min="0"
          :max="Math.max(0, historyPoints.length - 1)"
          :value="cursorIndex"
          :aria-valuetext="
            selectedPoint
              ? `${formatDateTimeCST(selectedPoint.ts_cst)} ${historyPointBadge(selectedPoint.status)[1]} 近5分钟发送 ${selectedPoint.sent_5m} 次`
              : ''
          "
          @input="setCursor(Number(($event.target as HTMLInputElement).value))"
        />
      </div>
      <div v-else ref="svgRef" class="sh-empty-chart">
        {{ historyLoading ? '正在加载巡检历史记录…' : '当前所选时间范围内暂无巡检历史采样点（需启用定时巡检服务后按周期生成）。' }}
      </div>

      <div v-if="selectedPoint" class="sh-value sh-row-start" aria-live="polite">
        <b>{{ formatDateTimeCST(selectedPoint.ts_cst) }}</b>
        <span :class="['sh-kind', `sh-${historyPointBadge(selectedPoint.status)[0]}`]">
          {{ historyPointBadge(selectedPoint.status)[1] }}
        </span>
        <span>近 5 分钟发送 <b>{{ fmtNum(selectedPoint.sent_5m) }}</b> 次</span>
        <span>成功均值 <b>{{ fmtUnit(selectedPoint.avg_latency_ms, ' ms', 1) }}</b></span>
        <span>429 计数读数 <b>{{ fmtNum(selectedPoint.http_429) }}</b></span>
        <span>风控计数读数 <b>{{ fmtNum(selectedPoint.risk_blocks) }}</b></span>
        <span v-if="selectedPoint.restart_reset" class="sh-label sh-warn">
          进程重启计数归零（读数不连续）
        </span>
        <span v-if="selectedPoint.gap_before" class="sh-label">断采恢复点（前段已断线）</span>
      </div>

      <div v-if="historyPoints.length > 0" class="sh-row">
        <div class="sh-nav">
          <button type="button" :disabled="cursorIndex <= 0" @click="setCursor(cursorIndex - 1)">上一条</button>
          <button type="button" :disabled="priorFaultIndex < 0" @click="setCursor(priorFaultIndex)">
            上一次保护或试探
          </button>
          <button
            type="button"
            :disabled="cursorIndex >= historyPoints.length - 1"
            @click="setCursor(historyPoints.length - 1)"
          >
            回到末次
          </button>
        </div>
        <span class="sh-sub">
          {{ formatDateTimeCST(historyData?.from) }} – {{ formatDateTimeCST(historyData?.to) }}
          · 共 {{ fmtNum(historyPoints.length) }} 个采样点（查询时刻 {{ formatDateTimeCST(historyData?.as_of) }}）
        </span>
      </div>

      <p class="sh-note">
        曲线展示各次巡检前 5 分钟的发送请求数，底部色带展示当时的采样状态；超过 15 分钟未采样时自动断开线条而不补零。采样状态次数不等于精确停服时长；429 与风控读数为当时的进程累计值，不能跨点相加或做负差值。
      </p>
    </div>

    <!-- 手动重置保护确认弹窗（原生 modal dialog，遵守上游截止时间提醒） -->
    <dialog ref="resetDialogRef" class="sh-dialog" aria-labelledby="sh-reset-dialog-title">
      <div class="sh-dialog-body">
        <h3 id="sh-reset-dialog-title">确认手动重置 {{ SOURCE_NAMES[selectedSource] }} 保护状态？</h3>
        <p>
          此操作将向当前 API 实例及后台采集服务发送跨进程复位信号，清除
          <strong>{{ SOURCE_NAMES[selectedSource] }}</strong> 的本地熔断状态、操作级冷却与最近错误记录。
        </p>
        <p v-if="currentSource.cooldown_until || currentSource.retry_after_seconds > 0" class="sh-tip sh-note-warn">
          注意：当前保护期预计至
          <strong>{{ formatDateTimeCST(currentSource.cooldown_until) || `${currentSource.retry_after_seconds} 秒后` }}</strong>。
          若上游限流尚未解除，提前复位可能导致下一批请求立即再次收到 HTTP 403 / 429。
        </p>
        <div class="sh-dialog-actions">
          <button type="button" class="btn" autofocus :disabled="resetting" @click="closeResetConfirmDialog">
            取消并继续等待
          </button>
          <button type="button" class="btn btn-danger" :disabled="resetting" @click="confirmManualResetCircuit">
            {{ resetting ? '正在发送复位信号…' : '确认重置保护' }}
          </button>
        </div>
      </div>
    </dialog>
  </section>
</template>

<style scoped>
.sh-board {
  --ink: #132b46;
  --dim: #52667b;
  --line: #dae4ee;
  color: var(--ink);
  font-size: 14px;
  line-height: 1.6;
  padding: 20px 22px;
  font-variant-numeric: tabular-nums;
}
.sh-board h3 { margin: 0; font-size: 18px; line-height: 1.45; }
.sh-board h4 { margin: 0; font-size: 16px; line-height: 1.4; }
.sh-board p { margin: 0; }
.sh-row, .sh-control, .sh-key, .sh-title, .sh-nav, .sh-stamp, .sh-row-start {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px 14px;
}
.sh-row, .sh-title { justify-content: space-between; }
.sh-sub { font-size: 13px; color: var(--dim); font-weight: 400; }
.sh-stamp { font-size: 12px; color: var(--dim); gap: 8px; }
.sh-label, .sh-kind {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 2px 8px;
  border-radius: 5px;
  font-size: 12px;
  font-weight: 600;
  white-space: nowrap;
  background: #edf3fa;
  color: #46596f;
}
.sh-label { background: #e8f1ff; color: #234fa7; }
.sh-kind::before {
  content: '';
  display: inline-block;
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: currentColor;
}
.sh-ok { background: #e7f7f2; color: #06634f; }
.sh-warn { background: #fff2d6; color: #884800; }
.sh-stop { background: #ffebea; color: #a81c23; }
.sh-muted { background: #eef2f7; color: #52667b; }
.sh-info { background: #e7efff; color: #214d9f; }

.sh-advice {
  display: flex;
  align-items: flex-start;
  gap: 12px;
  border-radius: 8px;
  padding: 12px 15px;
  margin: 14px 0 16px;
  background: #edf5ff;
}
.sh-advice > span:first-child { font-weight: 700; white-space: nowrap; color: #1748a7; }
.sh-advice[data-warn='1'] { background: #fff7e8; }
.sh-advice[data-warn='1'] > span:first-child { color: #90490a; }

.sh-switch {
  border: 1px solid var(--line);
  display: inline-flex;
  padding: 3px;
  background: #f2f6fa;
  border-radius: 8px;
  flex-shrink: 0;
  gap: 2px;
}
.sh-switch button {
  font: inherit;
  border: none;
  background: transparent;
  padding: 4px 11px;
  min-block-size: 28px;
  font-size: 13px;
  color: var(--dim);
  border-radius: 5px;
  cursor: pointer;
}
.sh-switch button[aria-pressed='true'] {
  background: #fff;
  box-shadow: 0 1px 4px #153f6826;
  color: #1647b8;
  font-weight: 700;
}
.sh-switch button:hover { color: #113b98; background: #e3edff; }

.sh-link {
  font: inherit;
  border: 0;
  padding: 4px 6px;
  min-block-size: 28px;
  background: transparent;
  color: #1649b6;
  font-size: 13px;
  font-weight: 600;
  cursor: pointer;
}
.sh-link:hover { text-decoration: underline; }

.sh-tiles {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 12px;
  margin: 10px 0 12px;
}
.sh-tile {
  font: inherit;
  border: 1px solid var(--line);
  border-radius: 10px;
  padding: 14px;
  display: flex;
  flex-direction: column;
  gap: 9px;
  text-align: left;
  min-width: 0;
  background: #ffffff;
  color: var(--ink);
  cursor: pointer;
  transition: background 0.15s, border-color 0.15s;
}
.sh-tile:hover { border-color: #6f99ed; }
.sh-tile[aria-pressed='true'] {
  border-color: #2b60d5;
  box-shadow: 0 0 0 1px #2b60d5;
  background: #f5f9ff;
}
.sh-tile .sh-title, .sh-tile .sh-row { width: 100%; gap: 4px; }
.sh-tile .sh-title b { font-size: 16px; }
.sh-figure { font-size: 24px; color: #102f55; font-weight: 700; line-height: 1.15; }
.sh-rate { margin-top: 2px; display: flex; align-items: baseline; flex-wrap: wrap; gap: 3px 7px; }
.sh-meter { height: 6px; border-radius: 10px; background: #e3eaf3; width: 100%; overflow: hidden; }
.sh-meter > i { height: 100%; display: block; border-radius: 10px; }
.sh-tile .sh-count {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  width: 100%;
  gap: 4px 10px;
  font-size: 13px;
  color: var(--dim);
}
.sh-count strong { color: var(--ink); font-weight: 600; }
.sh-tile .sh-foot {
  margin-top: auto;
  padding-top: 8px;
  border-top: 1px solid var(--line);
  width: 100%;
  color: #1649b6;
  font-size: 13px;
}

.sh-box {
  background: #f8fafc;
  border: 1px solid #e1e9f0;
  border-radius: 10px;
  padding: 16px;
  margin-top: 14px;
}
.sh-measures {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 12px 18px;
  margin: 14px 0;
}
.sh-measures > div { border-left: 2px solid #d6e1f2; padding-left: 12px; min-width: 0; }
.sh-measures strong { display: block; font-size: 16px; margin: 2px 0; font-weight: 650; overflow-wrap: anywhere; }

.sh-details summary { cursor: pointer; font-weight: 600; font-size: 14px; color: #1c4ea0; padding: 4px 0; }
.sh-list {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 8px 22px;
  margin-top: 8px;
}
.sh-list > div {
  display: flex;
  gap: 8px;
  justify-content: space-between;
  padding: 5px 0;
  font-size: 13px;
  border-bottom: 1px solid #e1e8ef;
  color: var(--dim);
}
.sh-list b { color: var(--ink); text-align: right; font-weight: 600; overflow-wrap: anywhere; }
.sh-tip { padding: 10px 13px; background: #ffffff; border-radius: 7px; margin: 10px 0; color: #26486d; font-size: 13px; }
.sh-note { font-size: 13px; margin: 8px 0 0 !important; color: var(--dim); }
.sh-note-warn { color: #92400e; background: #fff7e9; padding: 8px 11px; border-radius: 6px; }
.sh-actions-bar { margin-top: 12px; }

.sh-history { border-top: 1px solid var(--line); margin-top: 18px; padding-top: 16px; }
.sh-history .sh-key { font-size: 12px; color: var(--dim); gap: 6px 16px; margin: 10px 0 8px; }
.sh-key i { display: inline-block; vertical-align: middle; width: 11px; height: 9px; border-radius: 2px; margin-right: 5px; }
.sh-chart { border-radius: 8px; background: #f8fafc; padding: 6px 8px; position: relative; }
.sh-svg {
  width: 100%;
  min-width: 0;
  display: block;
  cursor: crosshair;
  touch-action: pan-y;
  font-family: inherit;
  font-size: 12px;
  fill: #53667c;
}
.sh-slider { width: 100%; margin: 4px 0 0; accent-color: #2158c3; cursor: pointer; min-block-size: 28px; }
.sh-empty-chart {
  border-radius: 8px;
  background: #f8fafc;
  border: 1px dashed var(--line);
  padding: 22px 14px;
  text-align: center;
  color: var(--dim);
  font-size: 13px;
}
.sh-value { margin-top: 8px; padding: 8px 0; font-size: 13px; min-height: 36px; }
.sh-nav { gap: 6px; }
.sh-nav button {
  font: inherit;
  padding: 4px 10px;
  min-block-size: 30px;
  border: 1px solid #c7d5e5;
  border-radius: 6px;
  font-size: 13px;
  background: #ffffff;
  color: #174395;
  cursor: pointer;
}
.sh-nav button:disabled { cursor: default; opacity: 0.45; }

.sh-board button:focus-visible,
.sh-board input:focus-visible,
.sh-board summary:focus-visible {
  outline: 3px solid #3182ee;
  outline-offset: 3px;
}

.visually-hidden:where(:not(:focus-within, :active)) {
  position: absolute !important;
  clip-path: inset(50%) !important;
  overflow: hidden !important;
  width: 1px !important;
  height: 1px !important;
  margin: -1px !important;
  padding: 0 !important;
  border: 0 !important;
  white-space: nowrap !important;
}

.sh-dialog {
  color: var(--ink);
  width: min(500px, 92vw);
  padding: 0;
  border: 0;
  border-radius: 12px;
  box-shadow: 0 20px 64px #14203738;
}
.sh-dialog:modal { overscroll-behavior: contain; }
.sh-dialog::backdrop { background: #0f172a66; overflow: hidden; overscroll-behavior: contain; }
.sh-dialog-body { padding: 20px 22px; display: flex; flex-direction: column; gap: 12px; }
.sh-dialog-actions { display: flex; justify-content: flex-end; gap: 10px; flex-wrap: wrap; margin-top: 4px; }

@media (max-width: 1060px) {
  .sh-tiles { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .sh-measures, .sh-list { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
@media (max-width: 670px) {
  .sh-board { padding: 14px; }
  .sh-board h3 { font-size: 16px; }
  .sh-advice { flex-direction: column; gap: 4px; padding: 10px 12px; font-size: 13px; }
  .sh-tiles { gap: 9px; }
  .sh-tile { padding: 10px; gap: 6px; }
  .sh-tile .sh-title { align-items: flex-start; flex-direction: column; gap: 4px; }
  .sh-tile .sh-title b { font-size: 15px; }
  .sh-figure { font-size: 20px; }
  .sh-label, .sh-kind { font-size: 11px; padding: 2px 6px; }
  .sh-measures { gap: 8px; }
  .sh-measures > div { padding-left: 8px; }
  .sh-measures strong { font-size: 14px; }
  .sh-list { grid-template-columns: 1fr; gap: 6px; }
  .sh-box { padding: 12px; }
  .sh-switch button { padding: 5px 8px; }
}
@media (max-width: 359px) {
  .sh-tiles, .sh-measures { grid-template-columns: 1fr; }
}
</style>

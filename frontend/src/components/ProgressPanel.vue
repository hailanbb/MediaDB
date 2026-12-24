<script setup lang="ts">
import { computed, ref } from 'vue'
import { apiFetch, formatDateTimeCST } from '../api'

const props = defineProps<{ dashboard: any }>()
const emit = defineEmits<{
  (e: 'works', category: string, sub: string, filter: string): void
  (e: 'job', id: number): void
  (e: 'settings'): void
}>()
const a = computed(() => props.dashboard.adjudication_healing)
const tv = computed(() => a.value.tv_progress)
const stages = computed(() => a.value.recheck_stages || {})
const pt = computed(() => a.value.pending_season_progress)
const q = computed(() => props.dashboard.queue)
const scheduler = computed(() => props.dashboard.scheduler)
const trend = computed(() => scheduler.value?.recheck_trend)
const duePressure = computed(() => trend.value?.due_pressure || {})
const embyGate = computed(() => props.dashboard?.emby_expansion_gate || scheduler.value?.emby_expansion_gate || {})
const windows = computed(() => trend.value?.windows || [])
const three = computed(() => windows.value.find((w: any) => w.hours === 3))
const six = computed(() => windows.value.find((w: any) => w.hours === 6))
const failed = computed(() => q.value.persisted_counts ? q.value.persisted_counts.failed || 0 : null)
const online = computed(() => q.value.worker_online && scheduler.value?.scheduler_online)
const fresh = computed(() => {
  const age = Date.parse(props.dashboard.snapshot_generated_at) - Date.parse(trend.value?.as_of)
  const base = trend.value?.baseline
  return age >= -60000 && age <= 20 * 60000 && Math.abs(base - a.value.recheck_works_total) <= Math.max(1, base * .1)
})
const hasPaused = computed(() => a.value.paused_gaps_total > 0 || stages.value.unscheduled > 0)
const dueCongested = computed(() => Boolean(duePressure.value?.due_congested || duePressure.value?.recommended_hide_eta))
const oldestAllSec = computed(() => Number(scheduler.value?.oldest_overdue_seconds || 0))
const oldestRecheckSec = computed(() => Number(a.value?.oldest_overdue_recheck_seconds || 0))
const oldestKindLabel = computed(() => {
  const k = String(scheduler.value?.oldest_overdue_kind || '')
  if (k === 'patrol_airing') return '在播追更'
  if (k === 'patrol_freshness') return '常规保鲜'
  if (k === 'patrol_recheck') return '待复核'
  return ''
})
const dueDrainText = computed(() => {
  const r = duePressure.value?.due_drain_rate_per_hour
  if (r === null || r === undefined || !Number.isFinite(Number(r))) return ''
  return Number(r) > 0 ? `到期净消化约 ${Number(r).toFixed(1)} 部/小时` : '到期积压增加或持平'
})
const eta = computed(() => {
  if (!a.value.recheck_works_total) return '已清空'
  if (!online.value) return '服务离线'
  if (hasPaused.value) return '有暂停或未排期项'
  if (!fresh.value) return trend.value?.as_of ? '等待新巡检' : '等待采样'
  if (trend.value.status === 'stalled') return '存量未持续下降'
  if (dueCongested.value) return '到期任务等待变长'
  if (trend.value.status !== 'estimated') return '样本不足'
  const hours = windows.value.map((w: any) => w.projected_hours).filter(Number.isFinite)
  if (!hours.length) return '样本不足'
  const lo = Math.min(...hours)
  const hi = Math.max(...hours)
  return '约 ' + (lo === hi ? lo : lo + '–' + hi) + ' 小时'
})
const pct = computed(() => tv.value?.total ? Math.floor(tv.value.complete * 1000 / tv.value.total) / 10 : 0)
const stageRows = computed(() => [
  ['running', '处理中', '#047857'], ['queued', '排队中', '#2563eb'], ['due', '到期未派发', '#d97706'],
  ['future', '未到计划时间', '#94a3b8'], ['backoff', '等待重试', '#7c3aed'], ['unscheduled', '尚未排期', '#b91c1c'],
].filter(([key]) => stages.value[key] || ['running', 'queued', 'due', 'future'].includes(key)))
function n(value?: number) {
  return Number.isFinite(value) ? Number(value).toLocaleString('zh-CN') : '—'
}
function delta(value: number) {
  return value > 0 ? '增加 ' + n(value) : value < 0 ? '减少 ' + n(-value) : '无变化'
}
function age(seconds: number) {
  if (seconds < 60) return '不到 1 分钟'
  return (seconds >= 3600 ? Math.floor(seconds / 3600) + ' 小时 ' : '') + Math.floor(seconds % 3600 / 60) + ' 分'
}

const actions: Record<string, [string, string]> = {
  network: ['连接超时或中断', '检查网络和代理，恢复后预览重试'],
  rate_limited: ['请求过多', '等待来源恢复，再分批重试'],
  not_found: ['来源未找到条目', '核对媒体类型和 ID，批量重试默认跳过已确认的 TMDB 404'],
  auth_error: ['来源拒绝访问', '检查授权和来源限制，确认恢复后再试'],
  upstream_5xx: ['来源服务异常', '待上游恢复后重试'],
  upstream_4xx: ['请求不被接受', '检查来源参数及条目 ID'],
  lease_exhausted: ['任务多次中断', '检查采集服务及超时记录后重试'],
  internal: ['程序异常', '按批次和时间查日志，修复后重试'],
}
function reason(code: string) {
  return actions[code] || ['原因待查', '查看批次明细和当时的日志']
}
const evidence: Record<string, string> = {
  complete_pack_consensus: '整季包支持该集数', observed_lower_bound: '仅能排除较小值',
  consensus_conflict: '整季包说法冲突，等待新证据', edition_mismatch: '存在剪辑时长或分季版本差异，待核查映射',
  out_of_range: '正片集号已超出全部候选值，待核对上游', pending_202: 'PT 仍在检索，稍后复核',
  no_results: '暂无匹配资源，等待下次复核', inconclusive: '缺少完整完结证据，等待下次复核',
  error: 'PT 接口异常，检查联动服务', timeout: 'PT 超时，检查网络和服务',
  not_configured: '未配置 PT，核对联动设置', not_requested: '本轮未请求 PT，等待分歧复核',
}
const sourceNames: Record<string, string> = { douban: '豆瓣', tmdb: 'TMDB', neodb: 'NeoDB', bangumi: 'Bangumi', unknown: '历史来源待查' }
const gaps: Record<string, string> = {
  work_meta: '来源异常或冷却，恢复后再取资料',
  episode_dispute: '集数不一致，等待双方更新或整季包证据',
  season: '部分季抓取失败，将再次核对',
  mapping: '同名候选难以区分，需核对年份和外部 ID',
  subresources: '部分附加资料缺失，等待补抓',
  accepted_pending: 'NeoDB 已接收请求，等待返回结果',
  legacy_unclassified: '早期记录没有具体原因，等待适用来源验证',
}
type Kind = 'failed' | 'pending' | 'verified'
type AuditCategory = 'all' | 'keep' | 'suspect' | 'needs_refetch' | 'locked_skip'
const titles = { failed: '历史失败任务', pending: '集数待确认', verified: '整季包已确认' }
const kind = ref<Kind>('pending')
const dialog = ref<HTMLDialogElement>()
const page = ref(1)
const more = ref(false)
const rows = ref<any[]>([])
const busy = ref(false)
const error = ref(false)
let loadId = 0

// 存量 PT 集数裁决只读影子审计抽查弹窗（按需调用 /api/admin/dashboard/pt-audit，零总览轮询开销）
const auditDialog = ref<HTMLDialogElement>()
const auditBusy = ref(false)
const auditError = ref(false)
const auditCategory = ref<AuditCategory>('all')
const auditData = ref<{ counts: Record<string, number>; items: any[] } | null>(null)
const AUDIT_LABELS: Record<string, [string, string]> = {
  keep: ['保留确认', '#06634f'],
  suspect: ['可疑需复核', '#a81c23'],
  needs_refetch: ['需重新取证', '#92400e'],
  locked_skip: ['锁定跳过', '#475569'],
}
const AUDIT_BASIS: Record<string, string> = {
  manual_field_lock: '人工已锁定总集数，自动跳过不改写',
  higher_regular_or_future_episode: '已存在高于原确认值的正片集或未来排期',
  missing_historical_raw_evidence: '缺少旧版原始 PT 证据样例，需下次复核重新取证',
  verified_under_v2_rules: '按 v2 规则复算仍满足完结确认条件',
  range_only: '仅有裸集号区间，缺少明确完结证据',
  insufficient_evidence: '缺少足够完结证据',
  incomplete_pack: '清单集号存在缺口，非完整整季包',
  consensus_conflict: '整季包候选集数互相冲突',
  edition_mismatch: '疑似不同剪辑时长或分季版本差异',
  pending_recheck: '等待下次复核取证',
}
const filteredAuditItems = computed(() => {
  const all = auditData.value?.items || []
  if (auditCategory.value === 'all') return all
  return all.filter((it: any) => it.category === auditCategory.value)
})

function onDialogBackdropClick(ev: MouseEvent, dlg: HTMLDialogElement | undefined) {
  if (!dlg || ev.target !== dlg) return
  if (typeof HTMLDialogElement !== 'undefined' && 'closedBy' in HTMLDialogElement.prototype) return
  const r = dlg.getBoundingClientRect()
  const inside = ev.clientX >= r.left && ev.clientX <= r.right && ev.clientY >= r.top && ev.clientY <= r.bottom
  if (!inside) dlg.close()
}

async function openPtAudit() {
  auditCategory.value = 'all'
  auditBusy.value = true
  auditError.value = false
  if (!auditDialog.value?.open) auditDialog.value?.showModal()
  auditDialog.value?.scrollTo(0, 0)
  try {
    auditData.value = await apiFetch('/api/admin/dashboard/pt-audit')
  } catch {
    auditError.value = true
  } finally {
    auditBusy.value = false
  }
}
async function show(which: Kind, next = 1) {
  const id = ++loadId
  kind.value = which
  busy.value = true
  rows.value = []
  error.value = false
  page.value = next
  more.value = false
  if (!dialog.value?.open) dialog.value?.showModal()
  dialog.value?.scrollTo(0, 0)
  try {
    const r = await apiFetch(`/api/admin/dashboard/items?kind=${which}&page=${next}`)
    if (id !== loadId) return
    rows.value = r.items
    more.value = r.has_more
  } catch {
    if (id === loadId) error.value = true
  } finally {
    if (id === loadId) busy.value = false
  }
}
</script>

<template>
  <section class="progress card" aria-label="资料处理进度">
    <header>
      <h3>资料处理进度</h3>
      <span class="stamp">{{ formatDateTimeCST(dashboard.snapshot_generated_at) }} · 北京时间</span>
    </header>
    <p v-if="!online" class="warning">{{ !q.worker_online ? '采集服务离线，任务暂时无法处理。' : '' }}{{ !scheduler.scheduler_online ? '巡检服务离线，新到期的作品暂时无法派发。' : '' }}</p>
    <div class="overview">
      <article>
        <h4>电视剧已处理完成</h4>
        <div class="figure"><b>{{ n(tv?.complete) }}</b><span>/ {{ n(tv?.total) }} 部</span></div>
        <template v-if="tv">
          <div class="rail" aria-hidden="true"><i :style="{ width: pct + '%', background: '#047857' }"></i></div>
          <div class="line">
            <button @click="emit('works', 'tv', '', 'complete')">已完成 {{ tv.total ? pct + '%' : '0 部' }}</button>
            <button @click="emit('works', 'tv', '', 'needs_recheck')">待复核 {{ n(tv.recheck) }}</button>
            <button @click="emit('works', 'tv', '', 'incomplete')">其他未完成 {{ n(tv.other) }}</button>
          </div>
        </template>
        <p v-else>本次记录未统计电视剧完成量。</p>
        <p>已入库、状态就绪且无需复核。单独统计电视剧，不含动漫剧和演示样本。</p>
      </article>
      <article>
        <h4>全库待复核</h4>
        <div class="figure"><b>{{ n(a.recheck_works_total) }}</b><span>部</span>
          <button @click="emit('works', '', '', 'needs_recheck')">查看作品 →</button>
        </div>
        <div class="rail" aria-hidden="true">
          <i v-for="[key,, color] in stageRows" :key="key" :style="{ width: 100 * stages[key] / (a.recheck_works_total || 1) + '%', background: color }"></i>
        </div>
        <div class="line">
          <span v-for="[key, label, color] in stageRows" :key="key"><i class="dot" :style="{ background: color }"></i>{{ label }} <strong>{{ n(stages[key]) }}</strong></span>
        </div>
        <p>
          <button type="button" @click="emit('works', '', '', 'overdue')">按当前允许已到期 {{ n(a.due_recheck_works) }} 部</button>
          <template v-if="a.has_first_due_baseline && a.planned_due_works != null && a.planned_due_works !== a.due_recheck_works">
            （按原计划已到期 {{ n(a.planned_due_works) }} 部）
          </template>
          <template v-if="a.due_recheck_works">，复核最早已等 {{ age(oldestRecheckSec) }}</template>。
        </p>
        <p v-if="oldestAllSec > oldestRecheckSec + 300" style="font-size: 12px; color: #64748b;">
          全库巡检最老逾期 {{ age(oldestAllSec) }}<template v-if="oldestKindLabel">（归属：{{ oldestKindLabel }}）</template>，与待复核口径分开统计。
        </p>
      </article>
      <article>
        <h4>{{ dueCongested || embyGate?.gate === 'hold' ? '资料持续补齐，扩库建议暂缓' : '全库复核预计还需' }}</h4>
        <div class="figure"><b class="eta">{{ eta }}</b></div>
        <template v-if="fresh && (three || six) && a.recheck_works_total">
          <p v-if="(trend.status === 'stalled' || dueCongested) && three">
            近 3 小时总量{{ delta(-three.net_removed) }}{{ three.net_removed ? ' 部' : '' }}，到期量{{ delta(three.due_change) }}{{ three.due_change ? ' 部' : '' }}<template v-if="six">；近 6 小时总量{{ delta(-six.net_removed) }}{{ six.net_removed ? ' 部' : '' }}，到期量{{ delta(six.due_change) }}{{ six.due_change ? ' 部' : '' }}</template>。
          </p>
          <p v-else-if="six">
            近 6 小时总量{{ delta(-six.net_removed) }}{{ six.net_removed ? ' 部' : '' }}，到期量{{ delta(six.due_change) }}{{ six.due_change ? ' 部' : '' }}。
          </p>
          <p v-if="dueDrainText" style="font-size: 12px; color: #475569;">{{ dueDrainText }}。</p>
          <p class="warning" v-if="embyGate?.gate === 'hold' || (six && six.due_change > 0) || dueCongested" role="status" aria-live="polite">
            <template v-if="embyGate?.reasons?.length">{{ embyGate.reasons[0] }}，</template>待处理量稳定下降后再估算完成时间，建议暂缓大批量新导入。
          </p>
        </template>
        <p v-if="!a.recheck_works_total">当前没有待复核作品。</p>
        <p v-else-if="hasPaused">部分资料源暂停或作品尚未排期，暂不估算全部完成时间。</p>
        <p v-else-if="fresh && online && dueCongested">已到期任务等待时间偏长或积压未连续两窗下降，暂不输出参考完成时刻。</p>
        <p v-else-if="fresh && online && trend.status === 'estimated'">按近 {{ windows.filter((w: any) => w.projected_hours).map((w: any) => w.hours).join('、') }} 小时净减少速度推算。新增、限流或长期分歧会延长时间。</p>
        <p v-else-if="fresh && online && trend.status === 'stalled'">近期存在新增或回流导致待复核总量未持续下降，恢复连续净减少后自动恢复估算。</p>
        <p v-else>至少需要连续 6 小时的巡检记录，且待复核量持续下降，才能估算。</p>
      </article>
    </div>
    <details>
      <summary>集数核对 <span>整季包已确认 {{ n(a.pt_verified_seasons) }} 季</span><span class="amber">仍待确认 {{ n(a.pending_recheck_seasons) }} 季</span></summary>
      <div class="body">
        <div class="explain">
          <button @click="show('verified')">PT 已确认 {{ n(a.pt_verified_seasons) }} 季 →</button>
          <div>TMDB 与豆瓣的集数不同，MediaFlow 找到支持其中一个集数的整季包，已采用该值。其他资料仍可能要补。</div>
          <button @click="show('pending')">待确认 {{ n(a.pending_recheck_seasons) }} 季 →</button>
          <div>
            <template v-if="pt">其中 {{ n(pt.tentative) }} 季暂取较大值，{{ n(pt.fallback) }} 季按来源优先级暂取。</template>
            例如两方报 12 集和 24 集，只看到第 13 集可以排除 12 集，还无法确认共 24 集。
            <p v-if="pt">涉及 {{ n(pt.works) }} 部作品。按所属作品计划，{{ n(pt.due) }} 季已到期，{{ n(pt.future) }} 季未到期，{{ n(pt.unscheduled) }} 季暂无复核计划。</p>
            <p v-if="fresh && six?.pending_seasons_change != null">近 6 小时待确认季数{{ delta(six.pending_seasons_change) }}{{ six.pending_seasons_change ? ' 季' : '' }}。</p>
          </div>
        </div>
        <p>两组是当前结果，不能相除计算完成率。复核时若两方已一致，结果会转入“双源一致”。</p>
        <p>其余正片季 · 双源一致 {{ n(a.dual_consensus_seasons) }} · 单一来源 {{ n(a.single_authority_seasons) }} · 手动锁定 {{ n(a.manual_locked_seasons) }} · 未分类 {{ n(a.unknown_adjudication_seasons) }}</p>
        <p>
          <button type="button" @click="openPtAudit">存量 PT 裁决只读抽查（保留 / 可疑 / 需重取证 / 锁定跳过） →</button>
        </p>
        <p v-if="dashboard.mediaflow_enabled === false" class="warning">MediaFlow 联动未启用，当前只能等待数据源更新。<button @click="emit('settings')">查看设置 →</button></p>
      </div>
    </details>
    <details>
      <summary>历史失败 <span>{{ failed == null ? '待查数据库' : n(failed) + ' 条任务' }}</span><span v-if="q.persisted_counts">另有 {{ n(q.persisted_counts.partial || 0) }} 条部分完成</span></summary>
      <div class="body">
        <p>按任务明细统计。同一部作品可能出现多次，后续完成后仍会保留旧记录。部分完成表示已有资料，可能还要补齐。</p>
        <div class="reason" v-for="(count, code) in q.failed_by_category" :key="code">
          <strong>{{ reason(String(code))[0] }} · {{ count }} 条</strong>
          <span>{{ reason(String(code))[1] }}</span>
        </div>
        <p v-if="failed === null">旧版计数为 {{ n(q.stats?.failed) }}，混合了运行次数与数据库记录，无法还原每项原因。</p>
        <p v-else-if="!failed">没有记录为失败的任务。</p>
        <button v-else @click="show('failed')">查看失败时间、当前状态与处理建议 →</button>
      </div>
    </details>
    <details>
      <summary>还缺哪些资料 <span>今天有 {{ n(a.net_healing_today?.recovered_works_count) }} 部曾完成复核</span></summary>
      <div class="body">
        <p>共 {{ n(a.open_gaps_total) }} 个待补项，另有 {{ n(a.paused_gaps_total) }} 个已暂停。一部作品可能跨源缺多项（分组间可重叠，不可直接相加等于作品总数）。</p>
        <div class="line">
          <span v-for="(count, key) in a.gaps_by_source" :key="key">{{ sourceNames[String(key)] || key }} <strong>{{ n(count.open) }}</strong></span>
        </div>
        <div class="reason" v-for="(count, key) in a.open_gap_kinds" :key="key">
          <strong>{{ n(count) }} 项</strong><span>{{ gaps[String(key)] || '其他原因待核对' }}</span>
        </div>
        <p>今天新增或重开 {{ n(a.net_healing_today?.opened_gaps) }} 项，解决 {{ n(a.net_healing_today?.resolved_gaps) }} 项。恢复数按当天记录，后续可能再次进入复核。</p>
        <p v-if="a.recheck_expired_lease_works" class="warning">有 {{ a.recheck_expired_lease_works }} 部任务中断，等待重新领取。</p>
        <p>下一个计划时间 {{ formatDateTimeCST(a.next_future_recheck_at) || '暂无' }}，实际开始时间还取决于排队情况。 <button @click="emit('settings')">查看巡检设置 →</button></p>
      </div>
    </details>

    <dialog ref="dialog" v-bind="{ closedby: 'any' }" aria-labelledby="issue-title" @click="onDialogBackdropClick($event, dialog)">
      <div class="dialog-inner">
        <header><h3 id="issue-title">{{ titles[kind] }}</h3><button type="button" @click="dialog?.close()">关闭 ×</button></header>
        <p v-if="busy" role="status">正在读取明细…</p>
        <p v-else-if="error" role="alert">未能读取明细。<button @click="show(kind, page)">重试</button></p>
        <p v-else-if="!rows.length">本页没有可显示的明细。若总数仍大于零，请刷新数据后重试。</p>
        <template v-else>
          <p v-if="kind === 'failed'">失败记录按任务保留。先看当前状态，需要处理时进入原批次再预览重试。</p>
          <p v-else-if="kind === 'pending'">复核时间按所属作品安排。到期后还需排队，来源受限时可能延后。</p>
          <div v-for="r in rows" :key="[r.job_id, r.media_type, r.tmdb_id, r.season_number].join('/')" class="issue">
            <div>
              <strong>{{ r.title || '尚未建档' }} <template v-if="kind !== 'failed'"> · 第 {{ r.season_number }} 季</template></strong>
              <p>TMDB {{ r.media_type }} / {{ r.tmdb_id }}</p>
            </div>
            <div v-if="kind === 'failed'">
              <strong>{{ reason(r.error_category)[0] }}</strong> · {{ sourceNames[r.source] || '来源待查' }} · 已尝试 {{ r.attempt_count }} 次
              <p>{{ formatDateTimeCST(r.finished_at) || '未记录结束时间' }}</p>
              <p v-if="r.active">该作品已有任务在途，等待结果。</p>
              <p v-else-if="r.sync_status === 'ready' && !r.needs_recheck">当前已完成，无需重复处理。</p>
              <p v-else-if="r.needs_recheck">该作品已标记待复核，先查看复核进度。</p>
              <p v-else>{{ reason(r.error_category)[1] }}</p>
              <button @click="emit('job', r.job_id)">查看批次 #{{ r.job_id }} →</button>
            </div>
            <div v-else>
              <strong>{{ kind === 'verified' ? '已采用' : '暂用' }} {{ r.total_episodes ?? '—' }} 集</strong>
              · TMDB {{ r.tmdb ?? '—' }} / 豆瓣 {{ r.douban ?? '—' }}
              <p>{{ evidence[r.pt_status] || '查看作品中的集数记录' }}<template v-if="Number(r.observed) > 0"> · 见到最高第 {{ r.observed }} 集</template></p>
              <p v-if="kind === 'pending'">作品复核计划 {{ r.needs_recheck && r.next_check_at ? formatDateTimeCST(r.next_check_at) : '未排期，请核查作品标记' }}</p>
            </div>
          </div>
        </template>
        <footer>
          <button :disabled="busy || page === 1" @click="show(kind, page - 1)">上一页</button>
          第 {{ page }} 页
          <button :disabled="busy || !more" @click="show(kind, page + 1)">下一页</button>
        </footer>
      </div>
    </dialog>

    <dialog ref="auditDialog" v-bind="{ closedby: 'any' }" aria-labelledby="pt-audit-title" @click="onDialogBackdropClick($event, auditDialog)">
      <div class="dialog-inner">
        <header>
          <h3 id="pt-audit-title">存量 PT 集数裁决只读抽查</h3>
          <button type="button" @click="auditDialog?.close()">关闭 ×</button>
        </header>
        <p>本抽查按 v2 规则对存量 PT 确认与待确认季做纯只读影子复算，不修改任何数据库字段。</p>
        <p v-if="auditBusy" role="status">正在执行只读抽查…</p>
        <p v-else-if="auditError" role="alert">读取 PT 审计清单失败。<button type="button" @click="openPtAudit">重试</button></p>
        <template v-else-if="auditData">
          <div class="line" style="margin: 10px 0 8px;">
            <button type="button" :class="{ 'audit-active': auditCategory === 'all' }" @click="auditCategory = 'all'">
              全部 ({{ auditData.items?.length || 0 }})
            </button>
            <button type="button" :class="{ 'audit-active': auditCategory === 'suspect' }" @click="auditCategory = 'suspect'">
              可疑需复核 ({{ auditData.counts?.suspect || 0 }})
            </button>
            <button type="button" :class="{ 'audit-active': auditCategory === 'needs_refetch' }" @click="auditCategory = 'needs_refetch'">
              需重新取证 ({{ auditData.counts?.needs_refetch || 0 }})
            </button>
            <button type="button" :class="{ 'audit-active': auditCategory === 'keep' }" @click="auditCategory = 'keep'">
              保留确认 ({{ auditData.counts?.keep || 0 }})
            </button>
            <button type="button" :class="{ 'audit-active': auditCategory === 'locked_skip' }" @click="auditCategory = 'locked_skip'">
              锁定跳过 ({{ auditData.counts?.locked_skip || 0 }})
            </button>
          </div>
          <p v-if="!filteredAuditItems.length">当前分类下暂无记录。</p>
          <div
            v-for="it in filteredAuditItems.slice(0, 100)"
            :key="`${it.media_type}:${it.tmdb_id}:S${it.season_number}`"
            class="issue"
          >
            <div>
              <strong>{{ it.title || `TMDB ${it.tmdb_id}` }} · 第 {{ it.season_number }} 季</strong>
              <p>TMDB {{ it.media_type }} / {{ it.tmdb_id }}</p>
            </div>
            <div>
              <strong :style="{ color: AUDIT_LABELS[it.category]?.[1] || '#334155' }">
                {{ AUDIT_LABELS[it.category]?.[0] || it.category }}
              </strong>
              · 原值 {{ it.before_episodes ?? '—' }} 集 → 拟采用 {{ it.proposed_episodes ?? '—' }} 集
              <p>{{ AUDIT_BASIS[it.basis] || it.basis }}</p>
              <p>来源变化：{{ it.before_source || '—' }} → {{ it.proposed_source || '—' }}</p>
            </div>
          </div>
          <p v-if="filteredAuditItems.length > 100">
            当前分类共 {{ filteredAuditItems.length }} 条，页面展示前 100 条（完整清单可通过 <code>GET /api/admin/dashboard/pt-audit</code> 获取）。
          </p>
        </template>
      </div>
    </dialog>
  </section>
</template>

<style scoped>
.progress { padding: 20px 22px 8px; color: var(--text); font-size: 14px; line-height: 1.65; }
header, footer, .line, .figure { display: flex; align-items: center; flex-wrap: wrap; gap: 6px 16px; }
header { justify-content: space-between; }
h3, h4, p { margin: 0; }
.progress h3 { font-size: 18px; margin: 0; }
h4 { color: #334155; font-weight: 600; font-size: 14px; }
header .stamp, p { color: #52647a; font-size: 13px; }
p { margin-top: 6px; }
.overview { display: grid; grid-template-columns: 1fr 1.15fr 1fr; gap: 0; margin: 20px 0; }
article { padding: 0 20px; border-left: 1px solid var(--border); }
article:first-child { padding-left: 0; border: none; }
article:last-child { padding-right: 0; }
.figure { gap: 8px; margin: 7px 0; min-height: 42px; font-size: 16px; color: #52647a; }
.figure b { color: #112441; font-size: 32px; line-height: 1.25; font-variant-numeric: tabular-nums; }
.figure b.eta { font-size: 24px; }
.figure button { margin-left: auto; }
.rail { background: #edf1f7; display: flex; height: 7px; border-radius: 6px; overflow: hidden; margin: 12px 0; }
.dot { display: inline-block; width: 8px; height: 8px; border-radius: 2px; margin-right: 5px; }
.line { font-size: 13px; gap: 5px 12px; }
button { font: inherit; font-size: 13px; color: var(--primary); font-weight: 600; background: transparent; border: 0; padding: 2px 0; cursor: pointer; text-align: left; }
button:hover:not(:disabled) { text-decoration: underline; }
button:disabled { color: #64748b; cursor: default; }
.warning { color: #92400e; background: #fff7e9; padding: 6px 9px; border-radius: 6px; }
details { border-top: 1px solid var(--border); }
summary { cursor: pointer; padding: 12px 0; font-weight: 600; }
summary span { display: inline-block; padding: 2px 8px; margin-left: 12px; color: #334155; font-size: 13px; border-radius: 5px; background: #f1f5f9; font-weight: 500; }
summary .amber { color: #92400e; background: #fff4df; }
.body { padding: 0 12px 14px; }
.explain, .issue, .reason { display: grid; grid-template-columns: minmax(150px, 26%) 1fr; align-items: start; gap: 12px; padding: 9px 0; }
.reason, .issue { border-bottom: 1px solid var(--border); margin-bottom: 8px; }
dialog { color: var(--text); width: min(760px, 94vw); max-height: 82vh; padding: 0; border: 0; border-radius: 14px; box-shadow: 0 20px 80px #14203738; }
dialog:modal { overscroll-behavior: contain; }
dialog::backdrop { background: #0f172a66; overflow: hidden; overscroll-behavior: contain; }
.audit-active { text-decoration: underline; color: #112441; }
.dialog-inner { padding: 0 22px 16px; overflow-wrap: anywhere; }
.dialog-inner header { position: sticky; top: 0; padding: 16px 0 10px; background: white; }
footer { justify-content: center; padding: 8px 0; }
@media (max-width: 1130px) {
  .overview { grid-template-columns: 1fr 1fr; gap: 16px 0; }
  article:last-child { grid-column: 1 / -1; padding: 12px 0 0; border: none; border-top: 1px solid var(--border); }
}
@media (max-width: 740px) {
  .progress { padding: 15px 15px 6px; }
  .overview, .explain, .issue, .reason { grid-template-columns: 1fr; }
  .issue, .reason { gap: 6px; }
  article + article { padding: 14px 0 0; border: none; border-top: 1px solid var(--border); }
  article:first-child { padding-right: 0; }
  summary span { margin: 3px 0 3px 6px; }
  .body { padding: 0 0 12px; }
}
</style>

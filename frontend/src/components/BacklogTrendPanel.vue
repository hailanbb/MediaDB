<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { apiFetch, formatDateTimeCST } from '../api'

type BacklogRange = '6h' | '24h' | 'available'

interface BacklogPoint {
  ts_cst: string
  time_label?: string
  epoch: number
  recheck_works_total: number
  due_recheck_works: number
  planned_due_works?: number | null
  eligible_now_works?: number | null
  runnable_now_works?: number | null
  runnable_unassigned_works?: number | null
  runnable_scan_exhaustive?: boolean | null
  db_pending_unique: number | null
  dispatched: number | null
  oldest_overdue_seconds: number | null
  recheck_oldest_overdue_seconds?: number | null
  pending_recheck_seasons: number | null
  douban_status?: string | null
  app_version?: string | null
  gap_before?: boolean
}

const props = defineProps<{ dashboard: any }>()

const rangeKey = ref<BacklogRange>('24h')
const historyData = ref<any>(null)
const loading = ref(false)
const errorMsg = ref('')
const lastSuccessAt = ref('')
const cursorIndex = ref(0)
const pinnedToLatest = ref(true)
const inspectedEpoch = ref<number | null>(null)
const svgRef = ref<SVGSVGElement | null>(null)
const chartWidth = ref(900)

let reqSeq = 0
let lastFetchedKey = ''
let resizeObs: ResizeObserver | null = null

const points = computed<BacklogPoint[]>(() => {
  return Array.isArray(historyData.value?.points) ? historyData.value.points : []
})

function fmtNum(val: unknown): string {
  if (val === null || val === undefined || val === '' || typeof val === 'boolean') return '—'
  const num = Number(val)
  return Number.isFinite(num) ? num.toLocaleString('zh-CN') : '—'
}

function fmtDuration(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || !Number.isFinite(seconds) || seconds < 0) return '—'
  if (seconds < 60) return `${Math.round(seconds)} 秒`
  const h = Math.floor(seconds / 3600)
  const m = Math.floor((seconds % 3600) / 60)
  return h > 0 ? `${h} 小时 ${m} 分` : `${m} 分`
}

function fmtDelta(val: number | null | undefined): string {
  if (val === null || val === undefined || !Number.isFinite(val)) return '—'
  if (val > 0) return `增加 ${fmtNum(val)} 部`
  if (val < 0) return `减少 ${fmtNum(-val)} 部`
  return '无变化'
}

async function fetchBacklogHistory(force = false) {
  if (typeof document !== 'undefined' && document.hidden && !force) return
  const rng = rangeKey.value
  const patrolStamp = String(props.dashboard?.scheduler?.last_patrol_at || '')
  const fetchKey = `${rng}|${patrolStamp}`
  if (!force && fetchKey === lastFetchedKey && historyData.value?.range === rng) {
    return
  }

  const seq = ++reqSeq
  loading.value = true
  errorMsg.value = ''
  try {
    const res = await apiFetch(`/api/admin/dashboard/backlog-history?range=${rng}`)
    if (seq !== reqSeq) return
    const pts: BacklogPoint[] = Array.isArray(res?.points) ? res.points : []
    historyData.value = res
    lastFetchedKey = fetchKey
    lastSuccessAt.value = formatDateTimeCST(res?.as_of) || formatDateTimeCST(new Date().toISOString())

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
    if (seq !== reqSeq) return
    errorMsg.value = e?.message || '读取全库积压历史失败'
  } finally {
    if (seq === reqSeq) loading.value = false
  }
}

function selectRange(rng: BacklogRange) {
  if (rangeKey.value === rng) return
  rangeKey.value = rng
  pinnedToLatest.value = true
  void fetchBacklogHistory(true)
}

function setCursor(idx: number) {
  const pts = points.value
  if (!pts.length) return
  const clamped = Math.max(0, Math.min(idx, pts.length - 1))
  cursorIndex.value = clamped
  pinnedToLatest.value = clamped === pts.length - 1
  inspectedEpoch.value = pts[clamped].epoch
}

const selectedPoint = computed<BacklogPoint | null>(() => {
  const pts = points.value
  if (!pts.length) return null
  return pts[Math.max(0, Math.min(cursorIndex.value, pts.length - 1))] || null
})

const PAD_LEFT = 54
const PAD_RIGHT = 14
const PLOT_TOP = 16
const PLOT_BOTTOM = 176

const maxY = computed<number>(() => {
  const pts = points.value
  if (!pts.length) return 10
  let peak = 1
  for (const p of pts) {
    if (p.recheck_works_total > peak) peak = p.recheck_works_total
    if (p.due_recheck_works > peak) peak = p.due_recheck_works
    if (typeof p.planned_due_works === 'number' && p.planned_due_works > peak) peak = p.planned_due_works
    if (typeof p.db_pending_unique === 'number' && p.db_pending_unique > peak) peak = p.db_pending_unique
  }
  const step = peak <= 10 ? 2 : peak <= 100 ? 10 : peak <= 1000 ? 100 : 500
  return Math.ceil(peak / step) * step
})

function pointX(idx: number): number {
  const pts = points.value
  const usable = Math.max(120, chartWidth.value - PAD_LEFT - PAD_RIGHT)
  if (pts.length <= 1) return PAD_LEFT + usable / 2
  const t0 = pts[0].epoch
  const t1 = pts[pts.length - 1].epoch
  if (t1 <= t0) return PAD_LEFT + (usable * idx) / (pts.length - 1)
  return PAD_LEFT + ((pts[idx].epoch - t0) / (t1 - t0)) * usable
}

function pointY(val: number): number {
  return PLOT_BOTTOM - (Math.max(0, val) / maxY.value) * (PLOT_BOTTOM - PLOT_TOP)
}

function buildLinePath(getter: (p: BacklogPoint) => number | null): string {
  const pts = points.value
  const segs: string[] = []
  let openSeg = false
  for (let i = 0; i < pts.length; i++) {
    const p = pts[i]
    const v = getter(p)
    if (v === null || !Number.isFinite(v)) {
      openSeg = false
      continue
    }
    const cx = pointX(i).toFixed(1)
    const cy = pointY(v).toFixed(1)
    if (!openSeg || i === 0 || p.gap_before) {
      segs.push(`M${cx} ${cy}`)
      openSeg = true
    } else {
      segs.push(`L${cx} ${cy}`)
    }
  }
  return segs.join('')
}

const totalPath = computed(() => buildLinePath((p) => p.recheck_works_total))
const duePath = computed(() => buildLinePath((p) => (p.eligible_now_works ?? p.due_recheck_works)))
const runnablePath = computed(() => buildLinePath((p) => (typeof p.runnable_now_works === 'number' ? p.runnable_now_works : null)))
const plannedDuePath = computed(() => buildLinePath((p) => (typeof p.planned_due_works === 'number' ? p.planned_due_works : null)))
const queuePath = computed(() => buildLinePath((p) => p.db_pending_unique))

const yTicks = computed(() => {
  const m = maxY.value
  return [m, Math.round(m * 0.5), 0]
})

const timeTicks = computed(() => {
  const pts = points.value
  if (!pts.length) return []
  if (pts.length === 1) {
    return [{ x: pointX(0), anchor: 'middle' as const, label: (pts[0].time_label || formatDateTimeCST(pts[0].ts_cst)).slice(0, 5) }]
  }
  const count = Math.max(2, Math.min(7, pts.length - 1, Math.floor((chartWidth.value - 80) / 110)))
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

function onChartPointer(e: MouseEvent | PointerEvent) {
  const el = svgRef.value
  const pts = points.value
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
    chartWidth.value = Math.max(260, Math.floor(w))
  }
}

function onVisibilityChange() {
  if (typeof document !== 'undefined' && !document.hidden) {
    void fetchBacklogHistory(false)
  }
}

watch(
  () => props.dashboard?.scheduler?.last_patrol_at,
  (newVal, oldVal) => {
    if (newVal && newVal !== oldVal) {
      void fetchBacklogHistory(false)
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
  void fetchBacklogHistory(true)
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
  <section class="card bt-board" aria-labelledby="bt-heading">
    <div class="bt-row">
      <div class="bt-row-start">
        <h3 id="bt-heading">全库积压趋势（巡检历史）</h3>
        <span v-if="points.length > 0" class="bt-label">
          {{ fmtNum(points.length) }} 次巡检
          <template v-if="historyData?.truncated"> · 已截断至最近 {{ fmtNum(points.length) }} 点</template>
        </span>
        <span v-if="historyData?.delta" class="bt-sub">
          区间变化：待复核{{ fmtDelta(historyData.delta.recheck_works_total) }} · 已到期{{ fmtDelta(historyData.delta.due_recheck_works) }}
        </span>
      </div>
      <div class="bt-switch" role="group" aria-label="全库积压时间范围">
        <button type="button" :aria-pressed="rangeKey === '6h'" @click="selectRange('6h')">近 6 小时</button>
        <button type="button" :aria-pressed="rangeKey === '24h'" @click="selectRange('24h')">近 24 小时</button>
        <button type="button" :aria-pressed="rangeKey === 'available'" @click="selectRange('available')">可用记录</button>
      </div>
    </div>

    <p v-if="errorMsg" class="bt-warn" role="alert">
      全库积压趋势读取失败：{{ errorMsg }}
      <template v-if="lastSuccessAt">（上次成功：{{ lastSuccessAt }}）</template>
      <button type="button" class="bt-link" @click="fetchBacklogHistory(true)">重试读取</button>
    </p>

    <div class="bt-key">
      <span><i style="background: #1d4ed8"></i>待复核总量（部）</span>
      <span><i style="background: #d97706"></i>当前已到期（部）</span>
      <span><i style="background: #0f766e"></i>真实可执行（扣除操作保护 · 旧帧标未知）</span>
      <span><i style="background: #7c3aed"></i>按原计划已到期（虚线 · 缺基线标未知）</span>
      <span><i style="background: #059669"></i>全队列等待去重（部）</span>
    </div>

    <div v-if="selectedPoint" class="bt-values" aria-live="polite">
      <strong>{{ formatDateTimeCST(selectedPoint.ts_cst) }}</strong>
      <span style="color: #1d4ed8;">待复核总量 <b>{{ fmtNum(selectedPoint.recheck_works_total) }}</b> 部</span>
      <span style="color: #b45309;">当前已到期 <b>{{ fmtNum(selectedPoint.eligible_now_works ?? selectedPoint.due_recheck_works) }}</b> 部</span>
      <span style="color: #0f766e;">
        真实可执行
        <b>{{ typeof selectedPoint.runnable_now_works === 'number' ? fmtNum(selectedPoint.runnable_now_works) + ' 部' : '未知' }}</b>
        <template v-if="selectedPoint.runnable_scan_exhaustive === false">（已扫描范围）</template>
      </span>
      <span v-if="typeof selectedPoint.runnable_unassigned_works === 'number'" class="bt-sub">
        可派发未分配 <b>{{ fmtNum(selectedPoint.runnable_unassigned_works) }}</b> 部
      </span>
      <span style="color: #6d28d9;">
        原计划已到期 <b>{{ typeof selectedPoint.planned_due_works === 'number' ? fmtNum(selectedPoint.planned_due_works) + ' 部' : '未知' }}</b>
      </span>
      <span style="color: #047857;">全队列等待 <b>{{ fmtNum(selectedPoint.db_pending_unique) }}</b> 部</span>
      <span v-if="selectedPoint.dispatched !== null" class="bt-sub">本轮派发 {{ fmtNum(selectedPoint.dispatched) }} 项</span>
      <span v-if="selectedPoint.recheck_oldest_overdue_seconds != null" class="bt-sub">
        复核最老 {{ fmtDuration(selectedPoint.recheck_oldest_overdue_seconds) }}
      </span>
      <span v-else-if="selectedPoint.oldest_overdue_seconds !== null" class="bt-sub">
        最早超期 {{ fmtDuration(selectedPoint.oldest_overdue_seconds) }}
      </span>
      <span v-if="selectedPoint.douban_status === 'open'" class="bt-label" style="color: #b91c1c;">豆瓣保护中</span>
      <span v-else-if="selectedPoint.douban_status === 'half_open'" class="bt-label" style="color: #b45309;">豆瓣试探中</span>
      <span v-if="selectedPoint.gap_before" class="bt-label">断采恢复点</span>
    </div>

    <div v-if="points.length > 0" class="bt-chart">
      <svg
        ref="svgRef"
        class="bt-svg"
        :viewBox="`0 0 ${chartWidth} 204`"
        role="img"
        :aria-label="`全库积压趋势，共 ${points.length} 次巡检采样`"
        @pointermove="onChartPointer"
        @click="onChartPointer"
      >
        <g v-for="tv in yTicks" :key="tv">
          <text :x="PAD_LEFT - 8" :y="pointY(tv) + 4" text-anchor="end">{{ fmtNum(tv) }}</text>
          <path stroke="#dbe4ef" :d="`M${PAD_LEFT} ${pointY(tv)}H${chartWidth - PAD_RIGHT}`" />
        </g>

        <path v-if="totalPath" :d="totalPath" stroke="#1d4ed8" fill="none" stroke-width="2.2" stroke-linejoin="round" />
        <path v-if="plannedDuePath" :d="plannedDuePath" stroke="#7c3aed" fill="none" stroke-width="1.8" stroke-dasharray="5,3" stroke-linejoin="round" />
        <path v-if="duePath" :d="duePath" stroke="#d97706" fill="none" stroke-width="2" stroke-linejoin="round" />
        <path v-if="runnablePath" :d="runnablePath" stroke="#0f766e" fill="none" stroke-width="1.9" stroke-dasharray="3,2" stroke-linejoin="round" />
        <path v-if="queuePath" :d="queuePath" stroke="#059669" fill="none" stroke-width="1.8" stroke-linejoin="round" />

        <text
          v-for="(tk, idx) in timeTicks"
          :key="`tk-${idx}`"
          :x="tk.x"
          y="196"
          :text-anchor="tk.anchor"
        >
          {{ tk.label }}
        </text>

        <g v-if="selectedPoint">
          <line
            :x1="pointX(cursorIndex)"
            y1="10"
            :x2="pointX(cursorIndex)"
            :y2="PLOT_BOTTOM"
            stroke="#48668e"
            stroke-dasharray="4,3"
          />
          <circle :cx="pointX(cursorIndex)" :cy="pointY(selectedPoint.recheck_works_total)" r="4" fill="#1d4ed8" stroke="#fff" stroke-width="1.5" />
          <circle :cx="pointX(cursorIndex)" :cy="pointY(selectedPoint.due_recheck_works)" r="3.8" fill="#d97706" stroke="#fff" stroke-width="1.5" />
          <circle
            v-if="selectedPoint.db_pending_unique !== null"
            :cx="pointX(cursorIndex)"
            :cy="pointY(selectedPoint.db_pending_unique)"
            r="3.6"
            fill="#059669"
            stroke="#fff"
            stroke-width="1.5"
          />
        </g>
      </svg>

      <label class="visually-hidden" for="bt-history-slider">拖动滑块按时间查看全库积压巡检记录</label>
      <input
        id="bt-history-slider"
        class="bt-slider"
        type="range"
        min="0"
        :max="Math.max(0, points.length - 1)"
        :value="cursorIndex"
        :aria-valuetext="
          selectedPoint
            ? `${formatDateTimeCST(selectedPoint.ts_cst)} 待复核 ${selectedPoint.recheck_works_total} 部，已到期 ${selectedPoint.due_recheck_works} 部`
            : ''
        "
        @input="setCursor(Number(($event.target as HTMLInputElement).value))"
      />
    </div>
    <div v-else ref="svgRef" class="bt-empty">
      {{ loading ? '正在读取全库积压巡检历史…' : '当前所选时间范围内暂无巡检历史采样点（需启用定时巡检服务后按周期生成）。' }}
    </div>

    <div v-if="points.length > 0" class="bt-row" style="margin-top: 8px;">
      <div class="bt-nav">
        <button type="button" :disabled="cursorIndex <= 0" @click="setCursor(cursorIndex - 1)">上一条</button>
        <button type="button" :disabled="cursorIndex >= points.length - 1" @click="setCursor(points.length - 1)">回到末次</button>
      </div>
      <span class="bt-sub">
        {{ formatDateTimeCST(historyData?.from) }} – {{ formatDateTimeCST(historyData?.to) }}
        （查询时刻 {{ formatDateTimeCST(historyData?.as_of) }}）
      </span>
    </div>

    <p class="bt-note">
      拖动滑块或悬停图表查看各次巡检。蓝线为全库待复核总量，橙线为其中按计划已到期作品，绿线为数据库全队列等待处理的去重作品（含其他导入任务，三项有重叠不可相加）；超过 15 分钟断采自动断开线条不插零。
    </p>
  </section>
</template>

<style scoped>
.bt-board {
  padding: 20px 22px;
  color: var(--text);
  font-size: 14px;
  line-height: 1.6;
  font-variant-numeric: tabular-nums;
}
.bt-board h3 { margin: 0; font-size: 18px; line-height: 1.45; }
.bt-row, .bt-row-start, .bt-key, .bt-values, .bt-nav {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px 14px;
}
.bt-row { justify-content: space-between; }
.bt-sub { font-size: 13px; color: #52667b; }
.bt-label {
  display: inline-flex;
  align-items: center;
  padding: 2px 8px;
  border-radius: 5px;
  font-size: 12px;
  font-weight: 600;
  background: #e8f1ff;
  color: #234fa7;
}
.bt-switch {
  border: 1px solid #dae4ee;
  display: inline-flex;
  padding: 3px;
  background: #f2f6fa;
  border-radius: 8px;
  gap: 2px;
}
.bt-switch button {
  font: inherit;
  border: none;
  background: transparent;
  padding: 4px 11px;
  min-block-size: 28px;
  font-size: 13px;
  color: #52667b;
  border-radius: 5px;
  cursor: pointer;
}
.bt-switch button[aria-pressed='true'] {
  background: #ffffff;
  box-shadow: 0 1px 4px #153f6826;
  color: #1647b8;
  font-weight: 700;
}
.bt-switch button:hover { color: #113b98; background: #e3edff; }
.bt-key { font-size: 12px; color: #52667b; margin: 10px 0 6px; }
.bt-key i { display: inline-block; width: 12px; height: 4px; border-radius: 2px; margin-right: 6px; vertical-align: middle; }
.bt-values { margin: 6px 0 10px; font-size: 13px; min-height: 28px; }
.bt-chart { border-radius: 8px; background: #f8fafc; padding: 8px 10px; }
.bt-svg {
  width: 100%;
  min-width: 0;
  display: block;
  cursor: crosshair;
  touch-action: pan-y;
  font-family: inherit;
  font-size: 12px;
  fill: #53667c;
}
.bt-slider {
  width: 100%;
  margin: 6px 0 0;
  accent-color: #1d4ed8;
  cursor: pointer;
  min-block-size: 28px;
}
.bt-empty {
  border-radius: 8px;
  background: #f8fafc;
  border: 1px dashed #dae4ee;
  padding: 22px 14px;
  text-align: center;
  color: #52667b;
  font-size: 13px;
}
.bt-nav { gap: 6px; }
.bt-nav button {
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
.bt-nav button:disabled { cursor: default; opacity: 0.45; }
.bt-link {
  font: inherit;
  border: 0;
  padding: 2px 6px;
  background: transparent;
  color: #1649b6;
  font-size: 13px;
  font-weight: 600;
  cursor: pointer;
}
.bt-link:hover { text-decoration: underline; }
.bt-warn { color: #92400e; background: #fff7e9; padding: 8px 11px; border-radius: 6px; font-size: 13px; margin: 10px 0 0; }
.bt-note { font-size: 13px; color: #52667b; margin: 10px 0 0; }
.bt-board button:focus-visible,
.bt-board input:focus-visible {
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
@media (max-width: 670px) {
  .bt-board { padding: 14px; }
  .bt-board h3 { font-size: 16px; }
  .bt-switch button { padding: 5px 8px; }
}
</style>

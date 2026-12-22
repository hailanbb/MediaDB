<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { apiDownloadFile, apiFetch, formatDateTimeCST } from '../api'

const props = defineProps<{
  docsEnabled?: boolean | null
  healthLoadFailed?: boolean
}>()

const emit = defineEmits<{
  (e: 'notify', msg: string, kind?: 'ok' | 'error'): void
  (
    e: 'navigate',
    tab: 'dashboard' | 'works' | 'imports' | 'settings',
    filter?: { categoryGroup?: string; subCategory?: string; recheckFilter?: string }
  ): void
  (e: 'retry-health'): void
}>()

const data = ref<any>(null)
const loading = ref(false)
const silentRefreshing = ref(false)
const busyAction = ref('')
const apiGuideDialogRef = ref<HTMLDialogElement | null>(null)
const copiedSnippetKey = ref('')
const downloadingApiDoc = ref<'' | 'markdown' | 'proto'>('')
let pollTimer: number | undefined
let pollTick = 0

const apiBaseUrl = computed(() => {
  if (typeof window !== 'undefined' && window.location?.origin) {
    return `${window.location.origin}/api/v1`
  }
  return 'http://127.0.0.1:5217/api/v1'
})

const siteOrigin = computed(() => {
  if (typeof window !== 'undefined' && window.location?.origin) {
    return window.location.origin
  }
  return 'http://127.0.0.1:5217'
})

const API_V1_ENDPOINTS = [
  {
    method: 'GET',
    path: '/api/v1/works/{media_type}/{tmdb_id}',
    params: 'media_type=tv|movie；include=seasons,episodes,cast,episode_groups；regular_only=false；auto_fetch=true',
    desc: '获取单部作品完整权威资料（含多源融合标题、分级、本地持久化海报、演职员、单季播期裁决与逐集时间表）；本地未收录且 auto_fetch=true 时实时拉取 TMDB 秒级建档并异步补齐豆瓣/Bangumi/NeoDB。',
  },
  {
    method: 'GET',
    path: '/api/v1/works/tv/{tmdb_id}/seasons/{season_number}',
    params: 'regular_only=true|false；auto_fetch=true|false',
    desc: '获取指定剧集单季的总集数裁决结论（双源一致 / MediaFlow PT 印证 / 分歧暂定）、已播正片数、下集精确播出时间（东八区）与分集明细。',
  },
  {
    method: 'POST',
    path: '/api/v1/works/batch-summary',
    params: 'JSON: { "media_type": "tv", "tmdb_ids": [1399, ...], "compact": true }（单次 ≤500 部）',
    desc: 'MediaFlow 高频批量播期巡检专用：纯列投影读取物化统计列，免 JOIN 分集表毫秒级返回在册作品状态、各季总集数与缺失 ID 清单。',
  },
  {
    method: 'GET',
    path: '/api/v1/changes',
    params: 'since_seq=0；limit=200（1~1000）',
    desc: '严格单调递增游标增量变更流（含 upsert / deleted 事件、next_seq、latest_seq 及 cursor_expired 过期检测），下游定时轮询即可零漏单同步。',
  },
  {
    method: 'GET',
    path: '/api/v1/search',
    params: 'q=关键词；media_type；category_group；sub_category；year；country；sort_by；page；page_size',
    desc: '本地多语种检索：支持简繁体、原语种名、英文译名、别名、全拼/拼音首字母、导演/演员/角色名、外部 ID 或精确 tmdb_id。',
  },
  {
    method: 'GET',
    path: '/api/v1/lookup/external',
    params: 'source=douban|imdb|neodb|bangumi；external_id=平台条目ID',
    desc: '按外部权威平台 ID 反查本地对应的 TMDB 作品 ID、媒体类型、匹配季号与置信度。',
  },
  {
    method: 'POST / GET',
    path: '/api/v1/ingest/batch · /api/v1/ingest/jobs/{job_id}',
    params: 'POST JSON: { "media_type": "tv", "tmdb_ids": [...], "priority": "high" }（单次 ≤2000 部）',
    desc: '批量异步预入库投递（供网盘/媒体库扫描批量建档）及任务实时进度、成功/部分完成/失败明细查询。',
  },
]

function openApiGuideDialog() {
  apiGuideDialogRef.value?.showModal()
}

function closeApiGuideDialog() {
  apiGuideDialogRef.value?.close()
}

function onApiGuideBackdropClick(ev: MouseEvent) {
  if (ev.target === apiGuideDialogRef.value) {
    closeApiGuideDialog()
  }
}

function goApiKeySettings() {
  closeApiGuideDialog()
  emit('navigate', 'settings')
}

async function downloadApiDoc(format: 'markdown' | 'proto') {
  downloadingApiDoc.value = format
  const filename = format === 'markdown' ? 'mediadb-api-v1.md' : 'mediadb_v1.proto'
  const query = `?base_url=${encodeURIComponent(siteOrigin.value)}`
  try {
    await apiDownloadFile(`/api/admin/api-docs/${format}${query}`, filename)
    emit('notify', `已下载 ${filename}`)
  } catch (e: any) {
    emit('notify', e.message || `下载 ${filename} 失败`, 'error')
  } finally {
    downloadingApiDoc.value = ''
  }
}

async function copyCurlSnippet(key: string, text: string) {
  try {
    await navigator.clipboard.writeText(text)
    copiedSnippetKey.value = key
    window.setTimeout(() => {
      if (copiedSnippetKey.value === key) copiedSnippetKey.value = ''
    }, 2000)
  } catch {
    emit('notify', '浏览器未授予剪贴板权限，请手动选中代码块复制', 'error')
  }
}

const effectiveDocsEnabled = computed<boolean | null>(() => {
  if (typeof data.value?.docs_enabled === 'boolean') return data.value.docs_enabled
  if (typeof props.docsEnabled === 'boolean') return props.docsEnabled
  return null
})

function formatDurationZh(seconds: number): string {
  const s = Math.max(0, Math.trunc(seconds || 0))
  if (s < 60) return `${s}秒`
  if (s < 3600) return `${Math.floor(s / 60)}分钟`
  const h = Math.floor(s / 3600)
  const m = Math.floor((s % 3600) / 60)
  return m > 0 ? `${h}小时${m}分` : `${h}小时`
}

function goWorks(categoryGroup = '', subCategory = '', recheckFilter = '') {
  emit('navigate', 'works', { categoryGroup, subCategory, recheckFilter })
}

const activeBatchPercent = computed(() => {
  const total = Number(data.value?.queue?.active_jobs_total || 0)
  const done = Number(data.value?.queue?.active_jobs_processed || 0)
  if (total <= 0) return 0
  return Math.min(100, Math.round((done * 100) / total))
})

const hasActiveProcessing = computed(() => {
  const q = data.value?.queue
  if (!q) return false
  return Number(q.db_pending_unique_works || 0) > 0 || Number(q.db_claimed_items || 0) > 0
})

const SOURCE_NAMES: Record<string, string> = {
  tmdb: 'TMDB',
  douban: '豆瓣',
  bangumi: 'Bangumi',
  neodb: 'NeoDB',
}

async function loadDashboard(silent = false, forceRefresh = false) {
  if (silent && (loading.value || silentRefreshing.value)) return
  if (!silent) loading.value = true
  else silentRefreshing.value = true
  try {
    const qs = forceRefresh ? '?refresh=1' : ''
    data.value = await apiFetch(`/api/admin/dashboard${qs}`)
  } catch (e: any) {
    if (!silent) emit('notify', e.message, 'error')
  } finally {
    if (!silent) loading.value = false
    else silentRefreshing.value = false
  }
}

async function handleLoadDemo() {
  busyAction.value = 'demo'
  try {
    const res = await apiFetch('/api/admin/demo/load', { method: 'POST' })
    emit('notify', res.message || '已载入演示样本', 'ok')
    await loadDashboard()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    busyAction.value = ''
  }
}

async function handleClearDemo() {
  busyAction.value = 'clear-demo'
  try {
    const res = await apiFetch('/api/admin/demo/clear', { method: 'DELETE' })
    emit('notify', `已清除 ${res.removed} 部演示样本`, 'ok')
    await loadDashboard()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    busyAction.value = ''
  }
}

async function resetCircuit(source: string) {
  try {
    await apiFetch(`/api/admin/sources/${source}/reset-circuit`, { method: 'POST' })
    emit('notify', `已重置 ${source} 熔断器`, 'ok')
    await loadDashboard()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function runPatrolNow() {
  busyAction.value = 'patrol'
  try {
    const res = await apiFetch('/api/admin/scheduler/run-now', { method: 'POST' })
    emit('notify', `自动巡检完成，本次派发 ${res.dispatched ?? 0} 条更新/自愈复核任务`, 'ok')
    await loadDashboard()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    busyAction.value = ''
  }
}

onMounted(() => {
  void loadDashboard()
  // 活跃处理时每 8s 刷新，空闲期每 32s 低频刷新，防止错过新一轮巡检；全程由 silentRefreshing 防并发重叠
  pollTimer = window.setInterval(() => {
    pollTick += 1
    if (loading.value || silentRefreshing.value) return
    if (hasActiveProcessing.value || pollTick % 4 === 0) {
      void loadDashboard(true)
    }
  }, 8000)
})

onBeforeUnmount(() => {
  if (pollTimer) {
    window.clearInterval(pollTimer)
    pollTimer = undefined
  }
})
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2>平台运行总览</h2>
        <span class="muted">全自动免人工审核运行中 · TMDB + 豆瓣双源一致直通 · 分歧自动调 MediaFlow PT 印证与周期自愈</span>
      </div>
      <div class="row">
        <button
          v-if="data && data.counts.demo_count > 0"
          type="button"
          class="btn btn-danger"
          :disabled="busyAction === 'clear-demo'"
          @click="handleClearDemo"
        >
          清除 {{ data.counts.demo_count }} 部演示样本
        </button>
        <button
          type="button"
          class="btn"
          @click="openApiGuideDialog"
        >
          API 文档说明
        </button>
        <a
          v-if="effectiveDocsEnabled === true"
          class="btn"
          href="/docs"
          target="_blank"
          rel="noopener"
        >
          在线调试 (/docs) ↗
        </a>
        <button
          v-else-if="props.healthLoadFailed"
          type="button"
          class="btn"
          @click="emit('retry-health')"
        >
          重试检测状态
        </button>
        <button type="button" class="btn" :disabled="loading" @click="loadDashboard(false, true)">刷新数据</button>
      </div>
    </div>

    <div v-if="data && !data.tmdb_configured" class="card" style="border-color: #f59e0b; background: #fffbeb;">
      <div class="row" style="justify-content: space-between;">
        <div>
          <strong>尚未配置 TMDB API Key</strong>
          <div class="muted">
            请前往「系统与数据源设置」填写 TMDB Key 后抓取真实作品；你也可以直接点击右侧「载入全品类演示样本」预览电影/电视剧/动漫剧分类与豆瓣风作品详情页。
          </div>
        </div>
        <div class="row">
          <button type="button" class="btn btn-primary" @click="emit('navigate', 'settings')">去配置数据源</button>
          <button type="button" class="btn" :disabled="busyAction === 'demo'" @click="handleLoadDemo">载入全品类演示样本</button>
        </div>
      </div>
    </div>

    <!-- 一级分类（电影 / 电视剧 / 动漫剧）+ 二级子分类收录矩阵看板 -->
    <div v-if="data" class="grid-3">
      <div
        v-for="catKey in ['movie', 'tv', 'anime']"
        :key="catKey"
        class="cat-board-card"
      >
        <div class="cat-board-head" @click="goWorks(catKey, '')">
          <div>
            <div class="cat-board-title">{{ data.category_breakdown[catKey]?.label }}</div>
            <div class="muted">点击查看该分类全部收录 →</div>
          </div>
          <div class="cat-board-total">{{ data.category_breakdown[catKey]?.total ?? 0 }}</div>
        </div>

        <div class="sub-pill-grid">
          <button
            type="button"
            class="sub-pill"
            @click="goWorks(catKey, '')"
          >
            <span>全部</span>
            <span class="sub-pill-cnt">{{ data.category_breakdown[catKey]?.total ?? 0 }}</span>
          </button>
          <button
            v-for="sub in data.category_breakdown[catKey]?.sub_categories || []"
            :key="sub.name"
            type="button"
            class="sub-pill"
            @click="goWorks(catKey, sub.name)"
          >
            <span>{{ sub.name }}</span>
            <span class="sub-pill-cnt">{{ sub.count }}</span>
          </button>
        </div>
      </div>
    </div>

    <!-- 核心运行指标 -->
    <div v-if="data" class="grid-4">
      <div class="stat-card" style="cursor: pointer;" @click="goWorks('', '')">
        <div class="stat-label">全库作品总计</div>
        <div class="stat-value">{{ data.counts.works_total }}</div>
        <div class="muted">电影 {{ data.counts.movie_count }} · 电视剧 {{ data.counts.tv_count }} · 动漫 {{ data.counts.anime_count }}</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">剧集正片季 / 正片集规模</div>
        <div class="stat-value">
          {{ data.counts.regular_seasons_total ?? data.counts.seasons_total }} /
          {{ data.counts.regular_episodes_total ?? data.counts.episodes_total }}
        </div>
        <div class="muted">
          在播正片季：<strong>{{ data.counts.airing_regular_seasons ?? data.counts.airing_seasons }}</strong>
          · 另含 S00 特典 {{ data.counts.special_seasons_total ?? 0 }} 季 / 非正片 {{ data.counts.non_regular_episodes_total ?? 0 }} 集
          （按 TMDB 百科全季收录，非本地文件数）
        </div>
      </div>
      <div class="stat-card">
        <div class="stat-label">本地持久化海报存储</div>
        <div class="stat-value">
          <template v-if="data.storage.scanning && !data.storage.checked_at">后台盘点中…</template>
          <template v-else>{{ data.storage.posters_count }} 张</template>
        </div>
        <div class="muted">
          <template v-if="data.storage.scanning && !data.storage.checked_at">
            冷启动后台异步扫描海报目录，不阻塞总览加载
          </template>
          <template v-else>
            作品海报 {{ data.storage.work_posters_count }} · 演职员海报 {{ data.storage.people_posters_count }}（{{ data.storage.posters_mb }} MB）
          </template>
        </div>
      </div>
      <div
        class="stat-card"
        style="cursor: pointer;"
        title="点击查看所有待周期自愈复核的作品明细"
        @click="goWorks('', '', 'needs_recheck')"
      >
        <div class="stat-label">待周期自愈复核作品</div>
        <div class="stat-value" :style="{ color: (data.adjudication_healing?.recheck_works_total ?? data.counts.recheck_count) > 0 ? 'var(--warn, #d97706)' : 'var(--ok)' }">
          {{ data.adjudication_healing?.recheck_works_total ?? data.counts.recheck_count }} 部待复核
        </div>
        <div class="muted">
          <template v-if="data.adjudication_healing?.recheck_stages">
            执行中 {{ data.adjudication_healing.recheck_stages.running }} ·
            排队 {{ data.adjudication_healing.recheck_stages.queued }} ·
            已到期 {{ data.adjudication_healing.recheck_stages.due }} ·
            未到期 {{ data.adjudication_healing.recheck_stages.future }} · 点击查看明细 →
          </template>
          <template v-else>
            MediaFlow PT 印证：{{ data.mediaflow_enabled ? '已启用联动' : '未配置（按权威源+周期重抓自愈）' }}
          </template>
        </div>
      </div>
    </div>

    <div v-if="data" class="card">
      <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
        <h3 style="margin: 0;">数据处理进度、异步采集队列与定时巡检</h3>
        <div class="row">
          <button type="button" class="btn btn-sm" @click="emit('navigate', 'imports')">
            查看导入与同步任务明细 →
          </button>
          <button type="button" class="btn btn-sm" :disabled="busyAction === 'patrol'" @click="runPatrolNow">
            {{ busyAction === 'patrol' ? '巡检调度中...' : '立即触发到期追更 / 自愈巡检' }}
          </button>
        </div>
      </div>
      <div class="row" style="gap: 18px; margin-bottom: 10px;">
        <span>
          Worker 状态：
          <span :class="['badge', data.queue.running ? 'badge-ok' : 'badge-warn']">
            {{ data.queue.running ? '运行中' : '未启动 / 离线' }}
          </span>
        </span>
        <span>Worker 协程：<strong>{{ data.queue.worker_count }}</strong></span>
        <span>正在抓取：<strong>{{ data.queue.db_claimed_items ?? data.queue.in_flight_count ?? 0 }}</strong> 部</span>
        <span>待处理队列（去重）：<strong>{{ data.queue.db_pending_unique_works ?? 0 }}</strong> 部</span>
        <span>累计完成 / 失败：<strong>{{ data.queue.stats.completed }} / {{ data.queue.stats.failed }}</strong></span>
      </div>

      <div
        v-if="(data.queue.active_jobs_count || 0) > 0"
        style="background: var(--surface-muted); border: 1px solid var(--border); border-radius: 6px; padding: 10px 12px; margin-bottom: 8px;"
      >
        <div class="row" style="justify-content: space-between; margin-bottom: 6px; font-size: 13px; flex-wrap: wrap; gap: 6px;">
          <div class="row" style="gap: 6px; flex-wrap: wrap;">
            <strong>活跃导入/同步批次（{{ data.queue.active_jobs_count }} 个）</strong>
            <span class="muted">
              活跃条数 {{ data.queue.active_jobs_processed }} / {{ data.queue.active_jobs_total }}
              <template v-if="data.queue.active_jobs_unique_works">（去重 {{ data.queue.active_jobs_unique_works }} 部）</template>
            </span>
            <span class="badge badge-ok" title="当前活跃批次内所有启用数据源均采集融合无报错的条数">
              本次成功 {{ data.queue.active_jobs_success || 0 }}
            </span>
            <span
              class="badge badge-warn"
              title="TMDB 核心资料通常已入库可用，但部分辅助源（如豆瓣限流冷却或个别分季）暂未补全，已排入后续周期复核"
            >
              部分完成 {{ data.queue.active_jobs_partial || 0 }}
            </span>
            <span
              class="badge badge-danger"
              title="本轮采集失败（如 TMDB 404 或重试耗尽），请前往「批量导入与同步」分页查看具体条目与错误"
            >
              本次失败 {{ data.queue.active_jobs_failed || 0 }}
            </span>
            <span v-if="data.queue.active_jobs_skipped" class="badge badge-muted">
              已跳过/取消 {{ data.queue.active_jobs_skipped }}
            </span>
          </div>
          <strong class="mono">{{ activeBatchPercent }}%</strong>
        </div>
        <div class="job-progress-track">
          <div class="job-progress-fill" :style="{ width: `${activeBatchPercent}%` }"></div>
        </div>
      </div>

      <div
        v-if="data.adjudication_healing"
        style="background: var(--surface-muted); border: 1px solid var(--border); border-radius: 6px; padding: 10px 12px; margin-bottom: 8px; font-size: 13px;"
      >
        <div class="row" style="justify-content: space-between; margin-bottom: 6px; flex-wrap: wrap; gap: 6px;">
          <strong>全自动裁决与周期自愈态势</strong>
          <div class="row" style="gap: 8px; flex-wrap: wrap;">
            <span v-if="data.adjudication_healing.oldest_overdue_recheck_at" class="badge badge-warn">
              最早逾期：{{ formatDateTimeCST(data.adjudication_healing.oldest_overdue_recheck_at) }}
              （已等 {{ formatDurationZh(data.adjudication_healing.oldest_overdue_recheck_seconds) }}）
            </span>
            <span class="muted">
              下个未来计划：{{ formatDateTimeCST(data.adjudication_healing.next_future_recheck_at) || '当前无未来计划' }}
            </span>
            <button type="button" class="btn btn-sm" @click="goWorks('', '', 'needs_recheck')">查看待复核明细 →</button>
            <button type="button" class="btn btn-sm" @click="emit('navigate', 'settings')">调整巡检周期</button>
          </div>
        </div>
        <div class="row" style="gap: 14px; margin-bottom: 5px; flex-wrap: wrap;">
          <span>双源一致直通：<strong>{{ data.adjudication_healing.dual_consensus_seasons }}</strong> 季</span>
          <span>MediaFlow PT 确认：<strong>{{ data.adjudication_healing.pt_verified_seasons }}</strong> 季</span>
          <span>单权威源采纳：<strong>{{ data.adjudication_healing.single_authority_seasons }}</strong> 季</span>
          <span>分歧/PT暂定待复核：<strong>{{ data.adjudication_healing.pending_recheck_seasons }}</strong> 季</span>
          <span v-if="data.adjudication_healing.manual_locked_seasons">手工锁定：<strong>{{ data.adjudication_healing.manual_locked_seasons }}</strong> 季</span>
        </div>
        <div v-if="data.adjudication_healing.recheck_stages" class="muted" style="margin-bottom: 4px;">
          待复核作品生命周期（共 <strong>{{ data.adjudication_healing.recheck_works_total }}</strong> 部，按作品去重）：
          执行中 <strong>{{ data.adjudication_healing.recheck_stages.running }}</strong> ·
          排队中 <strong>{{ data.adjudication_healing.recheck_stages.queued }}</strong> ·
          退避等待 <strong>{{ data.adjudication_healing.recheck_stages.backoff }}</strong> ·
          已到期待派发 <strong>{{ data.adjudication_healing.recheck_stages.due }}</strong> ·
          未到期 <strong>{{ data.adjudication_healing.recheck_stages.future }}</strong>
          <template v-if="data.adjudication_healing.recheck_stages.unscheduled"> · 未排期 <strong>{{ data.adjudication_healing.recheck_stages.unscheduled }}</strong></template>
          <template v-if="data.adjudication_healing.recheck_expired_lease_works"> · <span style="color: var(--danger);">待回收过期租约 {{ data.adjudication_healing.recheck_expired_lease_works }}</span></template>
        </div>
        <div v-if="data.adjudication_healing.recheck_reasons && data.adjudication_healing.recheck_works_total > 0" class="muted" style="margin-bottom: 4px;">
          复核原因分布（基于结构化缺口台账，可与明细对账）：
          外部源冷却/异常 <strong>{{ data.adjudication_healing.recheck_reasons.source_cooldown_or_error || 0 }}</strong> ·
          集数分歧 <strong>{{ data.adjudication_healing.recheck_reasons.episode_dispute || 0 }}</strong> ·
          置信度/缺季 <strong>{{ data.adjudication_healing.recheck_reasons.low_confidence_or_season_gap || 0 }}</strong>
          <template v-if="data.adjudication_healing.recheck_reasons.subresource_gap"> · 子资源缺口 <strong>{{ data.adjudication_healing.recheck_reasons.subresource_gap }}</strong></template>
          <template v-if="data.adjudication_healing.recheck_reasons.accepted_pending"> · NeoDB处理中 <strong>{{ data.adjudication_healing.recheck_reasons.accepted_pending }}</strong></template>
          <template v-if="data.adjudication_healing.recheck_reasons.paused_disabled_source"> · 已暂停禁用源 <strong>{{ data.adjudication_healing.recheck_reasons.paused_disabled_source }}</strong></template>
          <template v-if="data.adjudication_healing.recheck_reasons.legacy_unknown"> · 历史待确认 <strong>{{ data.adjudication_healing.recheck_reasons.legacy_unknown }}</strong></template>
        </div>
        <div v-if="data.adjudication_healing.net_healing_today" class="muted" style="margin-bottom: 4px;">
          今日净消化（北京时间 {{ data.adjudication_healing.net_healing_today.day_cst }}）：
          真实恢复作品（去重）<strong>{{ data.adjudication_healing.net_healing_today.recovered_works_count || 0 }}</strong> 部 ·
          真实关闭缺口 <strong>{{ data.adjudication_healing.net_healing_today.resolved_gaps || 0 }}</strong> /
          新增重开 <strong>{{ data.adjudication_healing.net_healing_today.opened_gaps || 0 }}</strong> ·
          当前开放缺口 <strong>{{ data.adjudication_healing.open_gaps_total ?? 0 }}</strong>
          <template v-if="data.adjudication_healing.paused_gaps_total"> · 暂停 <strong>{{ data.adjudication_healing.paused_gaps_total }}</strong></template>
        </div>
        <div class="muted">
          系统补齐任务（含实时建档 / 常规追更 / 热门榜 / 自愈重抓，非去重恢复数）：执行中 <strong>{{ data.adjudication_healing.healing_running }}</strong>
          / 排队中 <strong>{{ data.adjudication_healing.healing_pending }}</strong>
          · 累计执行 <strong>{{ data.adjudication_healing.healing_completed }}</strong> 次
          <template v-if="data.scheduler?.gaps_resolved_per_100_requests !== null && data.scheduler?.gaps_resolved_per_100_requests !== undefined">
            · 每百次请求解决缺口 <strong>{{ data.scheduler.gaps_resolved_per_100_requests }}</strong>
          </template>
          <template v-if="!data.scheduler?.scheduler_online"> · <span style="color: var(--danger);">调度器离线，到期任务暂不自动派发</span></template>
        </div>
      </div>

      <div class="muted">
        快照时间：{{ formatDateTimeCST(data.snapshot_generated_at) || '-' }}
        · 缓存后端：{{ data.cache.backend }}（条目 {{ data.cache.entries }}，命中 {{ data.cache.hits }} / 未命中 {{ data.cache.misses }}）
        · 上次自动巡检：{{ formatDateTimeCST(data.scheduler.last_patrol_at) || '等待首次调度' }}
        <template v-if="data.weekly_logs?.current_week">
          · 本周系统日志归档：<code class="mono">{{ data.weekly_logs.current_week }}</code>
        </template>
      </div>
    </div>

    <div v-if="data" class="card">
      <div class="row" style="justify-content: space-between; margin-bottom: 8px;">
        <h3 style="margin: 0;">四大核心数据源限流、实测速率与风控健康看板</h3>
        <span v-if="data.queue?.telemetry_incomplete" class="badge badge-warn">
          独立 Worker 心跳失联，实测速率数据不完整
        </span>
      </div>
      <div tabindex="0" role="region" aria-label="四大核心数据源健康状态表" class="table-wrapper">
        <table>
          <thead>
            <tr>
              <th scope="col">数据源</th>
              <th scope="col">熔断器状态</th>
              <th scope="col">配置上限</th>
              <th scope="col">实测平均速率 / 耗时</th>
              <th scope="col">累计请求 / 失败</th>
              <th scope="col">风控熔断 / 跳过</th>
              <th scope="col">当前异常与最近风控记录</th>
              <th scope="col">操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(st, src) in data.sources_health" :key="src">
              <td>
                <strong>{{ SOURCE_NAMES[String(src)] || src }}</strong>
                <span class="muted mono">({{ src }})</span>
                <div v-if="String(src) === 'douban' && (st.channel_stats?.frodo_ok || st.channel_stats?.web_fallback_ok)" class="muted" style="font-size: 11px;">
                  移动 {{ st.channel_stats?.frodo_ok || 0 }} · 网页 {{ st.channel_stats?.web_fallback_ok || 0 }}
                </div>
              </td>
              <td>
                <span :class="['badge', st.status === 'closed' ? 'badge-ok' : st.status === 'open' ? 'badge-danger' : 'badge-warn']">
                  {{ st.status === 'closed' ? '正常' : st.status === 'open' ? `熔断保护 (${st.retry_after_seconds}s)` : '半开探测' }}
                </span>
              </td>
              <td class="mono">{{ st.rate_per_sec }} req/s<div class="muted" style="font-size: 11px;">抖动 ≤{{ st.jitter_max_sec }}s</div></td>
              <td class="mono">
                <template v-if="st.telemetry_incomplete">
                  <span class="badge badge-warn">数据不完整</span>
                </template>
                <template v-else>
                  <div>{{ Number(st.actual_rps_1m || 0).toFixed(2) }} req/s <span class="muted">({{ st.actual_rpm_1m || 0 }}/分)</span></div>
                  <div class="muted" style="font-size: 11px;">
                    5分均值 {{ st.actual_rpm_5m || 0 }}/分 · 成功耗时
                    {{ st.avg_latency_ms !== null && st.avg_latency_ms !== undefined ? `${st.avg_latency_ms}ms` : '—' }}
                    <template v-if="st.p95_latency_ms_5m !== null && st.p95_latency_ms_5m !== undefined">
                      (P95 {{ st.p95_latency_ms_5m }}ms)
                    </template>
                  </div>
                </template>
              </td>
              <td class="mono">
                {{ st.total_requests }} / {{ st.total_failures }}
                <div v-if="st.today_requests" class="muted" style="font-size: 11px;">今日 {{ st.today_requests }}</div>
              </td>
              <td class="mono">
                <div title="保护跳过为限流/熔断拦截动作，不计入实际出站 HTTP 次数">
                  熔断 {{ st.cooldown_triggers || 0 }} 次 · 保护跳过 {{ st.blocked_skips || 0 }}
                </div>
                <div class="muted" style="font-size: 11px;">
                  403/418: {{ st.http_403_418_count || 0 }} · 风控拦截: {{ st.risk_block_count || 0 }} · 429: {{ st.http_429_count || 0 }}
                  <template v-if="st.timeout_count"> · 超时: {{ st.timeout_count }}</template>
                </div>
              </td>
              <td class="muted" style="max-width: 260px;">
                <div v-if="st.last_error" style="color: var(--danger);">{{ st.last_error }}</div>
                <div v-if="st.last_risk_error" style="font-size: 11px;">
                  最近风控({{ formatDateTimeCST(st.last_risk_at) || '-' }})：{{ st.last_risk_error }}
                </div>
                <span v-if="!st.last_error && !st.last_risk_error">暂无异常</span>
              </td>
              <td>
                <button v-if="st.status !== 'closed'" type="button" class="btn btn-sm" @click="resetCircuit(String(src))">
                  重置熔断
                </button>
                <button v-else-if="st.last_error" type="button" class="btn btn-sm" @click="resetCircuit(String(src))">
                  清除错误
                </button>
                <span v-else class="muted">运行正常</span>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <!-- REST API 文档说明原生模态框（内置完整中文接入指南，免开启公网 Swagger 即可查阅全部接口） -->
    <dialog
      ref="apiGuideDialogRef"
      v-bind="{ closedby: 'any' }"
      class="api-guide-dialog"
      aria-labelledby="api-guide-title"
      @click="onApiGuideBackdropClick"
    >
      <div class="api-guide-inner">
        <div class="api-guide-header">
          <div>
            <h3 id="api-guide-title" style="margin: 0;">MediaDB 对外 REST API 接入指南 (v1)</h3>
            <div class="muted" style="font-size: 12px; margin-top: 4px;">
              面向 MediaFlow、MoviePilot、Emby 插件及自动化脚本的高并发只读聚合与增量同步契约
            </div>
          </div>
          <div class="row" style="gap: 8px; flex-wrap: wrap;">
            <button
              type="button"
              class="btn btn-sm"
              :disabled="downloadingApiDoc !== ''"
              @click="downloadApiDoc('markdown')"
            >
              {{ downloadingApiDoc === 'markdown' ? '导出 MD 中...' : '下载 MD' }}
            </button>
            <button
              type="button"
              class="btn btn-sm"
              :disabled="downloadingApiDoc !== ''"
              @click="downloadApiDoc('proto')"
            >
              {{ downloadingApiDoc === 'proto' ? '导出 Proto 中...' : '下载 Proto 定义' }}
            </button>
            <button type="button" class="btn btn-sm" @click="goApiKeySettings">管理 API Key</button>
            <a
              v-if="effectiveDocsEnabled === true"
              class="btn btn-primary btn-sm"
              href="/docs"
              target="_blank"
              rel="noopener"
            >
              打开 Swagger /docs ↗
            </a>
            <button type="button" class="btn btn-sm" @click="closeApiGuideDialog">关闭</button>
          </div>
        </div>

        <div class="api-guide-body">
          <!-- 在线 Swagger 开关状态提示 -->
          <div class="api-guide-banner" :class="{ 'is-open': effectiveDocsEnabled === true }">
            <template v-if="effectiveDocsEnabled === true">
              <strong>当前交互式 OpenAPI 调试页（<code>/docs</code> · <code>/openapi.json</code>）处于开启状态。</strong>
              <span>可直接点击右上角「打开 Swagger /docs」在线发起测试请求；若部署在公网环境，调试完毕后建议关闭以收敛暴露面。</span>
            </template>
            <template v-else>
              <strong>安全默认：公开 Swagger 页面（<code>/docs</code> · <code>/redoc</code> · <code>/openapi.json</code>）当前已关闭，不影响任何 <code>/api/v1/*</code> 接口正常调用。</strong>
              <span>
                本弹窗已内置完整接口定义与示例；若内网联调确需临时打开交互式 Swagger，可在 Ubuntu 服务器执行
                <code class="mono">./mediadb.sh</code> → 菜单 <code class="mono">3</code> 将
                <code class="mono">MEDIADB_ENABLE_DOCS</code> 改为 <code class="mono">true</code>。
              </span>
            </template>
          </div>

          <!-- 1. 鉴权与全局规范 -->
          <section class="api-guide-section">
            <h4>一、接口地址、鉴权方式与时间/海报约定</h4>
            <div class="api-kv-grid">
              <div>
                <span class="muted">基础前缀：</span>
                <code class="mono">{{ apiBaseUrl }}</code>
              </div>
              <div>
                <span class="muted">时区口径：</span>
                <span>所有日期与精确播出时刻统一返回东八区（<code>+08:00</code> / <code>Asia/Shanghai</code>）</span>
              </div>
              <div style="grid-column: 1 / -1;">
                <span class="muted">API Key 传递（三选一，推荐请求头）：</span>
                <div class="row" style="gap: 8px; flex-wrap: wrap; margin-top: 4px;">
                  <code class="mono">X-API-Key: &lt;YOUR_API_KEY&gt;</code>
                  <code class="mono">Authorization: Bearer &lt;YOUR_API_KEY&gt;</code>
                  <code class="mono">?api_key=&lt;YOUR_API_KEY&gt;</code>
                </div>
              </div>
              <div style="grid-column: 1 / -1;">
                <span class="muted">海报直连：</span>
                <span>
                  <code>/api/v1/*</code> 返回的 <code>poster_url</code> 与演职员 <code>avatar_url</code> 均为拼接了
                  <code>MEDIADB_PUBLIC_BASE_URL</code> 的本地持久化绝对 URL，下游可直接缓存或渲染，零外链防盗链风险。
                </span>
              </div>
            </div>
          </section>

          <!-- 2. 核心接口速查表 -->
          <section class="api-guide-section">
            <h4>二、<code>/api/v1</code> 核心业务接口一览</h4>
            <div tabindex="0" role="region" aria-label="REST API v1 接口列表" class="table-wrapper">
              <table>
                <thead>
                  <tr>
                    <th scope="col" style="width: 96px;">方法</th>
                    <th scope="col" style="width: 260px;">路径</th>
                    <th scope="col" style="width: 240px;">主要参数 / 请求体</th>
                    <th scope="col">功能与返回说明</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="ep in API_V1_ENDPOINTS" :key="ep.path">
                    <td><span class="badge badge-info mono">{{ ep.method }}</span></td>
                    <td class="mono" style="font-size: 12px; word-break: break-all;"><strong>{{ ep.path }}</strong></td>
                    <td class="mono muted" style="font-size: 11px;">{{ ep.params }}</td>
                    <td style="font-size: 12px;">{{ ep.desc }}</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </section>

          <!-- 3. 实战调用示例 -->
          <section class="api-guide-section">
            <h4>三、常用 curl 调用示例</h4>

            <div class="api-snippet-block">
              <div class="row" style="justify-content: space-between; margin-bottom: 4px;">
                <strong>1. 查询单部剧集完整资料（含单季裁决、分集与演职员，未入库自动实时建档）</strong>
                <button
                  type="button"
                  class="btn btn-sm"
                  @click="copyCurlSnippet('detail', `curl -sS -H &quot;X-API-Key: YOUR_API_KEY&quot; &quot;${apiBaseUrl}/works/tv/1399?include=seasons,episodes,cast&amp;regular_only=true&quot;`)"
                >
                  {{ copiedSnippetKey === 'detail' ? '已复制' : '复制命令' }}
                </button>
              </div>
              <pre class="wd-json-pre" role="region" aria-label="单作详情查询示例" tabindex="0"><code>curl -sS -H "X-API-Key: YOUR_API_KEY" \
  "{{ apiBaseUrl }}/works/tv/1399?include=seasons,episodes,cast&amp;regular_only=true"</code></pre>
            </div>

            <div class="api-snippet-block">
              <div class="row" style="justify-content: space-between; margin-bottom: 4px;">
                <strong>2. MediaFlow 批量查询作品播期与总集数裁决摘要（单次最多 500 部）</strong>
                <button
                  type="button"
                  class="btn btn-sm"
                  @click="copyCurlSnippet('batch', `curl -sS -X POST &quot;${apiBaseUrl}/works/batch-summary&quot; -H &quot;X-API-Key: YOUR_API_KEY&quot; -H &quot;Content-Type: application/json&quot; -d '{&quot;media_type&quot;:&quot;tv&quot;,&quot;tmdb_ids&quot;:[1399,94997],&quot;compact&quot;:true}'`)"
                >
                  {{ copiedSnippetKey === 'batch' ? '已复制' : '复制命令' }}
                </button>
              </div>
              <pre class="wd-json-pre" role="region" aria-label="批量播期摘要查询示例" tabindex="0"><code>curl -sS -X POST "{{ apiBaseUrl }}/works/batch-summary" \
  -H "X-API-Key: YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"media_type":"tv","tmdb_ids":[1399,94997],"compact":true}'</code></pre>
            </div>

            <div class="api-snippet-block">
              <div class="row" style="justify-content: space-between; margin-bottom: 4px;">
                <strong>3. 按游标增量拉取变更事件流（记录返回的 next_seq 作为下次 since_seq）</strong>
                <button
                  type="button"
                  @click="copyCurlSnippet('changes', `curl -sS -H &quot;X-API-Key: YOUR_API_KEY&quot; &quot;${apiBaseUrl}/changes?since_seq=0&amp;limit=200&quot;`)"
                  class="btn btn-sm"
                >
                  {{ copiedSnippetKey === 'changes' ? '已复制' : '复制命令' }}
                </button>
              </div>
              <pre class="wd-json-pre" role="region" aria-label="增量变更流查询示例" tabindex="0"><code>curl -sS -H "X-API-Key: YOUR_API_KEY" \
  "{{ apiBaseUrl }}/changes?since_seq=0&amp;limit=200"</code></pre>
            </div>
          </section>

          <!-- 4. 运维探针 -->
          <section class="api-guide-section" style="margin-bottom: 0;">
            <h4>四、免鉴权系统健康探针</h4>
            <div class="muted" style="font-size: 12px; line-height: 1.7;">
              <div><code class="mono">GET {{ siteOrigin }}/health</code> — 进程存活、当前版本号、部署槽位与数据库模式。</div>
              <div><code class="mono">GET {{ siteOrigin }}/readyz</code> — 数据库连通性、Schema 迁移版本、Redis 缓存与队列就绪校验（正常返回 200，未就绪返回 503）。</div>
              <div><code class="mono">GET {{ siteOrigin }}/cluster-health</code> — 多角色容器（API / Worker / Scheduler）脱敏在线心跳状态。</div>
            </div>
          </section>
        </div>
      </div>
    </dialog>
  </div>
</template>

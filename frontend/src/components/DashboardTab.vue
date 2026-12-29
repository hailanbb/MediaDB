<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { apiDownloadFile, apiFetch, formatDateTimeCST, getToken } from '../api'
import ProgressPanel from './ProgressPanel.vue'
import SourceHealthPanel from './SourceHealthPanel.vue'
import BacklogTrendPanel from './BacklogTrendPanel.vue'

const props = defineProps<{
  docsEnabled?: boolean | null
  healthLoadFailed?: boolean
}>()

const emit = defineEmits<{
  (e: 'notify', msg: string, kind?: 'ok' | 'error'): void
  (
    e: 'navigate',
    tab: 'dashboard' | 'works' | 'imports' | 'settings',
    filter?: { categoryGroup?: string; subCategory?: string; recheckFilter?: string; jobId?: number }
  ): void
  (e: 'retry-health'): void
}>()

const data = ref<any>(null)
const loading = ref(false)
const silentRefreshing = ref(false)
const refreshFailed = ref(false)
const lastSuccessAtMs = ref(0)
const busyAction = ref('')
const apiGuideDialogRef = ref<HTMLDialogElement | null>(null)
const copiedSnippetKey = ref('')
const downloadingApiDoc = ref<'' | 'markdown' | 'proto'>('')
let pollTimer: number | undefined
let pollTick = 0
const VISIBLE_REFRESH_STALE_MS = 15000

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

function stopPolling() {
  if (pollTimer) {
    window.clearInterval(pollTimer)
    pollTimer = undefined
  }
}

async function loadDashboard(silent = false, forceRefresh = false) {
  if (silent && !getToken()) {
    stopPolling()
    return
  }
  if (silent && (loading.value || silentRefreshing.value)) return
  if (!silent) loading.value = true
  else silentRefreshing.value = true
  try {
    const qs = forceRefresh ? '?refresh=1' : ''
    const res = await apiFetch(`/api/admin/dashboard${qs}`, {
      priority: silent ? 'low' : 'auto',
    })
    data.value = res
    refreshFailed.value = false
    const snapTs = Date.parse(String(res?.snapshot_generated_at || ''))
    lastSuccessAtMs.value = Number.isFinite(snapTs) ? snapTs : Date.now()
  } catch (e: any) {
    refreshFailed.value = true
    if (e?.message === 'UNAUTHORIZED') {
      stopPolling()
      emit('notify', 'UNAUTHORIZED', 'error')
      return
    }
    if (!silent) emit('notify', e.message, 'error')
  } finally {
    if (!silent) loading.value = false
    else silentRefreshing.value = false
  }
}

function onVisibilityChange() {
  if (typeof document === 'undefined' || document.hidden) return
  if (!getToken()) {
    stopPolling()
    return
  }
  const ageMs = lastSuccessAtMs.value > 0 ? Date.now() - lastSuccessAtMs.value : Infinity
  if (!data.value || refreshFailed.value || ageMs >= VISIBLE_REFRESH_STALE_MS) {
    void loadDashboard(true, false)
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
  if (typeof document !== 'undefined') {
    document.addEventListener('visibilitychange', onVisibilityChange)
  }
  // 活跃处理时每 8s 刷新，空闲期每 32s 低频刷新；后台标签自动暂停轮询，JWT 过期即刻停表退登
  pollTimer = window.setInterval(() => {
    if (!getToken()) {
      stopPolling()
      return
    }
    if (typeof document !== 'undefined' && document.hidden) return
    pollTick += 1
    if (loading.value || silentRefreshing.value) return
    if (hasActiveProcessing.value || pollTick % 4 === 0) {
      void loadDashboard(true)
    }
  }, 8000)
})

onBeforeUnmount(() => {
  stopPolling()
  if (typeof document !== 'undefined') {
    document.removeEventListener('visibilitychange', onVisibilityChange)
  }
})
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2>平台运行总览</h2>
      </div>
      <div class="row" style="flex-wrap: wrap;">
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
        <button type="button" class="btn" :disabled="loading || silentRefreshing" @click="loadDashboard(false, true)">刷新数据</button>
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

    <p v-if="refreshFailed" role="alert">数据刷新失败。{{ data ? '以下为上次快照，预计时间可能已失效。' : '请稍后重试。' }}</p>
    <ProgressPanel
      v-if="data?.adjudication_healing"
      :dashboard="data"
      @works="goWorks"
      @job="id => emit('navigate', 'imports', { jobId: id })"
      @settings="emit('navigate', 'settings')"
    />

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
    <div v-if="data" class="grid-3">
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
    </div>

    <div v-if="data" class="card">
      <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
        <h3 style="margin: 0;">采集服务与导入批次</h3>
        <div class="row">
          <button type="button" class="btn btn-sm" @click="emit('navigate', 'imports')">
            查看导入与同步任务明细 →
          </button>
          <button type="button" class="btn btn-sm" :disabled="busyAction === 'patrol'" @click="runPatrolNow">
            {{ busyAction === 'patrol' ? '巡检中…' : '立即检查到期作品' }}
          </button>
        </div>
      </div>
      <div class="row" style="gap: 18px; margin-bottom: 10px;">
        <span>
          采集服务：
          <span :class="['badge', data.queue.running ? 'badge-ok' : 'badge-warn']">
            {{ data.queue.running ? '运行中' : '未启动 / 离线' }}
          </span>
        </span>
        <span>采集并发数：<strong>{{ data.queue.worker_count }}</strong></span>
        <span>已领取：<strong>{{ data.queue.db_claimed_items ?? 0 }}</strong> 条任务</span>
        <span>待处理队列（去重）：<strong>{{ data.queue.db_pending_unique_works ?? 0 }}</strong> 部</span>
        <span v-if="data.queue.persisted_counts">历史任务成功 <strong>{{ data.queue.persisted_counts.succeeded || 0 }}</strong> 条</span>
      </div>

      <div
        v-if="data.efficiency_metrics"
        class="row"
        style="gap: 14px; margin-bottom: 10px; font-size: 12px; flex-wrap: wrap; color: var(--text-muted);"
      >
        <span>
          双池排队：快速 <strong>{{ data.efficiency_metrics.fast_queue_size }}</strong>（运行 {{ data.efficiency_metrics.pool_active?.fast ?? 0 }}）
          / 批量 <strong>{{ data.efficiency_metrics.bulk_queue_size }}</strong>（运行 {{ data.efficiency_metrics.pool_active?.bulk ?? 0 }}）
        </span>
        <span title="进程内去重跳过数 / (进程内入队 + 去重跳过)，重启归零，用于观察前 64 重复唤醒改善情况">
          重复唤醒率（进程内）：<strong>{{
            data.efficiency_metrics.duplicate_wake_rate_pct !== null && data.efficiency_metrics.duplicate_wake_rate_pct !== undefined
              ? `${data.efficiency_metrics.duplicate_wake_rate_pct}%`
              : '—'
          }}</strong>
        </span>
        <span title="按今日解决缺项数 ÷ 今日四源总请求数 × 100 计算；分母含正常追更与新建任务，仅作整体趋势参考">
          今日每百次请求解决：<strong>{{
            data.efficiency_metrics.resolved_gaps_per_100_requests !== null && data.efficiency_metrics.resolved_gaps_per_100_requests !== undefined
              ? `${data.efficiency_metrics.resolved_gaps_per_100_requests} 项`
              : '—'
          }}</strong>
        </span>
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

      <div class="muted">
        快照时间：{{ formatDateTimeCST(data.snapshot_generated_at) || '-' }}
        <template v-if="data.snapshot_cache?.telemetry_cache_hit">
          （短缓存复用，龄 {{ data.snapshot_cache.snapshot_age_seconds ?? 0 }} 秒）
        </template>
        · 缓存后端：{{ data.cache.backend }}（条目 {{ data.cache.entries }}，命中 {{ data.cache.hits }} / 未命中 {{ data.cache.misses }}）
        · 上次自动巡检：{{ formatDateTimeCST(data.scheduler.last_patrol_at) || '等待首次调度' }}
        <template v-if="data.weekly_logs?.current_week">
          · 本周系统日志归档：<code class="mono">{{ data.weekly_logs.current_week }}</code>
        </template>
      </div>
    </div>

    <div v-if="data" class="heavy-panel-deferred">
      <SourceHealthPanel
        :dashboard="data"
        @notify="(msg, kind) => emit('notify', msg, kind)"
        @refresh="loadDashboard(true, true)"
      />
    </div>

    <div v-if="data" class="heavy-panel-deferred">
      <BacklogTrendPanel :dashboard="data" />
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

<style scoped>
.heavy-panel-deferred {
  content-visibility: auto;
  contain-intrinsic-size: auto none auto 420px;
}
.table-wrapper {
  overflow: auto;
  max-inline-size: 100%;
  container-type: inline-size;
}
.table-wrapper thead {
  position: sticky;
  inset-block-start: 0;
  z-index: 1;
}
</style>

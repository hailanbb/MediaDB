<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { apiFetch, formatDateTimeCST } from '../api'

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
const busyAction = ref('')
let pollTimer: number | undefined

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

function showDocsDisabledHint() {
  emit(
    'notify',
    '生产环境默认关闭 /docs、/redoc 与 /openapi.json；如需临时启用，请在服务器运行 ./mediadb.sh 菜单 3 将 MEDIADB_ENABLE_DOCS 设为 true（注意公网访问安全）',
    'ok'
  )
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

async function loadDashboard(silent = false) {
  if (!silent) loading.value = true
  try {
    data.value = await apiFetch('/api/admin/dashboard')
  } catch (e: any) {
    if (!silent) emit('notify', e.message, 'error')
  } finally {
    if (!silent) loading.value = false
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
  pollTimer = window.setInterval(() => {
    if (hasActiveProcessing.value && !loading.value) {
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
        <a v-if="effectiveDocsEnabled === true" class="btn" href="/docs" target="_blank" rel="noopener">REST API 文档</a>
        <button
          v-else-if="effectiveDocsEnabled === false"
          type="button"
          class="btn"
          title="生产默认关闭文档接口；可在 ./mediadb.sh 菜单 3 中按需调整 MEDIADB_ENABLE_DOCS"
          @click="showDocsDisabledHint"
        >
          API 文档已关闭
        </button>
        <button
          v-else-if="props.healthLoadFailed"
          type="button"
          class="btn"
          @click="emit('retry-health')"
        >
          重试检测文档状态
        </button>
        <button type="button" class="btn" :disabled="loading" @click="loadDashboard()">刷新数据</button>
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
        <div class="stat-value">{{ data.storage.posters_count }} 张</div>
        <div class="muted">
          作品海报 {{ data.storage.work_posters_count }} · 演职员海报 {{ data.storage.people_posters_count }}（{{ data.storage.posters_mb }} MB）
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
          复核原因分布（单部作品可重叠）：
          外部源冷却/缺源 <strong>{{ data.adjudication_healing.recheck_reasons.source_cooldown_or_error }}</strong> ·
          集数分歧 <strong>{{ data.adjudication_healing.recheck_reasons.episode_dispute }}</strong> ·
          置信度不足/缺季 <strong>{{ data.adjudication_healing.recheck_reasons.low_confidence_or_season_gap }}</strong>
          <template v-if="data.adjudication_healing.recheck_reasons.legacy_unknown"> · 原因未知 <strong>{{ data.adjudication_healing.recheck_reasons.legacy_unknown }}</strong></template>
        </div>
        <div class="muted">
          系统补齐任务（含实时建档 / 常规追更 / 热门榜 / 自愈重抓）：执行中 <strong>{{ data.adjudication_healing.healing_running }}</strong>
          / 排队中 <strong>{{ data.adjudication_healing.healing_pending }}</strong>
          · 累计完成 <strong>{{ data.adjudication_healing.healing_completed }}</strong> 次
          <template v-if="!data.scheduler?.scheduler_online"> · <span style="color: var(--danger);">调度器离线，到期任务暂不自动派发</span></template>
        </div>
      </div>

      <div class="muted">
        缓存后端：{{ data.cache.backend }}（条目 {{ data.cache.entries }}，命中 {{ data.cache.hits }} / 未命中 {{ data.cache.misses }}）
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
                    5分均值 {{ st.actual_rpm_5m || 0 }}/分 · 耗时 {{ st.avg_latency_ms !== null && st.avg_latency_ms !== undefined ? `${st.avg_latency_ms}ms` : '—' }}
                  </div>
                </template>
              </td>
              <td class="mono">
                {{ st.total_requests }} / {{ st.total_failures }}
                <div v-if="st.today_requests" class="muted" style="font-size: 11px;">今日 {{ st.today_requests }}</div>
              </td>
              <td class="mono">
                <div>熔断 {{ st.cooldown_triggers || 0 }} 次 · 跳过 {{ st.blocked_skips || 0 }}</div>
                <div class="muted" style="font-size: 11px;">403/418: {{ st.http_403_418_count || 0 }} · 429: {{ st.http_429_count || 0 }}</div>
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
  </div>
</template>

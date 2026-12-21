<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { apiFetch, formatDateTimeCST } from '../api'

const emit = defineEmits<{
  (e: 'notify', msg: string, kind?: 'ok' | 'error'): void
  (e: 'navigate', tab: 'dashboard' | 'works' | 'imports' | 'settings', filter?: { categoryGroup?: string; subCategory?: string }): void
}>()

const data = ref<any>(null)
const loading = ref(false)
const busyAction = ref('')
let pollTimer: number | undefined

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

function goWorks(categoryGroup = '', subCategory = '') {
  emit('navigate', 'works', { categoryGroup, subCategory })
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
        <a class="btn" href="/docs" target="_blank" rel="noopener">REST API 文档</a>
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
        <div class="stat-label">剧集单季 / 单集规模</div>
        <div class="stat-value">{{ data.counts.seasons_total }} / {{ data.counts.episodes_total }}</div>
        <div class="muted">在播连载季：{{ data.counts.airing_seasons }}</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">本地持久化海报存储</div>
        <div class="stat-value">{{ data.storage.posters_count }} 张</div>
        <div class="muted">
          作品海报 {{ data.storage.work_posters_count }} · 演职员海报 {{ data.storage.people_posters_count }}（{{ data.storage.posters_mb }} MB）
        </div>
      </div>
      <div class="stat-card">
        <div class="stat-label">全自动裁决与周期自愈状态</div>
        <div class="stat-value" style="color: var(--ok);">{{ data.counts.recheck_count }} 部复核中</div>
        <div class="muted">
          MediaFlow PT 印证：{{ data.mediaflow_enabled ? '已启用联动' : '未配置（按权威源+周期重抓自愈）' }}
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
        <div class="row" style="justify-content: space-between; margin-bottom: 6px; font-size: 13px;">
          <span>
            <strong>活跃导入/同步批次（{{ data.queue.active_jobs_count }} 个）</strong>
            <span class="muted">
              · 已处理 {{ data.queue.active_jobs_processed }} / {{ data.queue.active_jobs_total }}
              （✓ {{ data.queue.active_jobs_success || 0 }} · ⚠ {{ data.queue.active_jobs_partial || 0 }} · ✗ {{ data.queue.active_jobs_failed || 0 }}）
            </span>
          </span>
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
        <div class="row" style="justify-content: space-between; margin-bottom: 6px;">
          <strong>全自动裁决与周期自愈实时进度</strong>
          <span class="muted">
            下次最近自愈复核：{{ formatDateTimeCST(data.adjudication_healing.next_recheck_at) || '当前无待复核计划' }}
          </span>
        </div>
        <div class="row" style="gap: 16px; margin-bottom: 4px;">
          <span>双源一致直通：<strong>{{ data.adjudication_healing.dual_consensus_seasons }}</strong> 季</span>
          <span>MediaFlow PT 印证：<strong>{{ data.adjudication_healing.pt_verified_seasons }}</strong> 季</span>
          <span>单权威源采纳：<strong>{{ data.adjudication_healing.single_authority_seasons }}</strong> 季</span>
          <span>分歧暂定待复核：<strong>{{ data.adjudication_healing.pending_recheck_seasons }}</strong> 季</span>
        </div>
        <div class="muted">
          待周期自愈作品：<strong>{{ data.adjudication_healing.recheck_works_total }}</strong> 部
          （已到期待巡检派发 <strong>{{ data.adjudication_healing.due_recheck_works }}</strong> 部
          · 自愈队列执行中 <strong>{{ data.adjudication_healing.healing_running }}</strong> / 排队中 <strong>{{ data.adjudication_healing.healing_pending }}</strong>
          · 累计已完成自愈/追更重抓 <strong>{{ data.adjudication_healing.healing_completed }}</strong> 次）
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
      <h3>四大核心数据源限流与风控健康看板</h3>
      <div tabindex="0" role="region" aria-label="四大核心数据源健康状态表" class="table-wrapper">
        <table>
          <thead>
            <tr>
              <th scope="col">数据源</th>
              <th scope="col">熔断器状态</th>
              <th scope="col">令牌桶速率</th>
              <th scope="col">累计请求 / 失败</th>
              <th scope="col">最近错误说明</th>
              <th scope="col">操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(st, src) in data.sources_health" :key="src">
              <td><strong>{{ SOURCE_NAMES[String(src)] || src }}</strong> <span class="muted mono">({{ src }})</span></td>
              <td>
                <span :class="['badge', st.status === 'closed' ? 'badge-ok' : st.status === 'open' ? 'badge-danger' : 'badge-warn']">
                  {{ st.status === 'closed' ? '正常' : st.status === 'open' ? `熔断保护 (${st.retry_after_seconds}s)` : '半开探测' }}
                </span>
              </td>
              <td class="mono">{{ st.rate_per_sec }} req/s (抖动 ≤{{ st.jitter_max_sec }}s)</td>
              <td class="mono">
                {{ st.total_requests }} / {{ st.total_failures }}
                <span v-if="st.today_requests" class="muted">（今日 {{ st.today_requests }}）</span>
              </td>
              <td class="muted">{{ st.last_error || '暂无异常' }}</td>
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

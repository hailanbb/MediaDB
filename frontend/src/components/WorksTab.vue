<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { CATEGORY_CONFIG, apiFetch, formatDateTimeCST } from '../api'
import WorkDetailView from './WorkDetailView.vue'

const props = defineProps<{
  presetCategory?: string
  presetSubCategory?: string
  presetRecheckFilter?: string
}>()

const emit = defineEmits<{
  (e: 'notify', msg: string, kind?: 'ok' | 'error'): void
}>()

const categoryGroup = ref<string>(props.presetCategory || '')
const subCategory = ref<string>(props.presetSubCategory || '')
const recheckFilter = ref<string>(props.presetRecheckFilter || '')
const query = ref('')
const yearBand = ref('')
const workStatus = ref('')
const sortBy = ref<'updated_desc' | 'air_date_desc' | 'rating_desc' | 'created_desc'>('updated_desc')
const viewMode = ref<'table' | 'grid'>('table')
const PAGE_SIZE_OPTIONS = [12, 24, 48, 60, 100] as const
const PAGE_SIZE_STORAGE_KEY = 'mediadb_works_page_size'

function loadInitialPageSize(): number {
  try {
    const raw = Number(localStorage.getItem(PAGE_SIZE_STORAGE_KEY))
    if ((PAGE_SIZE_OPTIONS as readonly number[]).includes(raw)) return raw
  } catch {
    // 忽略浏览器隐私模式或禁用 storage 异常
  }
  return 24
}

const page = ref(1)
const pageSize = ref<number>(loadInitialPageSize())
const jumpPageInput = ref('1')

const works = ref<any[]>([])
const total = ref(0)
const categoryBreakdown = ref<any>(null)
const loading = ref(false)

// 当前选中的作品详情 ID（非 null 时切换为豆瓣风详情页）
const selectedWorkId = ref<number | null>(null)

// 快捷添加框（直接输入 TMDB ID 或粘贴 TMDB 链接，自动识别电影/剧集）
const addInput = ref('')
const adding = ref(false)
const ambiguousTmdbId = ref<number | null>(null)
const ambiguousCandidates = ref<any[]>([])

watch(
  () => [props.presetCategory, props.presetSubCategory, props.presetRecheckFilter],
  ([cat, sub, rflt]) => {
    categoryGroup.value = cat || ''
    subCategory.value = sub || ''
    recheckFilter.value = rflt || ''
    selectedWorkId.value = null
    page.value = 1
    loadWorks()
  }
)

const totalAllWorks = computed(() => {
  if (!categoryBreakdown.value) return total.value
  return (
    (categoryBreakdown.value.movie?.total || 0) +
    (categoryBreakdown.value.tv?.total || 0) +
    (categoryBreakdown.value.anime?.total || 0)
  )
})

const activeSubList = computed(() => {
  if (!categoryGroup.value) return []
  const bd = categoryBreakdown.value?.[categoryGroup.value]?.sub_categories
  if (bd) return bd
  return (CATEGORY_CONFIG[categoryGroup.value]?.subs || []).map((name) => ({ name, count: null }))
})

const totalPages = computed(() => Math.max(1, Math.ceil(total.value / pageSize.value)))

const visiblePages = computed<Array<number | 'ellipsis'>>(() => {
  const tp = totalPages.value
  const cur = page.value
  if (tp <= 7) {
    return Array.from({ length: tp }, (_, i) => i + 1)
  }
  const items: Array<number | 'ellipsis'> = [1]
  const start = Math.max(2, cur - 1)
  const end = Math.min(tp - 1, cur + 1)
  if (start > 2) items.push('ellipsis')
  for (let p = start; p <= end; p += 1) items.push(p)
  if (end < tp - 1) items.push('ellipsis')
  items.push(tp)
  return items
})

watch(page, (val) => {
  jumpPageInput.value = String(val)
})

let loadSeq = 0
let activeAbortController: AbortController | null = null

async function loadWorks() {
  if (activeAbortController) {
    activeAbortController.abort()
  }
  const controller = new AbortController()
  activeAbortController = controller
  const currentSeq = ++loadSeq
  loading.value = true
  try {
    const params = new URLSearchParams({
      page: String(page.value),
      page_size: String(pageSize.value),
      sort_by: sortBy.value,
    })
    if (query.value.trim()) params.set('q', query.value.trim())
    if (categoryGroup.value) params.set('category_group', categoryGroup.value)
    if (subCategory.value) params.set('sub_category', subCategory.value)
    if (yearBand.value) params.set('year_band', yearBand.value)
    if (workStatus.value) params.set('work_status', workStatus.value)
    if (recheckFilter.value) params.set('recheck_filter', recheckFilter.value)

    const res = await apiFetch(`/api/admin/works?${params.toString()}`, {
      signal: controller.signal,
    })
    if (currentSeq !== loadSeq) return
    works.value = res.items || []
    total.value = res.total || 0
    if (res.category_breakdown) {
      categoryBreakdown.value = res.category_breakdown
    }
    const maxPage = Math.max(1, Math.ceil(total.value / pageSize.value))
    if (page.value > maxPage) {
      page.value = maxPage
      jumpPageInput.value = String(maxPage)
      void loadWorks()
      return
    }
  } catch (e: any) {
    if (e?.name === 'AbortError' || currentSeq !== loadSeq) return
    emit('notify', e.message, 'error')
  } finally {
    if (currentSeq === loadSeq) {
      loading.value = false
      if (activeAbortController === controller) {
        activeAbortController = null
      }
    }
  }
}

onBeforeUnmount(() => {
  if (activeAbortController) {
    activeAbortController.abort()
    activeAbortController = null
  }
})

function selectCategory(cat: string) {
  categoryGroup.value = cat
  subCategory.value = ''
  page.value = 1
  loadWorks()
}

function selectSubCategory(sub: string) {
  subCategory.value = sub
  page.value = 1
  loadWorks()
}

function applyFilters() {
  page.value = 1
  loadWorks()
}

function resetFilters() {
  query.value = ''
  categoryGroup.value = ''
  subCategory.value = ''
  yearBand.value = ''
  workStatus.value = ''
  recheckFilter.value = ''
  sortBy.value = 'updated_desc'
  page.value = 1
  loadWorks()
}

function goToPage(target: number) {
  const tp = totalPages.value
  const clamped = Math.min(tp, Math.max(1, Math.trunc(target)))
  jumpPageInput.value = String(clamped)
  if (clamped !== page.value) {
    page.value = clamped
    loadWorks()
    window.scrollTo({ top: 0, behavior: 'smooth' })
  }
}

function changePage(delta: number) {
  goToPage(page.value + delta)
}

function onPageSizeChange() {
  const safeSize = (PAGE_SIZE_OPTIONS as readonly number[]).includes(Number(pageSize.value))
    ? Number(pageSize.value)
    : 24
  pageSize.value = safeSize
  try {
    localStorage.setItem(PAGE_SIZE_STORAGE_KEY, String(safeSize))
  } catch {
    // 忽略本地存储写入异常
  }
  page.value = 1
  jumpPageInput.value = '1'
  loadWorks()
}

function submitJumpPage() {
  const parsed = Number.parseInt(String(jumpPageInput.value).trim(), 10)
  if (Number.isNaN(parsed)) {
    jumpPageInput.value = String(page.value)
    emit('notify', `请输入 1 到 ${totalPages.value} 之间的页码`, 'error')
    return
  }
  goToPage(parsed)
}

async function quickFetchWork() {
  if (!addInput.value.trim()) {
    emit('notify', '请输入 TMDB ID 或粘贴 TMDB 链接', 'error')
    return
  }
  adding.value = true
  ambiguousCandidates.value = []
  ambiguousTmdbId.value = null
  try {
    const res = await apiFetch('/api/admin/works/fetch', {
      method: 'POST',
      body: JSON.stringify({
        media_type: 'auto',
        raw_input: addInput.value.trim(),
        wait_full: true,
        on_conflict: 'prompt',
      }),
    })
    if (res.ambiguous && Array.isArray(res.candidates)) {
      ambiguousTmdbId.value = res.tmdb_id
      ambiguousCandidates.value = res.candidates
      return
    }
    emit('notify', `作品 ${res.media_type}:${res.tmdb_id} 已入库`, 'ok')
    addInput.value = ''
    await loadWorks()
    if (res.work_id) {
      selectedWorkId.value = res.work_id
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    adding.value = false
  }
}

async function pickAmbiguousCandidate(cand: any) {
  adding.value = true
  try {
    const res = await apiFetch('/api/admin/works/fetch', {
      method: 'POST',
      body: JSON.stringify({
        media_type: cand.media_type,
        tmdb_id: cand.tmdb_id,
        wait_full: true,
      }),
    })
    ambiguousCandidates.value = []
    ambiguousTmdbId.value = null
    addInput.value = ''
    emit('notify', `作品 ${res.media_type}:${res.tmdb_id} 已入库`, 'ok')
    await loadWorks()
    if (res.work_id) {
      selectedWorkId.value = res.work_id
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    adding.value = false
  }
}

function summarizeWorkMeta(w: any): string {
  if (w.media_type === 'movie') {
    return `${w.release_year || '-'} · ${w.episode_run_time ? `${w.episode_run_time}分钟` : '电影'}`
  }
  const sCount = (w.seasons || []).filter((s: any) => s.season_number >= 1).length || 1
  const latestS = (w.seasons || []).filter((s: any) => s.season_number >= 1).slice(-1)[0]
  const epInfo = latestS?.total_episodes ? `共${latestS.total_episodes}集` : `${latestS?.aired_regular_count || 0}集`
  return `${w.release_year || '-'} · ${sCount > 1 ? `${sCount}季 · ` : ''}${epInfo}`
}

function summarizeTableScale(w: any): string {
  if (w.media_type === 'movie') {
    return w.episode_run_time ? `${w.episode_run_time}分钟` : '电影'
  }
  const regSeasons = (w.seasons || []).filter((s: any) => s.season_number >= 1)
  const sCount = regSeasons.length || 1
  const latestS = regSeasons.slice(-1)[0]
  const epInfo = latestS?.total_episodes ? `共${latestS.total_episodes}集` : `已播${latestS?.aired_regular_count || 0}集`
  const rt = w.episode_run_time ? ` · ${w.episode_run_time}分钟` : ''
  return `${sCount > 1 ? `${sCount}季 · ` : ''}${epInfo}${rt}`
}

function primaryRatingBadge(w: any): string {
  const mr = w.multi_ratings || {}
  const isAnime = Boolean(w.is_anime || w.category_group === 'anime')
  if (mr.douban?.score) return `豆瓣 ★ ${Number(mr.douban.score).toFixed(1)}`
  if (mr.tmdb?.score) return `TMDB ★ ${Number(mr.tmdb.score).toFixed(1)}`
  if (isAnime && mr.bangumi?.score) return `BGM ★ ${Number(mr.bangumi.score).toFixed(1)}`
  if (w.community_rating) return `★ ${Number(w.community_rating).toFixed(1)}`
  return '-'
}

onMounted(loadWorks)
</script>

<template>
  <!-- 豆瓣风独立作品详情页 -->
  <WorkDetailView
    v-if="selectedWorkId !== null"
    :work-id="selectedWorkId"
    @back="selectedWorkId = null"
    @notify="(m, k) => emit('notify', m, k)"
    @updated="loadWorks"
  />

  <!-- 影视资料库检索与分类浏览列表 -->
  <div v-else>
    <div class="page-header">
      <div>
        <h2>影视资料库</h2>
        <span class="muted">默认按最近更新时间由新至旧排列 · 点击任意作品海报或名称进入详情页</span>
      </div>
      <div class="row">
        <input
          v-model="addInput"
          type="text"
          aria-label="输入 TMDB ID 或粘贴 TMDB 链接"
          placeholder="输入 TMDB ID 或粘贴 TMDB 链接"
          spellcheck="false"
          autocorrect="off"
          autocapitalize="none"
          style="width: 280px;"
          @keyup.enter="quickFetchWork"
        />
        <button type="button" class="btn btn-primary" :disabled="adding" @click="quickFetchWork">
          {{ adding ? '识别抓取中...' : '+ 即时抓取入库' }}
        </button>
      </div>
    </div>

    <!-- 纯数字 TMDB ID 同时命中电影与剧集时的一键确认面板（单命中或粘贴链接均直通零打断） -->
    <div v-if="ambiguousCandidates.length > 0" class="card tmdb-disambig-card" role="region" aria-label="同名编号作品选择">
      <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
        <div>
          <strong>TMDB ID <code class="mono">{{ ambiguousTmdbId }}</code> 同时存在电影与剧集词条，请点击要入库的一部：</strong>
          <div class="muted">提示：直接粘贴 TMDB 完整链接可跳过重号识别直通入库</div>
        </div>
        <button type="button" class="btn btn-sm" @click="ambiguousCandidates = []; ambiguousTmdbId = null">取消</button>
      </div>
      <div class="tmdb-cand-grid">
        <button
          v-for="cand in ambiguousCandidates"
          :key="`${cand.media_type}:${cand.tmdb_id}`"
          type="button"
          class="tmdb-cand-btn"
          :disabled="adding"
          @click="pickAmbiguousCandidate(cand)"
        >
          <img v-if="cand.poster_url" :src="cand.poster_url" :alt="cand.title" class="tmdb-cand-thumb" />
          <div v-else class="tmdb-cand-thumb tmdb-cand-thumb-fallback">{{ cand.title.slice(0, 1) }}</div>
          <div class="tmdb-cand-body">
            <div class="row" style="gap: 6px; margin-bottom: 3px;">
              <span :class="['badge', cand.media_type === 'movie' ? 'badge-info' : 'badge-ok']">
                {{ cand.media_type === 'movie' ? '电影' : '电视剧 / 动漫' }}
              </span>
              <strong>{{ cand.title }}</strong>
              <span v-if="cand.year" class="muted">({{ cand.year }})</span>
              <span v-if="cand.already_in_db" class="badge badge-muted">已在库（点击刷新）</span>
            </div>
            <div class="muted" style="margin-bottom: 3px;">
              {{ cand.scale }}
              <template v-if="cand.vote_average"> · TMDB ★ {{ cand.vote_average }} ({{ cand.vote_count }}人)</template>
            </div>
            <div v-if="cand.overview" class="tmdb-cand-overview">{{ cand.overview }}</div>
          </div>
        </button>
      </div>
    </div>

    <!-- 一级分类 + 二级子分类 + 多维检索筛选卡片 -->
    <div class="card">
      <!-- 一级分类：全部 / 电影 / 电视剧 / 动漫剧 -->
      <div class="row" style="margin-bottom: 10px;">
        <span class="muted" style="width: 56px; font-weight: 600;">品类：</span>
        <button type="button" :class="['sub-pill', { active: categoryGroup === '' }]" @click="selectCategory('')">
          <span>全部</span>
          <span class="sub-pill-cnt">{{ totalAllWorks }}</span>
        </button>
        <button
          v-for="catKey in ['movie', 'tv', 'anime']"
          :key="catKey"
          type="button"
          :class="['sub-pill', { active: categoryGroup === catKey }]"
          @click="selectCategory(catKey)"
        >
          <span>{{ CATEGORY_CONFIG[catKey].label }}</span>
          <span v-if="categoryBreakdown?.[catKey]" class="sub-pill-cnt">{{ categoryBreakdown[catKey].total }}</span>
        </button>
      </div>

      <!-- 二级子分类联动胶囊 -->
      <div v-if="categoryGroup" class="row" style="margin-bottom: 12px;">
        <span class="muted" style="width: 56px; font-weight: 600;">子分类：</span>
        <button type="button" :class="['sub-pill', { active: subCategory === '' }]" @click="selectSubCategory('')">
          <span>全部</span>
          <span v-if="categoryBreakdown?.[categoryGroup]" class="sub-pill-cnt">{{ categoryBreakdown[categoryGroup].total }}</span>
        </button>
        <button
          v-for="sub in activeSubList"
          :key="sub.name"
          type="button"
          :class="['sub-pill', { active: subCategory === sub.name }]"
          @click="selectSubCategory(sub.name)"
        >
          <span>{{ sub.name }}</span>
          <span v-if="sub.count !== null" class="sub-pill-cnt">{{ sub.count }}</span>
        </button>
      </div>

      <!-- 检索词、年代、状态、排序与视图模式切换 -->
      <div class="row" style="border-top: 1px solid var(--border); padding-top: 12px; justify-content: space-between;">
        <div class="row" style="flex: 1;">
          <input
            v-model="query"
            type="search"
            placeholder="搜索片名 / 繁体 / 别名 / 拼音 / 导演主演 / TMDB ID / IMDb..."
            style="min-width: 280px; flex: 1; max-width: 420px;"
            @keyup.enter="applyFilters"
          />
          <select v-model="yearBand" @change="applyFilters">
            <option value="">全部年代</option>
            <option value="2026">2026</option>
            <option value="2025">2025</option>
            <option value="2024">2024</option>
            <option value="2023">2023</option>
            <option value="2020s">2020年代</option>
            <option value="2010s">2010年代</option>
            <option value="older">2010以前</option>
          </select>
          <select v-model="workStatus" @change="applyFilters">
            <option value="">全部播映状态</option>
            <option value="returning">连载中</option>
            <option value="ended">已完结 / 已上映</option>
            <option value="upcoming">待开播 / 待上映</option>
          </select>
          <select v-model="recheckFilter" aria-label="自愈复核筛选" @change="applyFilters">
            <option value="">全部复核状态</option>
            <option value="complete">已处理完成</option>
            <option value="needs_recheck">待复核</option>
            <option value="incomplete">其他未完成</option>
            <option value="overdue">已到期（含排队和处理中）</option>
            <option value="partial">仅看部分源待补齐</option>
          </select>
          <select v-model="sortBy" @change="applyFilters">
            <option value="updated_desc">排序：最近更新（新 → 旧）</option>
            <option value="air_date_desc">排序：首播/上映日（新 → 旧）</option>
            <option value="rating_desc">排序：评分（高 → 低）</option>
            <option value="created_desc">排序：入库时间（新 → 旧）</option>
          </select>
          <button type="button" class="btn btn-primary" @click="applyFilters">查询</button>
          <button type="button" class="btn" @click="resetFilters">重置</button>
        </div>

        <div class="row" role="group" aria-label="视图切换">
          <button
            type="button"
            :class="['btn btn-sm', { 'btn-primary': viewMode === 'table' }]"
            :aria-pressed="viewMode === 'table'"
            @click="viewMode = 'table'"
          >
            列表
          </button>
          <button
            type="button"
            :class="['btn btn-sm', { 'btn-primary': viewMode === 'grid' }]"
            :aria-pressed="viewMode === 'grid'"
            @click="viewMode = 'grid'"
          >
            海报墙
          </button>
        </div>
      </div>
    </div>

    <!-- 空状态 -->
    <div v-if="!loading && works.length === 0" class="card" style="text-align: center; padding: 44px 18px;">
      <div style="font-size: 15px; font-weight: 600; margin-bottom: 6px;">当前筛选条件下暂无收录作品</div>
      <div class="muted">可通过右上角输入 TMDB ID 即时抓取入库，或前往「批量导入与同步」导入文件清单 / 同步 Emby 媒体库。</div>
    </div>

    <!-- 视图 1：海报卡片网格墙（点击海报或名称均进入豆瓣风详情页） -->
    <div v-if="works.length > 0 && viewMode === 'grid'" class="works-poster-grid">
      <article v-for="w in works" :key="w.id" class="work-card">
        <img v-if="w.poster_url" class="work-poster-img" :src="w.poster_url" :alt="w.title" loading="lazy" />
        <div v-else class="work-poster-fallback">{{ w.title }}</div>

        <div class="work-card-badges">
          <span class="work-card-tag">{{ w.sub_category }}</span>
          <span v-if="w.community_rating" class="work-card-score">★ {{ Number(w.community_rating).toFixed(1) }}</span>
        </div>

        <div class="work-card-info">
          <h3 class="work-card-title">
            <button type="button" class="card-link" @click="selectedWorkId = w.id">
              {{ w.title }}
            </button>
          </h3>
          <div class="muted">{{ summarizeWorkMeta(w) }}</div>
        </div>
      </article>
    </div>

    <!-- 默认视图：紧凑响应式表格列表（点击缩略海报或名称进入详情页） -->
    <div v-if="works.length > 0 && viewMode === 'table'" class="card" style="padding: 0;">
      <div tabindex="0" role="region" aria-label="影视资料库列表" class="table-wrapper">
        <table class="works-list-table">
          <thead>
            <tr>
              <th scope="col">海报 / 作品名称</th>
              <th scope="col">分类</th>
              <th scope="col">国家/地区</th>
              <th scope="col">首播 / 年份</th>
              <th scope="col">集数 / 片长</th>
              <th scope="col">评分</th>
              <th scope="col">更新时间</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="w in works" :key="w.id">
              <th scope="row" class="work-row-head">
                <button type="button" class="work-row-link" @click="selectedWorkId = w.id">
                  <img
                    v-if="w.poster_url"
                    :src="w.poster_url"
                    :alt="w.title"
                    class="work-row-thumb"
                    loading="lazy"
                  />
                  <span v-else class="work-row-thumb-fallback">{{ w.title.slice(0, 1) }}</span>
                  <span class="work-row-titles">
                    <strong class="work-row-main-title">
                      {{ w.title }}
                      <span
                        v-if="w.needs_recheck"
                        class="badge badge-warn"
                        style="margin-left: 6px; font-weight: 500;"
                        :title="`${w.adjudication_summary || '待周期自愈复核'}${w.next_check_at ? ` · 下次计划：${formatDateTimeCST(w.next_check_at)}` : ''}`"
                      >
                        待复核
                      </span>
                      <span
                        v-else-if="w.sync_status === 'partial'"
                        class="badge badge-muted"
                        style="margin-left: 6px; font-weight: 500;"
                      >
                        部分待补
                      </span>
                    </strong>
                    <span class="muted mono">
                      TMDB {{ w.tmdb_id }}
                      <template v-if="w.original_title && w.original_title !== w.title"> · {{ w.original_title }}</template>
                      <template v-if="recheckFilter && w.next_check_at"> · 下次复核 {{ formatDateTimeCST(w.next_check_at) }}</template>
                    </span>
                    <span v-if="recheckFilter && w.adjudication_summary" class="muted" style="font-size: 11px;">
                      {{ w.adjudication_summary }}
                    </span>
                  </span>
                </button>
              </th>
              <td><span class="badge badge-info">{{ w.category_group_label }} · {{ w.sub_category }}</span></td>
              <td>{{ (w.countries_zh?.length ? w.countries_zh : w.origin_country || []).join(' / ') || '-' }}</td>
              <td class="mono">{{ w.first_air_date || w.release_year || '-' }}</td>
              <td>
                <span>{{ summarizeTableScale(w) }}</span>
                <span
                  :class="['badge', w.work_status === 'ended' ? 'badge-ok' : 'badge-warn']"
                  style="margin-left: 6px;"
                >
                  {{ w.media_type === 'movie' ? (w.work_status === 'ended' ? '已上映' : '待上映') : (w.work_status === 'ended' ? '已完结' : w.work_status === 'returning' ? '连载中' : '待开播') }}
                </span>
              </td>
              <td class="mono"><strong>{{ primaryRatingBadge(w) }}</strong></td>
              <td class="mono muted">{{ w.updated_at ? w.updated_at.slice(0, 16).replace('T', ' ') : '-' }}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <!-- 分页栏 -->
    <nav v-if="total > 0" class="pagination-bar" aria-label="影视资料库分页">
      <div class="pagination-summary">
        <span class="muted">共 {{ total }} 部作品 · 第 {{ page }} / {{ totalPages }} 页</span>
        <label class="pagination-size-label">
          <span class="muted">每页</span>
          <select
            v-model.number="pageSize"
            class="pagination-select"
            aria-label="每页显示作品数"
            @change="onPageSizeChange"
          >
            <option v-for="size in PAGE_SIZE_OPTIONS" :key="size" :value="size">{{ size }} 部</option>
          </select>
        </label>
      </div>

      <div class="pagination-controls">
        <button type="button" class="btn btn-sm" :disabled="page <= 1" @click="goToPage(1)">首页</button>
        <button type="button" class="btn btn-sm" :disabled="page <= 1" @click="changePage(-1)">上一页</button>

        <template v-for="(item, idx) in visiblePages" :key="`${item}-${idx}`">
          <span v-if="item === 'ellipsis'" class="pagination-ellipsis" aria-hidden="true">…</span>
          <button
            v-else
            type="button"
            :class="['btn btn-sm pagination-page-btn', { 'btn-primary': item === page }]"
            :aria-current="item === page ? 'page' : undefined"
            @click="goToPage(item)"
          >
            {{ item }}
          </button>
        </template>

        <button type="button" class="btn btn-sm" :disabled="page >= totalPages" @click="changePage(1)">下一页</button>
        <button type="button" class="btn btn-sm" :disabled="page >= totalPages" @click="goToPage(totalPages)">末页</button>

        <form class="pagination-jump" @submit.prevent="submitJumpPage">
          <label class="pagination-jump-label">
            <span class="muted">跳至</span>
            <input
              v-model="jumpPageInput"
              type="number"
              class="pagination-jump-input"
              :min="1"
              :max="totalPages"
              inputmode="numeric"
              aria-label="跳转到指定页码"
            />
            <span class="muted">页</span>
          </label>
          <button type="submit" class="btn btn-sm">跳转</button>
        </form>
      </div>
    </nav>
  </div>
</template>

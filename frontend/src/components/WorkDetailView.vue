<script setup lang="ts">
import { computed, nextTick, reactive, ref, watch } from 'vue'
import { CATEGORY_CONFIG, apiFetch } from '../api'

const props = defineProps<{
  workId: number
}>()

const emit = defineEmits<{
  (e: 'back'): void
  (e: 'notify', msg: string, kind?: 'ok' | 'error'): void
  (e: 'updated'): void
}>()

const work = ref<any>(null)
const loading = ref(false)
const refreshing = ref(false)
const showAllCastText = ref(false)
const showAllCelebrities = ref(false)
const showAllEpisodes = ref(false)
const focusedEpisodeNum = ref<number | null>(null)
const selectedSeasonNum = ref<number>(1)

// 按需展开的维护与多源快照面板（置顶展开，默认收起）
const editMode = ref(false)
const editTab = ref<'base' | 'seasons' | 'episodes' | 'snapshots'>('base')
const adminDrawerRef = ref<HTMLElement | null>(null)

const baseForm = reactive<any>({
  title: '',
  original_title: '',
  en_title: '',
  sort_title: '',
  tagline: '',
  category_group: 'tv',
  sub_category: '国产剧',
  is_anime: false,
  aliases_text: '',
  first_air_date: '',
  release_year: '',
  end_date: '',
  theatrical_date: '',
  digital_date: '',
  physical_date: '',
  work_status: 'unknown',
  episode_run_time: '',
  content_rating: '',
  community_rating: '',
  origin_country_text: '',
  original_language: '',
  genres_text: '',
  tags_text: '',
  studios_text: '',
  overview: '',
  credits: [] as Array<{
    _uid: number
    person_id: number | null
    credit_type: 'director' | 'writer' | 'cast'
    name: string
    original_name: string
    role_name: string
  }>,
})

const workExtBindForm = reactive({
  source: 'douban',
  external_id: '',
})

const extBindForm = reactive({
  season_number: -1,
  source: 'douban',
  external_id: '',
})

const savingBase = ref(false)
const formError = ref('')
const loadedEpisodeSeasons = ref<Set<number>>(new Set())
const loadingSeasonEpisodes = ref(false)
const snapshotsLoaded = ref(false)
const rawSnapshotsLoaded = ref(false)
const loadingSnapshots = ref(false)
const loadingRawSnapshots = ref(false)
let creditRowSeq = 0

const initialBaseSnapshot = ref<Record<string, any>>({})
const initialSeasonSnapshots = ref<Record<number, Record<string, any>>>({})
const initialEpisodeSnapshots = ref<Record<string, Record<string, any>>>({})
const preserveTimeByEpisode = reactive<Record<string, boolean>>({})
let detailLoadSeq = 0
let seasonEpLoadSeq = 0

const REGULAR_EPISODE_TYPES = new Set(['standard', 'finale'])

const WORK_FIELD_LABELS: Record<string, string> = {
  title: '简体中文主标题',
  original_title: '原语种标题',
  en_title: '英文译名',
  sort_title: '拼音/排序标题',
  tagline: '宣传标语',
  category_group: '一级分类',
  sub_category: '二级子分类',
  is_anime: '动漫标识',
  aliases: '别名',
  first_air_date: '首播/上映日期',
  release_year: '首播/上映年份',
  end_date: '完结日期',
  theatrical_date: '院线上映日',
  digital_date: '流媒体发行日',
  physical_date: '蓝光实体发行日',
  work_status: '连载/上映状态',
  episode_run_time: '片长',
  content_rating: '内容分级',
  community_rating: '主评分',
  origin_country: '国家代码',
  original_language: '语言代码',
  genres: '题材类型',
  tags: '标签',
  studios: '出品公司/平台',
  overview: '剧情简介',
  credits: '演职员表',
  episode_groups: '替代剧集分组',
  poster_source_url: '主海报',
}

const EPISODE_GROUP_TYPE_LABELS: Record<string, string> = {
  digital: '流媒体数字顺序',
  dvd: 'DVD 发行顺序',
  absolute: '绝对集数顺序',
  air_date: '首播日期顺序',
  production: '制作顺序',
  tv: '电视播出顺序',
}

function splitCleanList(raw: string, uppercase = false): string[] {
  const out: string[] = []
  for (const part of String(raw || '').split(/[,，/\n]/)) {
    const s = uppercase ? part.trim().toUpperCase() : part.trim()
    if (s && !out.includes(s)) out.push(s)
  }
  return out
}

function normalizeOptionalNumber(raw: any): number | null {
  if (raw === '' || raw === null || raw === undefined) return null
  const num = Number(raw)
  return Number.isNaN(num) ? null : num
}

function buildNormalizedCredits(): Array<Record<string, any>> {
  const out: Array<Record<string, any>> = []
  for (const row of baseForm.credits || []) {
    const name = String(row.name || '').trim()
    const orig = String(row.original_name || '').trim()
    const role = String(row.role_name || '').trim()
    if (!name && !orig && !role) continue
    out.push({
      person_id: row.person_id ? Number(row.person_id) : null,
      credit_type: row.credit_type || 'cast',
      name,
      original_name: orig,
      role_name: role,
    })
  }
  return out
}

function buildNormalizedBaseForm(): Record<string, any> {
  const payload: Record<string, any> = {
    title: String(baseForm.title || '').trim(),
    original_title: String(baseForm.original_title || '').trim(),
    en_title: String(baseForm.en_title || '').trim(),
    sort_title: String(baseForm.sort_title || '').trim(),
    tagline: String(baseForm.tagline || '').trim(),
    category_group: baseForm.category_group,
    sub_category: baseForm.sub_category,
    is_anime: Boolean(baseForm.is_anime),
    aliases: splitCleanList(baseForm.aliases_text),
    first_air_date: String(baseForm.first_air_date || '').trim() || null,
    release_year: normalizeOptionalNumber(baseForm.release_year),
    end_date: String(baseForm.end_date || '').trim() || null,
    work_status: baseForm.work_status,
    episode_run_time: normalizeOptionalNumber(baseForm.episode_run_time),
    content_rating: String(baseForm.content_rating || '').trim(),
    community_rating: normalizeOptionalNumber(baseForm.community_rating),
    origin_country: splitCleanList(baseForm.origin_country_text, true),
    original_language: String(baseForm.original_language || '').trim(),
    genres: splitCleanList(baseForm.genres_text),
    tags: splitCleanList(baseForm.tags_text),
    studios: splitCleanList(baseForm.studios_text),
    overview: String(baseForm.overview || '').trim(),
    credits: buildNormalizedCredits(),
  }
  if (work.value?.media_type === 'movie') {
    payload.theatrical_date = String(baseForm.theatrical_date || '').trim() || null
    payload.digital_date = String(baseForm.digital_date || '').trim() || null
    payload.physical_date = String(baseForm.physical_date || '').trim() || null
  }
  return payload
}

function syncBaseForm(w: any) {
  baseForm.title = w.title || ''
  baseForm.original_title = w.original_title || ''
  baseForm.en_title = w.en_title || ''
  baseForm.sort_title = w.sort_title || ''
  baseForm.tagline = w.tagline || ''
  baseForm.category_group = w.category_group || (w.media_type === 'movie' ? 'movie' : 'tv')
  baseForm.sub_category = w.sub_category || '其他'
  baseForm.is_anime = Boolean(w.is_anime || w.category_group === 'anime')
  baseForm.aliases_text = (w.aliases || []).join(' / ')
  baseForm.first_air_date = w.first_air_date || ''
  baseForm.release_year = w.release_year ?? ''
  baseForm.end_date = w.end_date || ''
  baseForm.theatrical_date = w.theatrical_date || ''
  baseForm.digital_date = w.digital_date || ''
  baseForm.physical_date = w.physical_date || ''
  baseForm.work_status = w.work_status || 'unknown'
  baseForm.episode_run_time = w.episode_run_time ?? ''
  baseForm.content_rating = w.content_rating || ''
  baseForm.community_rating = w.community_rating ?? ''
  baseForm.origin_country_text = (w.origin_country || []).join(', ')
  baseForm.original_language = w.original_language || ''
  baseForm.genres_text = (w.genres || []).join(', ')
  baseForm.tags_text = (w.tags || []).join(', ')
  baseForm.studios_text = (w.studios || []).join(', ')
  baseForm.overview = w.overview || ''
  baseForm.credits = (w.credits || []).map((c: any) => ({
    _uid: ++creditRowSeq,
    person_id: c.person_id ? Number(c.person_id) : null,
    credit_type: (c.credit_type === 'director' || c.credit_type === 'writer' ? c.credit_type : 'cast') as
      | 'director'
      | 'writer'
      | 'cast',
    name: c.name || '',
    original_name: c.original_name || '',
    role_name: c.role || c.role_name || '',
  }))
  initialBaseSnapshot.value = buildNormalizedBaseForm()
  formError.value = ''
}

function onFirstAirDateChange() {
  const m = /^(\d{4})-\d{2}-\d{2}$/.exec(String(baseForm.first_air_date || '').trim())
  if (m && !isWorkFieldLocked('release_year')) {
    const yr = Number(m[1])
    if (yr >= 1870 && yr <= 2100) {
      const prevDateYr = /^(\d{4})/.exec(String(initialBaseSnapshot.value.first_air_date || ''))?.[1]
      if (baseForm.release_year === '' || String(baseForm.release_year) === String(prevDateYr || '')) {
        baseForm.release_year = yr
      }
    }
  }
}

function addCreditRow(creditType: 'director' | 'writer' | 'cast') {
  const defaultRole = creditType === 'director' ? '导演' : creditType === 'writer' ? '编剧' : ''
  baseForm.credits.push({
    _uid: ++creditRowSeq,
    person_id: null,
    credit_type: creditType,
    name: '',
    original_name: '',
    role_name: defaultRole,
  })
}

function removeCreditRow(idx: number) {
  baseForm.credits.splice(idx, 1)
}

function moveCreditRow(idx: number, delta: -1 | 1) {
  const target = idx + delta
  if (target < 0 || target >= baseForm.credits.length) return
  const tmp = baseForm.credits[idx]
  baseForm.credits[idx] = baseForm.credits[target]
  baseForm.credits[target] = tmp
}

function extractCstTimeHHMM(ts: any): string {
  const m = /T(\d{2}:\d{2})/.exec(String(ts || ''))
  return m ? m[1] : ''
}

function hydrateEpisodeEditableFields(ep: any) {
  if (!ep || typeof ep !== 'object') return
  ep._air_time_cst = extractCstTimeHHMM(ep.episode_air_timestamp)
}

function buildSeasonSnapshot(s: any): Record<string, any> {
  return {
    season_name: String(s.season_name || '').trim(),
    season_air_date: String(s.season_air_date || '').trim() || null,
    total_episodes: normalizeOptionalNumber(s.total_episodes),
    season_broadcast_status: s.season_broadcast_status || 'unknown',
    continuing_announcement: Boolean(s.continuing_announcement),
    season_overview: String(s.season_overview || '').trim(),
  }
}

function buildEpisodeSnapshot(ep: any): Record<string, any> {
  return {
    episode_title: String(ep.episode_title || '').trim(),
    episode_en_title: String(ep.episode_en_title || '').trim(),
    episode_air_date: String(ep.episode_air_date || '').trim() || null,
    _air_time_cst: String(ep._air_time_cst ?? extractCstTimeHHMM(ep.episode_air_timestamp)).trim(),
    episode_runtime: normalizeOptionalNumber(ep.episode_runtime),
    is_regular: Boolean(ep.is_regular),
    episode_type: ep.episode_type || (ep.is_regular ? 'standard' : 'trailer'),
    episode_overview: String(ep.episode_overview || '').trim(),
  }
}

function captureSeasonAndEpisodeSnapshots(detail: any) {
  const sMap: Record<number, Record<string, any>> = {}
  const eMap: Record<string, Record<string, any>> = {}
  for (const s of detail.seasons || []) {
    sMap[s.season_number] = buildSeasonSnapshot(s)
    for (const ep of s.episodes || []) {
      hydrateEpisodeEditableFields(ep)
      eMap[`${ep.season_number}:${ep.episode_number}`] = buildEpisodeSnapshot(ep)
    }
  }
  initialSeasonSnapshots.value = sMap
  initialEpisodeSnapshots.value = eMap
}

function mergeLoadedEpisodeSnapshots(episodes: any[]) {
  // 仅登记本次新加载且尚未记录（避免覆盖跨季未保存草稿）的分集初始基线，绝不重建季级基线
  const nextMap = { ...initialEpisodeSnapshots.value }
  for (const ep of episodes || []) {
    hydrateEpisodeEditableFields(ep)
    const key = `${ep.season_number}:${ep.episode_number}`
    if (!(key in nextMap)) {
      nextMap[key] = buildEpisodeSnapshot(ep)
    }
  }
  initialEpisodeSnapshots.value = nextMap
}

function updateSeasonBaseline(s: any) {
  initialSeasonSnapshots.value = {
    ...initialSeasonSnapshots.value,
    [s.season_number]: buildSeasonSnapshot(s),
  }
}

function updateEpisodeBaseline(ep: any) {
  const key = `${ep.season_number}:${ep.episode_number}`
  initialEpisodeSnapshots.value = {
    ...initialEpisodeSnapshots.value,
    [key]: buildEpisodeSnapshot(ep),
  }
  preserveTimeByEpisode[key] = false
}

const hasUnsavedChanges = computed(() => {
  if (!work.value) return false
  if (JSON.stringify(buildNormalizedBaseForm()) !== JSON.stringify(initialBaseSnapshot.value)) {
    return true
  }
  for (const s of work.value.seasons || []) {
    const initS = initialSeasonSnapshots.value[s.season_number]
    if (initS && JSON.stringify(buildSeasonSnapshot(s)) !== JSON.stringify(initS)) {
      return true
    }
    for (const ep of s.episodes || []) {
      const key = `${ep.season_number}:${ep.episode_number}`
      const initE = initialEpisodeSnapshots.value[key]
      if (initE && JSON.stringify(buildEpisodeSnapshot(ep)) !== JSON.stringify(initE)) {
        return true
      }
    }
  }
  return false
})

function handleBackClick() {
  if (hasUnsavedChanges.value && !confirm('当前有尚未保存的编辑草稿，确定要离开并返回资料库列表吗？')) {
    return
  }
  emit('back')
}

async function loadDetail() {
  const reqSeq = ++detailLoadSeq
  loading.value = true
  try {
    const detail = await apiFetch(
      `/api/admin/works/${props.workId}?include_episodes=current&include_snapshots=false`
    )
    if (reqSeq !== detailLoadSeq) return
    work.value = detail
    syncBaseForm(detail)
    const loadedSet = new Set<number>()
    if (Array.isArray(detail.loaded_episode_seasons)) {
      for (const n of detail.loaded_episode_seasons) loadedSet.add(Number(n))
    } else {
      for (const s of detail.seasons || []) {
        if (Array.isArray(s.episodes)) loadedSet.add(Number(s.season_number))
      }
    }
    loadedEpisodeSeasons.value = loadedSet
    snapshotsLoaded.value = Boolean(detail.source_snapshots_loaded)
    captureSeasonAndEpisodeSnapshots(detail)
    const seasons = (detail.seasons || []).filter((s: any) => s.season_number >= 0)
    if (seasons.length > 0 && !seasons.some((s: any) => s.season_number === selectedSeasonNum.value)) {
      selectedSeasonNum.value = seasons.find((s: any) => s.season_number >= 1)?.season_number ?? seasons[0].season_number
    }
    if (detail.media_type === 'tv' && seasons.length > 0 && !loadedEpisodeSeasons.value.has(selectedSeasonNum.value)) {
      await ensureSeasonEpisodesLoaded(selectedSeasonNum.value)
    }
    if (editMode.value && editTab.value === 'snapshots') {
      await ensureSnapshotsLoaded(true)
    }
  } catch (e: any) {
    if (reqSeq === detailLoadSeq) {
      emit('notify', e.message, 'error')
    }
  } finally {
    if (reqSeq === detailLoadSeq) {
      loading.value = false
    }
  }
}

async function ensureSeasonEpisodesLoaded(seasonNum: number) {
  if (!work.value || work.value.media_type !== 'tv') return
  if (loadedEpisodeSeasons.value.has(seasonNum)) return
  const currentWorkId = work.value.id
  const targetSeason = (work.value.seasons || []).find((s: any) => s.season_number === seasonNum)
  if (!targetSeason) return
  const epSeq = ++seasonEpLoadSeq
  loadingSeasonEpisodes.value = true
  try {
    const res = await apiFetch(`/api/admin/works/${currentWorkId}/seasons/${seasonNum}/episodes`)
    if (!work.value || work.value.id !== currentWorkId) return
    const freshSeason = (work.value.seasons || []).find((s: any) => s.season_number === seasonNum)
    if (!freshSeason) return
    freshSeason.episodes = res.episodes || []
    const nextSet = new Set(loadedEpisodeSeasons.value)
    nextSet.add(seasonNum)
    loadedEpisodeSeasons.value = nextSet
    mergeLoadedEpisodeSnapshots(freshSeason.episodes)
  } catch (e: any) {
    if (work.value?.id === currentWorkId) {
      emit('notify', e.message, 'error')
    }
  } finally {
    if (epSeq === seasonEpLoadSeq) {
      loadingSeasonEpisodes.value = false
    }
  }
}

async function ensureSnapshotsLoaded(force = false, includeRaw = false) {
  if (!work.value) return
  if (snapshotsLoaded.value && (!includeRaw || rawSnapshotsLoaded.value) && !force) return
  if (includeRaw) {
    loadingRawSnapshots.value = true
  } else {
    loadingSnapshots.value = true
  }
  try {
    const qs = includeRaw ? '?include_raw=true' : ''
    const res = await apiFetch(`/api/admin/works/${work.value.id}/snapshots${qs}`)
    work.value.source_snapshots = res.source_snapshots || []
    snapshotsLoaded.value = true
    if (includeRaw) rawSnapshotsLoaded.value = true
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    loadingSnapshots.value = false
    loadingRawSnapshots.value = false
  }
}

function summarizeSnapshotCredits(norm: any): string {
  const list = Array.isArray(norm?.credits) ? norm.credits : []
  if (!list.length) return '-'
  const dirs = list.filter((c: any) => c.credit_type === 'director').map((c: any) => c.name).filter(Boolean)
  const wris = list.filter((c: any) => c.credit_type === 'writer').map((c: any) => c.name).filter(Boolean)
  const casts = list.filter((c: any) => !c.credit_type || c.credit_type === 'cast').map((c: any) => c.name).filter(Boolean)
  const parts: string[] = []
  if (dirs.length) parts.push(`导: ${dirs.slice(0, 2).join('/')}`)
  if (wris.length) parts.push(`编: ${wris.slice(0, 2).join('/')}`)
  if (casts.length) parts.push(`演: ${casts.slice(0, 4).join('/')}${casts.length > 4 ? ` 等${casts.length}人` : ''}`)
  return parts.join(' · ') || `${list.length} 人`
}

watch(
  () => props.workId,
  () => {
    showAllCastText.value = false
    showAllCelebrities.value = false
    showAllEpisodes.value = false
    focusedEpisodeNum.value = null
    loadedEpisodeSeasons.value = new Set()
    snapshotsLoaded.value = false
    rawSnapshotsLoaded.value = false
    loadDetail()
  },
  { immediate: true }
)

watch(selectedSeasonNum, (seasonNum) => {
  focusedEpisodeNum.value = null
  showAllEpisodes.value = false
  if (work.value && work.value.media_type === 'tv' && !loadedEpisodeSeasons.value.has(seasonNum)) {
    ensureSeasonEpisodesLoaded(seasonNum)
  }
})

watch([editMode, editTab], ([isEdit, tab]) => {
  if (!isEdit) return
  if (tab === 'snapshots') {
    ensureSnapshotsLoaded()
  } else if (tab === 'episodes' && work.value?.media_type === 'tv') {
    ensureSeasonEpisodesLoaded(selectedSeasonNum.value)
  }
})

const regularSeasons = computed(() => {
  if (!work.value?.seasons) return []
  return work.value.seasons.filter((s: any) => s.season_number >= 1)
})

const currentSeason = computed(() => {
  if (!work.value?.seasons?.length) return null
  return (
    work.value.seasons.find((s: any) => s.season_number === selectedSeasonNum.value) ||
    regularSeasons.value[0] ||
    work.value.seasons[0]
  )
})

const currentSeasonEpisodes = computed(() => {
  return currentSeason.value?.episodes || []
})

const visibleEpisodes = computed(() => {
  const list = currentSeasonEpisodes.value
  if (focusedEpisodeNum.value !== null) {
    return list.filter((ep: any) => ep.episode_number === focusedEpisodeNum.value)
  }
  return showAllEpisodes.value ? list : list.slice(0, 6)
})

function toggleEpisodeFocus(epNum: number) {
  focusedEpisodeNum.value = focusedEpisodeNum.value === epNum ? null : epNum
}

const isAnimeWork = computed(() => {
  return Boolean(work.value?.is_anime || work.value?.category_group === 'anime')
})

watch(isAnimeWork, (flag) => {
  if (!flag && extBindForm.source === 'bangumi') {
    extBindForm.source = 'douban'
  }
})

const SOURCE_LABELS: Record<string, string> = {
  tmdb: 'TMDB',
  douban: '豆瓣',
  bangumi: 'Bangumi',
  neodb: 'NeoDB',
}

const activeSources = computed(() => {
  return isAnimeWork.value ? ['tmdb', 'douban', 'bangumi', 'neodb'] : ['tmdb', 'douban', 'neodb']
})

const visibleMultiRatings = computed(() => {
  const mr = work.value?.multi_ratings || {}
  const out: Record<string, any> = {}
  for (const [k, v] of Object.entries(mr)) {
    if (!isAnimeWork.value && k === 'bangumi') continue
    out[k] = v
  }
  return out
})

// 主评分面板：优先豆瓣评分，无豆瓣则降级 TMDB（仅动漫允许降级 Bangumi）
const primaryRatingInfo = computed(() => {
  if (!work.value) return null
  const mr = visibleMultiRatings.value
  const order: Array<{ key: string; label: string }> = isAnimeWork.value
    ? [
        { key: 'douban', label: '豆瓣评分' },
        { key: 'tmdb', label: 'TMDB 评分' },
        { key: 'bangumi', label: 'Bangumi 评分' },
        { key: 'neodb', label: 'NeoDB 评分' },
      ]
    : [
        { key: 'douban', label: '豆瓣评分' },
        { key: 'tmdb', label: 'TMDB 评分' },
        { key: 'neodb', label: 'NeoDB 评分' },
      ]
  for (const item of order) {
    if (mr[item.key]?.score) {
      const hasRealWeights = Array.isArray(mr[item.key].weights) && mr[item.key].weights.length === 5
      const weights: number[] = hasRealWeights
        ? mr[item.key].weights.map((n: any) => Number(Number(n).toFixed(1)))
        : estimateStarWeights(Number(mr[item.key].score))
      return {
        source: item.key,
        label: item.label,
        isEstimated: !hasRealWeights,
        score: Number(mr[item.key].score),
        votes: Number(mr[item.key].votes || 0),
        hasRealWeights,
        weights,
        maxWeight: Math.max(...weights, 36),
      }
    }
  }
  if (work.value.community_rating) {
    const sc = Number(work.value.community_rating)
    const weights = estimateStarWeights(sc)
    return {
      source: 'community',
      label: '综合评分',
      isEstimated: true,
      score: sc,
      votes: 0,
      hasRealWeights: false,
      weights,
      maxWeight: Math.max(...weights, 36),
    }
  }
  return null
})

function estimateStarWeights(score10: number): number[] {
  const meanStar = Math.min(4.9, Math.max(1.1, score10 / 2))
  const raw = [5, 4, 3, 2, 1].map((s) => Math.exp(-Math.pow(s - meanStar, 2) / 1.15))
  const sum = raw.reduce((a, b) => a + b, 0) || 1
  return raw.map((v) => Number(((v / sum) * 100).toFixed(1)))
}

// 豆瓣标准 0.5 星阶梯矢量星级（10 分制映射为 0~10 个半星，如 5.9 -> 6 个半星 = 3 颗满星）
function getStarStates(score10: number): Array<'full' | 'half' | 'empty'> {
  const halfSteps = Math.max(0, Math.min(10, Math.round(score10)))
  return [1, 2, 3, 4, 5].map((idx) => {
    if (halfSteps >= idx * 2) return 'full'
    if (halfSteps === idx * 2 - 1) return 'half'
    return 'empty'
  })
}

// 外部权威源评分与直达跳转胶囊
const externalSourceLinks = computed(() => {
  if (!work.value) return []
  const mr = visibleMultiRatings.value
  const seasonExt = currentSeason.value?.external_ids || {}
  const workExt = work.value.external_ids || {}
  const doubanId = seasonExt.douban_id || workExt.douban_id
  const bangumiId = seasonExt.bangumi_id || workExt.bangumi_id
  const neodbUuid = seasonExt.neodb_uuid || workExt.neodb_uuid

  const items: Array<{ key: string; label: string; score: string | null; votes: number; url: string | null }> = []

  if (doubanId || mr.douban?.score) {
    items.push({
      key: 'douban',
      label: '豆瓣',
      score: mr.douban?.score ? Number(mr.douban.score).toFixed(1) : null,
      votes: Number(mr.douban?.votes || 0),
      url: doubanId ? `https://movie.douban.com/subject/${doubanId}/` : null,
    })
  }
  if (work.value.tmdb_id || mr.tmdb?.score) {
    items.push({
      key: 'tmdb',
      label: 'TMDB',
      score: mr.tmdb?.score ? Number(mr.tmdb.score).toFixed(1) : null,
      votes: Number(mr.tmdb?.votes || 0),
      url: work.value.tmdb_id ? `https://www.themoviedb.org/${work.value.media_type}/${work.value.tmdb_id}` : null,
    })
  }
  if (isAnimeWork.value && (bangumiId || mr.bangumi?.score)) {
    items.push({
      key: 'bangumi',
      label: 'Bangumi',
      score: mr.bangumi?.score ? Number(mr.bangumi.score).toFixed(1) : null,
      votes: Number(mr.bangumi?.votes || 0),
      url: bangumiId ? `https://bgm.tv/subject/${bangumiId}` : null,
    })
  }
  if (neodbUuid || mr.neodb?.score) {
    const isMovie = work.value.media_type === 'movie'
    const isSeasonUuid = !isMovie && Boolean(seasonExt.neodb_uuid && seasonExt.neodb_uuid !== workExt.neodb_uuid)
    const neodbPath = isMovie ? `movie/${neodbUuid}` : isSeasonUuid ? `tv/season/${neodbUuid}` : `tv/${neodbUuid}`
    items.push({
      key: 'neodb',
      label: 'NeoDB',
      score: mr.neodb?.score ? Number(mr.neodb.score).toFixed(1) : null,
      votes: Number(mr.neodb?.votes || 0),
      url: neodbUuid ? `https://neodb.social/${neodbPath}` : null,
    })
  }
  return items
})

const primaryRatingUrl = computed(() => {
  if (!primaryRatingInfo.value) return null
  const hit = externalSourceLinks.value.find((x) => x.key === primaryRatingInfo.value?.source)
  return hit?.url || null
})

const STUDIO_ZH_NORMALIZE: Record<string, string> = {
  'フジテレビ': '富士电视台',
  'フジテレビジョン': '富士电视台',
  'fuji tv': '富士电视台',
  'fuji television': '富士电视台',
  'fuji television network': '富士电视台',
  'テレビ東京': '东京电视台',
  'tv tokyo': '东京电视台',
  'テレビ朝日': '朝日电视台',
  'tv asahi': '朝日电视台',
  '日本テレビ': '日本电视台',
  'nippon tv': '日本电视台',
  'tbs': 'TBS电视台',
}

const displayStudios = computed(() => {
  const rawList: string[] = work.value?.studios || []
  const seen = new Set<string>()
  const out: string[] = []
  for (const item of rawList) {
    const trimmed = String(item || '').trim()
    if (!trimmed) continue
    const mapped = STUDIO_ZH_NORMALIZE[trimmed.toLowerCase()] || STUDIO_ZH_NORMALIZE[trimmed] || trimmed
    const key = mapped.toLowerCase()
    if (seen.has(key)) continue
    seen.add(key)
    out.push(mapped)
    if (out.length >= 3) break
  }
  return out
})

const displayedCastNames = computed(() => {
  const list = work.value?.cast || []
  return showAllCastText.value ? list : list.slice(0, 5)
})

const allCelebrities = computed(() => {
  if (!work.value) return []
  const ordered = [
    ...(work.value.directors || []),
    ...(work.value.cast || []),
    ...(work.value.writers || []),
  ]
  const seen = new Set<number>()
  const out: any[] = []
  for (const p of ordered) {
    if (p.person_id && seen.has(p.person_id)) continue
    if (p.person_id) seen.add(p.person_id)
    out.push(p)
  }
  return out
})

const overviewParagraphs = computed(() => {
  const raw = String(work.value?.overview || '').trim()
  if (!raw) return []
  return raw.split(/\r?\n+/).map((s) => s.trim()).filter(Boolean)
})

const displayedCelebrities = computed(() => {
  const list = allCelebrities.value
  return showAllCelebrities.value ? list : list.slice(0, 6)
})

function formatRoleLabel(person: any): string {
  if (person.credit_type === 'director') return person.role || '导演'
  if (person.credit_type === 'writer') return person.role || '编剧'
  return person.role ? `饰 ${person.role}` : '演员'
}

function adjudicationBadgeText(src: string): string {
  const map: Record<string, string> = {
    tmdb_douban_consensus: 'TMDB+豆瓣一致直通',
    mediaflow_pt_verified: 'MediaFlow PT 确认',
    mediaflow_pt_tentative_lower_bound: 'PT 下限暂定 · 待复核',
    auto_priority_recheck: '自动暂定 · 待复核',
    single_tmdb: 'TMDB 单源采纳',
    single_douban: '豆瓣单源采纳',
    single_bangumi: 'Bangumi 采纳',
  }
  return map[src] || '自动融合'
}

const workLevelExternalLinks = computed(() => {
  const list = work.value?.external_links_detail || []
  return list.filter((l: any) => Number(l.season_number) === -1)
})

async function toggleEditMode() {
  editMode.value = !editMode.value
  if (editMode.value) {
    await nextTick()
    adminDrawerRef.value?.focus({ preventScroll: true })
    window.scrollTo({ top: 0, behavior: 'smooth' })
  }
}

function onCategoryGroupChange() {
  baseForm.sub_category = availableSubCategories.value[0]
  if (baseForm.category_group === 'anime') {
    baseForm.is_anime = true
  } else if (baseForm.category_group === 'tv') {
    baseForm.is_anime = false
  }
}

const workStatusLabel = computed(() => {
  if (!work.value) return ''
  if (work.value.media_type === 'movie') {
    return work.value.work_status === 'ended' ? '已上映' : '待上映'
  }
  if (work.value.work_status === 'ended') return '已完结'
  if (work.value.work_status === 'returning') return '连载中'
  return '待开播'
})

const availableSubCategories = computed(() => {
  return CATEGORY_CONFIG[baseForm.category_group]?.subs || ['其他']
})

const displayAliases = computed(() => {
  if (!work.value) return []
  const out: string[] = []
  const seen = new Set<string>([
    String(work.value.title || '').toLowerCase(),
    String(work.value.original_title || '').toLowerCase(),
  ])
  const rawAliases: string[] = work.value.aliases || []
  const nonRomaji = rawAliases.filter((a) => !/[ōūôûāīē]/i.test(String(a)))
  const candidates = [
    ...nonRomaji.slice(0, 3),
    work.value.en_title || '',
    ...nonRomaji.slice(3),
    ...rawAliases,
  ]
  for (const raw of candidates) {
    const s = String(raw || '').trim()
    if (!s) continue
    const k = s.toLowerCase()
    if (seen.has(k)) continue
    seen.add(k)
    out.push(s)
    if (out.length >= 4) break
  }
  return out
})

const snapshotsCompareMap = computed(() => {
  const workLevel: Record<string, any> = {}
  const seasonLevel: Record<string, any> = {}
  if (!work.value?.source_snapshots) return {}
  const targetS = work.value.media_type === 'tv' ? selectedSeasonNum.value : -1
  for (const sn of work.value.source_snapshots) {
    if (sn.season_number === -1) {
      workLevel[sn.source] = sn
    }
    if (targetS >= 0 && sn.season_number === targetS) {
      seasonLevel[sn.source] = sn
    }
  }
  const map: Record<string, any> = {}
  for (const src of activeSources.value) {
    const wSn = workLevel[src]
    const sSn = seasonLevel[src]
    if (!wSn && !sSn) continue
    const wNorm = wSn?.normalized_data || {}
    const sNorm = sSn?.normalized_data || {}
    map[src] = {
      external_id: wSn?.external_id || sSn?.external_id,
      fetched_at: sSn?.fetched_at || wSn?.fetched_at,
      normalized_data: {
        ...wNorm,
        ...sNorm,
        title: wNorm.title || sNorm.title || sNorm.season_name,
        rating: sNorm.rating || wNorm.rating,
        total_episodes: sNorm.total_episodes ?? wNorm.total_episodes,
      },
    }
  }
  return map
})

async function handleForceRefresh(sources?: string[]) {
  if (!work.value) return
  refreshing.value = true
  try {
    await apiFetch(`/api/admin/works/${work.value.id}/refresh`, {
      method: 'POST',
      body: JSON.stringify({ sources: sources || null, force_download_posters: true }),
    })
    emit('notify', '已完成外部源重抓、智能裁决与海报持久化更新', 'ok')
    await loadDetail()
    emit('updated')
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    refreshing.value = false
  }
}

async function handleUploadWorkPoster(ev: Event) {
  if (!work.value) return
  const input = ev.target as HTMLInputElement
  const file = input.files?.[0]
  if (!file) return
  const fd = new FormData()
  fd.append('file', file)
  try {
    await apiFetch(`/api/admin/works/${work.value.id}/poster`, { method: 'POST', body: fd })
    emit('notify', '作品主海报已替换并持久化落盘', 'ok')
    await loadDetail()
    emit('updated')
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    input.value = ''
  }
}

async function handleUploadPersonAvatar(personId: number, ev: Event) {
  const input = ev.target as HTMLInputElement
  const file = input.files?.[0]
  if (!file) return
  const fd = new FormData()
  fd.append('file', file)
  try {
    await apiFetch(`/api/admin/people/${personId}/avatar`, { method: 'POST', body: fd })
    emit('notify', '演职员海报已替换并持久化落盘', 'ok')
    await loadDetail()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    input.value = ''
  }
}

function isWorkFieldLocked(field: string): boolean {
  return Boolean(work.value?.field_locks?.[field])
}

function isSeasonFieldLocked(season: any, field: string): boolean {
  return Boolean(season?.field_locks?.[field])
}

function isEpisodeFieldLocked(ep: any, field: string): boolean {
  return Boolean(ep?.field_locks?.[field])
}

const lockedWorkFields = computed(() => {
  const locks = work.value?.field_locks || {}
  return Object.keys(locks).filter((k) => Boolean(locks[k]))
})

async function unlockWorkField(field: string) {
  if (!work.value) return
  try {
    await apiFetch(`/api/admin/works/${work.value.id}`, {
      method: 'PATCH',
      body: JSON.stringify({ updates: {}, lock_updated_fields: false, unlock_fields: [field] }),
    })
    emit('notify', `已解锁「${WORK_FIELD_LABELS[field] || field}」，后续重抓可恢复自动更新`, 'ok')
    await loadDetail()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function unlockSeasonField(seasonNumber: number, field: string) {
  if (!work.value) return
  try {
    await apiFetch(`/api/admin/works/${work.value.id}/seasons/${seasonNumber}`, {
      method: 'PATCH',
      body: JSON.stringify({ updates: {}, lock_updated_fields: false, unlock_fields: [field] }),
    })
    emit('notify', `已解锁第 ${seasonNumber} 季字段「${field}」`, 'ok')
    await loadDetail()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function unlockEpisodeField(ep: any, field: string) {
  if (!work.value) return
  try {
    await apiFetch(`/api/admin/works/${work.value.id}/episodes/${ep.season_number}/${ep.episode_number}`, {
      method: 'PATCH',
      body: JSON.stringify({ updates: {}, lock_updated_fields: false, unlock_fields: [field] }),
    })
    emit('notify', `已解锁 S${ep.season_number}E${ep.episode_number} 字段「${field}」`, 'ok')
    await loadDetail()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

function onEpisodeTypeChange(ep: any) {
  ep.is_regular = REGULAR_EPISODE_TYPES.has(ep.episode_type)
}

function onEpisodeRegularChange(ep: any) {
  if (ep.is_regular) {
    if (!REGULAR_EPISODE_TYPES.has(ep.episode_type)) {
      ep.episode_type = 'standard'
    }
  } else if (REGULAR_EPISODE_TYPES.has(ep.episode_type)) {
    ep.episode_type = ep.season_number === 0 ? 'special' : 'trailer'
  }
}

async function saveBaseFields() {
  if (!work.value || savingBase.value) return
  formError.value = ''
  const current = buildNormalizedBaseForm()
  if (!current.title) {
    formError.value = '简体中文主标题不能为空'
    emit('notify', formError.value, 'error')
    return
  }
  const hasBlankCreditName = (current.credits || []).some((c: any) => !c.name)
  if (hasBlankCreditName) {
    formError.value = '演职员列表中存在姓名为空的行，请补全姓名或移除空行后再保存'
    emit('notify', formError.value, 'error')
    return
  }

  const updates: Record<string, any> = {}
  for (const [k, val] of Object.entries(current)) {
    if (JSON.stringify(val) !== JSON.stringify(initialBaseSnapshot.value[k])) {
      updates[k] = val
    }
  }
  if ('category_group' in updates) {
    const prevWasAnime = initialBaseSnapshot.value.category_group === 'anime'
    const nextIsAnime = updates.category_group === 'anime'
    if (prevWasAnime !== nextIsAnime) {
      updates.is_anime = nextIsAnime
    }
  }

  if (Object.keys(updates).length === 0) {
    emit('notify', '基础资料未发生变更，无需保存', 'ok')
    return
  }

  savingBase.value = true
  try {
    await apiFetch(`/api/admin/works/${work.value.id}`, {
      method: 'PATCH',
      body: JSON.stringify({
        updates,
        lock_updated_fields: true,
        expected_data_version: work.value.data_version,
      }),
    })
    emit('notify', `已保存并锁定 ${Object.keys(updates).length} 项变更字段`, 'ok')
    await loadDetail()
    emit('updated')
  } catch (e: any) {
    formError.value = e.message
    emit('notify', e.message, 'error')
  } finally {
    savingBase.value = false
  }
}

async function saveSeason(s: any) {
  if (!work.value) return
  const init = initialSeasonSnapshots.value[s.season_number] || {}
  const current = buildSeasonSnapshot(s)
  const updates: Record<string, any> = {}
  for (const [k, val] of Object.entries(current)) {
    if (JSON.stringify(val) !== JSON.stringify(init[k])) {
      updates[k] = val
    }
  }
  if (Object.keys(updates).length === 0) {
    emit('notify', `第 ${s.season_number} 季未发生变更`, 'ok')
    return
  }
  try {
    const res = await apiFetch(`/api/admin/works/${work.value.id}/seasons/${s.season_number}`, {
      method: 'PATCH',
      body: JSON.stringify({
        updates,
        lock_updated_fields: true,
      }),
    })
    if (res.season) {
      s.season_name = res.season.season_name
      if (res.season.season_overview !== undefined) s.season_overview = res.season.season_overview
      if (res.season.season_air_date !== undefined) s.season_air_date = res.season.season_air_date
      if (res.season.continuing_announcement !== undefined) s.continuing_announcement = res.season.continuing_announcement
      s.total_episodes = res.season.total_episodes
      s.season_broadcast_status = res.season.season_broadcast_status
      s.aired_regular_count = res.season.aired_regular_count
      s.regular_episode_count = res.season.regular_episode_count
      s.last_episode_air_date = res.season.last_episode_air_date
      s.next_episode_air_date = res.season.next_episode_air_date
      s.field_locks = res.season.field_locks || res.field_locks || s.field_locks
    } else if (res.field_locks) {
      s.field_locks = res.field_locks
    }
    if (res.data_version !== undefined) {
      work.value.data_version = res.data_version
    }
    updateSeasonBaseline(s)
    emit('notify', `第 ${s.season_number} 季已保存并锁定变更字段：${Object.keys(updates).join(', ')}`, 'ok')
    emit('updated')
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function bindWorkExternalId() {
  if (!work.value) return
  const extVal = workExtBindForm.external_id.trim()
  if (!extVal) {
    emit('notify', '请输入要绑定的外部平台 ID', 'error')
    return
  }
  try {
    await apiFetch(`/api/admin/works/${work.value.id}/external-links`, {
      method: 'POST',
      body: JSON.stringify({
        season_number: -1,
        source: workExtBindForm.source,
        external_id: extVal,
        lock: true,
      }),
    })
    emit('notify', `已绑定并锁定作品级 ${workExtBindForm.source}=${extVal}`, 'ok')
    workExtBindForm.external_id = ''
    await loadDetail()
    emit('updated')
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function unlockExternalLink(lnk: any) {
  if (!work.value) return
  try {
    await apiFetch(`/api/admin/works/${work.value.id}/external-links`, {
      method: 'POST',
      body: JSON.stringify({
        season_number: Number(lnk.season_number),
        source: lnk.source,
        external_id: lnk.external_id,
        lock: false,
        allow_unlock: true,
      }),
    })
    emit('notify', `已解锁外部 ID 绑定 ${lnk.source}=${lnk.external_id}`, 'ok')
    await loadDetail()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function unbindExternalLink(lnk: any) {
  if (!work.value) return
  if (!confirm(`确定解绑外部平台 ID「${lnk.source}: ${lnk.external_id}」吗？`)) return
  try {
    const qs = new URLSearchParams({
      source: lnk.source,
      season_number: String(lnk.season_number),
    })
    await apiFetch(`/api/admin/works/${work.value.id}/external-links?${qs.toString()}`, {
      method: 'DELETE',
    })
    emit('notify', `已解绑外部 ID ${lnk.source}=${lnk.external_id}`, 'ok')
    await loadDetail()
    emit('updated')
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function bindExternalId() {
  if (!work.value || !extBindForm.external_id.trim()) return
  try {
    await apiFetch(`/api/admin/works/${work.value.id}/external-links`, {
      method: 'POST',
      body: JSON.stringify({
        season_number: Number(extBindForm.season_number),
        source: extBindForm.source,
        external_id: extBindForm.external_id.trim(),
        lock: true,
      }),
    })
    emit('notify', `已绑定 ${extBindForm.source}=${extBindForm.external_id}`, 'ok')
    extBindForm.external_id = ''
    await loadDetail()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function saveEpisode(ep: any) {
  if (!work.value) return
  const key = `${ep.season_number}:${ep.episode_number}`
  const init = initialEpisodeSnapshots.value[key] || {}
  const current = buildEpisodeSnapshot(ep)
  const rawTime = String(current._air_time_cst || '').trim()
  const rawDate = String(current.episode_air_date || '').trim()

  if (rawTime) {
    if (!/^([01]\d|2[0-3]):([0-5]\d)$/.test(rawTime)) {
      emit('notify', `S${ep.season_number}E${ep.episode_number} 播出时刻格式须为 HH:mm（如 20:00）`, 'error')
      return
    }
    if (!rawDate) {
      emit('notify', `S${ep.season_number}E${ep.episode_number} 填写精确播出时刻前请先填写播出日期 YYYY-MM-DD`, 'error')
      return
    }
  }

  const updates: Record<string, any> = {}
  for (const [k, val] of Object.entries(current)) {
    if (k === '_air_time_cst') continue
    if (JSON.stringify(val) !== JSON.stringify(init[k])) {
      updates[k] = val
    }
  }

  const timeChanged = rawTime !== String(init._air_time_cst || '')
  const dateChanged = 'episode_air_date' in updates
  if (timeChanged) {
    if (rawTime && rawDate) {
      updates.episode_air_timestamp = `${rawDate}T${rawTime}:00+08:00`
    } else {
      updates.episode_air_timestamp = null
    }
  } else if (dateChanged && rawTime && rawDate && Boolean(preserveTimeByEpisode[key])) {
    updates.episode_air_timestamp = `${rawDate}T${rawTime}:00+08:00`
  }

  if (Object.keys(updates).length === 0) {
    emit('notify', `S${ep.season_number}E${ep.episode_number} 未发生变更`, 'ok')
    return
  }
  try {
    const res = await apiFetch(`/api/admin/works/${work.value.id}/episodes/${ep.season_number}/${ep.episode_number}`, {
      method: 'PATCH',
      body: JSON.stringify({
        updates,
        lock_updated_fields: true,
        preserve_time_of_day: Boolean(preserveTimeByEpisode[key]),
      }),
    })
    if (res.episode) {
      Object.assign(ep, res.episode)
      hydrateEpisodeEditableFields(ep)
    } else if (res.field_locks) {
      ep.field_locks = res.field_locks
    }
    if (res.season && work.value?.seasons) {
      const targetS = work.value.seasons.find((s: any) => s.season_number === ep.season_number)
      if (targetS) {
        targetS.aired_regular_count = res.season.aired_regular_count
        targetS.dated_regular_count = res.season.dated_regular_count
        targetS.regular_episode_count = res.season.regular_episode_count
        targetS.season_broadcast_status = res.season.season_broadcast_status
        targetS.last_episode_air_date = res.season.last_episode_air_date
        targetS.next_episode_air_date = res.season.next_episode_air_date
        updateSeasonBaseline(targetS)
      }
    }
    if (res.data_version !== undefined) {
      work.value.data_version = res.data_version
    }
    updateEpisodeBaseline(ep)
    emit('notify', `S${ep.season_number}E${ep.episode_number} 已更新并锁定变更字段：${Object.keys(updates).join(', ')}`, 'ok')
    emit('updated')
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}
</script>

<template>
  <div class="db-page-wrap">
    <!-- 顶部系统导航与轻量状态栏（将管理按钮与豆瓣阅读卡片解耦，保持主卡片纯粹干净） -->
    <header class="db-topbar">
      <div class="db-topbar-left">
        <button type="button" class="db-back-btn" @click="handleBackClick">
          <svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true">
            <path d="M12.5 4.5L7 10l5.5 5.5" stroke-linecap="round" stroke-linejoin="round" />
          </svg>
          <span>返回影视资料库</span>
        </button>

        <template v-if="work">
          <span class="db-topbar-divider" aria-hidden="true" />
          <span v-if="hasUnsavedChanges" class="db-sys-chip is-warn">有未保存草稿</span>
          <span class="db-sys-chip">{{ work.category_group_label }} · {{ work.sub_category }}</span>
          <span :class="['db-sys-chip', work.work_status === 'ended' ? 'is-ok' : 'is-airing']">
            <i class="db-status-dot" aria-hidden="true" />
            {{ workStatusLabel }}
          </span>
          <span
            v-if="work.media_type === 'tv' && currentSeason?.adjudication_source"
            :class="['db-sys-chip', ['auto_priority_recheck', 'mediaflow_pt_tentative_lower_bound'].includes(currentSeason.adjudication_source) ? 'is-warn' : 'is-muted']"
            :title="work.adjudication_summary || ''"
          >
            {{ adjudicationBadgeText(currentSeason.adjudication_source) }}
          </span>
        </template>
      </div>

      <div v-if="work" class="db-topbar-actions">
        <button type="button" class="btn btn-sm" :disabled="refreshing" @click="handleForceRefresh()">
          <svg
            :class="['db-btn-icon', { 'is-spinning': refreshing }]"
            viewBox="0 0 20 20"
            fill="none"
            stroke="currentColor"
            stroke-width="1.75"
            aria-hidden="true"
          >
            <path d="M16.5 10a6.5 6.5 0 1 1-1.9-4.6L16.5 7M16.5 3.5V7H13" stroke-linecap="round" stroke-linejoin="round" />
          </svg>
          <span>{{ refreshing ? '正在同步...' : '同步刷新' }}</span>
        </button>
        <button
          type="button"
          :class="['btn btn-sm', editMode ? 'btn-primary' : '']"
          :aria-expanded="editMode"
          @click="toggleEditMode"
        >
          <svg class="db-btn-icon" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.75" aria-hidden="true">
            <path d="M3.5 14.25V16.5h2.25l7.9-7.9-2.25-2.25-7.9 7.9ZM12.7 5.05l2.25 2.25 1.2-1.2a.8.8 0 0 0 0-1.13l-1.12-1.12a.8.8 0 0 0-1.13 0l-1.2 1.2Z" stroke-linejoin="round" />
          </svg>
          <span>{{ editMode ? '收起维护面板' : '编辑 / 多源快照' }}</span>
        </button>
      </div>
    </header>

    <!-- 置顶展开的「编辑资料 & 多源原始快照对比」维护抽屉（点击即在首屏原地展开，无需滚动到底部） -->
    <section
      v-if="work && editMode"
      ref="adminDrawerRef"
      tabindex="-1"
      class="card db-admin-drawer db-admin-drawer-top"
      aria-label="作品资料编辑与多源快照维护面板"
    >
      <div class="tabs">
        <button type="button" :class="['tab-btn', { active: editTab === 'base' }]" @click="editTab = 'base'">基础资料修改</button>
        <button v-if="work.media_type === 'tv'" type="button" :class="['tab-btn', { active: editTab === 'seasons' }]" @click="editTab = 'seasons'">单季集数与外部 ID</button>
        <button v-if="work.media_type === 'tv'" type="button" :class="['tab-btn', { active: editTab === 'episodes' }]" @click="editTab = 'episodes'">分集明细修正</button>
        <button type="button" :class="['tab-btn', { active: editTab === 'snapshots' }]" @click="editTab = 'snapshots'">多源原始快照对比</button>
      </div>

      <!-- 1. 基础资料修改（覆盖全部抓取且后端可写字段 + 电影/剧集通用作品级外部 ID 绑定） -->
      <div v-if="editTab === 'base'">
        <div v-if="lockedWorkFields.length > 0" class="lock-summary-bar">
          <span class="muted">当前已锁定字段（防自动刷新覆写，点击可单独解锁恢复上游更新）：</span>
          <span v-for="lf in lockedWorkFields" :key="lf" class="lock-chip">
            🔒 {{ WORK_FIELD_LABELS[lf] || lf }}
            <button type="button" class="lock-chip-btn" :aria-label="`解锁${WORK_FIELD_LABELS[lf] || lf}`" @click="unlockWorkField(lf)">解锁</button>
          </span>
        </div>

        <div v-if="formError" role="alert" aria-live="polite" class="form-error-banner">
          {{ formError }}
        </div>

        <!-- 作品级外部平台 ID 绑定区（电影与剧集通用，season_number = -1） -->
        <div class="wd-ext-box">
          <div class="row" style="justify-content: space-between; margin-bottom: 8px; flex-wrap: wrap; gap: 6px;">
            <div>
              <strong>作品级外部平台 ID（电影与剧集通用）</strong>
              <span class="badge badge-info mono" style="margin-left: 8px;">TMDB {{ work.media_type }}:{{ work.tmdb_id }}（只读主标识）</span>
              <span v-if="work.release_year" class="badge badge-muted mono" style="margin-left: 6px;">年份 {{ work.release_year }}</span>
              <span v-if="work.media_type === 'tv' && work.seasons_present?.length" class="badge badge-muted mono" style="margin-left: 6px;">
                在册季号 S{{ work.seasons_present.join(', S') }}
              </span>
            </div>
          </div>

          <div v-if="workLevelExternalLinks.length > 0" class="row" style="gap: 8px; margin-bottom: 10px; flex-wrap: wrap;">
            <span
              v-for="lnk in workLevelExternalLinks"
              :key="`wext-${lnk.source}`"
              class="lock-chip"
            >
              <strong class="mono">{{ lnk.source }}={{ lnk.external_id }}</strong>
              <span v-if="lnk.is_locked">🔒</span>
              <button
                v-if="lnk.is_locked"
                type="button"
                class="lock-chip-btn"
                @click="unlockExternalLink(lnk)"
              >
                解锁
              </button>
              <button
                type="button"
                class="lock-chip-btn"
                @click="unbindExternalLink(lnk)"
              >
                解绑
              </button>
            </span>
          </div>
          <div v-else class="muted" style="margin-bottom: 8px; font-size: 12px;">
            当前尚未绑定作品级外部平台 ID，可在下方补充豆瓣 / IMDb / NeoDB{{ isAnimeWork ? ' / Bangumi' : '' }} 映射。
          </div>

          <div class="row" style="gap: 8px; flex-wrap: wrap;">
            <select v-model="workExtBindForm.source" aria-label="作品级外部平台来源">
              <option value="douban">豆瓣 ID</option>
              <option value="imdb">IMDb ID (tt...)</option>
              <option value="neodb">NeoDB UUID</option>
              <option v-if="isAnimeWork || baseForm.is_anime" value="bangumi">Bangumi ID</option>
            </select>
            <input
              v-model="workExtBindForm.external_id"
              type="text"
              placeholder="输入对应平台 ID（如 26302614 或 tt1234567）"
              style="flex: 1; min-width: 220px;"
              @keyup.enter="bindWorkExternalId"
            />
            <button type="button" class="btn btn-primary btn-sm" @click="bindWorkExternalId">绑定并锁定</button>
          </div>
        </div>

        <form @submit.prevent="saveBaseFields" novalidate>
          <div class="form-grid" style="margin-bottom: 12px;">
            <div class="field">
              <div class="field-label-row">
                <label for="wd-title">简体中文主标题</label>
                <button v-if="isWorkFieldLocked('title')" type="button" class="lock-inline-btn" @click="unlockWorkField('title')">🔒 解锁</button>
              </div>
              <input id="wd-title" v-model="baseForm.title" name="title" type="text" required :aria-invalid="Boolean(formError && !baseForm.title.trim())" />
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-orig-title">原语种标题</label>
                <button v-if="isWorkFieldLocked('original_title')" type="button" class="lock-inline-btn" @click="unlockWorkField('original_title')">🔒 解锁</button>
              </div>
              <input id="wd-orig-title" v-model="baseForm.original_title" name="original_title" type="text" />
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-en-title">英文译名</label>
                <button v-if="isWorkFieldLocked('en_title')" type="button" class="lock-inline-btn" @click="unlockWorkField('en_title')">🔒 解锁</button>
              </div>
              <input id="wd-en-title" v-model="baseForm.en_title" name="en_title" type="text" />
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-sort-title">拼音 / 排序标题 (sort_title)</label>
                <button v-if="isWorkFieldLocked('sort_title')" type="button" class="lock-inline-btn" @click="unlockWorkField('sort_title')">🔒 解锁</button>
              </div>
              <input id="wd-sort-title" v-model="baseForm.sort_title" name="sort_title" type="text" />
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-tagline">宣传标语 (tagline)</label>
                <button v-if="isWorkFieldLocked('tagline')" type="button" class="lock-inline-btn" @click="unlockWorkField('tagline')">🔒 解锁</button>
              </div>
              <input id="wd-tagline" v-model="baseForm.tagline" name="tagline" type="text" placeholder="一句话看点 / 宣传语" />
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-cat-group">一级分类 / 二级子分类 / 动漫属性</label>
                <div class="row" style="gap: 4px;">
                  <button v-if="isWorkFieldLocked('category_group')" type="button" class="lock-inline-btn" @click="unlockWorkField('category_group')">🔒 大类</button>
                  <button v-if="isWorkFieldLocked('sub_category')" type="button" class="lock-inline-btn" @click="unlockWorkField('sub_category')">🔒 子类</button>
                  <button v-if="isWorkFieldLocked('is_anime')" type="button" class="lock-inline-btn" @click="unlockWorkField('is_anime')">🔒 动漫</button>
                </div>
              </div>
              <div class="row" style="gap: 6px; flex-wrap: wrap;">
                <select id="wd-cat-group" v-model="baseForm.category_group" name="category_group" @change="onCategoryGroupChange">
                  <option value="movie">电影</option>
                  <option value="tv">电视剧</option>
                  <option value="anime">动漫剧</option>
                </select>
                <select id="wd-sub-cat" v-model="baseForm.sub_category" name="sub_category" aria-label="二级子分类" style="flex: 1;">
                  <option v-for="sc in availableSubCategories" :key="sc" :value="sc">{{ sc }}</option>
                </select>
                <label class="row" style="gap: 4px; cursor: pointer; font-size: 12px;">
                  <input v-model="baseForm.is_anime" type="checkbox" :disabled="baseForm.category_group === 'anime' || baseForm.category_group === 'tv'" />
                  <span>动漫作品</span>
                </label>
              </div>
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-first-air">首播 / 上映日期 & 年份</label>
                <div class="row" style="gap: 4px;">
                  <button v-if="isWorkFieldLocked('first_air_date')" type="button" class="lock-inline-btn" @click="unlockWorkField('first_air_date')">🔒 日期</button>
                  <button v-if="isWorkFieldLocked('release_year')" type="button" class="lock-inline-btn" @click="unlockWorkField('release_year')">🔒 年份</button>
                </div>
              </div>
              <div class="row" style="gap: 6px;">
                <input id="wd-first-air" v-model="baseForm.first_air_date" name="first_air_date" type="text" placeholder="YYYY-MM-DD" style="flex: 1;" @change="onFirstAirDateChange" />
                <input id="wd-release-year" v-model="baseForm.release_year" name="release_year" type="number" min="1870" max="2100" aria-label="首播或上映年份" placeholder="年份(如2026)" style="width: 112px;" />
              </div>
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-end-date">完结日期 (end_date)</label>
                <button v-if="isWorkFieldLocked('end_date')" type="button" class="lock-inline-btn" @click="unlockWorkField('end_date')">🔒 解锁</button>
              </div>
              <input id="wd-end-date" v-model="baseForm.end_date" name="end_date" type="text" placeholder="YYYY-MM-DD" />
            </div>
            <template v-if="work.media_type === 'movie'">
              <div class="field">
                <div class="field-label-row">
                  <label for="wd-theatrical-date">院线上映日</label>
                  <button v-if="isWorkFieldLocked('theatrical_date')" type="button" class="lock-inline-btn" @click="unlockWorkField('theatrical_date')">🔒 解锁</button>
                </div>
                <input id="wd-theatrical-date" v-model="baseForm.theatrical_date" name="theatrical_date" type="text" placeholder="YYYY-MM-DD" />
              </div>
              <div class="field">
                <div class="field-label-row">
                  <label for="wd-digital-date">流媒体数字发行日</label>
                  <button v-if="isWorkFieldLocked('digital_date')" type="button" class="lock-inline-btn" @click="unlockWorkField('digital_date')">🔒 解锁</button>
                </div>
                <input id="wd-digital-date" v-model="baseForm.digital_date" name="digital_date" type="text" placeholder="YYYY-MM-DD" />
              </div>
              <div class="field">
                <div class="field-label-row">
                  <label for="wd-physical-date">蓝光实体发行日</label>
                  <button v-if="isWorkFieldLocked('physical_date')" type="button" class="lock-inline-btn" @click="unlockWorkField('physical_date')">🔒 解锁</button>
                </div>
                <input id="wd-physical-date" v-model="baseForm.physical_date" name="physical_date" type="text" placeholder="YYYY-MM-DD" />
              </div>
            </template>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-status">连载 / 上映状态</label>
                <button v-if="isWorkFieldLocked('work_status')" type="button" class="lock-inline-btn" @click="unlockWorkField('work_status')">🔒 解锁</button>
              </div>
              <select id="wd-status" v-model="baseForm.work_status" name="work_status">
                <option value="ended">已完结 / 已上映 (ended)</option>
                <option value="returning">连载中 (returning)</option>
                <option value="upcoming">待开播 / 待映 (upcoming)</option>
                <option value="unknown">未知 (unknown)</option>
              </select>
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-runtime">片长(分钟) / 分级 / 主评分</label>
                <div class="row" style="gap: 4px;">
                  <button v-if="isWorkFieldLocked('episode_run_time')" type="button" class="lock-inline-btn" @click="unlockWorkField('episode_run_time')">🔒 片长</button>
                  <button v-if="isWorkFieldLocked('content_rating')" type="button" class="lock-inline-btn" @click="unlockWorkField('content_rating')">🔒 分级</button>
                  <button v-if="isWorkFieldLocked('community_rating')" type="button" class="lock-inline-btn" @click="unlockWorkField('community_rating')">🔒 评分</button>
                </div>
              </div>
              <div class="row">
                <input id="wd-runtime" v-model="baseForm.episode_run_time" name="episode_run_time" type="number" min="1" max="1440" placeholder="分钟" style="width: 82px;" />
                <input id="wd-content-rating" v-model="baseForm.content_rating" name="content_rating" type="text" aria-label="内容分级" placeholder="如 PG-13 / TV-MA" style="width: 110px;" />
                <input id="wd-rating" v-model="baseForm.community_rating" name="community_rating" type="number" min="0" max="10" step="0.1" aria-label="主评分" placeholder="评分" style="width: 82px;" />
              </div>
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-country">国家代码 & 语言代码</label>
                <div class="row" style="gap: 4px;">
                  <button v-if="isWorkFieldLocked('origin_country')" type="button" class="lock-inline-btn" @click="unlockWorkField('origin_country')">🔒 解锁国家</button>
                  <button v-if="isWorkFieldLocked('original_language')" type="button" class="lock-inline-btn" @click="unlockWorkField('original_language')">🔒 解锁语言</button>
                </div>
              </div>
              <div class="row">
                <input id="wd-country" v-model="baseForm.origin_country_text" name="origin_country" type="text" placeholder="CN, US" style="flex: 1;" />
                <input id="wd-lang" v-model="baseForm.original_language" name="original_language" type="text" aria-label="语言代码" placeholder="zh / en / ja" style="width: 90px;" />
              </div>
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-genres">题材类型（逗号分隔）</label>
                <button v-if="isWorkFieldLocked('genres')" type="button" class="lock-inline-btn" @click="unlockWorkField('genres')">🔒 解锁</button>
              </div>
              <input id="wd-genres" v-model="baseForm.genres_text" name="genres" type="text" />
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-tags">常用标签（逗号分隔）</label>
                <button v-if="isWorkFieldLocked('tags')" type="button" class="lock-inline-btn" @click="unlockWorkField('tags')">🔒 解锁</button>
              </div>
              <input id="wd-tags" v-model="baseForm.tags_text" name="tags" type="text" placeholder="如 悬疑, 权谋, 治愈" />
            </div>
            <div class="field">
              <div class="field-label-row">
                <label for="wd-studios">出品公司 / 播出平台（逗号分隔）</label>
                <button v-if="isWorkFieldLocked('studios')" type="button" class="lock-inline-btn" @click="unlockWorkField('studios')">🔒 解锁</button>
              </div>
              <input id="wd-studios" v-model="baseForm.studios_text" name="studios" type="text" />
            </div>
            <div class="field" style="grid-column: 1 / -1;">
              <div class="field-label-row">
                <label for="wd-aliases">又名 / 别名（以 / 或逗号分隔）</label>
                <button v-if="isWorkFieldLocked('aliases')" type="button" class="lock-inline-btn" @click="unlockWorkField('aliases')">🔒 解锁</button>
              </div>
              <input id="wd-aliases" v-model="baseForm.aliases_text" name="aliases" type="text" />
            </div>
            <div class="field" style="grid-column: 1 / -1;">
              <div class="field-label-row">
                <label for="wd-overview">剧情简介</label>
                <button v-if="isWorkFieldLocked('overview')" type="button" class="lock-inline-btn" @click="unlockWorkField('overview')">🔒 解锁</button>
              </div>
              <textarea id="wd-overview" v-model="baseForm.overview" name="overview" rows="4" />
            </div>
          </div>

          <!-- 演职员与声优编目编辑区（导演 / 编剧·原作 / 主演·声优 + 原名 + 饰演/配音角色 + 顺序调整） -->
          <fieldset class="wd-credits-editor">
            <legend class="sr-only">演职员与声优编目</legend>
            <div class="row" style="justify-content: space-between; margin-bottom: 8px; flex-wrap: wrap; gap: 8px;">
              <div class="row" style="gap: 8px; flex-wrap: wrap;">
                <strong>演职员与声优编目（共 {{ baseForm.credits.length }} 项）</strong>
                <span class="muted" style="font-size: 12px;">覆盖导演、编剧/原作、主演/声优及饰演角色；保存后自动开启演职员锁防重抓覆盖（头像可在下方写真墙点「更换头像」替换）</span>
                <button v-if="isWorkFieldLocked('credits')" type="button" class="lock-inline-btn" @click="unlockWorkField('credits')">🔒 解锁演职员表</button>
              </div>
              <div class="row" style="gap: 6px; flex-wrap: wrap;">
                <button type="button" class="btn btn-sm" @click="addCreditRow('director')">+ 添加导演</button>
                <button type="button" class="btn btn-sm" @click="addCreditRow('writer')">+ 添加编剧/原作</button>
                <button type="button" class="btn btn-sm" @click="addCreditRow('cast')">+ 添加主演/声优</button>
              </div>
            </div>

            <div v-if="baseForm.credits.length > 0" tabindex="0" role="region" aria-label="演职员编目编辑表" class="table-wrapper wd-credits-table-wrap">
              <table>
                <thead>
                  <tr>
                    <th scope="col" style="width: 112px;">职务类型</th>
                    <th scope="col" style="width: 170px;">中文 / 主显示名</th>
                    <th scope="col" style="width: 170px;">外文 / 原语种名</th>
                    <th scope="col">饰演角色 / 配音角色 / 职务说明</th>
                    <th scope="col" style="width: 118px;">顺序 / 移除</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="(cr, cIdx) in baseForm.credits" :key="cr._uid">
                    <td>
                      <select v-model="cr.credit_type" aria-label="演职员职务类型">
                        <option value="director">导演</option>
                        <option value="writer">编剧 / 原作</option>
                        <option value="cast">主演 / 声优</option>
                      </select>
                    </td>
                    <td>
                      <input v-model="cr.name" type="text" placeholder="必填：演职员姓名" aria-label="演职员姓名" />
                    </td>
                    <td>
                      <input v-model="cr.original_name" type="text" placeholder="可选：外文原名" aria-label="外文原名" />
                    </td>
                    <td>
                      <input v-model="cr.role_name" type="text" placeholder="如：饰 宝总 / 配 芙莉莲 / 导演" aria-label="饰演角色或职务" />
                    </td>
                    <td>
                      <div class="row" style="gap: 4px; flex-wrap: nowrap;">
                        <button type="button" class="btn btn-sm" :disabled="cIdx === 0" aria-label="上移" @click="moveCreditRow(cIdx, -1)">↑</button>
                        <button type="button" class="btn btn-sm" :disabled="cIdx === baseForm.credits.length - 1" aria-label="下移" @click="moveCreditRow(cIdx, 1)">↓</button>
                        <button type="button" class="btn btn-sm" style="color: var(--danger);" @click="removeCreditRow(cIdx)">移除</button>
                      </div>
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>
            <div v-else class="muted" style="font-size: 12px;">
              当前暂无演职员记录，可点击右上方按钮手动添加，或解锁后重新抓取多源演职员。
            </div>
          </fieldset>

          <!-- 只读参考信息条：多源评分明细、本地海报资产状态与 TMDB 替代剧集分组顺序 -->
          <div class="wd-readonly-strip">
            <div class="row" style="gap: 8px; flex-wrap: wrap;">
              <span class="muted"><strong>各源抓取评分（只读）：</strong></span>
              <template v-if="Object.keys(work.multi_ratings || {}).length">
                <span v-for="(rv, rsrc) in work.multi_ratings" :key="String(rsrc)" class="badge badge-muted mono">
                  {{ SOURCE_LABELS[String(rsrc)] || rsrc }}: ★{{ rv?.score ?? '-' }} ({{ rv?.votes ?? 0 }}人)
                </span>
              </template>
              <span v-else class="muted">暂无分源评分记录</span>
            </div>
            <div class="row" style="gap: 8px; flex-wrap: wrap; margin-top: 6px;">
              <span class="muted">
                <strong>主海报状态：</strong>
                {{ work.poster_local ? '已本地持久化' : '尚未落盘' }}
                <template v-if="work.poster_source_url"> · 来源 <code class="mono">{{ work.poster_source_url }}</code></template>
              </span>
              <label class="btn btn-sm" style="cursor: pointer;">
                上传替换主海报
                <input type="file" accept="image/*" class="sr-only-input" @change="handleUploadWorkPoster" />
              </label>
            </div>
            <div v-if="work.media_type === 'tv'" style="margin-top: 8px;">
              <template v-if="work.episode_groups?.length">
                <div class="muted" style="margin-bottom: 4px;">
                  <strong>TMDB 替代剧集分组顺序（共 {{ work.episode_groups.length }} 组）：</strong>
                </div>
                <details
                  v-for="eg in work.episode_groups"
                  :key="eg.group_id"
                  class="wd-disclosure-card"
                >
                  <summary>
                    <strong>{{ eg.group_name || eg.group_id }}</strong>
                    <span class="badge badge-muted" style="margin-left: 6px;">{{ EPISODE_GROUP_TYPE_LABELS[eg.group_type] || eg.group_type }}</span>
                    <span class="muted mono" style="margin-left: 6px;">{{ eg.group_count }} 个子分组 · {{ eg.episode_count }} 集 (ID: {{ eg.group_id }})</span>
                  </summary>
                  <div class="wd-disclosure-body">
                    <div v-if="eg.groups?.length">
                      <div v-for="(sg, sgIdx) in eg.groups" :key="sgIdx" style="margin-bottom: 6px;">
                        <div><strong>{{ sg.name || `分组 ${Number(sgIdx) + 1}` }}</strong> <span class="muted">({{ (sg.episodes || []).length }} 集)</span></div>
                        <div class="mono muted" style="font-size: 11px; line-height: 1.6;">
                          {{ (sg.episodes || []).map((x: any) => `#${(x.order ?? 0) + 1}→S${String(x.season_number ?? 0).padStart(2, '0')}E${String(x.episode_number ?? 0).padStart(2, '0')}`).join(' · ') || '无分集映射明细' }}
                        </div>
                      </div>
                    </div>
                    <div v-else class="muted">该分组未附带子集映射明细。</div>
                  </div>
                </details>
              </template>
              <div v-else class="muted">
                <strong>TMDB 替代剧集分组顺序：</strong>该剧上游暂无替代分组记录（仅采用标准分季顺序）。
              </div>
            </div>
          </div>

          <button type="submit" class="btn btn-primary" :disabled="savingBase">
            {{ savingBase ? '保存中...' : '仅保存并锁定变更字段' }}
          </button>
        </form>
      </div>

      <!-- 2. 单季集数与外部 ID 绑定 -->
      <div v-if="editTab === 'seasons'">
        <div class="row" style="margin-bottom: 14px; background: var(--surface-muted); padding: 10px 12px; border-radius: 6px; flex-wrap: wrap;">
          <strong>绑定外部平台 ID：</strong>
          <select v-model.number="extBindForm.season_number">
            <option :value="-1">作品全局</option>
            <option v-for="s in work.seasons || []" :key="s.season_number" :value="s.season_number">
              第 {{ s.season_number }} 季
            </option>
          </select>
          <select v-model="extBindForm.source">
            <option value="douban">豆瓣 ID</option>
            <option v-if="isAnimeWork" value="bangumi">Bangumi ID</option>
            <option value="neodb">NeoDB UUID</option>
            <option value="imdb">IMDb ID</option>
          </select>
          <input v-model="extBindForm.external_id" type="text" placeholder="输入对应平台 ID" style="flex: 1; min-width: 180px;" />
          <button type="button" class="btn btn-primary btn-sm" @click="bindExternalId">保存绑定</button>
        </div>

        <div tabindex="0" role="region" aria-label="单季维护表" class="table-wrapper">
          <table>
            <thead>
              <tr>
                <th scope="col">季号</th>
                <th scope="col">篇章名</th>
                <th scope="col">首播日期</th>
                <th scope="col">正片总集数</th>
                <th scope="col">播期状态 / 续播</th>
                <th scope="col">单季简介</th>
                <th scope="col">裁决来源 / 外部 ID</th>
                <th scope="col">操作</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="s in work.seasons || []" :key="s.season_number">
                <td class="mono"><strong>S{{ s.season_number }}</strong></td>
                <td>
                  <div class="cell-lock-wrap">
                    <input v-model="s.season_name" type="text" style="width: 130px;" />
                    <button v-if="isSeasonFieldLocked(s, 'season_name')" type="button" class="lock-inline-btn" @click="unlockSeasonField(s.season_number, 'season_name')">🔒</button>
                  </div>
                </td>
                <td>
                  <div class="cell-lock-wrap">
                    <input v-model="s.season_air_date" type="text" placeholder="YYYY-MM-DD" style="width: 108px;" />
                    <button v-if="isSeasonFieldLocked(s, 'season_air_date')" type="button" class="lock-inline-btn" @click="unlockSeasonField(s.season_number, 'season_air_date')">🔒</button>
                  </div>
                </td>
                <td>
                  <div class="cell-lock-wrap">
                    <input v-model="s.total_episodes" type="number" min="0" style="width: 72px;" />
                    <button v-if="isSeasonFieldLocked(s, 'total_episodes')" type="button" class="lock-inline-btn" @click="unlockSeasonField(s.season_number, 'total_episodes')">🔒</button>
                  </div>
                </td>
                <td>
                  <div class="cell-lock-wrap">
                    <select v-model="s.season_broadcast_status">
                      <option value="finished">已完结</option>
                      <option value="airing">连载中</option>
                      <option value="upcoming">待开播</option>
                      <option value="unknown">未知</option>
                    </select>
                    <button v-if="isSeasonFieldLocked(s, 'season_broadcast_status')" type="button" class="lock-inline-btn" @click="unlockSeasonField(s.season_number, 'season_broadcast_status')">🔒</button>
                  </div>
                  <label class="row muted" style="gap: 4px; margin-top: 4px; font-size: 11px; cursor: pointer;">
                    <input v-model="s.continuing_announcement" type="checkbox" />
                    <span>官宣续播</span>
                  </label>
                </td>
                <td>
                  <div class="cell-lock-wrap">
                    <input v-model="s.season_overview" type="text" placeholder="单季简介" style="width: 160px;" />
                    <button v-if="isSeasonFieldLocked(s, 'season_overview')" type="button" class="lock-inline-btn" @click="unlockSeasonField(s.season_number, 'season_overview')">🔒</button>
                  </div>
                </td>
                <td class="mono muted" style="font-size: 11px;">
                  <div><span class="badge badge-muted">{{ adjudicationBadgeText(s.adjudication_source) }}</span></div>
                  <div v-if="Object.keys(s.external_ids || {}).length">{{ JSON.stringify(s.external_ids) }}</div>
                </td>
                <td><button type="button" class="btn btn-primary btn-sm" @click="saveSeason(s)">保存变更</button></td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <!-- 3. 分集修正 -->
      <div v-if="editTab === 'episodes'">
        <div tabindex="0" role="region" aria-label="分集编辑表" class="table-wrapper">
          <table>
            <thead>
              <tr>
                <th scope="col">集号</th>
                <th scope="col">中文标题 / 英文原题</th>
                <th scope="col">播出日期</th>
                <th scope="col">时长(分)</th>
                <th scope="col">分集类型 / 正片</th>
                <th scope="col">单集简介</th>
                <th scope="col">保存</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="ep in currentSeasonEpisodes" :key="ep.episode_number">
                <td class="mono"><strong>E{{ ep.episode_number }}</strong></td>
                <td>
                  <div class="cell-lock-wrap" style="margin-bottom: 4px;">
                    <input v-model="ep.episode_title" type="text" placeholder="中文标题" style="width: 180px;" />
                    <button v-if="isEpisodeFieldLocked(ep, 'episode_title')" type="button" class="lock-inline-btn" @click="unlockEpisodeField(ep, 'episode_title')">🔒</button>
                  </div>
                  <div class="cell-lock-wrap">
                    <input v-model="ep.episode_en_title" type="text" placeholder="英文/原名集题" style="width: 180px;" />
                    <button v-if="isEpisodeFieldLocked(ep, 'episode_en_title')" type="button" class="lock-inline-btn" @click="unlockEpisodeField(ep, 'episode_en_title')">🔒</button>
                  </div>
                </td>
                <td>
                  <div class="cell-lock-wrap">
                    <input v-model="ep.episode_air_date" type="text" placeholder="YYYY-MM-DD" style="width: 108px;" />
                    <button v-if="isEpisodeFieldLocked(ep, 'episode_air_date')" type="button" class="lock-inline-btn" @click="unlockEpisodeField(ep, 'episode_air_date')">🔒</button>
                  </div>
                  <div class="cell-lock-wrap" style="margin-top: 4px;">
                    <input
                      v-model="ep._air_time_cst"
                      type="text"
                      placeholder="HH:mm(东八区)"
                      aria-label="分集精确播出时刻(东八区 HH:mm)"
                      style="width: 108px; font-size: 12px;"
                    />
                    <button
                      v-if="isEpisodeFieldLocked(ep, 'episode_air_timestamp')"
                      type="button"
                      class="lock-inline-btn"
                      @click="unlockEpisodeField(ep, 'episode_air_timestamp')"
                    >
                      🔒
                    </button>
                  </div>
                  <div v-if="ep.episode_air_timestamp" style="margin-top: 3px; font-size: 11px;" class="muted">
                    <label style="cursor: pointer;">
                      <input v-model="preserveTimeByEpisode[`${ep.season_number}:${ep.episode_number}`]" type="checkbox" />
                      跨日改期保留时分
                    </label>
                  </div>
                </td>
                <td>
                  <div class="cell-lock-wrap">
                    <input v-model="ep.episode_runtime" type="number" min="1" max="1440" placeholder="分" style="width: 64px;" />
                    <button v-if="isEpisodeFieldLocked(ep, 'episode_runtime')" type="button" class="lock-inline-btn" @click="unlockEpisodeField(ep, 'episode_runtime')">🔒</button>
                  </div>
                </td>
                <td>
                  <div class="cell-lock-wrap" style="margin-bottom: 4px;">
                    <select v-model="ep.episode_type" aria-label="分集类型" @change="onEpisodeTypeChange(ep)">
                      <option value="standard">正片 (standard)</option>
                      <option value="finale">季终集 (finale)</option>
                      <option value="special">特典/番外 (special)</option>
                      <option value="trailer">预告/花絮 (trailer)</option>
                    </select>
                    <button v-if="isEpisodeFieldLocked(ep, 'episode_type')" type="button" class="lock-inline-btn" @click="unlockEpisodeField(ep, 'episode_type')">🔒</button>
                  </div>
                  <div class="cell-lock-wrap">
                    <label class="row" style="gap: 4px; cursor: pointer; font-size: 12px;">
                      <input v-model="ep.is_regular" type="checkbox" @change="onEpisodeRegularChange(ep)" /> 正片
                    </label>
                    <button v-if="isEpisodeFieldLocked(ep, 'is_regular')" type="button" class="lock-inline-btn" @click="unlockEpisodeField(ep, 'is_regular')">🔒</button>
                  </div>
                </td>
                <td>
                  <div class="cell-lock-wrap">
                    <input v-model="ep.episode_overview" type="text" placeholder="单集简介" style="width: 170px;" />
                    <button v-if="isEpisodeFieldLocked(ep, 'episode_overview')" type="button" class="lock-inline-btn" @click="unlockEpisodeField(ep, 'episode_overview')">🔒</button>
                  </div>
                </td>
                <td><button type="button" class="btn btn-primary btn-sm" @click="saveEpisode(ep)">保存变更</button></td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <!-- 4. 多源原始快照同屏对比（动漫含 Bangumi，非动漫仅展示 TMDB / 豆瓣 / NeoDB） -->
      <div v-if="editTab === 'snapshots'">
        <div v-if="loadingSnapshots" class="muted" style="margin-bottom: 10px;">正在加载多源原始快照...</div>
        <div v-if="work.adjudication_summary" class="db-adjudication-note">
          自动裁决记录：{{ work.adjudication_summary }}
        </div>

        <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
          <span class="muted">单源快捷重抓：</span>
          <div class="row">
            <button
              v-for="src in activeSources"
              :key="src"
              type="button"
              class="btn btn-sm"
              :disabled="refreshing"
              @click="handleForceRefresh([src])"
            >
              重抓 {{ SOURCE_LABELS[src] || src }}
            </button>
          </div>
        </div>

        <div tabindex="0" role="region" aria-label="多源快照对比表" class="table-wrapper">
          <table>
            <thead>
              <tr>
                <th scope="col">对比字段</th>
                <th scope="col">当前采纳值</th>
                <th v-for="src in activeSources" :key="src" scope="col">{{ SOURCE_LABELS[src] || src }}</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td><strong>外部条目 ID</strong></td>
                <td class="mono">TMDB {{ work.tmdb_id }}</td>
                <td v-for="src in activeSources" :key="src" class="mono">
                  {{ snapshotsCompareMap[src]?.external_id || '-' }}
                </td>
              </tr>
              <tr>
                <td><strong>标题 / 季名</strong></td>
                <td>{{ work.title }}</td>
                <td v-for="src in activeSources" :key="src">
                  {{ snapshotsCompareMap[src]?.normalized_data?.title || snapshotsCompareMap[src]?.normalized_data?.season_name || '-' }}
                </td>
              </tr>
              <tr>
                <td><strong>原名 / 英文译名</strong></td>
                <td>{{ [work.original_title, work.en_title].filter(Boolean).join(' / ') || '-' }}</td>
                <td v-for="src in activeSources" :key="src">
                  {{ [snapshotsCompareMap[src]?.normalized_data?.original_title, snapshotsCompareMap[src]?.normalized_data?.en_title].filter(Boolean).join(' / ') || '-' }}
                </td>
              </tr>
              <tr>
                <td><strong>又名 / 别名</strong></td>
                <td style="font-size: 12px;">{{ (work.aliases || []).slice(0, 4).join(' / ') || '-' }}</td>
                <td v-for="src in activeSources" :key="src" style="font-size: 12px;">
                  {{ (snapshotsCompareMap[src]?.normalized_data?.aliases || []).slice(0, 4).join(' / ') || '-' }}
                </td>
              </tr>
              <tr>
                <td><strong>首播 / 完结日期</strong></td>
                <td class="mono">{{ work.first_air_date || work.release_year || '-' }}<template v-if="work.end_date"> ~ {{ work.end_date }}</template></td>
                <td v-for="src in activeSources" :key="src" class="mono">
                  {{ snapshotsCompareMap[src]?.normalized_data?.season_air_date || snapshotsCompareMap[src]?.normalized_data?.first_air_date || snapshotsCompareMap[src]?.normalized_data?.year || '-' }}
                </td>
              </tr>
              <tr>
                <td><strong>正片总集数</strong></td>
                <td class="mono"><strong>{{ currentSeason?.total_episodes ?? '-' }}</strong></td>
                <td v-for="src in activeSources" :key="src" class="mono">
                  {{ snapshotsCompareMap[src]?.normalized_data?.total_episodes ?? '-' }}
                  <span v-if="snapshotsCompareMap[src]?.normalized_data?.episodes?.length" class="muted">
                    (明细 {{ snapshotsCompareMap[src].normalized_data.episodes.length }} 集)
                  </span>
                </td>
              </tr>
              <tr>
                <td><strong>片长 / 分级</strong></td>
                <td class="mono">{{ work.episode_run_time ? `${work.episode_run_time}分` : '-' }} · {{ work.content_rating || '-' }}</td>
                <td v-for="src in activeSources" :key="src" class="mono">
                  {{ snapshotsCompareMap[src]?.normalized_data?.episode_run_time ? `${snapshotsCompareMap[src].normalized_data.episode_run_time}分` : '-' }}
                  <template v-if="snapshotsCompareMap[src]?.normalized_data?.content_rating">
                    · {{ snapshotsCompareMap[src].normalized_data.content_rating }}
                  </template>
                </td>
              </tr>
              <tr>
                <td><strong>国家地区 / 语言</strong></td>
                <td class="mono">{{ (work.origin_country || []).join(', ') || '-' }} / {{ work.original_language || '-' }}</td>
                <td v-for="src in activeSources" :key="src" class="mono" style="font-size: 12px;">
                  {{ (snapshotsCompareMap[src]?.normalized_data?.origin_country || snapshotsCompareMap[src]?.normalized_data?.countries || snapshotsCompareMap[src]?.normalized_data?.area || []).join(', ') || '-' }}
                </td>
              </tr>
              <tr>
                <td><strong>类型 / 标签</strong></td>
                <td style="font-size: 12px;">{{ [...(work.genres || []), ...(work.tags || []).slice(0, 4)].join(' / ') || '-' }}</td>
                <td v-for="src in activeSources" :key="src" style="font-size: 12px;">
                  {{ [...(snapshotsCompareMap[src]?.normalized_data?.genres || []), ...(snapshotsCompareMap[src]?.normalized_data?.tags || []).slice(0, 4)].join(' / ') || '-' }}
                </td>
              </tr>
              <tr>
                <td><strong>出品 / 播出平台</strong></td>
                <td style="font-size: 12px;">{{ (work.studios || []).slice(0, 4).join(' / ') || '-' }}</td>
                <td v-for="src in activeSources" :key="src" style="font-size: 12px;">
                  {{ (snapshotsCompareMap[src]?.normalized_data?.studios || []).slice(0, 4).join(' / ') || '-' }}
                </td>
              </tr>
              <tr>
                <td><strong>演职员抓取摘要</strong></td>
                <td style="font-size: 12px;">{{ summarizeSnapshotCredits({ credits: work.credits }) }}</td>
                <td v-for="src in activeSources" :key="src" style="font-size: 12px;">
                  {{ summarizeSnapshotCredits(snapshotsCompareMap[src]?.normalized_data) }}
                </td>
              </tr>
              <tr>
                <td><strong>评分 / 评价人数</strong></td>
                <td class="mono">★{{ work.community_rating ?? '-' }}</td>
                <td v-for="src in activeSources" :key="src" class="mono">
                  <span v-if="snapshotsCompareMap[src]?.normalized_data?.rating?.score">
                    ★{{ snapshotsCompareMap[src].normalized_data.rating.score }} ({{ snapshotsCompareMap[src].normalized_data.rating.votes || 0 }})
                  </span>
                  <span v-else class="muted">-</span>
                </td>
              </tr>
              <tr>
                <td><strong>最近抓取时间</strong></td>
                <td class="mono muted">{{ work.last_synced_at?.slice(0, 19) || '-' }}</td>
                <td v-for="src in activeSources" :key="src" class="mono muted">
                  {{ snapshotsCompareMap[src]?.fetched_at?.slice(0, 19) || '-' }}
                </td>
              </tr>
            </tbody>
          </table>
        </div>

        <!-- 各源完整抓取快照 JSON 折叠查阅（含全部规范化字段与按需原始响应） -->
        <div style="margin-top: 14px;">
          <div class="row" style="justify-content: space-between; margin-bottom: 8px; flex-wrap: wrap; gap: 8px;">
            <div>
              <strong>各源完整抓取快照 JSON 明细（共 {{ (work.source_snapshots || []).length }} 份）</strong>
              <span class="muted" style="font-size: 12px; margin-left: 8px;">点击任意快照即可展开查阅上游抓取到的全部原始与规范化字段</span>
            </div>
            <button
              v-if="!rawSnapshotsLoaded && (work.source_snapshots || []).length > 0"
              type="button"
              class="btn btn-sm"
              :disabled="loadingRawSnapshots"
              @click="ensureSnapshotsLoaded(true, true)"
            >
              {{ loadingRawSnapshots ? '加载原始响应中...' : '加载上游原始响应 (raw_payload)' }}
            </button>
          </div>

          <details
            v-for="sn in work.source_snapshots || []"
            :key="`${sn.source}-${sn.season_number}`"
            class="wd-disclosure-card"
          >
            <summary>
              <strong>{{ SOURCE_LABELS[sn.source] || sn.source }}</strong>
              <span class="badge badge-muted" style="margin-left: 6px;">
                {{ sn.season_number === -1 ? '作品全局 (S-1)' : `第 ${sn.season_number} 季 (S${sn.season_number})` }}
              </span>
              <span class="mono muted" style="margin-left: 8px;">ID: {{ sn.external_id || '-' }} · 抓取于 {{ sn.fetched_at?.slice(0, 19) || '-' }}</span>
            </summary>
            <div class="wd-disclosure-body">
              <div class="muted" style="margin-bottom: 4px; font-size: 12px;"><strong>规范化提取数据 (normalized_data)：</strong></div>
              <pre class="wd-json-pre" role="region" :aria-label="`${sn.source} S${sn.season_number} 规范化快照 JSON`" tabindex="0"><code>{{ JSON.stringify(sn.normalized_data || {}, null, 2) }}</code></pre>
              <template v-if="sn.raw_payload && Object.keys(sn.raw_payload).length > 0">
                <div class="muted" style="margin: 8px 0 4px; font-size: 12px;"><strong>上游原始响应 (raw_payload)：</strong></div>
                <pre class="wd-json-pre" role="region" :aria-label="`${sn.source} S${sn.season_number} 上游原始 JSON`" tabindex="0"><code>{{ JSON.stringify(sn.raw_payload, null, 2) }}</code></pre>
              </template>
            </div>
          </details>
        </div>
      </div>
    </section>

    <div v-if="loading && !work" class="db-detail-shell db-loading-state">
      正在加载作品详情...
    </div>

    <!-- 豆瓣书页感核心阅读画布 -->
    <article v-if="work" class="db-detail-shell">
      <!-- 标题栏：此刻的生活 (2026) -->
      <div class="db-heading-row">
        <h1 class="db-main-title">
          <span>{{ work.title }}</span>
          <span
            v-if="work.original_title && work.original_title !== work.title"
            class="db-orig-title"
          >
            {{ work.original_title }}
          </span>
          <span v-if="work.release_year" class="db-main-year">({{ work.release_year }})</span>
        </h1>
      </div>

      <!-- 豆瓣经典黄金三栏：左海报 + 中编目键值表 + 右星级直方图 -->
      <div class="db-top-grid">
        <!-- 左栏：主海报（悬停浮现更换按钮，阅读态零干扰） -->
        <div :class="['db-poster-box', { 'is-editing': editMode }]">
          <img
            v-if="work.poster_url"
            :src="work.poster_url"
            :alt="work.title"
            fetchpriority="high"
          />
          <div v-else class="work-poster-fallback db-poster-empty">
            <div>{{ work.title }}</div>
            <small>暂无本地海报</small>
          </div>
          <label class="db-poster-overlay-btn">
            <svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true">
              <path d="M3.5 6.5A1.5 1.5 0 0 1 5 5h1.6l1.1-1.5h4.6L13.4 5H15a1.5 1.5 0 0 1 1.5 1.5v8A1.5 1.5 0 0 1 15 16H5a1.5 1.5 0 0 1-1.5-1.5v-8Z" />
              <circle cx="10" cy="10.5" r="2.6" />
            </svg>
            <span>更换海报</span>
            <input type="file" accept="image/*" class="sr-only-input" @change="handleUploadWorkPoster" />
          </label>
        </div>

        <!-- 中栏：豆瓣原味编目信息列表 -->
        <div class="db-meta-list">
          <!-- 多季切换（仅超过 1 个正片季时展示） -->
          <div v-if="work.media_type === 'tv' && regularSeasons.length > 1" class="db-season-bar">
            <span class="db-meta-label">分季:</span>
            <div class="db-season-pills">
              <button
                v-for="s in work.seasons"
                :key="s.season_number"
                type="button"
                :class="['db-season-pill', { active: selectedSeasonNum === s.season_number }]"
                @click="selectedSeasonNum = s.season_number"
              >
                {{ s.season_number === 0 ? '特典' : `第 ${s.season_number} 季` }}
              </button>
            </div>
          </div>

          <div v-if="work.directors?.length" class="db-meta-row">
            <span class="db-meta-label">导演:</span>
            <span class="db-meta-val">
              <template v-for="(d, idx) in work.directors" :key="d.person_id">
                <span class="db-person-text">{{ d.name }}</span>
                <span v-if="Number(idx) < work.directors.length - 1" class="db-slash">/</span>
              </template>
            </span>
          </div>

          <div v-if="work.writers?.length" class="db-meta-row">
            <span class="db-meta-label">编剧:</span>
            <span class="db-meta-val">
              <template v-for="(w, idx) in work.writers" :key="w.person_id">
                <span class="db-person-text">{{ w.name }}</span>
                <span v-if="Number(idx) < work.writers.length - 1" class="db-slash">/</span>
              </template>
            </span>
          </div>

          <div v-if="work.cast?.length" class="db-meta-row">
            <span class="db-meta-label">主演:</span>
            <span class="db-meta-val">
              <template v-for="(c, idx) in displayedCastNames" :key="c.person_id">
                <span class="db-person-text">{{ c.name }}</span>
                <span v-if="Number(idx) < displayedCastNames.length - 1" class="db-slash">/</span>
              </template>
              <template v-if="work.cast.length > 5">
                <span class="db-slash">/</span>
                <button
                  type="button"
                  class="db-more-link"
                  @click="showAllCastText = !showAllCastText"
                >
                  {{ showAllCastText ? '收起' : '更多...' }}
                </button>
              </template>
            </span>
          </div>

          <div v-if="work.genres?.length" class="db-meta-row">
            <span class="db-meta-label">类型:</span>
            <span class="db-meta-val">{{ work.genres.join(' / ') }}</span>
          </div>

          <div v-if="displayStudios.length" class="db-meta-row">
            <span class="db-meta-label">{{ work.media_type === 'movie' ? '出品:' : '出品/播出:' }}</span>
            <span class="db-meta-val">{{ displayStudios.join(' / ') }}</span>
          </div>

          <div v-if="work.countries_zh?.length || work.origin_country?.length" class="db-meta-row">
            <span class="db-meta-label">制片国家/地区:</span>
            <span class="db-meta-val">{{ (work.countries_zh?.length ? work.countries_zh : work.origin_country).join(' / ') }}</span>
          </div>

          <div v-if="work.language_zh || work.original_language" class="db-meta-row">
            <span class="db-meta-label">语言:</span>
            <span class="db-meta-val">{{ work.language_zh || work.original_language }}</span>
          </div>

          <div v-if="work.media_type === 'movie'" class="db-meta-row">
            <span class="db-meta-label">上映日期:</span>
            <span class="db-meta-val">
              {{ work.theatrical_date || work.first_air_date || '未知' }}
              <template v-if="work.digital_date"> · 流媒体 {{ work.digital_date }}</template>
              <template v-if="work.physical_date"> · 蓝光 {{ work.physical_date }}</template>
            </span>
          </div>
          <div v-else class="db-meta-row">
            <span class="db-meta-label">首播:</span>
            <span class="db-meta-val">
              {{ currentSeason?.season_air_date || work.first_air_date || '未知' }}<template v-if="work.countries_zh?.[0]">({{ work.countries_zh[0] }})</template>
            </span>
          </div>

          <div v-if="work.media_type === 'tv' && currentSeason" class="db-meta-row">
            <span class="db-meta-label">集数:</span>
            <span class="db-meta-val">{{ currentSeason.total_episodes ?? currentSeason.regular_episode_count ?? '-' }}</span>
          </div>

          <div v-if="work.episode_run_time" class="db-meta-row">
            <span class="db-meta-label">{{ work.media_type === 'movie' ? '片长:' : '单集片长:' }}</span>
            <span class="db-meta-val">{{ work.episode_run_time }}分钟</span>
          </div>

          <div v-if="displayAliases.length" class="db-meta-row">
            <span class="db-meta-label">又名:</span>
            <span class="db-meta-val">{{ displayAliases.join(' / ') }}</span>
          </div>

          <div v-if="work.external_ids?.imdb_id" class="db-meta-row">
            <span class="db-meta-label">IMDb:</span>
            <a
              class="db-imdb-link"
              :href="`https://www.imdb.com/title/${work.external_ids.imdb_id}/`"
              target="_blank"
              rel="noopener"
            >
              {{ work.external_ids.imdb_id }}
            </a>
          </div>
        </div>

        <!-- 右栏：豆瓣矢量星级评分 + 紧贴数值条形图 + 外部源直达 -->
        <aside class="db-rating-panel" aria-label="作品评分">
          <template v-if="primaryRatingInfo">
            <div class="db-rating-caption">
              <span>{{ primaryRatingInfo.label }}</span>
              <span v-if="primaryRatingInfo.isEstimated" class="db-rating-est-tag" title="上游仅提供均分，星级条为参考分布">参考分布</span>
            </div>

            <div class="db-rating-hero">
              <strong class="db-rating-num">{{ primaryRatingInfo.score.toFixed(1) }}</strong>
              <div class="db-rating-right">
                <!-- 高精度 0.5 星矢量五角星 -->
                <div class="db-svg-stars" :aria-label="`评分 ${primaryRatingInfo.score.toFixed(1)} / 10`">
                  <svg
                    v-for="(state, sIdx) in getStarStates(primaryRatingInfo.score)"
                    :key="sIdx"
                    class="db-star-icon"
                    viewBox="0 0 24 24"
                    aria-hidden="true"
                  >
                    <defs v-if="state === 'half'">
                      <linearGradient :id="`half-star-${work.id}-${sIdx}`" x1="0" x2="1" y1="0" y2="0">
                        <stop offset="50%" stop-color="var(--douban-star)" />
                        <stop offset="50%" stop-color="#e4e6eb" />
                      </linearGradient>
                    </defs>
                    <path
                      :fill="state === 'full' ? 'var(--douban-star)' : state === 'half' ? `url(#half-star-${work.id}-${sIdx})` : '#e4e6eb'"
                      d="M12 2.25c.43 0 .82.25 1.01.64l2.53 5.13 5.66.82c.43.06.79.36.92.78.14.41.03.87-.28 1.17l-4.1 3.99.97 5.64c.07.43-.1.86-.45 1.12-.35.25-.82.29-1.2.09L12 18.96l-5.06 2.67c-.38.2-.85.16-1.2-.09a1.12 1.12 0 0 1-.45-1.12l.97-5.64-4.1-3.99a1.12 1.12 0 0 1-.28-1.17c.13-.42.49-.72.92-.78l5.66-.82 2.53-5.13c.19-.39.58-.64 1.01-.64Z"
                    />
                  </svg>
                </div>

                <a
                  v-if="primaryRatingUrl"
                  :href="primaryRatingUrl"
                  target="_blank"
                  rel="noopener"
                  class="db-votes-link"
                >
                  {{ primaryRatingInfo.votes > 0 ? `${primaryRatingInfo.votes}人评价` : '查看原网页' }}
                </a>
                <div v-else class="db-votes-text">
                  {{ primaryRatingInfo.votes > 0 ? `${primaryRatingInfo.votes}人评价` : '权威源评分' }}
                </div>
              </div>
            </div>

            <!-- 豆瓣原版比例星级分布条：百分比紧贴色条右端 -->
            <div class="db-star-bars">
              <div v-for="(pct, i) in primaryRatingInfo.weights" :key="i" class="db-star-bar-row">
                <span class="db-star-bar-label">{{ 5 - i }}星</span>
                <div class="db-star-bar-inline">
                  <div
                    class="db-star-bar-fill"
                    :style="{ width: `${Math.max(0.15, (pct / primaryRatingInfo.maxWeight) * 6.4).toFixed(2)}rem` }"
                  />
                  <span class="db-star-bar-pct">{{ pct }}%</span>
                </div>
              </div>
            </div>
          </template>
          <div v-else class="db-no-rating">暂无有效评分</div>

          <!-- 多源评分与外部权威页直达胶囊 -->
          <div v-if="externalSourceLinks.length > 0" class="db-ext-sources">
            <template v-for="item in externalSourceLinks" :key="item.key">
              <a
                v-if="item.url"
                :href="item.url"
                target="_blank"
                rel="noopener"
                :class="['db-source-chip', `is-${item.key}`]"
                :title="item.votes > 0 ? `${item.label}：${item.votes} 人评价（点击跳转原网页）` : `打开 ${item.label} 条目页`"
              >
                <span class="db-source-name">{{ item.label }}</span>
                <strong v-if="item.score" class="db-source-score">{{ item.score }}</strong>
                <span class="db-source-arrow" aria-hidden="true">↗</span>
              </a>
              <span
                v-else
                :class="['db-source-chip', `is-${item.key}`]"
              >
                <span class="db-source-name">{{ item.label }}</span>
                <strong v-if="item.score" class="db-source-score">{{ item.score }}</strong>
              </span>
            </template>
          </div>
        </aside>
      </div>

      <!-- 剧情简介（绿标题 + 标准首行两字缩进） -->
      <section class="db-section">
        <h2 class="db-section-title">
          <span>{{ work.title }}的剧情简介</span>
          <span class="db-title-dots" aria-hidden="true">· · · · · ·</span>
        </h2>
        <div v-if="overviewParagraphs.length > 0" class="db-synopsis">
          <p v-for="(para, idx) in overviewParagraphs" :key="idx">{{ para }}</p>
        </div>
        <div v-else class="db-synopsis is-empty">暂无剧情简介。</div>
      </section>

      <!-- 演职员写真墙（桌面端严格 6 等分对称网格 + 人脸防裁切构图） -->
      <section v-if="allCelebrities.length > 0" class="db-section">
        <h2 class="db-section-title">
          <span>{{ work.title }}的演职员</span>
          <span class="db-title-dots" aria-hidden="true">· · · · · ·</span>
          <span class="db-title-paren">
            (
            <button
              v-if="allCelebrities.length > 6"
              type="button"
              class="db-section-more"
              @click="showAllCelebrities = !showAllCelebrities"
            >
              {{ showAllCelebrities ? '收起' : `全部 ${allCelebrities.length}` }}
            </button>
            <span v-else>全部 {{ allCelebrities.length }}</span>
            )
          </span>
        </h2>

        <div class="db-celebrities-grid">
          <div
            v-for="person in displayedCelebrities"
            :key="`${person.person_id}-${person.order}`"
            class="db-celebrity-card"
          >
            <div class="db-celebrity-photo-wrap">
              <img
                v-if="person.avatar_url"
                :src="person.avatar_url"
                :alt="person.name"
                loading="lazy"
              />
              <div v-else class="db-celebrity-fallback" aria-hidden="true">
                <svg viewBox="0 0 48 48" fill="none">
                  <circle cx="24" cy="17" r="8.5" fill="#cbd5e1" />
                  <path d="M9.5 41c1.8-7.4 7.6-11.5 14.5-11.5S36.7 33.6 38.5 41" fill="#cbd5e1" />
                </svg>
                <span class="db-fallback-initial">{{ person.name.slice(0, 1) }}</span>
              </div>
              <label v-if="editMode" class="db-celebrity-upload">
                <span>更换头像</span>
                <input
                  type="file"
                  accept="image/*"
                  class="sr-only-input"
                  @change="handleUploadPersonAvatar(person.person_id, $event)"
                />
              </label>
            </div>
            <div class="db-celebrity-name" :title="person.name">{{ person.name }}</div>
            <div class="db-celebrity-role" :title="formatRoleLabel(person)">{{ formatRoleLabel(person) }}</div>
          </div>
        </div>
      </section>

      <!-- 豆瓣风分集导览（集数快捷胶囊 + 书页式分集剧情卡片，告别生硬后台大表格） -->
      <section v-if="work.media_type === 'tv' && currentSeason" class="db-section">
        <h2 class="db-section-title">
          <span>
            {{ work.title }}{{ regularSeasons.length > 1 ? ` ${currentSeason.season_name || `第 ${currentSeason.season_number} 季`}` : '' }}的分集短评与剧情
          </span>
          <span class="db-title-dots" aria-hidden="true">· · · · · ·</span>
          <span class="db-title-paren">
            ( 共 {{ currentSeason.total_episodes ?? currentSeason.regular_episode_count }} 集<template v-if="currentSeason.aired_regular_count"> · 已播 {{ currentSeason.aired_regular_count }} 集</template> )
          </span>
        </h2>

        <div v-if="loadingSeasonEpisodes" class="db-synopsis is-empty">正在加载本季分集明细...</div>
        <template v-else-if="currentSeasonEpisodes.length > 0">
          <!-- 经典豆瓣集数选集方块栏 -->
          <nav class="db-ep-selector" aria-label="分集快捷选集">
            <button
              type="button"
              :class="['db-ep-pill', { active: focusedEpisodeNum === null }]"
              @click="focusedEpisodeNum = null"
            >
              全部
            </button>
            <button
              v-for="ep in currentSeasonEpisodes"
              :key="ep.episode_number"
              type="button"
              :class="['db-ep-pill', { active: focusedEpisodeNum === ep.episode_number, 'is-extra': !ep.is_regular }]"
              @click="toggleEpisodeFocus(ep.episode_number)"
            >
              {{ ep.episode_number }}集
            </button>
          </nav>

          <!-- 书页感分集剧情列表 -->
          <div class="db-ep-list">
            <div v-for="ep in visibleEpisodes" :key="ep.episode_number" class="db-ep-item">
              <div class="db-ep-num-badge">
                第 {{ String(ep.episode_number).padStart(2, '0') }} 集
              </div>
              <div class="db-ep-body">
                <div class="db-ep-head">
                  <h3 class="db-ep-title">
                    {{ ep.episode_title || ep.episode_en_title || `第 ${ep.episode_number} 集` }}
                  </h3>
                  <span v-if="!ep.is_regular" class="db-ep-extra-tag">{{ ep.episode_type || '特典' }}</span>
                  <div class="db-ep-meta">
                    <span v-if="ep.episode_air_date">{{ ep.episode_air_date }}</span>
                    <span v-if="ep.episode_runtime">{{ ep.episode_runtime }}分钟</span>
                  </div>
                </div>
                <p v-if="ep.episode_overview" class="db-ep-desc">{{ ep.episode_overview }}</p>
                <p v-else class="db-ep-desc is-empty">暂无单集剧情简介</p>
              </div>
            </div>
          </div>

          <div v-if="focusedEpisodeNum === null && currentSeasonEpisodes.length > 6" class="db-ep-more-bar">
            <button type="button" class="db-ep-more-btn" @click="showAllEpisodes = !showAllEpisodes">
              {{ showAllEpisodes ? '收起分集列表 ▴' : `展开全部 ${currentSeasonEpisodes.length} 集分集剧情 ▾` }}
            </button>
          </div>
        </template>
        <div v-else class="db-synopsis is-empty">当前季暂无逐集明细。</div>
      </section>
    </article>
  </div>
</template>

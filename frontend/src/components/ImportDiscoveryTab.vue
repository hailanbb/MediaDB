<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { apiDownloadFile, apiFetch, formatDateTimeCST, getToken } from '../api'

const emit = defineEmits<{ (e: 'notify', msg: string, kind?: 'ok' | 'error'): void }>()
const props = defineProps<{ presetJobId?: number }>()
const detailPanel = ref<HTMLElement>()

const jobName = ref('存量片单批量导入')
const defaultMediaType = ref<'tv' | 'movie'>('tv')
const jobs = ref<any[]>([])
const syncing = ref(false)
const previewing = ref(false)
const uploading = ref(false)
const pendingFile = ref<File | null>(null)
const previewReport = ref<any>(null)
const lastUploadReport = ref<any>(null)
const deduplicating = ref(false)
const cancellingJobId = ref<number | null>(null)
let previewSeq = 0
let jobsPollTimer: number | undefined

const activeRunningJobsCount = computed(() => {
  return jobs.value.filter((j) => j.status === 'running' || j.status === 'queued').length
})

const canConfirmUpload = computed(() => {
  return Boolean(
    !uploading.value &&
      !previewing.value &&
      pendingFile.value &&
      previewReport.value &&
      previewReport.value.valid_count > 0 &&
      previewReport.value.default_media_type === defaultMediaType.value
  )
})

// Emby 服务器 API 差量同步状态
const runtimeCfg = ref<any>(null)
const showEmbyConfig = ref(false)
const testingEmby = ref(false)
const savingEmby = ref(false)
const scanningEmby = ref(false)
const syncingEmby = ref(false)
const pausingEmby = ref(false)
const embyServerInfo = ref<any>(null)
const embyLibraries = ref<any[]>([])
const embyScanResult = ref<any>(null)
const embySyncReceipt = ref<{ auto_sync?: any; manual_sync?: any; staged_progress?: any; expansion_gate?: any }>({})
const embySyncIdemKey = ref(`emby-sync-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`)

// 批次异常/全部明细游标分页抽屉（支持 201+ 条稳定翻页与安全预览重试）
const detailJob = ref<any>(null)
const detailStatusFilter = ref<'issues' | 'failed' | 'partial' | 'all'>('issues')
const detailItems = ref<any[]>([])
const detailTotal = ref(0)
const detailSnapshotAt = ref('')
const detailNextAfterId = ref<number | null>(null)
const detailHasMore = ref(false)
const detailCursorStack = ref<number[]>([0])
const detailLoading = ref(false)
const retryPreview = ref<any>(null)
const retryBusy = ref(false)
const retryIdemKey = ref('')

const embyConfigured = computed(() => {
  const c = runtimeCfg.value?.emby
  return Boolean(c?.base_url?.trim() && (c?.api_key?.trim() || c?.api_key_configured))
})

const FORMAT_LABELS: Record<string, string> = {
  emby_api: 'Emby 手动同步',
  emby_auto: 'Emby 定时同步',
  retry: '异常重试批次',
  xlsx: 'Excel (.xlsx)',
  csv: 'CSV 表格',
  json: 'JSON 清单',
  text: '智能文本',
  api: '外部 API 推送',
}

async function loadAll() {
  try {
    const [j, settings, embySt] = await Promise.all([
      apiFetch('/api/admin/imports/jobs'),
      apiFetch('/api/admin/settings'),
      apiFetch('/api/admin/imports/emby/status').catch(() => ({})),
    ])
    jobs.value = j
    embySyncReceipt.value = embySt || {}
    const rt = settings.runtime_config
    if (rt?.emby?.api_key_configured) {
      rt.emby.api_key = ''
    }
    runtimeCfg.value = rt
    if (!runtimeCfg.value.emby) {
      runtimeCfg.value.emby = {
        enabled: false,
        base_url: '',
        api_key: '',
        selected_library_ids: [],
        resolve_imdb_fallback: true,
        auto_sync_enabled: false,
        auto_sync_interval_hours: 12,
        staged_batch_enabled: true,
        batch_release_limit: 100,
        pause_new_batches: false,
      }
    } else {
      if (runtimeCfg.value.emby.staged_batch_enabled === undefined) runtimeCfg.value.emby.staged_batch_enabled = true
      if (runtimeCfg.value.emby.batch_release_limit === undefined) runtimeCfg.value.emby.batch_release_limit = 100
      if (runtimeCfg.value.emby.pause_new_batches === undefined) runtimeCfg.value.emby.pause_new_batches = false
    }
    if (!embyConfigured.value) {
      showEmbyConfig.value = true
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function testAndLoadEmbyLibraries() {
  if (!runtimeCfg.value?.emby) return
  testingEmby.value = true
  try {
    const res = await apiFetch('/api/admin/emby/test', {
      method: 'POST',
      body: JSON.stringify({ emby: runtimeCfg.value.emby }),
    })
    if (res.ok) {
      embyServerInfo.value = res.server
      embyLibraries.value = res.libraries || []
      runtimeCfg.value.emby.enabled = true
      emit('notify', `已连接 Emby「${res.server?.server_name}」(v${res.server?.version})，读取到 ${embyLibraries.value.length} 个媒体库`, 'ok')
    } else {
      emit('notify', `Emby 连接失败：${res.error}`, 'error')
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    testingEmby.value = false
  }
}

function toggleLibrarySelection(libId: string) {
  const arr: string[] = runtimeCfg.value.emby.selected_library_ids || []
  const idx = arr.indexOf(libId)
  if (idx >= 0) {
    arr.splice(idx, 1)
  } else {
    arr.push(libId)
  }
  runtimeCfg.value.emby.selected_library_ids = [...arr]
}

async function saveEmbySettings() {
  if (!runtimeCfg.value?.emby) return
  runtimeCfg.value.emby.enabled = Boolean(
    runtimeCfg.value.emby.base_url?.trim() &&
      (runtimeCfg.value.emby.api_key?.trim() || runtimeCfg.value.emby.api_key_configured)
  )
  savingEmby.value = true
  try {
    await apiFetch('/api/admin/settings/runtime', {
      method: 'PUT',
      body: JSON.stringify({ emby: runtimeCfg.value.emby }),
    })
    emit('notify', 'Emby 服务器连接与定时差量同步配置已保存（留空密钥已自动保留原值）', 'ok')
    await loadAll()
    if (embyConfigured.value) {
      showEmbyConfig.value = false
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    savingEmby.value = false
  }
}

async function handleScanEmbyDelta() {
  if (!embyConfigured.value) {
    showEmbyConfig.value = true
    emit('notify', '请先填写并保存 Emby 服务器地址与 API Key', 'error')
    return
  }
  scanningEmby.value = true
  try {
    // 扫描前先确保持久化当前勾选配置
    runtimeCfg.value.emby.enabled = true
    await apiFetch('/api/admin/settings/runtime', {
      method: 'PUT',
      body: JSON.stringify({ emby: runtimeCfg.value.emby }),
    })
    const res = await apiFetch('/api/admin/imports/emby/scan', {
      method: 'POST',
      body: JSON.stringify({ library_ids: runtimeCfg.value.emby.selected_library_ids }),
    })
    embyScanResult.value = res
    if (res.libraries?.length) {
      embyLibraries.value = res.libraries
    }
    if (res.scope_status && res.scope_status !== 'ok') {
      emit('notify', res.empty_scope_reason || 'Emby 媒体库范围无效或为空，已中止扫描', 'error')
    } else {
      emit(
        'notify',
        `扫描完成：有效 ${res.resolved_unique_total} 部，已在库 ${res.already_in_db_count}，在途 ${res.already_queued_count || 0}，失败隔离 ${res.quarantined_failed_count || 0}，待新增 ${res.new_count} 部`,
        'ok'
      )
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    scanningEmby.value = false
  }
}

async function handleExecuteEmbySync(mode: 'delta' | 'all', releaseStagedOnly = false) {
  if (mode === 'all' && !confirm('确定要将 Emby 全部有效作品（含本地已入库作品）重新排入后台刷新队列吗？日常扩库推荐使用分批导入新增作品。')) {
    return
  }
  syncingEmby.value = true
  try {
    const batchLimitVal = Number(runtimeCfg.value?.emby?.batch_release_limit ?? 100)
    const res = await apiFetch('/api/admin/imports/emby/sync', {
      method: 'POST',
      body: JSON.stringify({
        mode,
        library_ids: runtimeCfg.value?.emby?.selected_library_ids || [],
        batch_limit: mode === 'delta' && runtimeCfg.value?.emby?.staged_batch_enabled && batchLimitVal > 0 ? batchLimitVal : undefined,
        idempotency_key: embySyncIdemKey.value,
        release_staged_only: releaseStagedOnly,
      }),
    })
    embySyncIdemKey.value = `emby-sync-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    if (res.scan && Object.keys(res.scan).length > 0) {
      embyScanResult.value = res.scan
    }
    emit('notify', res.message || '已触发 Emby 同步任务', res.paused ? 'error' : 'ok')
    await loadAll()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    syncingEmby.value = false
  }
}

async function handleToggleEmbyPause(nextPaused: boolean) {
  pausingEmby.value = true
  try {
    const res = await apiFetch('/api/admin/imports/emby/pause', {
      method: 'POST',
      body: JSON.stringify({ paused: nextPaused }),
    })
    if (runtimeCfg.value?.emby) {
      runtimeCfg.value.emby.pause_new_batches = Boolean(res.paused)
    }
    emit(
      'notify',
      res.paused
        ? `已暂停后续 Emby 新批次发放（待发清单保留 ${res.staged_pending_count || 0} 部，已入队任务照常执行）`
        : `已恢复 Emby 新批次放行（当前待发 ${res.staged_pending_count || 0} 部）`,
      'ok'
    )
    await loadAll()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    pausingEmby.value = false
  }
}

function clearPendingFile() {
  previewSeq += 1
  pendingFile.value = null
  previewReport.value = null
}

async function runFilePreview(file: File, targetMediaType: 'tv' | 'movie', notifyOnSuccess = true) {
  const reqSeq = ++previewSeq
  previewing.value = true
  previewReport.value = null
  const fd = new FormData()
  fd.append('file', file)
  fd.append('default_media_type', targetMediaType)
  try {
    const res = await apiFetch('/api/admin/imports/preview', {
      method: 'POST',
      body: fd,
    })
    if (reqSeq !== previewSeq) return
    previewReport.value = res
    if (notifyOnSuccess) {
      emit(
        'notify',
        `[${String(res.source_format || '').toUpperCase()}] 预览完成（默认 ${res.default_media_type}）：有效 ${res.valid_count}、重复 ${res.duplicate_count}、拒收 ${res.rejected_count}`,
        res.valid_count > 0 ? 'ok' : 'error'
      )
    }
  } catch (e: any) {
    if (reqSeq === previewSeq) {
      pendingFile.value = null
      previewReport.value = null
      emit('notify', e.message, 'error')
    }
  } finally {
    if (reqSeq === previewSeq) {
      previewing.value = false
    }
  }
}

watch(defaultMediaType, (nextType) => {
  // 切换默认类型时立即作废旧预览，若已选文件则按新类型自动重新解析
  previewReport.value = null
  if (pendingFile.value) {
    void runFilePreview(pendingFile.value, nextType, false)
  }
})

async function handleFileSelected(ev: Event) {
  const input = ev.target as HTMLInputElement
  const file = input.files?.[0]
  if (!file) return
  pendingFile.value = file
  lastUploadReport.value = null
  try {
    await runFilePreview(file, defaultMediaType.value, true)
  } finally {
    input.value = ''
  }
}

async function confirmFileUpload() {
  const file = pendingFile.value
  const preview = previewReport.value
  if (!file || !preview || preview.default_media_type !== defaultMediaType.value) {
    emit('notify', '默认类型已变更或预览已失效，请重新预览后再确认导入', 'error')
    return
  }
  uploading.value = true
  const fd = new FormData()
  fd.append('file', file)
  fd.append('job_name', jobName.value.trim() ? `${jobName.value.trim()} (${file.name})` : `文件导入：${file.name}`)
  fd.append('default_media_type', preview.default_media_type)
  if (preview.preview_digest) fd.append('expected_preview_digest', String(preview.preview_digest))
  if (preview.default_media_type) fd.append('expected_media_type', String(preview.default_media_type))
  if (preview.parser_version) fd.append('expected_parser_version', String(preview.parser_version))
  try {
    const res = await apiFetch('/api/admin/imports/upload', {
      method: 'POST',
      body: fd,
    })
    lastUploadReport.value = res
    previewReport.value = null
    pendingFile.value = null
    emit(
      'notify',
      `[${res.source_format.toUpperCase()}] 已入队 ${res.parsed_count} 部（剧集 ${res.tv_count} / 电影 ${res.movie_count}，重复 ${res.duplicate_count || 0}，拒收 ${res.rejected_count || 0}），任务 #${res.job_id}`,
      'ok'
    )
    await loadAll()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    uploading.value = false
  }
}

async function downloadTemplate(fmt: 'xlsx' | 'csv' | 'json') {
  try {
    await apiDownloadFile(`/api/admin/imports/template?fmt=${fmt}`, `mediadb_import_template.${fmt}`)
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function syncTrending() {
  syncing.value = true
  try {
    const res = await apiFetch('/api/admin/imports/sync-trending', { method: 'POST' })
    if (res.note) {
      emit('notify', res.note, 'error')
    } else {
      emit(
        'notify',
        `热门同步完成：TMDB 热门剧集 ${res.enqueued_tv} 部、电影 ${res.enqueued_movie} 部、豆瓣/Bangumi 自动匹配入队 ${res.auto_matched_external} 部`,
        'ok'
      )
    }
    await loadAll()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    syncing.value = false
  }
}

function jobProgressPercent(j: any): number {
  const total = Number(j?.total_count || 0)
  const done = Number(j?.processed_count || 0)
  if (total <= 0) return j?.status === 'completed' ? 100 : 0
  return Math.min(100, Math.round((done * 100) / total))
}

function stopJobsPolling() {
  if (jobsPollTimer) {
    window.clearInterval(jobsPollTimer)
    jobsPollTimer = undefined
  }
}

async function refreshJobsOnly(silent = false) {
  if (silent && !getToken()) {
    stopJobsPolling()
    return
  }
  try {
    jobs.value = await apiFetch('/api/admin/imports/jobs', {
      priority: silent ? 'low' : 'auto',
    })
  } catch (e: any) {
    if (e?.message === 'UNAUTHORIZED') {
      stopJobsPolling()
      emit('notify', 'UNAUTHORIZED', 'error')
      return
    }
    if (!silent) emit('notify', e.message, 'error')
  }
}

async function handleDeduplicateJobs() {
  deduplicating.value = true
  try {
    const res = await apiFetch('/api/admin/imports/jobs/deduplicate', { method: 'POST' })
    const removed = Number(res.removed_pending_items || 0)
    if (removed > 0) {
      emit('notify', `已清理 ${removed} 条跨任务重复排队记录，保留最早入队的有效队列`, 'ok')
    } else {
      emit('notify', '当前活跃任务中无重复排队项', 'ok')
    }
    await refreshJobsOnly()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    deduplicating.value = false
  }
}

async function handleCancelJob(job: any) {
  if (!confirm(`确定要取消任务 #${job.id}「${job.job_name}」剩余未开始的 ${job.pending_count || 0} 部排队项吗？（已完成的作品会完整保留）`)) {
    return
  }
  cancellingJobId.value = job.id
  try {
    const res = await apiFetch(`/api/admin/imports/jobs/${job.id}/cancel`, { method: 'POST' })
    emit('notify', `任务 #${job.id} 已取消剩余 ${res.cancelled_pending_items || 0} 条待处理项`, 'ok')
    await refreshJobsOnly()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    cancellingJobId.value = null
  }
}

async function openJobDetail(job: any, filter: 'issues' | 'failed' | 'partial' | 'all' = 'issues') {
  detailJob.value = job
  detailStatusFilter.value = filter
  detailCursorStack.value = [0]
  retryPreview.value = null
  retryIdemKey.value = `retry-${job.id}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
  await fetchJobDetailPage(0)
}

function closeJobDetail() {
  detailJob.value = null
  detailItems.value = []
  retryPreview.value = null
}

async function fetchJobDetailPage(afterId: number) {
  if (!detailJob.value) return
  detailLoading.value = true
  try {
    const qs = new URLSearchParams({
      status: detailStatusFilter.value,
      after_id: String(afterId),
      limit: '50',
    })
    const res = await apiFetch(`/api/admin/imports/jobs/${detailJob.value.id}/items?${qs.toString()}`)
    detailItems.value = res.items || []
    detailTotal.value = Number(res.total_matching || 0)
    detailSnapshotAt.value = res.snapshot_at || ''
    detailHasMore.value = Boolean(res.has_more)
    detailNextAfterId.value = res.next_after_id ?? null
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    detailLoading.value = false
  }
}

async function switchDetailFilter(nextFilter: 'issues' | 'failed' | 'partial' | 'all') {
  detailStatusFilter.value = nextFilter
  detailCursorStack.value = [0]
  await fetchJobDetailPage(0)
}

async function detailNextPage() {
  if (!detailHasMore.value || detailNextAfterId.value === null) return
  detailCursorStack.value = [...detailCursorStack.value, detailNextAfterId.value]
  await fetchJobDetailPage(detailNextAfterId.value)
}

async function detailPrevPage() {
  if (detailCursorStack.value.length <= 1) return
  const nextStack = detailCursorStack.value.slice(0, -1)
  detailCursorStack.value = nextStack
  await fetchJobDetailPage(nextStack[nextStack.length - 1])
}

async function handlePreviewRetryJob() {
  if (!detailJob.value) return
  retryBusy.value = true
  try {
    const res = await apiFetch(`/api/admin/imports/jobs/${detailJob.value.id}/retry-failed`, {
      method: 'POST',
      body: JSON.stringify({
        statuses: ['failed', 'partial'],
        apply: false,
      }),
    })
    retryPreview.value = res.preview || null
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    retryBusy.value = false
  }
}

async function handleConfirmRetryJob() {
  if (!detailJob.value) return
  retryBusy.value = true
  try {
    const res = await apiFetch(`/api/admin/imports/jobs/${detailJob.value.id}/retry-failed`, {
      method: 'POST',
      body: JSON.stringify({
        statuses: ['failed', 'partial'],
        apply: true,
        idempotency_key: retryIdemKey.value || `retry-${detailJob.value.id}-${Date.now()}`,
      }),
    })
    if (res.applied && res.new_job_id) {
      emit('notify', `已创建关联重试批次 #${res.new_job_id}，投递 ${res.enqueued} 部作品`, 'ok')
      retryPreview.value = null
      retryIdemKey.value = `retry-${detailJob.value.id}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
      await refreshJobsOnly()
    } else {
      emit('notify', '当前没有可重试的条目（已在途、已恢复或为已确认的 TMDB 404）', 'ok')
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    retryBusy.value = false
  }
}

async function handleRetrySingleItem(item: any) {
  if (!detailJob.value) return
  retryBusy.value = true
  try {
    const res = await apiFetch(`/api/admin/imports/jobs/${detailJob.value.id}/retry-failed`, {
      method: 'POST',
      body: JSON.stringify({
        item_ids: [item.id],
        apply: true,
        idempotency_key: `retry-item-${detailJob.value.id}-${item.id}-${Date.now()}`,
        include_confirmed_404: true,
      }),
    })
    if (res.applied && res.new_job_id) {
      emit('notify', `已为 ${item.media_type}:${item.tmdb_id} 创建单项复核重试批次 #${res.new_job_id}`, 'ok')
      await refreshJobsOnly()
    } else {
      emit('notify', '该条目当前已在排队执行中，无需重复投递', 'ok')
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    retryBusy.value = false
  }
}

async function loadPresetJob() {
  await loadAll()
  if (!props.presetJobId) return
  try {
    const job = await apiFetch(`/api/admin/imports/jobs/${props.presetJobId}?include_items=false`)
    await openJobDetail(job, 'failed')
    await nextTick()
    detailPanel.value?.scrollIntoView({ block: 'start' })
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

onMounted(() => {
  void loadPresetJob()
  jobsPollTimer = window.setInterval(() => {
    if (!getToken()) {
      stopJobsPolling()
      return
    }
    if (typeof document !== 'undefined' && document.hidden) return
    if (activeRunningJobsCount.value > 0) {
      void refreshJobsOnly(true)
    }
  }, 5000)
})

onBeforeUnmount(() => {
  stopJobsPolling()
})
</script>

<template>
  <div>
    <div class="page-header">
      <div>
        <h2>存量批量导入 & Emby 服务器自动同步</h2>
        <span class="muted">支持「Emby 服务器 API 差量拉取 + 定时自动跟进」与「Excel / CSV / JSON 文件上传」双通道并存。</span>
      </div>
      <div class="row">
        <button type="button" class="btn" :disabled="syncing" @click="syncTrending">
          {{ syncing ? '正在同步热门榜...' : '同步今日热门电影/剧集/新番榜' }}
        </button>
        <button type="button" class="btn" @click="loadAll">刷新进度</button>
      </div>
    </div>

    <!-- 方式一（主力推荐）：从 Emby 服务器 API 差量同步存量与定时自动跟进 -->
    <div v-if="runtimeCfg?.emby" class="card" style="border-color: #bfdbfe;">
      <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
        <div class="row">
          <h3 style="margin: 0;">方式一：从 Emby 服务器 API 差量获取（推荐主力通道）</h3>
          <span :class="['badge', embyConfigured ? 'badge-ok' : 'badge-warn']">
            {{ embyConfigured ? '已配置 Emby 连接' : '待配置 Emby 地址与 Key' }}
          </span>
          <span v-if="embyConfigured && runtimeCfg.emby.auto_sync_enabled" class="badge badge-info">
            定时自动差量同步：每 {{ runtimeCfg.emby.auto_sync_interval_hours }} 小时
          </span>
          <span v-if="runtimeCfg.emby.staged_batch_enabled && Number(runtimeCfg.emby.batch_release_limit) > 0" class="badge badge-muted">
            单批上限 {{ runtimeCfg.emby.batch_release_limit }} 部
          </span>
          <span v-if="runtimeCfg.emby.pause_new_batches" class="badge badge-warn">
            已暂停后续新批次
          </span>
        </div>

        <div class="row" style="flex-wrap: wrap;">
          <button
            type="button"
            class="btn"
            :disabled="scanningEmby || syncingEmby"
            @click="handleScanEmbyDelta"
          >
            {{ scanningEmby ? '正在极速扫描 Emby...' : '1. 只读扫描预览' }}
          </button>
          <button
            type="button"
            class="btn btn-primary"
            :disabled="syncingEmby || scanningEmby || !embyConfigured || Boolean(runtimeCfg.emby.pause_new_batches)"
            @click="handleExecuteEmbySync('delta', false)"
          >
            {{
              syncingEmby
                ? '正在投递队列...'
                : runtimeCfg.emby.staged_batch_enabled && Number(runtimeCfg.emby.batch_release_limit) > 0
                  ? `2. 扫描并放行本批（上限 ${runtimeCfg.emby.batch_release_limit} 部）`
                  : `2. 导入新增作品${embyScanResult ? ` (${embyScanResult.new_count} 部)` : ''}`
            }}
          </button>
          <button
            v-if="(embySyncReceipt.staged_progress?.staged_pending_count || 0) > 0"
            type="button"
            class="btn btn-sm"
            :disabled="syncingEmby || scanningEmby || Boolean(runtimeCfg.emby.pause_new_batches)"
            @click="handleExecuteEmbySync('delta', true)"
          >
            放行下一批待发 ({{ embySyncReceipt.staged_progress.staged_pending_count }} 部待发)
          </button>
          <button
            type="button"
            class="btn btn-sm"
            :disabled="pausingEmby"
            @click="handleToggleEmbyPause(!runtimeCfg.emby.pause_new_batches)"
          >
            {{ runtimeCfg.emby.pause_new_batches ? '恢复新批次放行' : '暂停后续新批次' }}
          </button>
          <button type="button" class="btn btn-sm" @click="showEmbyConfig = !showEmbyConfig">
            {{ showEmbyConfig ? '收起配置' : '配置 Emby / 分批策略' }}
          </button>
        </div>
      </div>

      <div class="muted" style="margin-bottom: 10px;">
        仅扫描 Emby 顶层电影 (<code class="mono">Movie</code>) 与剧集 (<code class="mono">Series</code>)，不扫单集；自动跳过本库已有、在途排队及近期确认 404 隔离条目。单批上限设为 0 会触发防全量放飞护栏（零放行），如需暂停请直接使用「暂停后续新批次」开关。
      </div>

      <!-- 复审 5.2 节：实时扩库健康门槛建议条（人工暂停绝不会被自动逻辑解除） -->
      <div
        v-if="embySyncReceipt.expansion_gate && embySyncReceipt.expansion_gate.gate"
        role="status"
        aria-live="polite"
        :style="{
          background: embySyncReceipt.expansion_gate.gate === 'hold' ? '#fef2f2' : embySyncReceipt.expansion_gate.gate === 'pilot_ready' ? '#ecfdf5' : '#fffbeb',
          border: '1px solid ' + (embySyncReceipt.expansion_gate.gate === 'hold' ? '#fecaca' : embySyncReceipt.expansion_gate.gate === 'pilot_ready' ? '#a7f3d0' : '#fde68a'),
          borderRadius: '8px',
          padding: '8px 12px',
          marginBottom: '10px',
          fontSize: '12px',
        }"
      >
        <strong>
          扩库健康门槛：
          <template v-if="embySyncReceipt.expansion_gate.gate === 'hold'">建议暂缓新批次（自动同步仅扫描留存清单）</template>
          <template v-else-if="embySyncReceipt.expansion_gate.gate === 'pilot_ready'">满足小批试放条件（建议 20 → 50 → 100 递进）</template>
          <template v-else>建议谨慎观察</template>
        </strong>
        <span v-if="embySyncReceipt.expansion_gate.reasons?.length" class="muted" style="margin-left: 8px;">
          {{ embySyncReceipt.expansion_gate.reasons.join('；') }}
        </span>
      </div>

      <!-- Emby 分批扩库进度看板（已扫描 / 待发放 / 已入队 / 首次可检索 / 资料完成 / 待补项 / 失败待处理 + 首次入库速率估时） -->
      <div
        v-if="embySyncReceipt.staged_progress && (embySyncReceipt.staged_progress.scanned_unique_total > 0 || embySyncReceipt.staged_progress.staged_pending_count > 0 || embySyncReceipt.staged_progress.enqueued_candidates_total > 0)"
        style="background: var(--surface-muted); border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px; margin-bottom: 10px; font-size: 12px;"
      >
        <div class="row" style="justify-content: space-between; gap: 10px; flex-wrap: wrap; margin-bottom: 6px;">
          <div class="row" style="gap: 8px; flex-wrap: wrap;">
            <strong>Emby 分批扩库状态：</strong>
            <span class="badge badge-muted">已扫描 {{ embySyncReceipt.staged_progress.scanned_unique_total }}</span>
            <span :class="['badge', embySyncReceipt.staged_progress.staged_pending_count > 0 ? 'badge-info' : 'badge-muted']">
              待发放 {{ embySyncReceipt.staged_progress.staged_pending_count }}
            </span>
            <span class="badge badge-info">
              已入队 {{ embySyncReceipt.staged_progress.enqueued_candidates_total }}（在途 {{ embySyncReceipt.staged_progress.in_queue_active_count }}）
            </span>
            <span class="badge badge-ok" title="已在本地资料库建立基础档案、支持搜索查询">
              首次可检索 {{ embySyncReceipt.staged_progress.first_searchable_count }}
            </span>
            <span class="badge badge-ok" title="多源融合 ready 且无待复核缺项">
              资料完成 {{ embySyncReceipt.staged_progress.complete_ready_count }}
            </span>
            <span v-if="embySyncReceipt.staged_progress.needs_recheck_count" class="badge badge-warn">
              有待补项 {{ embySyncReceipt.staged_progress.needs_recheck_count }}
            </span>
            <span v-if="embySyncReceipt.staged_progress.failed_pending_count" class="badge badge-danger">
              失败待处理 {{ embySyncReceipt.staged_progress.failed_pending_count }}
            </span>
          </div>
          <span v-if="!embySyncReceipt.staged_progress.last_scan_complete" class="badge badge-warn">
            上次扫描部分库未完成（未清库）
          </span>
        </div>
        <div v-if="embySyncReceipt.staged_progress.eta" class="muted">
          <template v-if="embySyncReceipt.staged_progress.eta.estimable">
            预计新批首次入库还需约 <strong>{{ embySyncReceipt.staged_progress.eta.estimated_hours_remaining }} 小时</strong>
            （{{ embySyncReceipt.staged_progress.eta.reason_text }}；
            每小时首入库 <strong>{{ embySyncReceipt.staged_progress.eta.first_ingest_per_hour ?? '—' }}</strong> 部
            <template v-if="embySyncReceipt.staged_progress.eta.complete_ready_per_hour != null">
              · 每小时资料完成 <strong>{{ embySyncReceipt.staged_progress.eta.complete_ready_per_hour }}</strong> 部
            </template>
            <template v-if="embySyncReceipt.staged_progress.eta.median_first_searchable_seconds != null">
              · 首次可检索中位耗时 <strong>{{
                embySyncReceipt.staged_progress.eta.median_first_searchable_seconds >= 60
                  ? `${(embySyncReceipt.staged_progress.eta.median_first_searchable_seconds / 60).toFixed(1)} 分`
                  : `${embySyncReceipt.staged_progress.eta.median_first_searchable_seconds} 秒`
              }}</strong>
            </template>
            ；近 2 小时完成：电影 {{ embySyncReceipt.staged_progress.eta.by_profile?.movie?.recent_count || 0 }}、普通剧 {{ embySyncReceipt.staged_progress.eta.by_profile?.standard_tv?.recent_count || 0 }}、多季剧 {{ embySyncReceipt.staged_progress.eta.by_profile?.multi_season_tv?.recent_count || 0 }}）
          </template>
          <template v-else>
            首次入库估时说明：{{ embySyncReceipt.staged_progress.eta.reason_text }}
            <template v-if="embySyncReceipt.staged_progress.eta.complete_ready_per_hour != null">
              · 近 2 小时资料完成 {{ embySyncReceipt.staged_progress.eta.complete_ready_per_hour }} 部/小时
            </template>
          </template>
        </div>
      </div>

      <!-- Emby 最近一次自动 / 手动同步持久化回执 -->
      <div
        v-if="embySyncReceipt.auto_sync?.last_sync_at || embySyncReceipt.auto_sync?.last_error || embySyncReceipt.manual_sync?.last_sync_at"
        style="background: var(--surface-muted); border: 1px solid var(--border); border-radius: 6px; padding: 8px 12px; margin-bottom: 10px; font-size: 12px;"
      >
        <div v-if="embySyncReceipt.auto_sync?.last_sync_at || embySyncReceipt.auto_sync?.last_error" class="row" style="gap: 10px; flex-wrap: wrap;">
          <strong>最近定时同步回执：</strong>
          <span :class="['badge', embySyncReceipt.auto_sync.last_status === 'ok' ? 'badge-ok' : 'badge-warn']">
            {{
              embySyncReceipt.auto_sync.last_status === 'ok'
                ? '扫描与落库完成'
                : embySyncReceipt.auto_sync.last_status === 'paused'
                  ? '已暂停后续新批次'
                  : (embySyncReceipt.auto_sync.last_status || '异常')
            }}
          </span>
          <span v-if="embySyncReceipt.auto_sync.last_sync_at" class="muted">
            时间 {{ formatDateTimeCST(embySyncReceipt.auto_sync.last_sync_at) }}
          </span>
          <span v-if="embySyncReceipt.auto_sync.enqueued !== undefined" class="muted">
            投递 {{ embySyncReceipt.auto_sync.enqueued }} 部
            <template v-if="embySyncReceipt.auto_sync.job_id">（任务 #{{ embySyncReceipt.auto_sync.job_id }}）</template>
            <template v-if="embySyncReceipt.auto_sync.staged_remaining_count > 0"> · 待发余量 {{ embySyncReceipt.auto_sync.staged_remaining_count }} 部</template>
            <template
              v-if="
                embySyncReceipt.auto_sync.already_in_db_count !== undefined ||
                embySyncReceipt.auto_sync.already_queued_count !== undefined ||
                embySyncReceipt.auto_sync.skipped_no_id_count !== undefined ||
                embySyncReceipt.auto_sync.quarantined_failed_count !== undefined
              "
            >
              · 明细：已存在 {{ embySyncReceipt.auto_sync.already_in_db_count || 0 }} / 在途 {{ embySyncReceipt.auto_sync.already_queued_count || 0 }} / 无 ID {{ embySyncReceipt.auto_sync.skipped_no_id_count || 0 }} / 隔离 {{ embySyncReceipt.auto_sync.quarantined_failed_count || 0 }}
            </template>
          </span>
          <span v-if="embySyncReceipt.auto_sync.last_error" style="color: var(--danger);">
            最近异常：{{ embySyncReceipt.auto_sync.last_error }}
          </span>
        </div>
        <div v-if="embySyncReceipt.manual_sync?.last_sync_at" class="muted" style="margin-top: 4px;">
          最近手动同步：{{ formatDateTimeCST(embySyncReceipt.manual_sync.last_sync_at) }} ·
          投递 {{ embySyncReceipt.manual_sync.enqueued || 0 }} 部
          <template v-if="embySyncReceipt.manual_sync.job_id">（任务 #{{ embySyncReceipt.manual_sync.job_id }}）</template>
          <template v-if="embySyncReceipt.manual_sync.staged_remaining_count > 0"> · 待发余量 {{ embySyncReceipt.manual_sync.staged_remaining_count }} 部</template>
          <template v-if="embySyncReceipt.manual_sync.enqueued === 0 && embySyncReceipt.manual_sync.already_in_db_count !== undefined">
            · 原因：已存在 {{ embySyncReceipt.manual_sync.already_in_db_count || 0 }} / 在途 {{ embySyncReceipt.manual_sync.already_queued_count || 0 }} / 无 ID {{ embySyncReceipt.manual_sync.skipped_no_id_count || 0 }} / 隔离 {{ embySyncReceipt.manual_sync.quarantined_failed_count || 0 }}
          </template>
          <template v-if="embySyncReceipt.manual_sync.duration_ms"> · 耗时 {{ (embySyncReceipt.manual_sync.duration_ms / 1000).toFixed(1) }}s</template>
        </div>
      </div>

      <!-- 内联 Emby 连接、媒体库勾选与定时自动差量同步配置面板 -->
      <div v-if="showEmbyConfig" style="background: var(--surface-muted); border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px; margin-bottom: 12px;">
        <div class="form-grid" style="margin-bottom: 12px;">
          <div class="field">
            <label>Emby 服务器地址</label>
            <input v-model="runtimeCfg.emby.base_url" type="text" placeholder="例如 http://192.168.1.100:8096" />
          </div>
          <div class="field">
            <label>Emby API Key</label>
            <div class="row">
              <input
                v-model="runtimeCfg.emby.api_key"
                type="password"
                :placeholder="runtimeCfg.emby.api_key_configured ? '已配置（留空保持原值）' : '在 Emby 后台 -> 高级 -> API 密钥 中生成'"
                style="flex: 1;"
              />
              <button type="button" class="btn btn-sm" :disabled="testingEmby" @click="testAndLoadEmbyLibraries">
                {{ testingEmby ? '连接中...' : '测试连通 & 加载媒体库' }}
              </button>
            </div>
          </div>
          <div class="field">
            <label>定时自动从 Emby 差量同步新增作品</label>
            <div class="row" style="padding-top: 4px;">
              <label class="row" style="gap: 5px; cursor: pointer;">
                <input v-model="runtimeCfg.emby.auto_sync_enabled" type="checkbox" />
                <span>开启自动同步，每</span>
              </label>
              <input v-model.number="runtimeCfg.emby.auto_sync_interval_hours" type="number" min="1" max="168" style="width: 68px;" />
              <span>小时静默同步新增</span>
            </div>
          </div>
          <div class="field">
            <label>老条目缺 TMDB ID 时兜底策略</label>
            <label class="row" style="gap: 5px; padding-top: 6px; cursor: pointer;">
              <input v-model="runtimeCfg.emby.resolve_imdb_fallback" type="checkbox" />
              <span>自动从路径提取 <code class="mono">[tmdbid=]</code> 并支持 IMDb 1:1 换算</span>
            </label>
          </div>
          <div class="field">
            <label>按新增作品数小批放行（自动与手动共用）</label>
            <div class="row" style="gap: 8px; padding-top: 4px; flex-wrap: wrap;">
              <label class="row" style="gap: 5px; cursor: pointer;">
                <input v-model="runtimeCfg.emby.staged_batch_enabled" type="checkbox" />
                <span>单次上限</span>
              </label>
              <input
                v-model.number="runtimeCfg.emby.batch_release_limit"
                type="number"
                min="0"
                max="5000"
                style="width: 84px;"
              />
              <span class="muted">部（试点推荐 100 → 250 → 500）</span>
            </div>
          </div>
          <div class="field">
            <label>后续新批次放行控制</label>
            <label class="row" style="gap: 5px; padding-top: 6px; cursor: pointer;">
              <input v-model="runtimeCfg.emby.pause_new_batches" type="checkbox" />
              <span>暂停后续新批次（已入队任务继续完成，不删在库内容）</span>
            </label>
          </div>
        </div>

        <!-- 媒体库勾选过滤 -->
        <div v-if="embyLibraries.length > 0" style="margin-bottom: 12px;">
          <div class="muted" style="margin-bottom: 6px; font-weight: 600;">
            选择要同步的 Emby 媒体库（不勾选任何项则默认同步全部影视库，自动排除音乐/照片/家庭录像/合集）：
          </div>
          <div class="row">
            <label
              v-for="lib in embyLibraries"
              :key="lib.id"
              :class="['sub-pill', { active: (runtimeCfg.emby.selected_library_ids || []).includes(lib.id) }]"
              style="cursor: pointer;"
            >
              <input
                type="checkbox"
                :checked="(runtimeCfg.emby.selected_library_ids || []).includes(lib.id)"
                style="display: none;"
                @change="toggleLibrarySelection(lib.id)"
              />
              <span>{{ lib.name }}</span>
              <span class="sub-pill-cnt">({{ lib.collection_type }})</span>
            </label>
          </div>
        </div>

        <div class="row" style="justify-content: space-between;">
          <span v-if="embyServerInfo" class="muted">
            当前已连接：<strong>{{ embyServerInfo.server_name }}</strong> · 版本 {{ embyServerInfo.version }} · {{ embyServerInfo.operating_system }}
          </span>
          <span v-else class="muted">提示：填写后先点「测试连通 & 加载媒体库」可按需勾选指定影视库</span>
          <button type="button" class="btn btn-primary btn-sm" :disabled="savingEmby" @click="saveEmbySettings">
            {{ savingEmby ? '保存中...' : '保存 Emby 同步设置' }}
          </button>
        </div>
      </div>

      <!-- Emby 存量扫描差量报告看板 -->
      <div v-if="embyScanResult" style="background: #f8fafc; border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px;">
        <div
          v-if="embyScanResult.scope_status && embyScanResult.scope_status !== 'ok'"
          class="form-error-banner"
          style="margin-bottom: 10px;"
        >
          <strong>范围校验中止（{{ embyScanResult.scope_status }}）：</strong>
          {{ embyScanResult.empty_scope_reason || '未获取到有效媒体库范围，已阻止扩大扫描。' }}
        </div>
        <div class="grid-4" style="margin-bottom: 10px;">
          <div class="stat-card" style="padding: 10px 14px;">
            <div class="stat-label">Emby 有效作品总数</div>
            <div class="stat-value" style="font-size: 22px;">{{ embyScanResult.resolved_unique_total }}</div>
            <div class="muted">电影 {{ embyScanResult.total_movie_count }} · 剧集 {{ embyScanResult.total_tv_count }}</div>
          </div>
          <div class="stat-card" style="padding: 10px 14px;">
            <div class="stat-label">已收录 / 队列处理中</div>
            <div class="stat-value" style="font-size: 22px; color: var(--text-muted);">
              {{ embyScanResult.already_in_db_count }} / {{ embyScanResult.already_queued_count || 0 }}
            </div>
            <div class="muted">
              已在库与在途排队均跳过
              <template v-if="embyScanResult.quarantined_failed_count"> · 失败隔离 {{ embyScanResult.quarantined_failed_count }} 部</template>
            </div>
          </div>
          <div class="stat-card" style="padding: 10px 14px;">
            <div class="stat-label">本次待新增入库</div>
            <div class="stat-value" style="font-size: 22px; color: var(--primary);">{{ embyScanResult.new_count }}</div>
            <div class="muted">新增电影 {{ embyScanResult.new_movie_count }} · 新增剧集 {{ embyScanResult.new_tv_count }}</div>
          </div>
          <div class="stat-card" style="padding: 10px 14px;">
            <div class="stat-label">无 ID / 待核对跳过</div>
            <div class="stat-value" style="font-size: 22px;">{{ embyScanResult.skipped_no_id_count }}</div>
            <div class="muted">
              直取 {{ embyScanResult.extraction_stats?.via_provider_tmdb || 0 }}
              · 路径 {{ embyScanResult.extraction_stats?.via_path_regex || 0 }}
              · IMDb {{ embyScanResult.extraction_stats?.via_imdb_lookup || 0 }}
              <template v-if="embyScanResult.extraction_stats?.imdb_needs_review_count">
                · 待核对 {{ embyScanResult.extraction_stats.imdb_needs_review_count }}
              </template>
            </div>
          </div>
        </div>

        <div v-if="embyScanResult.per_library_stats?.length" style="margin-bottom: 12px;">
          <div class="muted" style="margin-bottom: 6px;">
            <strong>按媒体库扫描对账明细</strong>
            <template v-if="embyScanResult.cross_library_overlap_count > 0">
              （跨库去重前逐库唯一合计 {{ embyScanResult.per_library_sum_unique }} 部，跨库重叠 {{ embyScanResult.cross_library_overlap_count }} 部，全局唯一 {{ embyScanResult.resolved_unique_total }} 部）
            </template>
          </div>
          <div tabindex="0" role="region" aria-label="Emby 按媒体库扫描对账表" class="table-wrapper">
            <table>
              <thead>
                <tr>
                  <th scope="col">媒体库</th>
                  <th scope="col">完整性</th>
                  <th scope="col">原始条目</th>
                  <th scope="col">无有效 ID</th>
                  <th scope="col">唯一作品</th>
                  <th scope="col">已入库</th>
                  <th scope="col">已有任务</th>
                  <th scope="col">失败隔离</th>
                  <th scope="col">新增待发</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="ls in embyScanResult.per_library_stats" :key="ls.library_id">
                  <td>
                    <strong>{{ ls.library_name }}</strong>
                    <span class="muted mono" style="margin-left: 4px;">({{ ls.collection_type }})</span>
                  </td>
                  <td>
                    <span :class="['badge', ls.scan_complete ? 'badge-ok' : 'badge-warn']" :title="ls.scan_error || ''">
                      {{ ls.scan_complete ? '完整' : '部分未完' }}
                    </span>
                  </td>
                  <td class="mono">{{ ls.raw_items }}</td>
                  <td class="mono">{{ ls.skipped_no_id_count }}</td>
                  <td class="mono">{{ ls.resolved_unique_total }}</td>
                  <td class="mono">{{ ls.already_in_db_count }}</td>
                  <td class="mono">{{ ls.already_queued_count }}</td>
                  <td class="mono">{{ ls.quarantined_failed_count }}</td>
                  <td class="mono"><strong>{{ ls.new_count }}</strong></td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

        <div v-if="embyScanResult.quarantined_samples?.length" style="margin-bottom: 8px; font-size: 12px;">
          <div class="muted" style="margin-bottom: 4px;">
            <strong>已隔离历史失败条目（自动跳过，防止每轮定时同步重复建批，最多示 10 条）：</strong>
          </div>
          <div class="row" style="gap: 6px; flex-wrap: wrap;">
            <span
              v-for="q in embyScanResult.quarantined_samples.slice(0, 10)"
              :key="`q-${q.media_type}:${q.tmdb_id}`"
              class="badge badge-warn"
              :title="`原因：${q.error_category || q.reason} · 隔离至 ${formatDateTimeCST(q.quarantine_until)}`"
            >
              {{ q.media_type === 'movie' ? '影' : '剧' }}:{{ q.tmdb_id }} {{ q.title || '' }} ({{ q.error_category }})
            </span>
          </div>
        </div>

        <div v-if="embyScanResult.new_samples?.length" style="margin-bottom: 8px;">
          <div class="muted" style="margin-bottom: 5px;">待新增作品预览（前 {{ embyScanResult.new_samples.length }} 部）：</div>
          <div class="row" style="gap: 6px;">
            <span v-for="it in embyScanResult.new_samples" :key="`${it.media_type}:${it.tmdb_id}`" class="badge badge-info">
              {{ it.media_type === 'movie' ? '影' : '剧' }} · {{ it.title || `TMDB ${it.tmdb_id}` }}
              <template v-if="it.year">({{ it.year }})</template>
            </span>
          </div>
        </div>

        <div class="row" style="justify-content: flex-end; margin-top: 8px;">
          <button type="button" class="btn btn-sm" :disabled="syncingEmby" @click="handleExecuteEmbySync('all')">
            强制全量重刷全部 {{ embyScanResult.resolved_unique_total }} 部
          </button>
        </div>
      </div>
    </div>

    <!-- 方式二：Excel / CSV / JSON 文件上传导入 -->
    <div class="card">
      <div class="row" style="justify-content: space-between; margin-bottom: 12px;">
        <h3 style="margin: 0;">方式二：上传文件导入（Excel / CSV / JSON）</h3>
        <div class="row">
          <button type="button" class="btn btn-sm" @click="downloadTemplate('xlsx')">Excel 模板 (.xlsx)</button>
          <button type="button" class="btn btn-sm" @click="downloadTemplate('csv')">CSV 模板</button>
          <button type="button" class="btn btn-sm" @click="downloadTemplate('json')">JSON 模板</button>
        </div>
      </div>

      <div class="row" style="margin-bottom: 12px;">
        <input v-model="jobName" type="text" placeholder="导入批次名称（可选）" style="flex: 1;" />
        <select v-model="defaultMediaType" title="当文件中未标注 media_type 列时使用的默认类型">
          <option value="tv">默认类型：剧集 / 动漫 (tv)</option>
          <option value="movie">默认类型：电影 (movie)</option>
        </select>
      </div>

      <label class="upload-dropzone" style="display: block; cursor: pointer;">
        <div style="font-weight: 600; font-size: 14px; margin-bottom: 4px;">
          {{ previewing ? '正在预解析片单文件...' : uploading ? '正在提交导入任务...' : '点击选择本地片单文件（先预览再确认导入）' }}
        </div>
        <div class="muted">
          支持 <strong>.xlsx</strong>（Excel 表格）、<strong>.csv</strong>（UTF-8 / GBK）、<strong>.json / .jsonl</strong><br />
          支持单文件内混导电影 (<code class="mono">movie</code>) 与剧集 (<code class="mono">tv</code>)，自动忽略片名/备注列
        </div>
        <input
          type="file"
          accept=".xlsx,.csv,.tsv,.json,.jsonl,.txt"
          style="display: none;"
          :disabled="previewing || uploading"
          @change="handleFileSelected"
        />
      </label>

      <div v-if="previewReport" style="margin-top: 12px; padding: 12px; border: 1px solid var(--border); border-radius: 8px; background: var(--bg);">
        <div class="row" style="justify-content: space-between; margin-bottom: 8px; flex-wrap: wrap; gap: 8px;">
          <div>
            <strong>解析预览：</strong>
            <span class="mono">{{ previewReport.filename }}</span>
            <span class="badge badge-muted" style="margin-left: 6px;">{{ String(previewReport.source_format || '').toUpperCase() }}</span>
          </div>
          <div class="row" style="gap: 8px;">
            <span class="badge badge-ok">有效 {{ previewReport.valid_count }}（剧集 {{ previewReport.tv_count }} / 电影 {{ previewReport.movie_count }}）</span>
            <span class="badge badge-muted">重复 {{ previewReport.duplicate_count }}</span>
            <span :class="['badge', previewReport.rejected_count > 0 ? 'badge-warn' : 'badge-muted']">拒收 {{ previewReport.rejected_count }}</span>
          </div>
        </div>
        <div v-if="previewReport.rejected_samples?.length" style="margin-bottom: 10px; font-size: 12px;" class="muted">
          <div style="font-weight: 600; margin-bottom: 4px;">部分拒收行及原因（最多显示 5 条）：</div>
          <ul style="margin: 0; padding-left: 18px;">
            <li v-for="(item, idx) in previewReport.rejected_samples.slice(0, 5)" :key="idx">
              第 {{ item.line_no }} 行：<span class="mono">{{ item.raw }}</span> — {{ item.reason }}
            </li>
          </ul>
        </div>
        <div class="row" style="gap: 8px;">
          <button
            type="button"
            class="btn btn-primary btn-sm"
            :disabled="!canConfirmUpload"
            @click="confirmFileUpload"
          >
            {{ uploading ? '提交中...' : `确认导入 ${previewReport.valid_count} 部作品` }}
          </button>
          <button type="button" class="btn btn-sm" :disabled="uploading" @click="clearPendingFile">取消</button>
        </div>
      </div>

      <div v-else-if="lastUploadReport && lastUploadReport.rejected_count > 0" style="margin-top: 10px; font-size: 12px;" class="muted">
        最近导入任务 #{{ lastUploadReport.job_id }}：已入队 {{ lastUploadReport.parsed_count }} 部，重复 {{ lastUploadReport.duplicate_count || 0 }}，拒收 {{ lastUploadReport.rejected_count }}。
      </div>
    </div>

    <!-- 批量导入与 Emby 同步任务实时进度表 -->
    <div class="card">
      <div class="row" style="justify-content: space-between; margin-bottom: 12px;">
        <div>
          <h3 style="margin: 0;">批量导入与 Emby 同步任务进度</h3>
          <span class="muted">存在运行中任务时每 5 秒自动刷新进度 · 时间均按北京时间（UTC+8）展示</span>
        </div>
        <div class="row">
          <button
            v-if="activeRunningJobsCount > 1"
            type="button"
            class="btn btn-sm btn-primary"
            :disabled="deduplicating"
            @click="handleDeduplicateJobs"
          >
            {{ deduplicating ? '清理去重中...' : '清理跨任务重复排队项' }}
          </button>
          <button type="button" class="btn btn-sm" @click="refreshJobsOnly">刷新进度</button>
        </div>
      </div>
      <div tabindex="0" role="region" aria-label="批量导入任务进度表" class="table-wrapper">
        <table>
          <thead>
            <tr>
              <th scope="col">任务 ID</th>
              <th scope="col">任务名称</th>
              <th scope="col">来源通道</th>
              <th scope="col">类型</th>
              <th scope="col">执行进度（成功 / 失败）</th>
              <th scope="col">状态</th>
              <th scope="col">创建时间（北京时间）</th>
              <th scope="col">操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="j in jobs" :key="j.id">
              <td class="mono">#{{ j.id }}</td>
              <td><strong>{{ j.job_name }}</strong></td>
              <td>
                <span class="badge badge-muted">{{ FORMAT_LABELS[j.source_format] || j.source_format || '文本' }}</span>
              </td>
              <td><span class="badge badge-info mono">{{ j.media_type }}</span></td>
              <td class="mono" style="min-width: 280px;">
                <div class="row" style="justify-content: space-between; gap: 6px; margin-bottom: 4px; flex-wrap: wrap;">
                  <div class="row" style="gap: 5px; flex-wrap: wrap;">
                    <span>{{ j.processed_count }} / {{ j.total_count }}</span>
                    <span class="badge badge-ok" title="本轮各启用源采集融合均无报错">本次成功 {{ j.success_count }}</span>
                    <span
                      v-if="j.partial_count"
                      class="badge badge-warn"
                      title="TMDB 核心资料通常已入库可用，但部分辅助源（如豆瓣冷却或个别分季）暂未补齐"
                    >
                      部分完成 {{ j.partial_count }}
                    </span>
                    <span
                      v-if="j.failed_count"
                      class="badge badge-danger"
                      title="本轮采集失败（如 TMDB 404 或重试耗尽），点击右侧「查看明细」分页排查"
                    >
                      本次失败 {{ j.failed_count }}
                    </span>
                  </div>
                  <strong v-if="j.total_count > 0">{{ jobProgressPercent(j) }}%</strong>
                </div>
                <div v-if="j.total_count > 0" class="job-progress-track">
                  <div class="job-progress-fill" :style="{ width: `${jobProgressPercent(j)}%` }"></div>
                </div>
                <div class="muted" style="font-size: 11px; margin-top: 3px;">
                  <span v-if="j.running_count">抓取中 {{ j.running_count }} · </span>
                  <span v-if="j.pending_count">排队中 {{ j.pending_count }}</span>
                  <span v-if="j.duplicate_count"> · 去重跳过 {{ j.duplicate_count }}</span>
                  <span v-if="j.skipped_count"> · 拒收/取消 {{ j.skipped_count }}</span>
                </div>
              </td>
              <td>
                <span :class="['badge', j.status === 'completed' ? 'badge-ok' : j.status === 'running' ? 'badge-warn' : j.status === 'failed' || j.status === 'needs_reconciliation' ? 'badge-danger' : 'badge-info']">
                  {{ j.status === 'needs_reconciliation' ? '待对账' : j.status }}
                </span>
              </td>
              <td class="mono muted">{{ formatDateTimeCST(j.created_at) }}</td>
              <td>
                <div class="row" style="gap: 6px; flex-wrap: wrap;">
                  <button
                    type="button"
                    class="btn btn-sm"
                    @click="openJobDetail(j, (j.failed_count || j.partial_count) ? 'issues' : 'all')"
                  >
                    查看明细
                  </button>
                  <button
                    v-if="(j.status === 'running' || j.status === 'queued') && (j.pending_count || 0) > 0"
                    type="button"
                    class="btn btn-sm"
                    :disabled="cancellingJobId === j.id"
                    @click="handleCancelJob(j)"
                  >
                    {{ cancellingJobId === j.id ? '取消中...' : '取消剩余排队' }}
                  </button>
                </div>
              </td>
            </tr>
            <tr v-if="jobs.length === 0">
              <td colspan="8" class="muted" style="text-align: center; padding: 24px;">暂无批量导入或同步任务</td>
            </tr>
          </tbody>
        </table>
      </div>

      <!-- 批次明细游标分页查阅与幂等重试面板（支持第 201+ 条异常翻页，批次结束后长期可查） -->
      <div v-if="detailJob" ref="detailPanel" class="job-detail-panel" role="region" :aria-label="`任务 #${detailJob.id} 明细`">
        <div class="row" style="justify-content: space-between; margin-bottom: 10px; flex-wrap: wrap; gap: 8px;">
          <div>
            <strong>任务 #{{ detailJob.id }} 明细：{{ detailJob.job_name }}</strong>
            <span class="muted" style="margin-left: 8px;">
              匹配 {{ detailTotal }} 条 · 快照 {{ formatDateTimeCST(detailSnapshotAt) }}
            </span>
          </div>
          <div class="row" style="gap: 6px; flex-wrap: wrap;">
            <button
              type="button"
              :class="['btn btn-sm', { 'btn-primary': detailStatusFilter === 'issues' }]"
              @click="switchDetailFilter('issues')"
            >
              异常与部分完成
            </button>
            <button
              type="button"
              :class="['btn btn-sm', { 'btn-primary': detailStatusFilter === 'failed' }]"
              @click="switchDetailFilter('failed')"
            >
              仅本次失败
            </button>
            <button
              type="button"
              :class="['btn btn-sm', { 'btn-primary': detailStatusFilter === 'partial' }]"
              @click="switchDetailFilter('partial')"
            >
              仅部分完成
            </button>
            <button
              type="button"
              :class="['btn btn-sm', { 'btn-primary': detailStatusFilter === 'all' }]"
              @click="switchDetailFilter('all')"
            >
              全部明细
            </button>
            <button
              type="button"
              class="btn btn-sm"
              :disabled="retryBusy"
              @click="handlePreviewRetryJob"
            >
              预览批量重试
            </button>
            <button type="button" class="btn btn-sm" @click="fetchJobDetailPage(detailCursorStack[detailCursorStack.length - 1])">
              刷新本页
            </button>
            <button type="button" class="btn btn-sm" @click="closeJobDetail">关闭明细</button>
          </div>
        </div>

        <div
          v-if="retryPreview"
          style="padding: 10px 12px; margin-bottom: 10px; border: 1px solid var(--border); border-radius: 6px; background: var(--surface);"
        >
          <div class="row" style="justify-content: space-between; flex-wrap: wrap; gap: 8px;">
            <div style="font-size: 13px;">
              <strong>重试预览：</strong>
              可重试 <strong>{{ retryPreview.retryable_count }}</strong> 条 ·
              已在途跳过 {{ retryPreview.already_active_count }} ·
              已恢复就绪 {{ retryPreview.already_recovered_count }} ·
              已确认 TMDB 404 默认跳过 {{ retryPreview.confirmed_404_skipped_count }}
            </div>
            <div class="row" style="gap: 6px;">
              <button
                type="button"
                class="btn btn-primary btn-sm"
                :disabled="retryBusy || !retryPreview.retryable_count"
                @click="handleConfirmRetryJob"
              >
                {{ retryBusy ? '提交中...' : `确认新建重试批次 (${retryPreview.retryable_count} 条)` }}
              </button>
              <button type="button" class="btn btn-sm" @click="retryPreview = null">取消</button>
            </div>
          </div>
        </div>

        <div tabindex="0" role="region" aria-label="批次明细列表" class="table-wrapper">
          <table>
            <thead>
              <tr>
                <th scope="col">明细 ID</th>
                <th scope="col">目标 (TMDB)</th>
                <th scope="col">任务结果</th>
                <th scope="col">本地资料库状态</th>
                <th scope="col">尝试次数</th>
                <th scope="col">分类与原因摘要</th>
                <th scope="col">操作</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="it in detailItems" :key="it.id">
                <td class="mono muted">#{{ it.id }}</td>
                <td class="mono">
                  <span class="badge badge-info">{{ it.media_type }}</span>
                  {{ it.tmdb_id }}
                  <span v-if="it.local_work?.title" class="muted" style="margin-left: 4px;">{{ it.local_work.title }}</span>
                </td>
                <td>
                  <span :class="['badge', it.status === 'succeeded' ? 'badge-ok' : it.status === 'partial' ? 'badge-warn' : it.status === 'failed' ? 'badge-danger' : 'badge-muted']">
                    {{ it.status === 'succeeded' ? '本次成功' : it.status === 'partial' ? '部分完成' : it.status === 'failed' ? '本次失败' : it.status }}
                  </span>
                </td>
                <td>
                  <span v-if="it.has_local_work" class="badge badge-ok">
                    已入库 ({{ it.local_work?.sync_status }})
                  </span>
                  <span v-else class="muted">未入库</span>
                </td>
                <td class="mono">{{ it.attempt_count }} / {{ it.max_attempts }}</td>
                <td class="muted" style="max-width: 340px;">
                  <span v-if="it.error_category" class="badge badge-muted mono" style="margin-right: 4px;">{{ it.error_category }}</span>
                  {{ it.error_message || '-' }}
                </td>
                <td>
                  <button
                    v-if="it.status === 'failed' || it.status === 'partial'"
                    type="button"
                    class="btn btn-sm"
                    :disabled="retryBusy"
                    @click="handleRetrySingleItem(it)"
                  >
                    单项重试
                  </button>
                  <span v-else class="muted">-</span>
                </td>
              </tr>
              <tr v-if="!detailLoading && detailItems.length === 0">
                <td colspan="7" class="muted" style="text-align: center; padding: 18px;">当前筛选条件下无明细记录</td>
              </tr>
            </tbody>
          </table>
        </div>

        <div class="row" style="justify-content: space-between; margin-top: 8px;">
          <span class="muted">第 {{ detailCursorStack.length }} 页（每页 50 条，支持跨 200+ 条稳定游标翻页）</span>
          <div class="row" style="gap: 6px;">
            <button
              type="button"
              class="btn btn-sm"
              :disabled="detailLoading || detailCursorStack.length <= 1"
              @click="detailPrevPage"
            >
              上一页
            </button>
            <button
              type="button"
              class="btn btn-sm"
              :disabled="detailLoading || !detailHasMore"
              @click="detailNextPage"
            >
              下一页
            </button>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

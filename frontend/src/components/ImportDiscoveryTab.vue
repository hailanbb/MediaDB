<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { apiDownloadFile, apiFetch, formatDateTimeCST } from '../api'

const emit = defineEmits<{ (e: 'notify', msg: string, kind?: 'ok' | 'error'): void }>()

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
const embyServerInfo = ref<any>(null)
const embyLibraries = ref<any[]>([])
const embyScanResult = ref<any>(null)

const embyConfigured = computed(() => {
  const c = runtimeCfg.value?.emby
  return Boolean(c?.base_url?.trim() && (c?.api_key?.trim() || c?.api_key_configured))
})

const FORMAT_LABELS: Record<string, string> = {
  emby_api: 'Emby 手动同步',
  emby_auto: 'Emby 定时同步',
  xlsx: 'Excel (.xlsx)',
  csv: 'CSV 表格',
  json: 'JSON 清单',
  text: '智能文本',
  api: '外部 API 推送',
}

async function loadAll() {
  try {
    const [j, settings] = await Promise.all([
      apiFetch('/api/admin/imports/jobs'),
      apiFetch('/api/admin/settings'),
    ])
    jobs.value = j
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
      }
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
      body: JSON.stringify(runtimeCfg.value),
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
      body: JSON.stringify(runtimeCfg.value),
    })
    const res = await apiFetch('/api/admin/imports/emby/scan', {
      method: 'POST',
      body: JSON.stringify({ library_ids: runtimeCfg.value.emby.selected_library_ids }),
    })
    embyScanResult.value = res
    if (res.libraries?.length) {
      embyLibraries.value = res.libraries
    }
    emit(
      'notify',
      `扫描完成：Emby 共识别 ${res.resolved_unique_total} 部有效作品，本地已收录 ${res.already_in_db_count} 部，队列处理中 ${res.already_queued_count || 0} 部，待新增 ${res.new_count} 部`,
      'ok'
    )
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    scanningEmby.value = false
  }
}

async function handleExecuteEmbySync(mode: 'delta' | 'all') {
  if (mode === 'all' && !confirm('确定要将 Emby 全部有效作品（含本地已入库作品）重新排入后台刷新队列吗？日常同步推荐使用「仅导入新增作品」。')) {
    return
  }
  syncingEmby.value = true
  try {
    const res = await apiFetch('/api/admin/imports/emby/sync', {
      method: 'POST',
      body: JSON.stringify({
        mode,
        library_ids: runtimeCfg.value?.emby?.selected_library_ids || [],
      }),
    })
    embyScanResult.value = res.scan
    emit('notify', res.message || '已触发 Emby 同步任务', 'ok')
    await loadAll()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    syncingEmby.value = false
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

async function refreshJobsOnly(silent = false) {
  try {
    jobs.value = await apiFetch('/api/admin/imports/jobs')
  } catch (e: any) {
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

onMounted(() => {
  void loadAll()
  jobsPollTimer = window.setInterval(() => {
    if (activeRunningJobsCount.value > 0) {
      void refreshJobsOnly(true)
    }
  }, 5000)
})

onBeforeUnmount(() => {
  if (jobsPollTimer) {
    window.clearInterval(jobsPollTimer)
    jobsPollTimer = undefined
  }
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
        </div>

        <div class="row">
          <button
            type="button"
            class="btn"
            :disabled="scanningEmby || syncingEmby"
            @click="handleScanEmbyDelta"
          >
            {{ scanningEmby ? '正在极速扫描 Emby...' : '1. 扫描 Emby 存量差量' }}
          </button>
          <button
            type="button"
            class="btn btn-primary"
            :disabled="syncingEmby || scanningEmby || !embyConfigured"
            @click="handleExecuteEmbySync('delta')"
          >
            {{ syncingEmby ? '正在投递队列...' : `2. 一键导入新增作品${embyScanResult ? ` (${embyScanResult.new_count} 部)` : ''}` }}
          </button>
          <button type="button" class="btn btn-sm" @click="showEmbyConfig = !showEmbyConfig">
            {{ showEmbyConfig ? '收起配置' : '配置 Emby / 媒体库过滤' }}
          </button>
        </div>
      </div>

      <div class="muted" style="margin-bottom: 10px;">
        仅扫描 Emby 顶层电影 (<code class="mono">Movie</code>) 与剧集 (<code class="mono">Series</code>)，不扫单集，万部存量数秒完成；自动跳过本库已有作品，批量期间若遇豆瓣限流冷却自动排入后台周期补齐。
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
            <div class="muted">已在库与在途排队均自动跳过</div>
          </div>
          <div class="stat-card" style="padding: 10px 14px;">
            <div class="stat-label">本次待新增入库</div>
            <div class="stat-value" style="font-size: 22px; color: var(--primary);">{{ embyScanResult.new_count }}</div>
            <div class="muted">新增电影 {{ embyScanResult.new_movie_count }} · 新增剧集 {{ embyScanResult.new_tv_count }}</div>
          </div>
          <div class="stat-card" style="padding: 10px 14px;">
            <div class="stat-label">无 TMDB/IMDb 跳过</div>
            <div class="stat-value" style="font-size: 22px;">{{ embyScanResult.skipped_no_id_count }}</div>
            <div class="muted">
              直取 {{ embyScanResult.extraction_stats?.via_provider_tmdb || 0 }}
              · 路径 {{ embyScanResult.extraction_stats?.via_path_regex || 0 }}
              · IMDb换算 {{ embyScanResult.extraction_stats?.via_imdb_lookup || 0 }}
            </div>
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
              <td class="mono" style="min-width: 240px;">
                <div class="row" style="justify-content: space-between; gap: 8px; margin-bottom: 4px;">
                  <span>
                    {{ j.processed_count }} / {{ j.total_count }}
                    （✓ {{ j.success_count }}<template v-if="j.partial_count"> · ⚠ {{ j.partial_count }}</template> · ✗ {{ j.failed_count }}）
                  </span>
                  <strong v-if="j.total_count > 0">{{ jobProgressPercent(j) }}%</strong>
                </div>
                <div v-if="j.total_count > 0" class="job-progress-track">
                  <div class="job-progress-fill" :style="{ width: `${jobProgressPercent(j)}%` }"></div>
                </div>
                <div class="muted" style="font-size: 11px; margin-top: 3px;">
                  <span v-if="j.running_count">抓取中 {{ j.running_count }} · </span>
                  <span v-if="j.pending_count">排队中 {{ j.pending_count }}</span>
                  <span v-if="j.duplicate_count"> · 去重跳过 {{ j.duplicate_count }}</span>
                  <span v-if="j.skipped_count"> · 取消/跳过 {{ j.skipped_count }}</span>
                </div>
              </td>
              <td>
                <span :class="['badge', j.status === 'completed' ? 'badge-ok' : j.status === 'running' ? 'badge-warn' : j.status === 'failed' || j.status === 'needs_reconciliation' ? 'badge-danger' : 'badge-info']">
                  {{ j.status === 'needs_reconciliation' ? '待对账' : j.status }}
                </span>
              </td>
              <td class="mono muted">{{ formatDateTimeCST(j.created_at) }}</td>
              <td>
                <button
                  v-if="(j.status === 'running' || j.status === 'queued') && (j.pending_count || 0) > 0"
                  type="button"
                  class="btn btn-sm"
                  :disabled="cancellingJobId === j.id"
                  @click="handleCancelJob(j)"
                >
                  {{ cancellingJobId === j.id ? '取消中...' : '取消剩余排队' }}
                </button>
                <span v-else class="muted">-</span>
              </td>
            </tr>
            <tr v-if="jobs.length === 0">
              <td colspan="8" class="muted" style="text-align: center; padding: 24px;">暂无批量导入或同步任务</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>
</template>

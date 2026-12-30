<script setup lang="ts">
import { computed, onMounted, reactive, ref } from 'vue'
import { apiFetch, setToken } from '../api'

const emit = defineEmits<{ (e: 'notify', msg: string, kind?: 'ok' | 'error'): void }>()

const adminUsername = ref('admin')
const sourcesCfg = ref<any>(null)
const savedSourcesBaseline = ref<any>(null)
const sourcesRevision = ref<number>(1)
const policySync = ref<any>(null)
const runtimeCfg = ref<any>(null)
const apiKeys = ref<any[]>([])
const newKeyName = ref('')
const newlyCreatedKey = ref<{ name: string; key_value: string } | null>(null)
const testingSource = ref('')
const savingSource = ref('')
const testingMediaFlow = ref(false)
const testingEmby = ref(false)
const embyLibraries = ref<any[]>([])
const saving = ref(false)

// 管理员密码修改状态
const pwdForm = reactive({
  oldPassword: '',
  newPassword: '',
  confirmPassword: '',
})
const showPasswords = ref(false)
const changingPwd = ref(false)
const pwdError = ref('')
const oldPwdInput = ref<HTMLInputElement | null>(null)
const newPwdInput = ref<HTMLInputElement | null>(null)
const confirmPwdInput = ref<HTMLInputElement | null>(null)

const SOURCE_ORDER = ['tmdb', 'douban', 'bangumi', 'neodb'] as const

const SOURCE_LABELS: Record<string, string> = {
  tmdb: 'TMDB API v3/v4（双核心权威源之一 · 必填）',
  douban: '豆瓣（双核心权威源之一 · 含评分星级占比）',
  bangumi: 'Bangumi 番组计划（仅动漫作品启用抓取与展示 · 中文集名/声优）',
  neodb: 'NeoDB (neodb.social · 跨站外部 ID 桥接源)',
}

const SOURCE_SHORT_NAMES: Record<string, string> = {
  tmdb: 'TMDB',
  douban: '豆瓣',
  bangumi: 'Bangumi',
  neodb: 'NeoDB',
}

const EXIT_MODE_LABELS: Record<string, string> = {
  direct: '直连',
  global_proxy: '全局代理',
  custom_proxy: '源专属代理',
}

function cloneJson<T>(obj: T): T {
  return JSON.parse(JSON.stringify(obj))
}

function normalizeSourceForForm(s: any): any {
  const out = cloneJson(s || {})
  for (const k of ['api_key', 'access_token', 'cookie']) {
    if (out[`${k}_configured`]) {
      out[k] = ''
    }
  }
  return out
}

function applySourcesConfigFromServer(srcCfgRaw: any, rev?: number) {
  const srcCfg = cloneJson(srcCfgRaw || {})
  if (srcCfg?.sources) {
    for (const k of Object.keys(srcCfg.sources)) {
      srcCfg.sources[k] = normalizeSourceForForm(srcCfg.sources[k])
    }
  }
  sourcesCfg.value = srcCfg
  savedSourcesBaseline.value = cloneJson(srcCfg)
  if (typeof rev === 'number' && rev > 0) {
    sourcesRevision.value = rev
  }
}

function applySingleSourceFromServer(src: string, srcItemRaw: any, rev?: number) {
  if (!sourcesCfg.value?.sources || !savedSourcesBaseline.value?.sources) return
  const norm = normalizeSourceForForm(srcItemRaw)
  sourcesCfg.value.sources[src] = norm
  savedSourcesBaseline.value.sources[src] = cloneJson(norm)
  if (typeof rev === 'number' && rev > 0) {
    sourcesRevision.value = rev
  }
}

function normalizeRuntimeSection(rtCfg: any) {
  const out = cloneJson(rtCfg || {})
  if (out?.mediaflow?.api_key_configured) out.mediaflow.api_key = ''
  if (out?.emby?.api_key_configured) out.emby.api_key = ''
  if (!out.mediaflow) {
    out.mediaflow = {
      enabled: false,
      base_url: '',
      api_key: '',
      search_endpoint: '/api/open/v1/pt/search',
      site_policy: 'mp_default',
      timeout_seconds: 25,
      mapping_mode: 'off',
      mapping_endpoint: '/api/open/v1/metadata/cache/lookup',
      mapping_sample_percent: 5,
      mapping_allow_movie: false,
      mapping_timeout_seconds: 5,
    }
  } else {
    if (!out.mediaflow.mapping_mode) out.mediaflow.mapping_mode = 'off'
    if (!out.mediaflow.mapping_endpoint) out.mediaflow.mapping_endpoint = '/api/open/v1/metadata/cache/lookup'
    if (out.mediaflow.mapping_sample_percent === undefined) out.mediaflow.mapping_sample_percent = 5
    if (out.mediaflow.mapping_allow_movie === undefined) out.mediaflow.mapping_allow_movie = false
    if (out.mediaflow.mapping_timeout_seconds === undefined) out.mediaflow.mapping_timeout_seconds = 5
  }
  if (!out.emby) {
    out.emby = {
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
    if (out.emby.staged_batch_enabled === undefined) out.emby.staged_batch_enabled = true
    if (out.emby.batch_release_limit === undefined) out.emby.batch_release_limit = 100
    if (out.emby.pause_new_batches === undefined) out.emby.pause_new_batches = false
  }
  if (!out.scheduler) {
    out.scheduler = {
      enabled: true,
      auto_trending_enabled: false,
      airing_interval_hours: 6,
      recheck_interval_hours: 12,
      upcoming_interval_hours: 12,
      trending_interval_hours: 12,
      ended_refresh_days: 45,
      patrol_batch_limit: 50,
      targeted_ingest_mode: 'observe',
      targeted_ingest_sample_percent: 100,
      tmdb_history_season_mode: 'inherit',
      tmdb_history_season_percent: 0,
      pt_adjudication_mode: 'active',
      queue_fair_wake_enabled: true,
      douban_subresource_reuse_days: 7,
      douban_rating_reuse_hours: 24,
      recheck_stagger_max_minutes: 60,
    }
  } else {
    if (out.scheduler.patrol_batch_limit === undefined) out.scheduler.patrol_batch_limit = 50
    out.scheduler.tmdb_history_season_mode ??= 'inherit'
    out.scheduler.tmdb_history_season_percent ??= 0
    if (!out.scheduler.targeted_ingest_mode) out.scheduler.targeted_ingest_mode = 'observe'
    if (out.scheduler.targeted_ingest_sample_percent === undefined) out.scheduler.targeted_ingest_sample_percent = 100
    if (!out.scheduler.pt_adjudication_mode) out.scheduler.pt_adjudication_mode = 'active'
    if (out.scheduler.queue_fair_wake_enabled === undefined) out.scheduler.queue_fair_wake_enabled = true
    if (out.scheduler.douban_subresource_reuse_days === undefined) out.scheduler.douban_subresource_reuse_days = 7
    if (out.scheduler.douban_rating_reuse_hours === undefined) out.scheduler.douban_rating_reuse_hours = 24
    if (out.scheduler.recheck_stagger_max_minutes === undefined) out.scheduler.recheck_stagger_max_minutes = 60
  }
  return out
}

const isGlobalProxyDirty = computed(() => {
  if (!sourcesCfg.value || !savedSourcesBaseline.value) return false
  return String(sourcesCfg.value.global_proxy || '').trim() !== String(savedSourcesBaseline.value.global_proxy || '').trim()
})

function isSourceDirty(src: string): boolean {
  if (!sourcesCfg.value?.sources?.[src] || !savedSourcesBaseline.value?.sources?.[src]) return false
  return JSON.stringify(sourcesCfg.value.sources[src]) !== JSON.stringify(savedSourcesBaseline.value.sources[src])
}

const dirtySourceNames = computed<string[]>(() => {
  const list: string[] = []
  if (isGlobalProxyDirty.value) list.push('全局代理')
  for (const src of SOURCE_ORDER) {
    if (isSourceDirty(src)) list.push(SOURCE_SHORT_NAMES[src] || src)
  }
  return list
})

const hasAnySourceDirty = computed(() => dirtySourceNames.value.length > 0)

function formatRoleSyncText(role: 'worker' | 'scheduler'): { label: string; cls: string } {
  const ps = policySync.value
  if (!ps) return { label: '未知', cls: 'badge-muted' }
  const savedRev = Number(ps.saved_sources_revision || sourcesRevision.value || 1)
  const alive = role === 'worker' ? Boolean(ps.worker_alive) : Boolean(ps.scheduler_alive)
  const appRev = role === 'worker' ? ps.worker_applied_revision : ps.scheduler_applied_revision
  const syncErr = role === 'worker' ? ps.worker_sync_error : ps.scheduler_sync_error
  if (syncErr) return { label: `同步异常(${syncErr.slice(0, 28)})`, cls: 'badge-danger' }
  if (!alive) return { label: '离线/未拆分', cls: 'badge-muted' }
  if (appRev === undefined || appRev === null) return { label: '等待心跳确认', cls: 'badge-warn' }
  if (Number(appRev) >= savedRev) return { label: `已采用 #${appRev}`, cls: 'badge-ok' }
  return { label: `待同步 (#${appRev} → #${savedRev})`, cls: 'badge-warn' }
}

async function refreshPolicySyncOnly() {
  try {
    const cfg = await apiFetch('/api/admin/settings')
    if (cfg.policy_sync) policySync.value = cfg.policy_sync
    if (typeof cfg.sources_config_revision === 'number') {
      sourcesRevision.value = cfg.sources_config_revision
    }
  } catch {
    // 忽略次要刷新异常，保留用户当前草稿
  }
}

async function loadSettings() {
  try {
    const [cfg, keys] = await Promise.all([
      apiFetch('/api/admin/settings'),
      apiFetch('/api/admin/api-keys'),
    ])
    adminUsername.value = cfg.admin_username || 'admin'
    applySourcesConfigFromServer(cfg.sources_config, cfg.sources_config_revision)
    policySync.value = cfg.policy_sync || null
    runtimeCfg.value = normalizeRuntimeSection(cfg.runtime_config)
    apiKeys.value = keys
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function saveSources(): Promise<boolean> {
  if (!sourcesCfg.value) return false
  saving.value = true
  try {
    const res = await apiFetch('/api/admin/settings/sources', {
      method: 'PUT',
      body: JSON.stringify({
        ...sourcesCfg.value,
        expected_revision: sourcesRevision.value,
      }),
    })
    if (res?.sources_config) {
      applySourcesConfigFromServer(res.sources_config, res.revision)
    }
    emit('notify', `四大数据源及全局代理配置已保存（修订 #${res.revision ?? sourcesRevision.value}，留空密钥自动保留原值）`, 'ok')
    void refreshPolicySyncOnly()
    return true
  } catch (e: any) {
    emit('notify', e.message, 'error')
    return false
  } finally {
    saving.value = false
  }
}

async function saveSingleSource(src: string): Promise<boolean> {
  if (!sourcesCfg.value?.sources?.[src]) return false
  savingSource.value = src
  try {
    const res = await apiFetch(`/api/admin/settings/sources/${src}`, {
      method: 'PATCH',
      body: JSON.stringify({
        expected_revision: sourcesRevision.value,
        source_config: sourcesCfg.value.sources[src],
      }),
    })
    if (res?.source_config) {
      applySingleSourceFromServer(src, res.source_config, res.revision)
    }
    emit('notify', `[${SOURCE_SHORT_NAMES[src] || src}] 配置已独立保存（修订 #${res.revision ?? sourcesRevision.value}，其余草稿不受影响）`, 'ok')
    void refreshPolicySyncOnly()
    return true
  } catch (e: any) {
    emit('notify', e.message, 'error')
    return false
  } finally {
    savingSource.value = ''
  }
}

async function saveRuntimeSection(section: 'emby' | 'mediaflow' | 'scheduler') {
  if (!runtimeCfg.value) return
  if (section === 'emby' && runtimeCfg.value.emby) {
    runtimeCfg.value.emby.enabled = Boolean(
      runtimeCfg.value.emby.base_url?.trim() &&
        (runtimeCfg.value.emby.api_key?.trim() || runtimeCfg.value.emby.api_key_configured)
    )
  }
  saving.value = true
  const labels: Record<string, string> = {
    emby: 'Emby 服务器连接与定时差量同步配置',
    mediaflow: 'MediaFlow Open API v1 联动配置',
    scheduler: '定时追更与自愈复核调度策略',
  }
  try {
    const res = await apiFetch('/api/admin/settings/runtime', {
      method: 'PUT',
      body: JSON.stringify({ [section]: runtimeCfg.value[section] }),
    })
    if (res?.runtime_config?.[section]) {
      const normalized = normalizeRuntimeSection(res.runtime_config)
      runtimeCfg.value[section] = normalized[section]
    }
    emit('notify', `${labels[section]}已独立保存（其余分区草稿与既有密钥均保留）`, 'ok')
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    saving.value = false
  }
}

async function testSource(src: string, saveFirst = false) {
  testingSource.value = src
  try {
    if (saveFirst) {
      const okSave = await saveSingleSource(src)
      if (!okSave) {
        // 保存失败立即停止，绝不继续测试旧配置
        return
      }
    }
    const res = await apiFetch(`/api/admin/sources/${src}/test`, { method: 'POST' })
    const exitLabel = EXIT_MODE_LABELS[res.exit_mode] || res.exit_mode || '未知'
    const msText = res.elapsed_ms !== undefined ? `，耗时 ${res.elapsed_ms}ms` : ''
    if (res.ok) {
      emit('notify', `[${SOURCE_SHORT_NAMES[src] || src}] 已保存配置连通通过（出口: ${exitLabel}${msText}）`, 'ok')
    } else {
      const codeText = res.error_code ? ` [${res.error_code}]` : ''
      emit('notify', `[${SOURCE_SHORT_NAMES[src] || src}] 连通失败（出口: ${exitLabel}${msText}）${codeText}：${res.error}`, 'error')
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    testingSource.value = ''
  }
}

async function testMediaFlow() {
  testingMediaFlow.value = true
  try {
    const res = await apiFetch('/api/admin/mediaflow/test', {
      method: 'POST',
      body: JSON.stringify(runtimeCfg.value),
    })
    if (res.ok) {
      emit('notify', `MediaFlow 连通成功：${res.detail || res.url}`, 'ok')
    } else {
      emit('notify', `MediaFlow 连通失败：${res.error}`, 'error')
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    testingMediaFlow.value = false
  }
}

async function testEmby() {
  testingEmby.value = true
  try {
    const res = await apiFetch('/api/admin/emby/test', {
      method: 'POST',
      body: JSON.stringify({ emby: runtimeCfg.value.emby }),
    })
    if (res.ok) {
      embyLibraries.value = res.libraries || []
      runtimeCfg.value.emby.enabled = true
      emit('notify', `Emby「${res.server?.server_name}」连通成功，读取到 ${embyLibraries.value.length} 个媒体库`, 'ok')
    } else {
      emit('notify', `Emby 连通失败：${res.error}`, 'error')
    }
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    testingEmby.value = false
  }
}

function toggleEmbyLib(libId: string) {
  const arr: string[] = runtimeCfg.value.emby.selected_library_ids || []
  const idx = arr.indexOf(libId)
  if (idx >= 0) arr.splice(idx, 1)
  else arr.push(libId)
  runtimeCfg.value.emby.selected_library_ids = [...arr]
}

async function refreshApiKeysOnly() {
  try {
    apiKeys.value = await apiFetch('/api/admin/api-keys')
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function createKey() {
  if (!newKeyName.value.trim()) {
    emit('notify', '请输入应用名称（如 MediaFlow）', 'error')
    return
  }
  try {
    const created = await apiFetch('/api/admin/api-keys', {
      method: 'POST',
      body: JSON.stringify({ name: newKeyName.value.trim(), scopes: ['v1'] }),
    })
    if (created?.key_value) {
      newlyCreatedKey.value = { name: created.name, key_value: created.key_value }
    }
    emit('notify', '已签发新 API Key（请立即复制保存，后续列表仅展示掩码）', 'ok')
    newKeyName.value = ''
    await refreshApiKeysOnly()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function copyNewKey() {
  if (!newlyCreatedKey.value?.key_value) return
  try {
    await navigator.clipboard.writeText(newlyCreatedKey.value.key_value)
    emit('notify', '已复制新签发的 API Key 到剪贴板', 'ok')
  } catch {
    emit('notify', '请手动选中上方密钥复制保存', 'error')
  }
}

async function toggleKey(k: any) {
  await apiFetch(`/api/admin/api-keys/${k.id}?is_active=${!k.is_active}`, { method: 'PATCH' })
  await refreshApiKeysOnly()
}

async function deleteKey(k: any) {
  if (!confirm(`确定删除 API Key「${k.name}」？`)) return
  await apiFetch(`/api/admin/api-keys/${k.id}`, { method: 'DELETE' })
  await refreshApiKeysOnly()
}

function validatePasswordOnBlur() {
  if (pwdForm.newPassword && pwdForm.newPassword.length < 6) {
    pwdError.value = '新密码长度至少需要 6 位字符'
    return
  }
  if (pwdForm.newPassword && pwdForm.confirmPassword && pwdForm.newPassword !== pwdForm.confirmPassword) {
    pwdError.value = '两次输入的新密码不一致'
  }
}

async function handleChangePassword() {
  pwdError.value = ''
  if (!pwdForm.oldPassword) {
    pwdError.value = '请输入当前登录密码'
    oldPwdInput.value?.focus()
    return
  }
  if (pwdForm.newPassword.length < 6) {
    pwdError.value = '新密码长度至少需要 6 位字符'
    newPwdInput.value?.focus()
    return
  }
  if (pwdForm.newPassword !== pwdForm.confirmPassword) {
    pwdError.value = '两次输入的新密码不一致，请核对'
    confirmPwdInput.value?.focus()
    return
  }
  if (pwdForm.newPassword === pwdForm.oldPassword) {
    pwdError.value = '新密码不能与当前密码相同'
    newPwdInput.value?.focus()
    return
  }

  changingPwd.value = true
  try {
    const res = await apiFetch('/api/admin/auth/change-password', {
      method: 'POST',
      body: JSON.stringify({
        old_password: pwdForm.oldPassword,
        new_password: pwdForm.newPassword,
      }),
    })
    if (res.access_token) {
      setToken(res.access_token)
    }
    pwdForm.oldPassword = ''
    pwdForm.newPassword = ''
    pwdForm.confirmPassword = ''
    showPasswords.value = false
    emit('notify', '管理员登录密码已更新，下次登录请使用新密码', 'ok')
  } catch (e: any) {
    pwdError.value = e.message || '修改密码失败'
    emit('notify', pwdError.value, 'error')
    oldPwdInput.value?.focus()
  } finally {
    changingPwd.value = false
  }
}

onMounted(loadSettings)
</script>

<template>
  <div v-if="sourcesCfg && runtimeCfg">
    <div class="page-header">
      <div>
        <h2>系统安全、四大核心源、Emby 同步与 MediaFlow 设置</h2>
        <span class="muted">
          Windows 本机测试：下方填本机代理（如 http://127.0.0.1:7890），海外源跟随全局、豆瓣直连；境外服务器生产：海外源直连、豆瓣配专属代理。
        </span>
      </div>
      <div class="row" style="gap: 8px; flex-wrap: wrap;">
        <span v-if="hasAnySourceDirty" class="badge badge-warn">
          未保存：{{ dirtySourceNames.join(' / ') }}
        </span>
        <button type="button" class="btn btn-primary" :disabled="saving" @click="saveSources">
          {{ saving ? '保存中...' : '保存全部数据源设置' }}
        </button>
      </div>
    </div>

    <!-- 跨进程数据源策略生效状态栏 -->
    <div class="card" style="padding: 10px 14px;">
      <div class="row" style="justify-content: space-between; gap: 12px; flex-wrap: wrap; font-size: 13px;">
        <div class="row" style="gap: 10px; flex-wrap: wrap;">
          <strong>数据源策略跨进程同步状态</strong>
          <span class="badge badge-info mono">已保存修订 #{{ sourcesRevision }}</span>
          <span>
            Worker：
            <span :class="['badge', formatRoleSyncText('worker').cls]">{{ formatRoleSyncText('worker').label }}</span>
          </span>
          <span>
            Scheduler：
            <span :class="['badge', formatRoleSyncText('scheduler').cls]">{{ formatRoleSyncText('scheduler').label }}</span>
          </span>
        </div>
        <button type="button" class="btn btn-sm" @click="refreshPolicySyncOnly">刷新同步状态</button>
      </div>
    </div>

    <div class="card">
      <div class="row" style="justify-content: space-between; margin-bottom: 8px;">
        <h3 style="margin: 0;">全局默认网络代理</h3>
        <span v-if="isGlobalProxyDirty" class="badge badge-warn">未保存</span>
      </div>
      <div class="row">
        <input
          v-model="sourcesCfg.global_proxy"
          type="text"
          placeholder="例如 http://127.0.0.1:7890 或 socks5://127.0.0.1:1080（留空则全局直连）"
          style="flex: 1; max-width: 520px;"
        />
        <span class="muted">支持 HTTP / HTTPS / SOCKS5 代理，下方四大核心源可独立覆盖出口策略</span>
      </div>
    </div>

    <!-- 四大核心数据源配置（支持单源独立保存与安全连通性测试） -->
    <div class="grid-2">
      <div v-for="src in SOURCE_ORDER" :key="src" class="card">
        <template v-if="sourcesCfg.sources[src]">
          <div class="row" style="justify-content: space-between; margin-bottom: 10px; gap: 8px; flex-wrap: wrap;">
            <div class="row" style="gap: 6px;">
              <strong>{{ SOURCE_LABELS[src] || src }}</strong>
              <span v-if="isSourceDirty(src)" class="badge badge-warn">未保存</span>
            </div>
            <div class="row" style="gap: 6px; flex-wrap: wrap;">
              <label class="row muted" style="gap: 4px; cursor: pointer;">
                <input v-model="sourcesCfg.sources[src].enabled" type="checkbox" /> 启用
              </label>
              <button
                type="button"
                class="btn btn-sm btn-primary"
                :disabled="saving || savingSource === src"
                @click="saveSingleSource(src)"
              >
                {{ savingSource === src ? '保存中...' : '保存此源' }}
              </button>
              <button
                type="button"
                class="btn btn-sm"
                :disabled="testingSource === src"
                :title="isSourceDirty(src) ? '仅测试已保存配置；如需测新改动请先点击保存此源' : '测试当前已保存配置连通性'"
                @click="testSource(src, false)"
              >
                {{ testingSource === src ? '测试中...' : '测已保存配置' }}
              </button>
              <button
                v-if="isSourceDirty(src)"
                type="button"
                class="btn btn-sm"
                :disabled="testingSource === src || savingSource === src"
                @click="testSource(src, true)"
              >
                保存并测试
              </button>
            </div>
          </div>

          <div class="form-grid">
            <div v-if="'api_key' in sourcesCfg.sources[src]" class="field">
              <label>
                API Key / v4 Read Token
                <span v-if="sourcesCfg.sources[src].api_key_configured" class="badge badge-ok" style="margin-left: 6px;">已配置</span>
              </label>
              <input
                v-model="sourcesCfg.sources[src].api_key"
                type="password"
                :placeholder="sourcesCfg.sources[src].api_key_configured ? '已配置（留空保持原值，填写则替换）' : '填写 TMDB API Key'"
              />
            </div>
            <div v-if="'access_token' in sourcesCfg.sources[src]" class="field">
              <label>
                Access Token（可选）
                <span v-if="sourcesCfg.sources[src].access_token_configured" class="badge badge-ok" style="margin-left: 6px;">已配置</span>
              </label>
              <input
                v-model="sourcesCfg.sources[src].access_token"
                type="password"
                :placeholder="sourcesCfg.sources[src].access_token_configured ? '已配置（留空保持原值，填写则替换）' : '可选填写'"
              />
            </div>
            <div v-if="'cookie' in sourcesCfg.sources[src]" class="field">
              <label>
                豆瓣登录 Cookie（网页兜底用）
                <span v-if="sourcesCfg.sources[src].cookie_configured" class="badge badge-ok" style="margin-left: 6px;">已配置</span>
              </label>
              <input
                v-model="sourcesCfg.sources[src].cookie"
                type="password"
                :placeholder="sourcesCfg.sources[src].cookie_configured ? '已配置（留空保持原值，填写则替换）' : '可选，触发风控时作为网页兜底'"
              />
            </div>
            <div class="field">
              <label>网络出口代理模式</label>
              <select v-model="sourcesCfg.sources[src].proxy_mode">
                <option value="direct">直连 (direct)</option>
                <option value="global">跟随全局代理 (global)</option>
                <option value="custom">源专属独立代理 (custom)</option>
              </select>
            </div>
            <div v-if="sourcesCfg.sources[src].proxy_mode === 'custom'" class="field">
              <label>专属代理地址</label>
              <input v-model="sourcesCfg.sources[src].custom_proxy" type="text" placeholder="http://user:pass@host:port 或 socks5://..." />
            </div>
            <div class="field">
              <label>令牌桶限流 (req/s) & 抖动(s)</label>
              <div class="row">
                <input
                  v-model.number="sourcesCfg.sources[src].rate_per_sec"
                  type="number"
                  min="0.05"
                  max="100"
                  step="0.05"
                  style="width: 96px;"
                />
                <input
                  v-model.number="sourcesCfg.sources[src].jitter_max_sec"
                  type="number"
                  min="0"
                  max="60"
                  step="0.05"
                  style="width: 96px;"
                />
              </div>
            </div>
          </div>

          <div v-if="src === 'douban'" class="row" style="margin-top: 10px;">
            <label class="row muted" style="gap: 4px;"><input v-model="sourcesCfg.sources.douban.enable_frodo_api" type="checkbox" /> 移动端接口</label>
            <label class="row muted" style="gap: 4px;"><input v-model="sourcesCfg.sources.douban.enable_web_fallback" type="checkbox" /> Cookie 网页端（含星级占比）</label>
          </div>
        </template>
      </div>
    </div>

    <!-- 四源区底部就近全量保存操作栏（清晰标明受影响范围，保存仅局部刷新不丢失下方草稿） -->
    <div class="card" style="margin-top: -4px;">
      <div class="row" style="justify-content: space-between; gap: 12px; flex-wrap: wrap;">
        <div class="muted" style="font-size: 13px;">
          <template v-if="hasAnySourceDirty">
            <strong style="color: var(--warn, #d97706);">待保存数据源改动：</strong>{{ dirtySourceNames.join('、') }}
            （点击右侧将一次性提交全局代理及全部四大数据源配置，不影响下方 Emby / MediaFlow / 调度草稿）
          </template>
          <template v-else>
            全局代理与 TMDB / 豆瓣 / Bangumi / NeoDB 配置均已与服务端修订 #{{ sourcesRevision }} 同步；可单源点击「保存此源」或在此统一保存。
          </template>
        </div>
        <button type="button" class="btn btn-primary" :disabled="saving" @click="saveSources">
          {{ saving ? '保存中...' : '保存全部数据源设置（全局代理 + 四源）' }}
        </button>
      </div>
    </div>

    <!-- Emby 服务器存量/定时差量同步 + MediaFlow Open API v1 PT 搜种印证 -->
    <div class="grid-2">
      <div class="card">
        <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
          <h3 style="margin: 0;">Emby 服务器连接与定时差量同步</h3>
          <button type="button" class="btn btn-sm" :disabled="testingEmby" @click="testEmby">
            {{ testingEmby ? '连接中...' : '测试连通 & 加载媒体库' }}
          </button>
        </div>
        <p class="muted" style="margin-top: 0;">
          仅从 Emby 拉取顶层电影/剧集存量与每日新入库作品（不从 MediaFlow 拉存量）；开启定时同步后，Emby 新刮削的作品将自动跟进收录至本平台。
        </p>

        <div class="form-grid" style="margin-bottom: 12px;">
          <div class="field">
            <label>Emby 服务器地址</label>
            <input v-model="runtimeCfg.emby.base_url" type="text" placeholder="例如 http://192.168.1.100:8096" />
          </div>
          <div class="field">
            <label>
              Emby API Key
              <span v-if="runtimeCfg.emby.api_key_configured" class="badge badge-ok" style="margin-left: 6px;">已配置</span>
            </label>
            <input
              v-model="runtimeCfg.emby.api_key"
              type="password"
              :placeholder="runtimeCfg.emby.api_key_configured ? '已配置（留空保持原值，填写则替换）' : 'Emby API Key'"
            />
          </div>
          <div class="field">
            <label>定时自动差量同步开关</label>
            <label class="row" style="padding-top: 6px; cursor: pointer;">
              <input v-model="runtimeCfg.emby.auto_sync_enabled" type="checkbox" />
              <span>自动差量同步 Emby 新增作品</span>
            </label>
          </div>
          <div class="field">
            <label>自动差量同步周期（小时）</label>
            <input v-model.number="runtimeCfg.emby.auto_sync_interval_hours" type="number" min="1" max="168" />
          </div>
          <div class="field">
            <label>按新增作品数分批放行上限（部）</label>
            <div class="row" style="gap: 8px;">
              <label class="row" style="gap: 4px; cursor: pointer;">
                <input v-model="runtimeCfg.emby.staged_batch_enabled" type="checkbox" />
                <span>启用</span>
              </label>
              <input v-model.number="runtimeCfg.emby.batch_release_limit" type="number" min="0" max="5000" style="width: 96px;" />
            </div>
          </div>
          <div class="field">
            <label>暂停后续新批次（定时与手动共用）</label>
            <label class="row" style="padding-top: 6px; cursor: pointer;">
              <input v-model="runtimeCfg.emby.pause_new_batches" type="checkbox" />
              <span>暂停新批次放行（不影响已入队任务）</span>
            </label>
          </div>
        </div>

        <div v-if="embyLibraries.length > 0" style="margin-bottom: 12px;">
          <div class="muted" style="margin-bottom: 6px;">限定同步的媒体库（不勾选则同步全部影视库）：</div>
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
                @change="toggleEmbyLib(lib.id)"
              />
              <span>{{ lib.name }}</span>
              <span class="sub-pill-cnt">({{ lib.collection_type }})</span>
            </label>
          </div>
        </div>

        <button type="button" class="btn btn-primary" :disabled="saving" @click="saveRuntimeSection('emby')">保存 Emby 同步配置</button>
      </div>

      <div class="card">
        <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
          <h3 style="margin: 0;">MediaFlow Open API v1 (PT 搜种智能印证)</h3>
          <button type="button" class="btn btn-sm" :disabled="testingMediaFlow" @click="testMediaFlow">
            {{ testingMediaFlow ? '测试中...' : '测试 Open API 连通' }}
          </button>
        </div>
        <p class="muted" style="margin-top: 0;">
          对齐 MediaFlow v2.6.38 <code class="mono">POST /api/open/v1/pt/search</code> 契约（<code class="mono">data-meta</code> 信封 + <code class="mono">arbiter_summary</code> 整季包共识/最高正片集号裁决）。
        </p>

        <div class="form-grid" style="margin-bottom: 14px;">
          <div class="field">
            <label>启用 MediaFlow PT 搜种印证</label>
            <label class="row" style="padding-top: 6px; cursor: pointer;">
              <input v-model="runtimeCfg.mediaflow.enabled" type="checkbox" />
              <span>TMDB 与豆瓣集数不一致时自动调用</span>
            </label>
          </div>
          <div class="field">
            <label>MediaFlow 服务地址 base_url</label>
            <input v-model="runtimeCfg.mediaflow.base_url" type="text" placeholder="例如 http://127.0.0.1:18080" />
          </div>
          <div class="field">
            <label>
              Open API Key（需含 pt:search Scope）
              <span v-if="runtimeCfg.mediaflow.api_key_configured" class="badge badge-ok" style="margin-left: 6px;">已配置</span>
            </label>
            <input
              v-model="runtimeCfg.mediaflow.api_key"
              type="password"
              :placeholder="runtimeCfg.mediaflow.api_key_configured ? '已配置（留空保持原值，填写则替换）' : '例如 mf_live_xxxxxxxxxxxxxxxx'"
            />
          </div>
          <div class="field">
            <label>PT 站点路由策略 (site_policy)</label>
            <select v-model="runtimeCfg.mediaflow.site_policy">
              <option value="mp_default">MoviePilot 默认索引站点 (mp_default)</option>
              <option value="mediaflow_rule">复用 MediaFlow 动漫/非动漫规则 (mediaflow_rule)</option>
            </select>
          </div>
          <div class="field">
            <label for="mf-search-endpoint">PT 检索接口路径</label>
            <input id="mf-search-endpoint" v-model="runtimeCfg.mediaflow.search_endpoint" type="text" placeholder="/api/open/v1/pt/search" />
          </div>
          <div class="field">
            <label for="mf-mapping-mode">同机只读豆瓣映射协同模式</label>
            <select id="mf-mapping-mode" v-model="runtimeCfg.mediaflow.mapping_mode" aria-describedby="mf-mapping-help">
              <option value="off">关闭 (off · 默认，零额外调用)</option>
              <option value="observe">只读对照统计 (observe · 仅统计命中/冲突，不写回)</option>
              <option value="active">灰度启用免搜索 (active · 命中核验映射免豆瓣搜索)</option>
            </select>
            <span id="mf-mapping-help" class="muted" style="font-size: 11px;">
              仅读取已核验缓存，未命中绝不触发上游外查；本地人工锁优先，拒绝循环引用，融合结果不作集数第三票。
            </span>
          </div>
          <div class="field">
            <label for="mf-mapping-endpoint">只读映射批量查询接口</label>
            <input
              id="mf-mapping-endpoint"
              v-model="runtimeCfg.mediaflow.mapping_endpoint"
              type="text"
              placeholder="/api/open/v1/metadata/cache/lookup"
              autocorrect="off"
              autocapitalize="none"
              spellcheck="false"
            />
          </div>
          <div class="field">
            <label for="mf-mapping-sample">映射协同抽样比例（0~100%）</label>
            <input id="mf-mapping-sample" v-model.number="runtimeCfg.mediaflow.mapping_sample_percent" type="number" min="0" max="100" />
          </div>
          <div class="field">
            <label for="mf-mapping-timeout">映射查询超时（1~15 秒）</label>
            <input id="mf-mapping-timeout" v-model.number="runtimeCfg.mediaflow.mapping_timeout_seconds" type="number" min="1" max="15" />
          </div>
          <div class="field">
            <label for="mf-mapping-movie">允许电影启用映射协同</label>
            <label class="row" style="padding-top: 6px; cursor: pointer;">
              <input id="mf-mapping-movie" v-model="runtimeCfg.mediaflow.mapping_allow_movie" type="checkbox" />
              <span>默认仅剧集，勾选后电影同步参与协同验证</span>
            </label>
          </div>
        </div>
        <button type="button" class="btn btn-primary" :disabled="saving" @click="saveRuntimeSection('mediaflow')">保存 MediaFlow 配置</button>
      </div>
    </div>

    <!-- 独立的定时追更、自愈复核与巡检调度配置卡片 -->
    <div v-if="runtimeCfg.scheduler" class="card">
      <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
        <div>
          <h3 style="margin: 0;">定时追更、自愈复核与后台巡检调度策略</h3>
          <span class="muted">
            默认保持保守稳妥配置（在播 6 小时、分歧复核 12 小时、单轮最多 50 部），并保留在播追更名额防饥饿。
          </span>
        </div>
        <button type="button" class="btn btn-primary" :disabled="saving" @click="saveRuntimeSection('scheduler')">
          保存调度策略
        </button>
      </div>

      <div class="form-grid">
        <div class="field">
          <label>定时后台巡检开关</label>
          <label class="row" style="padding-top: 6px; cursor: pointer;">
            <input v-model="runtimeCfg.scheduler.enabled" type="checkbox" />
            <span>启用 5 分钟周期自动追更与到期自愈派发</span>
          </label>
        </div>
        <div class="field">
          <label>在播连载剧追更间隔（小时）</label>
          <input v-model.number="runtimeCfg.scheduler.airing_interval_hours" type="number" min="1" max="168" />
        </div>
        <div class="field">
          <label>待复核/分歧作品自愈间隔（小时）</label>
          <input v-model.number="runtimeCfg.scheduler.recheck_interval_hours" type="number" min="1" max="168" />
        </div>
        <div class="field">
          <label>单轮巡检最大派发数（1~200 部）</label>
          <input v-model.number="runtimeCfg.scheduler.patrol_batch_limit" type="number" min="1" max="200" />
        </div>
        <div class="field">
          <label>定向采集与稳定季跳过策略</label>
          <select v-model="runtimeCfg.scheduler.targeted_ingest_mode">
            <option value="observe">只读演练采样 (observe · 仅记录可跳过请求，保守拉取)</option>
            <option value="active">正式启用定向采集 (active · 按缺口源/变更季精准补抓)</option>
          </select>
        </div>
        <div class="field">
          <label>定向采集固定作品抽样比例（0~100%）</label>
          <input v-model.number="runtimeCfg.scheduler.targeted_ingest_sample_percent" type="number" min="0" max="100" />
        </div>
        <div class="field">
          <label for="history-season-mode">TMDB 完结季策略</label>
          <select id="history-season-mode" v-model="runtimeCfg.scheduler.tmdb_history_season_mode">
            <option value="inherit">沿用当前策略，严格校验季身份</option>
            <option value="off">关闭自动跳季和英文复用</option>
            <option value="pilot">仅试点完结季，自动巡检不缩减来源</option>
          </select>
        </div>
        <div class="field" v-if="runtimeCfg.scheduler.tmdb_history_season_mode === 'pilot'">
          <label for="history-season-percent">合格作品固定分组比例</label>
          <select id="history-season-percent" v-model.number="runtimeCfg.scheduler.tmdb_history_season_percent">
            <option v-for="pct in [0, 5, 20, 100]" :key="pct" :value="pct">{{ pct }}%</option>
          </select>
        </div>
        <div class="field">
          <label for="sched-pt-mode">PT 集数裁决灰度模式</label>
          <select id="sched-pt-mode" v-model="runtimeCfg.scheduler.pt_adjudication_mode">
            <option value="active">正式启用 v2 规范化裁决 (active)</option>
            <option value="shadow">影子比对模式 (shadow · 仅记录新旧差异不改写)</option>
            <option value="legacy">回退旧版规则 (legacy)</option>
          </select>
        </div>
        <div class="field">
          <label for="sched-db-sub-days">豆瓣完结演职员/简介复用周期（1~30 天）</label>
          <input id="sched-db-sub-days" v-model.number="runtimeCfg.scheduler.douban_subresource_reuse_days" type="number" min="1" max="30" />
        </div>
        <div class="field">
          <label for="sched-db-rating-h">豆瓣评分分布复用周期（1~168 小时）</label>
          <input id="sched-db-rating-h" v-model.number="runtimeCfg.scheduler.douban_rating_reuse_hours" type="number" min="1" max="168" />
        </div>
        <div class="field">
          <label for="sched-recheck-stagger">常规复核错峰窗口上限（15~120 分钟）</label>
          <input id="sched-recheck-stagger" v-model.number="runtimeCfg.scheduler.recheck_stagger_max_minutes" type="number" min="15" max="120" />
        </div>
        <div class="field">
          <label>双池公平唤醒与有界游标续取</label>
          <label class="row" style="padding-top: 6px; cursor: pointer;">
            <input v-model="runtimeCfg.scheduler.queue_fair_wake_enabled" type="checkbox" />
            <span>启用快速/批量双池配额保护（满额预留 1/4 批量槽位）</span>
          </label>
        </div>
      </div>
    </div>

    <!-- 管理员登录密码修改 -->
    <div class="card">
      <form aria-labelledby="admin-pwd-heading" @submit.prevent="handleChangePassword">
        <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
          <div>
            <h3 id="admin-pwd-heading" style="margin: 0;">管理员账号安全 · 修改登录密码</h3>
            <span id="admin-pwd-hint" class="muted">修改后立即生效并自动续期当前会话，新密码长度不少于 6 位字符。</span>
          </div>
          <button
            type="button"
            class="btn btn-sm"
            :aria-pressed="showPasswords"
            @click="showPasswords = !showPasswords"
          >
            {{ showPasswords ? '隐藏密码明文' : '显示密码明文' }}
          </button>
        </div>

        <div class="form-grid" style="margin-bottom: 12px;">
          <div class="field">
            <label for="admin-account-username">管理员账号</label>
            <input
              id="admin-account-username"
              name="username"
              type="text"
              :value="adminUsername"
              autocomplete="username"
              spellcheck="false"
              readonly
              class="input-readonly"
            />
          </div>
          <div class="field">
            <label for="admin-current-password">当前密码 *</label>
            <input
              id="admin-current-password"
              ref="oldPwdInput"
              v-model="pwdForm.oldPassword"
              name="current_password"
              :type="showPasswords ? 'text' : 'password'"
              autocomplete="current-password"
              required
              placeholder="输入当前登录密码"
              @input="pwdError = ''"
            />
          </div>
          <div class="field">
            <label for="admin-new-password">新密码（至少 6 位） *</label>
            <input
              id="admin-new-password"
              ref="newPwdInput"
              v-model="pwdForm.newPassword"
              name="new_password"
              :type="showPasswords ? 'text' : 'password'"
              autocomplete="new-password"
              minlength="6"
              required
              aria-describedby="admin-pwd-hint"
              placeholder="设置至少 6 位新密码"
              @input="pwdError = ''"
              @blur="validatePasswordOnBlur"
            />
          </div>
          <div class="field">
            <label for="admin-confirm-password">确认新密码 *</label>
            <input
              id="admin-confirm-password"
              ref="confirmPwdInput"
              v-model="pwdForm.confirmPassword"
              name="confirm_password"
              :type="showPasswords ? 'text' : 'password'"
              autocomplete="new-password"
              minlength="6"
              required
              :aria-invalid="pwdError ? 'true' : undefined"
              placeholder="再次输入新密码"
              @input="pwdError = ''"
              @blur="validatePasswordOnBlur"
            />
          </div>
        </div>

        <div class="row" style="justify-content: space-between;">
          <div>
            <span v-if="pwdError" role="alert" style="color: var(--danger); font-size: 13px; font-weight: 500;">
              {{ pwdError }}
            </span>
          </div>
          <button type="submit" class="btn btn-primary" :disabled="changingPwd">
            {{ changingPwd ? '正在更新密码...' : '更新管理员密码' }}
          </button>
        </div>
      </form>
    </div>

    <!-- 下游 API Key 管理 -->
    <div class="card">
      <h3>下游系统访问本平台 REST API Key 管理</h3>
      <div class="row" style="margin-bottom: 12px;">
        <input v-model="newKeyName" type="text" placeholder="应用名称，如 MediaFlow-Prod" style="max-width: 320px; flex: 1;" />
        <button type="button" class="btn btn-primary" @click="createKey">+ 签发新 Key</button>
      </div>
      <div
        v-if="newlyCreatedKey"
        style="margin-bottom: 12px; padding: 10px 12px; border: 1px solid var(--border); border-radius: 8px; background: var(--bg);"
      >
        <div class="row" style="justify-content: space-between; gap: 8px; flex-wrap: wrap;">
          <div>
            <strong>新签发密钥（{{ newlyCreatedKey.name }}）仅本次展示明文：</strong>
            <code class="mono">{{ newlyCreatedKey.key_value }}</code>
          </div>
          <div class="row" style="gap: 6px;">
            <button type="button" class="btn btn-sm btn-primary" @click="copyNewKey">复制明文</button>
            <button type="button" class="btn btn-sm" @click="newlyCreatedKey = null">我已保存，关闭</button>
          </div>
        </div>
      </div>
      <div tabindex="0" role="region" aria-label="API Key 列表" class="table-wrapper">
        <table>
          <thead>
            <tr>
              <th scope="col">应用名称</th>
              <th scope="col">掩码标识</th>
              <th scope="col">用途 / 状态</th>
              <th scope="col">调用次数</th>
              <th scope="col">最近调用时间</th>
              <th scope="col">操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="k in apiKeys" :key="k.id">
              <td>{{ k.name }}</td>
              <td class="mono">{{ k.key_masked || '****' }}</td>
              <td>
                <span class="badge badge-muted mono">{{ (k.scopes || ['v1']).join(',') }}</span>
                <span :class="['badge', k.is_active ? 'badge-ok' : 'badge-warn']" style="margin-left: 6px;">
                  {{ k.is_active ? '启用' : '停用' }}
                </span>
              </td>
              <td class="mono">{{ k.request_count }}</td>
              <td class="mono muted">{{ k.last_used_at ? k.last_used_at.slice(0, 19).replace('T', ' ') : '-' }}</td>
              <td>
                <div class="row">
                  <button type="button" class="btn btn-sm" @click="toggleKey(k)">
                    {{ k.is_active ? '停用' : '启用' }}
                  </button>
                  <button type="button" class="btn btn-danger btn-sm" @click="deleteKey(k)">删除</button>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { apiFetch, setToken } from '../api'

const emit = defineEmits<{ (e: 'notify', msg: string, kind?: 'ok' | 'error'): void }>()

const adminUsername = ref('admin')
const sourcesCfg = ref<any>(null)
const runtimeCfg = ref<any>(null)
const apiKeys = ref<any[]>([])
const newKeyName = ref('')
const newlyCreatedKey = ref<{ name: string; key_value: string } | null>(null)
const testingSource = ref('')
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

const SOURCE_LABELS: Record<string, string> = {
  tmdb: 'TMDB API v3/v4（双核心权威源之一 · 必填）',
  douban: '豆瓣（双核心权威源之一 · 含评分星级占比）',
  bangumi: 'Bangumi 番组计划（仅动漫作品启用抓取与展示 · 中文集名/声优）',
  neodb: 'NeoDB (neodb.social · 跨站外部 ID 桥接源)',
}

async function loadSettings() {
  try {
    const [cfg, keys] = await Promise.all([
      apiFetch('/api/admin/settings'),
      apiFetch('/api/admin/api-keys'),
    ])
    adminUsername.value = cfg.admin_username || 'admin'
    const srcCfg = cfg.sources_config
    if (srcCfg?.sources) {
      for (const s of Object.values<any>(srcCfg.sources)) {
        if (!s || typeof s !== 'object') continue
        for (const k of ['api_key', 'access_token', 'cookie']) {
          if (s[`${k}_configured`]) {
            s[k] = ''
          }
        }
      }
    }
    sourcesCfg.value = srcCfg
    const rtCfg = cfg.runtime_config
    if (rtCfg?.mediaflow?.api_key_configured) {
      rtCfg.mediaflow.api_key = ''
    }
    if (rtCfg?.emby?.api_key_configured) {
      rtCfg.emby.api_key = ''
    }
    runtimeCfg.value = rtCfg
    if (!runtimeCfg.value.mediaflow) {
      runtimeCfg.value.mediaflow = {
        enabled: false,
        base_url: '',
        api_key: '',
        search_endpoint: '/api/open/v1/pt/search',
        site_policy: 'mp_default',
        timeout_seconds: 25,
      }
    }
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
    if (!runtimeCfg.value.scheduler) {
      runtimeCfg.value.scheduler = {
        enabled: true,
        auto_trending_enabled: false,
        airing_interval_hours: 6,
        recheck_interval_hours: 12,
        upcoming_interval_hours: 12,
        trending_interval_hours: 12,
        ended_refresh_days: 45,
        patrol_batch_limit: 50,
      }
    } else if (runtimeCfg.value.scheduler.patrol_batch_limit === undefined) {
      runtimeCfg.value.scheduler.patrol_batch_limit = 50
    }
    apiKeys.value = keys
  } catch (e: any) {
    emit('notify', e.message, 'error')
  }
}

async function saveSources() {
  saving.value = true
  try {
    await apiFetch('/api/admin/settings/sources', {
      method: 'PUT',
      body: JSON.stringify(sourcesCfg.value),
    })
    emit('notify', '四大数据源凭据、代理分流与限流配置已保存（留空密钥已自动保留原值）', 'ok')
    await loadSettings()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    saving.value = false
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
    await apiFetch('/api/admin/settings/runtime', {
      method: 'PUT',
      body: JSON.stringify({ [section]: runtimeCfg.value[section] }),
    })
    emit('notify', `${labels[section]}已独立保存（其余分区配置与既有密钥自动保留）`, 'ok')
    await loadSettings()
  } catch (e: any) {
    emit('notify', e.message, 'error')
  } finally {
    saving.value = false
  }
}

async function testSource(src: string) {
  testingSource.value = src
  try {
    await saveSources()
    const res = await apiFetch(`/api/admin/sources/${src}/test`, { method: 'POST' })
    if (res.ok) {
      emit('notify', `[${src}] 连通性测试通过（出口: ${res.proxy}）`, 'ok')
    } else {
      emit('notify', `[${src}] 连通失败（出口: ${res.proxy}）：${res.error}`, 'error')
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
    await loadSettings()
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
  await loadSettings()
}

async function deleteKey(k: any) {
  if (!confirm(`确定删除 API Key「${k.name}」？`)) return
  await apiFetch(`/api/admin/api-keys/${k.id}`, { method: 'DELETE' })
  await loadSettings()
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
      <button type="button" class="btn btn-primary" :disabled="saving" @click="saveSources">保存数据源配置</button>
    </div>

    <div class="card">
      <h3>全局默认网络代理</h3>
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

    <!-- 四大核心数据源配置 -->
    <div class="grid-2">
      <div v-for="src in ['tmdb', 'douban', 'bangumi', 'neodb']" :key="src" class="card">
        <template v-if="sourcesCfg.sources[src]">
          <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
            <strong>{{ SOURCE_LABELS[src] || src }}</strong>
            <div class="row">
              <label class="row muted" style="gap: 4px; cursor: pointer;">
                <input v-model="sourcesCfg.sources[src].enabled" type="checkbox" /> 启用
              </label>
              <button type="button" class="btn btn-sm" :disabled="testingSource === src" @click="testSource(src)">
                {{ testingSource === src ? '测试中...' : '测试连通性' }}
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
                <input v-model.number="sourcesCfg.sources[src].rate_per_sec" type="number" step="0.1" style="width: 90px;" />
                <input v-model.number="sourcesCfg.sources[src].jitter_max_sec" type="number" step="0.1" style="width: 90px;" />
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
            <label>PT 检索接口路径</label>
            <input v-model="runtimeCfg.mediaflow.search_endpoint" type="text" placeholder="/api/open/v1/pt/search" />
          </div>
        </div>
        <button type="button" class="btn btn-primary" :disabled="saving" @click="saveRuntimeSection('mediaflow')">保存 MediaFlow 配置</button>
      </div>
    </div>

    <!-- 独立的定时追更、自愈复核与巡检调度配置卡片（仅保存本分区，绝不影响 Emby / MediaFlow 配置） -->
    <div v-if="runtimeCfg.scheduler" class="card">
      <div class="row" style="justify-content: space-between; margin-bottom: 10px;">
        <div>
          <h3 style="margin: 0;">定时追更、自愈复核与后台巡检调度策略</h3>
          <span class="muted">
            默认保持保守稳妥配置（在播 6 小时、分歧复核 12 小时、每 5 分钟单轮最多派发 50 部），避免缩短周期放大豆瓣等上游风控压力。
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

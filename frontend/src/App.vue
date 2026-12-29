<script setup lang="ts">
import { onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import { AUTH_UNAUTHORIZED_EVENT, apiFetch, getToken, setToken } from './api'
import DashboardTab from './components/DashboardTab.vue'
import ImportDiscoveryTab from './components/ImportDiscoveryTab.vue'
import SettingsTab from './components/SettingsTab.vue'
import WorksTab from './components/WorksTab.vue'

const loggedIn = ref(false)
const appVersion = ref('1.2.16')
const docsEnabled = ref<boolean | null>(null)
const healthLoadFailed = ref(false)
const username = ref('admin')
const password = ref('')
const loginErr = ref('')
const activeTab = ref<'dashboard' | 'works' | 'imports' | 'settings'>('dashboard')
const importJobId = ref<number>()
const worksPreset = reactive<{ categoryGroup: string; subCategory: string; recheckFilter: string }>({
  categoryGroup: '',
  subCategory: '',
  recheckFilter: '',
})
const toast = ref<{ msg: string; kind: 'ok' | 'error' } | null>(null)
let toastTimer: number | undefined

function notify(msg: string, kind: 'ok' | 'error' = 'ok') {
  if (msg === 'UNAUTHORIZED') {
    loggedIn.value = false
    return
  }
  toast.value = { msg, kind }
  if (toastTimer) window.clearTimeout(toastTimer)
  toastTimer = window.setTimeout(() => {
    toast.value = null
  }, 4000)
}

function handleNavigate(
  tab: 'dashboard' | 'works' | 'imports' | 'settings',
  filter?: { categoryGroup?: string; subCategory?: string; recheckFilter?: string; jobId?: number }
) {
  importJobId.value = filter?.jobId
  if (tab === 'works') {
    worksPreset.categoryGroup = filter?.categoryGroup ?? ''
    worksPreset.subCategory = filter?.subCategory ?? ''
    worksPreset.recheckFilter = filter?.recheckFilter ?? ''
  }
  activeTab.value = tab
}

async function checkAuth() {
  if (!getToken()) {
    loggedIn.value = false
    return
  }
  try {
    const me = await apiFetch('/api/admin/auth/me')
    username.value = me.username
    loggedIn.value = true
  } catch {
    loggedIn.value = false
  }
}

async function handleLogin() {
  loginErr.value = ''
  try {
    const res = await apiFetch('/api/admin/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username: username.value, password: password.value }),
    })
    setToken(res.access_token)
    loggedIn.value = true
    password.value = ''
  } catch (e: any) {
    loginErr.value = e.message || '登录失败'
  }
}

function logout() {
  setToken('')
  loggedIn.value = false
}

async function loadAppVersion() {
  healthLoadFailed.value = false
  try {
    const resp = await fetch('/health')
    if (resp.ok) {
      const h = await resp.json()
      if (h?.version) {
        appVersion.value = String(h.version).replace(/^v/i, '')
      }
      if (typeof h?.docs_enabled === 'boolean') {
        docsEnabled.value = h.docs_enabled
      }
    } else {
      healthLoadFailed.value = true
    }
  } catch {
    healthLoadFailed.value = true
  }
}

function handleUnauthorizedEvent() {
  loggedIn.value = false
}

onMounted(() => {
  if (typeof window !== 'undefined') {
    window.addEventListener(AUTH_UNAUTHORIZED_EVENT, handleUnauthorizedEvent)
  }
  void loadAppVersion()
  void checkAuth()
})

onBeforeUnmount(() => {
  if (typeof window !== 'undefined') {
    window.removeEventListener(AUTH_UNAUTHORIZED_EVENT, handleUnauthorizedEvent)
  }
})
</script>

<template>
  <div v-if="toast" :class="['toast', toast.kind]">{{ toast.msg }}</div>

  <div v-if="!loggedIn" class="login-page">
    <form class="login-card" @submit.prevent="handleLogin">
      <div class="login-brand-row">
        <div class="login-brand-head">
          <img class="login-brand-logo" src="/favicon.svg" alt="" width="30" height="30" decoding="async" aria-hidden="true" />
          <h1 style="margin: 0; font-size: 20px;">MediaDB 媒体资料平台</h1>
        </div>
        <span class="badge badge-info mono">v{{ appVersion }}</span>
      </div>
      <p class="muted" style="margin: 0 0 20px;">电影 · 电视剧 · 动漫剧 全自动权威数据中台</p>

      <div class="field" style="margin-bottom: 12px;">
        <label for="login-username">管理员账号</label>
        <input
          id="login-username"
          v-model="username"
          name="username"
          type="text"
          required
          autocomplete="username"
          spellcheck="false"
        />
      </div>
      <div class="field" style="margin-bottom: 16px;">
        <label for="login-password">登录密码</label>
        <input
          id="login-password"
          v-model="password"
          name="password"
          type="password"
          required
          autocomplete="current-password"
          placeholder="请输入管理员密码（初始默认：mediadb-admin）"
        />
      </div>
      <div v-if="loginErr" role="alert" style="color: var(--danger); font-size: 13px; margin-bottom: 12px;">{{ loginErr }}</div>
      <button type="submit" class="btn btn-primary" style="width: 100%; padding: 9px;">登录管理后台</button>
      <div class="muted" style="margin-top: 14px; text-align: center;">
        默认账号 <code class="mono">admin</code> · 可在「系统与数据源设置」中修改密码
      </div>
    </form>
  </div>

  <div v-else class="layout">
    <aside class="sidebar">
      <div class="brand">
        <div class="brand-title-row">
          <img class="brand-logo" src="/favicon.svg" alt="" width="26" height="26" decoding="async" aria-hidden="true" />
          <h1>MediaDB</h1>
          <span class="brand-version mono">v{{ appVersion }}</span>
        </div>
        <small>全自动影视权威资料中台</small>
      </div>

      <button type="button" :class="['nav-btn', { active: activeTab === 'dashboard' }]" @click="activeTab = 'dashboard'">
        <span>平台运行总览</span>
      </button>
      <button type="button" :class="['nav-btn', { active: activeTab === 'works' }]" @click="handleNavigate('works')">
        <span>影视资料库</span>
      </button>
      <button type="button" :class="['nav-btn', { active: activeTab === 'imports' }]" @click="handleNavigate('imports')">
        <span>批量导入与同步</span>
      </button>
      <button type="button" :class="['nav-btn', { active: activeTab === 'settings' }]" @click="activeTab = 'settings'">
        <span>系统与数据源设置</span>
      </button>

      <div class="sidebar-footer">
        <div class="muted" style="color: #94a3b8; padding: 0 8px;">已登录：{{ username }}</div>
        <button type="button" class="nav-btn" @click="logout">退出登录</button>
      </div>
    </aside>

    <main class="main">
      <DashboardTab
        v-if="activeTab === 'dashboard'"
        :docs-enabled="docsEnabled"
        :health-load-failed="healthLoadFailed"
        @notify="notify"
        @navigate="handleNavigate"
        @retry-health="loadAppVersion"
      />
      <WorksTab
        v-else-if="activeTab === 'works'"
        :preset-category="worksPreset.categoryGroup"
        :preset-sub-category="worksPreset.subCategory"
        :preset-recheck-filter="worksPreset.recheckFilter"
        @notify="notify"
      />
      <ImportDiscoveryTab
        v-else-if="activeTab === 'imports'"
        :preset-job-id="importJobId"
        @notify="notify"
      />
      <SettingsTab
        v-else-if="activeTab === 'settings'"
        @notify="notify"
      />
    </main>
  </div>
</template>

const TOKEN_KEY = 'mediadb_admin_jwt'
export const AUTH_UNAUTHORIZED_EVENT = 'mediadb:unauthorized'

export type ApiFetchOptions = RequestInit & {
  priority?: 'high' | 'low' | 'auto'
}

function notifyUnauthorized(path: string): void {
  if (typeof window === 'undefined' || path === '/api/admin/auth/login') return
  window.dispatchEvent(new CustomEvent(AUTH_UNAUTHORIZED_EVENT, { detail: { path } }))
}

export const CATEGORY_CONFIG: Record<string, { label: string; subs: string[] }> = {
  movie: {
    label: '电影',
    subs: ['华语', '欧美', '韩国', '日本', '其他'],
  },
  tv: {
    label: '电视剧',
    subs: ['国产剧', '欧美剧', '日剧', '韩剧', '综艺', '纪录片', '短剧', '其他'],
  },
  anime: {
    label: '动漫剧',
    subs: ['日本番剧', '国产动画', '欧美动画', '其他'],
  },
}

export function getToken(): string {
  return localStorage.getItem(TOKEN_KEY) || ''
}

export function setToken(token: string): void {
  if (token) localStorage.setItem(TOKEN_KEY, token)
  else localStorage.removeItem(TOKEN_KEY)
}

export async function apiFetch<T = any>(path: string, options: ApiFetchOptions = {}): Promise<T> {
  const headers = new Headers(options.headers || {})
  const token = getToken()
  if (token && !headers.has('Authorization')) {
    headers.set('Authorization', `Bearer ${token}`)
  }
  if (options.body && !(options.body instanceof FormData) && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json')
  }

  const resp = await fetch(path, { ...options, headers } as RequestInit)
  if (resp.status === 401) {
    setToken('')
    notifyUnauthorized(path)
    throw new Error('UNAUTHORIZED')
  }
  const text = await resp.text()
  let data: any = {}
  try {
    data = text ? JSON.parse(text) : {}
  } catch {
    data = { raw: text }
  }
  if (!resp.ok) {
    throw new Error(data.detail || data.error || `请求失败 (HTTP ${resp.status})`)
  }
  return data as T
}

export async function apiDownloadFile(path: string, fallbackFilename: string): Promise<void> {
  const headers = new Headers()
  const token = getToken()
  if (token) {
    headers.set('Authorization', `Bearer ${token}`)
  }
  const resp = await fetch(path, { headers })
  if (resp.status === 401) {
    setToken('')
    notifyUnauthorized(path)
    throw new Error('UNAUTHORIZED')
  }
  if (!resp.ok) {
    throw new Error(`下载失败 (HTTP ${resp.status})`)
  }
  const blob = await resp.blob()
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = fallbackFilename
  document.body.appendChild(a)
  a.click()
  a.remove()
  URL.revokeObjectURL(url)
}

const CST_FORMATTER = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
})

export function formatDateTimeCST(raw?: string | null): string {
  if (!raw) return ''
  const s = String(raw).trim()
  if (!s) return ''
  // 后端无偏移的 ISO 字符串统一按 UTC 解析后转换为东八区时间
  const hasTz = /[zZ]|[+-]\d{2}:?\d{2}$/.test(s)
  const dt = new Date(hasTz ? s : `${s}Z`)
  if (Number.isNaN(dt.getTime())) {
    return s.slice(0, 19).replace('T', ' ')
  }
  return CST_FORMATTER.format(dt).replace(/\//g, '-')
}

const html = document.documentElement
const THEME_STORAGE_KEY = 'genshin-text-search-theme'

export function getTheme() {
    return html.getAttribute('data-theme') || 'light'
}

export function setTheme(theme) {
    html.setAttribute('data-theme', theme)
    html.classList.toggle('dark', theme === 'dark')
    try {
        localStorage.setItem(THEME_STORAGE_KEY, theme)
    } catch (_) { /* ignore */ }
}

export function toggleTheme() {
    const current = getTheme()
    const next = current === 'light' ? 'dark' : 'light'
    setTheme(next)
    return next
}

export function initTheme() {
    let saved = null
    try {
        saved = localStorage.getItem(THEME_STORAGE_KEY)
    } catch (_) { /* ignore */ }
    if (saved === 'dark' || saved === 'light') {
        setTheme(saved)
    } else if (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches) {
        setTheme('dark')
    } else {
        setTheme('light')
    }
}

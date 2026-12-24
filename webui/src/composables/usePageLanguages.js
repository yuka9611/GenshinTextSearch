import { computed, ref } from 'vue'
import global from '@/global/global'

const STORAGE_KEY = 'gts.pageLanguages'

const readStored = () => {
  try {
    const stored = JSON.parse(localStorage.getItem(STORAGE_KEY))
    return stored && typeof stored === 'object' ? stored : {}
  } catch {
    return {}
  }
}

const writeStored = (pageKey, languages) => {
  const stored = readStored()
  if (languages) stored[pageKey] = languages
  else delete stored[pageKey]
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(stored))
  } catch {
    // 无法保存时，本次选择仍然有效
  }
}

const normalize = (languages) => {
  if (!Array.isArray(languages)) return null
  const codes = [...new Set(languages.map(Number).filter((code) => Number.isInteger(code) && code > 0))]
  return codes.length > 0 ? codes : null
}

/**
 * 每个页面各自的显示语言，记在本机浏览器里。
 * 没选过或清空后，使用设置里的默认语言。
 * refresh 只在需要重新取译文时调用；减少语言时直接隐藏即可。
 */
const usePageLanguages = (pageKey, refresh) => {
  const chosenLanguages = ref(normalize(readStored()[pageKey]))
  const defaultLanguages = computed(() => normalize(global.config.resultLanguages) || [])
  const pageLanguages = computed(() => chosenLanguages.value || defaultLanguages.value)

  const setPageLanguages = (languages) => {
    const previous = pageLanguages.value
    chosenLanguages.value = normalize(languages)
    writeStored(pageKey, chosenLanguages.value)
    const onlyRemoved = chosenLanguages.value?.every((code) => previous.includes(code))
    if (!onlyRemoved) refresh()
  }

  // 搜索语言即使不显示也要取回，页面内筛选会用到它
  const requestLanguages = (searchLang) => {
    if (!chosenLanguages.value) return undefined
    return normalize([...chosenLanguages.value, searchLang])
  }

  return { chosenLanguages, pageLanguages, setPageLanguages, requestLanguages }
}

export default usePageLanguages

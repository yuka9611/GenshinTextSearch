<template>
  <div class="searchBlock">
    <div class="searchBar">
      <div class="searchMainRow">
        <el-input
          v-model="localKeyword"
          :style="inputStyle"
          :placeholder="inputPlaceholder"
          class="input-with-select"
          @keydown.enter="onSearchEnter($event, onSearch)"
          clearable
        >
          <template #prepend>
            <el-select v-model="localSelectedLanguage" :placeholder="languagePlaceholder" class="languageSelector">
              <el-option v-for="(v, k) in supportedLanguages" :label="v" :value="k" :key="k" />
            </el-select>
          </template>
        </el-input>
        <button type="button" class="searchBtn" aria-label="搜索" @click="onSearch">
          <i class="fi fi-rr-search" aria-hidden="true"></i>
          <span>搜索</span>
        </button>
      </div>
    </div>
    <div v-if="historyList.length > 0" class="searchHistory">
      <span class="historyLabel">最近</span>
      <button
        v-for="(item, index) in historyList"
        :key="index"
        type="button"
        class="historyTag"
        @click="onHistoryClick(item)"
      >{{ item }}</button>
    </div>
  </div>
</template>

<script setup>
import { onSearchEnter } from '@/utils/searchEnter'
import { ref, watch, onMounted, computed } from 'vue'

const HISTORY_KEY = 'genshin-search-history'
const MAX_HISTORY = 10

const props = defineProps({
  keyword: {
    type: [String, Number],
    default: ''
  },
  selectedLanguage: {
    type: [String, Number],
    default: ''
  },
  supportedLanguages: {
    type: Object,
    default: () => {}
  },
  summary: {
    type: String,
    default: ''
  },
  inputPlaceholder: {
    type: String,
    default: '输入关键词'
  },
  inputWidth: {
    type: String,
    default: ''
  },
  languagePlaceholder: {
    type: String,
    default: '选择语言'
  },
  historyKey: {
    type: String,
    default: ''
  }
})

const resolvedHistoryKey = computed(() => {
  return props.historyKey ? `${HISTORY_KEY}-${props.historyKey}` : HISTORY_KEY
})

const inputStyle = computed(() => {
  return props.inputWidth ? { maxWidth: props.inputWidth } : undefined
})

const emit = defineEmits(['update:keyword', 'update:selectedLanguage', 'search'])

const localKeyword = ref(props.keyword)
const localSelectedLanguage = ref(props.selectedLanguage)
const historyList = ref([])

const loadHistory = () => {
  try {
    const raw = localStorage.getItem(resolvedHistoryKey.value)
    historyList.value = raw ? JSON.parse(raw) : []
  } catch {
    historyList.value = []
  }
}

const saveToHistory = (term) => {
  const trimmed = String(term || '').trim()
  if (!trimmed) return
  const list = historyList.value.filter(item => item !== trimmed)
  list.unshift(trimmed)
  if (list.length > MAX_HISTORY) list.length = MAX_HISTORY
  historyList.value = list
  try {
    localStorage.setItem(resolvedHistoryKey.value, JSON.stringify(list))
  } catch { /* quota exceeded — ignore */ }
}

const onHistoryClick = (term) => {
  localKeyword.value = term
  emit('update:keyword', term)
  emit('search')
}

onMounted(loadHistory)

watch(localKeyword, (newValue) => {
  emit('update:keyword', newValue)
})

watch(() => props.keyword, (newValue) => {
  localKeyword.value = newValue
})

watch(localSelectedLanguage, (newValue) => {
  emit('update:selectedLanguage', newValue)
})

watch(() => props.selectedLanguage, (newValue) => {
  localSelectedLanguage.value = newValue
})

const onSearch = () => {
  saveToHistory(localKeyword.value)
  emit('search')
}
</script>

<style scoped>
.searchBlock {
  --search-control-height: 46px;
  margin-bottom: 10px;
}

.searchMainRow {
  display: flex;
  min-width: 0;
  height: var(--search-control-height);
  border: 1.5px solid var(--ink-3);
  border-radius: 8px;
  background: var(--surface);
  overflow: hidden;
  transition: border-color 0.15s ease, box-shadow 0.15s ease;
}

.searchMainRow:focus-within {
  border-color: var(--accent);
  box-shadow: var(--focus-ring);
}

.searchMainRow :deep(.el-input) {
  flex: 1 1 0;
  min-width: 0;
  height: 100%;
}

.searchMainRow :deep(.el-input-group__prepend) {
  padding: 0;
  background: transparent;
  box-shadow: 1px 0 0 0 var(--line);
}

.searchMainRow :deep(.el-input-group__prepend .el-select) {
  margin: 0;
}

.searchMainRow :deep(.el-input__wrapper),
.searchMainRow :deep(.el-select__wrapper) {
  height: 100%;
  min-height: 0;
  padding: 0 14px;
  background: transparent;
  box-shadow: none !important;
}

.searchMainRow > :deep(.el-input > .el-input__wrapper .el-input__inner) {
  color: var(--ink);
  font-size: 1.0625rem;
}

.languageSelector {
  width: 128px;
  height: 100%;
}

.searchBtn {
  flex: 0 0 auto;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 8px;
  min-width: 104px;
  padding: 0 20px;
  background: var(--accent);
  color: var(--accent-ink);
  font-size: 0.9375rem;
  font-weight: 600;
  white-space: nowrap;
  transition: background-color 0.15s ease;
}

.searchBtn:hover {
  background: var(--accent-strong);
}

.searchBtn:focus-visible {
  outline-color: var(--accent-ink);
  outline-offset: -5px;
}

.searchBtn .fi {
  display: inline-flex;
  font-size: 15px;
  line-height: 1;
}

.searchHistory {
  display: flex;
  align-items: center;
  gap: 2px 14px;
  margin-top: 6px;
  overflow: hidden;
  font-size: 0.8125rem;
}

.historyLabel {
  flex: 0 0 auto;
  color: var(--ink-3);
}

.historyTag {
  flex: 0 0 auto;
  max-width: 16em;
  padding: 2px 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  color: var(--ink-2);
}

.historyTag:hover {
  color: var(--accent);
  text-decoration: underline;
  text-underline-offset: 3px;
}

@media (max-width: 680px) {
  .searchBlock {
    --search-control-height: 44px;
    margin-bottom: 6px;
  }

  .languageSelector {
    width: 104px;
  }

  .searchMainRow :deep(.el-input__wrapper),
  .searchMainRow :deep(.el-select__wrapper) {
    padding: 0 10px;
  }

  .searchBtn {
    min-width: 48px;
    padding: 0;
  }

  .searchBtn span {
    display: none;
  }

  /* 与筛选栏一致，窄屏排成一行横向滑动 */
  .searchHistory {
    gap: 0 4px;
    margin: 2px calc(-1 * var(--content-gutter)) 0;
    padding: 0 var(--content-gutter);
    overflow-x: auto;
    overscroll-behavior-x: contain;
    scrollbar-width: none;
  }

  .searchHistory::-webkit-scrollbar {
    display: none;
  }

  .historyTag {
    min-height: 36px;
    padding: 0 8px;
  }
}
</style>

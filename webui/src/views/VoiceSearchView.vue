<script setup>
import { onSearchEnter } from '@/utils/searchEnter'
import { ref, computed, reactive, watch } from 'vue'
import { Close } from '@element-plus/icons-vue'
import global from '@/global/global'
import api from '@/api/keywordQuery'
import SearchBar from '@/components/SearchBar.vue'
import TranslateDisplay from '@/components/ResultEntry.vue'
import AudioPlayer from '@liripeng/vue-audio-player'
import * as converter from '@/assets/wem2wav'
import { ElMessage } from 'element-plus'
import useAvatarScopedSearch from '@/composables/useAvatarScopedSearch'
import useLanguage from '@/composables/useLanguage'
import useVersion from '@/composables/useVersion'
import useSearchCommon from '@/composables/useSearchCommon'
import ActiveFilterTags from '@/components/ActiveFilterTags.vue'
import EntryHistoryControls from '@/components/EntryHistoryControls.vue'
import formatText from '@/utils/formatText'
import useDisplayPreferenceRefresh from '@/composables/useDisplayPreferenceRefresh'
import usePageLanguages from '@/composables/usePageLanguages'
import PageLanguageSelect from '@/components/PageLanguageSelect.vue'
import useSearchHistoryReplay from '@/composables/useSearchHistoryReplay'
import { filterSearchEntries } from '@/utils/searchTerms'

const uiText = {
  pageTitle: '角色语音搜索',
  helpText: '按角色名查看全部语音，或按标题、内容和版本跨角色查找。',
  avatarPlaceholder: '输入角色名',
  titlePlaceholder: '语音标题或内容',
  searchLanguage: '搜索语言',
  createdVersion: '创建版本',
  updatedVersion: '更新版本',
  emptyInput: '请输入角色名、标题或版本',
  avatarSummary: '搜索耗时: {time}ms，找到 {count} 个角色',
  avatarSearchFailed: '角色搜索失败，请检查控制台日志',
  globalMatchedAvatar: '全部匹配角色（按当前条件）',
  globalAvatar: '全部角色（按当前条件）',
  fallbackAvatarName: '角色',
  filteredAvatarSummary: '搜索耗时: {time}ms，筛出 {avatarCount} 个角色',
  voiceSummary: '搜索耗时: {time}ms，找到 {voiceCount} 条语音',
  voiceSearchFailed: '语音搜索失败，请检查控制台日志',
  filteredByAvatar: '已按角色过滤，当前 {voiceCount} 条语音',
  loadVoiceFailed: '加载角色语音失败，请检查控制台日志',
  uncategorized: '未分类',
  avatarResults: '角色结果',
  noAvatarResults: '没有找到角色',
  avatarId: '角色 ID',
  viewVoices: '查看语音',
  voiceResults: '语音结果',
  category: '分类',
  all: '全部',
  voiceLanguage: '语音语言',
  playCurrent: '播放当前结果',
  clearPlaylist: '清空播放列表',
  noVoiceResults: '没有语音结果',
  loadingVoices: '加载语音中',
  audioUnavailable: '当前语言暂无语音',
  audioMissing: '未找到语音文件',
  noPlayableAudio: '所选语言没有可播放的语音',
}

const {
  selectedInputLanguage,
  supportedInputLanguage,
  loadLanguages
} = useLanguage()

const {
  createdVersionOptions,
  updatedVersionOptions,
  loadVersionOptions
} = useVersion()

const {
  keyword,
  searchSummary,
  createdVersionFilter,
  updatedVersionFilter,
  normalizeVersion,
  getNormalizedEntryVersion,
  isSameCreatedUpdatedVersion,
  setupVersionWatchers
} = useSearchCommon()

const voiceSummary = ref('')
const entryStatusFilter = ref('current')
const removedVersionFilter = ref('')
const loadingVoices = ref(false)
const {
  avatarResults,
  scopedEntries: voiceEntries,
  useGlobalEntries: useGlobalVoiceEntries,
  selectedAvatar,
  resetScopedState,
  setAvatarMatches,
  beginGlobalResults,
  showGlobalEntries,
  filterEntriesByMatchedAvatarIds,
  selectAvatarFromGlobalEntries,
  setAvatarEntries,
} = useAvatarScopedSearch({
  fallbackAvatarName: uiText.fallbackAvatarName,
  matchedAvatarLabel: uiText.globalMatchedAvatar,
  globalAvatarLabel: uiText.globalAvatar,
})

const categoryFilter = ref('all')
const textFilter = ref('')
const globalSearchKeyword = ref('')
const selectedVoiceLanguage = ref('')

const showPlayer = ref(false)
const firstShowPlayer = ref(true)
const audio = ref([])
const voicePlayer = ref()

const playlistLoading = reactive({
  show: false,
  total: 0,
  current: 0,
  percentage: 0
})

const searchReady = (async () => {
  await loadLanguages()
  await loadVersionOptions()
})()

const availableVoiceLanguages = computed(() => global.voiceLanguages || {})

const deriveCategory = (title) => {
  const raw = (title || '').trim()
  if (!raw) return uiText.uncategorized
  const separators = ['·', '•', ':', '-', ' ']
  for (const sep of separators) {
    if (raw.includes(sep)) {
      const head = raw.split(sep)[0].trim()
      return head || raw
    }
  }
  return raw
}

const categories = computed(() => {
  const set = new Set()
  for (const entry of voiceEntries.value) {
    set.add(deriveCategory(entry.voiceTitle || ''))
  }
  return ['all', ...Array.from(set)]
})

const filteredVoices = computed(() => {
  const category = categoryFilter.value
  const createdVersion = normalizeVersion(createdVersionFilter.value)
  const updatedVersion = normalizeVersion(updatedVersionFilter.value)

  const candidates = voiceEntries.value.filter((entry) => {
    if (category !== 'all') {
      const entryCategory = deriveCategory(entry.voiceTitle || '')
      if (entryCategory !== category) return false
    }

    if (createdVersion) {
      const source = getNormalizedEntryVersion(entry, 'created')
      if (!source.includes(createdVersion)) return false
    }

    if (updatedVersion) {
      const source = getNormalizedEntryVersion(entry, 'updated')
      if (!source.includes(updatedVersion)) return false
      if (isSameCreatedUpdatedVersion(entry)) return false
    }

    return true
  })
  if (useGlobalVoiceEntries.value && textFilter.value.trim() === globalSearchKeyword.value) {
    return candidates
  }
  return filterSearchEntries(candidates, textFilter.value, (entry) => [
    entry.voiceTitle,
    ...Object.values(entry.translates || {}),
  ])
})

const isVoiceAvailableForEntry = (entry, langCode) => {
  const availableLangs = entry?.availableVoiceLangs || []
  return entry?.voicePaths?.length > 0 && availableLangs.includes(Number(langCode))
}

const voiceLanguageOptions = computed(() => {
  const activeLangs = new Set()
  for (const entry of filteredVoices.value) {
    for (const langCode of entry.availableVoiceLangs || []) {
      const key = String(langCode)
      if (availableVoiceLanguages.value[key]) {
        activeLangs.add(key)
      }
    }
  }

  return Array.from(activeLangs).map((key) => ({
    id: key,
    name: availableVoiceLanguages.value[key]
  }))
})

const playableFilteredVoices = computed(() => {
  return filteredVoices.value.filter((entry) => isVoiceAvailableForEntry(entry, selectedVoiceLanguage.value))
})

watch(voiceLanguageOptions, (options) => {
  const firstOption = options[0]?.id || ''
  const currentOptionStillValid = options.some((option) => option.id === selectedVoiceLanguage.value)
  if (!currentOptionStillValid) {
    selectedVoiceLanguage.value = firstOption
  }
}, { immediate: true })

const highlightKeyword = computed(() => textFilter.value.trim())
const voiceResultContext = computed(() => selectedAvatar.value?.name || uiText.voiceResults)
const voiceEmptyDescription = computed(() => voiceSummary.value || uiText.noVoiceResults)

const resetVoiceState = () => {
  voiceSummary.value = ''
  resetScopedState()
}

const onSearchClicked = async () => {
  if (restoringHistory.value) return
  const avatarKeyword = keyword.value.trim()
  const titleKeyword = textFilter.value.trim()
  const createdKeyword = createdVersionFilter.value.trim()
  const updatedKeyword = updatedVersionFilter.value.trim()
  const hasGlobalFilter = titleKeyword || createdKeyword || updatedKeyword
    || entryStatusFilter.value !== 'current'
    || removedVersionFilter.value

  if (!avatarKeyword && !hasGlobalFilter) {
    searchSummary.value = uiText.emptyInput
    avatarResults.value = []
    resetVoiceState()
    return
  }

  let matchedAvatarIds = null
  if (avatarKeyword) {
    try {
      const response = await api.searchAvatar(keyword.value, selectedInputLanguage.value)
      const ans = response.json
      const contents = ans.contents || {}
      matchedAvatarIds = setAvatarMatches(contents.avatars || [])
      searchSummary.value = formatText(uiText.avatarSummary, {
        time: ans.time.toFixed(2),
        count: avatarResults.value.length,
      })
      resetVoiceState()
    } catch (error) {
      console.error('search avatar failed:', error)
      searchSummary.value = uiText.avatarSearchFailed
      avatarResults.value = []
      resetVoiceState()
      return
    }

    if (!hasGlobalFilter) {
      return
    }
  }

  loadingVoices.value = true
  categoryFilter.value = 'all'
  if (!avatarKeyword) {
    avatarResults.value = []
  }
  beginGlobalResults(Boolean(avatarKeyword))

  try {
    const response = await api.searchAvatarVoices(
      titleKeyword,
      createdVersionFilter.value,
      updatedVersionFilter.value,
      selectedInputLanguage.value,
      matchedAvatarIds === null ? undefined : [...matchedAvatarIds],
      entryStatusFilter.value,
      removedVersionFilter.value,
      avatarKeyword,
      requestLanguages(selectedInputLanguage.value),
    )
    const ans = response.json
    const contents = ans.contents || {}
    const scopedVoices = filterEntriesByMatchedAvatarIds(contents.voices || [], matchedAvatarIds)
    globalSearchKeyword.value = titleKeyword
    showGlobalEntries(scopedVoices)

    searchSummary.value = formatText(uiText.filteredAvatarSummary, {
      time: ans.time.toFixed(2),
      avatarCount: avatarResults.value.length,
    })
    voiceSummary.value = ''
  } catch (error) {
    console.error('search voices failed:', error)
    searchSummary.value = uiText.voiceSearchFailed
    resetVoiceState()
  } finally {
    loadingVoices.value = false
  }
}

const onAvatarClicked = async (avatar) => {
  voiceSummary.value = ''
  categoryFilter.value = 'all'

  if (useGlobalVoiceEntries.value) {
    selectAvatarFromGlobalEntries(avatar)
    voiceSummary.value = ''
    return
  }

  voiceEntries.value = []
  loadingVoices.value = true

  try {
    const response = await api.getAvatarVoices(
      Number(avatar.avatarId),
      selectedInputLanguage.value,
      entryStatusFilter.value,
      removedVersionFilter.value,
      createdVersionFilter.value,
      updatedVersionFilter.value,
      requestLanguages(selectedInputLanguage.value),
    )
    const ans = response.json
    const contents = ans.contents || {}
    setAvatarEntries(avatar, contents.voices || [])
    voiceSummary.value = ''
  } catch (error) {
    console.error('load avatar voices failed:', error)
    voiceSummary.value = uiText.loadVoiceFailed
    voiceEntries.value = []
  } finally {
    loadingVoices.value = false
  }
}

const refreshVoiceResults = async () => {
  const avatar = selectedAvatar.value
  if (avatar && !useGlobalVoiceEntries.value) {
    await onAvatarClicked(avatar)
    return
  }
  await onSearchClicked()
}

const { chosenLanguages, pageLanguages, setPageLanguages, requestLanguages } = usePageLanguages(
  'voice',
  async () => {
    if (voiceEntries.value.length === 0) return
    const avatar = selectedAvatar.value
    await refreshVoiceResults()
    // 重新取全局结果后，保留正在看的角色
    if (useGlobalVoiceEntries.value && avatar?.avatarId) selectAvatarFromGlobalEntries(avatar)
  },
)

useDisplayPreferenceRefresh(
  refreshVoiceResults,
  () => Boolean(
    selectedAvatar.value ||
    keyword.value.trim() ||
    textFilter.value.trim() ||
    createdVersionFilter.value.trim() ||
    updatedVersionFilter.value.trim()
  ),
)

const onVoicePlay = (voiceUrl) => {
  if (!voiceUrl) return
  if (firstShowPlayer.value) {
    showPlayer.value = true
    firstShowPlayer.value = false
  }
  if (audio.value.length > 0 && voiceUrl === audio.value[0]) {
    if (voicePlayer.value.isPlaying) {
      voicePlayer.value.pause()
    } else {
      voicePlayer.value.play()
    }
    return
  }
  audio.value = [voiceUrl]
  voicePlayer.value.currentPlayIndex = 0
  setTimeout(() => {
    voicePlayer.value.play()
  }, 100)
}

const getAudioUrlForEntry = async (entry) => {
  const voicePath = entry.voicePaths?.[0]
  const langCode = selectedVoiceLanguage.value
  if (!voicePath || !langCode || !isVoiceAvailableForEntry(entry, langCode)) return null
  try {
    const buffer = await api.getVoiceOver(voicePath, langCode)
    if (!buffer) return null
    return await converter.convertBufferedArray(buffer)
  } catch (error) {
    console.error(error)
    return null
  }
}

const loadPlaylist = async () => {
  const items = playableFilteredVoices.value
  if (items.length === 0) {
    ElMessage.warning(uiText.noPlayableAudio)
    return
  }
  playlistLoading.total = items.length
  playlistLoading.current = 0
  playlistLoading.percentage = 0
  playlistLoading.show = true

  const urls = []
  for (const entry of items) {
    const url = await getAudioUrlForEntry(entry)
    if (url) {
      urls.push(url)
    }
    playlistLoading.current += 1
    playlistLoading.percentage = playlistLoading.total
      ? Math.round((100 * playlistLoading.current) / playlistLoading.total)
      : 0
  }

  playlistLoading.show = false
  if (urls.length === 0) {
    ElMessage.warning(uiText.noPlayableAudio)
    return
  }

  if (firstShowPlayer.value) {
    showPlayer.value = true
    firstShowPlayer.value = false
  }
  audio.value = urls
  voicePlayer.value.currentPlayIndex = 0
  setTimeout(() => {
    voicePlayer.value.play()
  }, 100)
}

const clearPlaylist = () => {
  audio.value = []
}

const onHidePlayerButtonClicked = () => {
  showPlayer.value = false
}

const onShowPlayerButtonClicked = () => {
  showPlayer.value = true
}

setupVersionWatchers(onSearchClicked)

const activeFilters = computed(() => {
  const filters = []
  if (textFilter.value?.trim()) {
    filters.push({ key: 'text', label: `语音标题: ${textFilter.value.trim()}` })
  }
  if (createdVersionFilter.value) {
    filters.push({ key: 'createdVersion', label: `创建版本: ${createdVersionFilter.value}` })
  }
  if (updatedVersionFilter.value) {
    filters.push({ key: 'updatedVersion', label: `更新版本: ${updatedVersionFilter.value}` })
  }
  if (entryStatusFilter.value !== 'current') {
    filters.push({ key: 'entryStatus', label: entryStatusFilter.value === 'removed' ? '仅已移除' : '全部条目' })
  }
  if (removedVersionFilter.value) {
    filters.push({ key: 'removedVersion', label: `移除版本: ${removedVersionFilter.value}` })
  }
  return filters
})

const clearFilter = (key) => {
  const map = {
    text: () => { textFilter.value = '' },
    createdVersion: () => { createdVersionFilter.value = '' },
    updatedVersion: () => { updatedVersionFilter.value = '' },
    entryStatus: () => {
      entryStatusFilter.value = 'current'
      removedVersionFilter.value = ''
    },
    removedVersion: () => { removedVersionFilter.value = '' },
  }
  map[key]?.()
  onSearchClicked()
}

const clearAllFilters = () => {
  textFilter.value = ''
  createdVersionFilter.value = ''
  updatedVersionFilter.value = ''
  entryStatusFilter.value = 'current'
  removedVersionFilter.value = ''
  onSearchClicked()
}

const { restoringHistory } = useSearchHistoryReplay({
  searchType: 'voice',
  ready: () => searchReady,
  restore: (replay) => {
    const { filters } = replay
    if (replay.language !== null) selectedInputLanguage.value = replay.language
    keyword.value = filters.avatarKeyword || ''
    textFilter.value = replay.keyword
    categoryFilter.value = 'all'
    createdVersionFilter.value = filters.createdVersion || ''
    updatedVersionFilter.value = filters.updatedVersion || ''
    entryStatusFilter.value = filters.entryStatus || 'current'
    removedVersionFilter.value = filters.removedVersion || ''
  },
  search: onSearchClicked,
})

</script>

<template>
  <div class="viewWrapper">
    <header class="viewHead">
      <div>
        <h1 class="pageTitle">{{ uiText.pageTitle }}</h1>
        <p class="helpText">{{ uiText.helpText }}</p>
      </div>
      <PageLanguageSelect :languages="pageLanguages" @change="setPageLanguages" />
    </header>

    <div class="stickySearchSection">
      <SearchBar
        v-model:keyword="keyword"
        v-model:selectedLanguage="selectedInputLanguage"
        :supportedLanguages="supportedInputLanguage"
        :inputPlaceholder="uiText.avatarPlaceholder"
        :languagePlaceholder="uiText.searchLanguage"
        historyKey="voice"
        @search="onSearchClicked"
      />

      <div class="filterBar">
        <div class="filterItem">
          <span class="filterLabel">标题或内容</span>
          <el-input v-model="textFilter" placeholder="不限" clearable @keydown.enter="onSearchEnter($event, onSearchClicked)" />
        </div>
        <div class="filterItem">
          <span class="filterLabel">{{ uiText.createdVersion }}</span>
          <el-select v-model="createdVersionFilter" placeholder="不限" clearable filterable>
            <el-option v-for="version in createdVersionOptions" :key="`created-${version}`" :label="version" :value="version" />
          </el-select>
        </div>
        <div class="filterItem">
          <span class="filterLabel">{{ uiText.updatedVersion }}</span>
          <el-select v-model="updatedVersionFilter" placeholder="不限" clearable filterable>
            <el-option v-for="version in updatedVersionOptions" :key="`updated-${version}`" :label="version" :value="version" />
          </el-select>
        </div>
        <EntryHistoryControls
          v-model="entryStatusFilter"
          v-model:removedVersion="removedVersionFilter"
          @change="onSearchClicked"
        />
      </div>

      <ActiveFilterTags
        :filters="activeFilters"
        @clear-filter="clearFilter"
        @clear-all="clearAllFilters"
      />
    </div>

    <div v-if="keyword.trim() || textFilter.trim() || createdVersionFilter.trim() || updatedVersionFilter.trim()" class="resultSection resultsSection">
      <div v-if="avatarResults.length > 0" class="resultSummary">
        <span class="resultCount">匹配到 <strong>{{ avatarResults.length }}</strong> 个角色</span>
      </div>
      <el-empty v-if="avatarResults.length === 0" :description="uiText.noAvatarResults" />
      <div v-else class="resultGrid cardGrid">
        <el-card v-for="avatar in avatarResults" :key="avatar.avatarId" class="resultCard cardPanel">
          <div class="cardTitle cardTitleText">{{ avatar.name }}</div>
          <div class="cardMeta cardMetaText">{{ uiText.avatarId }} {{ avatar.avatarId }}</div>
          <div class="cardActions">
            <el-button size="small" type="primary" @click="onAvatarClicked(avatar)">
              {{ uiText.viewVoices }}
            </el-button>
          </div>
        </el-card>
      </div>
    </div>

    <div class="resultSection resultsSection">
      <div v-if="filteredVoices.length > 0" class="resultSummary">
        <span class="resultCount">{{ voiceResultContext }}共 <strong>{{ filteredVoices.length }}</strong> 条语音</span>
      </div>

      <div v-if="selectedAvatar" class="filterBar voiceControlBar">
        <div class="filterItem">
          <span class="filterLabel">{{ uiText.category }}</span>
          <el-select v-model="categoryFilter">
            <el-option
              v-for="item in categories"
              :key="item"
              :label="item === 'all' ? uiText.all : item"
              :value="item"
            />
          </el-select>
        </div>
        <div class="filterItem">
          <span class="filterLabel">{{ uiText.voiceLanguage }}</span>
          <el-select v-model="selectedVoiceLanguage">
            <el-option
              v-for="item in voiceLanguageOptions"
              :key="item.id"
              :label="item.name"
              :value="item.id"
            />
          </el-select>
        </div>
        <el-button type="primary" :disabled="playableFilteredVoices.length === 0" @click="loadPlaylist">{{ uiText.playCurrent }}</el-button>
        <el-button @click="clearPlaylist">{{ uiText.clearPlaylist }}</el-button>
      </div>

      <el-empty
        v-if="!loadingVoices && filteredVoices.length === 0 && (useGlobalVoiceEntries || selectedAvatar)"
        :description="voiceEmptyDescription"
      />
      <div v-else>
        <TranslateDisplay
          v-for="voice in filteredVoices"
          :key="voice.hash"
          :translate-obj="voice"
          :keyword="highlightKeyword"
          :search-lang="selectedInputLanguage"
          :languages="chosenLanguages"
          @onVoicePlay="onVoicePlay"
        />
      </div>
    </div>
  </div>

  <div v-if="audio.length > 0" v-show="showPlayer" class="audioDock">
    <button type="button" class="iconButton audioDockClose" aria-label="收起播放器" @click="onHidePlayerButtonClicked">
      <el-icon>
        <Close />
      </el-icon>
    </button>

    <AudioPlayer
      ref="voicePlayer"
      :audio-list="audio"
      :show-prev-button="true"
      :show-next-button="true"
      :is-loop="false"
      :progress-interval="25"
      theme-color="var(--el-color-primary)"
    />
  </div>

  <div v-show="!showPlayer && audio.length > 0" class="showPlayerButton audioDockToggle" @click="onShowPlayerButtonClicked">
    <i class="fi fi-sr-waveform-path"></i>
  </div>

  <el-dialog v-model="playlistLoading.show" :width="300" :title="uiText.loadingVoices" align-center>
    <el-progress :percentage="playlistLoading.percentage">
      {{ playlistLoading.current }} / {{ playlistLoading.total }}
    </el-progress>
  </el-dialog>
</template>

<style scoped>
.voiceControlBar {
  margin-bottom: 12px;
}

.voiceControlBar .filterItem {
  flex: 0 1 240px;
}

.voiceControlBar .el-button {
  height: var(--control-height);
  margin: 0;
}
</style>

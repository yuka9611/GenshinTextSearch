<template>
    <div class="viewWrapper">
        <header class="viewHead">
            <div>
                <h1 class="pageTitle">文本搜索</h1>
                <p class="helpText">关键词可以留空，只按说话人、来源或版本查找。</p>
            </div>
            <PageLanguageSelect :languages="pageLanguages" @change="setPageLanguages" />
        </header>

        <div class="stickySearchSection">
            <SearchBar
                v-model:keyword="keyword"
                v-model:selectedLanguage="selectedInputLanguage"
                :supportedLanguages="supportedInputLanguage"
                historyKey="text"
                @search="handleSearch"
            />

            <div class="filterBar">
                <div class="filterItem">
                    <span class="filterLabel">说话人</span>
                    <el-input
                        v-model="speakerKeyword"
                        placeholder="不限"
                        @keydown.enter="onSearchEnter($event, handleSearch)"
                        clearable
                    />
                </div>

                <div class="filterItem">
                    <span class="filterLabel">语音</span>
                    <el-select
                        v-model="voiceFilter"
                        @change="handleSearch"
                    >
                        <el-option label="不限" value="all" />
                        <el-option label="有语音" value="with" />
                        <el-option label="无语音" value="without" />
                    </el-select>
                </div>

                <div class="filterItem">
                    <span class="filterLabel">来源</span>
                    <el-select
                        v-model="sourceTypeFilter"
                        placeholder="不限"
                        clearable
                        @change="handleSearch"
                    >
                        <el-option
                            v-for="option in sourceTypeOptions"
                            :key="`source-type-${option.value || 'all'}`"
                            :label="option.label"
                            :value="option.value"
                        />
                    </el-select>
                </div>

                <VersionFilter
                    v-model:createdVersion="createdVersionFilter"
                    v-model:updatedVersion="updatedVersionFilter"
                    :versionOptions="versionOptions"
                    :createdVersionOptions="createdVersionOptions"
                    :updatedVersionOptions="updatedVersionOptions"
                    @search="handleSearch"
                />
                <EntryHistoryControls
                    v-model="entryStatusFilter"
                    v-model:removedVersion="removedVersionFilter"
                    @change="handleSearch"
                />
            </div>

            <ActiveFilterTags
                :filters="activeFilters"
                @clear-filter="clearFilter"
                @clear-all="clearAllFilters"
            />
        </div>

        <div v-if="totalCount > 0" class="resultSummary">
            <span class="resultCount">
                <template v-if="keywordLast"><strong>“{{ keywordLast }}”</strong> </template>共 <strong>{{ totalCount }}</strong> 条结果
            </span>
        </div>

        <div v-if="isLoading" class="loadingArea">
            <el-skeleton :rows="5" animated />
        </div>

        <div v-else-if="hasSearched && queryResult.length === 0 && totalCount === 0" class="noResults">
            <el-empty description="没有找到文本。换个说法，或减少筛选条件再试。" />
        </div>

        <section v-else-if="!hasSearched && !restoringHistory" class="startPanel">
            <h2>从一句台词开始</h2>
            <p>用空格隔开多个词，会查找同时包含这些词的文本。</p>
            <ul>
                <li v-for="example in examples" :key="example">
                    <button type="button" @click="searchExample(example)">{{ example }}</button>
                </li>
            </ul>
        </section>

        <div v-else>
            <TranslateDisplay
                v-for="translate in queryResult"
                :key="`${translate.hash}-${translate.origin || ''}`"
                :translate-obj="translate"
                @onVoicePlay="onVoicePlay"
                :keyword="keywordLast"
                :search-lang="searchLangLast"
                :languages="chosenLanguages"
            />
        </div>

        <el-pagination
            v-if="totalCount > 0"
            class="resultPagination"
            v-model:current-page="currentPage"
            v-model:page-size="pageSize"
            :page-sizes="[20, 50, 100]"
            :total="totalCount"
            layout="prev, pager, next, sizes"
            @current-change="goToPage"
            @size-change="onPageSizeChange"
        />
    </div>

    <div class="audioDock" v-show="showPlayer && audio.length > 0">
        <button type="button" class="iconButton audioDockClose" aria-label="收起播放器" @click="onHidePlayerButtonClicked">
            <el-icon>
                <Close />
            </el-icon>
        </button>

        <AudioPlayer
            ref="voicePlayer"
            :audio-list="audio"
            :show-prev-button="false"
            :show-next-button="false"
            :is-loop="false"
            :progress-interval="25"
            theme-color="var(--el-color-primary)"
        />
    </div>

    <div class="showPlayerButton audioDockToggle" @click="onShowPlayerButtonClicked" v-show="!showPlayer && audio.length > 0">
        <i class="fi fi-sr-waveform-path"></i>
    </div>
</template>

<script setup>
import { onSearchEnter } from '@/utils/searchEnter'
import { computed, ref } from 'vue'
import { Close } from '@element-plus/icons-vue'
import TranslateDisplay from '@/components/ResultEntry.vue'
import AudioPlayer from '@liripeng/vue-audio-player'
import SearchBar from '@/components/SearchBar.vue'
import VersionFilter from '@/components/VersionFilter.vue'
import ActiveFilterTags from '@/components/ActiveFilterTags.vue'
import EntryHistoryControls from '@/components/EntryHistoryControls.vue'
import useSearch from '@/composables/useSearch'
import usePageLanguages from '@/composables/usePageLanguages'
import PageLanguageSelect from '@/components/PageLanguageSelect.vue'
import useAudioPlayer from '@/composables/useAudioPlayer'
import useDisplayPreferenceRefresh from '@/composables/useDisplayPreferenceRefresh'
import useSearchHistoryReplay from '@/composables/useSearchHistoryReplay'

// 使用搜索组合式API
const {
  queryResult,
  keyword,
  keywordLast,
  speakerKeyword,
  voiceFilter,
  sourceTypeFilter,
  createdVersionFilter,
  updatedVersionFilter,
  entryStatusFilter,
  removedVersionFilter,
  versionOptions,
  createdVersionOptions,
  updatedVersionOptions,
  sourceTypeOptions,
  selectedInputLanguage,
  supportedInputLanguage,
  searchLangLast,
  currentPage,
  pageSize,
  totalCount,
  isLoading,
  searchReady,
  onQueryButtonClicked,
  goToPage
} = useSearch({ resultLanguagesFor: (langCode) => requestLanguages(langCode) })

const { chosenLanguages, pageLanguages, setPageLanguages, requestLanguages } = usePageLanguages(
  'text',
  () => { if (hasSearched.value) goToPage(currentPage.value) },
)

const hasSearched = ref(false)

// 使用音频播放组合式API
const {
  voicePlayer,
  showPlayer,
  audio,
  onHidePlayerButtonClicked,
  onShowPlayerButtonClicked,
  onVoicePlay
} = useAudioPlayer()

const voiceFilterLabels = { with: '有语音', without: '无语音' }

const activeFilters = computed(() => {
  const filters = []
  if (speakerKeyword.value?.trim()) {
    filters.push({ key: 'speaker', label: `说话人: ${speakerKeyword.value.trim()}` })
  }
  if (voiceFilter.value && voiceFilter.value !== 'all') {
    filters.push({ key: 'voice', label: `语音: ${voiceFilterLabels[voiceFilter.value] || voiceFilter.value}` })
  }
  if (sourceTypeFilter.value) {
    const opt = sourceTypeOptions.find(o => o.value === sourceTypeFilter.value)
    filters.push({ key: 'source', label: `来源: ${opt?.label || sourceTypeFilter.value}` })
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

const handleSearch = async () => {
  if (restoringHistory.value) return
  hasSearched.value = true
  await onQueryButtonClicked()
}

const examples = ['欲买桂花同载酒', '以普遍理性而论', '风起地 大树']

const searchExample = (example) => {
  selectedInputLanguage.value = '1'
  keyword.value = example
  handleSearch()
}

useDisplayPreferenceRefresh(handleSearch, () => hasSearched.value)

const clearFilter = (key) => {
  const map = {
    speaker: () => { speakerKeyword.value = '' },
    voice: () => { voiceFilter.value = 'all' },
    source: () => { sourceTypeFilter.value = '' },
    createdVersion: () => { createdVersionFilter.value = '' },
    updatedVersion: () => { updatedVersionFilter.value = '' },
    entryStatus: () => {
      entryStatusFilter.value = 'current'
      removedVersionFilter.value = ''
    },
    removedVersion: () => { removedVersionFilter.value = '' },
  }
  map[key]?.()
  handleSearch()
}

const clearAllFilters = () => {
  speakerKeyword.value = ''
  voiceFilter.value = 'all'
  sourceTypeFilter.value = ''
  createdVersionFilter.value = ''
  updatedVersionFilter.value = ''
  entryStatusFilter.value = 'current'
  removedVersionFilter.value = ''
  handleSearch()
}

const onPageSizeChange = () => {
  currentPage.value = 1
  goToPage(1)
}

const { restoringHistory } = useSearchHistoryReplay({
  searchType: 'text',
  ready: () => searchReady,
  restore: (replay) => {
    const { filters } = replay
    if (replay.language !== null) selectedInputLanguage.value = replay.language
    keyword.value = replay.keyword
    speakerKeyword.value = filters.speaker || ''
    voiceFilter.value = filters.voiceFilter || 'all'
    sourceTypeFilter.value = filters.sourceType || ''
    createdVersionFilter.value = filters.createdVersion || ''
    updatedVersionFilter.value = filters.updatedVersion || ''
    entryStatusFilter.value = filters.entryStatus || 'current'
    removedVersionFilter.value = filters.removedVersion || ''
  },
  search: handleSearch,
})

</script>

<style scoped>
.startPanel {
    padding: clamp(24px, 9vh, 96px) 0;
}

.startPanel h2 {
    font-size: 1.125rem;
    font-weight: 600;
}

.startPanel p {
    margin: 2px 0 14px;
    color: var(--ink-2);
}

.startPanel ul {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 10px;
    list-style: none;
}

/* 示例用命中高亮的样子呈现，预告结果里的标记方式 */
.startPanel button {
    padding: 2px 8px;
    border-radius: 4px;
    background: var(--mark-bg);
    color: var(--mark-ink);
    font-size: clamp(1.25rem, 2.6vw, 1.75rem);
    font-weight: 500;
    line-height: 1.5;
    text-align: left;
}

.startPanel button:hover {
    text-decoration: underline;
    text-decoration-thickness: 2px;
    text-underline-offset: 6px;
}
</style>

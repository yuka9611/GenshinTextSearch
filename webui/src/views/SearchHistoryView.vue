<template>
  <div class="viewWrapper pageShell">
    <h1 class="pageTitle">搜索记录</h1>

    <section class="syncBanner">
      <div class="syncCopy">
        <strong>{{ isSignedIn ? '搜索记录与偏好已按账号同步' : '登录后可同步搜索记录与偏好设置' }}</strong>
        <span>{{ isSignedIn ? `当前账号：${displayName}` : '访客记录仅保存在当前浏览器，登录后会自动迁移到账号。' }}</span>
      </div>
      <div v-if="!isSignedIn" class="syncActions">
        <el-button v-if="providers.includes('github')" @click="login('github')">
          <i class="fi fi-brands-github"></i> 使用 GitHub 登录
        </el-button>
        <el-button v-if="providers.includes('google')" @click="login('google')">
          <span class="googleMark">G</span> 使用 Google 登录
        </el-button>
        <span v-if="!providers.length" class="authPending">GitHub / Google 登录方式待配置</span>
      </div>
    </section>

    <section class="historyPanel">
      <div class="historyToolbar">
        <el-select v-model="typeFilter" class="typeFilter" placeholder="全部类型">
          <el-option label="全部类型" value="" />
          <el-option
            v-for="(meta, key) in SEARCH_TYPE_META"
            :key="key"
            :label="meta.label"
            :value="key"
          />
        </el-select>
        <el-input v-model="keywordFilter" clearable class="keywordFilter" placeholder="筛选关键词或条件">
          <template #prefix><i class="fi fi-rr-search"></i></template>
        </el-input>
        <el-button class="clearButton" :disabled="!history.length" @click="confirmClear">
          <i class="fi fi-rr-trash"></i> 清空搜索记录
        </el-button>
      </div>

      <div v-if="loading" class="historyLoading"><el-skeleton :rows="6" animated /></div>
      <el-empty v-else-if="!filteredHistory.length" description="暂无符合条件的搜索记录" />
      <div v-else class="historyTable" role="table" aria-label="搜索记录">
        <div class="historyHeader" role="row">
          <span>搜索类型</span><span>关键词</span><span>筛选条件</span><span>结果数</span><span>时间</span><span>操作</span>
        </div>
        <div v-for="entry in pagedHistory" :key="entry.id" class="historyRow" role="row" @click="reopen(entry)">
          <span class="historyType"><i class="fi" :class="typeIcon(entry.search_type)"></i>{{ typeLabel(entry.search_type) }}</span>
          <button type="button" class="historyKeyword" @click.stop="reopen(entry)">{{ entry.keyword || '仅条件筛选' }}</button>
          <span class="historyFilters" :title="formatFilters(entry.filters)">{{ formatFilters(entry.filters) }}</span>
          <span>{{ entry.result_count ?? '—' }}</span>
          <span class="historyTime">{{ formatTime(entry.created_at) }}</span>
          <span class="historyActions">
            <el-button size="small" @click.stop="reopen(entry)">打开搜索</el-button>
            <el-button size="small" text type="danger" aria-label="删除此记录" @click.stop="remove(entry)">
              <i class="fi fi-rr-trash"></i>
            </el-button>
          </span>
        </div>
      </div>

      <div v-if="filteredHistory.length" class="historyFooter">
        <span>共 {{ filteredHistory.length }} 条</span>
        <el-pagination
          v-model:current-page="currentPage"
          :page-size="pageSize"
          :total="filteredHistory.length"
          layout="prev, pager, next"
        />
      </div>
    </section>
  </div>
</template>

<script setup>
import { computed, onActivated, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { queueSearchHistoryReplay } from '@/utils/searchHistoryReplay'
import { ElMessage, ElMessageBox } from 'element-plus'
import { useAccount } from '@/composables/useAccount'
import {
  SEARCH_TYPE_META,
  clearSearchHistory,
  deleteSearchHistoryEntry,
  listSearchHistory,
} from '@/services/userData'

const router = useRouter()
const { isSignedIn, displayName, providers, signInWithProvider, initializeAccount } = useAccount()
const history = ref([])
const loading = ref(false)
const typeFilter = ref('')
const keywordFilter = ref('')
const currentPage = ref(1)
const pageSize = 20

const filteredHistory = computed(() => {
  const needle = keywordFilter.value.trim().toLowerCase()
  return history.value.filter((entry) => {
    if (typeFilter.value && entry.search_type !== typeFilter.value) return false
    if (!needle) return true
    return `${entry.keyword || ''} ${formatFilters(entry.filters)}`.toLowerCase().includes(needle)
  })
})

const pagedHistory = computed(() => {
  const start = (currentPage.value - 1) * pageSize
  return filteredHistory.value.slice(start, start + pageSize)
})

watch([typeFilter, keywordFilter], () => { currentPage.value = 1 })

const loadHistory = async () => {
  loading.value = true
  try {
    await initializeAccount()
    history.value = await listSearchHistory()
  } catch (error) {
    ElMessage.error(error?.message || '搜索记录加载失败')
  } finally {
    loading.value = false
  }
}

onActivated(loadHistory)

const login = async (provider) => {
  try {
    await signInWithProvider(provider)
  } catch (error) {
    ElMessage.error(error?.message || '登录失败')
  }
}

const typeLabel = (type) => SEARCH_TYPE_META[type]?.label || type
const typeIcon = (type) => ({
  text: 'fi-rr-search',
  name: 'fi-rr-book',
  npc_dialogue: 'fi-rr-comment',
  voice: 'fi-rr-volume',
  story: 'fi-rr-book-open-cover',
  catalog: 'fi-rr-apps',
}[type] || 'fi-rr-search')

const FILTER_LABELS = Object.freeze({
  langCode: '语言', searchLang: '语言', speaker: '说话人', voiceFilter: '语音',
  sourceType: '来源', createdVersion: '创建版本', updatedVersion: '更新版本',
  questSourceType: '任务类别', speakerKeyword: '出场角色', readableCategory: '阅读物类别',
  npcCreatedVersion: 'NPC 创建版本', npcUpdatedVersion: 'NPC 更新版本',
  npcEntryStatus: 'NPC 状态', npcRemovedVersion: 'NPC 移除版本',
  dialogueCreatedVersion: '对话创建版本', dialogueUpdatedVersion: '对话更新版本',
  entryStatus: '条目状态', removedVersion: '移除版本', nameMode: '搜索类型',
  npcIds: 'NPC ID', avatarKeyword: '角色名',
  sourceTypeCode: '主分类', subCategory: '子分类',
})
const ENTRY_STATUS_LABELS = Object.freeze({ current: '现存条目', removed: '仅已移除', all: '全部条目' })
const NAME_MODE_LABELS = Object.freeze({ quest: '任务', readable: '阅读物' })

const formatFilters = (filters = {}) => {
  const text = Object.entries(filters || {}).map(([key, value]) => {
    const labels = key === 'entryStatus' || key === 'npcEntryStatus' ? ENTRY_STATUS_LABELS :
      key === 'nameMode' ? NAME_MODE_LABELS : null
    const display = Array.isArray(value) ? value.join('、') : (labels?.[value] || String(value))
    return `${FILTER_LABELS[key] || key}: ${display}`
  }).join('；')
  return text || '无额外筛选'
}

const formatTime = (value) => {
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return '未知'
  return new Intl.DateTimeFormat('zh-CN', {
    month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit',
  }).format(date)
}

const reopen = (entry) => {
  const meta = SEARCH_TYPE_META[entry.search_type]
  if (!meta || !queueSearchHistoryReplay(entry)) return
  router.push(meta.path)
}

const remove = async (entry) => {
  try {
    await deleteSearchHistoryEntry(entry.id)
    history.value = history.value.filter((item) => item.id !== entry.id)
    ElMessage.success('记录已删除')
  } catch (error) {
    ElMessage.error(error?.message || '删除失败')
  }
}

const confirmClear = async () => {
  try {
    await ElMessageBox.confirm('将清空当前用户的全部搜索记录，此操作不可撤销。', '清空搜索记录', {
      confirmButtonText: '确认清空', cancelButtonText: '取消', type: 'warning',
    })
    await clearSearchHistory()
    history.value = []
    ElMessage.success('搜索记录已清空')
  } catch (action) {
    if (action !== 'cancel' && action !== 'close') ElMessage.error(action?.message || '清空失败')
  }
}
</script>

<style scoped>
.syncBanner {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 12px 24px;
  padding: 14px 18px;
  border-radius: var(--radius-panel);
  background: var(--accent-soft);
}

.syncCopy {
  flex: 1 1 280px;
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.syncCopy strong {
  font-weight: 600;
}

.syncCopy span,
.authPending {
  color: var(--ink-2);
  font-size: 0.875rem;
}

.syncActions {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.syncActions .el-button {
  margin: 0;
}

.googleMark {
  color: #4285f4;
  font-weight: 700;
}

.syncActions .fi,
.syncActions .googleMark {
  margin-right: 6px;
}

.historyPanel {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.historyToolbar {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.typeFilter {
  width: 180px;
}

.keywordFilter {
  flex: 1 1 200px;
}

.clearButton {
  height: var(--control-height);
}

.clearButton .fi {
  margin-right: 6px;
}

.historyLoading,
.historyTable {
  overflow: hidden;
  border: 1px solid var(--line);
  border-radius: var(--radius-panel);
  background: var(--surface);
}

.historyLoading {
  padding: 20px;
}

.historyHeader,
.historyRow {
  display: grid;
  grid-template-columns: 140px minmax(140px, 1fr) minmax(180px, 2fr) 72px 110px 136px;
  align-items: center;
  gap: 12px;
  padding: 8px 18px;
}

.historyHeader {
  background: var(--sunken);
  color: var(--ink-2);
  font-size: 0.8125rem;
}

.historyRow {
  min-height: 52px;
  border-top: 1px solid var(--line);
  cursor: pointer;
}

.historyRow:hover {
  background: var(--sunken);
}

.historyType {
  display: flex;
  align-items: center;
  gap: 8px;
  color: var(--ink-2);
  font-size: 0.875rem;
}

.historyType .fi {
  display: inline-flex;
}

.historyKeyword {
  color: var(--accent);
  font-weight: 600;
  text-align: left;
  overflow-wrap: anywhere;
}

.historyFilters {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.historyFilters,
.historyTime {
  color: var(--ink-2);
  font-size: 0.875rem;
}

.historyActions {
  display: flex;
  align-items: center;
  gap: 4px;
}

.historyActions .el-button {
  margin: 0;
}

.historyFooter {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  color: var(--ink-2);
  font-size: 0.875rem;
}

@media (max-width: 1100px) {
  .historyHeader {
    display: none;
  }

  .historyRow {
    grid-template-columns: minmax(0, 1fr) auto;
    gap: 2px 16px;
    padding: 12px 16px;
  }

  .historyRow:first-of-type {
    border-top: 0;
  }

  .historyType,
  .historyKeyword,
  .historyFilters {
    grid-column: 1;
  }

  .historyRow > span:nth-child(4)::after {
    content: " 条";
  }

  .historyRow > span:nth-child(4),
  .historyTime,
  .historyActions {
    grid-column: 2;
    justify-self: end;
  }

  .historyRow > span:nth-child(4) { grid-row: 1; }
  .historyTime { grid-row: 2; }
  .historyActions { grid-row: 3; }
}

@media (max-width: 680px) {
  .typeFilter {
    flex: 1 1 100%;
  }
}
</style>

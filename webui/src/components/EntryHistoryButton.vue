<script setup>
import { ref } from 'vue'
import api from '@/api/keywordQuery'

const props = defineProps({
  entryHistoryId: { type: String, default: '' },
  langCode: { type: [String, Number], default: null },
  removedVersion: { type: String, default: '' },
  entryStatus: { type: String, default: 'current' },
})

const open = ref(false)
const loading = ref(false)
const events = ref([])
const error = ref('')
const page = ref(1)
const pageSize = ref(20)
const total = ref(0)
const metadata = ref(null)

const loadHistory = async (nextPage = 1) => {
  if (!props.entryHistoryId) return
  loading.value = true
  error.value = ''
  try {
    const response = await api.getEntryHistory(
      props.entryHistoryId,
      Number(props.langCode),
      nextPage,
      pageSize.value,
    )
    const result = response.json || {}
    events.value = result.events || []
    metadata.value = {
      ...(result.latest || {}),
      firstVersion: result.firstVersion || '',
      lastVersion: result.lastVersion || '',
      coverageGaps: result.coverageGaps || [],
    }
    total.value = Number(result.total || 0)
    page.value = Number(result.page || nextPage)
  } catch (_) {
    error.value = '无法加载条目历史'
    events.value = []
  } finally {
    loading.value = false
  }
}

const showHistory = async () => {
  open.value = true
  await loadHistory(1)
}

const eventLabels = {
  updated: '内容修改',
  removed: '已移除',
  restored: '重新出现',
}

const displayValue = (value) => {
  if (value === null || value === undefined || value === '') return '（无内容）'
  if (Array.isArray(value)) return value.length ? value.map(displayValue).join('\n') : '（无内容）'
  if (typeof value === 'object') return JSON.stringify(value, null, 2)
  return String(value)
}

const onPageChange = (nextPage) => loadHistory(nextPage)
</script>

<template>
  <span v-if="entryStatus === 'removed' && removedVersion" class="removedTag">已于 {{ removedVersion }} 移除</span>
  <el-button v-if="entryHistoryId" class="historyButton" size="small" link @click="showHistory">版本历史</el-button>

  <el-dialog v-model="open" title="版本历史" append-to-body width="min(680px, calc(100vw - 32px))">
    <div v-if="metadata" class="historyMeta">
      <span v-if="metadata.createdVersion">创建于 {{ metadata.createdVersion }}</span>
      <span v-if="metadata.removedVersion">移除于 {{ metadata.removedVersion }}</span>
      <span v-if="metadata.firstVersion && metadata.lastVersion">历史范围 {{ metadata.firstVersion }}–{{ metadata.lastVersion }}</span>
      <span v-if="metadata.coverageGaps?.length">以下版本来源不全，可能漏记变化：{{ metadata.coverageGaps.join('、') }}</span>
    </div>
    <el-skeleton v-if="loading" :rows="4" animated />
    <el-empty v-else-if="error" :description="error" />
    <el-empty v-else-if="events.length === 0" description="没有可显示的历史变化" />
    <div v-else class="historyEvents">
      <section v-for="(event, index) in events" :key="`${event.version}-${event.kind}-${index}`" class="historyEvent">
        <div class="eventHeading">
          <strong>{{ event.version }}</strong>
          <el-tag size="small" effect="plain" :type="event.kind === 'removed' ? 'danger' : event.kind === 'restored' ? 'success' : 'warning'">
            {{ eventLabels[event.kind] || event.kind }}
          </el-tag>
        </div>
        <div v-for="(change, changeIndex) in event.changes || []" :key="`${change.field}-${changeIndex}`" class="historyChange">
          <strong>{{ change.field }}</strong>
          <div class="changeValues">
            <pre class="before">{{ displayValue(change.before) }}</pre>
            <pre class="after">{{ displayValue(change.after) }}</pre>
          </div>
        </div>
      </section>
    </div>
    <template #footer>
      <el-pagination
        v-if="total > pageSize"
        :current-page="page"
        :page-size="pageSize"
        :total="total"
        layout="prev, pager, next"
        @current-change="onPageChange"
      />
    </template>
  </el-dialog>
</template>

<style scoped>
.removedTag {
  color: var(--danger);
  font-size: 0.8125rem;
}

.historyMeta {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 20px;
  margin-bottom: 16px;
  color: var(--ink-2);
}

.historyEvents {
  max-height: min(65vh, 640px);
  overflow: auto;
}

.historyEvent {
  padding: 16px 0;
  border-top: 1px solid var(--line);
}

.eventHeading {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 10px;
}

.eventHeading strong {
  color: var(--ink);
  font-size: 1.0625rem;
  font-weight: 600;
}

.historyChange + .historyChange {
  margin-top: 12px;
}

.historyChange > strong {
  color: var(--ink-2);
  font-size: 0.8125rem;
  font-weight: 500;
}

.changeValues {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 220px), 1fr));
  gap: 8px;
  margin-top: 4px;
}

.changeValues pre {
  max-height: 180px;
  padding: 10px 12px;
  overflow: auto;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  border-radius: var(--radius-control);
  background: var(--sunken);
  color: var(--ink);
  font: inherit;
}

.changeValues .before {
  color: var(--ink-3);
}
</style>

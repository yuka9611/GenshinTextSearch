<script setup>
import { onMounted, ref, watch } from 'vue'
import api from '@/api/keywordQuery'

const props = defineProps({
  modelValue: { type: String, default: 'current' },
  removedVersion: { type: String, default: '' },
})
const emit = defineEmits(['update:modelValue', 'update:removedVersion', 'change'])

const available = ref(false)
const metaLoaded = ref(false)
const removedVersions = ref([])
const localMode = ref(props.modelValue)
const localVersion = ref(props.removedVersion)

watch(() => props.modelValue, (value) => { localMode.value = value || 'current' })
watch(() => props.removedVersion, (value) => { localVersion.value = value || '' })

const updateMode = (value) => {
  localMode.value = value
  if (value !== 'removed' && localVersion.value) {
    localVersion.value = ''
    emit('update:removedVersion', '')
  }
  emit('update:modelValue', value)
  emit('change')
}

const updateVersion = (value) => {
  localVersion.value = value || ''
  if (localVersion.value && localMode.value !== 'removed') {
    localMode.value = 'removed'
    emit('update:modelValue', 'removed')
  }
  emit('update:removedVersion', localVersion.value)
  emit('change')
}

onMounted(async () => {
  try {
    const response = await api.getEntryHistoryMeta()
    const metadata = response.json || {}
    available.value = Boolean(metadata.available)
    removedVersions.value = metadata.removedVersions || []
  } catch (_) {
    available.value = false
  } finally {
    metaLoaded.value = true
  }
})
</script>

<template>
  <div class="filterItem">
    <span class="filterLabel">条目状态</span>
    <el-select
      :model-value="localMode"
      placeholder="现存条目"
      aria-label="条目状态筛选"
      @change="updateMode"
    >
      <el-option label="现存条目" value="current" />
      <el-option label="仅已移除" value="removed" :disabled="!available" />
      <el-option label="全部条目" value="all" :disabled="!available" />
      <template v-if="metaLoaded && !available" #footer>
        <span class="historyUnavailable">没有条目历史数据，无法按移除状态筛选</span>
      </template>
    </el-select>
  </div>
  <div v-if="localMode === 'removed'" class="filterItem">
    <span class="filterLabel">移除版本</span>
    <el-select
      :model-value="localVersion"
      placeholder="不限"
      aria-label="按移除版本筛选"
      clearable
      filterable
      @change="updateVersion"
    >
      <el-option
        v-for="version in removedVersions"
        :key="version"
        :label="version"
        :value="version"
      />
    </el-select>
  </div>
</template>

<style scoped>
.historyUnavailable {
  color: var(--ink-3);
  font-size: 0.8125rem;
}
</style>

<template>
  <div class="versionFilterGroup">
    <div class="filterItem">
      <span class="filterLabel">创建版本</span>
      <el-select
        v-model="localCreatedVersion"
        placeholder="不限"
        class="versionFilter"
        clearable
        filterable
        @change="emit('search')"
      >
        <el-option v-for="version in createdOptions" :key="`created-${version}`" :label="version" :value="version" />
      </el-select>
    </div>
    <div class="filterItem">
      <span class="filterLabel">更新版本</span>
      <el-select
        v-model="localUpdatedVersion"
        placeholder="不限"
        class="versionFilter"
        clearable
        filterable
        @change="emit('search')"
      >
        <el-option v-for="version in updatedOptions" :key="`updated-${version}`" :label="version" :value="version" />
      </el-select>
    </div>
  </div>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  createdVersion: {
    type: String,
    default: ''
  },
  updatedVersion: {
    type: String,
    default: ''
  },
  versionOptions: {
    type: Array,
    default: () => []
  },
  createdVersionOptions: {
    type: Array,
    default: () => []
  },
  updatedVersionOptions: {
    type: Array,
    default: () => []
  }
})

const emit = defineEmits(['update:createdVersion', 'update:updatedVersion', 'search'])

const localCreatedVersion = computed({
  get: () => props.createdVersion,
  set: (value) => emit('update:createdVersion', value),
})
const localUpdatedVersion = computed({
  get: () => props.updatedVersion,
  set: (value) => emit('update:updatedVersion', value),
})
const createdOptions = computed(() => props.createdVersionOptions.length ? props.createdVersionOptions : props.versionOptions)
const updatedOptions = computed(() => props.updatedVersionOptions.length ? props.updatedVersionOptions : props.versionOptions)

</script>

<style scoped>
/* 两个筛选项直接参与外层 filterBar 的排列 */
.versionFilterGroup {
  display: contents;
}
</style>

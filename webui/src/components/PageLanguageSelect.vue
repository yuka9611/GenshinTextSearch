<script setup>
import { computed } from 'vue'
import global from '@/global/global'

const props = defineProps({
  languages: { type: Array, required: true },
})
const emit = defineEmits(['change'])

const options = computed(() => Object.entries(global.languages)
  .filter(([, name]) => name)
  .map(([code, name]) => ({ code: Number(code), name })))
</script>

<template>
  <div class="filterItem pageLanguageSelect">
    <span class="filterLabel">显示语言</span>
    <el-select
      :model-value="props.languages"
      multiple
      collapse-tags
      collapse-tags-tooltip
      clearable
      aria-label="本页显示语言"
      placeholder="默认"
      @update:model-value="emit('change', $event)"
    >
      <el-option v-for="item in options" :key="item.code" :label="item.name" :value="item.code" />
    </el-select>
  </div>
</template>

<style scoped>
.pageLanguageSelect {
  flex: 0 0 auto;
  width: 280px;
  max-width: 100%;
}
</style>

<script setup>
defineProps({
    filters: { type: Array, default: () => [] }
})

const emit = defineEmits(['clear-filter', 'clear-all'])
</script>

<template>
    <div v-if="filters.length > 0" class="activeFilters">
        <el-tag
            v-for="filter in filters"
            :key="filter.key"
            closable
            disable-transitions
            class="activeFilterTag"
            @close="emit('clear-filter', filter.key)"
        >
            {{ filter.label }}
        </el-tag>
        <button v-if="filters.length > 1" type="button" class="resetFiltersBtn" @click="emit('clear-all')">清除全部筛选</button>
    </div>
</template>

<style scoped>
.activeFilters {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 8px;
    margin-top: 10px;
}

.activeFilterTag {
    --el-tag-bg-color: var(--accent-soft);
    --el-tag-border-color: transparent;
    --el-tag-text-color: var(--accent);
    --el-tag-hover-color: var(--accent);
    font-size: 0.8125rem;
}

.activeFilterTag :deep(.el-tag__close:hover) {
    color: var(--accent-ink);
}

.resetFiltersBtn {
    padding: 2px 4px;
    color: var(--ink-2);
    font-size: 0.8125rem;
}

.resetFiltersBtn:hover {
    color: var(--danger);
    text-decoration: underline;
    text-underline-offset: 3px;
}
</style>

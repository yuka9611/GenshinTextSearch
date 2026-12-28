<script setup>
// 任务一页有几百句、几十段对话；用原生表格，避免每段都创建一个 el-table
import { computed } from 'vue'
import global from '@/global/global'
import { langTag } from '@/utils/langTag'
import { isVoiceAvailableForLang, shouldShowVoiceButton } from '@/utils/dialogueVoice'
import { displayVersion, showUpdatedVersionTag } from '@/utils/versionFilters'
import PlayVoiceButton from '@/components/PlayVoiceButton.vue'
import StylizedText from '@/components/StylizedText.vue'

const props = defineProps({
    rows: { type: Array, required: true },
    languages: { type: Array, required: true },
    keyword: { type: String, default: '' },
    showVersions: { type: Boolean, default: false },
    isStacked: { type: Boolean, default: false },
    playingDialogueId: { type: [Number, String], default: null },
    speakerWidth: { type: Number, required: true },
    versionWidth: { type: Number, required: true },
    // (button, langCode, dialogueId) => void
    registerVoiceButton: { type: Function, required: true },
})
const emit = defineEmits(['voicePlay', 'copy'])

const columns = computed(() => props.languages.map((code) => ({
    code,
    name: global.languages[code],
    tag: langTag(code),
})))

const isCopyable = (text) => !!text && text.replace(/\\n/g, '').trim().length > 0
</script>

<template>
    <div class="dialogueTableFrame" :class="{ isStacked }">
        <table class="dialogueTable" :style="{ '--language-count': columns.length }">
            <colgroup>
                <col :style="{ width: `${speakerWidth}px` }" />
                <col v-if="showVersions" :style="{ width: `${versionWidth}px` }" />
                <template v-for="column in columns" :key="column.code">
                    <col class="voiceColumn" />
                    <col />
                </template>
            </colgroup>
            <thead>
                <tr>
                    <th scope="col">说话人</th>
                    <th v-if="showVersions" scope="col">版本</th>
                    <template v-for="column in columns" :key="column.code">
                        <td></td>
                        <th scope="col">{{ column.name }}</th>
                    </template>
                </tr>
            </thead>
            <tbody>
                <tr
                    v-for="(row, index) in rows"
                    :key="index"
                    :class="{
                        selectedHashDialogue: row.isSelectedHash,
                        playingDialogue: playingDialogueId !== null && row.dialogueId === playingDialogueId,
                    }"
                >
                    <td class="speakerCell">{{ row.talker }}</td>
                    <td v-if="showVersions" class="versionCell">
                        <span class="versionTag" :title="row.createdVersionRaw || ''">创建 {{ displayVersion(row, 'created') }}</span>
                        <span
                            v-if="showUpdatedVersionTag(row)"
                            class="versionTag"
                            :title="row.updatedVersionRaw || ''"
                        >更新 {{ displayVersion(row, 'updated') }}</span>
                    </td>
                    <template v-for="column in columns" :key="column.code">
                        <td class="voiceCell">
                            <template v-if="shouldShowVoiceButton(row, column.code)">
                                <PlayVoiceButton
                                    v-for="voice in row.voicePaths"
                                    :key="voice"
                                    :ref="(button) => registerVoiceButton(button, column.code, row.dialogueId)"
                                    :voice-path="voice"
                                    :lang-code="column.code"
                                    size="small"
                                    :disabled="!isVoiceAvailableForLang(row, column.code)"
                                    disabled-tooltip="当前语言暂无语音"
                                    unavailable-message="未找到语音文件"
                                    @on-voice-play="(url) => emit('voicePlay', url, row.dialogueId)"
                                />
                            </template>
                        </td>
                        <td class="textCell">
                            <div class="dialogueCell">
                                <span v-if="isStacked && columns.length > 1" class="dialogueLanguage">{{ column.name }}</span>
                                <StylizedText :text="row.translates[column.code]" :keyword="keyword" :lang="column.tag" class="dialogueText" />
                                <button
                                    v-if="isCopyable(row.translates[column.code])"
                                    type="button"
                                    class="iconButton"
                                    title="复制"
                                    aria-label="复制"
                                    @click="emit('copy', row.translates[column.code])"
                                ><i class="fi fi-rr-copy" aria-hidden="true"></i></button>
                            </div>
                        </td>
                    </template>
                </tr>
            </tbody>
        </table>
    </div>
</template>

<style scoped>
.dialogueTableFrame {
    overflow: hidden;
    border: 1px solid var(--line);
    border-radius: var(--radius-panel);
    background: var(--surface);
}

.dialogueTable {
    width: 100%;
    border-collapse: separate;
    border-spacing: 0;
    table-layout: fixed;
    color: var(--ink);
    font-size: 14px;
    line-height: 23px;
}

.voiceColumn {
    width: 40px;
}

.dialogueTable th,
.dialogueTable td {
    padding: 8px 12px;
    border-bottom: 1px solid var(--line);
    text-align: left;
    vertical-align: top;
    overflow-wrap: anywhere;
}

.dialogueTable thead > tr > * {
    background: var(--sunken);
    color: var(--ink-2);
    font-size: 0.8125rem;
    font-weight: 500;
}

.dialogueTable tbody > tr:last-child > td {
    border-bottom: 0;
}

.dialogueTable tbody > tr {
    transition: background-color 0.25s ease;
}

.dialogueTable tbody > tr:hover {
    background: var(--sunken);
}

.dialogueTable .speakerCell {
    padding-top: 12px;
    font-weight: 600;
}

.dialogueTable .voiceCell {
    padding: 11px 0 8px 8px;
}

.dialogueCell {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 8px;
}

.dialogueText {
    max-width: 44em;
    padding: 3px 0;
    font-size: 1rem;
    line-height: 1.7;
    overflow-wrap: anywhere;
}

.dialogueLanguage {
    flex: 0 0 6.5em;
    padding-top: 6px;
    color: var(--ink-3);
    font-size: 0.8125rem;
}

.dialogueTable .versionCell {
    padding-top: 11px;
}

.versionCell .versionTag {
    display: block;
}

/* 金色标出当前位置：搜索命中的一行与正在播放的一行 */
.dialogueTable tbody > tr.selectedHashDialogue,
.dialogueTable tbody > tr.playingDialogue {
    background: var(--mark-soft);
}

.playingDialogue > td:first-child {
    box-shadow: inset 4px 0 0 var(--gold);
}

/* 并排放不下时：左侧说话人，右侧每种语言一行 */
.isStacked .dialogueTable,
.isStacked .dialogueTable tbody {
    display: block;
}

.isStacked .dialogueTable colgroup,
.isStacked .dialogueTable thead {
    display: none;
}

.isStacked .dialogueTable tbody > tr {
    display: grid;
    grid-template-columns: 116px 40px minmax(0, 1fr);
    padding: 8px 0;
    border-bottom: 1px solid var(--line);
}

.isStacked .dialogueTable tbody > tr:last-child {
    border-bottom: 0;
}

.isStacked .dialogueTable td {
    display: block;
    padding: 2px 12px;
    border-bottom: 0;
}

.isStacked .dialogueTable .speakerCell {
    grid-row: 1 / span calc(var(--language-count) + 1);
    padding-top: 6px;
}

.isStacked .dialogueTable .voiceCell {
    padding: 5px 0 2px 8px;
}

.isStacked .dialogueTable .versionCell {
    display: flex;
    grid-column: 2 / -1;
    gap: 12px;
    padding-top: 2px;
}

.isStacked .dialogueText {
    flex: 1;
    max-width: 52em;
}

.isStacked .dialogueCell .iconButton {
    margin-left: auto;
}

@media (max-width: 680px) {
    .isStacked .dialogueTable tbody > tr {
        grid-template-columns: 40px minmax(0, 1fr);
    }

    .isStacked .dialogueTable .speakerCell,
    .isStacked .dialogueTable .versionCell {
        grid-row: auto;
        grid-column: 1 / -1;
    }

    .isStacked .dialogueCell {
        flex-wrap: wrap;
        gap: 0 8px;
    }

    .dialogueLanguage {
        flex-basis: 100%;
        padding-top: 3px;
    }

    .isStacked .dialogueText {
        flex: 1 1 0;
        min-width: 0;
        padding-top: 0;
    }
}
</style>

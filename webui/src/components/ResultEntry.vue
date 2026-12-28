<script setup>
import global from "@/global/global.js";
import PlayVoiceButton from "@/components/PlayVoiceButton.vue";
import StylizedText from "@/components/StylizedText.vue";
import EntryHistoryButton from "@/components/EntryHistoryButton.vue";
import { computed } from "vue";
import { useRouter } from "vue-router";
import { ElMessage } from "element-plus";
import { langTag } from "@/utils/langTag";

const UI_TEXT = Object.freeze({
    noTextToCopy: "没有可复制的文本",
    copied: "已复制",
    copyFailed: "复制失败",
    unknown: "未知",
    textHash: "Text Hash",
    created: "创建",
    updated: "更新",
    source: "来源",
    sourceDetail: "查看来源",
    copy: "复制",
    audioUnavailable: "当前语言暂无语音",
    audioMissing: "未找到语音文件",
});

const props = defineProps(["translateObj", "keyword", "searchLang", "languages"]);

// 页面选过语言时，按所选语言和顺序显示
const renditions = computed(() => {
    const translates = props.translateObj.translates || {};
    const codes = props.languages?.length ? props.languages : Object.keys(translates);
    return codes.filter((code) => code in translates).map((code) => [String(code), translates[code]]);
});
const emit = defineEmits(["onVoicePlay"]);
const router = useRouter();

const onVoicePlay = (voiceUrl) => {
    emit("onVoicePlay", voiceUrl);
};

const canOpenDetail = () => {
    if (props.translateObj.disableDetail || props.translateObj.entryStatus === "removed") return false;
    const sourceType = String(primarySource.value?.sourceType || "").trim();
    if (sourceType === "voice" || sourceType === "story") return false;
    return Boolean(
        props.translateObj.isTalk ||
        props.translateObj.isSubtitle ||
        props.translateObj.viewAsTextHash ||
        props.translateObj.isReadable
    );
};

const hasVoicePaths = () => {
    return Boolean(props.translateObj.voicePaths && props.translateObj.voicePaths.length > 0);
};

const hasAvailableVoice = () => {
    return Boolean(props.translateObj.availableVoiceLangs && props.translateObj.availableVoiceLangs.length > 0);
};

const isVoiceAvailableForLang = (langCode) => {
    const voiceLangs = props.translateObj.availableVoiceLangs || [];
    return voiceLangs.includes(Number(langCode));
};

const shouldShowVoiceButton = (langCode) => {
    if (!hasVoicePaths()) return false;
    if (isVoiceAvailableForLang(langCode)) return true;
    return !hasAvailableVoice();
};

const normalizeCopyText = (text) => {
    if (!text) return "";
    const normalized = text.replace(/\\n/g, "\n");
    return normalized
        .replace(/\r\n/g, "\n")
        .replace(/\r/g, "\n")
        .replace(/[^\S\n]+(?=\n[^\S\n]*\n)/g, "");
};

const copyToClipboard = async (text) => {
    const sanitizedText = normalizeCopyText(text);
    if (!sanitizedText) {
        ElMessage.warning(UI_TEXT.noTextToCopy);
        return;
    }
    try {
        if (navigator.clipboard?.writeText) {
            await navigator.clipboard.writeText(sanitizedText);
            ElMessage.success(UI_TEXT.copied);
            return;
        }

        const textarea = document.createElement("textarea");
        textarea.value = sanitizedText;
        textarea.setAttribute("readonly", "");
        textarea.style.position = "absolute";
        textarea.style.left = "-9999px";
        document.body.appendChild(textarea);
        textarea.select();
        document.execCommand("copy");
        document.body.removeChild(textarea);
        ElMessage.success(UI_TEXT.copied);
    } catch (error) {
        console.error(error);
        ElMessage.error(UI_TEXT.copyFailed);
    }
};

const gotoTalk = () => {
    if (props.translateObj.isSubtitle) {
        const query = {
            fileName: props.translateObj.fileName,
            keyword: props.keyword,
            isSubtitle: 1,
            searchLang: props.searchLang,
        };
        if (props.translateObj.subtitleId) {
            query.subtitleId = props.translateObj.subtitleId;
        }
        router.push({ path: "/talk", query });
        return;
    }
    if (props.translateObj.isReadable) {
        const query = {
            readableId: props.translateObj.readableId,
            fileName: props.translateObj.fileName,
            keyword: props.keyword,
            searchLang: props.searchLang,
        };
        router.push({ path: "/talk", query });
        return;
    }
    if (!(props.translateObj.isTalk || props.translateObj.viewAsTextHash)) return;
    router.push({
        path: "/talk",
        query: {
            textHash: props.translateObj.hash,
            keyword: props.keyword,
            searchLang: props.searchLang,
        },
    });
};

const primarySource = computed(() => props.translateObj?.primarySource || null);
const sourceCount = computed(() => {
    const raw = props.translateObj?.sourceCount;
    const value = Number(raw);
    return Number.isFinite(value) ? value : 0;
});

const sourceTypeLabel = computed(() => {
    const sourceType = String(primarySource.value?.sourceType || "").trim();
    const map = {
        dialogue: "对话",
        voice: "角色语音",
        story: "角色故事",
        quest: "任务",
        readable: "阅读物",
        subtitle: "字幕",
        item: "道具",
        material: "材料",
        food: "食物",
        blueprint: "图纸",
        gcg: "七圣召唤",
        namecard: "名片",
        performance: "表演诀窍",
        avatar_intro: "角色",
        dressing: "装扮",
        music_theme: "演奏主题",
        avatar_mat: "角色突破素材",
        other_mat: "其他",
        weapon: "武器",
        reliquary: "圣遗物",
        furnishing: "摆设",
        gadget: "小道具",
        monster: "怪物",
        creature: "生物",
        costume: "千星奇域",
        suit: "千星奇域",
        qianxing_emoji: "千星奇域",
        qianxing_pose: "千星奇域",
        qianxing_effect: "千星奇域",
        qianxing_hall: "千星奇域",
        achievement: "成就",
        viewpoint: "观景点",
        dungeon: "秘境",
        loading_tip: "过场提示",
        map: "地图",
        unknown: "未归类",
    };
    return map[sourceType] || UI_TEXT.source;
});

const sourceTitle = computed(() => {
    const title = primarySource.value?.title;
    if (title !== undefined && title !== null && String(title).trim() !== "") {
        return String(title);
    }
    const origin = props.translateObj?.origin;
    if (origin !== undefined && origin !== null && String(origin).trim() !== "") {
        return String(origin);
    }
    return UI_TEXT.unknown;
});

const sourceSubtitle = computed(() => {
    const subtitle = primarySource.value?.subtitle;
    if (subtitle === undefined || subtitle === null) return "";
    return String(subtitle).trim();
});

const resolveDisplayHash = (value) => {
    if (typeof value === "bigint") {
        return value > 0n ? value.toString() : "";
    }
    if (typeof value === "number") {
        if (!Number.isInteger(value) || value <= 0) return "";
        return String(value);
    }
    if (typeof value === "string") {
        const normalized = value.trim();
        return /^[1-9]\d*$/.test(normalized) ? normalized : "";
    }
    return "";
};

const showSourceCount = computed(() => sourceCount.value > 1);
const showSourcePanel = computed(() => {
    const sourceType = String(primarySource.value?.sourceType || "").trim();
    return Boolean(primarySource.value) && sourceType !== "unknown";
});
const displayTextHash = computed(() => resolveDisplayHash(props.translateObj?.hash));

const openSourceDetail = () => {
    const detail = primarySource.value?.detailQuery;
    if (!detail || typeof detail !== "object") {
        gotoTalk();
        return;
    }
    const kind = String(detail.kind || "").trim();
    if (kind === "readable") {
        router.push({
            path: "/talk",
            query: {
                readableId: detail.readableId ?? props.translateObj.readableId,
                fileName: detail.fileName ?? props.translateObj.fileName,
                keyword: props.keyword,
                searchLang: props.searchLang,
            },
        });
        return;
    }
    if (kind === "subtitle") {
        const query = {
            fileName: detail.fileName ?? props.translateObj.fileName,
            keyword: props.keyword,
            isSubtitle: 1,
            searchLang: props.searchLang,
        };
        if (detail.subtitleId ?? props.translateObj.subtitleId) {
            query.subtitleId = detail.subtitleId ?? props.translateObj.subtitleId;
        }
        router.push({ path: "/talk", query });
        return;
    }
    if (kind === "quest") {
        router.push({
            path: "/talk",
            query: {
                questId: detail.questId,
                keyword: props.keyword,
                searchLang: props.searchLang,
            },
        });
        return;
    }
    if (kind === "entity") {
        router.push({
            path: "/entity",
            query: {
                sourceTypeCode: detail.sourceTypeCode,
                entityId: detail.entityId,
                textHash: detail.textHash ?? props.translateObj.hash,
                keyword: props.keyword,
                searchLang: props.searchLang,
            },
        });
        return;
    }
    if (kind === "talk" || kind === "text") {
        router.push({
            path: "/talk",
            query: {
                textHash: detail.textHash ?? props.translateObj.hash,
                keyword: props.keyword,
                searchLang: props.searchLang,
            },
        });
        return;
    }
    gotoTalk();
};

const resolveVersionValue = (versionTag, rawVersion) => {
    if (versionTag) return String(versionTag).trim();
    if (rawVersion) return String(rawVersion).trim();
    return '';
};

const formatVersion = (versionTag, rawVersion) => {
    return resolveVersionValue(versionTag, rawVersion) || UI_TEXT.unknown;
};

const hasCreatedVersionTag = () => {
    return !!resolveVersionValue(props.translateObj.createdVersion, props.translateObj.createdVersionRaw);
};

const hasAnyVersionInfo = () => {
    return hasCreatedVersionTag() || !!resolveVersionValue(props.translateObj.updatedVersion, props.translateObj.updatedVersionRaw);
};

const showUpdatedVersionTag = () => {
    const updated = resolveVersionValue(props.translateObj.updatedVersion, props.translateObj.updatedVersionRaw);
    if (!updated) return false;
    const created = resolveVersionValue(props.translateObj.createdVersion, props.translateObj.createdVersionRaw);
    return created !== updated;
};
</script>

<template>
    <article class="entry" :class="{ isHeadless: !showSourcePanel }" :data-source-type="primarySource?.sourceType || undefined">
        <header v-if="showSourcePanel" class="entryHead">
            <span class="sourceType">{{ sourceTypeLabel }}</span>
            <StylizedText :text="sourceTitle" :keyword="$props.keyword" class="sourceTitle" />
            <StylizedText v-if="sourceSubtitle" :text="sourceSubtitle" :keyword="$props.keyword" class="sourceSubtitle" />
            <span v-if="showSourceCount" class="sourceCount">共 {{ sourceCount }} 个来源</span>
            <button v-if="canOpenDetail()" type="button" class="sourceDetail" @click="openSourceDetail">
                {{ UI_TEXT.sourceDetail }}
            </button>
        </header>

        <div class="renditions" :class="{ isPaired: renditions.length === 4 }">
            <section v-for="[translateKey, translate] in renditions" :key="translateKey" class="rendition">
                <div class="renditionHead">
                    <span class="languageName">{{ global.languages[translateKey] }}</span>
                    <span v-if="shouldShowVoiceButton(translateKey)" class="voiceButtons">
                        <PlayVoiceButton
                            v-for="voice in props.translateObj.voicePaths"
                            :key="`${voice}-${translateKey}`"
                            :voice-path="voice"
                            :lang-code="translateKey"
                            :disabled="!isVoiceAvailableForLang(translateKey)"
                            :disabled-tooltip="UI_TEXT.audioUnavailable"
                            :unavailable-message="UI_TEXT.audioMissing"
                            @on-voice-play="onVoicePlay"
                        />
                    </span>
                    <button
                        type="button"
                        class="iconButton"
                        :title="UI_TEXT.copy"
                        :aria-label="`${UI_TEXT.copy}${global.languages[translateKey] || ''}`"
                        @click="copyToClipboard(translate)"
                    >
                        <i class="fi fi-rr-copy" aria-hidden="true"></i>
                    </button>
                </div>
                <StylizedText :text="translate" :keyword="$props.keyword" :lang="langTag(translateKey)" class="renditionText" />
            </section>
        </div>

        <footer v-if="displayTextHash || hasAnyVersionInfo() || props.translateObj.entryHistoryId" class="entryFoot">
            <span v-if="hasCreatedVersionTag()" class="versionTag" :title="props.translateObj.createdVersionRaw || ''">
                {{ UI_TEXT.created }} {{ formatVersion(props.translateObj.createdVersion, props.translateObj.createdVersionRaw) }}
            </span>
            <span v-if="showUpdatedVersionTag()" class="versionTag" :title="props.translateObj.updatedVersionRaw || ''">
                {{ UI_TEXT.updated }} {{ formatVersion(props.translateObj.updatedVersion, props.translateObj.updatedVersionRaw) }}
            </span>
            <span v-if="displayTextHash" class="versionTag">{{ UI_TEXT.textHash }} {{ displayTextHash }}</span>
            <EntryHistoryButton
                v-if="props.translateObj.entryHistoryId"
                :entryHistoryId="props.translateObj.entryHistoryId"
                :langCode="props.searchLang"
                :entryStatus="props.translateObj.entryStatus"
                :removedVersion="props.translateObj.removedVersion"
            />
        </footer>
    </article>
</template>

<style scoped>
/* 相邻结果连成一张对照表，只在首尾处收圆角 */
.entry {
    --type-color: var(--type-other);
    overflow: hidden;
    border: 1px solid var(--line);
    border-bottom-width: 0;
    background: var(--surface);
}

.entry:first-child {
    border-radius: var(--radius-panel) var(--radius-panel) 0 0;
}

.entry:last-child {
    border-bottom-width: 1px;
    border-radius: 0 0 var(--radius-panel) var(--radius-panel);
}

.entry:first-child:last-child {
    border-radius: var(--radius-panel);
}

/* 没有来源标题栏的条目，用一条底色带与上一条隔开 */
.entry.isHeadless:not(:first-child)::before {
    content: "";
    display: block;
    height: 12px;
    border-bottom: 1px solid var(--line);
    background: var(--sunken);
}

.entry[data-source-type="dialogue"],
.entry[data-source-type="voice"] { --type-color: var(--type-speech); }
.entry[data-source-type="quest"] { --type-color: var(--type-quest); }
.entry[data-source-type="story"],
.entry[data-source-type="readable"] { --type-color: var(--type-book); }
.entry[data-source-type="subtitle"],
.entry[data-source-type="map"] { --type-color: var(--type-subtitle); }
.entry[data-source-type="weapon"],
.entry[data-source-type="reliquary"] { --type-color: var(--type-gear); }

.entryHead {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 2px 12px;
    min-height: 44px;
    padding: 6px 20px;
    background: var(--sunken);
    font-size: 0.875rem;
}

.sourceType {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    color: var(--ink-2);
    white-space: nowrap;
}

.sourceType::before {
    content: "";
    width: 9px;
    height: 9px;
    border-radius: 2px;
    background: var(--type-color);
}

.sourceTitle {
    color: var(--ink);
    font-weight: 600;
    overflow-wrap: anywhere;
}

.sourceSubtitle {
    color: var(--ink-3);
    overflow-wrap: anywhere;
}

.sourceCount {
    color: var(--ink-3);
}

.sourceDetail {
    min-height: 32px;
    margin-left: auto;
    color: var(--accent);
    font-weight: 500;
    white-space: nowrap;
}

.sourceDetail:hover {
    text-decoration: underline;
    text-underline-offset: 4px;
}

.renditions {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 290px), 1fr));
    overflow: hidden;
}

/* 四种语言排成两行两列，避免三加一 */
.renditions.isPaired {
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 400px), 1fr));
}

.rendition {
    min-width: 0;
    padding: 10px 20px 16px;
    /* 分隔线画在格子外侧，随列数自动变成竖线或横线 */
    box-shadow: -1px 0 0 var(--line), 0 -1px 0 var(--line);
}

.renditionHead {
    display: flex;
    align-items: center;
    min-height: 32px;
    margin-right: -8px;
}

.languageName {
    margin-right: auto;
    color: var(--ink-3);
    font-size: 0.8125rem;
}

.voiceButtons {
    display: inline-flex;
}

.renditionText {
    max-width: 44em;
    color: var(--ink);
    font-size: 1.0625rem;
    line-height: 1.75;
    overflow-wrap: anywhere;
}

.entryFoot {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 2px 18px;
    padding: 0 20px 12px;
}

@media (max-width: 680px) {
    .entryHead {
        padding: 6px 14px;
    }

    .rendition {
        padding: 6px 14px 12px;
    }

    .renditionText {
        font-size: 1rem;
    }

    .entryFoot {
        padding: 0 14px 10px;
    }
}
</style>

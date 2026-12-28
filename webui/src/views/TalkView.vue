<script setup>
import { langTag } from "@/utils/langTag";
import global from "@/global/global"
import api from "@/api/keywordQuery";

import {useRoute, useRouter} from "vue-router";
import {onBeforeUnmount, onDeactivated, reactive, ref, watch, computed} from "vue";
import PlayVoiceButton from "@/components/PlayVoiceButton.vue";
import StylizedText from "@/components/StylizedText.vue";
import AudioPlayer from "@liripeng/vue-audio-player";
import {Close, CopyDocument, VideoPlay} from "@element-plus/icons-vue";
import {ElMessage} from "element-plus";
import useDisplayPreferenceRefresh from '@/composables/useDisplayPreferenceRefresh'
import usePageLanguages from '@/composables/usePageLanguages'
import PageLanguageSelect from '@/components/PageLanguageSelect.vue'

const UI_TEXT = Object.freeze({
    taskText: "任务文本",
    readableFallback: "阅读物",
    noTextToCopy: "没有可复制的文本",
    copied: "已复制",
    copyFailed: "复制失败，请手动选择文本",
    pageTitleReadable: "阅读物内容",
    pageTitleDialogue: "对话内容",
    source: "来源",
    back: "返回",
    copy: "复制",
    showTextVersion: "显示文本版本",
    total: "共",
    currentPage: "条，当前第",
    page: "页",
    first: "首页",
    prev: "上一页",
    next: "下一页",
    last: "末页",
    speaker: "说话人",
    playAll: "播放全部",
    voice: "语音",
    autoLoop: "自动循环播放",
    autoScroll: "自动滚动",
    loadingVoices: "正在加载语音",
    created: "创建",
    updated: "更新",
    unknown: "未知",
    version: "版本",
    talkId: "对话 ID",
    walkingDialogue: "途中对白",
    inferredQuest: "按对话编号推断",
    viewQuest: "查看所属任务",
    audioUnavailable: "当前语言暂无语音",
    audioMissing: "未找到语音文件",
    noPlayableAudio: "当前语言没有可播放的语音",
})

const route = useRoute()
const router = useRouter()
const keyword = ref("")
const questName = ref(UI_TEXT.taskText)
const questInferred = ref(false)
const questHasDialogues = ref(true)
const textHash = ref(0)
const dialogues = ref([])
const isReadable = ref(false)
const readableTitle = ref("")
const readableFileName = ref("")
const readableTranslates = ref({})
const questDescription = ref("")
const questLongDescription = ref("")
const readableCreatedVersion = ref("")
const readableUpdatedVersion = ref("")
const readableCreatedVersionRaw = ref("")
const readableUpdatedVersionRaw = ref("")
const questCreatedVersion = ref("")
const questUpdatedVersion = ref("")
const questCreatedVersionRaw = ref("")
const questUpdatedVersionRaw = ref("")
const subtitleCreatedVersion = ref("")
const subtitleUpdatedVersion = ref("")
const subtitleCreatedVersionRaw = ref("")
const subtitleUpdatedVersionRaw = ref("")
const pageSize = ref(200)
const currentPage = ref(1)
const totalCount = ref(0)
const totalPages = computed(() => Math.max(1, Math.ceil(totalCount.value / pageSize.value)))
const currentTalkId = ref(null)
const currentQuestId = ref(null)
const currentDialogueId = ref(null)

let playVoiceButtonDict = {}
let playableDialogueIdList = []

const { chosenLanguages, setPageLanguages } = usePageLanguages('talk', () => {
    // 只补译文，停留在当前页
    if (isReadable.value) reloadReadable()
    else if (route.query.isSubtitle) reloadTalk()
    else goToPage(currentPage.value)
})

const toDisplayId = (value) => {
    if (value === null || value === undefined) return null
    const text = String(value).trim()
    if (!text || text === "0" || text === "NaN") return null
    return text
}

const displayMetaIds = computed(() => {
    const items = []
    const talkIdValue = route.query.groupMode === 'npc'
        ? (currentTalkId.value === null || currentTalkId.value === undefined ? null : String(currentTalkId.value))
        : toDisplayId(currentTalkId.value)
    const questIdValue = toDisplayId(currentQuestId.value)
    const dialogueIdValue = toDisplayId(currentDialogueId.value)
    if (talkIdValue) {
        items.push({ label: "Talk ID", value: talkIdValue })
    }
    if (questIdValue) {
        items.push({ label: "Quest ID", value: questIdValue })
    }
    if (dialogueIdValue) {
        items.push({ label: "Dialogue ID", value: dialogueIdValue })
    }
    return items
})

// 从单段对话跳到所属任务；已在任务页、没有所属任务或任务页没有对话时不显示
const questLink = computed(() => {
    const questId = toDisplayId(currentQuestId.value)
    if (!questId || !questHasDialogues.value || isReadable.value || route.query.questId) return null
    return {
        path: "/talk",
        query: { questId, keyword: route.query.keyword, searchLang: route.query.searchLang },
    }
})

const updateContentScrollClass = () => {
    const content = document.querySelector(".content")
    if (!content) return
    if (isReadable.value) {
        content.classList.remove("dialogueContent")
    } else {
        content.classList.add("dialogueContent")
    }
}

const reloadPage = () => {
    keyword.value = route.query.keyword
    playVoiceButtonDict = {}
    playableDialogueIdList = []
    questName.value = UI_TEXT.taskText
    questInferred.value = false
    questHasDialogues.value = true
    dialogues.value = []
    readableTitle.value = ""
    readableFileName.value = ""
    readableTranslates.value = {}
    audio.value = []
    currentPlayingIndex.value = -1
    totalCount.value = 0
    questDescription.value = ""
    questLongDescription.value = ""
    currentTalkId.value = null
    currentQuestId.value = null
    currentDialogueId.value = null
    readableCreatedVersion.value = ""
    readableUpdatedVersion.value = ""
    readableCreatedVersionRaw.value = ""
    readableUpdatedVersionRaw.value = ""
    questCreatedVersion.value = ""
    questUpdatedVersion.value = ""
    questCreatedVersionRaw.value = ""
    questUpdatedVersionRaw.value = ""
    subtitleCreatedVersion.value = ""
    subtitleUpdatedVersion.value = ""
    subtitleCreatedVersionRaw.value = ""
    subtitleUpdatedVersionRaw.value = ""
    voiceListLoadingInfo.showLoadingDialogue = false
    voiceListLoadingInfo.total = 1
    voiceListLoadingInfo.current = 0
    voiceListLoadingInfo.percentage = 0
    voiceListLoadingInfo.audioLoaded = false
    const isSubtitle = !!route.query.isSubtitle
    const readableId = route.query.readableId
    const fileName = route.query.fileName
    const questId = route.query.questId
    const isDialogueGroup = route.query.groupMode === 'npc'
    if ((readableId || fileName) && !isSubtitle) {
        isReadable.value = true
        totalCount.value = 0
        currentPage.value = 1
        subtitleCreatedVersion.value = ""
        subtitleUpdatedVersion.value = ""
        subtitleCreatedVersionRaw.value = ""
        subtitleUpdatedVersionRaw.value = ""
        showPlayer.value = false
        updateContentScrollClass()
        reloadReadable()
        return
    }
    if (questId) {
        isReadable.value = false
        currentQuestId.value = questId
        readableCreatedVersion.value = ""
        readableUpdatedVersion.value = ""
        readableCreatedVersionRaw.value = ""
        readableUpdatedVersionRaw.value = ""
        subtitleCreatedVersion.value = ""
        subtitleUpdatedVersion.value = ""
        subtitleCreatedVersionRaw.value = ""
        subtitleUpdatedVersionRaw.value = ""
        showPlayer.value = false
        updateContentScrollClass()
        currentPage.value = 1
        reloadQuest()
        return
    }
    if (isDialogueGroup) {
        isReadable.value = false
        readableCreatedVersion.value = ""
        readableUpdatedVersion.value = ""
        readableCreatedVersionRaw.value = ""
        readableUpdatedVersionRaw.value = ""
        subtitleCreatedVersion.value = ""
        subtitleUpdatedVersion.value = ""
        subtitleCreatedVersionRaw.value = ""
        subtitleUpdatedVersionRaw.value = ""
        showPlayer.value = false
        updateContentScrollClass()
        currentPage.value = 1
        reloadDialogueGroup()
        return
    }
    isReadable.value = false
    readableCreatedVersion.value = ""
    readableUpdatedVersion.value = ""
    readableCreatedVersionRaw.value = ""
    readableUpdatedVersionRaw.value = ""
    subtitleCreatedVersion.value = ""
    subtitleUpdatedVersion.value = ""
    subtitleCreatedVersionRaw.value = ""
    subtitleUpdatedVersionRaw.value = ""
    textHash.value = parseInt(route.query.textHash)
    currentPage.value = 1
    updateContentScrollClass()
    reloadTalk(false)
}

// 只采用最后一次请求的结果，连续切换语言或页面时不会被旧结果覆盖
let latestRequestId = 0

const reloadDialogueGroup = () => {
    const requestId = ++latestRequestId
    api.getDialogueGroup(
        route.query.talkId,
        route.query.coopQuestId,
        route.query.dialogueIdFallback,
        route.query.searchLang,
        currentPage.value,
        pageSize.value,
        chosenLanguages.value ?? undefined,
    ).then(res => {
        if (requestId !== latestRequestId) return
        let resJson = res.json
        let talkContents = resJson.contents
        questName.value = talkContents.talkQuestName
        dialogues.value = talkContents.dialogues
        questDescription.value = ""
        questLongDescription.value = ""
        currentTalkId.value = talkContents.talkId ?? route.query.talkId ?? null
        currentQuestId.value = null
        currentDialogueId.value = talkContents.dialogueIdFallback ?? route.query.dialogueIdFallback ?? null
        totalCount.value = resJson.total || talkContents.total || talkContents.dialogues?.length || 0
        currentPage.value = resJson.page || talkContents.page || currentPage.value
    }).catch(err => {
        if(!err.network) err.defaultHandler()
    })
}


const reloadTalk = (useCurrentPage = true) => {
    const requestId = ++latestRequestId
    if (route.query.isSubtitle) {
        api.getSubtitleContext(route.query.fileName, route.query.subtitleId, route.query.searchLang, chosenLanguages.value ?? undefined).then(res => {
            if (requestId !== latestRequestId) return
            let resJson = res.json
            let talkContents = resJson.contents
            questName.value = talkContents.talkQuestName
            dialogues.value = talkContents.dialogues
            questDescription.value = ""
            questLongDescription.value = ""
            currentTalkId.value = null
            currentQuestId.value = null
            totalCount.value = talkContents.dialogues?.length || 0
            currentPage.value = 1
            subtitleCreatedVersion.value = talkContents.createdVersion || ""
            subtitleUpdatedVersion.value = talkContents.updatedVersion || ""
            subtitleCreatedVersionRaw.value = talkContents.createdVersionRaw || ""
            subtitleUpdatedVersionRaw.value = talkContents.updatedVersionRaw || ""
        }).catch(err => {
            if(!err.network) err.defaultHandler()
        })
        return
    }

    subtitleCreatedVersion.value = ""
    subtitleUpdatedVersion.value = ""
    subtitleCreatedVersionRaw.value = ""
    subtitleUpdatedVersionRaw.value = ""

    api.getTalkFromHash(
        textHash.value,
        route.query.searchLang,
        useCurrentPage ? currentPage.value : null,
        pageSize.value,
        chosenLanguages.value ?? undefined,
    ).then(res => {
        if (requestId !== latestRequestId) return
        let resJson = res.json
        let talkContents = resJson.contents
        questName.value = talkContents.talkQuestName
        dialogues.value = talkContents.dialogues
        questDescription.value = ""
        questLongDescription.value = ""
        questInferred.value = Boolean(talkContents.questInferred)
        // 旧版接口没有这个字段，按有对话处理
        questHasDialogues.value = talkContents.questHasDialogues !== false
        currentTalkId.value = talkContents.talkId ?? null
        currentQuestId.value = talkContents.questId ?? null
        currentDialogueId.value = null
        totalCount.value = resJson.total || talkContents.total || talkContents.dialogues?.length || 0
        currentPage.value = resJson.page || talkContents.page || 1

    }).catch(err => {
        if(!err.network) err.defaultHandler()
    })
}

const reloadReadable = () => {
    const requestId = ++latestRequestId
    api.getReadableContent(route.query.readableId, route.query.fileName, route.query.searchLang, chosenLanguages.value ?? undefined).then(res => {
        if (requestId !== latestRequestId) return
        let resJson = res.json
        let readableContents = resJson.contents
        questDescription.value = ""
        questLongDescription.value = ""
        readableTitle.value = readableContents.readableTitle || UI_TEXT.readableFallback
        readableFileName.value = readableContents.fileName || ""
        readableTranslates.value = readableContents.translates || {}
        readableCreatedVersion.value = readableContents.createdVersion || ""
        readableUpdatedVersion.value = readableContents.updatedVersion || ""
        readableCreatedVersionRaw.value = readableContents.createdVersionRaw || ""
        readableUpdatedVersionRaw.value = readableContents.updatedVersionRaw || ""
    }).catch(err => {
        if(!err.network) err.defaultHandler()
    })
}

const reloadQuest = () => {
    const requestId = ++latestRequestId
    api.getQuestDialogues(
        route.query.questId,
        route.query.searchLang,
        currentPage.value,
        pageSize.value,
        chosenLanguages.value ?? undefined,
    ).then(res => {
        if (requestId !== latestRequestId) return
        let resJson = res.json
        let talkContents = resJson.contents
        questName.value = talkContents.talkQuestName
        questDescription.value = talkContents.questDescription || ""
        questLongDescription.value = talkContents.questLongDescription || ""
        dialogues.value = talkContents.dialogues
        currentTalkId.value = talkContents.talkId ?? null
        currentQuestId.value = talkContents.questId ?? route.query.questId ?? null
        currentDialogueId.value = null
        questCreatedVersion.value = talkContents.createdVersion || ""
        questUpdatedVersion.value = talkContents.updatedVersion || ""
        questCreatedVersionRaw.value = talkContents.createdVersionRaw || ""
        questUpdatedVersionRaw.value = talkContents.updatedVersionRaw || ""
        totalCount.value = resJson.total || 0
        currentPage.value = resJson.page || currentPage.value
    }).catch(err => {
        if(!err.network) err.defaultHandler()
    })
}

const goToPage = (page) => {
    if (page < 1) {
        page = 1
    } else if (page > totalPages.value) {
        page = totalPages.value
    }
    currentPage.value = page
    if (route.query.questId) {
        reloadQuest()
        return
    }
    if (route.query.groupMode === 'npc') {
        reloadDialogueGroup()
        return
    }
    if (route.query.textHash && !route.query.isSubtitle) {
        reloadTalk(true)
    }
}

const onPageSizeChange = () => {
    currentPage.value = 1
    goToPage(1)
}

const normalizeCopyText = (text) => {
    if (!text) return ""
    const normalized = text.replace(/\\n/g, "\n")
    return normalized.replace(/\r\n/g, "\n").replace(/\r/g, "\n")
}

const normalizeReadableCopyText = (text) => {
    return normalizeCopyText(text).replace(/[^\S\n]+(?=\n[^\S\n]*\n)/g, "")
}

const copyReadableContent = async (langCode) => {
    const rawText = readableTranslates.value?.[langCode] || ""
    const text = normalizeReadableCopyText(rawText)
    if (!text) {
        ElMessage.warning(UI_TEXT.noTextToCopy)
        return
    }
    try {
        if (navigator.clipboard?.writeText) {
            await navigator.clipboard.writeText(text)
            ElMessage.success(UI_TEXT.copied)
            return
        }

        const textarea = document.createElement('textarea')
        textarea.value = text
        textarea.setAttribute('readonly', '')
        textarea.style.position = 'absolute'
        textarea.style.left = '-9999px'
        document.body.appendChild(textarea)
        textarea.select()
        document.execCommand('copy')
        document.body.removeChild(textarea)
        ElMessage.success(UI_TEXT.copied)
    } catch (error) {
        console.error(error)
        ElMessage.error(UI_TEXT.copyFailed)
    }
}

const copyDialogueText = async (text) => {
    const normalized = normalizeCopyText(text)
    if (!normalized) {
        ElMessage.warning(UI_TEXT.noTextToCopy)
        return
    }
    try {
        if (navigator.clipboard?.writeText) {
            await navigator.clipboard.writeText(normalized)
            ElMessage.success(UI_TEXT.copied)
            return
        }

        const textarea = document.createElement('textarea')
        textarea.value = normalized
        textarea.setAttribute('readonly', '')
        textarea.style.position = 'absolute'
        textarea.style.left = '-9999px'
        document.body.appendChild(textarea)
        textarea.select()
        document.execCommand('copy')
        document.body.removeChild(textarea)
        ElMessage.success(UI_TEXT.copied)
    } catch (error) {
        console.error(error)
        ElMessage.error(UI_TEXT.copyFailed)
    }
}

const isCopyableText = (text) => {
    const normalized = normalizeCopyText(text)
    return normalized.trim().length > 0
}

const resolveVersionValue = (versionTag, rawVersion) => {
    if (versionTag) return String(versionTag).trim()
    if (rawVersion) return String(rawVersion).trim()
    return ''
}

const formatVersionTag = (versionTag, rawVersion) => {
    return resolveVersionValue(versionTag, rawVersion) || UI_TEXT.unknown
}

const hasVersionTag = (versionTag, rawVersion) => {
    return !!resolveVersionValue(versionTag, rawVersion)
}

const shouldShowUpdatedVersionTag = (createdTag, createdRaw, updatedTag, updatedRaw) => {
    const updatedValue = resolveVersionValue(updatedTag, updatedRaw)
    if (!updatedValue) return false
    const createdValue = resolveVersionValue(createdTag, createdRaw)
    return createdValue !== updatedValue
}

const displayLanguages = computed(() => {
    if (chosenLanguages.value) return chosenLanguages.value
    let langs = [...global.config.resultLanguages]
    let searchLang = parseInt(route.query.searchLang)
    if (!global.runtime.cloudMode && searchLang && !langs.includes(searchLang)) {
        langs.push(searchLang)
    }
    return langs
})

// 每种语言至少留出这个宽度才并排，否则改为逐句堆叠
const SPEAKER_COLUMN_WIDTH = 116
const VERSION_COLUMN_WIDTH = 110
const LANGUAGE_COLUMN_MIN_WIDTH = 300
const dialogueArea = ref(null)
const dialogueAreaWidth = ref(window.innerWidth)
const isStacked = computed(() => {
    const needed = SPEAKER_COLUMN_WIDTH
        + (showDialogueVersions.value ? VERSION_COLUMN_WIDTH : 0)
        + displayLanguages.value.length * LANGUAGE_COLUMN_MIN_WIDTH
    return needed > dialogueAreaWidth.value
})
const dialogueAreaObserver = new ResizeObserver(([entry]) => {
    // 页面被缓存隐藏时宽度为 0，保留上一次的值
    if (entry.contentRect.width > 0) dialogueAreaWidth.value = entry.contentRect.width
})
watch(dialogueArea, (element) => {
    dialogueAreaObserver.disconnect()
    if (element) dialogueAreaObserver.observe(element)
})
onBeforeUnmount(() => dialogueAreaObserver.disconnect())

const isVoiceAvailableForLang = (entry, langCode) => {
    const availableVoiceLangs = entry?.availableVoiceLangs || []
    return entry?.voicePaths?.length > 0 && availableVoiceLangs.includes(Number(langCode))
}

const shouldShowVoiceButton = (entry, langCode) => {
    if (!entry?.voicePaths?.length) {
        return false
    }
    if (isVoiceAvailableForLang(entry, langCode)) {
        return true
    }
    return !(entry?.availableVoiceLangs?.length > 0)
}

const hasPlayableVoicesForLang = (langCode) => {
    return dialogues.value.some((entry) => isVoiceAvailableForLang(entry, langCode))
}

const playableLanguages = computed(() => displayLanguages.value.filter(hasPlayableVoicesForLang))

const dialogueGroups = computed(() => {
    if (!dialogues.value || dialogues.value.length === 0) {
        return []
    }
    const hasTalkId = dialogues.value.some(item => item.talkId)
    if (!hasTalkId) {
        return [{ talkId: null, stepTitle: '', rows: dialogues.value }]
    }
    const groups = []
    let currentTalkId = null
    let currentRows = []
    dialogues.value.forEach((item) => {
        if (item.talkId !== currentTalkId) {
            if (currentRows.length > 0) {
                groups.push({
                    talkId: currentTalkId,
                    stepTitle: currentRows[0]?.stepTitle || '',
                    rows: currentRows
                })
            }
            currentTalkId = item.talkId
            currentRows = [item]
        } else {
            currentRows.push(item)
        }
    })
    if (currentRows.length > 0) {
        groups.push({
            talkId: currentTalkId,
            stepTitle: currentRows[0]?.stepTitle || '',
            rows: currentRows
        })
    }
    return groups
})

// Audio player behavior
/**
 *
 * @type {Ref<AudioPlayer>}
 */
const voicePlayer = ref()
const showPlayer = ref(false)
const autoLoop = ref(true)
const showDialogueVersions = ref(false)
let firstShowPlayer = true
const audio = ref([])
const currentPlayingIndex = ref(-1)
const autoScroll = ref(true)
const voiceListLoadingInfo = reactive(({
    showLoadingDialogue: false,
    total: 1,
    current: 0,
    percentage: 0,
    audioLoaded: false
}))



const onHidePlayerButtonClicked = () => {
    showPlayer.value = false
}

const onShowPlayerButtonClicked = () => {
    showPlayer.value = true
}

const onVoicePlay = (voiceUrl, dialogueId) => {
    currentPlayingIndex.value = 0
    voicePlayer.value.currentPlayIndex = 0
    playableDialogueIdList = [dialogueId]
    if(firstShowPlayer){
        showPlayer.value = true;
        firstShowPlayer = false
    }

    if(audio.value.length > 0 && voiceUrl === audio.value[0]){
        if(voicePlayer.value.isPlaying){
            voicePlayer.value.pause()
        }else{
            voicePlayer.value.play()
        }

    }else{
        audio.value = [voiceUrl]
        // Audio player behavior
        setTimeout(()=>{
            voicePlayer.value.play()
        }, 100)

    }

}

const playAllLangVoice = async (langCode) => {
    if (!hasPlayableVoicesForLang(langCode)) {
        ElMessage.warning(UI_TEXT.noPlayableAudio)
        return
    }

    let newAudios = []
    playableDialogueIdList = []
    voiceListLoadingInfo.total = dialogues.value.length
    voiceListLoadingInfo.current = 0
    voiceListLoadingInfo.percentage = 0
    if (!voiceListLoadingInfo.audioLoaded)
        voiceListLoadingInfo.showLoadingDialogue = true
    for(let dialogue of dialogues.value) {
        const voiceButton = playVoiceButtonDict[langCode]?.[dialogue.dialogueId]
        if(!voiceButton) {
            voiceListLoadingInfo.current += 1;
            voiceListLoadingInfo.percentage = 100 * voiceListLoadingInfo.current / voiceListLoadingInfo.total
            continue
        }
        let currentUrl = await voiceButton.getAudioUrl(false)
        if (currentUrl) {
            newAudios.push(currentUrl)
            playableDialogueIdList.push(dialogue.dialogueId)
        }
        voiceListLoadingInfo.current += 1;
        voiceListLoadingInfo.percentage = 100 * voiceListLoadingInfo.current / voiceListLoadingInfo.total
    }

    voiceListLoadingInfo.showLoadingDialogue = false
    voiceListLoadingInfo.audioLoaded = true


    if(newAudios.length === 0) {
        ElMessage.warning(UI_TEXT.noPlayableAudio)
        return
    }

    if(firstShowPlayer){
        showPlayer.value = true;
        firstShowPlayer = false
    }


    audio.value = newAudios
    voicePlayer.value.currentPlayIndex = 0
    // Audio player behavior
    setTimeout(()=>{
        voicePlayer.value.play()
    }, 100)


}

const registerVoicePlayButton = (buttonObj, langCode, dialogueId) => {
    if(!(langCode in playVoiceButtonDict)) {
        playVoiceButtonDict[langCode] = {}
    }
    playVoiceButtonDict[langCode][dialogueId] = buttonObj
}

const onBeforeNextAudio = (next) => {
    if(voicePlayer.value.currentPlayIndex < audio.value.length - 1) {
        next()
    }
}

const onPlay = () => {
    currentPlayingIndex.value = voicePlayer.value.currentPlayIndex
    if(autoScroll.value) {
        let dialogueId = playableDialogueIdList[currentPlayingIndex.value]
        // 被收起的语言没有按钮，取任意一个仍在页面上的
        let voiceButton = Object.values(playVoiceButtonDict).map((buttons) => buttons[dialogueId]).find(Boolean)
        voiceButton && voiceButton.scrollTo()
    }


}

const tableRowClassName = ({row, rowIndex}) => {
    const classNames = []
    if (row.isSelectedHash) {
        classNames.push('selectedHashDialogue')
    }
    if(currentPlayingIndex.value >= 0 && row.dialogueId === playableDialogueIdList[currentPlayingIndex.value] ) {
        classNames.push('playingDialogue')
    }
    return classNames.join(' ')
}

useDisplayPreferenceRefresh(reloadPage, () => route.name === 'talkView')

watch(() => route.fullPath, () => {
    if (route.name !== 'talkView') {
        return
    }
    reloadPage()
}, { immediate: true })

onDeactivated(() => {
    voicePlayer.value && voicePlayer.value.pause()
    const content = document.querySelector(".content")
    content && content.classList.remove("dialogueContent")
})

</script>

<template>
    <div class="viewWrapper pageShell" :class="{ dialogueView: !isReadable }">
        <div class="detailHero">
            <div class="detailHeroMain">
                <h1 class="pageTitle">{{ isReadable ? (readableTitle || UI_TEXT.pageTitleReadable) : (questName || UI_TEXT.pageTitleDialogue) }}</h1>
                <p v-if="!isReadable && questInferred" class="detailNote">{{ UI_TEXT.inferredQuest }}</p>
                <p v-if="isReadable && readableFileName" class="detailNote">{{ readableFileName }}</p>
                <div
                    v-if="(!isReadable && displayMetaIds.length) || isReadable || route.query.questId || route.query.isSubtitle"
                    class="detailMetaRow"
                >
                    <div v-if="!isReadable && displayMetaIds.length" class="metaIdTags tagRow">
                        <span class="versionTag"
                            v-for="item in displayMetaIds"
                            :key="item.label">{{ item.label }} {{ item.value }}</span>
                    </div>
                    <div v-if="isReadable" class="versionTags tagRow">
                        <span class="versionTag" :title="readableCreatedVersionRaw">{{ UI_TEXT.created }} {{ formatVersionTag(readableCreatedVersion, readableCreatedVersionRaw) }}</span>
                        <span class="versionTag"
                            v-if="shouldShowUpdatedVersionTag(readableCreatedVersion, readableCreatedVersionRaw, readableUpdatedVersion, readableUpdatedVersionRaw)"
                            :title="readableUpdatedVersionRaw">{{ UI_TEXT.updated }} {{ formatVersionTag(readableUpdatedVersion, readableUpdatedVersionRaw) }}</span>
                    </div>
                    <div v-else-if="route.query.questId" class="versionTags tagRow">
                        <span class="versionTag" :title="questCreatedVersionRaw">{{ UI_TEXT.created }} {{ formatVersionTag(questCreatedVersion, questCreatedVersionRaw) }}</span>
                        <span class="versionTag"
                            v-if="shouldShowUpdatedVersionTag(questCreatedVersion, questCreatedVersionRaw, questUpdatedVersion, questUpdatedVersionRaw)"
                            :title="questUpdatedVersionRaw">{{ UI_TEXT.updated }} {{ formatVersionTag(questUpdatedVersion, questUpdatedVersionRaw) }}</span>
                    </div>
                    <div v-else-if="route.query.isSubtitle" class="versionTags tagRow">
                        <span class="versionTag" :title="subtitleCreatedVersionRaw">{{ UI_TEXT.created }} {{ formatVersionTag(subtitleCreatedVersion, subtitleCreatedVersionRaw) }}</span>
                        <span class="versionTag"
                            v-if="shouldShowUpdatedVersionTag(subtitleCreatedVersion, subtitleCreatedVersionRaw, subtitleUpdatedVersion, subtitleUpdatedVersionRaw)"
                            :title="subtitleUpdatedVersionRaw">{{ UI_TEXT.updated }} {{ formatVersionTag(subtitleUpdatedVersion, subtitleUpdatedVersionRaw) }}</span>
                    </div>
                </div>
                <RouterLink v-if="questLink" :to="questLink" class="questLink">{{ UI_TEXT.viewQuest }}</RouterLink>
            </div>
            <div class="detailActions">
                <PageLanguageSelect :languages="displayLanguages" @change="setPageLanguages" />
                <el-button @click="router.back()">{{ UI_TEXT.back }}</el-button>
            </div>
        </div>

        <div v-if="!isReadable && questDescription" class="questDescriptionBlock">
            <div class="questDescriptionLabel">任务描述</div>
            <StylizedText :text="questDescription" :keyword="keyword" />
        </div>

        <div v-if="!isReadable && questLongDescription" class="questDescriptionBlock">
            <div class="questDescriptionLabel">长简介</div>
            <StylizedText :text="questLongDescription" :keyword="keyword" />
        </div>

        <div v-if="isReadable" class="readableContent" :class="{ isPaired: displayLanguages.length === 4 }">
            <div v-for="langCode in displayLanguages" :key="langCode" class="readableBlock">
                <div class="readableHeader">
                    <h2>{{ global.languages[langCode] }}</h2>
                    <el-button
                        size="small"
                        class="copyReadableButton"
                        :icon="CopyDocument"
                        @click="copyReadableContent(langCode)"
                    >
                        {{ UI_TEXT.copy }}
                    </el-button>
                </div>
                <StylizedText :text="readableTranslates[langCode]" :keyword="keyword" :lang="langTag(langCode)" class="readableText" />
            </div>
        </div>

        <div v-else ref="dialogueArea" class="dialogueScroll">
            <div class="dialogueToolbar">
                <span v-if="totalCount > 0" class="resultCount">共 <strong>{{ totalCount }}</strong> 条对话<template v-if="totalPages > 1">，第 <strong>{{ currentPage }}</strong> / {{ totalPages }} 页</template></span>
                <label class="toolbarSwitch"><el-switch v-model="showDialogueVersions" />{{ UI_TEXT.showTextVersion }}</label>
                <label class="toolbarSwitch"><el-switch v-model="autoLoop" />{{ UI_TEXT.autoLoop }}</label>
                <label class="toolbarSwitch"><el-switch v-model="autoScroll" />{{ UI_TEXT.autoScroll }}</label>
            </div>
            <div v-if="playableLanguages.length > 0" class="playAllBar">
                <span class="filterLabel">{{ UI_TEXT.playAll }}</span>
                <el-button
                    v-for="langCode in playableLanguages"
                    :key="langCode"
                    size="small"
                    :icon="VideoPlay"
                    :aria-label="UI_TEXT.playAll + global.languages[langCode] + UI_TEXT.voice"
                    @click="playAllLangVoice(langCode)"
                >{{ global.languages[langCode] }}</el-button>
            </div>
            <div class="dialogueGroups" :class="{ isStacked }" :style="{ '--language-count': displayLanguages.length }">
                <div v-for="group in dialogueGroups" :key="group.talkId || 'single'" class="dialogueGroup">
                    <h2 v-if="group.talkId" class="dialogueGroupTitle">
                        <template v-if="group.rows[0]?.isWalkingDialogue">
                            {{ UI_TEXT.walkingDialogue }}
                            <span class="versionTag">{{ UI_TEXT.talkId }} {{ group.talkId }}（{{ UI_TEXT.inferredQuest }}）</span>
                        </template>
                        <template v-else>{{ group.stepTitle || `${UI_TEXT.talkId} ${group.talkId}` }}</template>
                    </h2>
                    <el-table :key="displayLanguages.join()" :data="group.rows" :row-class-name="tableRowClassName">
                        <el-table-column prop="talker" :label="UI_TEXT.speaker" :width="SPEAKER_COLUMN_WIDTH" class-name="speakerCell" />
                        <el-table-column v-if="showDialogueVersions" :label="UI_TEXT.version" :width="VERSION_COLUMN_WIDTH" class-name="versionCell">
                            <template #default="scope">
                                <div class="rowVersionTags">
                                    <span class="versionTag" :title="scope.row.createdVersionRaw || ''">{{ UI_TEXT.created }} {{ formatVersionTag(scope.row.createdVersion, scope.row.createdVersionRaw) }}</span>
                                    <span v-if="shouldShowUpdatedVersionTag(scope.row.createdVersion, scope.row.createdVersionRaw, scope.row.updatedVersion, scope.row.updatedVersionRaw)" class="versionTag" :title="scope.row.updatedVersionRaw || ''">{{ UI_TEXT.updated }} {{ formatVersionTag(scope.row.updatedVersion, scope.row.updatedVersionRaw) }}</span>
                                </div>
                            </template>
                        </el-table-column>
                        <template v-for="langCode in displayLanguages" :key="langCode">
                            <el-table-column width="40" class-name="voiceCell">
                                <template #default="scope">
                                    <span v-if="shouldShowVoiceButton(scope.row, langCode)">
                                        <PlayVoiceButton v-for="voice in scope.row.voicePaths"
                                                          :voice-path="voice" :lang-code="langCode"
                                                          size="small"
                                                          :disabled="!isVoiceAvailableForLang(scope.row, langCode)"
                                                          :disabled-tooltip="UI_TEXT.audioUnavailable"
                                                          :unavailable-message="UI_TEXT.audioMissing"
                                                          @on-voice-play="(url) =>{ onVoicePlay(url, scope.row.dialogueId)}"
                                                          :ref = "(el) => {registerVoicePlayButton(el, langCode, scope.row.dialogueId)}"
                                        />
                                    </span>
                                </template>
                            </el-table-column>
                            <el-table-column :label="global.languages[langCode]" min-width="240">
                                <template #default="scope">
                                    <div class="dialogueCell">
                                        <span v-if="isStacked && displayLanguages.length > 1" class="dialogueLanguage">{{ global.languages[langCode] }}</span>
                                        <StylizedText :text="scope.row.translates[langCode]" :keyword="keyword" :lang="langTag(langCode)" class="dialogueText" />
                                        <button
                                            v-if="isCopyableText(scope.row.translates[langCode])"
                                            type="button"
                                            class="iconButton copyDialogueButton"
                                            :title="UI_TEXT.copy"
                                            :aria-label="UI_TEXT.copy"
                                            @click="copyDialogueText(scope.row.translates[langCode])"
                                        ><i class="fi fi-rr-copy" aria-hidden="true"></i></button>
                                    </div>
                                </template>
                            </el-table-column>
                        </template>
                    </el-table>
                </div>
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
    </div>

    <div class="audioDock" v-show="showPlayer" v-if="!isReadable">
        <button type="button" class="iconButton audioDockClose" aria-label="收起播放器" @click="onHidePlayerButtonClicked">
            <el-icon>
                <Close />
            </el-icon>
        </button>

        <AudioPlayer
            ref="voicePlayer"
            :audio-list="audio"
            :is-loop="autoLoop"
            :progress-interval="25"
            theme-color="var(--el-color-primary)"
            :before-next="onBeforeNextAudio"
            @play="onPlay">
        </AudioPlayer>
    </div>

    <button type="button" class="audioDockToggle" aria-label="展开播放器" @click="onShowPlayerButtonClicked" v-show="!showPlayer && audio.length > 0" v-if="!isReadable">
        <i class="fi fi-sr-waveform-path" aria-hidden="true"></i>
    </button>

    <el-dialog
        v-model="voiceListLoadingInfo.showLoadingDialogue" :width="300"
        :show-close="false" :title="UI_TEXT.loadingVoices" :close-on-press-escape="false">
        <el-progress :percentage="voiceListLoadingInfo.percentage">
            {{voiceListLoadingInfo.current}} / {{voiceListLoadingInfo.total}}
        </el-progress>
    </el-dialog>
</template>

<style scoped>
.dialogueView {
    max-width: none;
}

.detailHero {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 16px 24px;
}

.detailActions {
    display: flex;
    flex: 0 0 auto;
    align-items: center;
    gap: 8px;
}

.detailActions .el-button {
    height: var(--control-height);
}

.detailHeroMain {
    display: flex;
    flex-direction: column;
    gap: 4px;
    min-width: 0;
}

.detailNote {
    color: var(--ink-3);
    font-size: 0.875rem;
    overflow-wrap: anywhere;
}

.detailMetaRow {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 12px;
}

.questLink {
    display: inline-flex;
    align-items: center;
    align-self: flex-start;
    min-height: 32px;
    color: var(--accent);
    font-size: 0.875rem;
    font-weight: 500;
    text-decoration: none;
}

.questLink:hover {
    text-decoration: underline;
    text-underline-offset: 4px;
}

.questDescriptionBlock {
    max-width: 48em;
    color: var(--ink-2);
    line-height: 1.75;
}

.questDescriptionLabel {
    color: var(--ink);
    font-size: 0.875rem;
    font-weight: 600;
}

/* 阅读物：多语言并排对照 */
.readableContent {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 340px), 1fr));
    overflow: hidden;
    border: 1px solid var(--line);
    border-radius: var(--radius-panel);
    background: var(--surface);
}

/* 四种语言排成两行两列，避免三加一 */
.readableContent.isPaired {
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 440px), 1fr));
}

.readableBlock {
    min-width: 0;
    padding: 14px 24px 28px;
    box-shadow: -1px 0 0 var(--line), 0 -1px 0 var(--line);
}

.readableHeader {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    margin-bottom: 10px;
}

.readableHeader h2 {
    color: var(--ink-3);
    font-size: 0.8125rem;
    font-weight: 400;
}

.readableText {
    max-width: 40em;
    font-size: 1.0625rem;
    line-height: 1.9;
    overflow-wrap: anywhere;
}

.dialogueScroll {
    width: 100%;
    min-width: 0;
}

.dialogueToolbar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 24px;
    margin-bottom: 16px;
}

.dialogueToolbar .resultCount {
    margin-right: auto;
}

.toolbarSwitch {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    color: var(--ink-2);
    font-size: 0.875rem;
    cursor: pointer;
}

.dialogueGroups {
    display: flex;
    flex-direction: column;
    gap: 28px;
}

.dialogueGroupTitle {
    margin-bottom: 10px;
    font-size: 1.0625rem;
    font-weight: 600;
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

.playAllBar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
    margin-bottom: 16px;
}

.playAllBar .el-button {
    margin-left: 0;
}

.dialogueLanguage {
    flex: 0 0 6.5em;
    padding-top: 6px;
    color: var(--ink-3);
    font-size: 0.8125rem;
}

.rowVersionTags {
    display: flex;
    flex-direction: column;
    padding: 3px 0;
}

:deep(.el-table__cell) {
    vertical-align: top;
}

:deep(.el-table .cell) {
    word-break: normal;
    overflow-wrap: anywhere;
}

:deep(.voiceCell .cell) {
    padding: 3px 0 0 8px;
    text-overflow: clip;
}

:deep(th.voiceCell .cell) {
    padding-top: 0;
}

:deep(.speakerCell .cell) {
    padding-top: 4px;
    font-weight: 600;
}

:deep(th.speakerCell .cell) {
    padding-top: 0;
    font-weight: 500;
}

/* 金色标出当前位置：搜索命中的一行与正在播放的一行 */
:deep(.selectedHashDialogue),
:deep(.playingDialogue) {
    --el-table-tr-bg-color: var(--mark-soft);
    --el-table-row-hover-bg-color: var(--mark-soft);
}

:deep(.playingDialogue > td:first-child) {
    box-shadow: inset 4px 0 0 var(--gold);
}

/* 并排放不下时：左侧说话人，右侧每种语言一行 */
.isStacked :deep(.el-table),
.isStacked :deep(.el-scrollbar__view),
.isStacked :deep(table),
.isStacked :deep(tbody) {
    display: block !important;
    width: 100% !important;
}

.isStacked :deep(colgroup),
.isStacked :deep(.el-table__header-wrapper) {
    display: none;
}

.isStacked :deep(tr) {
    display: grid;
    grid-template-columns: 116px 40px minmax(0, 1fr);
    padding: 8px 0;
    border-bottom: 1px solid var(--line);
}

.isStacked :deep(tbody tr:last-child) {
    border-bottom: 0;
}

.isStacked :deep(.el-table__cell) {
    display: block;
    padding: 2px 0;
    border-bottom: 0;
}

.isStacked :deep(td.speakerCell) {
    grid-row: 1 / span calc(var(--language-count) + 1);
}

.isStacked :deep(td.versionCell) {
    grid-column: 2 / -1;
}

.isStacked .rowVersionTags {
    flex-direction: row;
    gap: 12px;
    padding: 0;
}

.isStacked .dialogueText {
    flex: 1;
    max-width: 52em;
}

.isStacked .copyDialogueButton {
    margin-left: auto;
}

@media (max-width: 860px) {
    .detailHero {
        flex-direction: column;
    }
}

@media (max-width: 680px) {
    .detailActions {
        width: 100%;
    }

    .detailActions .pageLanguageSelect {
        flex: 1 1 0;
        min-width: 0;
    }

    .isStacked :deep(tr) {
        grid-template-columns: 40px minmax(0, 1fr);
    }

    .isStacked :deep(td.speakerCell),
    .isStacked :deep(td.versionCell) {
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

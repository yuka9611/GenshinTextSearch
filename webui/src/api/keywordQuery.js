import request from "@/utils/request";
import axios from "axios";
import { withCache } from "@/utils/requestCache";
import { apiUrl } from "@/utils/apiUrl";

const queryByKeyword = (
    keyword,
    langCode,
    speaker,
    page = 1,
    pageSize = 50,
    voiceFilter = "all",
    createdVersion = "",
    updatedVersion = "",
    sourceType = "",
    requestOptions = {},
) => {
    const { entryStatus, removedVersion, ...axiosOptions } = requestOptions;
    return request.post("/api/keywordQuery", {
        keyword: keyword,
        langCode: langCode,
        speaker: speaker,
        page: page,
        pageSize: pageSize,
        voiceFilter: voiceFilter,
        createdVersion: createdVersion,
        updatedVersion: updatedVersion,
        sourceType: sourceType,
        entryStatus: entryStatus || "current",
        removedVersion: removedVersion || "",
    }, axiosOptions);
};

/**
 *
 * @param voicePath
 * @param langCode
 * @return {Promise<ArrayBuffer|null>}
 */
const getVoiceOver = async (voicePath, langCode) => {
    const voiceOverUrl = apiUrl("/api/getVoiceOver");

    const ans = await axios.post(voiceOverUrl, {
        voicePath: voicePath,
        langCode: parseInt(langCode)
    }, {
        responseType: "arraybuffer",
    });

    if (ans.headers?.error === "True") {
        return null;
    }

    if (!ans.data || ans.data.byteLength === 0) {
        return null;
    }

    return ans.data;
};

const getTalkFromHash = withCache((textHash, searchLang, page = null, pageSize = 200) => {
    return request.post("/api/getTalkFromHash", {
        "textHash": textHash,
        "searchLang": searchLang,
        "page": page,
        "pageSize": pageSize,
    });
});

const getDialogueGroup = withCache((talkId, coopQuestId, dialogueIdFallback, searchLang, page = 1, pageSize = 200) => {
    return request.post("/api/getDialogueGroup", {
        talkId: talkId,
        coopQuestId: coopQuestId,
        dialogueIdFallback: dialogueIdFallback,
        searchLang: searchLang,
        page: page,
        pageSize: pageSize,
    });
});

const getSubtitleContext = withCache((fileName, subtitleId, searchLang) => {
    return request.post("/api/getSubtitleContext", {
        "fileName": fileName,
        "subtitleId": subtitleId,
        "searchLang": searchLang
    });
});

const searchByName = (
    keyword,
    langCode,
    createdVersion = "",
    updatedVersion = "",
    questSourceType = "",
    speakerKeyword = "",
    readableCategory = "",
    entryStatus = "current",
    removedVersion = "",
    nameMode = "all",
) => {
    return request.post("/api/nameSearch", {
        keyword: keyword,
        langCode: langCode,
        createdVersion: createdVersion,
        updatedVersion: updatedVersion,
        questSourceType: questSourceType,
        speakerKeyword: speakerKeyword,
        readableCategory: readableCategory,
        entryStatus: entryStatus,
        removedVersion: removedVersion,
        nameMode: nameMode,
    });
};

const searchNpcDialogues = (keyword, langCode, npcCreatedVersion = "", npcUpdatedVersion = "", entryStatus = "current", removedVersion = "") => {
    return request.post("/api/npcDialogueSearch", {
        keyword: keyword,
        langCode: langCode,
        npcCreatedVersion: npcCreatedVersion,
        npcUpdatedVersion: npcUpdatedVersion,
        entryStatus: entryStatus,
        removedVersion: removedVersion,
    });
};

const getNpcDialogues = (npcIds, searchLang, dialogueCreatedVersion = "", dialogueUpdatedVersion = "", page = 1, pageSize = 20, entryStatus = "current", removedVersion = "", npcName = "", npcEntryStatus = "current", npcRemovedVersion = "") => {
    return request.post("/api/npcDialogues", {
        npcIds: npcIds,
        searchLang: searchLang,
        dialogueCreatedVersion: dialogueCreatedVersion,
        dialogueUpdatedVersion: dialogueUpdatedVersion,
        page: page,
        pageSize: pageSize,
        entryStatus: entryStatus,
        removedVersion: removedVersion,
        npcName: npcName,
        npcEntryStatus: npcEntryStatus,
        npcRemovedVersion: npcRemovedVersion,
    });
};

const searchAvatar = (keyword, langCode) => {
    return request.post("/api/avatarSearch", {
        keyword: keyword,
        langCode: langCode
    });
};

const getAvatarVoices = withCache((avatarId, searchLang, entryStatus = "current", removedVersion = "", createdVersion = "", updatedVersion = "") => {
    return request.post("/api/avatarVoice", {
        avatarId: avatarId,
        searchLang: searchLang,
        entryStatus,
        removedVersion,
        createdVersion,
        updatedVersion,
    });
});

const searchAvatarVoices = (titleKeyword, createdVersion, updatedVersion, searchLang, avatarIds, entryStatus = "current", removedVersion = "", avatarKeyword = "") => {
    return request.post("/api/avatarVoiceSearch", {
        titleKeyword: titleKeyword,
        createdVersion: createdVersion,
        updatedVersion: updatedVersion,
        searchLang: searchLang,
        avatarIds,
        avatarKeyword,
        entryStatus,
        removedVersion,
    });
};

const getAvatarStories = withCache((avatarId, searchLang, entryStatus = "current", removedVersion = "", createdVersion = "", updatedVersion = "") => {
    return request.post("/api/avatarStory", {
        avatarId: avatarId,
        searchLang: searchLang,
        entryStatus,
        removedVersion,
        createdVersion,
        updatedVersion,
    });
});

const searchAvatarStories = (titleKeyword, createdVersion, updatedVersion, searchLang, avatarIds, entryStatus = "current", removedVersion = "", avatarKeyword = "") => {
    return request.post("/api/avatarStorySearch", {
        titleKeyword: titleKeyword,
        createdVersion: createdVersion,
        updatedVersion: updatedVersion,
        searchLang: searchLang,
        avatarIds,
        avatarKeyword,
        entryStatus,
        removedVersion,
    });
};

const getReadableContent = withCache((readableId, fileName, searchLang) => {
    return request.post("/api/getReadableContent", {
        readableId: readableId,
        fileName: fileName,
        searchLang: searchLang
    });
});

const getQuestDialogues = withCache((questId, searchLang, page = 1, pageSize = 200) => {
    return request.post("/api/getQuestDialogues", {
        questId: questId,
        searchLang: searchLang,
        page: page,
        pageSize: pageSize
    });
});

const getEntityTexts = withCache((sourceTypeCode, entityId, searchLang) => {
    return request.post("/api/getEntityTexts", {
        sourceTypeCode: sourceTypeCode,
        entityId: entityId,
        searchLang: searchLang,
    });
});

const getTextEntitySources = withCache((textHash, searchLang) => {
    return request.post("/api/getTextEntitySources", {
        textHash: textHash,
        searchLang: searchLang,
    });
});

const catalogSearch = (keyword, langCode, sourceTypeCode, subCategory, page = 1, pageSize = 50, createdVersion = "", updatedVersion = "", entryStatus = "current", removedVersion = "") => {
    return request.post("/api/catalogSearch", {
        keyword: keyword,
        langCode: langCode,
        sourceTypeCode: sourceTypeCode,
        subCategory: subCategory,
        page: page,
        pageSize: pageSize,
        createdVersion: createdVersion,
        updatedVersion: updatedVersion,
        entryStatus: entryStatus,
        removedVersion: removedVersion,
    }, { timeout: 30000 });
};

const getCatalogMeta = () => {
    return request.get("/api/catalogMeta");
};

const getEntryHistoryMeta = () => request.get("/api/entryHistoryMeta");

const getEntryHistory = (entryHistoryId, langCode, page = 1, pageSize = 20) => {
    return request.post("/api/entryHistory", {
        entryHistoryId,
        langCode,
        page,
        pageSize,
    });
};

export default {
    queryByKeyword,
    getVoiceOver,
    getTalkFromHash,
    getDialogueGroup,
    getSubtitleContext,
    searchByName,
    searchNpcDialogues,
    getNpcDialogues,
    searchAvatar,
    getAvatarVoices,
    searchAvatarVoices,
    getAvatarStories,
    searchAvatarStories,
    getReadableContent,
    getQuestDialogues,
    getEntityTexts,
    getTextEntitySources,
    catalogSearch,
    getCatalogMeta,
    getEntryHistoryMeta,
    getEntryHistory,
};

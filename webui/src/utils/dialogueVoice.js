export const isVoiceAvailableForLang = (entry, langCode) => {
    const availableVoiceLangs = entry?.availableVoiceLangs || []
    return entry?.voicePaths?.length > 0 && availableVoiceLangs.includes(Number(langCode))
}

// 所有语言都没有语音文件时，仍显示不可用的按钮
export const shouldShowVoiceButton = (entry, langCode) => {
    if (!entry?.voicePaths?.length) return false
    return isVoiceAvailableForLang(entry, langCode) || !(entry?.availableVoiceLangs?.length > 0)
}

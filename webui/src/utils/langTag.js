// 语言代码 → BCP 47 标签。标在译文上，让中日韩文本各自使用正确的字形。
const LANG_TAGS = Object.freeze({
    1: 'zh-Hans',
    2: 'zh-Hant',
    3: 'de',
    4: 'en',
    5: 'es',
    6: 'fr',
    7: 'id',
    8: 'it',
    9: 'ja',
    10: 'ko',
    11: 'pt',
    12: 'ru',
    13: 'th',
    14: 'tr',
    15: 'vi',
})

export const langTag = (code) => LANG_TAGS[Number(code)]

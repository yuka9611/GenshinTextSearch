<script setup>
import * as textStyleParser from '@/assets/textStyleParse'
import { findHighlightRanges } from '@/utils/searchTerms'
import {onMounted, ref, watch} from "vue";

const props = defineProps(['text', 'keyword'])

/**
 *
 * @type {Ref<HTMLDivElement>}
 */
const textWrapper = ref(null)

const getLines = (translate) => {
    if (!translate) {
        return []
    }
    const normalized = translate.replace(/\\n/g, "\n")
    return normalized.split(/\r?\n/)
}

/**
 * 根据传入的myDomElement构造一个一层的container Dom元素
 * @param myDomElement{textStyleParser.MyDomElement} 正在处理的myDomElement
 * @return HTMLSpanElement
 */
const createElementByMyElement = (myDomElement) => {
    let container = document.createElement('span')
    if (myDomElement.tagName === ''){

    } else if(myDomElement.tagName === 'color'){
        // 避免与背景色相近的颜色看不见
        const hex = myDomElement.tagValue.toLowerCase()
        const isDark = document.documentElement.getAttribute('data-theme') === 'dark'
        const skip = isDark
            ? hex.startsWith('#000000') || hex.startsWith('#0a') || hex.startsWith('#0b') || hex.startsWith('#0c')
            : hex.startsWith('#ffffff') || hex.startsWith('#fefefe') || hex.startsWith('#fdfdfd')
        if (!skip) {
            // 实际颜色由 main.css 的 .gameColor 按主题调整对比度
            container.classList.add('gameColor')
            container.style.setProperty('--game-color', myDomElement.tagValue)
        }
    }else if(myDomElement.tagName === 'i'){
        container.style.fontStyle = 'italic'
    }else{
        console.log(`unknown tag name ${myDomElement.tagName}`)
    }
    return container
}

/**
 * 返回一个span dom
 * @param myDomElement{textStyleParser.MyDomElement} 正在处理的myDomElement
 * @param lineHtmlElements {HTMLParagraphElement[]} 所有的p元素，一开始得有一个在里面
 * @param containerStack {HTMLElement[]} container dom元素的栈，一开始是初始的p元素，会把最后一个元素作为容器元素
 * @param currentLabelStack {textStyleParser.MyDomElement[]} 当前样式栈
 */

const myDomElementIterate = (myDomElement, lineHtmlElements, containerStack, currentLabelStack) => {
    let container = containerStack[containerStack.length - 1]
    if(myDomElement.tagName !== 'root')
        currentLabelStack.push(myDomElement)

    for(let child of myDomElement.children){
        if(typeof child === 'string'){
            let lines = getLines(child)

            for(let i = 0; i < lines.length; ++i) {
                let line = lines[i];
                // 遇到换行，要复制一颗格式树，即要修改containerStack的所有内容
                if(i > 0) {
                    let newP = document.createElement('p')
                    lineHtmlElements.push(newP)
                    containerStack[0] = newP

                    /**
                     * @type {HTMLSpanElement}
                     */
                    let newContainer = undefined
                    let j = 1
                    for(let curDomElement of currentLabelStack){
                        if(newContainer) {
                            let nowContainer = createElementByMyElement(curDomElement)
                            newContainer.append(nowContainer)
                            newContainer = nowContainer
                            container = nowContainer
                        } else {
                            newContainer = createElementByMyElement(curDomElement)
                            container = newContainer
                            newP.append(newContainer)
                        }
                        containerStack[j] = newContainer
                        ++j;
                    }

                }

                if(line.trim().length === 0) {
                    container.append(document.createElement('br'))
                    continue
                }

                // 高亮搜索关键字
                if(props.keyword){
                    const ranges = findHighlightRanges(line, props.keyword)
                    if (ranges.length === 0){
                        container.append(line)
                    }else{
                        let j = 0
                        for(const [start, end] of ranges){
                            if(j >= line.length)
                                break
                            if(start > j){
                                container.append(line.substring(j, start))
                            }
                            let keywordContainer = document.createElement('span')
                            keywordContainer.append(line.substring(start, end))
                            keywordContainer.classList.add("keywordSpan")
                            container.append(keywordContainer)
                            j = end
                        }
                        if(j < line.length){
                            container.append(line.substring(j))
                        }
                    }
                } else {
                    container.append(line)
                }
            }


        }else{
            let childContainer = createElementByMyElement(child)
            containerStack.push(childContainer)
            container.append(childContainer)
            myDomElementIterate(child, lineHtmlElements, containerStack, currentLabelStack)
        }
    }
    currentLabelStack.pop()
    containerStack.pop()

}

const regenerateWrapperDom = (text) => {
    while(textWrapper.value.lastChild){
        textWrapper.value.removeChild(textWrapper.value.lastChild)
    }

    if (!text || text.length === 0) {
        // 如果文本为空，显示一个空行
        let p = document.createElement('p')
        p.textContent = ""
        textWrapper.value.append(p)
        return
    }

    let result = new textStyleParser.MyDomElement();
    try {
        result.children = textStyleParser.parse(text)
    } catch (_) {
        // 截断的预览可能只剩半个样式标签；去掉标签按纯文本显示，避免中断整页渲染
        result.children = [text.replace(/<\/?(?:color|i)\b[^<>]*(?:>|$)/gi, '')]
    }
    result.tagName = 'root'
    let p = document.createElement('p')
    let lineElements = [p]
    let containerElements = [p]
    let currentLabelStack = []
    myDomElementIterate(result, lineElements, containerElements, currentLabelStack)
    for(let element of lineElements)
        textWrapper.value.append(element)


}

watch(props, (newProp)=> {
    regenerateWrapperDom(props.text)
})
onMounted(()=>{
    regenerateWrapperDom(props.text)
})


</script>

<template>
<div ref="textWrapper" class="textWrapper">

</div>
</template>

<style scoped>
.textWrapper {
    word-break: normal;
}
</style>

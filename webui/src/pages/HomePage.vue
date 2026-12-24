<script setup>

import router from "@/router";
import { nextTick, onMounted, ref, watch, computed } from "vue";
import global from "@/global/global";
import { toggleTheme, getTheme } from "@/assets/changeTheme";
import useLanguage from "@/composables/useLanguage";
import AccountMenu from "@/components/AccountMenu.vue";

const searchNav = [
    { title: "文本", icon: "fi-rr-search", path: "/" },
    { title: "任务与阅读物", icon: "fi-rr-book", path: "/name-search" },
    { title: "NPC 对话", icon: "fi-rr-comment", path: "/npc-dialogue-search" },
    { title: "角色语音", icon: "fi-rr-volume", path: "/voice-search" },
    { title: "角色故事", icon: "fi-rr-book-open-cover", path: "/story-search" },
    { title: "图鉴", icon: "fi-rr-apps", path: "/catalog-search" },
]
const personalNav = [
    { title: "搜索记录", icon: "fi-rr-time-past", path: "/history" },
    { title: "设置", icon: "fi-rr-settings", path: "/settings" },
]

const isDark = ref(getTheme() === 'dark')
const onToggleTheme = () => {
    const next = toggleTheme()
    isDark.value = next === 'dark'
    global.theme = next
}

const bottomNavTabs = [
    searchNav[0],
    { ...searchNav[1], title: "任务" },
    { ...searchNav[2], title: "NPC" },
    { ...searchNav[3], title: "语音" },
    { title: "更多", icon: "fi-rr-menu-dots", path: "__more__" },
]
const moreMenuItems = [searchNav[4], searchNav[5], ...personalNav]
const moreMenuVisible = ref(false)

const activePath = computed(() => {
    const seg = "/" + (router.currentRoute.value.path.split("/")[1] || "")
    const resolved = seg === "/" ? "/" : seg
    return resolved
})

const isMoreActive = computed(() => moreMenuItems.some((item) => item.path === activePath.value))

const onBottomNavClick = (tab) => {
    if (tab.path === '__more__') {
        moreMenuVisible.value = !moreMenuVisible.value
    } else {
        moreMenuVisible.value = false
        router.push(tab.path)
    }
}

const onMoreItemClick = (item) => {
    moreMenuVisible.value = false
    router.push(item.path)
}

let contentDom = undefined;
const loaded = ref(false)
const initError = ref("")
const { loadLanguages } = useLanguage()
const scrollPositions = new Map()
const detailOriginRouteKey = ref(null)
const detailRouteNames = new Set(["talkView", "entityView"])

const getContentDom = () => {
    if (contentDom && document.body.contains(contentDom)) {
        return contentDom
    }
    contentDom = document.querySelector(".content")
    return contentDom
}

const waitForContentPaint = async () => {
    await nextTick()
    await new Promise((resolve) => requestAnimationFrame(resolve))
}

const getInitErrorMessage = (error) => {
    const message = error?.response?.data?.msg
    if (message) {
        return message
    }
    if (error?.message) {
        return error.message
    }
    return "Failed to load application data."
}

onMounted(async () => {
    contentDom = document.querySelector(".content")

    try {
        await loadLanguages()
    } catch (error) {
        initError.value = getInitErrorMessage(error)
        if (error?.defaultHandler) {
            error.defaultHandler()
        } else {
            console.error("failed to initialize home page", error)
        }
    } finally {
        loaded.value = true
    }
})

watch(router.currentRoute, async (to, from) => {
    const currentContent = getContentDom()
    if (from?.fullPath && currentContent) {
        scrollPositions.set(from.fullPath, currentContent.scrollTop)
    }

    if (!detailRouteNames.has(String(from?.name || "")) && detailRouteNames.has(String(to?.name || ""))) {
        detailOriginRouteKey.value = from?.fullPath || null
    }

    await waitForContentPaint()

    const nextContent = getContentDom()
    if (!nextContent) {
        detailOriginRouteKey.value = detailRouteNames.has(String(from?.name || "")) ? null : detailOriginRouteKey.value
        return
    }

    if (detailRouteNames.has(String(from?.name || ""))) {
        const shouldRestoreScroll = !!detailOriginRouteKey.value && to?.fullPath === detailOriginRouteKey.value
        if (shouldRestoreScroll) {
            const savedTop = scrollPositions.get(to.fullPath) ?? 0
            nextContent.scrollTo({ left: 0, top: savedTop, behavior: "auto" })
        } else {
            nextContent.scrollTo({ left: 0, top: 0, behavior: "auto" })
        }
        detailOriginRouteKey.value = null
        return
    }

    nextContent.scrollTo({ left: 0, top: 0, behavior: "auto" })
})

</script>

<template>
    <div class="appShell" @click="moreMenuVisible = false">
        <header class="rail">
            <router-link to="/" class="brand" aria-label="原神文本搜索">
                <span class="brandMark" aria-hidden="true">文</span>
                <span class="brandName">原神文本搜索</span>
            </router-link>

            <nav class="railNav" aria-label="主导航">
                <router-link
                    v-for="item in searchNav"
                    :key="item.path"
                    :to="item.path"
                    class="railItem"
                    :class="{ active: activePath === item.path }"
                    :aria-current="activePath === item.path ? 'page' : undefined"
                    :title="item.title"
                >
                    <i class="fi" :class="item.icon" aria-hidden="true"></i>
                    <span class="railLabel">{{ item.title }}</span>
                </router-link>
                <hr class="railDivider" />
                <router-link
                    v-for="item in personalNav"
                    :key="item.path"
                    :to="item.path"
                    class="railItem"
                    :class="{ active: activePath === item.path }"
                    :aria-current="activePath === item.path ? 'page' : undefined"
                    :title="item.title"
                >
                    <i class="fi" :class="item.icon" aria-hidden="true"></i>
                    <span class="railLabel">{{ item.title }}</span>
                </router-link>
            </nav>

            <div class="railFoot">
                <AccountMenu />
                <button
                    type="button"
                    class="themeToggleBtn"
                    :title="isDark ? '切换至浅色模式' : '切换至深色模式'"
                    :aria-label="isDark ? '切换至浅色模式' : '切换至深色模式'"
                    @click="onToggleTheme"
                >
                    <i class="fi" :class="isDark ? 'fi-rr-sun' : 'fi-rr-moon'" aria-hidden="true"></i>
                </button>
            </div>
        </header>

        <main class="content">
            <div v-if="loaded && initError" class="initError" role="alert">
                {{ initError }}
            </div>
            <router-view v-slot="{ Component }" v-else-if="loaded">
                <keep-alive>
                    <component :is="Component" />
                </keep-alive>
            </router-view>
        </main>

        <nav class="bottomNav" aria-label="主导航" @click.stop>
            <button
                v-for="tab in bottomNavTabs"
                :key="tab.path"
                type="button"
                class="bottomNavItem"
                :class="{ active: tab.path === '__more__' ? isMoreActive : activePath === tab.path }"
                :aria-expanded="tab.path === '__more__' ? moreMenuVisible : undefined"
                @click="onBottomNavClick(tab)"
            >
                <i class="fi" :class="tab.icon" aria-hidden="true"></i>
                <span>{{ tab.title }}</span>
            </button>
            <Transition name="moreMenu">
                <div v-if="moreMenuVisible" class="morePopup">
                    <button
                        v-for="item in moreMenuItems"
                        :key="item.path"
                        type="button"
                        class="morePopupItem"
                        :class="{ active: activePath === item.path }"
                        @click="onMoreItemClick(item)"
                    >
                        <i class="fi" :class="item.icon" aria-hidden="true"></i>
                        <span>{{ item.title }}</span>
                    </button>
                </div>
            </Transition>
        </nav>
    </div>
</template>

<style scoped>
.appShell {
    display: flex;
    height: 100%;
    min-width: 0;
}

.rail {
    flex: 0 0 var(--rail-width);
    width: var(--rail-width);
    display: flex;
    flex-direction: column;
    gap: 20px;
    padding: 24px 12px 14px;
    overflow-y: auto;
    background: var(--rail);
    color: var(--rail-ink-2);
}

.rail :focus-visible {
    outline-color: var(--gold);
}

.brand {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 0 6px;
    border-radius: var(--radius-control);
    color: var(--rail-ink);
    text-decoration: none;
}

.brandMark {
    flex: 0 0 auto;
    display: grid;
    place-items: center;
    width: 30px;
    height: 30px;
    border-radius: 5px;
    background: var(--gold);
    color: #2a3349;
    font-size: 17px;
    font-weight: 700;
    line-height: 1;
}

.brandName {
    font-size: 1rem;
    font-weight: 650;
    white-space: nowrap;
}

.railNav {
    flex: 1 0 auto;
    display: flex;
    flex-direction: column;
    gap: 2px;
}

.railItem {
    display: flex;
    align-items: center;
    gap: 12px;
    min-height: 40px;
    padding: 0 12px;
    border-radius: var(--radius-control);
    font-size: 0.9375rem;
    text-decoration: none;
    white-space: nowrap;
    transition: background-color 0.15s ease, color 0.15s ease;
}

.railItem .fi {
    display: inline-flex;
    font-size: 16px;
    line-height: 1;
}

.railItem:hover {
    color: var(--rail-ink);
    background: color-mix(in srgb, var(--rail-raised) 55%, transparent);
}

.railItem.active {
    color: var(--rail-ink);
    background: var(--rail-raised);
    font-weight: 600;
}

.railItem.active .fi {
    color: var(--gold);
}

.railDivider {
    height: 1px;
    margin: 10px 12px;
    background: var(--rail-raised);
}

.railFoot {
    display: flex;
    align-items: center;
    gap: 4px;
}

.themeToggleBtn {
    flex: 0 0 auto;
    width: 38px;
    height: 38px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    border-radius: var(--radius-control);
    color: var(--rail-ink-2);
    font-size: 16px;
    line-height: 1;
}

.themeToggleBtn .fi {
    display: inline-flex;
}

.themeToggleBtn:hover {
    background: var(--rail-raised);
    color: var(--rail-ink);
}

.content {
    flex: 1 1 0;
    min-width: 0;
    padding: 0 var(--content-gutter) 32px;
    overflow-x: hidden;
    overflow-y: auto;
    scrollbar-gutter: stable;
}

.initError {
    margin-top: 28px;
    padding: 14px 16px;
    border: 1px solid var(--danger);
    border-radius: var(--radius-panel);
    background: var(--surface);
    color: var(--danger);
}

.bottomNav {
    display: none;
}

/* 图标栏 */
@media (max-width: 860px) and (min-width: 681px) {
    .rail {
        padding: 20px 8px 12px;
    }

    .brand {
        justify-content: center;
        padding: 0;
    }

    .brandName,
    .railLabel {
        display: none;
    }

    .railItem {
        justify-content: center;
        min-height: 44px;
        padding: 0;
    }

    .railItem .fi {
        font-size: 18px;
    }

    .railDivider {
        margin: 8px;
    }

    .railFoot {
        flex-direction: column;
    }
}

/* 手机：侧栏变为顶栏，导航移到底部 */
@media (max-width: 680px) {
    .appShell {
        flex-direction: column;
    }

    .rail {
        flex: 0 0 auto;
        flex-direction: row;
        align-items: center;
        justify-content: space-between;
        width: 100%;
        padding: 8px 10px 8px 8px;
        overflow: visible;
    }

    .brandMark {
        width: 28px;
        height: 28px;
    }

    .railNav {
        display: none;
    }

    .content {
        padding-bottom: 20px;
        scrollbar-gutter: auto;
    }

    .bottomNav {
        position: relative;
        z-index: 200;
        flex: 0 0 var(--bottom-nav-height);
        display: flex;
        padding-bottom: env(safe-area-inset-bottom, 0px);
        border-top: 1px solid var(--line-strong);
        background: var(--surface);
    }

    .bottomNavItem {
        flex: 1 1 0;
        display: flex;
        flex-direction: column;
        align-items: center;
        justify-content: center;
        gap: 4px;
        color: var(--ink-3);
        font-size: 0.6875rem;
        line-height: 1.2;
        -webkit-tap-highlight-color: transparent;
    }

    .bottomNavItem .fi {
        display: inline-flex;
        font-size: 18px;
        line-height: 1;
    }

    .bottomNavItem.active {
        color: var(--accent);
        font-weight: 600;
    }

    .morePopup {
        position: absolute;
        right: 8px;
        bottom: calc(100% + 8px);
        min-width: 184px;
        padding: 6px;
        border: 1px solid var(--line-strong);
        border-radius: var(--radius-panel);
        background: var(--surface);
        box-shadow: var(--float-shadow);
    }

    .morePopupItem {
        display: flex;
        align-items: center;
        gap: 12px;
        width: 100%;
        min-height: 44px;
        padding: 0 12px;
        border-radius: var(--radius-control);
        color: var(--ink-2);
        font-size: 0.9375rem;
    }

    .morePopupItem .fi {
        display: inline-flex;
    }

    .morePopupItem.active {
        background: var(--accent-soft);
        color: var(--accent);
        font-weight: 600;
    }
}

.moreMenu-enter-active,
.moreMenu-leave-active {
    transition: opacity 0.15s ease, transform 0.15s ease;
}

.moreMenu-enter-from,
.moreMenu-leave-to {
    opacity: 0;
    transform: translateY(6px);
}
</style>

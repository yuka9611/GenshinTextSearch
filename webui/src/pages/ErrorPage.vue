<script setup>
import router from "@/router";

const goHome = () => {
    router.push("/")
}
</script>

<template>
    <main class="errorPage">
        <h1>没有这个页面</h1>
        <p>地址可能输错了，或者页面已经改名。</p>
        <el-button type="primary" size="large" @click="goHome">去搜索文本</el-button>
    </main>
</template>

<style scoped>
.errorPage {
    height: 100%;
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    justify-content: center;
    padding: 24px clamp(24px, 12vw, 200px) 12vh;
}

.errorPage h1 {
    font-size: clamp(2rem, 6vw, 3.25rem);
    font-weight: 650;
    line-height: 1.25;
}

.errorPage p {
    margin: 8px 0 24px;
    color: var(--ink-2);
}
</style>

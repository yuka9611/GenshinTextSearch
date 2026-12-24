<template>
  <el-popover placement="top-start" :width="300" trigger="click" popper-class="accountPopover">
    <template #reference>
      <button type="button" class="accountButton" :title="accountTitle" :aria-label="accountLabel">
        <img v-if="avatarUrl" :src="avatarUrl" alt="" class="accountAvatar" referrerpolicy="no-referrer" />
        <i v-else class="fi fi-rr-user"></i>
        <span class="accountLabel">{{ accountLabel }}</span>
      </button>
    </template>

    <div v-if="isSignedIn" class="accountPanel">
      <div class="accountIdentity">
        <img v-if="avatarUrl" :src="avatarUrl" alt="" class="accountPanelAvatar" referrerpolicy="no-referrer" />
        <span v-else class="accountPanelAvatar accountPanelAvatar--fallback">
          <i class="fi fi-rr-user"></i>
        </span>
        <div>
          <div class="accountName">{{ displayName }}</div>
          <div class="accountHint">偏好与搜索记录正在同步</div>
        </div>
      </div>
      <el-button class="accountAction" @click="goToHistory">查看搜索记录</el-button>
      <el-button class="accountAction" text @click="handleSignOut">退出登录</el-button>
    </div>

    <div v-else class="accountPanel">
      <div class="accountIntro">
        <strong>访客模式</strong>
        <span>当前记录保存在本机。登录后可跨设备同步偏好与搜索记录。</span>
      </div>
      <el-button
        v-if="providers.includes('github')"
        class="accountAction providerButton"
        @click="handleProvider('github')"
      >
        <span class="providerButtonContent">
          <i class="fi fi-brands-github" aria-hidden="true"></i>
          <span>使用 GitHub 登录</span>
        </span>
      </el-button>
      <el-button
        v-if="providers.includes('google')"
        class="accountAction providerButton"
        @click="handleProvider('google')"
      >
        <span class="providerButtonContent">
          <span class="googleMark" aria-hidden="true">G</span>
          <span>使用 Google 登录</span>
        </span>
      </el-button>
      <p v-if="!isConfigured" class="accountWarning">账号同步服务尚未配置。</p>
      <p v-else-if="!providers.length" class="accountWarning">GitHub / Google 登录方式正在配置中。</p>
    </div>
  </el-popover>
</template>

<script setup>
import { computed } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { useAccount } from '@/composables/useAccount'

const router = useRouter()
const {
  isConfigured,
  isSignedIn,
  displayName,
  avatarUrl,
  providers,
  signInWithProvider,
  signOut,
} = useAccount()

const accountLabel = computed(() => isSignedIn.value ? displayName.value : '访客模式')
const accountTitle = computed(() => isSignedIn.value ? '账号与同步状态' : '登录后同步偏好与搜索记录')

const handleProvider = async (provider) => {
  try {
    await signInWithProvider(provider)
  } catch (error) {
    ElMessage.error(error?.message || '登录失败')
  }
}

const handleSignOut = async () => {
  try {
    await signOut()
    ElMessage.success('已退出登录')
  } catch (error) {
    ElMessage.error(error?.message || '退出失败')
  }
}

const goToHistory = () => router.push('/history')
</script>

<style scoped>
.accountButton {
  flex: 1 1 0;
  min-width: 0;
  height: 38px;
  padding: 0 10px;
  border-radius: var(--radius-control);
  color: var(--rail-ink-2);
  display: inline-flex;
  align-items: center;
  gap: 10px;
  font-size: 0.875rem;
}

.accountButton .fi {
  display: inline-flex;
  font-size: 16px;
  line-height: 1;
}

.accountButton:hover {
  background: var(--rail-raised);
  color: var(--rail-ink);
}

.accountAvatar {
  width: 24px;
  height: 24px;
  border-radius: 50%;
  object-fit: cover;
}

.accountLabel {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.accountPanel {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.accountIntro {
  display: flex;
  flex-direction: column;
  gap: 5px;
  color: var(--ink);
}

.accountIntro span,
.accountHint {
  color: var(--ink-2);
  font-size: 12px;
  line-height: 1.55;
}

.accountIdentity {
  display: flex;
  align-items: center;
  gap: 12px;
  padding-bottom: 10px;
  border-bottom: 1px solid var(--line);
}

.accountPanelAvatar {
  width: 42px;
  height: 42px;
  border-radius: 50%;
  object-fit: cover;
}

.accountPanelAvatar--fallback {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  background: var(--accent-soft);
  color: var(--accent);
}

.accountName {
  color: var(--ink);
  font-weight: 700;
  margin-bottom: 2px;
}

.accountAction {
  width: 100%;
  margin-left: 0 !important;
}

.providerButtonContent {
  width: 100%;
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 5px;
}

.googleMark {
  color: #4285f4;
  font-weight: 800;
}

.accountWarning {
  margin: 0;
  color: var(--warning);
  font-size: 12px;
}

@media (max-width: 860px) {
  .accountButton {
    flex: 0 0 38px;
    width: 38px;
    padding: 0;
    justify-content: center;
  }

  .accountLabel {
    display: none;
  }
}
</style>

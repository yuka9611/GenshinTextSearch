<template>
  <div class="viewWrapper pageShell settingsView">
    <h1 class="pageTitle">设置</h1>

    <p v-if="!localFeaturesEnabled" class="helpText">当前为云端模式，不提供本地资源和语音功能。检索偏好登录后会随账号同步。</p>

    <el-form :label-width="120" label-position="left" class="settingsForm">
      <section class="settingsSection">
        <div class="sectionHeader">
          <h2 class="sectionTitle">检索偏好</h2>
          <p class="sectionDescription">这里列出已导入数据库的语言。要增加语言，请先关闭服务器，再运行导入工具。</p>
        </div>

        <div class="sectionFields">
        <el-form-item label="默认搜索语言">
          <el-select v-model="selectedInputLanguage" placeholder="选择语言" class="languageSelector" :disabled="!settingsWritable">
            <el-option v-for="(v, k) in supportedInputLanguage" :label="v" :value="k" :key="k" />
          </el-select>
        </el-form-item>

        <el-form-item label="来源语言">
          <el-select v-model="selectedSourceLanguage" placeholder="选择语言" class="languageSelector" :disabled="!settingsWritable">
            <el-option v-for="(v, k) in supportedInputLanguage" :label="v" :value="k" :key="k" />
          </el-select>
        </el-form-item>

        <el-form-item label="默认显示语言">
          <el-select
            v-model="transferComponentValue"
            multiple
            collapse-tags
            collapse-tags-tooltip
            filterable
            clearable
            placeholder="选择默认显示语言"
            class="languageSelector"
            :disabled="!settingsWritable"
          >
            <el-option
              v-for="item in transferComponentData"
              :key="item.key"
              :label="item.label"
              :value="item.key"
            />
          </el-select>
        </el-form-item>

        <el-form-item label="双子">
          <el-select v-model="selectedTwin" placeholder="请选择" class="languageSelector" :disabled="!settingsWritable">
            <el-option v-for="(v, k) in twinList" :label="v.label" :value="v.value" :key="k" />
          </el-select>
        </el-form-item>
        </div>
      </section>

      <section v-if="localFeaturesEnabled" class="settingsSection">
        <div class="sectionHeader">
          <h2 class="sectionTitle">资源与语音包</h2>
          <p class="sectionDescription">播放语音需要读取本机的游戏文件。语音包请在游戏内下载或删除。</p>
        </div>

        <div class="sectionFields">
        <el-form-item label="游戏资源路径">
          <div class="assetControls">
            <div class="assetPathRow">
              <el-input
                v-model="assetDirDraft"
                :title="assetDirDraft || '(未设置)'"
                placeholder="填写 GenshinImpact_Data 或包含 StreamingAssets 的目录"
                clearable
                class="assetPathInput"
                @keydown.enter.prevent="save"
              >
                <template #append>
                  <el-button class="assetPathPickerButton" @click="pickDir" :loading="picking" :disabled="savingAssetDir || saving">
                    选择目录
                  </el-button>
                </template>
              </el-input>
            </div>
            <div class="assetHint">
              <span v-if="assetDirValid" class="ok">路径有效</span>
              <span v-else class="bad">路径无效。请选择 GenshinImpact_Data，或包含 StreamingAssets 的目录。</span>
            </div>
          </div>
        </el-form-item>

        <el-form-item label="已安装语音包">
          <div class="voiceRow">
            <div class="voiceTop">
              <div class="voiceStatus">
                <span v-if="assetDirValid" class="ok">已检测到资源目录</span>
                <span v-else class="bad">请先选择有效的资源目录</span>
              </div>

              <div class="voiceActions">
                <el-button size="small" @click="refreshVoicePacks" :loading="refreshingVoice">
                  刷新语音包列表
                </el-button>
              </div>
            </div>

            <div class="voiceTags" v-if="voiceTagList.length > 0">
              <el-tag
                v-for="v in voiceTagList"
                :key="v.code"
                effect="plain"
                class="langPackTag"
              >
                {{ v.name }}
              </el-tag>
            </div>

            <p v-else class="voiceEmpty">没有检测到语音包。请确认游戏内已下载语音，且目录层级正确。</p>
          </div>
        </el-form-item>
        </div>
      </section>

      <div v-if="settingsWritable" class="actionBar">
        <el-button type="primary" @click="save" :loading="saving" :disabled="picking || savingAssetDir">
          保存
        </el-button>
      </div>
    </el-form>
  </div>
</template>

<script setup>
import global from "@/global/global"
import api from "@/api/basicInfo"
import requestCache from "@/utils/requestCache"
import { getDisplayPreferencesFingerprint } from "@/utils/displayPreferences"
import { computed, onBeforeMount, ref } from "vue"
import { ElMessage } from "element-plus"
import useLanguage from "@/composables/useLanguage"
import { apiFetch } from "@/utils/apiUrl"
import { loadUserPreferences, saveUserPreferences } from "@/services/userData"
import { useAccount } from "@/composables/useAccount"

const twinList = ref([
  { value: false, label: "荧" },
  { value: true, label: "空" },
  { value: "both", label: "双子" },
])
const selectedTwin = ref(global.config.isMale)

const transferComponentData = ref([])
const transferComponentValue = ref([])

const picking = ref(false)
const refreshingVoice = ref(false)
const savingAssetDir = ref(false)
const saving = ref(false)
const assetDirDraft = ref(global.config.assetDir || "")

// 使用语言处理组合式API
const {
  selectedInputLanguage,
  selectedSourceLanguage: selectedSourceLanguageRef,
  supportedInputLanguage,
  loadLanguages
} = useLanguage()

// 由于SettingsView需要同时处理输入语言和源语言，我们需要单独处理源语言
const selectedSourceLanguage = ref(global.config.sourceLanguage + "")

// ✅ 用全局 config 的状态（后端 getConfig() / startupStatus 会带）
const assetDirValid = ref(!!global.config.assetDirValid)
const localFeaturesEnabled = computed(() => global.runtime.localFeaturesEnabled !== false)
const settingsWritable = computed(() => global.runtime.cloudMode || global.runtime.settingsWritable !== false)
const { isSignedIn } = useAccount()

// ✅ 把 global.voiceLanguages（对象）转成 tag 列表并排序显示
const voiceTagList = computed(() => {
  const obj = global.voiceLanguages || {}
  return Object.entries(obj)
    .map(([code, name]) => ({ code, name }))
    .sort((a, b) => Number(a.code) - Number(b.code))
})
const assetDirDirty = computed(() => assetDirDraft.value.trim() !== String(global.config.assetDir || "").trim())

const applySavedPreferences = (preferences) => {
  const previousDisplayPreferences = getDisplayPreferencesFingerprint()
  Object.assign(global.config, preferences)
  requestCache.clear()
  if (getDisplayPreferencesFingerprint() !== previousDisplayPreferences) {
    global.displayPreferencesRevision += 1
  }
}

const syncAssetDirState = (data = {}) => {
  global.config.assetDir = data.assetDir || ""
  global.config.assetDirValid = !!data.assetDirValid
  assetDirValid.value = !!data.assetDirValid
  assetDirDraft.value = global.config.assetDir || ""
}

onBeforeMount(async () => {
  await loadLanguages()
  // 获取完整的配置
  try {
    const configResp = await api.getConfig()
    if (configResp.data?.code === 200) {
      // 更新全局配置
      Object.assign(global.config, configResp.json || configResp.data.data)
      Object.assign(global.runtime, {
        cloudMode: !!global.config.cloudMode,
        localFeaturesEnabled: global.config.localFeaturesEnabled !== false,
        settingsWritable: global.config.settingsWritable !== false,
        voicePlaybackEnabled: global.config.voicePlaybackEnabled !== false,
      })
      if (global.runtime.cloudMode) {
        const userPreferences = await loadUserPreferences(global.config)
        Object.assign(global.config, userPreferences)
      }
      // 更新本地状态
      selectedSourceLanguage.value = global.config.sourceLanguage + ""
      selectedTwin.value = global.config.isMale
      assetDirValid.value = !!global.config.assetDirValid
      assetDirDraft.value = global.config.assetDir || ""
    }
  } catch (e) {
    console.error("获取配置失败:", e)
  }
  const languages = supportedInputLanguage.value

  // transfer 语言列表
  for (const [languageCode, languageName] of Object.entries(languages)) {
    transferComponentData.value.push({
      key: languageCode,
      label: languageName,
      disabled: false,
    })
  }

  // 已选语言
  for (let langCode of global.config.resultLanguages) {
    transferComponentValue.value.push(langCode + "")
  }

  // 初次进入设置页时也刷新一次语音包（如果目录有效）
  if (localFeaturesEnabled.value && assetDirValid.value) {
    await refreshVoicePacks()
  }
})

const refreshVoicePacks = async () => {
  refreshingVoice.value = true
  try {
    const resp = await apiFetch("/api/getImportedVoiceLanguages")
    const payload = await resp.json()
    if (payload.code !== 200) {
      ElMessage({ type: "error", message: payload.msg || "刷新失败" })
      return
    }
    global.voiceLanguages = payload.data || {}
    ElMessage({ type: "success", message: "语音包列表已刷新" })
  } catch (e) {
    ElMessage({ type: "error", message: "刷新失败（后端未响应）" })
  } finally {
    refreshingVoice.value = false
  }
}

const pickDir = async () => {
  picking.value = true
  try {
    const resp = await apiFetch("/api/pickAssetDir", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({}),
    })
    const payload = await resp.json()
    const data = payload.data || {}

    if (payload.code !== 200) {
      if (data.dialogUnavailable) {
        ElMessage({
          type: "warning",
          message: "当前运行环境不支持目录选择弹窗，请手动填写资源路径后点击下方“保存”。",
        })
      } else {
        ElMessage({ type: "error", message: payload.msg || "选择目录失败" })
      }
      return
    }

    if (data.cancel) {
      ElMessage({ type: "info", message: "已取消选择" })
      return
    }

    syncAssetDirState(data)

    // ✅ 选完目录立即刷新语音包 UI
    await refreshVoicePacks()

    ElMessage({
      type: assetDirValid.value ? "success" : "warning",
      message: assetDirValid.value ? "资源路径已设置 ✅" : "已选择目录，但校验未通过（请确认目录层级）",
    })
  } catch (e) {
    ElMessage({ type: "error", message: "选择目录失败（可能是后端不支持弹窗或运行环境不允许）" })
  } finally {
    picking.value = false
  }
}

const saveAssetDir = async ({ silentSuccess = false } = {}) => {
  const nextPath = assetDirDraft.value.trim()
  if (!nextPath) {
    ElMessage({ type: "warning", message: "请先填写资源路径" })
    return false
  }

  savingAssetDir.value = true
  try {
    const resp = await apiFetch("/api/setAssetDir", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ assetDir: nextPath }),
    })
    const payload = await resp.json()
    if (payload.code !== 200) {
      ElMessage({
        type: "error",
        message: payload.msg === "Invalid directory"
          ? "路径无效，请填写 GenshinImpact_Data 或包含 StreamingAssets 的目录"
          : (payload.msg || "保存资源路径失败"),
      })
      return false
    }

    syncAssetDirState(payload.data || {})
    await refreshVoicePacks()
    if (!silentSuccess) {
      ElMessage({
        type: assetDirValid.value ? "success" : "warning",
        message: assetDirValid.value ? "资源路径已保存 ✅" : "路径已保存，但校验未通过（请确认目录层级）",
      })
    }
    return true
  } catch (error) {
    console.error("保存资源路径失败:", error)
    ElMessage({ type: "error", message: "保存资源路径失败（后端未响应）" })
    return false
  } finally {
    savingAssetDir.value = false
  }
}

const save = async () => {
  saving.value = true
  try {
    if (localFeaturesEnabled.value && assetDirDirty.value) {
      const savedAssetDir = await saveAssetDir({ silentSuccess: true })
      if (!savedAssetDir) return
    }

    const preferences = {
      resultLanguages: transferComponentValue.value.map(Number),
      defaultSearchLanguage: Number(selectedInputLanguage.value),
      sourceLanguage: Number(selectedSourceLanguage.value),
      isMale: selectedTwin.value,
    }

    if (global.runtime.cloudMode) {
      const result = await saveUserPreferences(preferences)
      applySavedPreferences(result.preferences)
      ElMessage({
        type: "success",
        message: result.synced && isSignedIn.value ? "检索偏好已同步到账号" : "检索偏好已保存到当前浏览器",
      })
      return
    }

    const response = await api.saveConfig(
      preferences.resultLanguages,
      preferences.defaultSearchLanguage,
      preferences.sourceLanguage,
      preferences.isMale
    )

    if (response.json) {
      const newConfig = response.json

      applySavedPreferences({
        resultLanguages: newConfig.resultLanguages,
        defaultSearchLanguage: newConfig.defaultSearchLanguage,
        sourceLanguage: newConfig.sourceLanguage,
        isMale: newConfig.isMale,
      })

      // 后端新版 getConfig() 会带 assetDirValid
      if (typeof newConfig.assetDirValid !== "undefined") {
        global.config.assetDirValid = !!newConfig.assetDirValid
        assetDirValid.value = !!newConfig.assetDirValid
      }

      ElMessage({ type: "success", message: "设置已保存" })
    } else {
      ElMessage({ type: "error", message: "保存失败：返回数据格式错误" })
    }
  } catch (error) {
    console.error("保存配置失败:", error)
    ElMessage({ type: "error", message: "保存失败：网络错误" })
  } finally {
    saving.value = false
  }
}
</script>

<style scoped>
.settingsView {
  max-width: 980px;
  margin: 0;
}

/* 每组：左侧说明，右侧控件 */
.settingsSection {
  display: grid;
  grid-template-columns: minmax(0, 260px) minmax(0, 1fr);
  gap: 16px 48px;
  padding: 28px 0 14px;
  border-top: 1px solid var(--line-strong);
}

.sectionTitle {
  font-size: 1.0625rem;
  font-weight: 600;
}

.sectionDescription {
  margin-top: 4px;
  color: var(--ink-2);
  font-size: 0.875rem;
}

.languageSelector {
  width: 280px;
  max-width: 100%;
}

.assetControls,
.voiceRow {
  width: 100%;
}

.assetPathInput :deep(.el-input-group__append) {
  background: var(--sunken);
  color: var(--ink);
}

.assetHint,
.voiceStatus,
.voiceEmpty {
  font-size: 0.8125rem;
  line-height: 1.6;
}

.assetHint {
  margin-top: 6px;
}

.voiceEmpty {
  color: var(--ink-2);
}

.ok {
  color: var(--success);
}

.bad {
  color: var(--danger);
}

.voiceTop {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 4px 12px;
}

.voiceTags {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-top: 6px;
}

.actionBar {
  display: flex;
  justify-content: flex-end;
  padding-top: 18px;
  border-top: 1px solid var(--line-strong);
}

.actionBar .el-button {
  min-width: 112px;
}

@media (max-width: 1024px) {
  .settingsSection {
    grid-template-columns: minmax(0, 1fr);
  }
}

@media (max-width: 680px) {
  .settingsSection :deep(.el-form-item) {
    display: block;
  }

  .languageSelector,
  .actionBar .el-button {
    width: 100%;
  }
}
</style>

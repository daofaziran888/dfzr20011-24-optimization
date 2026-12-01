<template>
  <section class="transfer-panel" data-testid="photo-transfer-panel">
    <header class="transfer-head">
      <h3>影像待传与断点续传</h3>
      <span class="transfer-hint">
        原拍摄件、地点和时间保存在本机；刷新页面或重新进入照片页后按续传凭据恢复，
        仅在回执确认后移除待办。
      </span>
    </header>

    <form class="capture-form" @submit.prevent="onCapture">
      <label class="capture-field">
        <span>岸边照片</span>
        <input
          ref="fileInput"
          type="file"
          accept="image/*"
          capture="environment"
          data-testid="photo-file-input"
          required
          @change="onFileChange"
        />
      </label>
      <label class="capture-field">
        <span>拍摄位置</span>
        <input v-model="meta.拍摄位置" data-testid="photo-location" placeholder="如：入河口北岸" required />
      </label>
      <label class="capture-field">
        <span>拍摄时间</span>
        <input v-model="meta.拍摄时间" data-testid="photo-time" required />
      </label>
      <label class="capture-field">
        <span>图片描述</span>
        <input v-model="meta.图片描述" data-testid="photo-desc" placeholder="现场情况描述" />
      </label>
      <button class="btn primary" type="submit" data-testid="photo-capture-submit" :disabled="!selectedFile">
        登记待传
      </button>
    </form>

    <div v-if="pending.length" class="pending-list">
      <article
        v-for="item in pending"
        :key="item.localId"
        class="pending-item"
        :data-state="item.state"
        :data-testid="`pending-photo-${item.localId}`"
      >
        <div class="pending-main">
          <strong>{{ item.fileName }}</strong>
          <span class="pending-meta">
            {{ item.meta.拍摄位置 || '未标注位置' }} · {{ item.meta.拍摄时间 || '未标注时间' }}
          </span>
          <span class="pending-hash">内容指纹：{{ item.contentHash.slice(0, 12) }}…</span>
          <span v-if="item.errorMessage" class="pending-error">{{ item.errorMessage }}</span>
        </div>
        <div class="pending-side">
          <span class="pending-state" :data-testid="`pending-state-${item.localId}`">{{ item.stateLabel }}</span>
          <span class="pending-progress">
            {{ item.receivedChunks.length }}/{{ item.totalChunks }} 片（{{ item.progressPercent }}%）
          </span>
          <button
            v-if="item.state === 'awaiting_ack'"
            class="link"
            type="button"
            :data-testid="`ack-photo-${item.localId}`"
            @click="onAcknowledge(item.localId)"
          >
            回执确认并归档
          </button>
          <button
            v-else
            class="link"
            type="button"
            :data-testid="`retry-photo-${item.localId}`"
            @click="onRetry(item.localId)"
          >
            立即续传
          </button>
        </div>
      </article>
    </div>
    <p v-else class="empty-transfer" data-testid="photo-transfer-empty">
      暂无待传影像，回执已确认的影像已进入现场影像归档。
    </p>
  </section>
</template>

<script setup lang="ts">
import { onMounted, onUnmounted, ref } from 'vue'

import {
  acknowledgePhoto,
  capturePhoto,
  loadPendingPhotos,
  schedulePhoto,
  subscribePendingPhotos,
  type PendingPhotoView,
} from '@/utils/photo-transfer'

const emit = defineEmits<{ (event: 'archived'): void }>()

const pending = ref<PendingPhotoView[]>([])
const selectedFile = ref<File | null>(null)
const fileInput = ref<HTMLInputElement | null>(null)

function defaultTime(): string {
  const pad = (value: number): string => String(value).padStart(2, '0')
  const now = new Date()
  return `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())} ${pad(now.getHours())}:${pad(now.getMinutes())}`
}

const meta = ref<Record<string, string>>({
  拍摄位置: '',
  拍摄时间: defaultTime(),
  图片描述: '',
  分类标签: '岸线变化',
})

function onFileChange(event: Event): void {
  const input = event.target as HTMLInputElement
  selectedFile.value = input.files && input.files.length > 0 ? input.files[0] : null
}

async function onCapture(): Promise<void> {
  if (!selectedFile.value) return
  const { record } = await capturePhoto({
    blob: selectedFile.value,
    fileName: selectedFile.value.name,
    meta: { ...meta.value },
  })
  if (fileInput.value) fileInput.value.value = ''
  selectedFile.value = null
  meta.value = { 拍摄位置: '', 拍摄时间: defaultTime(), 图片描述: '', 分类标签: '岸线变化' }
  // 登记后立即尝试续传；离线时失败也会保留待办，复网自动恢复
  await schedulePhoto(record.localId)
  emit('archived')
}

async function onRetry(localId: string): Promise<void> {
  await schedulePhoto(localId)
  emit('archived')
}

async function onAcknowledge(localId: string): Promise<void> {
  await acknowledgePhoto(localId)
  emit('archived')
}

let unsubscribe: (() => void) | null = null

onMounted(async () => {
  pending.value = await loadPendingPhotos()
  unsubscribe = subscribePendingPhotos((items) => {
    const previousCount = pending.value.length
    pending.value = items
    // 有待办被移除说明影像已回执确认并归档，刷新下方现场影像清单
    if (items.length < previousCount) emit('archived')
  })
})

onUnmounted(() => {
  if (unsubscribe) unsubscribe()
})
</script>

<style scoped>
.transfer-panel {
  border: 1px solid var(--border-color, #d8dee6);
  border-radius: 10px;
  padding: 16px;
  margin-bottom: 18px;
  background: #f8fafc;
}
.transfer-head h3 {
  margin: 0 0 4px;
}
.transfer-hint {
  font-size: 12px;
  color: #64748b;
}
.capture-form {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: 10px;
  margin: 12px 0;
  align-items: end;
}
.capture-field {
  display: flex;
  flex-direction: column;
  gap: 4px;
  font-size: 13px;
}
.capture-field input {
  padding: 7px 9px;
  border: 1px solid #cbd5e1;
  border-radius: 6px;
}
.pending-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.pending-item {
  display: flex;
  justify-content: space-between;
  gap: 12px;
  padding: 10px 12px;
  border: 1px solid #e2e8f0;
  border-radius: 8px;
  background: #fff;
}
.pending-main {
  display: flex;
  flex-direction: column;
  gap: 2px;
  font-size: 13px;
}
.pending-meta,
.pending-hash {
  color: #64748b;
  font-size: 12px;
}
.pending-error {
  color: #b91c1c;
  font-size: 12px;
}
.pending-side {
  display: flex;
  flex-direction: column;
  align-items: flex-end;
  gap: 4px;
  white-space: nowrap;
}
.pending-state {
  font-weight: 600;
  color: #b45309;
}
.pending-item[data-state='awaiting_ack'] .pending-state {
  color: #1d4ed8;
}
.pending-item[data-state='failed'] .pending-state {
  color: #b91c1c;
}
.pending-progress {
  font-size: 12px;
  color: #475569;
}
.empty-transfer {
  font-size: 13px;
  color: #64748b;
}
</style>

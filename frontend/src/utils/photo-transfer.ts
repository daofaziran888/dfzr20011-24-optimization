/**
 * 现场影像续传管理器。
 *
 * 设计要点（对应后台中断恢复稳定性需求）：
 * 1. 每张实拍图在 IndexedDB 中保留原拍摄件 Blob、地点、时间和续传凭据，
 *    刷新页面/重新进入照片页后从待办恢复，不依赖组件内存；
 * 2. 每次续传先向后端查询凭据的「已确认进度」，本地只补传缺失分片，
 *    影像续传凭据始终与后台已确认进度保持一致；
 * 3. 同一张图的后台自动回传与前台手动重传共用一个 in-flight 锁，
 *    并发触发只会复用同一条上传链，不会产生重复影像；
 * 4. 同内容哈希在本地去重，服务端按哈希幂等，双保险；
 *    同名不同内容各自独立保存；
 * 5. 回执未确认保持待传/待核验；只有 ack 成功后才从本地待办移除，
 *    后端此时已把影像置为已确认并进入现场影像归档。
 */
import { request } from '@/api/client'
import {
  deletePendingPhoto,
  findByContentHash,
  getClientMeta,
  getPendingPhoto,
  listPendingPhotos,
  putPendingPhoto,
  setClientMeta,
  type PendingPhotoRecord,
} from '@/utils/photo-transfer-db'

const CLIENT_ID_KEY = 'watershed_patrol_client_id'
const CHUNK_SIZE = 256 * 1024 // 256 KiB，与后端默认分片大小对齐

export type TransferState =
  | 'init'
  | 'uploading'
  | 'awaiting_ack'
  | 'acked'
  | 'failed'

export interface PendingPhotoView {
  localId: string
  ticket: string
  fileName: string
  fileSize: number
  contentHash: string
  state: TransferState
  /** 界面展示用状态：待传 / 待核验 / 失败待传 */
  stateLabel: string
  receivedChunks: number[]
  totalChunks: number
  progressPercent: number
  meta: Record<string, string>
  photoId: number | null
  errorMessage: string
  createdAt: string
}

type Listener = (items: PendingPhotoView[]) => void

const listeners = new Set<Listener>()
/** 每张图（按 localId）最多一条上传链，串行化后台/前台的并发触发 */
const inFlight = new Map<string, Promise<void>>()
let resumeChain: Promise<void> | null = null

function uuid(): string {
  if (typeof crypto !== 'undefined' && 'randomUUID' in crypto) {
    return crypto.randomUUID()
  }
  return `photo_${Date.now()}_${Math.random().toString(36).slice(2)}`
}

/** 在线判定：仅当明确离线时才阻断恢复，未知环境按在线处理。 */
function isOnline(): boolean {
  return typeof navigator === 'undefined' || navigator.onLine !== false
}

function nowIso(): string {
  return new Date().toISOString()
}

async function getClientId(): Promise<string> {
  let clientId = await getClientMeta(CLIENT_ID_KEY)
  if (!clientId) {
    clientId = uuid()
    await setClientMeta(CLIENT_ID_KEY, clientId)
  }
  return clientId
}

async function sha256Hex(blob: Blob): Promise<string> {
  const buffer = await blob.arrayBuffer()
  const digest = await crypto.subtle.digest('SHA-256', buffer)
  return Array.from(new Uint8Array(digest))
    .map((byte) => byte.toString(16).padStart(2, '0'))
    .join('')
}

function stateLabel(state: string): string {
  switch (state) {
    case 'awaiting_ack':
      return '待核验'
    case 'acked':
      return '已确认'
    case 'failed':
      return '失败待传'
    default:
      return '待传'
  }
}

function toView(record: PendingPhotoRecord): PendingPhotoView {
  const received = record.receivedChunks.length
  const percent =
    record.totalChunks > 0
      ? Math.min(100, Math.round((received / record.totalChunks) * 100))
      : 0
  return {
    localId: record.localId,
    ticket: record.ticket,
    fileName: record.fileName,
    fileSize: record.fileSize,
    contentHash: record.contentHash,
    state: record.state as TransferState,
    stateLabel: stateLabel(record.state),
    receivedChunks: [...record.receivedChunks],
    totalChunks: record.totalChunks,
    progressPercent: percent,
    meta: record.meta,
    photoId: record.photoId,
    errorMessage: record.errorMessage,
    createdAt: record.createdAt,
  }
}

async function notifyChanged(): Promise<void> {
  const records = await listPendingPhotos()
  const views = records.map(toView)
  listeners.forEach((listener) => listener(views))
}

async function patchRecord(
  localId: string,
  patch: Partial<PendingPhotoRecord>,
): Promise<PendingPhotoRecord | null> {
  const current = await getPendingPhoto(localId)
  if (!current) return null
  const next: PendingPhotoRecord = { ...current, ...patch, updatedAt: nowIso() }
  await putPendingPhoto(next)
  return next
}

async function postJson<T>(path: string, body: unknown): Promise<T> {
  const response = await request(path, {
    method: 'POST',
    body: JSON.stringify(body),
  })
  return (await response.json()) as T
}

async function getJson<T>(path: string): Promise<T> {
  const response = await request(path)
  if (!response.ok) throw new Error(`接口返回 ${response.status}`)
  return (await response.json()) as T
}

interface InitiateResponse {
  ok: boolean
  duplicate?: boolean
  ticket: string
  state: string
  total_chunks: number
  chunk_size: number
  received_chunks: number[]
  photo_id: number | null
  message?: string
}

interface ProgressResponse {
  ok: boolean
  ticket: string
  state: string
  received_chunks: number[]
  total_chunks: number
  photo_id: number | null
  message?: string
}

interface CompleteResponse {
  ok: boolean
  duplicate?: boolean
  state: string
  photo_id?: number
  message?: string
  missing_chunks?: number[]
}

/** 登记一条新的现场影像待办（含原拍摄件）。同内容哈希不重复登记。 */
export async function capturePhoto(input: {
  blob: Blob
  fileName: string
  meta: Record<string, string>
  /** 分片大小，默认 256KiB；测试或弱网可传更小值。 */
  chunkSize?: number
}): Promise<{ record: PendingPhotoView; reused: boolean }> {
  const contentHash = await sha256Hex(input.blob)
  const existing = await findByContentHash(contentHash)
  if (existing) {
    return { record: toView(existing), reused: true }
  }
  const clientId = await getClientId()
  const chunkSize = input.chunkSize ?? CHUNK_SIZE
  const totalChunks = Math.max(1, Math.ceil(input.blob.size / chunkSize))
  const record: PendingPhotoRecord = {
    localId: uuid(),
    ticket: '',
    fileName: input.fileName,
    fileSize: input.blob.size,
    contentHash,
    mimeType: input.blob.type || 'application/octet-stream',
    blob: input.blob,
    meta: { ...input.meta },
    state: 'init',
    receivedChunks: [],
    totalChunks,
    chunkSize: CHUNK_SIZE,
    photoId: null,
    clientId,
    errorMessage: '',
    createdAt: nowIso(),
    updatedAt: nowIso(),
  }
  await putPendingPhoto(record)
  await notifyChanged()
  return { record: toView(record), reused: false }
}

/** 读取本地待办（刷新/重进照片页时的恢复入口）。 */
export async function loadPendingPhotos(): Promise<PendingPhotoView[]> {
  const records = await listPendingPhotos()
  return records.map(toView)
}

export function subscribePendingPhotos(listener: Listener): () => void {
  listeners.add(listener)
  return () => listeners.delete(listener)
}

/**
 * 调度单张影像续传（上传阶段）。
 * 同一张图被并发触发（后台自动回传 + 前台重传）时复用同一条 Promise，
 * 保证只有一条上传链在跑，从根上消除冲突。
 * 该函数只负责把原拍摄件传完并归档为「待核验」，不做回执确认；
 * 回执确认由 acknowledgePhoto 显式触发，保证两个阶段可分别观察。
 */
export function schedulePhoto(localId: string): Promise<void> {
  const running = inFlight.get(localId)
  if (running) {
    // 同一张图的后台自动回传与前台重传复用同一条上传链，避免冲突
    return running
  }
  const task = runTransfer(localId).finally(() => {
    inFlight.delete(localId)
  })
  inFlight.set(localId, task)
  return task
}

/**
 * 回执确认（核验阶段）：确认该图已传完并进入现场影像归档。
 * 只有此步成功后，待办才允许从离线清单移除。
 */
export async function acknowledgePhoto(localId: string): Promise<void> {
  const record = await getPendingPhoto(localId)
  if (!record) return
  if (record.state === 'awaiting_ack' || record.state === 'uploading' ||
      record.state === 'init' || record.state === 'failed') {
    if (!record.ticket) {
      // 尚未登记凭据，先把上传阶段跑完
      await schedulePhoto(localId)
      return acknowledgePhoto(localId)
    }
    try {
      const current = (await getPendingPhoto(localId))!
      if (current.state !== 'awaiting_ack') {
        // 仍未到待核验（如离线），保留待办，等下次恢复
        return
      }
      const ackResponse = await request(
        `/api/photo-transfers/${current.ticket}/ack`,
        { method: 'POST' },
      )
      if (!ackResponse.ok) throw new Error(`回执确认失败（${ackResponse.status}）`)
      const ackResult = (await ackResponse.json()) as CompleteResponse
      if (!ackResult.ok) throw new Error(ackResult.message || '回执确认失败')
      await deletePendingPhoto(localId)
      await notifyChanged()
    } catch (error) {
      await patchRecord(localId, {
        state: 'failed',
        errorMessage: error instanceof Error ? error.message : '回执确认中断',
      })
      await notifyChanged()
    }
  }
}

/** 恢复全部待办：按本地待办逐条调度原拍摄件。 */
export async function resumeAllPendingPhotos(): Promise<void> {
  if (resumeChain) return resumeChain
  resumeChain = (async () => {
    if (!isOnline()) return
    const records = await listPendingPhotos()
    for (const record of records) {
      if (record.state === 'acked') {
        await deletePendingPhoto(record.localId)
        continue
      }
      await schedulePhoto(record.localId)
    }
    await notifyChanged()
  })().finally(() => {
    resumeChain = null
  })
  return resumeChain
}

async function runTransfer(localId: string): Promise<void> {
  const initial = await getPendingPhoto(localId)
  if (!initial || initial.state === 'acked') {
    if (initial?.state === 'acked') await deletePendingPhoto(localId)
    await notifyChanged()
    return
  }

  try {
    let record = initial

    // 1. 登记续传凭据（同内容服务端幂等，重复登记返回同一票据与后台进度）
    if (!record.ticket) {
      const initiated = await postJson<InitiateResponse>('/api/photo-transfers', {
        content_hash: record.contentHash,
        file_name: record.fileName,
        file_size: record.fileSize,
        chunk_size: record.chunkSize,
        client_id: record.clientId,
        meta: record.meta,
      })
      if (!initiated.ok || !initiated.ticket) {
        throw new Error(initiated.message || '续传凭据登记失败')
      }
      record = (await patchRecord(localId, {
        ticket: initiated.ticket,
        state: initiated.state as TransferState,
        receivedChunks: initiated.received_chunks,
        totalChunks: initiated.total_chunks,
        chunkSize: initiated.chunk_size,
      }))!
    }

    // 2. 与后台已确认进度对齐：刷新页面/重进后只补传缺失分片
    const progress = await getJson<ProgressResponse>(
      `/api/photo-transfers/${record.ticket}`,
    )
    record = (await patchRecord(localId, {
      state: progress.state as TransferState,
      receivedChunks: progress.received_chunks,
      photoId: progress.photo_id,
      errorMessage: '',
    }))!

    // 已传完待核验或已确认：上传阶段无事可做，停在待核验等待回执确认
    if (record.state === 'awaiting_ack' || record.state === 'acked') {
      await notifyChanged()
      return
    }

    // 3. 顺序补传缺失分片，每片成功后本地记录与后台确认进度一致。
    //    若后台已确认的分片疑似被截断，complete 会返回校验失败，
    //    此时强制重传全部分片一次（后端按偏移覆盖，仍保持幂等）。
    const uploadAll = async (forceAll: boolean): Promise<PendingPhotoRecord> => {
      let current = record
      const confirmed = new Set(forceAll ? [] : current.receivedChunks)
      for (let index = 0; index < current.totalChunks; index += 1) {
        if (!forceAll && confirmed.has(index)) continue
        const start = index * current.chunkSize
        const end = Math.min(start + current.chunkSize, current.fileSize)
        const chunk = current.blob.slice(start, end, current.mimeType)
        const response = await request(
          `/api/photo-transfers/${current.ticket}/chunks/${index}`,
          {
            method: 'PUT',
            body: chunk,
            headers: { 'Content-Type': 'application/octet-stream' },
          },
        )
        if (!response.ok) throw new Error(`分片 ${index} 上传失败（${response.status}）`)
        const chunkResult = (await response.json()) as ProgressResponse
        if (!chunkResult.ok) throw new Error(chunkResult.message || `分片 ${index} 被拒绝`)
        confirmed.add(index)
        current = (await patchRecord(localId, {
          state: 'uploading',
          receivedChunks: chunkResult.received_chunks,
        }))!
      }
      return current
    }

    record = await uploadAll(false)

    // 4. 完成归档：服务端校验全分片与内容哈希，生成一条现场影像（待核验）。
    //    到此为止还没有回执确认，待办保持「待核验」。
    const finish = async (): Promise<CompleteResponse> =>
      postJson<CompleteResponse>(
        `/api/photo-transfers/${record.ticket}/complete`,
        { content_hash: record.contentHash },
      )

    let completed = await finish()
    if (!completed.ok) {
      // 分片被截断/损坏：强制整图重传一次再归档，提升后台中断恢复稳定性
      record = await uploadAll(true)
      completed = await finish()
    }
    if (!completed.ok) {
      throw new Error(completed.message || '影像归档失败')
    }
    await patchRecord(localId, {
      state: 'awaiting_ack',
      photoId: completed.photo_id ?? record.photoId,
    })
    await notifyChanged()
  } catch (error) {
    // 中断/失败只更新状态，原拍摄件、凭据和已确认进度都保留，下次继续
    await patchRecord(localId, {
      state: 'failed',
      errorMessage: error instanceof Error ? error.message : '影像续传中断',
    })
    await notifyChanged()
  }
}

/**
 * 与后端对账：离线同步消费影像续传凭据。
 * 仅 acked 的待办允许移除；未确认的保留为待传/待核验，继续调度原拍摄件。
 */
export async function reconcileWithServer(): Promise<void> {
  const records = await listPendingPhotos()
  if (records.length === 0) return
  const withTickets = records.filter((r) => r.ticket)
  if (withTickets.length === 0) {
    // 尚未登记过凭据的待办直接走恢复流程，由其完成凭据登记与续传
    await resumeAllPendingPhotos()
    return
  }
  try {
    const result = await postJson<{
      states: Record<string, string>
      acked_tickets: string[]
    }>('/api/offline/photo-tickets/reconcile', {
      tickets: withTickets.map((r) => r.ticket),
    })
    const acked = new Set(result.acked_tickets)
    for (const record of records) {
      if (!record.ticket) continue // 无票据的下面统一恢复
      const serverState = result.states[record.ticket]
      if (acked.has(record.ticket)) {
        await deletePendingPhoto(record.localId)
      } else if (serverState && serverState !== record.state) {
        await patchRecord(record.localId, { state: serverState as TransferState })
      }
    }
    await notifyChanged()
    await resumeAllPendingPhotos()
  } catch {
    // 对账请求未送达：保留全部待办，等下一次复网再对账
  }
}

/** 注册复网/回到前台自动恢复（全局只注册一次）。 */
export function setupPhotoTransferAutoSync(): void {
  if (typeof window === 'undefined') return
  const trigger = (): void => {
    void reconcileWithServer()
  }
  window.addEventListener('online', trigger)
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') {
      void reconcileWithServer()
    }
  })
  // 启动即尝试恢复一次（刷新页面/重新进入照片页场景）
  void reconcileWithServer()
}

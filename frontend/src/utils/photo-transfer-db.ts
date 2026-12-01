/**
 * 现场影像待传的本地持久层（IndexedDB）。
 *
 * 手机切后台、刷新页面或重新进入照片页后，原拍摄件（Blob）、地点、时间和
 * 续传凭据都要能从本地待办恢复，因此不能只放在组件内存或 localStorage 里：
 * - Blob 存 IndexedDB；
 * - 影像元信息与续传凭据同库存放，退出照片页后仍可恢复；
 * - 所有读写都按本地 id 索引，恢复后由后端权威进度重新对齐。
 */

const DB_NAME = 'watershed_patrol_photo_transfers'
const DB_VERSION = 1
const STORE_PENDING = 'pending_photos'
const STORE_META = 'client_meta'

function openDb(): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, DB_VERSION)
    request.onupgradeneeded = () => {
      const db = request.result
      if (!db.objectStoreNames.contains(STORE_PENDING)) {
        db.createObjectStore(STORE_PENDING, { keyPath: 'localId' })
      }
      if (!db.objectStoreNames.contains(STORE_META)) {
        db.createObjectStore(STORE_META)
      }
    }
    request.onsuccess = () => resolve(request.result)
    request.onerror = () => reject(request.error)
  })
}

function tx<T>(
  storeName: string,
  mode: IDBTransactionMode,
  run: (store: IDBObjectStore) => IDBRequest<T>,
): Promise<T> {
  return openDb().then(
    (db) =>
      new Promise<T>((resolve, reject) => {
        const transaction = db.transaction(storeName, mode)
        const request = run(transaction.objectStore(storeName))
        request.onsuccess = () => {
          transaction.oncomplete = () => {
            db.close()
            resolve(request.result)
          }
        }
        request.onerror = () => {
          db.close()
          reject(request.error)
        }
        transaction.onerror = () => {
          db.close()
          reject(transaction.error)
        }
      }),
  )
}

export interface PendingPhotoRecord {
  /** 本地待办主键，刷新前就已存在，不依赖后端票据 */
  localId: string
  /** 后端影像续传凭据；登记成功后回填，未登记成功前为空 */
  ticket: string
  fileName: string
  fileSize: number
  contentHash: string
  mimeType: string
  /** 原拍摄件 Blob（含真实图片内容） */
  blob: Blob
  /** 拍摄地点、时间等原始信息，退出照片页后可恢复 */
  meta: Record<string, string>
  /** init/uploading/awaiting_ack/acked/failed */
  state: string
  /** 后端已确认收到的分片序号，与后台进度对齐 */
  receivedChunks: number[]
  totalChunks: number
  chunkSize: number
  photoId: number | null
  clientId: string
  errorMessage: string
  createdAt: string
  updatedAt: string
}

export type PendingPhotoInput = Omit<
  PendingPhotoRecord,
  'createdAt' | 'updatedAt'
>

export async function putPendingPhoto(record: PendingPhotoRecord): Promise<void> {
  await tx(STORE_PENDING, 'readwrite', (store) => store.put(record))
}

export async function getPendingPhoto(localId: string): Promise<PendingPhotoRecord | undefined> {
  return tx(STORE_PENDING, 'readonly', (store) => store.get(localId))
}

export async function listPendingPhotos(): Promise<PendingPhotoRecord[]> {
  const rows = await tx<PendingPhotoRecord[]>(STORE_PENDING, 'readonly', (store) =>
    store.getAll(),
  )
  return rows.sort((a, b) => a.createdAt.localeCompare(b.createdAt))
}

export async function deletePendingPhoto(localId: string): Promise<void> {
  await tx(STORE_PENDING, 'readwrite', (store) => store.delete(localId))
}

export async function findByContentHash(
  contentHash: string,
): Promise<PendingPhotoRecord | undefined> {
  const rows = await listPendingPhotos()
  return rows.find((row) => row.contentHash === contentHash)
}

export async function getClientMeta(key: string): Promise<string | undefined> {
  return tx(STORE_META, 'readonly', (store) => store.get(key))
}

export async function setClientMeta(key: string, value: string): Promise<void> {
  await tx(STORE_META, 'readwrite', (store) => store.put(value, key))
}

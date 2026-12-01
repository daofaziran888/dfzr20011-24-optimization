/**
 * 前端影像续传管理器的 Node 集成测试（不依赖浏览器）：
 * 用 esbuild 打包真实 src/utils/photo-transfer.ts，注入内存版 IndexedDB，
 * 对真实后端跑：中断恢复、并发去重、同名异图、回执确认后移除待办与归档。
 */
const path = require('node:path')
const fs = require('node:fs')
const os = require('node:os')
const crypto = require('node:crypto')
const assert = require('node:assert/strict')

const ESBUILD = path.join(__dirname, '..', 'node_modules', '.bin', 'esbuild')
const ENTRY = path.join(__dirname, '..', 'src', 'utils', 'photo-transfer.ts')
const OUT = path.join(os.tmpdir(), 'photo-transfer-bundle.mjs')

// ── 极简内存 IndexedDB（仅覆盖管理器用到的 API 表面）──
function createFakeIndexedDB() {
  const databases = new Map()

  function makeRequest(operation, transaction) {
    const req = { onsuccess: null, onerror: null, result: undefined, error: null }
    queueMicrotask(() => {
      try {
        req.result = operation()
        if (req.onsuccess) req.onsuccess({ target: req })
        if (transaction && transaction.oncomplete) transaction.oncomplete()
      } catch (err) {
        req.error = err
        if (req.onerror) req.onerror({ target: req })
        if (transaction && transaction.onerror) transaction.onerror(err)
      }
    })
    return req
  }

  class FakeStore {
    constructor(rows, keyPath, transaction) {
      this.rows = rows
      this.keyPath = keyPath
      this.transaction = transaction
    }
    put(record, outOfLineKey) {
      return makeRequest(() => {
        const key = this.keyPath ? record[this.keyPath] : outOfLineKey
        this.rows.set(key, structuredClone(record))
        return key
      }, this.transaction)
    }
    get(key) {
      return makeRequest(() => {
        const row = this.rows.get(key)
        return row ? structuredClone(row) : undefined
      }, this.transaction)
    }
    getAll() {
      return makeRequest(
        () => Array.from(this.rows.values()).map((r) => structuredClone(r)),
        this.transaction,
      )
    }
    delete(key) {
      return makeRequest(() => {
        this.rows.delete(key)
        return undefined
      }, this.transaction)
    }
  }

  class FakeTransaction {
    constructor(db, storeNames, mode) {
      this.db = db
      this.storeNames = storeNames
      this.mode = mode
      this.oncomplete = null
      this.onerror = null
      this.error = null
    }
    objectStore(name) {
      const def = this.db.stores.get(name)
      return new FakeStore(def.rows, def.keyPath, this)
    }
  }

  class FakeDb {
    constructor() {
      this.stores = new Map()
    }
    createObjectStore(name, opts = {}) {
      const def = { rows: new Map(), keyPath: opts.keyPath }
      this.stores.set(name, def)
      return new FakeStore(def.rows, def.keyPath)
    }
    get objectStoreNames() {
      return { contains: (n) => this.stores.has(n) }
    }
    transaction(name, mode) {
      return new FakeTransaction(this, [name], mode)
    }
    close() {}
  }

  return {
    open(name) {
      const req = { onupgradeneeded: null, onsuccess: null, onerror: null, result: null, error: null }
      let db = databases.get(name)
      if (!db) {
        db = new FakeDb()
        databases.set(name, db)
        queueMicrotask(() => {
          req.result = db
          if (req.onupgradeneeded) req.onupgradeneeded({ target: req })
          if (req.onsuccess) req.onsuccess({ target: req })
        })
      } else {
        queueMicrotask(() => {
          req.result = db
          if (req.onsuccess) req.onsuccess({ target: req })
        })
      }
      return req
    },
    _databases: databases,
  }
}

async function main() {
  const { execFileSync } = require('node:child_process')
  execFileSync(
    ESBUILD,
    [
      ENTRY,
      '--bundle',
      '--platform=node',
      '--format=esm',
      `--outfile=${OUT}`,
      `--alias:@=${path.join(__dirname, '..', 'src')}`,
      '--define:import.meta.env.VITE_API_BASE=""',
    ],
    { stdio: 'inherit' },
  )

  const BASE = process.env.BACKEND_BASE || 'http://127.0.0.1:8012'
  globalThis.indexedDB = createFakeIndexedDB()
  // Node 22 内置 navigator 且普通赋值不生效，须用 defineProperty 覆盖
  Object.defineProperty(globalThis, 'navigator', {
    value: { onLine: true },
    configurable: true,
    writable: true,
  })
  const realFetch = globalThis.fetch.bind(globalThis)
  globalThis.fetch = (input, init) => {
    const url = typeof input === 'string' ? input : input.url
    return realFetch(BASE + url, init)
  }
  // 测试脚本自身直接调后端时使用原始 fetch
  const directFetch = realFetch
  // Node 22 已内置 crypto.subtle / randomUUID

  const manager = await import(OUT)
  const {
    capturePhoto,
    loadPendingPhotos,
    schedulePhoto,
    acknowledgePhoto,
    reconcileWithServer,
  } = manager

  const meta = {
    拍摄位置: '入河口北岸',
    拍摄时间: '2026-12-01 10:00',
    图片描述: '岸边照片A',
    分类标签: '岸线变化',
  }
  const blobA = new Blob([Buffer.from(Array.from({ length: 700 }, (_, i) => (i * 11 + 1) % 256))],
    { type: 'image/jpeg' })
  const blobA2 = new Blob([Buffer.from(Array.from({ length: 700 }, (_, i) => (i * 11 + 1) % 256))],
    { type: 'image/jpeg' })
  const blobB = new Blob([Buffer.from(Array.from({ length: 700 }, (_, i) => (i * 5 + 9) % 256))],
    { type: 'image/jpeg' })

  // 1. 同内容重复登记只保留一条待办；同名不同内容各自独立
  const first = await capturePhoto({ blob: blobA, fileName: 'shore-A.jpg', meta, chunkSize: 256 })
  const dup = await capturePhoto({ blob: blobA2, fileName: 'shore-A.jpg', meta, chunkSize: 256 })
  assert.equal(dup.reused, true, '同内容实拍应复用待办')
  assert.equal(dup.record.localId, first.record.localId)
  const second = await capturePhoto({ blob: blobB, fileName: 'shore-A.jpg', meta, chunkSize: 256 })
  assert.equal(second.reused, false, '同名不同内容应独立保存')
  assert.notEqual(second.record.localId, first.record.localId)
  let pending = await loadPendingPhotos()
  assert.equal(pending.length, 2)
  console.log('1. 本地去重与同名异图独立保存 OK')

  // 2. 模拟后台只传完第一片后中断（直接打后端接口），再由管理器恢复。
  //    用较小分片（256B）制造真实的「传一半」：700B 分 3 片，仅第 0 片被确认。
  const hashA = first.record.contentHash
  const SMALL_CHUNK = 256
  const initResp = await directFetch(BASE + '/api/photo-transfers', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      content_hash: hashA,
      file_name: 'shore-A.jpg',
      file_size: blobA.size,
      chunk_size: SMALL_CHUNK,
      client_id: 'node-test',
      meta,
    }),
  }).then((r) => r.json())
  assert.equal(initResp.total_chunks, 3, '700B 按 256B 分片应为 3 片')
  const bufA = Buffer.from(await blobA.arrayBuffer())
  const chunk0Resp = await directFetch(
    `${BASE}/api/photo-transfers/${initResp.ticket}/chunks/0`,
    {
      method: 'PUT',
      headers: { 'Content-Type': 'application/octet-stream' },
      body: bufA.subarray(0, SMALL_CHUNK),
    },
  ).then((r) => r.json())
  assert.deepEqual(chunk0Resp.received_chunks, [0])

  // 截断分片必须被后端拒绝（恢复稳定性的硬校验）
  const truncated = await directFetch(
    `${BASE}/api/photo-transfers/${initResp.ticket}/chunks/1`,
    {
      method: 'PUT',
      headers: { 'Content-Type': 'application/octet-stream' },
      body: bufA.subarray(SMALL_CHUNK, SMALL_CHUNK + 100), // 应为 256B，只发 100B
    },
  ).then((r) => r.json())
  assert.equal(truncated.ok, false, '截断分片不能被标记为已确认')
  console.log('2. 已模拟后台中断：仅分片0被确认；截断分片被正确拒绝')

  // 3. 并发触发同一张图（自动回传 + 前台重传）：复用同一上传链。
  //    上传阶段只到「待核验」，不做回执确认。
  const p1 = schedulePhoto(first.record.localId)
  const p2 = schedulePhoto(first.record.localId)
  assert.equal(p1, p2, '并发调度必须返回同一条 Promise（in-flight 去重）')
  await Promise.all([p1, p2])
  pending = await loadPendingPhotos()
  const afterUpload = pending.find((r) => r.localId === first.record.localId)
  assert.ok(afterUpload, '待核验阶段待办必须保留')
  assert.equal(afterUpload.state, 'awaiting_ack')
  assert.equal(afterUpload.stateLabel, '待核验')
  console.log('3. 中断恢复 + 并发去重，停在待核验 OK')

  // 3b. 确认前：离线对账不得移除该待办
  const beforeAck = await directFetch(BASE + '/api/offline/photo-tickets/reconcile', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ tickets: [afterUpload.ticket] }),
  }).then((r) => r.json())
  assert.deepEqual(beforeAck.remove_from_pending, [])
  assert.deepEqual(beforeAck.keep_pending, [afterUpload.ticket])
  console.log('3b. 回执未确认 → 保留为待核验 OK')

  // 4. 显式回执确认后待办才移除；后端影像唯一且原始地点/时间保留
  await acknowledgePhoto(first.record.localId)
  pending = await loadPendingPhotos()
  assert.ok(!pending.some((r) => r.localId === first.record.localId),
    '回执确认后待办才能移除')

  const photoList = await directFetch(`${BASE}/api/photo?size=200`).then((r) => r.json())
  const archived = photoList.items.filter(
    (r) => r.content_hash === hashA && r.file_name === 'shore-A.jpg',
  )
  assert.equal(archived.length, 1, '同一张图重复回传最多一份可用影像')
  assert.equal(archived[0].status, '已确认')
  assert.equal(archived[0].pending, false)
  assert.equal(archived[0].拍摄位置, meta.拍摄位置)
  assert.equal(archived[0].拍摄时间, meta.拍摄时间)
  console.log('4. 回执确认后归档唯一且原始地点/时间保留 OK，photo_id=', archived[0].id)

  // 5. 第二张同名异图：管理器全流程（上传→待核验→显式回执），
  //    并验证刷新后 reconcile 不自动确认、只在 ack 后才移除。
  const hashB = second.record.contentHash

  // 模拟该图在另一处（后台）已建立凭据但未传完，管理器对账/续传要接上同一票据
  const initB = await directFetch(BASE + '/api/photo-transfers', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      content_hash: hashB,
      file_name: 'shore-A.jpg',
      file_size: blobB.size,
      chunk_size: 256,
      client_id: 'node-test',
      meta,
    }),
  }).then((r) => r.json())

  // reconcile：本地 B 还没有票据，应触发恢复登记并续传，最终停在待核验（不自动 ack）
  await reconcileWithServer()
  pending = await loadPendingPhotos()
  const bRecord = pending.find((r) => r.localId === second.record.localId)
  assert.ok(bRecord, '未确认回执的待办必须保留')
  assert.equal(bRecord.state, 'awaiting_ack')
  assert.equal(bRecord.stateLabel, '待核验')
  assert.equal(bRecord.ticket, initB.ticket, '同内容必须复用同一续传凭据')
  console.log('5. 对账恢复并停在待核验（不自动确认）OK，ticket=', bRecord.ticket.slice(0, 8))

  // 再次 reconcile 仍不移除（回执未确认）
  await reconcileWithServer()
  pending = await loadPendingPhotos()
  assert.ok(pending.some((r) => r.localId === second.record.localId),
    '待核验影像在回执确认前不得从离线清单移除')

  // 显式回执确认后才移除
  await acknowledgePhoto(second.record.localId)
  pending = await loadPendingPhotos()
  assert.ok(!pending.some((r) => r.localId === second.record.localId),
    '已确认回执的待办才能从离线清单移除')
  console.log('5b. 显式回执确认后移除待办 OK')

  // 6. 两张同名不同实拍在归档中分别保存
  const finalList = await directFetch(`${BASE}/api/photo?size=200`).then((r) => r.json())
  const sameName = finalList.items.filter((r) => r.file_name === 'shore-A.jpg')
  const hashes = new Set(sameName.map((r) => r.content_hash))
  assert.ok(hashes.has(hashA) && hashes.has(hashB), '两张同名异图都应归档')
  console.log('6. 同名异图分别归档 OK：', Array.from(hashes).map((h) => h.slice(0, 8)))

  console.log('\nALL FRONTEND MANAGER CHECKS PASSED')
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})

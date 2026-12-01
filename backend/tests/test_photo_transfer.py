"""影像续传测试：覆盖后台中断恢复、并发冲突、幂等归档与回执确认全链路。"""
from __future__ import annotations

import hashlib
import os
import tempfile
import threading
import unittest
from pathlib import Path

import app.store as sm
from app.services.photo_transfer import (
    STATE_ACKED,
    STATE_AWAITING_ACK,
    STATE_INIT,
    STATE_UPLOADING,
    PhotoTransferService,
)
from app.services.offline_sync import OfflineSyncService


def use_fresh_store() -> None:
    db_path = tempfile.mktemp(suffix="_photo_transfer.sqlite3")
    Path(db_path).unlink(missing_ok=True)
    os.environ["WORKBENCH_DB"] = db_path
    sm.store.path = Path(db_path)
    sm.store.__init__()


def make_payload(content: bytes, file_name: str = "shore-A.jpg",
                 chunk_size: int = 256, meta: dict | None = None) -> dict:
    return {
        "content_hash": hashlib.sha256(content).hexdigest(),
        "file_name": file_name,
        "file_size": len(content),
        "chunk_size": chunk_size,
        "client_id": "phone-001",
        "meta": meta or {
            "拍摄位置": "淮河入河口北岸",
            "拍摄时间": "2026-12-01 09:30",
            "图片描述": "岸边塌方实拍",
            "分类标签": "岸线变化",
            "负责人": "张巡护",
        },
    }


class TestPhotoTransferResume(unittest.TestCase):
    """后台中断后刷新/重进照片页，凭据与后台已确认进度保持一致。"""

    def setUp(self):
        use_fresh_store()
        self.svc = PhotoTransferService()
        self.content = bytes((i * 7 + 3) % 256 for i in range(1000))
        self.payload = make_payload(self.content)

    def test_01_initiate_returns_ticket_and_plan(self):
        result = self.svc.initiate(self.payload)
        self.assertTrue(result["ok"])
        self.assertFalse(result["duplicate"])
        self.assertEqual(result["state"], STATE_INIT)
        self.assertEqual(result["total_chunks"], 4)  # 1000 / 256 向上取整
        self.assertEqual(result["received_chunks"], [])
        self.assertTrue(result["ticket"])

    def test_02_resume_uses_confirmed_progress_after_interruption(self):
        initiated = self.svc.initiate(self.payload)
        ticket = initiated["ticket"]

        # 模拟上传一半手机切后台：只传了分片 0、1（且乱序到达）
        self.svc.upload_chunk(ticket, 1, self.content[256:512])
        self.svc.upload_chunk(ticket, 0, self.content[0:256])

        # 中断恢复：重新拿到服务实例（等同刷新页面后重新进入照片页）
        resumed_svc = PhotoTransferService()
        progress = resumed_svc.get_progress(ticket)
        self.assertEqual(progress["state"], STATE_UPLOADING)
        self.assertEqual(progress["received_chunks"], [0, 1])

        # 凭据与后台已确认进度一致：只补传缺失分片，不重传已确认部分
        for index in (2, 3):
            start = index * 256
            end = min(start + 256, len(self.content))
            resumed_svc.upload_chunk(ticket, index, self.content[start:end])

        completed = resumed_svc.complete(
            ticket, self.payload["content_hash"])
        self.assertTrue(completed["ok"])
        self.assertEqual(completed["state"], STATE_AWAITING_ACK)
        photo_id = completed["photo_id"]

        # 原拍摄件的内容、地点和时间完整保留
        photo = sm.store.find("photo", photo_id)
        self.assertEqual(photo["拍摄位置"], "淮河入河口北岸")
        self.assertEqual(photo["拍摄时间"], "2026-12-01 09:30")
        self.assertEqual(photo["content_hash"], self.payload["content_hash"])
        self.assertEqual(photo["status"], "待确认")
        self.assertTrue(photo["pending"])

    def test_03_repeated_chunk_is_idempotent(self):
        ticket = self.svc.initiate(self.payload)["ticket"]
        self.svc.upload_chunk(ticket, 0, self.content[0:256])
        again = self.svc.upload_chunk(ticket, 0, self.content[0:256])
        self.assertEqual(again["received_chunks"], [0])

    def test_03b_truncated_chunk_rejected_and_repairable(self):
        """截断分片不标记为已确认；同序号重传完整分片可修复。"""
        ticket = self.svc.initiate(self.payload)["ticket"]
        bad = self.svc.upload_chunk(ticket, 0, self.content[0:100])  # 应为 256
        self.assertFalse(bad["ok"])
        progress = self.svc.get_progress(ticket)
        self.assertEqual(progress["received_chunks"], [])

        good = self.svc.upload_chunk(ticket, 0, self.content[0:256])
        self.assertTrue(good["ok"])
        self.assertEqual(good["received_chunks"], [0])


class TestConcurrentAndDedup(unittest.TestCase):
    """后台自动回传与前台重传同一张图的冲突处理。"""

    def setUp(self):
        use_fresh_store()
        self.svc = PhotoTransferService()
        self.content = bytes((i * 13 + 5) % 256 for i in range(900))
        self.payload = make_payload(self.content)

    def test_04_concurrent_uploads_of_same_image_produce_one_photo(self):
        ticket = self.svc.initiate(self.payload)["ticket"]
        total = self.payload["file_size"]
        chunk_size = self.payload["chunk_size"]
        total_chunks = (total + chunk_size - 1) // chunk_size

        def worker():
            # 每个线程都试图把全部分片传一遍（自动回传 vs 前台重传）
            for index in range(total_chunks):
                start = index * chunk_size
                end = min(start + chunk_size, total)
                self.svc.upload_chunk(ticket, index, self.content[start:end])

        threads = [threading.Thread(target=worker) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        progress = self.svc.get_progress(ticket)
        self.assertEqual(progress["received_chunks"], list(range(total_chunks)))

        # 并发 complete：只有第一个真正归档，其余被幂等忽略
        completions: list[dict] = []
        barrier = threading.Barrier(4)

        def complete_worker():
            barrier.wait()
            completions.append(
                self.svc.complete(ticket, self.payload["content_hash"]))

        completers = [threading.Thread(target=complete_worker) for _ in range(4)]
        for t in completers:
            t.start()
        for t in completers:
            t.join()

        archived = [c for c in completions if not c.get("duplicate")]
        self.assertEqual(len(archived), 1)
        photo_rows = [
            r for r in sm.store.rows("photo")
            if r.get("transfer_ticket") == ticket
        ]
        self.assertEqual(len(photo_rows), 1)

    def test_05_same_content_reinitiation_reuses_ticket(self):
        first = self.svc.initiate(self.payload)
        second = self.svc.initiate(self.payload)
        self.assertTrue(second["duplicate"])
        self.assertEqual(second["ticket"], first["ticket"])

    def test_06_same_name_different_content_kept_separate(self):
        other = bytes((i * 29 + 1) % 256 for i in range(900))
        other_payload = make_payload(other, file_name="shore-A.jpg")
        self.assertEqual(other_payload["file_name"], self.payload["file_name"])
        self.assertNotEqual(other_payload["content_hash"],
                            self.payload["content_hash"])

        ticket_a = self.svc.initiate(self.payload)["ticket"]
        ticket_b = self.svc.initiate(other_payload)["ticket"]
        self.assertNotEqual(ticket_a, ticket_b)

        for ticket, content in ((ticket_a, self.content), (ticket_b, other)):
            for index in range(4):
                start = index * 256
                end = min(start + 256, len(content))
                self.svc.upload_chunk(ticket, index, content[start:end])
            self.svc.complete(ticket)

        hashes = {r["content_hash"] for r in sm.store.rows("photo")
                  if r.get("file_name") == "shore-A.jpg"}
        self.assertEqual(
            hashes,
            {self.payload["content_hash"], other_payload["content_hash"]},
        )


class TestReceiptAndReconcile(unittest.TestCase):
    """回执确认与离线清单移除规则。"""

    def setUp(self):
        use_fresh_store()
        self.svc = PhotoTransferService()
        self.content = b"bank photo bytes for receipt testing" * 12
        self.payload = make_payload(self.content)

    def _finish_one(self) -> str:
        ticket = self.svc.initiate(self.payload)["ticket"]
        total = self.payload["file_size"]
        chunk_size = self.payload["chunk_size"]
        total_chunks = (total + chunk_size - 1) // chunk_size
        for index in range(total_chunks):
            start = index * chunk_size
            end = min(start + chunk_size, total)
            self.svc.upload_chunk(ticket, index, self.content[start:end])
        self.svc.complete(ticket, self.payload["content_hash"])
        return ticket

    def test_07_ack_before_complete_rejected(self):
        ticket = self.svc.initiate(self.payload)["ticket"]
        result = self.svc.acknowledge(ticket)
        self.assertFalse(result["ok"])

    def test_08_ack_moves_photo_to_confirmed_and_repeated_ack_idempotent(self):
        ticket = self._finish_one()
        transfer = self.svc.get_progress(ticket)
        photo_id = transfer["photo_id"]
        self.assertEqual(transfer["state"], STATE_AWAITING_ACK)

        ack = self.svc.acknowledge(ticket)
        self.assertTrue(ack["ok"])
        self.assertEqual(ack["state"], STATE_ACKED)

        photo = sm.store.find("photo", photo_id)
        self.assertEqual(photo["status"], "已确认")
        self.assertFalse(photo["pending"])
        self.assertIn("receipt_acked_at", photo)

        again = self.svc.acknowledge(ticket)
        self.assertTrue(again["duplicate"])

    def test_09_only_acked_ticket_removed_from_pending_list(self):
        ticket_done = self._finish_one()       # awaiting_ack：待核验，保留
        uploading_payload = make_payload(b"another-bytes" * 20,
                                         file_name="shore-B.jpg")
        uploading = self.svc.initiate(uploading_payload)["ticket"]
        self.svc.upload_chunk(uploading, 0, b"x" * 256)

        # 再做一张并确认回执
        acked_content = b"fully-acked-image-content" * 10
        acked_payload = make_payload(acked_content, file_name="shore-C.jpg")
        ticket_acked = self.svc.initiate(acked_payload)["ticket"]
        cs = acked_payload["chunk_size"]
        for index in range((len(acked_content) + cs - 1) // cs):
            self.svc.upload_chunk(
                ticket_acked, index,
                acked_content[index * cs:(index + 1) * cs])
        self.svc.complete(ticket_acked, acked_payload["content_hash"])
        self.svc.acknowledge(ticket_acked)

        reconcile = OfflineSyncService().reconcile_photo_tickets(
            [ticket_done, uploading, ticket_acked, "unknown-ticket"])

        self.assertEqual(reconcile["remove_from_pending"], [ticket_acked])
        self.assertIn(ticket_done, reconcile["keep_pending"])
        self.assertIn(uploading, reconcile["keep_pending"])
        self.assertEqual(reconcile["states"]["unknown-ticket"], "unknown")

    def test_10_corrupted_content_rejected_at_complete(self):
        ticket = self.svc.initiate(self.payload)["ticket"]
        total = self.payload["file_size"]
        chunk_size = self.payload["chunk_size"]
        total_chunks = (total + chunk_size - 1) // chunk_size
        tampered = bytearray(self.content)
        tampered[0] ^= 0xFF
        for index in range(total_chunks):
            start = index * chunk_size
            end = min(start + chunk_size, total)
            self.svc.upload_chunk(ticket, index, bytes(tampered)[start:end])
        result = self.svc.complete(ticket, self.payload["content_hash"])
        self.assertFalse(result["ok"])
        self.assertIn("哈希", result["message"])


class TestRouterReservation(unittest.TestCase):
    """固定续传路径不能被通用 /{module} 动态路由抢占。"""

    def test_11_reserved_module_guards(self):
        from fastapi import HTTPException

        from app.routers.resource import list_entries, create_entry

        with self.assertRaises(HTTPException) as ctx:
            list_entries(module="photo-transfers", request=None)
        self.assertEqual(ctx.exception.status_code, 404)

        with self.assertRaises(HTTPException) as ctx:
            create_entry(module="offline", payload=None)
        self.assertEqual(ctx.exception.status_code, 404)


if __name__ == "__main__":
    unittest.main()

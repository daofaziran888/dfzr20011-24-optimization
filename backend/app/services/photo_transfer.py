"""影像续传领域服务。

解决手机现场影像在后台中断后的恢复稳定性问题：

- 每张实拍图在首次登记时获得「影像续传凭据」(ticket)，分片续传以该凭据为准；
- 服务端持久化已确认的分片进度，刷新页面/重新进入照片页时凭据与后台进度对齐；
- 同一凭据的并发回传（后台自动回传 vs 前台重传）按票据串行化，分片幂等去重，
  同一张图重复回传最多形成一份可用影像；
- 两张同名但内容哈希不同的实拍各自独立保存；
- 回执未确认前状态为待传/待核验，只有回执确认（归档）后才允许客户端从待办移除；
- 离线同步消费续传凭据继续调度原拍摄件，归档时由回执确认该图已传完。
"""
from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timezone
from typing import Any

from app.store import store

# 续传会话生命周期状态
STATE_INIT = "init"            # 已登记凭据，尚未收齐分片（待传）
STATE_UPLOADING = "uploading"  # 分片中（待传）
STATE_AWAITING_ACK = "awaiting_ack"  # 分片收齐、影像已落库，等待回执确认（待核验）
STATE_ACKED = "acked"          # 回执已确认，影像归档完成

TERMINAL_ACKED_STATES = (STATE_AWAITING_ACK, STATE_ACKED)


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


class PhotoTransferService:
    """影像续传：凭据登记、分片续传、完成归档与回执确认。"""

    DEFAULT_CHUNK_SIZE = 256 * 1024  # 256 KiB

    # ── 凭据登记 ──

    def initiate(self, payload: dict[str, Any]) -> dict[str, Any]:
        """登记或复用续传凭据。

        按内容哈希幂等：同一拍摄件（同哈希）重复登记直接返回既有凭据与后台已确认
        进度；同名不同哈希则新建独立凭据、分别保存。
        """
        content_hash = str(payload.get("content_hash") or "").strip().lower()
        file_name = str(payload.get("file_name") or "").strip()
        file_size = int(payload.get("file_size") or 0)
        client_id = str(payload.get("client_id") or "").strip() or None
        meta = payload.get("meta") if isinstance(payload.get("meta"), dict) else {}
        chunk_size = int(payload.get("chunk_size") or self.DEFAULT_CHUNK_SIZE)

        if not content_hash:
            return {"ok": False, "message": "缺少 content_hash，无法登记续传凭据"}
        if not file_name or file_size <= 0 or chunk_size <= 0:
            return {"ok": False, "message": "file_name/file_size/chunk_size 不合法"}

        total_chunks = (file_size + chunk_size - 1) // chunk_size

        # 幂等：同内容哈希复用已有会话，凭据与后台已确认进度保持一致
        existing = store.find_transfer_by_hash(content_hash)
        if existing is not None:
            return {
                "ok": True,
                "duplicate": True,
                "ticket": existing["ticket"],
                "state": existing["state"],
                "total_chunks": existing["total_chunks"],
                "chunk_size": existing["chunk_size"],
                "received_chunks": existing["received_chunks"],
                "photo_id": existing["photo_id"],
                "message": "该影像已存在续传会话，按后台已确认进度续传",
            }

        ticket = uuid.uuid4().hex
        now = _now()
        transfer = {
            "ticket": ticket,
            "content_hash": content_hash,
            "file_name": file_name,
            "file_size": file_size,
            "chunk_size": chunk_size,
            "total_chunks": total_chunks,
            "received_chunks": [],
            "blob": None,
            "state": STATE_INIT,
            "photo_id": None,
            "meta": meta,
            "client_id": client_id,
            "created_at": now,
            "updated_at": now,
        }
        store.insert_transfer(transfer)
        return {
            "ok": True,
            "duplicate": False,
            "ticket": ticket,
            "state": STATE_INIT,
            "total_chunks": total_chunks,
            "chunk_size": chunk_size,
            "received_chunks": [],
            "photo_id": None,
            "message": "续传凭据已登记",
        }

    # ── 分片续传 ──

    def upload_chunk(self, ticket: str, index: int, data: bytes) -> dict[str, Any]:
        """接收一个分片。同一票据串行、同一分片幂等，返回后台已确认进度。"""
        if not data:
            return {"ok": False, "message": "分片内容为空"}
        lock = store.transfer_lock(ticket)
        with lock:
            transfer = store.get_transfer(ticket)
            if transfer is None:
                return {"ok": False, "message": f"续传凭据 {ticket} 不存在"}
            if transfer["state"] in TERMINAL_ACKED_STATES:
                # 已传完/已确认：直接回当前权威进度，不重复落库
                return self._progress_response(transfer, duplicate=True,
                                               message="影像已传完，无需重复分片")
            if not (0 <= index < transfer["total_chunks"]):
                return {"ok": False, "message": "分片序号超出范围"}

            start = index * transfer["chunk_size"]
            end = min(start + transfer["chunk_size"], transfer["file_size"])
            expected_len = end - start
            # 严格校验分片字节数：截断的分片不能被标记为已确认
            if len(data) != expected_len:
                return {
                    "ok": False,
                    "message": (
                        f"分片 {index} 字节数应为 {expected_len}，实际 {len(data)}，"
                        "疑似传输截断，请按凭据重传该分片"
                    ),
                    "ticket": ticket,
                    "state": transfer["state"],
                    "received_chunks": transfer["received_chunks"],
                }

            received = set(transfer["received_chunks"])
            blob = bytearray(transfer["blob"] or b"")

            # 允许覆盖既有分片：即便上一次写入被截断，也能在续传时修复；
            # 同内容重传结果不变，天然幂等。
            if len(blob) < end:
                blob.extend(b"\x00" * (end - len(blob)))
            blob[start:end] = data
            received.add(index)

            ordered = sorted(received)
            store.save_transfer_chunk(ticket, ordered, bytes(blob), _now())
            refreshed = store.get_transfer(ticket)
            store.update_transfer_state(ticket, STATE_UPLOADING, None,
                                        refreshed["updated_at"])

            done = len(ordered) == transfer["total_chunks"]
            response = self._progress_response(
                store.get_transfer(ticket),
                duplicate=False,
                message="分片已接收" if not done else "全部分片已收齐，待完成归档",
            )
            response["complete"] = done
            return response

    # ── 完成归档 ──

    def complete(self, ticket: str, content_hash: str | None = None) -> dict[str, Any]:
        """校验全部分片与内容哈希，落库为一条现场影像，进入待核验。"""
        lock = store.transfer_lock(ticket)
        with lock:
            transfer = store.get_transfer(ticket)
            if transfer is None:
                return {"ok": False, "message": f"续传凭据 {ticket} 不存在"}
            if transfer["state"] in TERMINAL_ACKED_STATES:
                return self._progress_response(
                    transfer, duplicate=True,
                    message="影像已归档，重复完成请求被幂等忽略",
                )

            received = set(transfer["received_chunks"])
            if len(received) != transfer["total_chunks"]:
                missing = sorted(set(range(transfer["total_chunks"])) - received)
                return {
                    "ok": False,
                    "message": f"分片未收齐，缺少 {len(missing)} 片，请按凭据续传",
                    "missing_chunks": missing,
                    "ticket": ticket,
                    "state": transfer["state"],
                    "received_chunks": transfer["received_chunks"],
                }

            blob = transfer["blob"] or b""
            if len(blob) != transfer["file_size"]:
                return {"ok": False, "message": "影像字节数与登记大小不一致，拒绝归档"}
            actual_hash = hashlib.sha256(blob).hexdigest()
            if content_hash and content_hash.strip().lower() != actual_hash:
                return {"ok": False, "message": "内容哈希校验失败，影像可能已损坏"}
            if actual_hash != transfer["content_hash"]:
                return {"ok": False, "message": "内容哈希与登记凭据不一致，拒绝归档"}

            photo_id = self._archive_photo(transfer, actual_hash)
            store.update_transfer_state(ticket, STATE_AWAITING_ACK, photo_id, _now())
            finalized = store.get_transfer(ticket)
            response = self._progress_response(
                finalized, duplicate=False,
                message="影像已传完并归档为待核验，等待回执确认",
            )
            response["photo_id"] = photo_id
            return response

    def _archive_photo(self, transfer: dict[str, Any], content_hash: str) -> int:
        """把原拍摄件落为 photo 模块的一条记录，保留地点、时间等原始信息。"""
        meta = transfer["meta"]
        with store.edit("photo"):
            rows = store.rows("photo")
            new_id = max((int(r.get("id", 0)) for r in rows), default=0) + 1
            entry = {
                "id": new_id,
                "status": "待确认",
                "pending": True,
                "abnormal": False,
                "拍摄位置": meta.get("拍摄位置", "未标注位置"),
                "拍摄时间": meta.get("拍摄时间", ""),
                "图片描述": meta.get("图片描述", transfer["file_name"]),
                "分类标签": meta.get("分类标签", "现场影像"),
                "登记编号": f"PHOT-U{new_id:04d}",
                "负责人": meta.get("负责人", "移动端"),
                "生效版本": "v1.0",
                "备注说明": f"续传归档 {transfer['ticket'][:8]}；{content_hash[:12]}",
                # 续传溯源信息
                "transfer_ticket": transfer["ticket"],
                "content_hash": content_hash,
                "file_name": transfer["file_name"],
                "file_size": transfer["file_size"],
            }
            rows.append(entry)
            return new_id

    # ── 回执确认 ──

    def acknowledge(self, ticket: str) -> dict[str, Any]:
        """回执确认：该图已传完并归档，客户端据此才能把待办移除。"""
        lock = store.transfer_lock(ticket)
        with lock:
            transfer = store.get_transfer(ticket)
            if transfer is None:
                return {"ok": False, "message": f"续传凭据 {ticket} 不存在"}
            if transfer["state"] == STATE_ACKED:
                return self._progress_response(
                    transfer, duplicate=True, message="回执已确认，重复确认被幂等忽略",
                )
            if transfer["state"] != STATE_AWAITING_ACK or not transfer["photo_id"]:
                return {"ok": False,
                        "message": "影像尚未传完归档，回执不能确认",
                        "ticket": ticket, "state": transfer["state"],
                        "received_chunks": transfer["received_chunks"]}

            # 联动 photo 记录：归档影像 → 已确认，pending 解除
            with store.edit("photo"):
                photo = store.find("photo", transfer["photo_id"])
                if photo is not None:
                    photo["status"] = "已确认"
                    photo["pending"] = False
                    photo["receipt_acked_at"] = _now()

            store.update_transfer_state(ticket, STATE_ACKED, transfer["photo_id"], _now())
            finalized = store.get_transfer(ticket)
            response = self._progress_response(
                finalized, duplicate=False, message="回执已确认，影像归档完成",
            )
            response["photo_id"] = transfer["photo_id"]
            return response

    # ── 进度查询（刷新/重进页面时对齐后台已确认进度）──

    def get_progress(self, ticket: str) -> dict[str, Any]:
        transfer = store.get_transfer(ticket)
        if transfer is None:
            return {"ok": False, "message": f"续传凭据 {ticket} 不存在"}
        return self._progress_response(transfer, duplicate=False,
                                       message="后台已确认进度")

    def list_for_client(self, client_id: str | None = None) -> list[dict[str, Any]]:
        """供离线同步消费：列出待传/待核验凭据，继续调度原拍摄件。"""
        transfers = store.list_transfers(client_id)
        return [self._public_view(t) for t in transfers]

    def pending_tickets(self, tickets: list[str]) -> dict[str, Any]:
        """批量返回凭据的确认状态。

        离线同步下一次清单只移除已确认(acked)的待办；未确认的保留为待传/待核验。
        """
        result: dict[str, str] = {}
        for ticket in tickets:
            transfer = store.get_transfer(ticket)
            result[ticket] = transfer["state"] if transfer else "unknown"
        acked = [t for t, state in result.items() if state == STATE_ACKED]
        return {"states": result, "acked_tickets": acked}

    # ── 内部工具 ──

    def _progress_response(self, transfer: dict[str, Any], *, duplicate: bool,
                           message: str) -> dict[str, Any]:
        view = self._public_view(transfer)
        view.update({"ok": True, "duplicate": duplicate, "message": message})
        return view

    @staticmethod
    def _public_view(transfer: dict[str, Any]) -> dict[str, Any]:
        return {
            "ok": True,
            "ticket": transfer["ticket"],
            "content_hash": transfer["content_hash"],
            "file_name": transfer["file_name"],
            "file_size": transfer["file_size"],
            "chunk_size": transfer["chunk_size"],
            "total_chunks": transfer["total_chunks"],
            "received_chunks": transfer["received_chunks"],
            "state": transfer["state"],
            "photo_id": transfer["photo_id"],
            "client_id": transfer["client_id"],
            "updated_at": transfer["updated_at"],
        }


photo_transfer_service = PhotoTransferService()

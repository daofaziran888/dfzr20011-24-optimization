"""现场影像续传与离线凭据对账路由。

这些都是固定路径，必须先于 resource.py 中的 /{module} 动态路由注册，
否则单段路径（如 POST /api/photo-transfers）会被动态模块路由抢占。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Query, Request

from app.services.offline_sync import OfflineSyncService
from app.services.photo_transfer import photo_transfer_service

router = APIRouter(prefix="/api", tags=["影像续传"])


@router.post("/photo-transfers")
async def initiate_photo_transfer(payload: dict[str, Any]) -> dict[str, Any]:
    """登记影像续传凭据；同内容哈希幂等复用，返回后台已确认进度。"""
    return photo_transfer_service.initiate(payload)


@router.get("/photo-transfers")
def list_photo_transfers(client_id: str | None = Query(default=None)) -> dict[str, Any]:
    """列出续传凭据（可按客户端过滤），供离线同步继续调度原拍摄件。"""
    return {"items": photo_transfer_service.list_for_client(client_id)}


@router.get("/photo-transfers/{ticket}")
def photo_transfer_progress(ticket: str) -> dict[str, Any]:
    """查询凭据对应的后台已确认分片进度，供刷新/重进照片页时对齐。"""
    return photo_transfer_service.get_progress(ticket)


@router.put("/photo-transfers/{ticket}/chunks/{index}")
async def upload_photo_chunk(ticket: str, index: int, request: Request) -> dict[str, Any]:
    """接收单个分片；同一票据串行、同一分片幂等，冲突的并发回传不会产生重复影像。"""
    data = await request.body()
    return photo_transfer_service.upload_chunk(ticket, index, data)


@router.post("/photo-transfers/{ticket}/complete")
async def complete_photo_transfer(
    ticket: str, payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """校验并归档原拍摄件，进入待核验（回执未确认）。"""
    content_hash = (payload or {}).get("content_hash")
    return photo_transfer_service.complete(ticket, content_hash)


@router.post("/photo-transfers/{ticket}/ack")
def acknowledge_photo_transfer(ticket: str) -> dict[str, Any]:
    """回执确认该图已传完；只有确认后客户端才可把该待办从离线清单移除。"""
    return photo_transfer_service.acknowledge(ticket)


@router.post("/offline/photo-tickets/reconcile")
def reconcile_photo_tickets(payload: dict[str, Any]) -> dict[str, Any]:
    """离线同步消费影像续传凭据，返回各待办影像的权威状态与可移除清单。"""
    tickets = payload.get("tickets", [])
    if not isinstance(tickets, list):
        tickets = []
    return OfflineSyncService().reconcile_photo_tickets(tickets)

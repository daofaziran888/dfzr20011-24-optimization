"""离线同步领域服务：真实实现离线队列，处理断网回传数据。"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from app.services.base import BaseModuleService
from app.services.photo_transfer import (
    STATE_ACKED,
    photo_transfer_service,
)
from app.store import store


class OfflineSyncService(BaseModuleService):
    MODULE = "offline_sync"
    ENTITY = "同步队列"
    OPERATION_TERM = "触发同步"
    ACTION_HOLD = None
    LIST_FIELDS = ["同步类型", "数据条数", "创建时间", "完成时间", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["同步类型", "数据条数", "创建时间"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"触发同步": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def receive_offline_batch(self, batch_data: list[dict[str, Any]]) -> dict[str, Any]:
        """接收离线批量数据：按模块分类暂存，逐条写入目标模块。"""
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        results = {"received": len(batch_data), "synced": 0, "failed": 0, "errors": []}

        # 按模块分组，跳过无效项
        by_module: dict[str, list[dict[str, Any]]] = {}
        for item in batch_data:
            module_name = item.get("_module", "")
            if not module_name:
                results["failed"] += 1
                results["errors"].append(f"缺少 _module 字段")
                continue
            if module_name not in store.module_names():
                results["failed"] += 1
                results["errors"].append(f"未知模块 {module_name}")
                continue
            by_module.setdefault(module_name, []).append(item)

        # 逐模块写入（每个模块一个独立事务）
        cross_links = []  # [(module_name, entry_id, route_id)]
        for module_name, items in by_module.items():
            try:
                with store.edit(module_name):
                    rows = store.rows(module_name)
                    for item in items:
                        values = {k: v for k, v in item.items() if not k.startswith("_")}
                        new_id = max((int(r.get("id", 0)) for r in rows), default=0) + 1
                        entry = {"id": new_id, "status": "草稿", "pending": True, "abnormal": False}
                        entry.update(values)
                        for field in ["登记编号", "负责人", "生效版本", "备注说明"]:
                            if field not in entry:
                                entry[field] = f"离线同步-{new_id}"
                        rows.append(entry)
                        results["synced"] += 1
                        route_id = item.get("_route_id")
                        if route_id:
                            cross_links.append((module_name, new_id, route_id))
            except Exception as e:
                results["failed"] += len(items)
                results["errors"].append(f"写入 {module_name} 失败：{str(e)}")

        # 跨模块关联（在事务外进行）
        for module_name, entry_id, route_id in cross_links:
            try:
                if module_name == "water_sample":
                    store.link_sample_to_route(entry_id, route_id)
                elif module_name == "species":
                    store.link_species_to_route(entry_id, route_id)
            except Exception as e:
                results["errors"].append(f"关联失败 {module_name}:{entry_id}->{route_id}: {str(e)}")

        # 记录同步日志
        with store.edit(self.MODULE):
            sync_rows = store.rows(self.MODULE)
            sync_id = max((int(r.get("id", 0)) for r in sync_rows), default=0) + 1
            sync_record = {
                "id": sync_id,
                "status": "已确认",
                "pending": False,
                "abnormal": results["failed"] > 0,
                "同步类型": "批量回传",
                "数据条数": str(len(batch_data)),
                "创建时间": now,
                "完成时间": now,
                "登记编号": f"OFFL-{sync_id:04d}",
                "负责人": "离线客户端",
                "生效版本": "v1.0",
                "备注说明": f"同步成功{results['synced']}条，失败{results['failed']}条",
            }
            sync_rows.append(sync_record)
            results["sync_id"] = sync_id

        return results

    def get_pending_syncs(self) -> list[dict[str, Any]]:
        """获取等待同步的队列。"""
        rows = store.rows(self.MODULE)
        return [r for r in rows if r.get("status") in ("草稿", "待确认")]

    def get_latest_syncs(self, limit: int = 10) -> list[dict[str, Any]]:
        """获取最近的同步记录。"""
        rows = store.rows(self.MODULE)
        confirmed = [r for r in rows if r.get("status") == "已确认"]
        return sorted(confirmed, key=lambda r: r.get("创建时间", ""), reverse=True)[:limit]

    def reconcile_photo_tickets(self, tickets: list[str]) -> dict[str, Any]:
        """离线同步消费影像续传凭据：返回每张待办影像的权威状态。

        - 凭据状态由后台续传进度决定，客户端据此对齐而不是自行假设；
        - 只有 acked（回执已确认）的凭据才允许从下一次离线清单的待传中移除；
        - init/uploading 仍为待传，awaiting_ack 为待核验，均保留在待办中。
        """
        normalized = [str(t).strip() for t in tickets if str(t).strip()]
        status = photo_transfer_service.pending_tickets(normalized)
        states = status["states"]
        acked = status["acked_tickets"]
        return {
            "states": states,
            "acked_tickets": acked,
            "remove_from_pending": acked,
            "keep_pending": [t for t in normalized if states.get(t) != STATE_ACKED],
        }
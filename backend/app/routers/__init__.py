"""业务路由汇总：固定路径路由先注册，通用模块动态路由后注册。"""
from __future__ import annotations

from app.routers import photo_transfer, resource

# photo_transfer 中的固定路径必须排在 resource 的 /{module} 动态路由之前，
# 否则单段固定路径会被动态模块路由抢先匹配。
ROUTERS = [photo_transfer, resource]

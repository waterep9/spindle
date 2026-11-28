"""路由依赖：从 ``app.state`` 取服务对象，并解析调用方身份（X-Actor）。"""

from __future__ import annotations

from fastapi import Request

from ..service.admin import AdminService
from ..service.consumer import ConsumerService
from ..service.metrics import Metrics
from ..service.producer import ProducerService


def actor_of(request: Request) -> str:
    raw = request.headers.get("X-Actor", "").strip()
    return raw[:128] if raw else "anonymous"


def producer_of(request: Request) -> ProducerService:
    return request.app.state.producer


def consumer_of(request: Request) -> ConsumerService:
    return request.app.state.consumer


def admin_of(request: Request) -> AdminService:
    return request.app.state.admin


def metrics_of(request: Request) -> Metrics:
    return request.app.state.metrics

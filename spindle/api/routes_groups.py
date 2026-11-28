"""消费组路由：加入、心跳、离开、位点提交、滞后查询。"""

from __future__ import annotations

from fastapi import APIRouter, Request

from .deps import consumer_of
from .schemas import CommitRequest, HeartbeatRequest, JoinRequest, LeaveRequest

router = APIRouter(tags=["groups"])


@router.post("/groups/{group}/join")
def join(group: str, payload: JoinRequest, request: Request) -> dict:
    return consumer_of(request).join(group, payload.topic, payload.member_id, payload.client_id)


@router.post("/groups/{group}/heartbeat")
def heartbeat(group: str, payload: HeartbeatRequest, request: Request) -> dict:
    return consumer_of(request).heartbeat(group, payload.member_id, payload.generation)


@router.post("/groups/{group}/leave")
def leave(group: str, payload: LeaveRequest, request: Request) -> dict:
    return consumer_of(request).leave(group, payload.member_id)


@router.get("/groups/{group}")
def describe(group: str, request: Request) -> dict:
    return consumer_of(request).describe(group)


@router.get("/groups/{group}/lag")
def lag(group: str, request: Request) -> dict:
    return consumer_of(request).lag(group)


@router.post("/groups/{group}/offsets")
def commit(group: str, payload: CommitRequest, request: Request) -> dict:
    offsets = {entry.partition: entry.offset for entry in payload.offsets}
    return consumer_of(request).commit(group, payload.member_id, payload.generation, offsets)

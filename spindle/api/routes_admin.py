"""管理面路由。"""

from __future__ import annotations

from fastapi import APIRouter, Query, Request

from ..meta.repository import TopicSpec
from .deps import actor_of, admin_of, consumer_of
from .schemas import ResetRequest, TopicCreate, TopicPatch

router = APIRouter(tags=["admin"])


@router.post("/admin/topics", status_code=201)
def create_topic(payload: TopicCreate, request: Request) -> dict:
    spec = TopicSpec(**payload.model_dump())
    return admin_of(request).create_topic(spec, actor_of(request))


@router.get("/admin/topics")
def list_topics(request: Request) -> dict:
    topics = admin_of(request).list_topics()
    return {"topics": topics, "count": len(topics)}


@router.get("/admin/topics/{topic}")
def describe_topic(topic: str, request: Request) -> dict:
    return admin_of(request).describe_topic(topic)


@router.patch("/admin/topics/{topic}")
def update_topic(topic: str, payload: TopicPatch, request: Request) -> dict:
    patch = {k: v for k, v in payload.model_dump().items() if v is not None}
    return admin_of(request).update_topic(topic, patch, actor_of(request))


@router.delete("/admin/topics/{topic}")
def delete_topic(topic: str, request: Request) -> dict:
    return admin_of(request).delete_topic(topic, actor_of(request))


@router.get("/admin/groups")
def list_groups(request: Request) -> dict:
    admin = admin_of(request)
    meta = admin.meta
    groups = []
    for group in meta.list_groups():
        detail = consumer_of(request).lag(group["id"])
        groups.append(
            {
                "group": group["id"],
                "topic": group["topic"],
                "generation": int(group["generation"]),
                "members": len(meta.members(group["id"])),
                "total_lag": detail["total_lag"],
            }
        )
    return {"groups": groups, "count": len(groups)}


@router.get("/admin/groups/{group}")
def describe_group(group: str, request: Request) -> dict:
    return consumer_of(request).describe(group)


@router.delete("/admin/groups/{group}")
def delete_group(group: str, request: Request) -> dict:
    return admin_of(request).delete_group(group, actor_of(request))


@router.post("/admin/groups/{group}/reset-offsets")
def reset_offsets(group: str, payload: ResetRequest, request: Request) -> dict:
    return consumer_of(request).reset(group, payload.partition, payload.target, actor_of(request))


@router.get("/admin/overview")
def overview(request: Request) -> dict:
    return admin_of(request).overview()


@router.post("/admin/maintenance")
def maintenance(
    request: Request,
    compact: bool = Query(default=False),
) -> dict:
    return admin_of(request).run_maintenance(compact=compact, actor=actor_of(request))


@router.get("/admin/verify")
def verify(request: Request, topic: str | None = Query(default=None)) -> dict:
    return admin_of(request).verify(topic)


@router.get("/admin/audit")
def audit(
    request: Request,
    limit: int = Query(default=50, ge=1, le=500),
    action: str | None = Query(default=None),
) -> dict:
    entries = admin_of(request).meta.list_audit(limit=limit, action=action)
    return {"entries": entries, "count": len(entries)}

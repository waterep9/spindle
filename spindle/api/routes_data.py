"""数据面路由：写入、拉取、分区状态。"""

from __future__ import annotations

from fastapi import APIRouter, Query, Request

from ..errors import OffsetOutOfRange
from .deps import actor_of, consumer_of, producer_of
from .schemas import ProduceRequest, record_out

router = APIRouter(tags=["data"])


@router.post("/topics/{topic}/records", status_code=201)
def produce(topic: str, payload: ProduceRequest, request: Request) -> dict:
    records = [item.to_incoming() for item in payload.records]
    result = producer_of(request).append(
        topic,
        records,
        producer_id=payload.producer_id,
        epoch=payload.epoch,
        actor=actor_of(request),
    )
    return result


@router.post("/topics/{topic}/records/batch", status_code=201)
def produce_batch(topic: str, payload: ProduceRequest, request: Request) -> dict:
    """与单条接口同语义，保留独立路径便于客户端按批次做超时/预算控制。"""
    records = [item.to_incoming() for item in payload.records]
    return producer_of(request).append(
        topic,
        records,
        producer_id=payload.producer_id,
        epoch=payload.epoch,
        actor=actor_of(request),
    )


@router.get("/topics/{topic}/partitions/{partition}/records")
def fetch(
    topic: str,
    partition: int,
    request: Request,
    offset: int = Query(default=0, ge=0),
    max_records: int = Query(default=200, ge=1, le=2000),
    max_bytes: int = Query(default=512 * 1024, ge=1, le=8 * 1024 * 1024),
    wait_ms: int = Query(default=0, ge=0, le=30000),
) -> dict:
    try:
        result = consumer_of(request).fetch(
            topic,
            partition,
            offset,
            max_records=max_records,
            max_bytes=max_bytes,
            wait_ms=wait_ms,
        )
    except OffsetOutOfRange as exc:
        raise exc
    return {
        "topic": result["topic"],
        "partition": result["partition"],
        "records": [record_out(rec) for rec in result["records"]],
        "next_offset": result["next_offset"],
        "high_watermark": result["high_watermark"],
        "first_offset": result["first_offset"],
        "waited": result["waited"],
        "elapsed_ms": result["elapsed_ms"],
    }


@router.get("/topics/{topic}/partitions/{partition}")
def partition_state(topic: str, partition: int, request: Request) -> dict:
    log = request.app.state.logs.get(topic, partition)
    return {"topic": topic, **log.state()}

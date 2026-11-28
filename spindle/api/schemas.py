"""HTTP 请求/响应模型。

记录的值同时支持两种载体：``value``（UTF-8 文本，调试友好）和 ``value_b64``
（二进制安全）。响应侧若检测到非 UTF-8 内容会自动回退到 base64 并标注编码，
避免控制台因为一条二进制消息而崩溃。
"""

from __future__ import annotations

import base64
import binascii
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

from ..errors import ValidationError
from ..service.producer import IncomingRecord


class TopicCreate(BaseModel):
    name: str
    partitions: int = 3
    retention_ms: int = 7 * 24 * 3600 * 1000
    retention_bytes: int = 1024 * 1024 * 1024
    max_record_bytes: int = 1024 * 1024
    cleanup_policy: Literal["delete", "compact"] = "delete"
    quota_bytes_per_sec: int = 0


class TopicPatch(BaseModel):
    retention_ms: int | None = None
    retention_bytes: int | None = None
    max_record_bytes: int | None = None
    cleanup_policy: Literal["delete", "compact"] | None = None
    quota_bytes_per_sec: int | None = None
    partitions: int | None = None


class RecordIn(BaseModel):
    key: str | None = None
    value: str | None = None
    value_b64: str | None = None
    headers: dict[str, str] | None = None
    partition: int | None = None
    sequence: int | None = None
    timestamp_ms: int | None = None
    tombstone: bool = False

    @field_validator("sequence")
    @classmethod
    def _seq_non_negative(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValueError("sequence 不能为负")
        return value

    def to_incoming(self) -> IncomingRecord:
        value: bytes | None
        if self.tombstone:
            value = None
        elif self.value_b64 is not None:
            try:
                value = base64.b64decode(self.value_b64, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise ValidationError("value_b64 不是合法的 base64") from exc
        elif self.value is not None:
            value = self.value.encode("utf-8")
        else:
            value = b""
        headers = tuple((name, raw.encode("utf-8")) for name, raw in (self.headers or {}).items())
        return IncomingRecord(
            key=self.key.encode("utf-8") if self.key is not None else None,
            value=value,
            headers=headers,
            partition=self.partition,
            timestamp_ms=self.timestamp_ms,
            sequence=self.sequence,
        )


class ProduceRequest(BaseModel):
    records: list[RecordIn] = Field(min_length=1)
    producer_id: str | None = None
    epoch: int | None = None

    @field_validator("epoch")
    @classmethod
    def _epoch_non_negative(cls, value: int | None) -> int | None:
        if value is not None and value < 0:
            raise ValueError("epoch 不能为负")
        return value


class JoinRequest(BaseModel):
    topic: str = Field(min_length=1, max_length=64)
    member_id: str = Field(min_length=1, max_length=128)
    client_id: str = Field(default="client", max_length=128)


class HeartbeatRequest(BaseModel):
    member_id: str
    generation: int


class LeaveRequest(BaseModel):
    member_id: str


class OffsetEntry(BaseModel):
    partition: int
    offset: int


class CommitRequest(BaseModel):
    member_id: str
    generation: int
    offsets: list[OffsetEntry] = Field(min_length=1)


class ResetRequest(BaseModel):
    partition: int | None = None
    target: Literal["earliest", "latest"]


def decode_text(raw: bytes | None) -> dict[str, Any]:
    """把字节值转成 JSON 友好表示，非 UTF-8 时回退 base64。"""
    if raw is None:
        return {"value": None, "value_encoding": "tombstone"}
    try:
        return {"value": raw.decode("utf-8"), "value_encoding": "utf-8"}
    except UnicodeDecodeError:
        return {"value": base64.b64encode(raw).decode("ascii"), "value_encoding": "base64"}


def record_out(record: Any) -> dict[str, Any]:
    key_repr = decode_text(record.key) if record.key is not None else {"value": None, "value_encoding": "none"}
    payload = decode_text(record.value)
    return {
        "offset": record.offset,
        "timestamp_ms": record.timestamp_ms,
        "key": key_repr["value"],
        "key_encoding": key_repr["value_encoding"],
        "value": payload["value"],
        "value_encoding": payload["value_encoding"],
        "headers": {name: raw.decode("utf-8", "replace") for name, raw in record.headers},
        "size": record.size,
    }

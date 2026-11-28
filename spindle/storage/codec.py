"""记录二进制编码。

设计要点（取舍见 ARCHITECTURE.md）：

* **一条记录一个帧**：``[4B 长度][4B CRC32][payload]``。长度前缀让读取端可以在
  文件尾遇到半条记录时准确判断"这是写一半崩溃"，而不是把后续字节误解成数据。
* **CRC 覆盖整条 payload**：读路径校验，脏数据/位翻转不会静默返回给消费者。
* **偏移量写死在记录里**：日志压缩会重写段文件，保留原始偏移量，消费者位点因此
  不会因为压缩而错位（只会出现空洞，这是压缩型主题的正常语义）。
* **墓碑记录**：``flags`` 的 value 位为 0 表示 value 为 null，即删除标记。

帧头用大端定长结构，单条记录的自描述信息只有 25 字节，1KiB 的消息额外开销约 2.4%。
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass, field
from typing import Iterable

FRAME_HEADER = struct.Struct(">II")  # payload_len, crc32
RECORD_FIXED = struct.Struct(">qqBHIH")  # offset, ts_ms, flags, key_len, value_len, header_count

FLAG_HAS_KEY = 0x01
FLAG_HAS_VALUE = 0x02
FLAG_HAS_HEADERS = 0x04

MAX_PAYLOAD_BYTES = 64 * 1024 * 1024
FIXED_SIZE = RECORD_FIXED.size  # 25


class CorruptRecord(Exception):
    """记录无法解码：截断、长度越界或 CRC 不匹配。"""

    def __init__(self, message: str, *, position: int) -> None:
        super().__init__(message)
        self.position = position


@dataclass(slots=True)
class Record:
    offset: int
    timestamp_ms: int
    key: bytes | None = None
    value: bytes | None = None
    headers: tuple[tuple[str, bytes], ...] = field(default_factory=tuple)

    @property
    def is_tombstone(self) -> bool:
        return self.value is None

    def encoded(self) -> bytes:
        flags = 0
        if self.key is not None:
            flags |= FLAG_HAS_KEY
        if self.value is not None:
            flags |= FLAG_HAS_VALUE
        if self.headers:
            flags |= FLAG_HAS_HEADERS
        key = self.key or b""
        value = self.value or b""
        head = RECORD_FIXED.pack(
            self.offset,
            self.timestamp_ms,
            flags,
            len(key),
            len(value),
            len(self.headers),
        )
        parts = [head, key, value]
        for name, raw in self.headers:
            name_bytes = name.encode("utf-8")
            parts.append(struct.pack(">H", len(name_bytes)))
            parts.append(name_bytes)
            parts.append(struct.pack(">I", len(raw)))
            parts.append(raw)
        return b"".join(parts)

    @property
    def size(self) -> int:
        return FIXED_SIZE + len(self.key or b"") + len(self.value or b"") + sum(
            6 + len(name.encode("utf-8")) + len(raw) for name, raw in self.headers
        )


def frame(payload: bytes) -> bytes:
    return FRAME_HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload


def encode_record(record: Record) -> bytes:
    return frame(record.encoded())


def decode_payload(buf: bytes | memoryview, position: int = 0) -> tuple[Record, int]:
    """从 ``buf[position:]`` 解出一条记录，返回 (record, 下一条的起始位置)。"""

    if len(buf) - position < FIXED_SIZE:
        raise CorruptRecord("payload 长度不足固定头", position=position)
    offset, ts_ms, flags, key_len, value_len, header_count = RECORD_FIXED.unpack_from(buf, position)
    cursor = position + FIXED_SIZE
    end = len(buf)
    if cursor + key_len + value_len > end:
        raise CorruptRecord("key/value 长度越过 payload 边界", position=position)
    key = bytes(buf[cursor : cursor + key_len]) if flags & FLAG_HAS_KEY else None
    cursor += key_len
    value = bytes(buf[cursor : cursor + value_len]) if flags & FLAG_HAS_VALUE else None
    cursor += value_len
    headers: list[tuple[str, bytes]] = []
    if flags & FLAG_HAS_HEADERS:
        if cursor + 2 * header_count > end:
            raise CorruptRecord("header 数量越过 payload 边界", position=position)
        for _ in range(header_count):
            (name_len,) = struct.unpack_from(">H", buf, cursor)
            cursor += 2
            if cursor + name_len + 4 > end:
                raise CorruptRecord("header 名称越界", position=position)
            name = bytes(buf[cursor : cursor + name_len]).decode("utf-8", "replace")
            cursor += name_len
            (raw_len,) = struct.unpack_from(">I", buf, cursor)
            cursor += 4
            if cursor + raw_len > end:
                raise CorruptRecord("header 值越界", position=position)
            headers.append((name, bytes(buf[cursor : cursor + raw_len])))
            cursor += raw_len
    return Record(offset=offset, timestamp_ms=ts_ms, key=key, value=value, headers=tuple(headers)), cursor


def read_frame(handle, position: int) -> tuple[Record, int, int] | None:
    """从文件句柄的 ``position`` 读取一帧。

    返回 ``(record, next_position, frame_bytes)``；到达文件尾返回 ``None``；
    帧不完整或 CRC 失败抛 :class:`CorruptRecord`（调用方据此判断尾部撕裂）。
    """

    handle.seek(position)
    head = handle.read(FRAME_HEADER.size)
    if not head:
        return None
    if len(head) < FRAME_HEADER.size:
        raise CorruptRecord("帧头不完整", position=position)
    payload_len, crc = FRAME_HEADER.unpack(head)
    if payload_len == 0 or payload_len > MAX_PAYLOAD_BYTES:
        raise CorruptRecord(f"非法帧长度 {payload_len}", position=position)
    payload = handle.read(payload_len)
    if len(payload) < payload_len:
        raise CorruptRecord("payload 不完整", position=position)
    if zlib.crc32(payload) & 0xFFFFFFFF != crc:
        raise CorruptRecord("CRC 校验失败", position=position)
    record, consumed = decode_payload(payload, 0)
    if consumed != payload_len:
        raise CorruptRecord("payload 尾部有多余字节", position=position)
    return record, position + FRAME_HEADER.size + payload_len, FRAME_HEADER.size + payload_len


def encode_headers(pairs: Iterable[tuple[str, bytes]] | dict[str, str] | None) -> tuple[tuple[str, bytes], ...]:
    if pairs is None:
        return ()
    if isinstance(pairs, dict):
        return tuple((str(k), _as_bytes(v)) for k, v in pairs.items())
    return tuple((str(k), _as_bytes(v)) for k, v in pairs)


def _as_bytes(value: bytes | bytearray | str) -> bytes:
    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(value)

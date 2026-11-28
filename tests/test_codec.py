"""编码层：往返一致性、边界、损坏检测。"""

from __future__ import annotations

import io

import pytest

from spindle.storage.codec import (
    CorruptRecord,
    Record,
    decode_payload,
    encode_record,
    frame,
    read_frame,
)


def test_roundtrip_plain():
    rec = Record(offset=7, timestamp_ms=1700000000123, key=b"user-1", value=b'{"a":1}')
    raw = encode_record(rec)
    handle = io.BytesIO(raw)
    got, next_pos, size = read_frame(handle, 0)
    assert got == rec
    assert next_pos == len(raw)
    assert size == len(raw)


def test_roundtrip_headers_and_empty_value():
    rec = Record(
        offset=1,
        timestamp_ms=1,
        key=None,
        value=b"",
        headers=(("trace-id", b"abc"), ("来源", b"test")),
    )
    got, _, _ = read_frame(io.BytesIO(encode_record(rec)), 0)
    assert got.headers == (("trace-id", b"abc"), ("来源", b"test"))
    assert got.value == b""
    assert got.key is None
    assert not got.is_tombstone


def test_tombstone_has_no_value():
    rec = Record(offset=3, timestamp_ms=2, key=b"k", value=None)
    got, _, _ = read_frame(io.BytesIO(encode_record(rec)), 0)
    assert got.is_tombstone
    assert got.value is None


def test_size_property_matches_encoded_frame():
    rec = Record(offset=0, timestamp_ms=0, key=b"abc", value=b"x" * 100, headers=(("h", b"v"),))
    assert len(encode_record(rec)) == 8 + rec.size


def test_large_value_roundtrip():
    payload = b"\x00" * (200 * 1024)
    rec = Record(offset=9, timestamp_ms=5, value=payload)
    got, _, _ = read_frame(io.BytesIO(encode_record(rec)), 0)
    assert got.value == payload


def test_crc_mismatch_detected():
    raw = bytearray(encode_record(Record(offset=0, timestamp_ms=0, value=b"hello")))
    raw[-1] ^= 0xFF
    with pytest.raises(CorruptRecord) as exc:
        read_frame(io.BytesIO(bytes(raw)), 0)
    assert exc.value.position == 0


def test_truncated_payload_detected():
    raw = encode_record(Record(offset=0, timestamp_ms=0, value=b"hello world"))
    with pytest.raises(CorruptRecord):
        read_frame(io.BytesIO(raw[: len(raw) - 3]), 0)


def test_truncated_frame_header_detected():
    raw = encode_record(Record(offset=0, timestamp_ms=0, value=b"x"))
    with pytest.raises(CorruptRecord):
        read_frame(io.BytesIO(raw[:3]), 0)


def test_zero_length_frame_rejected():
    with pytest.raises(CorruptRecord):
        read_frame(io.BytesIO(b"\x00\x00\x00\x00" + b"\x00" * 4), 0)


def test_trailing_garbage_in_payload_detected():
    payload = Record(offset=1, timestamp_ms=1, value=b"v").encoded()
    bad = frame(payload + b"extra")
    with pytest.raises(CorruptRecord):
        read_frame(io.BytesIO(bad), 0)


def test_header_length_out_of_bounds():
    payload = Record(offset=1, timestamp_ms=1, value=b"v").encoded()
    # 手工把 header_count 改大，同时保持 CRC 正确（先改再算 CRC）
    import zlib

    tampered = bytearray(payload)
    tampered[16] |= 0x04  # flags: 声明带 headers，但 header_count 与实际不符
    tampered[8 + 8 + 1 + 2 + 4 : 8 + 8 + 1 + 2 + 4 + 2] = (5).to_bytes(2, "big")
    framed = frame(bytes(tampered))
    assert zlib.crc32(bytes(tampered)) & 0xFFFFFFFF == int.from_bytes(framed[4:8], "big")
    with pytest.raises(CorruptRecord):
        read_frame(io.BytesIO(framed), 0)


def test_decode_payload_position_offset():
    first = Record(offset=0, timestamp_ms=0, value=b"a").encoded()
    second = Record(offset=1, timestamp_ms=0, value=b"b").encoded()
    buffer = first + second
    rec1, pos = decode_payload(buffer, 0)
    rec2, pos2 = decode_payload(buffer, pos)
    assert (rec1.value, rec2.value) == (b"a", b"b")
    assert pos2 == len(buffer)


def test_read_frame_returns_none_at_eof():
    assert read_frame(io.BytesIO(b""), 0) is None

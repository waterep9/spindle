"""分区日志：追加、读取、段滚动、崩溃恢复、保留期、压缩。"""

from __future__ import annotations

import threading
import time

import pytest

from spindle.errors import OffsetOutOfRange, StorageCorruption
from spindle.storage.codec import Record
from spindle.storage.partition import SEGMENT_HEADER_SIZE, PartitionLog


def make_log(tmp_path, *, segment_bytes=4096, index_interval=128, fsync=False) -> PartitionLog:
    return PartitionLog(
        tmp_path / "0",
        partition=0,
        segment_bytes=segment_bytes,
        index_interval_bytes=index_interval,
        fsync=fsync,
    ).open()


def rec(ts: int = 1000, key: bytes | None = None, value: bytes | None = None) -> Record:
    return Record(offset=-1, timestamp_ms=ts, key=key, value=value)


def pad(n: int) -> bytes:
    return b"x" * n


def test_append_assigns_sequential_offsets(tmp_path):
    log = make_log(tmp_path)
    assert log.append([rec(value=b"a"), rec(value=b"b")]) == [0, 1]
    assert log.append([rec(value=b"c")]) == [2]
    assert log.next_offset == 3
    log.close()


def test_read_all_and_next_offset(tmp_path):
    log = make_log(tmp_path)
    log.append([rec(value=f"v{i}".encode()) for i in range(5)])
    records, next_offset = log.read(0)
    assert [r.value for r in records] == [b"v0", b"v1", b"v2", b"v3", b"v4"]
    assert next_offset == 5
    assert log.read(5) == ([], 5)
    log.close()


def test_read_from_middle_and_limit(tmp_path):
    log = make_log(tmp_path)
    log.append([rec(value=f"v{i}".encode()) for i in range(10)])
    records, next_offset = log.read(4, max_records=3)
    assert [r.offset for r in records] == [4, 5, 6]
    assert next_offset == 7
    log.close()


def test_max_bytes_returns_at_least_one_record(tmp_path):
    log = make_log(tmp_path)
    log.append([rec(value=pad(300)) for _ in range(4)])
    records, _ = log.read(0, max_bytes=10)
    assert len(records) == 1
    records, _ = log.read(0, max_bytes=400)
    assert len(records) == 1
    records, _ = log.read(0, max_bytes=800)
    assert len(records) == 2
    log.close()


def test_segments_roll_and_state(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    log.append([rec(value=pad(400)) for _ in range(40)])
    state = log.state()
    assert len(state["segments"]) > 2
    assert state["segments"][0]["closed"] is True
    assert state["segments"][-1]["closed"] is False
    assert sum(seg["records"] for seg in state["segments"]) == 40
    log.close()


def test_read_across_segments_in_order(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    log.append([rec(value=f"{i:04d}".encode() + pad(300)) for i in range(60)])
    records, next_offset = log.read(0, max_records=1000)
    assert [r.offset for r in records] == list(range(60))
    assert next_offset == 60
    log.close()


def test_reopen_restores_state_and_only_scans_active_segment(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    log.append([rec(value=pad(400)) for _ in range(40)])
    expected_next = log.next_offset
    log.close()

    reopened = make_log(tmp_path, segment_bytes=4096)
    assert reopened.next_offset == expected_next
    records, _ = reopened.read(0, max_records=1000)
    assert len(records) == 40
    # 封闭段从 .idx 恢复，只有活动段需要重扫
    assert reopened.scanned_segments == 1
    reopened.close()


def test_torn_tail_is_truncated_on_recovery(tmp_path):
    log = make_log(tmp_path)
    log.append([rec(value=b"a"), rec(value=b"b")])
    log.close()

    active = next((tmp_path / "0").glob("*.log"))
    size_before = active.stat().st_size
    with active.open("ab") as handle:
        handle.write(b"GARBAGE")

    reopened = make_log(tmp_path)
    assert reopened.truncated_bytes == 7
    assert active.stat().st_size == size_before
    records, _ = reopened.read(0)
    assert [r.value for r in records] == [b"a", b"b"]
    assert reopened.next_offset == 2
    reopened.close()


def test_partial_record_truncated_on_recovery(tmp_path):
    log = make_log(tmp_path)
    log.append([rec(value=pad(100)) for _ in range(3)])
    log.close()
    active = next((tmp_path / "0").glob("*.log"))
    raw = active.read_bytes()
    active.write_bytes(raw[:-20])  # 最后一条记录少 20 字节

    reopened = make_log(tmp_path)
    # 截断从最后一个完整帧之后开始：整条残缺记录（133B 帧）里只剩 113B 被丢弃
    assert reopened.truncated_bytes == 133 - 20
    assert reopened.next_offset == 2  # 前两条完整保留
    records, _ = reopened.read(0)
    assert len(records) == 2
    reopened.close()


def test_corrupt_closed_segment_reported_and_skipped(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    log.append([rec(value=pad(400)) for _ in range(30)])
    log.close()

    segments = sorted((tmp_path / "0").glob("*.log"))
    assert len(segments) >= 2
    target = segments[0]
    raw = bytearray(target.read_bytes())
    raw[-1] ^= 0xFF
    target.write_bytes(bytes(raw))

    reopened = make_log(tmp_path, segment_bytes=4096)
    report = reopened.verify()
    assert report["degraded"] is True
    assert report["damaged_segments"]
    records, _ = reopened.read(0, max_records=1000)
    assert len(records) < 30  # 损坏点之后不再返回脏数据
    boundary = next(seg["corrupt_at"] for seg in reopened.state()["segments"] if seg["corrupt_at"] is not None)
    with pytest.raises(StorageCorruption):
        reopened.read(boundary)  # 不允许静默跳过损坏区间
    with pytest.raises(StorageCorruption):
        reopened.compact()  # 压缩会永久丢数据，必须由人决策
    reopened.close()


def test_offset_out_of_range_after_retention(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    log.append([rec(ts=1000, value=pad(400)) for _ in range(30)])
    deleted = log.enforce_retention(retention_ms=10, retention_bytes=10**9, now_ms=1000 + 10_000)
    assert deleted > 0
    first = log.first_offset
    assert first > 0
    with pytest.raises(OffsetOutOfRange):
        log.read(0)
    log.close()


def test_retention_never_deletes_active_segment(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    log.append([rec(ts=1000, value=pad(400)) for _ in range(12)])
    deleted = log.enforce_retention(retention_ms=10, retention_bytes=10**9, now_ms=10**9)
    assert deleted >= 1
    assert len(log.state()["segments"]) == 1
    assert log.next_offset == 12
    log.close()


def test_retention_by_size(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    log.append([rec(ts=1000, value=pad(400)) for _ in range(60)])
    before = log.state()["size_bytes"]
    deleted = log.enforce_retention(retention_ms=10**9, retention_bytes=5000, now_ms=2000)
    assert deleted > 0
    assert log.state()["size_bytes"] < before
    log.close()


def test_compaction_keeps_latest_per_key(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    batch = []
    for i in range(45):
        key = [b"a", b"b", b"c"][i % 3]
        batch.append(rec(key=key, value=f"{key.decode()}-{i}".encode() + pad(80)))
    log.append(batch)
    next_before = log.next_offset
    assert len(log.state()["segments"]) > 1
    # 追加一条装不下的大记录，强制滚动，让前 45 条全部落在封闭段里
    log.append([rec(key=b"z", value=pad(4000))])
    closed_records = sum(seg["records"] for seg in log.state()["segments"][:-1])
    assert closed_records == 45

    result = log.compact()
    assert result["records_in"] == 45
    assert result["records_out"] == 3

    records, _ = log.read(log.first_offset, max_records=100)
    kept = [r for r in records if r.key != b"z"]
    assert [(r.key, r.value.split(b"-")[0]) for r in kept] == [(b"a", b"a"), (b"b", b"b"), (b"c", b"c")]
    assert [r.offset for r in kept] == [42, 43, 44]
    assert records[-1].key == b"z"  # 活动段不受压缩影响
    assert log.first_offset == 42
    assert log.next_offset == next_before + 1  # 压缩不改写位点空间，只留下空洞
    log.close()


def test_compaction_keeps_tombstone_and_unkeyed_records(tmp_path):
    log = make_log(tmp_path, segment_bytes=4096)
    log.append(
        [
            rec(key=b"k", value=pad(300)),
            rec(key=None, value=pad(300)),
            rec(key=b"k", value=None),
            rec(key=b"other", value=pad(300)),
            rec(key=b"other", value=pad(300)),
        ]
    )
    log.append([rec(key=None, value=pad(300)) for _ in range(20)])  # 触发滚动，保证有封闭段
    result = log.compact()
    assert result["records_out"] < result["records_in"]
    records, _ = log.read(log.first_offset, max_records=1000)
    keys = [(r.key, r.value is None) for r in records]
    assert (b"k", True) in keys
    assert sum(1 for k, _ in keys if k is None) >= 2
    log.close()


def test_compaction_is_noop_without_closed_segments(tmp_path):
    log = make_log(tmp_path)
    log.append([rec(value=b"a")])
    assert log.compact() == {"segments": 0, "records_in": 0, "records_out": 0}
    log.close()


def test_delete_files_removes_data(tmp_path):
    log = make_log(tmp_path)
    log.append([rec(value=b"a")])
    log.delete_files()
    assert not list((tmp_path / "0").glob("*.log"))
    log.close()


def test_wait_for_data_timeout_and_wakeup(tmp_path):
    log = make_log(tmp_path)
    started = time.monotonic()
    assert log.wait_for_data(0, timeout_s=0.15) is False
    assert time.monotonic() - started >= 0.14

    def writer():
        time.sleep(0.05)
        log.append([rec(value=b"late")])

    thread = threading.Thread(target=writer)
    thread.start()
    assert log.wait_for_data(0, timeout_s=2.0) is True
    thread.join()
    records, _ = log.read(0)
    assert records[0].value == b"late"
    log.close()


def test_sparse_index_is_used_and_sparse(tmp_path):
    log = make_log(tmp_path, segment_bytes=64 * 1024, index_interval=256)
    log.append([rec(value=pad(200)) for _ in range(100)])
    segment = log.state()["segments"][0]
    assert segment["records"] == 100
    seg_obj = log._segments[0]
    assert 1 < len(seg_obj.index) < 100
    assert seg_obj.position_for(99) > seg_obj.position_for(0)
    records, _ = log.read(99)
    assert records[0].offset == 99
    log.close()


def test_segment_header_written(tmp_path):
    log = make_log(tmp_path)
    log.append([rec(value=b"a")])
    log.close()
    path = next((tmp_path / "0").glob("*.log"))
    # 段头 16B + 帧头 8B + (固定头 25B + value 1B)
    assert path.stat().st_size == SEGMENT_HEADER_SIZE + 8 + 25 + 1

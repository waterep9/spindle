"""单分区追加日志。

一个分区 = 一个目录下若干**不可变段文件**（``<base_offset>.log``）。只有最后一个段
（活动段）会被追加写，写满即滚动出新段。这个结构让"顺序写 + 顺序读"成为常态，
同时把"删除过期数据"简化为"删整个文件"，不需要原地改写。

配套的 ``.idx`` 是**稀疏索引**：每积累 ``index_interval_bytes`` 字节记一个
``(offset, position)``，读请求先用二分找到最近的位置再顺序扫描，避免每次读都从头扫。

恢复策略：进程崩溃可能在活动段尾部留下半条记录。打开分区时对活动段做一次扫描，
在第一个 CRC 失败/截断的位置截断文件——只丢弃尾部未完成的写，已 fsync 的数据不动。
封闭段不重扫，直接信任 ``.idx``（它的 mtime 晚于段文件才有效），这样重启成本与
历史数据量无关。
"""

from __future__ import annotations

import logging
import os
import struct
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Sequence

from ..errors import OffsetOutOfRange, StorageCorruption
from .codec import CorruptRecord, Record, encode_record, read_frame

LOGGER = logging.getLogger("spindle.storage")

SEGMENT_MAGIC = b"SPNDL1\n"
SEGMENT_HEADER_SIZE = 16
INDEX_MAGIC = b"SPIDX2\n"
INDEX_HEADER = struct.Struct(">qqqqqqi")
INDEX_ENTRY = struct.Struct(">qq")


@dataclass
class Segment:
    base_offset: int
    path: Path
    size: int = SEGMENT_HEADER_SIZE
    first_offset: int = -1
    last_offset: int = -1
    record_count: int = 0
    first_ts: int = -1
    last_ts: int = -1
    valid_end: int = SEGMENT_HEADER_SIZE
    index: list[tuple[int, int]] = field(default_factory=list)
    closed: bool = False
    degraded: bool = False
    # 损坏点对应的位点（该段最后一条可读记录 + 1）。非 None 表示这段里有读不过去的洞，
    # 读到此处必须停下，绝不静默跳过——跳过会让消费者无感知地丢一段数据。
    corrupt_at: int | None = None

    @property
    def idx_path(self) -> Path:
        return self.path.with_suffix(".idx")

    def position_for(self, offset: int) -> int:
        """二分稀疏索引，返回不大于 ``offset`` 的最近记录位置。"""
        if not self.index:
            return SEGMENT_HEADER_SIZE
        lo, hi = 0, len(self.index) - 1
        best = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            if self.index[mid][0] <= offset:
                best = mid
                lo = mid + 1
            else:
                hi = mid - 1
        return self.index[best][1]

    def to_dict(self) -> dict[str, object]:
        return {
            "base_offset": self.base_offset,
            "records": self.record_count,
            "bytes": self.size,
            "first_offset": self.first_offset,
            "last_offset": self.last_offset,
            "first_ts": self.first_ts,
            "last_ts": self.last_ts,
            "closed": self.closed,
            "degraded": self.degraded,
            "corrupt_at": self.corrupt_at,
        }


def _scan_segment(path: Path, index_interval: int) -> Segment:
    """完整扫描一个段，返回统计与稀疏索引；遇到撕裂尾就停在最后一个完整帧。"""

    seg = Segment(base_offset=_parse_base(path), path=path)
    with path.open("rb") as handle:
        head = handle.read(SEGMENT_HEADER_SIZE)
        if len(head) < SEGMENT_HEADER_SIZE or not head.startswith(SEGMENT_MAGIC):
            raise StorageCorruption(f"段文件头损坏: {path.name}")
        pos = SEGMENT_HEADER_SIZE
        valid_end = SEGMENT_HEADER_SIZE
        while True:
            try:
                got = read_frame(handle, pos)
            except CorruptRecord as exc:
                LOGGER.warning("段 %s 在 %s 处发现损坏记录: %s", path.name, exc.position, exc)
                # 只有"损坏点不在文件末尾"才算真正的中间损坏；末尾属正常撕裂尾
                seg.degraded = pos != os.path.getsize(path)
                if seg.degraded:
                    seg.corrupt_at = (seg.last_offset + 1) if seg.record_count else seg.base_offset
                break
            if got is None:
                break
            record, next_pos, _ = got
            if seg.first_offset < 0:
                seg.first_offset = record.offset
                seg.first_ts = record.timestamp_ms
                seg.index.append((record.offset, pos))
            elif pos - seg.index[-1][1] >= index_interval:
                seg.index.append((record.offset, pos))
            seg.last_offset = record.offset
            seg.last_ts = record.timestamp_ms
            seg.record_count += 1
            pos = next_pos
            valid_end = pos
    seg.valid_end = valid_end
    seg.size = os.path.getsize(path)
    return seg


def _parse_base(path: Path) -> int:
    try:
        return int(path.stem)
    except ValueError as exc:  # pragma: no cover - 目录被外部污染
        raise StorageCorruption(f"非法段文件名: {path.name}") from exc


def _segment_name(base_offset: int) -> str:
    return f"{base_offset:020d}.log"


def _read_index(path: Path) -> tuple[Segment, bool] | None:
    """尝试从 ``.idx`` 恢复段统计，全部校验通过才信任它。"""

    idx = path.with_suffix(".idx")
    if not idx.exists():
        return None
    try:
        if idx.stat().st_mtime < path.stat().st_mtime:
            return None
        with idx.open("rb") as handle:
            blob = handle.read()
    except OSError:
        return None
    if len(blob) < len(INDEX_MAGIC) + INDEX_HEADER.size or not blob.startswith(INDEX_MAGIC):
        return None
    first_offset, last_offset, count, first_ts, last_ts, valid_end, entries = INDEX_HEADER.unpack_from(
        blob, len(INDEX_MAGIC)
    )
    cursor = len(INDEX_MAGIC) + INDEX_HEADER.size
    size = os.path.getsize(path)
    if entries < 0 or cursor + entries * INDEX_ENTRY.size != len(blob):
        return None
    if valid_end > size:
        return None
    index: list[tuple[int, int]] = []
    for _ in range(entries):
        offset, position = INDEX_ENTRY.unpack_from(blob, cursor)
        cursor += INDEX_ENTRY.size
        if position < SEGMENT_HEADER_SIZE or position > size:
            return None
        index.append((offset, position))
    seg = Segment(
        base_offset=_parse_base(path),
        path=path,
        size=size,
        first_offset=first_offset,
        last_offset=last_offset,
        record_count=count,
        first_ts=first_ts,
        last_ts=last_ts,
        valid_end=valid_end,
        index=index,
        closed=True,
    )
    if valid_end < size:
        seg.degraded = True
        seg.corrupt_at = (last_offset + 1) if count else seg.base_offset
    return seg, False


def _write_index(seg: Segment) -> None:
    tmp = seg.idx_path.with_suffix(".idx.tmp")
    with tmp.open("wb") as handle:
        handle.write(INDEX_MAGIC)
        handle.write(
            INDEX_HEADER.pack(
                seg.first_offset,
                seg.last_offset,
                seg.record_count,
                seg.first_ts,
                seg.last_ts,
                seg.valid_end,
                len(seg.index),
            )
        )
        for offset, position in seg.index:
            handle.write(INDEX_ENTRY.pack(offset, position))
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, seg.idx_path)


def _create_segment(path: Path, base_offset: int) -> Segment:
    with path.open("wb") as handle:
        handle.write(SEGMENT_MAGIC + b"\x00" * (SEGMENT_HEADER_SIZE - len(SEGMENT_MAGIC)))
        handle.flush()
        os.fsync(handle.fileno())
    return Segment(base_offset=base_offset, path=path, size=SEGMENT_HEADER_SIZE)


class PartitionLog:
    """单分区日志。所有公开方法都在同一把可重入锁下执行，保证段切换与读的一致视图。"""

    def __init__(
        self,
        path: Path,
        partition: int = 0,
        *,
        segment_bytes: int = 4 * 1024 * 1024,
        index_interval_bytes: int = 4096,
        fsync: bool = True,
    ) -> None:
        self.path = path
        self.partition = partition
        self.segment_bytes = max(4096, segment_bytes)
        self.index_interval_bytes = max(64, index_interval_bytes)
        self.fsync = fsync
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._segments: list[Segment] = []
        self._next_offset = 0
        self._size = 0
        self.scanned_segments = 0
        self.truncated_bytes = 0

    # ---------------------------------------------------------------- 生命周期

    def open(self) -> "PartitionLog":
        with self._lock:
            self.path.mkdir(parents=True, exist_ok=True)
            paths = sorted(self.path.glob("*.log"), key=_parse_base)
            segments: list[Segment] = []
            for pos, path in enumerate(paths):
                is_last = pos == len(paths) - 1
                if is_last:
                    seg = _scan_segment(path, self.index_interval_bytes)
                    self.scanned_segments += 1
                else:
                    cached = _read_index(path)
                    if cached is None:
                        seg = _scan_segment(path, self.index_interval_bytes)
                        self.scanned_segments += 1
                        _write_index(seg)
                    else:
                        seg, _ = cached
                seg.closed = not is_last
                segments.append(seg)
            if not segments:
                segments = [_create_segment(self.path / _segment_name(0), 0)]
                self.scanned_segments += 1
            # 撕裂尾修复：只在活动段上截断，封闭段保持只读并标记 degraded
            active = segments[-1]
            if active.size > active.valid_end:
                LOGGER.warning(
                    "分区 %s 活动段尾部撕裂 %d 字节，截断到 offset=%d",
                    self.path,
                    active.size - active.valid_end,
                    active.valid_end,
                )
                self.truncated_bytes += active.size - active.valid_end
                with active.path.open("r+b") as handle:
                    handle.truncate(active.valid_end)
                    handle.flush()
                    os.fsync(handle.fileno())
                active.size = active.valid_end
                # 截断后文件与 valid_end 对齐，不再是"中间损坏"
                active.degraded = False
                active.corrupt_at = None
            for seg in segments[:-1]:
                if seg.degraded:
                    LOGGER.error("分区 %s 封闭段 %s 存在损坏尾部，读取将止于该处", self.path, seg.path.name)
            self._segments = segments
            self._size = sum(seg.size for seg in segments)
            last = segments[-1]
            if last.record_count:
                self._next_offset = last.last_offset + 1
            else:
                self._next_offset = last.base_offset
            return self

    def close(self) -> None:
        with self._lock:
            for seg in self._segments:
                if not seg.closed and seg.record_count:
                    seg.valid_end = seg.size
                    _write_index(seg)

    def delete_files(self) -> None:
        """删除整个分区目录（主题删除时调用）。调用前应确保没有并发读写。"""
        with self._lock:
            for seg in self._segments:
                for path in (seg.path, seg.idx_path):
                    try:
                        path.unlink()
                    except FileNotFoundError:
                        pass
            self._segments = []

    # ---------------------------------------------------------------- 写入

    def append(self, records: Sequence[Record], *, notify: bool = True) -> list[int]:
        if not records:
            return []
        with self._cond:
            prepared: list[tuple[Record, bytes]] = []
            offset = self._next_offset
            for record in records:
                stamped = Record(
                    offset=offset,
                    timestamp_ms=record.timestamp_ms,
                    key=record.key,
                    value=record.value,
                    headers=record.headers,
                )
                prepared.append((stamped, encode_record(stamped)))
                offset += 1
            total = sum(len(blob) for _, blob in prepared)
            # 批次可能大于一个段：按剩余容量切块写入，跨段时滚动。
            # 这样"单批原子性"和"段大小可预测"两个目标可以同时成立。
            idx = 0
            while idx < len(prepared):
                active = self._active()
                space = self.segment_bytes - active.size
                # 单条记录装不下剩余空间时先滚动，避免段被一条大记录撑爆
                if active.record_count and len(prepared[idx][1]) > space:
                    self._roll(active, base_offset=prepared[idx][0].offset)
                    continue
                chunk: list[tuple[Record, bytes]] = []
                used = 0
                while idx < len(prepared):
                    blob_len = len(prepared[idx][1])
                    if chunk and used + blob_len > space:
                        break
                    chunk.append(prepared[idx])
                    used += blob_len
                    idx += 1
                self._write_chunk(active, chunk)
                if idx < len(prepared):
                    self._roll(active, base_offset=prepared[idx][0].offset)

            self._size += total
            self._next_offset = prepared[-1][0].offset + 1
            if notify:
                self._cond.notify_all()
            return [stamped.offset for stamped, _ in prepared]

    def _write_chunk(self, active: Segment, chunk: Sequence[tuple[Record, bytes]]) -> None:
        position = active.size
        with active.path.open("ab") as handle:
            for stamped, blob in chunk:
                if not active.index or position - active.index[-1][1] >= self.index_interval_bytes:
                    active.index.append((stamped.offset, position))
                handle.write(blob)
                position += len(blob)
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())
        active.size = position
        active.valid_end = position
        if active.first_offset < 0:
            active.first_offset = chunk[0][0].offset
            active.first_ts = chunk[0][0].timestamp_ms
        active.last_offset = chunk[-1][0].offset
        active.last_ts = chunk[-1][0].timestamp_ms
        active.record_count += len(chunk)

    def _active(self) -> Segment:
        return self._segments[-1]

    def _roll(self, active: Segment, base_offset: int) -> None:
        active.closed = True
        active.valid_end = active.size
        if active.record_count:
            _write_index(active)
        new_seg = _create_segment(self.path / _segment_name(base_offset), base_offset)
        self._segments.append(new_seg)

    # ---------------------------------------------------------------- 读取

    def read(
        self,
        start_offset: int,
        *,
        max_records: int = 200,
        max_bytes: int = 512 * 1024,
    ) -> tuple[list[Record], int]:
        """读取 ``[start_offset, ...)`` 的记录，返回 (记录列表, 下一读取位点)。"""

        if max_records <= 0:
            raise ValueError("max_records 必须为正")
        with self._lock:
            if not self._segments:
                return [], start_offset
            first = self.first_offset
            if start_offset < first:
                raise OffsetOutOfRange(
                    "起始位点小于分区最早位点",
                    detail={"requested": start_offset, "earliest": first, "latest": self._next_offset},
                )
            out: list[Record] = []
            used = 0
            stalled_at: int | None = None
            cursor_seg = self._segment_for(start_offset)
            idx = self._segments.index(cursor_seg)
            for seg in self._segments[idx:]:
                if len(out) >= max_records or used >= max_bytes:
                    break
                for record in self._iter_segment(seg, start_offset if not out else -1):
                    if record.offset < start_offset:
                        continue
                    if out and (len(out) >= max_records or used + record.size > max_bytes):
                        return out, out[-1].offset + 1
                    out.append(record)
                    used += record.size
                if seg.corrupt_at is not None:
                    # 损坏点之后的数据不可信：要么返回已读到的部分，要么明确报错，
                    # 绝不继续读后面的段（那等于让消费者无感知地跳过一段数据）。
                    if not out and start_offset >= seg.corrupt_at:
                        raise StorageCorruption(
                            "分区存在损坏区间，拒绝跳过读取",
                            detail={
                                "partition": self.partition,
                                "corrupt_at": seg.corrupt_at,
                                "segment": seg.path.name,
                            },
                        )
                    stalled_at = seg.corrupt_at
                    break
            if not out:
                if stalled_at is not None:
                    return [], max(start_offset, stalled_at)
                return [], max(start_offset, self._next_offset)
            return out, out[-1].offset + 1

    def _segment_for(self, offset: int) -> Segment:
        chosen = self._segments[0]
        for seg in self._segments:
            if seg.base_offset <= offset:
                chosen = seg
            else:
                break
        return chosen

    def _iter_segment(self, seg: Segment, start_offset: int) -> Iterable[Record]:
        position = seg.position_for(start_offset) if start_offset >= 0 else SEGMENT_HEADER_SIZE
        last_offset: int | None = None
        with seg.path.open("rb") as handle:
            while True:
                if position >= seg.valid_end:
                    return
                try:
                    got = read_frame(handle, position)
                except CorruptRecord:
                    # 运行期才发现损坏（例如文件被篡改）：把结论写回段对象，
                    # 让本次读取停下、后续读取直接报错，而不是默默跳到下一段。
                    seg.degraded = True
                    seg.corrupt_at = (last_offset + 1) if last_offset is not None else seg.first_offset
                    LOGGER.error("分区 %s 段 %s 在运行期检测到损坏", self.path, seg.path.name)
                    return
                if got is None:
                    return
                record, next_pos, _ = got
                position = next_pos
                last_offset = record.offset
                yield record

    # ---------------------------------------------------------------- 维护

    def enforce_retention(
        self,
        retention_ms: int,
        retention_bytes: int,
        *,
        now_ms: int | None = None,
    ) -> int:
        """按时间与容量回收封闭段。活动段永不删除，保证分区始终可写。"""

        now = now_ms if now_ms is not None else int(time.time() * 1000)
        deleted = 0
        with self._lock:
            while True:
                closed = [seg for seg in self._segments if seg.closed]
                if not closed:
                    break
                oldest = closed[0]
                expired = retention_ms >= 0 and oldest.last_ts >= 0 and oldest.last_ts < now - retention_ms
                over_size = self._size > retention_bytes and len(self._segments) > 1
                if not (expired or over_size):
                    break
                try:
                    oldest.path.unlink()
                except FileNotFoundError:
                    pass
                try:
                    oldest.idx_path.unlink()
                except FileNotFoundError:
                    pass
                self._segments.remove(oldest)
                self._size -= oldest.size
                deleted += 1
        return deleted

    def compact(self) -> dict[str, int]:
        """压缩封闭段：每个 key 只保留最后一次写入（含墓碑）。

        不带 key 的记录无法压缩，原样保留。重写保留原始 offset，因此下游位点不需要搬迁。
        """

        with self._lock:
            closed = [seg for seg in self._segments if seg.closed]
            if not closed:
                return {"segments": 0, "records_in": 0, "records_out": 0}
            broken = [seg.path.name for seg in closed if seg.degraded]
            if broken:
                # 压缩会把"可读部分"重写成新段，等于永久丢弃损坏点之后的数据。
                # 这种决定必须由人来做：先巡检、备份，再决定是否重建。
                raise StorageCorruption(
                    "存在损坏段，拒绝自动压缩",
                    detail={"partition": self.partition, "segments": broken},
                )
            records: list[Record] = []
            for seg in closed:
                records.extend(self._iter_segment(seg, -1))
            total_in = len(records)
            last_index: dict[bytes, int] = {}
            for pos, record in enumerate(records):
                if record.key is not None:
                    last_index[record.key] = pos
            kept: list[Record] = [
                record for pos, record in enumerate(records) if record.key is None or last_index[record.key] == pos
            ]
            if len(kept) == total_in:
                return {"segments": 0, "records_in": total_in, "records_out": total_in}

            chunks: list[list[Record]] = []
            current: list[Record] = []
            size = SEGMENT_HEADER_SIZE
            for record in kept:
                if current and size + record.size > self.segment_bytes:
                    chunks.append(current)
                    current = []
                    size = SEGMENT_HEADER_SIZE
                current.append(record)
                size += record.size
            if current:
                chunks.append(current)

            staged: list[tuple[Path, Path]] = []
            try:
                for chunk in chunks:
                    target = self.path / _segment_name(chunk[0].offset)
                    tmp = target.with_suffix(".log.tmp")
                    with tmp.open("wb") as handle:
                        handle.write(SEGMENT_MAGIC + b"\x00" * (SEGMENT_HEADER_SIZE - len(SEGMENT_MAGIC)))
                        for record in chunk:
                            handle.write(encode_record(record))
                        handle.flush()
                        os.fsync(handle.fileno())
                    staged.append((tmp, target))
            except OSError:
                for tmp, _ in staged:
                    try:
                        tmp.unlink()
                    except FileNotFoundError:
                        pass
                raise

            for seg in closed:
                for path in (seg.path, seg.idx_path):
                    try:
                        path.unlink()
                    except FileNotFoundError:
                        pass
                self._size -= seg.size
                self._segments.remove(seg)
            replaced: list[Segment] = []
            for tmp, target in staged:
                os.replace(tmp, target)
                seg = _scan_segment(target, self.index_interval_bytes)
                seg.closed = True
                _write_index(seg)
                replaced.append(seg)
                self._size += seg.size
            self._segments = replaced + self._segments
            self._segments.sort(key=lambda s: s.base_offset)
            return {"segments": len(replaced), "records_in": total_in, "records_out": len(kept)}

    def verify(self) -> dict[str, object]:
        """独立重扫所有段，用于完整性巡检（不修改数据）。"""

        with self._lock:
            bad: list[str] = []
            records = 0
            for seg in self._segments:
                try:
                    fresh = _scan_segment(seg.path, self.index_interval_bytes)
                except StorageCorruption:
                    bad.append(seg.path.name)
                    continue
                records += fresh.record_count
                if fresh.valid_end != os.path.getsize(seg.path):
                    bad.append(seg.path.name)
            return {
                "partition": self.partition,
                "segments": len(self._segments),
                "records": records,
                "damaged_segments": bad,
                "degraded": bool(bad),
            }

    # ---------------------------------------------------------------- 视图

    @property
    def first_offset(self) -> int:
        with self._lock:
            for seg in self._segments:
                if seg.record_count:
                    return seg.first_offset
            return self._next_offset

    @property
    def next_offset(self) -> int:
        with self._lock:
            return self._next_offset

    @property
    def size_bytes(self) -> int:
        with self._lock:
            return self._size

    def wait_for_data(self, offset: int, timeout_s: float) -> bool:
        """长轮询：等待 ``offset`` 之后出现新数据，返回是否等到。"""

        deadline = time.monotonic() + max(0.0, timeout_s)
        with self._cond:
            while self._next_offset <= offset:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(remaining)
            return True

    def state(self) -> dict[str, object]:
        with self._lock:
            return {
                "partition": self.partition,
                "first_offset": self.first_offset,
                "next_offset": self._next_offset,
                "size_bytes": self._size,
                "segments": [seg.to_dict() for seg in self._segments],
            }

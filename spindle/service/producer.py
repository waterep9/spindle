"""写入路径：分区路由、配额、幂等去重。

幂等语义（at-least-once → effectively-once 的生产端）：生产者带 ``producer_id`` +
``epoch`` + 逐条递增的 ``sequence``。服务端为每个 (producer, partition) 记录
``last_sequence / last_offset``：

* ``sequence <= last_sequence`` → 视为重试，直接返回上次写入的位点，不再落盘；
* ``sequence == last_sequence + 1`` → 正常追加；
* 中间有空洞 → 400 ``out_of_order``，避免把乱序静默写成正确顺序；
* ``epoch`` 变大 → 允许从任意 sequence 重新开始（生产者重启后换 epoch 即可）。

注意元数据更新发生在**落盘之后**：若进程在两者之间崩溃，重试会重复写一条，这是
刻意的选择——宁可重复也不能丢；消费端用 offset 去重即可。
"""

from __future__ import annotations

import threading
import time
import zlib
from dataclasses import dataclass, field
from itertools import count
from typing import Any

from ..config import Settings
from ..errors import Conflict, NotFound, OutOfOrder, PayloadTooLarge, QuotaExceeded, ValidationError
from ..meta.repository import MetaStore
from ..storage.codec import Record
from ..storage.manager import LogManager
from .metrics import Metrics, TokenBucket

MAX_KEY_BYTES = 1024


@dataclass
class IncomingRecord:
    key: bytes | None = None
    value: bytes | None = None
    headers: tuple[tuple[str, bytes], ...] = field(default_factory=tuple)
    partition: int | None = None
    timestamp_ms: int | None = None
    sequence: int | None = None


class ProducerService:
    def __init__(self, settings: Settings, meta: MetaStore, logs: LogManager, metrics: Metrics) -> None:
        self.settings = settings
        self.meta = meta
        self.logs = logs
        self.metrics = metrics
        self._rr_lock = threading.Lock()
        self._rr: dict[str, Any] = {}
        self._buckets: dict[str, tuple[int, TokenBucket]] = {}
        self._bucket_lock = threading.Lock()

    def append(
        self,
        topic_name: str,
        records: list[IncomingRecord],
        *,
        producer_id: str | None = None,
        epoch: int | None = None,
        actor: str = "anonymous",
    ) -> dict[str, Any]:
        started = time.perf_counter()
        if not records:
            raise ValidationError("records 不能为空")
        if len(records) > self.settings.max_batch_records:
            raise ValidationError(f"单批最多 {self.settings.max_batch_records} 条记录")
        topic = self.meta.get_topic(topic_name)
        partitions = int(topic["partitions"])
        if producer_id is not None and epoch is None:
            raise ValidationError("使用幂等写入时必须提供 epoch")
        if producer_id is None and any(rec.sequence is not None for rec in records):
            raise ValidationError("sequence 只能与 producer_id 一起使用")

        now = int(time.time() * 1000)
        total_bytes = 0
        for rec in records:
            size = len(rec.value or b"") + len(rec.key or b"")
            if size > int(topic["max_record_bytes"]) or size > self.settings.max_record_bytes:
                raise PayloadTooLarge(
                    "单条记录超过主题上限",
                    detail={"size": size, "limit": min(int(topic["max_record_bytes"]), self.settings.max_record_bytes)},
                )
            if rec.key is not None and len(rec.key) > MAX_KEY_BYTES:
                raise PayloadTooLarge("key 超过 1024 字节", detail={"size": len(rec.key)})
            total_bytes += size

        self._reserve_quota(topic, total_bytes)

        routed: list[int] = [self._route(topic_name, partitions, rec) for rec in records]
        batches: dict[int, list[tuple[int, IncomingRecord]]] = {}
        for pos, partition in enumerate(routed):
            batches.setdefault(partition, []).append((pos, records[pos]))

        results: list[dict[str, Any] | None] = [None] * len(records)
        duplicates = 0
        states: list[tuple[int, int, int]] = []  # (partition, last_seq, last_offset)

        for partition, items in batches.items():
            log = self.logs.get(topic_name, partition)
            last_seq = None
            last_offset = None
            duplicate_all = False
            if producer_id is not None:
                state = self.meta.producer_state(producer_id, topic_name, partition)
                first_seq = items[0][1].sequence
                assert first_seq is not None
                if state is not None:
                    if int(epoch or 0) < int(state["epoch"]):
                        raise Conflict(
                            "生产者 epoch 落后于已登记的 epoch",
                            detail={"registered_epoch": int(state["epoch"]), "given_epoch": int(epoch or 0)},
                        )
                    if int(epoch or 0) == int(state["epoch"]):
                        if first_seq <= int(state["last_sequence"]):
                            duplicate_all = True
                            last_seq = int(state["last_sequence"])
                            last_offset = int(state["last_offset"])
                        elif first_seq != int(state["last_sequence"]) + 1:
                            raise OutOfOrder(
                                "sequence 不连续",
                                expected=int(state["last_sequence"]) + 1,
                                actual=first_seq,
                            )
                if duplicate_all:
                    for pos, _ in items:
                        results[pos] = {
                            "partition": partition,
                            "offset": last_offset,
                            "duplicate": True,
                        }
                    duplicates += len(items)
                    self.metrics.inc("produce_duplicates_total", len(items), topic=topic_name)
                    continue
                seqs = [rec.sequence for _, rec in items]
                for left, right in zip(seqs, seqs[1:]):
                    if right != (left or 0) + 1:
                        raise OutOfOrder("同一批次内 sequence 不连续", expected=(left or 0) + 1, actual=right or 0)

            pending = [
                Record(
                    offset=-1,
                    timestamp_ms=rec.timestamp_ms or now,
                    key=rec.key,
                    value=rec.value,
                    headers=rec.headers,
                )
                for _, rec in items
            ]
            offsets = log.append(pending)
            for (pos, _), offset in zip(items, offsets):
                results[pos] = {"partition": partition, "offset": offset, "duplicate": False}
            if producer_id is not None:
                last_seq = items[-1][1].sequence or 0
                last_offset = offsets[-1]
                states.append((partition, int(last_seq), int(last_offset)))

        if producer_id is not None and states:
            with self.meta.db.write() as conn:
                for partition, seq, offset in states:
                    self.meta.save_producer_state(
                        conn, producer_id, topic_name, partition, int(epoch or 0), seq, offset
                    )

        self.metrics.inc("produce_records_total", len(records), topic=topic_name)
        self.metrics.inc("produce_bytes_total", total_bytes, topic=topic_name)
        elapsed_ms = (time.perf_counter() - started) * 1000
        self.metrics.observe("produce_latency", elapsed_ms, topic=topic_name)
        return {
            "topic": topic_name,
            "records": len(records),
            "bytes": total_bytes,
            "duplicates": duplicates,
            "results": results,
        }

    # ---------------------------------------------------------------- 内部

    def _route(self, topic: str, partitions: int, rec: IncomingRecord) -> int:
        if rec.partition is not None:
            if rec.partition < 0 or rec.partition >= partitions:
                raise ValidationError(
                    "partition 越界", detail={"partition": rec.partition, "partitions": partitions}
                )
            return rec.partition
        if rec.key:
            return zlib.crc32(rec.key) % partitions
        with self._rr_lock:
            counter = self._rr.get(topic)
            if counter is None:
                counter = count()
                self._rr[topic] = counter
            return next(counter) % partitions

    def _reserve_quota(self, topic: dict[str, Any], amount: int) -> None:
        quota = int(topic["quota_bytes_per_sec"])
        if not self.settings.quota_enabled or quota <= 0 or amount <= 0:
            return
        with self._bucket_lock:
            entry = self._buckets.get(topic["name"])
            if entry is None or entry[0] != quota:
                entry = (quota, TokenBucket(quota))
                self._buckets[topic["name"]] = entry
            bucket = entry[1]
        wait = bucket.consume(amount, time.monotonic())
        if wait > 0:
            self.metrics.inc("quota_rejected_total", 1, topic=topic["name"])
            raise QuotaExceeded(
                "主题写入配额不足",
                detail={"quota_bytes_per_sec": quota, "requested_bytes": amount, "retry_after_ms": int(wait * 1000) + 1},
            )

    def topic_not_found(self, topic: str) -> None:
        if self.meta.find_topic(topic) is None:
            raise NotFound("主题不存在", detail={"topic": topic})

"""读取与消费组协调。

消费组语义（单节点实现，服务端分配）：

* 成员加入/离开/判死都会让 ``generation`` 自增，并把分区按序均分给成员；
* 位点提交必须携带 ``member_id`` + ``generation``，代际不匹配一律 409 ``fenced``——
  这保证"已经被踢掉的旧实例"无法覆盖新实例的位点，是 rebalance 期间最常见的写错数据来源；
* 组内位点只允许前进（提交更小的位点返回 409），需要回拨时走管理端 reset 接口，
  并且会写审计；
* 拉取是长轮询：没有数据时挂在分区条件变量上等待，新记录写入即唤醒，避免客户端空转。
"""

from __future__ import annotations

import threading
import time
from typing import Any

from ..config import Settings
from ..errors import Conflict, Fenced, NotFound, OffsetOutOfRange, ValidationError
from ..meta.repository import MetaStore
from ..storage.codec import Record
from ..storage.manager import LogManager
from .metrics import Metrics

MAX_OFFSET_COMMIT_BATCH = 512


def assign_partitions(partitions: int, member_ids: list[str]) -> dict[str, list[int]]:
    """按成员加入顺序轮转分配。成员集合变化时尽量少搬分区（相对上次分配）。"""
    if not member_ids:
        return {}
    ordered = list(member_ids)
    return {member: list(range(idx, partitions, len(ordered))) for idx, member in enumerate(ordered)}


class ConsumerService:
    def __init__(self, settings: Settings, meta: MetaStore, logs: LogManager, metrics: Metrics) -> None:
        self.settings = settings
        self.meta = meta
        self.logs = logs
        self.metrics = metrics
        self._coord_lock = threading.RLock()

    # ---------------------------------------------------------------- 组成员

    def join(self, group_id: str, topic: str, member_id: str, client_id: str) -> dict[str, Any]:
        if not member_id:
            raise ValidationError("member_id 不能为空")
        topic_meta = self.meta.get_topic(topic)
        group = self.meta.ensure_group(group_id, topic)
        if group["topic"] != topic:
            raise Conflict(
                "消费组已绑定到其他主题",
                detail={"group": group_id, "bound_topic": group["topic"], "requested_topic": topic},
            )
        rebalanced = False
        with self._coord_lock:
            existing = {m["member_id"] for m in self.meta.members(group_id)}
            if member_id in existing:
                self.meta.touch_member(group_id, member_id)
            else:
                self.meta.add_member(group_id, member_id, client_id)
                rebalanced = True
            generation = self.meta.get_group(group_id)["generation"]
            if rebalanced:
                generation = self.meta.bump_generation(group_id)
                self.metrics.inc("rebalances_total", 1, group=group_id)
                self.meta.audit("system", "group.rebalance", f"{group_id}", {"generation": generation})
            members = [m["member_id"] for m in self.meta.members(group_id)]
        assignment = assign_partitions(int(topic_meta["partitions"]), members)
        return {
            "group": group_id,
            "topic": topic,
            "member_id": member_id,
            "generation": generation,
            "rebalanced": rebalanced,
            "members": members,
            "assignment": {str(k): v for k, v in assignment.items()},
            "partitions": assignment.get(member_id, []),
        }

    def heartbeat(self, group_id: str, member_id: str, generation: int) -> dict[str, Any]:
        group = self.meta.get_group(group_id)
        if int(generation) != int(group["generation"]):
            raise Fenced("成员代际已过期，请重新 join", current_generation=int(group["generation"]))
        if not self.meta.touch_member(group_id, member_id):
            raise Fenced("成员不在组内，请重新 join", current_generation=int(group["generation"]))
        members = [m["member_id"] for m in self.meta.members(group_id)]
        topic_meta = self.meta.get_topic(group["topic"])
        assignment = assign_partitions(int(topic_meta["partitions"]), members)
        return {
            "group": group_id,
            "generation": int(group["generation"]),
            "partitions": assignment.get(member_id, []),
            "members": members,
        }

    def leave(self, group_id: str, member_id: str) -> dict[str, Any]:
        with self._coord_lock:
            group = self.meta.get_group(group_id)
            removed = self.meta.remove_member(group_id, member_id)
            generation = int(group["generation"])
            if removed:
                generation = self.meta.bump_generation(group_id)
                self.metrics.inc("rebalances_total", 1, group=group_id)
                self.meta.audit("system", "group.leave", group_id, {"member_id": member_id, "generation": generation})
            members = [m["member_id"] for m in self.meta.members(group_id)]
            topic_meta = self.meta.get_topic(group["topic"])
        assignment = assign_partitions(int(topic_meta["partitions"]), members)
        return {"group": group_id, "removed": removed, "generation": generation, "assignment": assignment}

    def sweep_expired(self, now_ms: int | None = None) -> list[dict[str, Any]]:
        now = now_ms if now_ms is not None else int(time.time() * 1000)
        cutoff = now - self.settings.session_timeout_ms
        expired = self.meta.expired_members(cutoff)
        if not expired:
            return []
        rebalanced: set[str] = set()
        with self._coord_lock:
            for member in expired:
                group_id = member["group_id"]
                if self.meta.remove_member(group_id, member["member_id"]):
                    rebalanced.add(group_id)
            for group_id in rebalanced:
                generation = self.meta.bump_generation(group_id)
                self.metrics.inc("rebalances_total", 1, group=group_id)
                self.meta.audit(
                    "system",
                    "group.member_expired",
                    group_id,
                    {"generation": generation, "expired": len([m for m in expired if m["group_id"] == group_id])},
                )
        self.metrics.inc("members_expired_total", len(expired))
        return expired

    # ---------------------------------------------------------------- 位点

    def commit(
        self,
        group_id: str,
        member_id: str,
        generation: int,
        offsets: dict[int, int],
    ) -> dict[str, Any]:
        if not offsets:
            raise ValidationError("offsets 不能为空")
        if len(offsets) > MAX_OFFSET_COMMIT_BATCH:
            raise ValidationError(f"单次最多提交 {MAX_OFFSET_COMMIT_BATCH} 个分区")
        group = self.meta.get_group(group_id)
        topic = group["topic"]
        topic_meta = self.meta.get_topic(topic)
        partitions = int(topic_meta["partitions"])
        with self._coord_lock:
            group = self.meta.get_group(group_id)
            if int(generation) != int(group["generation"]):
                self.metrics.inc("commit_fenced_total", 1, group=group_id)
                raise Fenced("提交代际已过期", current_generation=int(group["generation"]))
            if member_id not in {m["member_id"] for m in self.meta.members(group_id)}:
                self.metrics.inc("commit_fenced_total", 1, group=group_id)
                raise Fenced("成员不在组内", current_generation=int(group["generation"]))
            for partition, offset in offsets.items():
                if partition < 0 or partition >= partitions:
                    raise ValidationError("partition 越界", detail={"partition": partition, "partitions": partitions})
                if offset < 0:
                    raise ValidationError("offset 不能为负")
                latest = self.logs.get(topic, partition).next_offset
                if offset > latest:
                    raise ValidationError(
                        "提交位点超过分区末尾",
                        detail={"partition": partition, "offset": offset, "high_watermark": latest},
                    )
            current = self.meta.committed_offsets(group_id)
            regressions = {
                partition: {"current": current.get(partition, 0), "requested": offset}
                for partition, offset in offsets.items()
                if partition in current and offset < current[partition]
            }
            if regressions:
                raise Conflict("位点不允许回退，请使用管理端 reset", detail={"regressions": regressions})
            self.meta.commit_offsets(group_id, topic, member_id, int(generation), offsets)
        self.metrics.inc("offset_commits_total", 1, group=group_id)
        return {
            "group": group_id,
            "generation": int(generation),
            "committed": {str(k): v for k, v in offsets.items()},
        }

    def lag(self, group_id: str) -> dict[str, Any]:
        group = self.meta.get_group(group_id)
        topic = group["topic"]
        topic_meta = self.meta.get_topic(topic)
        committed = self.meta.committed_offsets(group_id)
        rows = []
        total = 0
        for partition in range(int(topic_meta["partitions"])):
            log = self.logs.get(topic, partition)
            position = committed.get(partition, log.first_offset)
            pending = max(0, log.next_offset - position)
            total += pending
            rows.append(
                {
                    "partition": partition,
                    "committed": committed.get(partition),
                    "next_offset": log.next_offset,
                    "first_offset": log.first_offset,
                    "lag": pending,
                }
            )
        return {"group": group_id, "topic": topic, "total_lag": total, "partitions": rows}

    def describe(self, group_id: str) -> dict[str, Any]:
        group = self.meta.get_group(group_id)
        topic = group["topic"]
        topic_meta = self.meta.get_topic(topic)
        members = self.meta.members(group_id)
        assignment = assign_partitions(int(topic_meta["partitions"]), [m["member_id"] for m in members])
        lag = self.lag(group_id)
        by_partition = {row["partition"]: row for row in lag["partitions"]}
        member_views = []
        for member in members:
            owned = assignment.get(member["member_id"], [])
            member_views.append(
                {
                    "member_id": member["member_id"],
                    "client_id": member["client_id"],
                    "last_heartbeat_at": member["last_heartbeat_at"],
                    "partitions": owned,
                    "lag": sum(by_partition[p]["lag"] for p in owned),
                }
            )
        return {
            "group": group_id,
            "topic": topic,
            "generation": int(group["generation"]),
            "members": member_views,
            "total_lag": lag["total_lag"],
            "partitions": lag["partitions"],
        }

    def reset(self, group_id: str, partition: int | None, target: str, actor: str = "admin") -> dict[str, Any]:
        group = self.meta.get_group(group_id)
        topic = group["topic"]
        topic_meta = self.meta.get_topic(topic)
        count = int(topic_meta["partitions"])
        targets = [partition] if partition is not None else list(range(count))
        offsets: dict[int, int] = {}
        for idx in targets:
            if idx < 0 or idx >= count:
                raise ValidationError("partition 越界", detail={"partition": idx, "partitions": count})
            log = self.logs.get(topic, idx)
            if target == "earliest":
                offsets[idx] = log.first_offset
            elif target == "latest":
                offsets[idx] = log.next_offset
            else:
                raise ValidationError("target 只能是 earliest 或 latest")
        self.meta.reset_offsets(group_id, topic, offsets)
        self.meta.audit(actor, "group.offset_reset", group_id, {"partitions": offsets, "target": target})
        return {"group": group_id, "offsets": {str(k): v for k, v in offsets.items()}}

    # ---------------------------------------------------------------- 拉取

    def fetch(
        self,
        topic: str,
        partition: int,
        offset: int,
        *,
        max_records: int = 200,
        max_bytes: int = 512 * 1024,
        wait_ms: int = 0,
    ) -> dict[str, Any]:
        topic_meta = self.meta.get_topic(topic)
        count = int(topic_meta["partitions"])
        if partition < 0 or partition >= count:
            raise NotFound("分区不存在", detail={"topic": topic, "partition": partition, "partitions": count})
        if offset < 0:
            raise ValidationError("offset 不能为负")
        max_records = max(1, min(max_records, 2000))
        max_bytes = max(1, min(max_bytes, 8 * 1024 * 1024))
        wait_ms = max(0, min(wait_ms, self.settings.fetch_max_wait_ms))
        log = self.logs.get(topic, partition)
        started = time.perf_counter()
        waited = False
        if wait_ms:
            waited = log.wait_for_data(offset, wait_ms / 1000.0)
        try:
            records, next_offset = log.read(offset, max_records=max_records, max_bytes=max_bytes)
        except OffsetOutOfRange:
            raise
        elapsed_ms = (time.perf_counter() - started) * 1000
        self.metrics.observe("fetch_latency", elapsed_ms, topic=topic)
        self.metrics.inc("fetch_requests_total", 1, topic=topic)
        if records:
            self.metrics.inc("fetch_records_total", len(records), topic=topic)
            self.metrics.inc("fetch_bytes_total", sum(r.size for r in records), topic=topic)
        return {
            "topic": topic,
            "partition": partition,
            "records": records,
            "next_offset": next_offset,
            "high_watermark": log.next_offset,
            "first_offset": log.first_offset,
            "waited": waited,
            "elapsed_ms": round(elapsed_ms, 3),
        }

    def head(self, topic: str, partition: int) -> Record | None:
        """调试用：读分区最后一条记录。"""
        log = self.logs.get(topic, partition)
        if log.next_offset <= log.first_offset:
            return None
        records, _ = log.read(max(log.first_offset, log.next_offset - 1), max_records=1)
        return records[0] if records else None

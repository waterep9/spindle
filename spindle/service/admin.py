"""管理面：主题生命周期、总览、维护任务、完整性巡检。

所有会改变状态的调用都写审计（actor 来自请求头 ``X-Actor``，缺省 anonymous）。
维护任务同时暴露为 HTTP 接口和后台线程，便于在测试/演练里同步触发、在生产里定期跑。
"""

from __future__ import annotations

import logging
import time
from typing import Any

from ..config import Settings
from ..errors import NotFound
from ..meta.repository import MetaStore, TopicSpec
from ..storage.manager import LogManager
from .consumer import ConsumerService
from .metrics import Metrics

LOGGER = logging.getLogger("spindle.admin")


class AdminService:
    def __init__(
        self,
        settings: Settings,
        meta: MetaStore,
        logs: LogManager,
        metrics: Metrics,
        consumer: ConsumerService,
    ) -> None:
        self.settings = settings
        self.meta = meta
        self.logs = logs
        self.metrics = metrics
        self.consumer = consumer

    # ---------------------------------------------------------------- 主题

    def create_topic(self, spec: TopicSpec, actor: str = "anonymous") -> dict[str, Any]:
        self.logs.validate_topic_name(spec.name)
        topic = self.meta.create_topic(spec)
        self.logs.ensure_topic(spec.name, int(topic["partitions"]))
        self.meta.audit(
            actor,
            "topic.create",
            spec.name,
            {
                "partitions": int(topic["partitions"]),
                "cleanup_policy": topic["cleanup_policy"],
                "retention_ms": int(topic["retention_ms"]),
                "quota_bytes_per_sec": int(topic["quota_bytes_per_sec"]),
            },
        )
        self.metrics.inc("topics_created_total")
        return self.describe_topic(spec.name)

    def update_topic(self, name: str, patch: dict[str, Any], actor: str = "anonymous") -> dict[str, Any]:
        topic = self.meta.update_topic(name, patch)
        self.meta.audit(actor, "topic.update", name, {"patch": patch})
        return self.describe_topic(topic["name"])

    def delete_topic(self, name: str, actor: str = "anonymous") -> dict[str, Any]:
        """两阶段删除：先标记不可见，再删文件，最后删元数据。

        文件删除失败（文件被占用/权限/磁盘异常）时不回滚标记，也不删元数据，
        而是留给后台线程重试——保证不会出现"数据库已删、磁盘还占着空间"的孤儿数据。
        """
        topic = self.meta.mark_topic_deleting(name)
        try:
            self.logs.drop_topic(name)
        except OSError as exc:
            LOGGER.warning("删除主题 %s 的段文件失败，等待后台重试: %s", name, exc)
            self.meta.audit(
                actor,
                "topic.delete_pending",
                name,
                {"partitions": int(topic["partitions"]), "error": str(exc)},
            )
            return {"deleted": name, "partitions": int(topic["partitions"]), "files_removed": False}
        self.meta.purge_topic_row(name)
        self.meta.audit(actor, "topic.delete", name, {"partitions": int(topic["partitions"])})
        self.metrics.inc("topics_deleted_total")
        return {"deleted": name, "partitions": int(topic["partitions"]), "files_removed": True}

    def purge_deleted_topics(self) -> dict[str, Any]:
        """清理处于 deleting 状态的主题（启动时与后台线程各调用一次）。"""
        purged: list[str] = []
        failed: list[dict[str, str]] = []
        for topic in self.meta.deleting_topics():
            try:
                self.logs.drop_topic(topic["name"])
            except OSError as exc:
                failed.append({"topic": topic["name"], "error": str(exc)})
                continue
            self.meta.purge_topic_row(topic["name"])
            purged.append(topic["name"])
        if purged:
            self.meta.audit("system", "topic.purge", ",".join(purged), {"count": len(purged)})
        return {"purged": len(purged), "topics": purged, "failed": failed}

    def list_topics(self) -> list[dict[str, Any]]:
        out = []
        for topic in self.meta.list_topics():
            out.append(self._topic_summary(topic))
        return out

    def describe_topic(self, name: str) -> dict[str, Any]:
        topic = self.meta.get_topic(name)
        summary = self._topic_summary(topic)
        summary["partitions_detail"] = self.logs.state(name, int(topic["partitions"]))
        summary["groups"] = [g["id"] for g in self.meta.list_groups() if g["topic"] == name]
        return summary

    def _topic_summary(self, topic: dict[str, Any]) -> dict[str, Any]:
        partitions = int(topic["partitions"])
        earliest = []
        latest = []
        size = 0
        records = 0
        for partition in range(partitions):
            log = self.logs.get(topic["name"], partition)
            earliest.append(log.first_offset)
            latest.append(log.next_offset)
            size += log.size_bytes
            records += max(0, log.next_offset - log.first_offset)
        return {
            "name": topic["name"],
            "partitions": partitions,
            "cleanup_policy": topic["cleanup_policy"],
            "retention_ms": int(topic["retention_ms"]),
            "retention_bytes": int(topic["retention_bytes"]),
            "max_record_bytes": int(topic["max_record_bytes"]),
            "quota_bytes_per_sec": int(topic["quota_bytes_per_sec"]),
            "created_at": int(topic["created_at"]),
            "size_bytes": size,
            "approx_records": records,
            "earliest_offsets": earliest,
            "latest_offsets": latest,
            "next_offset_total": sum(latest),
        }

    # ---------------------------------------------------------------- 总览

    def overview(self) -> dict[str, Any]:
        topics = self.list_topics()
        groups = []
        for group in self.meta.list_groups():
            detail = self.consumer.lag(group["id"])
            groups.append(
                {
                    "group": group["id"],
                    "topic": group["topic"],
                    "generation": int(group["generation"]),
                    "members": len(self.meta.members(group["id"])),
                    "total_lag": detail["total_lag"],
                }
            )
        counts = self.meta.counts()
        return {
            "topics": topics,
            "groups": groups,
            "counts": counts,
            "log_bytes": sum(t["size_bytes"] for t in topics),
            "approx_records": sum(t["approx_records"] for t in topics),
            "total_lag": sum(g["total_lag"] for g in groups),
            "audit": self.meta.list_audit(limit=10),
            "generated_at": int(time.time() * 1000),
        }

    # ---------------------------------------------------------------- 维护

    def run_maintenance(self, *, compact: bool = False, actor: str = "system") -> dict[str, Any]:
        started = time.perf_counter()
        deleted_segments = 0
        compacted: list[dict[str, Any]] = []
        for topic in self.meta.list_topics():
            for partition in range(int(topic["partitions"])):
                log = self.logs.get(topic["name"], partition)
                removed = log.enforce_retention(int(topic["retention_ms"]), int(topic["retention_bytes"]))
                if removed:
                    deleted_segments += removed
                    self.metrics.inc("retention_deleted_segments_total", removed, topic=topic["name"])
                if compact and topic["cleanup_policy"] == "compact":
                    result = log.compact()
                    if result["records_out"] != result["records_in"]:
                        compacted.append({"topic": topic["name"], "partition": partition, **result})
                        self.metrics.inc(
                            "compaction_removed_records_total",
                            result["records_in"] - result["records_out"],
                            topic=topic["name"],
                        )
        elapsed = (time.perf_counter() - started) * 1000
        if deleted_segments or compacted:
            self.meta.audit(
                actor, "maintenance.run", "cluster", {"deleted_segments": deleted_segments, "compacted": compacted}
            )
        return {
            "deleted_segments": deleted_segments,
            "compacted": compacted,
            "elapsed_ms": round(elapsed, 3),
        }

    def verify(self, topic_name: str | None = None) -> dict[str, Any]:
        topics = [self.meta.get_topic(topic_name)] if topic_name else self.meta.list_topics()
        results = []
        damaged = 0
        for topic in topics:
            for partition in range(int(topic["partitions"])):
                report = self.logs.get(topic["name"], partition).verify()
                if report["degraded"]:
                    damaged += 1
                results.append({"topic": topic["name"], **report})
        return {"partitions": len(results), "damaged": damaged, "details": results}

    # ---------------------------------------------------------------- 消费组

    def delete_group(self, group_id: str, actor: str = "anonymous") -> dict[str, Any]:
        group = self.meta.find_group(group_id)
        if group is None:
            raise NotFound("消费组不存在", detail={"group": group_id})
        self.meta.delete_group(group_id)
        self.meta.audit(actor, "group.delete", group_id, {"topic": group["topic"]})
        return {"deleted": group_id}

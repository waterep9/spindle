"""元数据仓储：主题定义、幂等生产者状态、消费组成员与位点、审计日志。"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any, Iterable

from ..errors import Conflict, NotFound, ValidationError
from .db import Database


def now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class TopicSpec:
    name: str
    partitions: int = 3
    retention_ms: int = 7 * 24 * 3600 * 1000
    retention_bytes: int = 1024 * 1024 * 1024
    max_record_bytes: int = 1024 * 1024
    cleanup_policy: str = "delete"
    quota_bytes_per_sec: int = 0

    def validate(self) -> "TopicSpec":
        if self.partitions < 1 or self.partitions > 512:
            raise ValidationError("分区数需在 1..512 之间")
        if self.retention_ms < 1000:
            raise ValidationError("retention_ms 至少 1000（1 秒）")
        if self.retention_bytes < 64 * 1024:
            raise ValidationError("retention_bytes 至少 64KiB")
        if self.cleanup_policy not in {"delete", "compact"}:
            raise ValidationError("cleanup_policy 只能是 delete 或 compact")
        if self.quota_bytes_per_sec < 0:
            raise ValidationError("quota_bytes_per_sec 不能为负")
        return self


class MetaStore:
    def __init__(self, db: Database) -> None:
        self.db = db

    # ---------------------------------------------------------------- 主题

    def create_topic(self, spec: TopicSpec) -> dict[str, Any]:
        spec.validate()
        ts = now_ms()
        try:
            with self.db.write() as conn:
                conn.execute(
                    "INSERT INTO topics(name, partitions, retention_ms, retention_bytes, max_record_bytes,"
                    " cleanup_policy, quota_bytes_per_sec, created_at, updated_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        spec.name,
                        spec.partitions,
                        spec.retention_ms,
                        spec.retention_bytes,
                        spec.max_record_bytes,
                        spec.cleanup_policy,
                        spec.quota_bytes_per_sec,
                        ts,
                        ts,
                    ),
                )
        except Exception as exc:  # sqlite3.IntegrityError
            if "UNIQUE" in str(exc).upper():
                raise Conflict("主题已存在", detail={"topic": spec.name}) from exc
            raise
        return self.get_topic(spec.name)

    def get_topic(self, name: str) -> dict[str, Any]:
        row = self.db.connection().execute(
            "SELECT * FROM topics WHERE name=? AND state='active'", (name,)
        ).fetchone()
        if row is None:
            raise NotFound("主题不存在", detail={"topic": name})
        return dict(row)

    def find_topic(self, name: str) -> dict[str, Any] | None:
        row = self.db.connection().execute(
            "SELECT * FROM topics WHERE name=? AND state='active'", (name,)
        ).fetchone()
        return dict(row) if row else None

    def list_topics(self, *, include_deleting: bool = False) -> list[dict[str, Any]]:
        sql = "SELECT * FROM topics"
        if not include_deleting:
            sql += " WHERE state='active'"
        rows = self.db.connection().execute(sql + " ORDER BY name").fetchall()
        return [dict(row) for row in rows]

    def update_topic(self, name: str, patch: dict[str, Any]) -> dict[str, Any]:
        current = self.get_topic(name)
        merged = TopicSpec(
            name=name,
            partitions=current["partitions"],
            retention_ms=patch.get("retention_ms", current["retention_ms"]),
            retention_bytes=patch.get("retention_bytes", current["retention_bytes"]),
            max_record_bytes=patch.get("max_record_bytes", current["max_record_bytes"]),
            cleanup_policy=patch.get("cleanup_policy", current["cleanup_policy"]),
            quota_bytes_per_sec=patch.get("quota_bytes_per_sec", current["quota_bytes_per_sec"]),
        ).validate()
        if "partitions" in patch and patch["partitions"] != current["partitions"]:
            raise ValidationError("分区数不支持原地修改，请新建主题后迁移")
        with self.db.write() as conn:
            conn.execute(
                "UPDATE topics SET retention_ms=?, retention_bytes=?, max_record_bytes=?,"
                " cleanup_policy=?, quota_bytes_per_sec=?, updated_at=? WHERE name=?",
                (
                    merged.retention_ms,
                    merged.retention_bytes,
                    merged.max_record_bytes,
                    merged.cleanup_policy,
                    merged.quota_bytes_per_sec,
                    now_ms(),
                    name,
                ),
            )
        return self.get_topic(name)

    def mark_topic_deleting(self, name: str) -> dict[str, Any]:
        """两阶段删除第一步：先把主题标成 deleting，对读写立即不可见。

        文件删除可能失败（Windows 文件占用、权限、磁盘异常）。如果先删元数据再删文件，
        失败后会留下"数据库没有、磁盘有"的孤儿目录，既占空间也无法再通过 API 清理。
        反过来，先标记再删文件，最坏情况只是"数据库还在但不可用"，后台线程可以重试。
        """
        topic = self.get_topic(name)
        with self.db.write() as conn:
            conn.execute("UPDATE topics SET state='deleting', updated_at=? WHERE name=?", (now_ms(), name))
        return topic

    def deleting_topics(self) -> list[dict[str, Any]]:
        rows = self.db.connection().execute("SELECT * FROM topics WHERE state='deleting'").fetchall()
        return [dict(row) for row in rows]

    def purge_topic_row(self, name: str) -> None:
        """两阶段删除第二步：文件已清理干净后，删掉元数据及其从属记录。"""
        with self.db.write() as conn:
            conn.execute("DELETE FROM topics WHERE name=?", (name,))
            conn.execute("DELETE FROM producer_state WHERE topic=?", (name,))
            conn.execute("DELETE FROM committed_offsets WHERE topic=?", (name,))
            conn.execute(
                "DELETE FROM group_members WHERE group_id IN (SELECT id FROM consumer_groups WHERE topic=?)", (name,)
            )
            conn.execute("DELETE FROM consumer_groups WHERE topic=?", (name,))

    # ---------------------------------------------------------------- 幂等生产者

    def producer_state(self, producer_id: str, topic: str, partition: int) -> dict[str, Any] | None:
        row = self.db.connection().execute(
            "SELECT * FROM producer_state WHERE producer_id=? AND topic=? AND partition=?",
            (producer_id, topic, partition),
        ).fetchone()
        return dict(row) if row else None

    def save_producer_state(
        self,
        conn: Any,
        producer_id: str,
        topic: str,
        partition: int,
        epoch: int,
        sequence: int,
        offset: int,
    ) -> None:
        conn.execute(
            "INSERT INTO producer_state(producer_id, topic, partition, epoch, last_sequence, last_offset, updated_at)"
            " VALUES(?,?,?,?,?,?,?)"
            " ON CONFLICT(producer_id, topic, partition) DO UPDATE SET"
            " epoch=excluded.epoch, last_sequence=excluded.last_sequence,"
            " last_offset=excluded.last_offset, updated_at=excluded.updated_at",
            (producer_id, topic, partition, epoch, sequence, offset, now_ms()),
        )

    # ---------------------------------------------------------------- 消费组

    def ensure_group(self, group_id: str, topic: str) -> dict[str, Any]:
        ts = now_ms()
        with self.db.write() as conn:
            conn.execute(
                "INSERT INTO consumer_groups(id, topic, generation, created_at, updated_at) VALUES(?,?,?,?,?)"
                " ON CONFLICT(id) DO NOTHING",
                (group_id, topic, 0, ts, ts),
            )
        return self.get_group(group_id)

    def get_group(self, group_id: str) -> dict[str, Any]:
        row = self.db.connection().execute("SELECT * FROM consumer_groups WHERE id=?", (group_id,)).fetchone()
        if row is None:
            raise NotFound("消费组不存在", detail={"group": group_id})
        return dict(row)

    def find_group(self, group_id: str) -> dict[str, Any] | None:
        row = self.db.connection().execute("SELECT * FROM consumer_groups WHERE id=?", (group_id,)).fetchone()
        return dict(row) if row else None

    def list_groups(self) -> list[dict[str, Any]]:
        rows = self.db.connection().execute("SELECT * FROM consumer_groups ORDER BY id").fetchall()
        return [dict(row) for row in rows]

    def delete_group(self, group_id: str) -> None:
        with self.db.write() as conn:
            conn.execute("DELETE FROM group_members WHERE group_id=?", (group_id,))
            conn.execute("DELETE FROM committed_offsets WHERE group_id=?", (group_id,))
            conn.execute("DELETE FROM consumer_groups WHERE id=?", (group_id,))

    def bump_generation(self, group_id: str) -> int:
        with self.db.write() as conn:
            conn.execute(
                "UPDATE consumer_groups SET generation = generation + 1, updated_at=? WHERE id=?",
                (now_ms(), group_id),
            )
            row = conn.execute("SELECT generation FROM consumer_groups WHERE id=?", (group_id,)).fetchone()
        return int(row["generation"])

    def add_member(self, group_id: str, member_id: str, client_id: str) -> int:
        ts = now_ms()
        with self.db.write() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(ordinal), 0) AS max_ord FROM group_members WHERE group_id=?", (group_id,)
            ).fetchone()
            ordinal = int(row["max_ord"]) + 1
            existing = conn.execute(
                "SELECT ordinal FROM group_members WHERE group_id=? AND member_id=?", (group_id, member_id)
            ).fetchone()
            if existing is not None:
                conn.execute(
                    "UPDATE group_members SET client_id=?, last_heartbeat_at=? WHERE group_id=? AND member_id=?",
                    (client_id, ts, group_id, member_id),
                )
                return int(existing["ordinal"])
            conn.execute(
                "INSERT INTO group_members(group_id, member_id, client_id, joined_at, last_heartbeat_at, ordinal)"
                " VALUES(?,?,?,?,?,?)",
                (group_id, member_id, client_id, ts, ts, ordinal),
            )
        return ordinal

    def members(self, group_id: str) -> list[dict[str, Any]]:
        rows = self.db.connection().execute(
            "SELECT * FROM group_members WHERE group_id=? ORDER BY ordinal", (group_id,)
        ).fetchall()
        return [dict(row) for row in rows]

    def touch_member(self, group_id: str, member_id: str) -> bool:
        with self.db.write() as conn:
            cur = conn.execute(
                "UPDATE group_members SET last_heartbeat_at=? WHERE group_id=? AND member_id=?",
                (now_ms(), group_id, member_id),
            )
            return cur.rowcount > 0

    def remove_member(self, group_id: str, member_id: str) -> bool:
        with self.db.write() as conn:
            cur = conn.execute("DELETE FROM group_members WHERE group_id=? AND member_id=?", (group_id, member_id))
            return cur.rowcount > 0

    def expired_members(self, cutoff_ms: int) -> list[dict[str, Any]]:
        rows = self.db.connection().execute(
            "SELECT * FROM group_members WHERE last_heartbeat_at < ?", (cutoff_ms,)
        ).fetchall()
        return [dict(row) for row in rows]

    # ---------------------------------------------------------------- 位点

    def committed_offsets(self, group_id: str) -> dict[int, int]:
        rows = self.db.connection().execute(
            "SELECT partition, offset FROM committed_offsets WHERE group_id=?", (group_id,)
        ).fetchall()
        return {int(row["partition"]): int(row["offset"]) for row in rows}

    def commit_offsets(
        self,
        group_id: str,
        topic: str,
        member_id: str,
        generation: int,
        offsets: dict[int, int],
    ) -> None:
        """一批分区位点在同一事务里提交：要么全可见，要么全不可见。"""
        ts = now_ms()
        with self.db.write() as conn:
            for partition, offset in offsets.items():
                conn.execute(
                    "INSERT INTO committed_offsets(group_id, topic, partition, offset, member_id, generation, updated_at)"
                    " VALUES(?,?,?,?,?,?,?)"
                    " ON CONFLICT(group_id, topic, partition) DO UPDATE SET"
                    " offset=excluded.offset, member_id=excluded.member_id,"
                    " generation=excluded.generation, updated_at=excluded.updated_at",
                    (group_id, topic, partition, offset, member_id, generation, ts),
                )

    def reset_offsets(self, group_id: str, topic: str, offsets: dict[int, int]) -> None:
        ts = now_ms()
        with self.db.write() as conn:
            for partition, offset in offsets.items():
                conn.execute(
                    "INSERT INTO committed_offsets(group_id, topic, partition, offset, member_id, generation, updated_at)"
                    " VALUES(?,?,?,?,'admin',0,?)"
                    " ON CONFLICT(group_id, topic, partition) DO UPDATE SET"
                    " offset=excluded.offset, member_id='admin', generation=0, updated_at=excluded.updated_at",
                    (group_id, topic, partition, offset, ts),
                )

    def clear_offsets(self, group_id: str) -> None:
        with self.db.write() as conn:
            conn.execute("DELETE FROM committed_offsets WHERE group_id=?", (group_id,))

    # ---------------------------------------------------------------- 审计

    def audit(self, actor: str, action: str, target: str, detail: dict[str, Any] | None = None) -> None:
        with self.db.write() as conn:
            conn.execute(
                "INSERT INTO audit_log(ts, actor, action, target, detail) VALUES(?,?,?,?,?)",
                (now_ms(), actor or "anonymous", action, target, json.dumps(detail or {}, ensure_ascii=False)),
            )

    def list_audit(self, limit: int = 50, action: str | None = None) -> list[dict[str, Any]]:
        if action:
            rows = self.db.connection().execute(
                "SELECT * FROM audit_log WHERE action=? ORDER BY id DESC LIMIT ?", (action, limit)
            ).fetchall()
        else:
            rows = self.db.connection().execute(
                "SELECT * FROM audit_log ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        out = []
        for row in rows:
            item = dict(row)
            try:
                item["detail"] = json.loads(item["detail"])
            except (TypeError, ValueError):
                pass
            out.append(item)
        return out

    # ---------------------------------------------------------------- 统计

    def counts(self) -> dict[str, int]:
        conn = self.db.connection()
        topics = conn.execute("SELECT COUNT(*) AS c FROM topics WHERE state='active'").fetchone()["c"]
        groups = conn.execute("SELECT COUNT(*) AS c FROM consumer_groups").fetchone()["c"]
        members = conn.execute("SELECT COUNT(*) AS c FROM group_members").fetchone()["c"]
        audit = conn.execute("SELECT COUNT(*) AS c FROM audit_log").fetchone()["c"]
        return {"topics": int(topics), "groups": int(groups), "members": int(members), "audit": int(audit)}


def rows_to_dicts(rows: Iterable[Any]) -> list[dict[str, Any]]:
    return [dict(row) for row in rows]

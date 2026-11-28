"""元数据仓储：主题、组成员、位点、审计。"""

from __future__ import annotations

import pytest

from spindle.errors import Conflict, NotFound, ValidationError
from spindle.meta.db import Database
from spindle.meta.repository import MetaStore, TopicSpec, now_ms


@pytest.fixture()
def meta(tmp_path):
    return MetaStore(Database(tmp_path / "meta.db"))


def test_topic_lifecycle(meta):
    created = meta.create_topic(TopicSpec(name="orders", partitions=4))
    assert created["partitions"] == 4
    assert created["cleanup_policy"] == "delete"
    assert [t["name"] for t in meta.list_topics()] == ["orders"]
    assert meta.get_topic("orders")["name"] == "orders"


def test_duplicate_topic_conflicts(meta):
    meta.create_topic(TopicSpec(name="dup"))
    with pytest.raises(Conflict):
        meta.create_topic(TopicSpec(name="dup"))


@pytest.mark.parametrize(
    "spec",
    [
        TopicSpec(name="bad", partitions=0),
        TopicSpec(name="bad", partitions=513),
        TopicSpec(name="bad", retention_ms=10),
        TopicSpec(name="bad", retention_bytes=1024),
        TopicSpec(name="bad", cleanup_policy="archive"),
        TopicSpec(name="bad", quota_bytes_per_sec=-1),
    ],
)
def test_topic_validation(meta, spec):
    with pytest.raises(ValidationError):
        meta.create_topic(spec)


def test_missing_topic_raises(meta):
    with pytest.raises(NotFound):
        meta.get_topic("nope")
    assert meta.find_topic("nope") is None


def test_update_topic_and_partition_immutability(meta):
    meta.create_topic(TopicSpec(name="t1", partitions=2))
    updated = meta.update_topic("t1", {"retention_ms": 60_000, "cleanup_policy": "compact"})
    assert updated["retention_ms"] == 60_000
    assert updated["cleanup_policy"] == "compact"
    with pytest.raises(ValidationError):
        meta.update_topic("t1", {"partitions": 5})


def test_delete_topic_cascades(meta):
    meta.create_topic(TopicSpec(name="t1"))
    meta.ensure_group("g1", "t1")
    meta.add_member("g1", "m1", "c1")
    meta.commit_offsets("g1", "t1", "m1", 0, {0: 5})
    meta.mark_topic_deleting("t1")
    # 标记后立即对读写不可见，但元数据仍在（文件可能还没删完）
    assert meta.find_topic("t1") is None
    with pytest.raises(NotFound):
        meta.get_topic("t1")
    assert [t["name"] for t in meta.deleting_topics()] == ["t1"]
    meta.purge_topic_row("t1")
    assert meta.deleting_topics() == []
    assert meta.find_group("g1") is None
    assert meta.committed_offsets("g1") == {}


def test_producer_state_roundtrip(meta):
    meta.create_topic(TopicSpec(name="t1"))
    with meta.db.write() as conn:
        meta.save_producer_state(conn, "p1", "t1", 0, 3, 9, 42)
    state = meta.producer_state("p1", "t1", 0)
    assert state["epoch"] == 3
    assert state["last_sequence"] == 9
    assert state["last_offset"] == 42
    with meta.db.write() as conn:
        meta.save_producer_state(conn, "p1", "t1", 0, 4, 1, 50)
    assert meta.producer_state("p1", "t1", 0)["last_offset"] == 50


def test_group_membership_and_generation(meta):
    meta.create_topic(TopicSpec(name="t1"))
    group = meta.ensure_group("g1", "t1")
    assert group["generation"] == 0
    assert meta.add_member("g1", "m1", "c1") == 1
    assert meta.add_member("g1", "m2", "c2") == 2
    assert meta.add_member("g1", "m1", "c1") == 1  # 重复加入不改变序号
    assert [m["member_id"] for m in meta.members("g1")] == ["m1", "m2"]
    assert meta.bump_generation("g1") == 1
    assert meta.touch_member("g1", "m2") is True
    assert meta.remove_member("g1", "m2") is True
    assert meta.remove_member("g1", "m2") is False
    assert [m["member_id"] for m in meta.members("g1")] == ["m1"]


def test_expired_members(meta):
    meta.create_topic(TopicSpec(name="t1"))
    meta.ensure_group("g1", "t1")
    meta.add_member("g1", "old", "c")
    assert meta.expired_members(cutoff_ms=0) == []
    expired = meta.expired_members(cutoff_ms=now_ms() + 60_000)
    assert [m["member_id"] for m in expired] == ["old"]


def test_offsets_commit_reset_clear(meta):
    meta.create_topic(TopicSpec(name="t1"))
    meta.ensure_group("g1", "t1")
    meta.add_member("g1", "m1", "c")
    meta.commit_offsets("g1", "t1", "m1", 1, {0: 10, 1: 20})
    assert meta.committed_offsets("g1") == {0: 10, 1: 20}
    meta.reset_offsets("g1", "t1", {0: 0})
    assert meta.committed_offsets("g1") == {0: 0, 1: 20}
    meta.clear_offsets("g1")
    assert meta.committed_offsets("g1") == {}


def test_audit_log_filtering(meta):
    meta.audit("alice", "topic.create", "t1", {"partitions": 1})
    meta.audit("bob", "topic.delete", "t1", {})
    entries = meta.list_audit(limit=10)
    assert [e["action"] for e in entries] == ["topic.delete", "topic.create"]
    assert entries[0]["detail"] == {}
    filtered = meta.list_audit(limit=10, action="topic.create")
    assert len(filtered) == 1
    assert filtered[0]["actor"] == "alice"
    assert filtered[0]["detail"] == {"partitions": 1}


def test_counts(meta):
    meta.create_topic(TopicSpec(name="t1"))
    meta.ensure_group("g1", "t1")
    meta.add_member("g1", "m1", "c")
    meta.audit("system", "x", "y")
    assert meta.counts() == {"topics": 1, "groups": 1, "members": 1, "audit": 1}

"""维护任务、并发写入、后台线程、指标计数。"""

from __future__ import annotations

import threading

from conftest import fetch, join, make_topic, produce
from spindle.service.producer import IncomingRecord


def test_retention_removes_old_segments(client):
    make_topic(client, "evt", partitions=1, retention_ms=1000, retention_bytes=10**9)
    batch = [{"partition": 0, "value": "x" * 400, "timestamp_ms": 1000} for _ in range(100)]
    for _ in range(3):  # 300 条 × 约 425B ≈ 128KiB，超过 64KiB 段上限，必然产生封闭段
        assert produce(client, "evt", batch).status_code == 201
    result = client.post("/admin/maintenance").json()
    assert result["deleted_segments"] > 0
    state = client.get("/topics/evt/partitions/0").json()
    assert state["first_offset"] > 0
    actions = [e["action"] for e in client.get("/admin/audit").json()["entries"]]
    assert "maintenance.run" in actions


def test_compaction_via_api_reduces_records(client, settings):
    make_topic(
        client,
        "kv",
        partitions=1,
        cleanup_policy="compact",
        max_record_bytes=8192,
        retention_bytes=64 * 1024 * 1024,
        retention_ms=3_600_000,
    )
    batch = [{"partition": 0, "key": f"k{i % 50}", "value": "v" * 3000} for i in range(100)]
    assert produce(client, "kv", batch).status_code == 201
    assert produce(client, "kv", batch).status_code == 201
    before = client.get("/topics/kv/partitions/0").json()
    assert len(before["segments"]) > 2

    result = client.post("/admin/maintenance?compact=true").json()
    assert result["compacted"]
    compacted = result["compacted"][0]
    assert compacted["records_out"] <= 50

    state = client.get("/topics/kv/partitions/0").json()
    body = fetch(client, "kv", 0, offset=state["first_offset"], max_records=2000).json()
    # 封闭段每个 key 只剩最后一条；活动段未压缩，所以总数会略多于 50，但远少于 200
    assert len(body["records"]) <= 100
    assert compacted["records_in"] - compacted["records_out"] > 100


def test_compaction_skips_delete_topics(client):
    make_topic(client, "plain", partitions=1)
    produce(client, "plain", [{"key": "a", "value": "1"} for _ in range(20)])
    result = client.post("/admin/maintenance?compact=true").json()
    assert result["compacted"] == []


def test_reaper_run_once(client, state):
    make_topic(client, "evt", partitions=1)
    join(client, member="m1")
    outcome = state.reaper.run_once()
    assert outcome["round"] == 1
    assert "deleted_segments" in outcome
    # 未过期成员不会被清掉
    assert outcome["expired_members"] == 0
    assert client.get("/groups/g1").json()["members"]


def test_reaper_metrics_counter_gauge(client, state):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"value": "x"}])
    snapshot = state.metrics.snapshot()
    assert snapshot["counters"]["produce_records_total{topic=\"evt\"}"] == 1
    assert snapshot["gauges"]["topics"] == 1.0
    assert snapshot["gauges"]["log_bytes"] > 0
    assert snapshot["latency"]["produce_latency{topic=\"evt\"}"]["count"] == 1


def test_concurrent_producers_get_unique_offsets(state, client):
    make_topic(client, "evt", partitions=1)
    threads = 8
    per_thread = 10
    barrier = threading.Barrier(threads)
    errors = []

    def worker():
        try:
            barrier.wait(timeout=5)
            for i in range(per_thread):
                state.producer.append("evt", [IncomingRecord(value=b"x", partition=0)])
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    pool = [threading.Thread(target=worker) for _ in range(threads)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join()
    assert not errors
    body = fetch(client, "evt", 0, max_records=2000).json()
    assert body["next_offset"] == threads * per_thread
    assert len({r["offset"] for r in body["records"]}) == threads * per_thread


def test_concurrent_idempotent_retries_do_not_duplicate(client):
    make_topic(client, "evt", partitions=1)
    first = produce(client, "evt", [{"partition": 0, "value": "x", "sequence": 0}], producer_id="p", epoch=0)
    assert first.status_code == 201

    results = []

    def retry():
        response = produce(client, "evt", [{"partition": 0, "value": "x", "sequence": 0}], producer_id="p", epoch=0)
        results.append(response.status_code)

    pool = [threading.Thread(target=retry) for _ in range(6)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join()
    assert results == [201] * 6
    body = fetch(client, "evt", 0).json()
    assert body["next_offset"] == 1


def test_fetch_latency_recorded(client, state):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"value": "x"}])
    fetch(client, "evt", 0)
    snapshot = state.metrics.snapshot()
    assert snapshot["latency"]["fetch_latency{topic=\"evt\"}"]["count"] >= 1
    assert snapshot["counters"].get("fetch_records_total{topic=\"evt\"}") == 1


def test_topic_state_endpoint(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"value": "x" * 100} for _ in range(3)])
    state = client.get("/topics/evt/partitions/0").json()
    assert state["next_offset"] == 3
    assert state["size_bytes"] > 0
    assert state["segments"][0]["records"] == 3


def test_delete_topic_is_two_phase_and_recoverable(client, state, monkeypatch):
    make_topic(client, "pending", partitions=1)
    produce(client, "pending", [{"value": "x"}])

    def boom(_name):
        raise OSError("文件被占用")

    monkeypatch.setattr(state.logs, "drop_topic", boom)
    response = client.delete("/admin/topics/pending")
    assert response.status_code == 200
    assert response.json()["files_removed"] is False
    # 逻辑上已删除：列表、读、写都不可见；但元数据保留以便重试
    assert client.get("/admin/topics").json()["count"] == 0
    assert produce(client, "pending", [{"value": "y"}]).status_code == 404
    actions = [e["action"] for e in client.get("/admin/audit").json()["entries"]]
    assert "topic.delete_pending" in actions

    monkeypatch.undo()
    purged = state.admin.purge_deleted_topics()
    assert purged["purged"] == 1
    assert state.meta.deleting_topics() == []
    # 同名主题可以重新创建
    assert make_topic(client, "pending", partitions=1)["name"] == "pending"

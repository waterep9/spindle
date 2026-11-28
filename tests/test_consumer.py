"""消费组：分配、代际隔离（fencing）、位点、判死、长轮询。"""

from __future__ import annotations

import threading
import time

from conftest import fetch, join, make_topic, produce
from spindle.meta.repository import now_ms
from spindle.service.producer import IncomingRecord


def commit(client, group, member, generation, offsets):
    return client.post(
        f"/groups/{group}/offsets",
        json={
            "member_id": member,
            "generation": generation,
            "offsets": [{"partition": p, "offset": o} for p, o in offsets.items()],
        },
    )


def test_single_member_owns_all_partitions(client):
    make_topic(client, "evt", partitions=4)
    body = join(client).json()
    assert body["partitions"] == [0, 1, 2, 3]
    assert body["generation"] == 1
    assert body["rebalanced"] is True


def test_second_member_triggers_rebalance(client):
    make_topic(client, "evt", partitions=4)
    first = join(client, member="m1").json()
    second = join(client, member="m2").json()
    assert second["generation"] == first["generation"] + 1
    assert second["partitions"] == [1, 3]
    assignments = {m["member_id"]: m["partitions"] for m in client.get("/groups/g1").json()["members"]}
    assert assignments == {"m1": [0, 2], "m2": [1, 3]}


def test_rejoin_same_member_does_not_bump_generation(client):
    make_topic(client, "evt", partitions=2)
    first = join(client, member="m1").json()
    again = join(client, member="m1").json()
    assert again["generation"] == first["generation"]
    assert again["rebalanced"] is False


def test_heartbeat_fenced_after_rebalance(client):
    make_topic(client, "evt", partitions=2)
    first = join(client, member="m1").json()
    join(client, member="m2")
    response = client.post("/groups/g1/heartbeat", json={"member_id": "m1", "generation": first["generation"]})
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "fenced"
    assert response.json()["error"]["detail"]["current_generation"] == first["generation"] + 1


def test_heartbeat_ok_with_current_generation(client):
    make_topic(client, "evt", partitions=2)
    body = join(client, member="m1").json()
    response = client.post("/groups/g1/heartbeat", json={"member_id": "m1", "generation": body["generation"]})
    assert response.status_code == 200
    assert response.json()["partitions"] == body["partitions"]


def test_commit_reduces_lag(client):
    make_topic(client, "evt", partitions=2)
    produce(client, "evt", [{"partition": 0, "value": f"v{i}"} for i in range(5)])
    body = join(client).json()
    assert client.get("/groups/g1/lag").json()["total_lag"] == 5
    response = commit(client, "g1", "m1", body["generation"], {0: 2})
    assert response.status_code == 200
    lag = client.get("/groups/g1/lag").json()
    assert lag["total_lag"] == 3
    assert lag["partitions"][0]["committed"] == 2


def test_commit_with_stale_generation_fenced(client):
    make_topic(client, "evt", partitions=2)
    first = join(client, member="m1").json()
    join(client, member="m2")
    response = commit(client, "g1", "m1", first["generation"], {0: 1})
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "fenced"


def test_commit_from_unknown_member_fenced(client):
    make_topic(client, "evt", partitions=2)
    body = join(client, member="m1").json()
    response = commit(client, "g1", "ghost", body["generation"], {0: 0})
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "fenced"


def test_commit_regression_rejected(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"partition": 0, "value": "x"} for _ in range(5)])
    body = join(client).json()
    assert commit(client, "g1", "m1", body["generation"], {0: 4}).status_code == 200
    response = commit(client, "g1", "m1", body["generation"], {0: 2})
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"


def test_commit_beyond_high_watermark_rejected(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"partition": 0, "value": "x"}])
    body = join(client).json()
    response = commit(client, "g1", "m1", body["generation"], {0: 99})
    assert response.status_code == 400
    assert response.json()["error"]["detail"]["high_watermark"] == 1


def test_leave_rebalances(client):
    make_topic(client, "evt", partitions=2)
    join(client, member="m1")
    second = join(client, member="m2").json()
    response = client.post("/groups/g1/leave", json={"member_id": "m2"})
    assert response.status_code == 200
    body = response.json()
    assert body["removed"] is True
    assert body["generation"] == second["generation"] + 1
    assert body["assignment"] == {"m1": [0, 1]}


def test_expired_member_is_swept(state, client):
    make_topic(client, "evt", partitions=2)
    join(client, member="m1")
    expired = state.consumer.sweep_expired(now_ms=now_ms() + 60_000)
    assert [m["member_id"] for m in expired] == ["m1"]
    describe = client.get("/groups/g1").json()
    assert describe["members"] == []
    assert describe["generation"] == 2


def test_reset_offsets_to_earliest_and_latest(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"partition": 0, "value": "x"} for _ in range(3)])
    body = join(client).json()
    commit(client, "g1", "m1", body["generation"], {0: 2})
    response = client.post("/admin/groups/g1/reset-offsets", json={"target": "earliest"})
    assert response.status_code == 200
    assert response.json()["offsets"] == {"0": 0}
    assert client.get("/groups/g1/lag").json()["total_lag"] == 3
    client.post("/admin/groups/g1/reset-offsets", json={"target": "latest"})
    assert client.get("/groups/g1/lag").json()["total_lag"] == 0
    actions = [e["action"] for e in client.get("/admin/audit").json()["entries"]]
    assert "group.offset_reset" in actions


def test_fetch_long_poll_wakes_on_append(state, client):
    make_topic(client, "evt", partitions=1)
    consumer = state.consumer

    def writer():
        time.sleep(0.15)
        state.producer.append("evt", [IncomingRecord(value=b"late")])

    thread = threading.Thread(target=writer)
    thread.start()
    started = time.monotonic()
    result = consumer.fetch("evt", 0, 0, wait_ms=2000)
    elapsed = time.monotonic() - started
    thread.join()
    assert result["waited"] is True
    assert [r.value for r in result["records"]] == [b"late"]
    assert 0.1 <= elapsed < 2.0


def test_fetch_without_data_times_out(client):
    make_topic(client, "evt", partitions=1)
    started = time.monotonic()
    body = fetch(client, "evt", 0, wait_ms=150).json()
    assert body["records"] == []
    assert body["waited"] is False
    assert time.monotonic() - started >= 0.1


def test_fetch_offset_out_of_range_after_retention(client):
    make_topic(client, "evt", partitions=1, retention_ms=1000, retention_bytes=10**9)
    batch = [{"partition": 0, "value": "old" * 100, "timestamp_ms": 1000} for _ in range(100)]
    for _ in range(3):
        produce(client, "evt", batch)
    client.post("/admin/maintenance")
    response = fetch(client, "evt", 0, offset=0)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "offset_out_of_range"
    assert response.json()["error"]["detail"]["requested"] == 0


def test_describe_includes_member_lag(client):
    make_topic(client, "evt", partitions=2)
    produce(client, "evt", [{"partition": 0, "value": "a"}, {"partition": 1, "value": "b"}])
    body = join(client).json()
    commit(client, "g1", "m1", body["generation"], {0: 1})
    describe = client.get("/groups/g1").json()
    assert describe["total_lag"] == 1
    assert describe["members"][0]["partitions"] == [0, 1]
    assert describe["members"][0]["lag"] == 1


def test_group_bound_to_other_topic_conflicts(client):
    make_topic(client, "evt", partitions=1)
    make_topic(client, "other", partitions=1)
    join(client, topic="evt", member="m1")
    response = join(client, topic="other", member="m2")
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"


def test_unknown_group_returns_404(client):
    response = client.get("/groups/nope")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"

"""写入路径：分区路由、幂等去重、配额、批量语义。"""

from __future__ import annotations

from conftest import fetch, make_topic, produce


def test_key_routing_is_deterministic(client):
    make_topic(client, "evt", partitions=4)
    partitions = set()
    for _ in range(6):
        body = produce(client, "evt", [{"key": "user-42", "value": "x"}]).json()
        partitions.add(body["results"][0]["partition"])
    assert len(partitions) == 1


def test_keys_spread_across_partitions(client):
    make_topic(client, "evt", partitions=4)
    result = produce(client, "evt", [{"key": f"k{i}", "value": "v"} for i in range(40)]).json()
    assert len({item["partition"] for item in result["results"]}) >= 3


def test_explicit_partition_and_round_robin(client):
    make_topic(client, "evt", partitions=3)
    result = produce(client, "evt", [{"partition": 2, "value": "pinned"}]).json()
    assert result["results"][0]["partition"] == 2
    spread = produce(client, "evt", [{"value": f"n{i}"} for i in range(9)]).json()
    assert {item["partition"] for item in spread["results"]} == {0, 1, 2}


def test_partition_out_of_range(client):
    make_topic(client, "evt", partitions=2)
    response = produce(client, "evt", [{"partition": 5, "value": "x"}])
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "validation_error"


def test_batch_spanning_partitions(client):
    make_topic(client, "evt", partitions=2)
    result = produce(
        client,
        "evt",
        [{"partition": 0, "value": "a"}, {"partition": 1, "value": "b"}, {"partition": 0, "value": "c"}],
    ).json()
    assert [item["offset"] for item in result["results"]] == [0, 0, 1]
    assert [item["partition"] for item in result["results"]] == [0, 1, 0]


def test_idempotent_duplicate_returns_same_offset(client):
    make_topic(client, "evt", partitions=1)
    first = produce(
        client, "evt", [{"partition": 0, "value": "a", "sequence": 0}], producer_id="p1", epoch=0
    ).json()
    again = produce(
        client, "evt", [{"partition": 0, "value": "a", "sequence": 0}], producer_id="p1", epoch=0
    ).json()
    assert again["duplicates"] == 1
    assert again["results"][0]["duplicate"] is True
    assert again["results"][0]["offset"] == first["results"][0]["offset"]
    body = fetch(client, "evt", 0).json()
    assert len(body["records"]) == 1
    assert body["next_offset"] == 1


def test_sequence_gap_rejected(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"partition": 0, "value": "a", "sequence": 0}], producer_id="p1", epoch=0)
    response = produce(client, "evt", [{"partition": 0, "value": "b", "sequence": 5}], producer_id="p1", epoch=0)
    assert response.status_code == 400
    error = response.json()["error"]
    assert error["code"] == "out_of_order"
    assert error["detail"] == {"expected_sequence": 1, "actual_sequence": 5}


def test_batch_sequence_must_be_contiguous(client):
    make_topic(client, "evt", partitions=1)
    response = produce(
        client,
        "evt",
        [{"partition": 0, "value": "a", "sequence": 0}, {"partition": 0, "value": "b", "sequence": 2}],
        producer_id="p1",
        epoch=0,
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "out_of_order"


def test_epoch_upgrade_resets_sequence_baseline(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"partition": 0, "value": "a", "sequence": 7}], producer_id="p1", epoch=1)
    response = produce(client, "evt", [{"partition": 0, "value": "b", "sequence": 0}], producer_id="p1", epoch=2)
    assert response.status_code == 201
    assert response.json()["results"][0]["offset"] == 1


def test_epoch_downgrade_rejected(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"partition": 0, "value": "a", "sequence": 0}], producer_id="p1", epoch=5)
    response = produce(client, "evt", [{"partition": 0, "value": "b", "sequence": 1}], producer_id="p1", epoch=4)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"


def test_producer_id_requires_epoch(client):
    make_topic(client, "evt", partitions=1)
    response = produce(client, "evt", [{"partition": 0, "value": "a", "sequence": 0}], producer_id="p1")
    assert response.status_code == 400


def test_sequence_requires_producer_id(client):
    make_topic(client, "evt", partitions=1)
    response = produce(client, "evt", [{"partition": 0, "value": "a", "sequence": 0}])
    assert response.status_code == 400


def test_record_size_limit(client):
    make_topic(client, "evt", max_record_bytes=1024)
    response = produce(client, "evt", [{"value": "x" * 2048}])
    assert response.status_code == 413
    assert response.json()["error"]["code"] == "payload_too_large"


def test_batch_size_limit(client):
    make_topic(client, "evt", partitions=1)
    response = produce(client, "evt", [{"value": "x"} for _ in range(101)])
    assert response.status_code == 400
    assert "100" in response.json()["error"]["message"]


def test_quota_rejects_and_sets_retry_after(client):
    make_topic(client, "evt", partitions=1, quota_bytes_per_sec=100)
    response = produce(client, "evt", [{"value": "x" * 500}])
    assert response.status_code == 429
    assert response.json()["error"]["code"] == "quota_exceeded"
    assert "Retry-After" in response.headers


def test_tombstone_roundtrip(client):
    make_topic(client, "evt", partitions=1, cleanup_policy="compact")
    produce(client, "evt", [{"key": "k", "value": "v"}, {"key": "k", "tombstone": True}])
    body = fetch(client, "evt", 0).json()
    last = body["records"][-1]
    assert last["value"] is None
    assert last["value_encoding"] == "tombstone"


def test_binary_value_base64_roundtrip(client):
    import base64

    make_topic(client, "evt", partitions=1)
    raw = bytes([0, 159, 146, 150, 255])
    produce(client, "evt", [{"value_b64": base64.b64encode(raw).decode()}])
    body = fetch(client, "evt", 0).json()
    assert body["records"][0]["value_encoding"] == "base64"
    assert base64.b64decode(body["records"][0]["value"]) == raw


def test_unknown_topic_returns_404(client):
    response = produce(client, "ghost", [{"value": "x"}])
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


def test_headers_preserved(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"value": "v", "headers": {"trace-id": "abc", "来源": "test"}}])
    record = fetch(client, "evt", 0).json()["records"][0]
    assert record["headers"] == {"trace-id": "abc", "来源": "test"}

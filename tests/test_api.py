"""HTTP 接口层：状态码、错误结构、可观测性、控制台、审计。"""

from __future__ import annotations

import base64

from conftest import fetch, make_topic, produce


def test_health_and_readiness(client):
    assert client.get("/healthz").json()["status"] == "ok"
    ready = client.get("/readyz")
    assert ready.status_code == 200
    assert ready.json()["status"] == "ready"


def test_favicon_is_empty(client):
    assert client.get("/favicon.ico").status_code == 204


def test_console_page_served(client):
    response = client.get("/")
    assert response.status_code == 200
    assert "Spindle" in response.text
    assert response.headers["cache-control"] == "no-store"


def test_request_id_header_echoed(client):
    response = client.get("/healthz", headers={"X-Request-Id": "abc123"})
    assert response.headers["x-request-id"] == "abc123"
    assert float(response.headers["x-elapsed-ms"]) >= 0


def test_metrics_exposition(client):
    make_topic(client, "evt", partitions=1)
    produce(client, "evt", [{"value": "x"}])
    text = client.get("/metrics").text
    assert "spindle_produce_records_total" in text
    assert "spindle_log_bytes" in text
    assert "spindle_api_requests_total" in text
    assert 'quantile="p99"' in text


def test_topic_crud(client):
    created = make_topic(client, "orders", partitions=3)
    assert created["partitions"] == 3
    assert created["partitions_detail"][0]["next_offset"] == 0
    listed = client.get("/admin/topics").json()
    assert listed["count"] == 1
    patched = client.patch("/admin/topics/orders", json={"retention_ms": 120000}).json()
    assert patched["retention_ms"] == 120000
    assert client.delete("/admin/topics/orders").status_code == 200
    assert client.get("/admin/topics/orders").status_code == 404


def test_duplicate_topic_conflict(client):
    make_topic(client, "dup")
    response = client.post("/admin/topics", json={"name": "dup"})
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "conflict"


def test_invalid_topic_name(client):
    for name in ["../escape", "with space", "-lead", ""]:
        response = client.post("/admin/topics", json={"name": name, "partitions": 1})
        assert response.status_code in (400, 422), name


def test_unknown_topic_objects_return_404(client):
    assert client.get("/admin/topics/ghost").json()["error"]["code"] == "not_found"
    assert fetch(client, "ghost", 0).status_code == 404
    assert client.get("/topics/ghost/partitions/0").status_code == 404


def test_partition_index_out_of_range(client):
    make_topic(client, "evt", partitions=2)
    assert fetch(client, "evt", 2).status_code == 404


def test_fetch_query_validation(client):
    make_topic(client, "evt", partitions=1)
    assert client.get("/topics/evt/partitions/0/records?max_records=0").status_code == 400
    assert client.get("/topics/evt/partitions/0/records?offset=-1").status_code == 400
    assert client.get("/topics/evt/partitions/0/records?wait_ms=99999").status_code == 400


def test_produce_fetch_commit_flow(client):
    make_topic(client, "evt", partitions=2)
    result = produce(client, "evt", [{"key": "a", "value": "1"}, {"key": "b", "value": "2"}]).json()
    assert result["records"] == 2
    partition = result["results"][0]["partition"]
    body = fetch(client, "evt", partition).json()
    assert body["records"][0]["value"] == "1"
    join = client.post("/groups/g1/join", json={"topic": "evt", "member_id": "m1"}).json()
    committed = client.post(
        "/groups/g1/offsets",
        json={"member_id": "m1", "generation": join["generation"], "offsets": [{"partition": partition, "offset": 1}]},
    )
    assert committed.status_code == 200


def test_batch_endpoint_matches_single(client):
    make_topic(client, "evt", partitions=1)
    response = client.post("/topics/evt/records/batch", json={"records": [{"partition": 0, "value": "b"}]})
    assert response.status_code == 201
    assert response.json()["results"][0]["offset"] == 0


def test_audit_captures_actor(client):
    client.post("/admin/topics", json={"name": "audited", "partitions": 1}, headers={"X-Actor": "alice"})
    entries = client.get("/admin/audit?action=topic.create").json()["entries"]
    assert entries[0]["actor"] == "alice"
    assert entries[0]["target"] == "audited"
    assert entries[0]["detail"]["partitions"] == 1


def test_audit_default_actor(client):
    client.post("/admin/topics", json={"name": "anon", "partitions": 1})
    entries = client.get("/admin/audit").json()["entries"]
    assert entries[0]["actor"] == "anonymous"


def test_overview_shape(client):
    make_topic(client, "evt", partitions=2)
    produce(client, "evt", [{"partition": 0, "value": "x"}])
    overview = client.get("/admin/overview").json()
    assert overview["counts"]["topics"] == 1
    assert overview["log_bytes"] > 0
    assert overview["topics"][0]["name"] == "evt"
    assert "groups" in overview


def test_verify_reports_clean_cluster(client):
    make_topic(client, "evt", partitions=2)
    produce(client, "evt", [{"partition": 0, "value": "x"}])
    report = client.get("/admin/verify").json()
    assert report["partitions"] == 2
    assert report["damaged"] == 0


def test_verify_unknown_topic_404(client):
    assert client.get("/admin/verify?topic=ghost").status_code == 404


def test_delete_topic_then_produce_404(client):
    make_topic(client, "gone", partitions=1)
    client.delete("/admin/topics/gone")
    assert produce(client, "gone", [{"value": "x"}]).status_code == 404


def test_groups_listing(client):
    make_topic(client, "evt", partitions=1)
    client.post("/groups/g1/join", json={"topic": "evt", "member_id": "m1"})
    listed = client.get("/admin/groups").json()
    assert listed["count"] == 1
    assert listed["groups"][0]["members"] == 1
    assert client.delete("/admin/groups/g1").status_code == 200
    assert client.delete("/admin/groups/g1").status_code == 404


def test_error_payload_shape(client):
    response = produce(client, "ghost", [{"value": "x"}])
    payload = response.json()
    assert set(payload["error"]) == {"code", "message", "detail"}


def test_binary_key_and_value(client):
    make_topic(client, "evt", partitions=1)
    raw = b"\xff\xfe\x00binary"
    response = client.post(
        "/topics/evt/records",
        json={"records": [{"value_b64": base64.b64encode(raw).decode(), "key": "bin"}]},
    )
    assert response.status_code == 201
    record = fetch(client, "evt", 0).json()["records"][0]
    assert base64.b64decode(record["value"]) == raw
    assert record["key"] == "bin"

"""测试夹具：每个用例一个独立数据目录，关闭后台线程，段文件刻意调小以便快速触发滚动。"""

from __future__ import annotations

import logging

import pytest
from fastapi.testclient import TestClient

from spindle.config import Settings
from spindle.main import create_app

logging.getLogger("spindle").setLevel(logging.CRITICAL)


@pytest.fixture()
def settings(tmp_path):
    return Settings(
        data_dir=tmp_path,
        db_path=tmp_path / "spindle.db",
        segment_bytes=64 * 1024,
        index_interval_bytes=256,
        max_record_bytes=32 * 1024,
        max_batch_records=100,
        fetch_max_wait_ms=300,
        reaper_interval_ms=0,
        session_timeout_ms=2000,
        fsync_on_append=False,
    )


@pytest.fixture()
def client(settings):
    app = create_app(settings)
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture()
def state(client):
    return client.app.state


def make_topic(client, name="events", partitions=2, **overrides):
    body = {
        "name": name,
        "partitions": partitions,
        "retention_ms": 3_600_000,
        "retention_bytes": 4 * 1024 * 1024,
        "max_record_bytes": 16 * 1024,
        "cleanup_policy": "delete",
        "quota_bytes_per_sec": 0,
    }
    body.update(overrides)
    response = client.post("/admin/topics", json=body)
    assert response.status_code == 201, response.text
    return response.json()


def produce(client, topic, records, **extra):
    body = {"records": records, **extra}
    response = client.post(f"/topics/{topic}/records", json=body)
    return response


def fetch(client, topic, partition, offset=0, **params):
    query = {"offset": offset, **params}
    return client.get(f"/topics/{topic}/partitions/{partition}/records", params=query)


def join(client, group="g1", topic="evt", member="m1", client_id="c1"):
    return client.post(f"/groups/{group}/join", json={"topic": topic, "member_id": member, "client_id": client_id})

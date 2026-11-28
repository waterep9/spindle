"""为控制台截图准备一批"看起来像生产"的演示数据。

用法：python scripts/demo_data.py --base http://127.0.0.1:8080
"""

from __future__ import annotations

import argparse
import json
import random
import time

import httpx

TOPICS = [
    {
        "name": "orders.events",
        "partitions": 4,
        "cleanup_policy": "delete",
        "retention_ms": 86_400_000,
        "retention_bytes": 256 * 1024 * 1024,
        "max_record_bytes": 64 * 1024,
        "quota_bytes_per_sec": 0,
    },
    {
        "name": "inventory.snapshots",
        "partitions": 2,
        "cleanup_policy": "compact",
        "retention_ms": 7 * 86_400_000,
        "retention_bytes": 512 * 1024 * 1024,
        "max_record_bytes": 64 * 1024,
        "quota_bytes_per_sec": 0,
    },
    {
        "name": "audit.trail",
        "partitions": 3,
        "cleanup_policy": "delete",
        "retention_ms": 3 * 86_400_000,
        "retention_bytes": 128 * 1024 * 1024,
        "max_record_bytes": 64 * 1024,
        "quota_bytes_per_sec": 4 * 1024 * 1024,
    },
]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8080")
    args = parser.parse_args()
    client = httpx.Client(base_url=args.base, timeout=60.0, headers={"X-Actor": "demo-seed"})

    for topic in TOPICS:
        response = client.post("/admin/topics", json=topic)
        if response.status_code not in (201, 409):
            raise SystemExit(f"建主题失败 {topic['name']}: {response.status_code} {response.text}")

    now = int(time.time() * 1000)
    statuses = ["created", "paid", "picked", "shipped", "delivered"]
    for batch in range(6):
        records = []
        for i in range(60):
            order_id = f"A-{1000 + batch * 60 + i}"
            records.append(
                {
                    "key": order_id,
                    "value": json.dumps(
                        {
                            "order_id": order_id,
                            "status": random.choice(statuses),
                            "amount": round(random.uniform(20, 980), 2),
                            "channel": random.choice(["app", "web", "mini"]),
                        },
                        ensure_ascii=False,
                    ),
                    "headers": {"trace-id": f"tr-{batch}-{i}", "schema": "order.v3"},
                    "timestamp_ms": now - random.randint(0, 3_600_000),
                }
            )
        client.post("/topics/orders.events/records", json={"records": records}).raise_for_status()

    stock = []
    for sku in range(40):
        stock.append(
            {
                "key": f"SKU-{sku:03d}",
                "value": json.dumps({"sku": f"SKU-{sku:03d}", "available": random.randint(0, 500)}),
                "partition": sku % 2,
            }
        )
    client.post("/topics/inventory.snapshots/records", json={"records": stock}).raise_for_status()

    trail = []
    for i in range(90):
        trail.append(
            {
                "key": f"admin-{i % 7}",
                "value": json.dumps(
                    {
                        "actor": f"admin-{i % 7}",
                        "action": random.choice(["topic.update", "key.rotate", "quota.change"]),
                        "target": f"orders.events/{i % 4}",
                    },
                    ensure_ascii=False,
                ),
                "partition": i % 3,
            }
        )
    client.post("/topics/audit.trail/records", json={"records": trail}).raise_for_status()

    # 两个消费组：一个追平、一个有滞后，方便展示 lag 面板
    for group, member_count, commit_to in (("billing-worker", 2, "latest"), ("audit-sink", 1, "partial")):
        for index in range(member_count):
            body = client.post(
                f"/groups/{group}/join",
                json={"topic": "orders.events", "member_id": f"{group}-{index}", "client_id": "demo"},
            ).json()
            assignments = body["partitions"]
            offsets = []
            for partition in assignments:
                state = client.get(f"/topics/orders.events/partitions/{partition}").json()
                if commit_to == "latest":
                    offsets.append({"partition": partition, "offset": state["next_offset"]})
                else:
                    offsets.append({"partition": partition, "offset": max(state["first_offset"], state["next_offset"] - 25)})
            if offsets:
                client.post(
                    f"/groups/{group}/offsets",
                    json={"member_id": f"{group}-{index}", "generation": body["generation"], "offsets": offsets},
                )

    print("演示数据已写入：orders.events / inventory.snapshots / audit.trail，两个消费组")


if __name__ == "__main__":
    main()

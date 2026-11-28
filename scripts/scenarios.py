"""端到端故障/并发演练（走真实 HTTP，不 mock）。

用法（先启动服务）：

    python -m uvicorn spindle.main:create_app --factory --port 8080
    python scripts/scenarios.py --base http://127.0.0.1:8080 --data ./data

每个场景自带唯一主题前缀，可重复执行。退出码非 0 表示有场景失败。
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import threading
import time
from pathlib import Path

import httpx

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(condition), detail))
    mark = "PASS" if condition else "FAIL"
    print(f"[{mark}] {name}{('  ·  ' + detail) if detail else ''}")


class Api:
    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")
        self.client = httpx.Client(base_url=self.base, timeout=30.0, headers={"X-Actor": "scenarios"})

    def call(self, method: str, path: str, **kwargs) -> httpx.Response:
        return self.client.request(method, path, **kwargs)

    def topic(self, name: str, **overrides) -> dict:
        body = {
            "name": name,
            "partitions": 2,
            "retention_ms": 3_600_000,
            "retention_bytes": 64 * 1024 * 1024,
            "max_record_bytes": 64 * 1024,
            "cleanup_policy": "delete",
            "quota_bytes_per_sec": 0,
        }
        body.update(overrides)
        response = self.call("POST", "/admin/topics", json=body)
        if response.status_code == 409:
            return response.json()
        response.raise_for_status()
        return response.json()

    def produce(self, topic: str, records: list[dict], **extra) -> httpx.Response:
        return self.call("POST", f"/topics/{topic}/records", json={"records": records, **extra})

    def fetch(self, topic: str, partition: int, offset: int, **params) -> httpx.Response:
        return self.call(
            "GET", f"/topics/{topic}/partitions/{partition}/records", params={"offset": offset, **params}
        )


def ensure_segments(api: Api, topic: str, batch: list[dict], *, partition: int = 0, min_segments: int = 2,
                    max_rounds: int = 80) -> dict:
    """批次写入直到分区滚出至少 ``min_segments`` 个段。

    段大小是可配置的（默认 4 MiB，演练时可调小），写死数据量会因环境不同而不触发滚动。
    """
    state: dict = {}
    for _ in range(max_rounds):
        state = api.call("GET", f"/topics/{topic}/partitions/{partition}").json()
        if len(state["segments"]) >= min_segments:
            return state
        response = api.produce(topic, batch)
        response.raise_for_status()
    return state


def scenario_idempotent_retry(api: Api, tag: str) -> None:
    topic = f"{tag}-idem"
    api.topic(topic, partitions=1)
    first = api.produce(topic, [{"partition": 0, "value": "payload", "sequence": 0}], producer_id="p-scn", epoch=0)
    retry = api.produce(topic, [{"partition": 0, "value": "payload", "sequence": 0}], producer_id="p-scn", epoch=0)
    body = api.fetch(topic, 0, 0).json()
    check(
        "幂等重试只落一条记录",
        first.status_code == 201
        and retry.json()["duplicates"] == 1
        and retry.json()["results"][0]["offset"] == first.json()["results"][0]["offset"]
        and len(body["records"]) == 1,
        f"retry duplicate={retry.json()['records']} 条, 分区记录数={len(body['records'])}",
    )


def scenario_sequence_gap(api: Api, tag: str) -> None:
    topic = f"{tag}-gap"
    api.topic(topic, partitions=1)
    api.produce(topic, [{"partition": 0, "value": "a", "sequence": 0}], producer_id="p-gap", epoch=0)
    response = api.produce(topic, [{"partition": 0, "value": "b", "sequence": 3}], producer_id="p-gap", epoch=0)
    payload = response.json()
    check(
        "sequence 空洞被拒绝且给出期望值",
        response.status_code == 400
        and payload["error"]["code"] == "out_of_order"
        and payload["error"]["detail"]["expected_sequence"] == 1,
        json.dumps(payload["error"]["detail"], ensure_ascii=False),
    )


def scenario_long_poll(api: Api, tag: str) -> None:
    topic = f"{tag}-poll"
    api.topic(topic, partitions=1)

    def delayed_write() -> None:
        time.sleep(0.4)
        api.produce(topic, [{"partition": 0, "value": "wake-up"}])

    thread = threading.Thread(target=delayed_write)
    thread.start()
    started = time.perf_counter()
    response = api.fetch(topic, 0, 0, wait_ms=4000)
    elapsed = (time.perf_counter() - started) * 1000
    thread.join()
    body = response.json()
    check(
        "长轮询被新写入唤醒而非空转",
        body["waited"] is True and len(body["records"]) == 1 and 300 <= elapsed <= 1500,
        f"等待 {elapsed:.0f}ms, records={len(body['records'])}",
    )


def scenario_rebalance_fencing(api: Api, tag: str) -> None:
    topic = f"{tag}-group"
    group = f"{tag}-workers"
    api.topic(topic, partitions=4)
    first = api.call(
        "POST", f"/groups/{group}/join", json={"topic": topic, "member_id": "m1", "client_id": "c1"}
    ).json()
    second = api.call(
        "POST", f"/groups/{group}/join", json={"topic": topic, "member_id": "m2", "client_id": "c2"}
    ).json()
    stale = api.call(
        "POST",
        f"/groups/{group}/offsets",
        json={"member_id": "m1", "generation": first["generation"], "offsets": [{"partition": 0, "offset": 0}]},
    )
    fresh = api.call(
        "POST",
        f"/groups/{group}/offsets",
        json={"member_id": "m2", "generation": second["generation"], "offsets": [{"partition": 1, "offset": 0}]},
    )
    check(
        "rebalance 后旧代际提交被 fencing",
        stale.status_code == 409 and stale.json()["error"]["code"] == "fenced" and fresh.status_code == 200,
        f"旧={stale.status_code}/{stale.json()['error']['code']} 新={fresh.status_code} 代际={first['generation']}→{second['generation']}",
    )


def scenario_offset_regression(api: Api, tag: str) -> None:
    topic = f"{tag}-regress"
    group = f"{tag}-regress-group"
    api.topic(topic, partitions=1)
    api.produce(topic, [{"partition": 0, "value": f"v{i}"} for i in range(5)])
    joined = api.call(
        "POST", f"/groups/{group}/join", json={"topic": topic, "member_id": "m1", "client_id": "c"}
    ).json()
    ok = api.call(
        "POST",
        f"/groups/{group}/offsets",
        json={"member_id": "m1", "generation": joined["generation"], "offsets": [{"partition": 0, "offset": 4}]},
    )
    back = api.call(
        "POST",
        f"/groups/{group}/offsets",
        json={"member_id": "m1", "generation": joined["generation"], "offsets": [{"partition": 0, "offset": 1}]},
    )
    check(
        "位点回退被拒绝，只能在管理端 reset",
        ok.status_code == 200 and back.status_code == 409 and back.json()["error"]["code"] == "conflict",
        f"back={back.status_code}/{back.json()['error']['code']}",
    )


def scenario_corruption(api: Api, tag: str, data_dir: Path) -> None:
    topic = f"{tag}-corrupt"
    api.topic(topic, partitions=1)
    batch = [{"partition": 0, "value": "x" * 900} for _ in range(100)]
    state = ensure_segments(api, topic, batch)
    total = state["next_offset"]
    partition_dir = data_dir / "logs" / topic / "0"
    segments = sorted(partition_dir.glob("*.log"))
    if len(segments) < 2:
        check("损坏检测：需要多个段才能验证", False, f"只找到 {len(segments)} 个段")
        return
    target = segments[0]
    raw = bytearray(target.read_bytes())
    raw[-1] ^= 0xFF
    target.write_bytes(bytes(raw))
    report = api.call("GET", f"/admin/verify?topic={topic}").json()
    seen = 0
    offset = 0
    last = None
    for _ in range(20):
        last = api.fetch(topic, 0, offset, max_records=2000, max_bytes=8 * 1024 * 1024)
        if last.status_code != 200:
            break
        body = last.json()
        seen += len(body["records"])
        if body["next_offset"] <= offset:
            break
        offset = body["next_offset"]
    code = last.json()["error"]["code"] if last is not None and last.status_code >= 400 else None
    check(
        "段文件被篡改后巡检报 damaged，顺序读取止于损坏点并明确报错",
        report["damaged"] >= 1 and seen < total and code == "storage_corruption",
        f"damaged={report['damaged']} 可读={seen}/{total} 末次错误={last.status_code if last else '-'}/{code}",
    )


def scenario_retention(api: Api, tag: str) -> None:
    topic = f"{tag}-retention"
    api.topic(topic, partitions=1, retention_ms=1000, retention_bytes=10**9)
    batch = [{"partition": 0, "value": "y" * 800, "timestamp_ms": 1000} for _ in range(100)]
    ensure_segments(api, topic, batch)
    result = api.call("POST", "/admin/maintenance").json()
    out_of_range = api.fetch(topic, 0, 0)
    state = api.call("GET", f"/topics/{topic}/partitions/0").json()
    check(
        "保留期回收段文件并让旧位点变成越界错误",
        result["deleted_segments"] > 0
        and out_of_range.status_code == 400
        and out_of_range.json()["error"]["code"] == "offset_out_of_range"
        and state["first_offset"] > 0,
        f"删除段={result['deleted_segments']} earliest={state['first_offset']}",
    )


def scenario_compaction(api: Api, tag: str) -> None:
    topic = f"{tag}-compact"
    api.topic(topic, partitions=1, cleanup_policy="compact", max_record_bytes=8192)
    batch = [{"partition": 0, "key": f"k{i % 20}", "value": "z" * 2000, "timestamp_ms": 1_700_000_000_000} for i in range(100)]
    ensure_segments(api, topic, batch)
    result = api.call("POST", "/admin/maintenance?compact=true").json()
    state = api.call("GET", f"/topics/{topic}/partitions/0").json()
    body = api.fetch(topic, 0, state["first_offset"], max_records=2000).json()
    keys = [record["key"] for record in body["records"]]
    compacted = result["compacted"][0] if result["compacted"] else {}
    # 后台维护线程也可能先一步完成压缩，因此以最终形态为准
    check(
        "压缩型主题：封闭段内每个 key 只保留最后一条",
        len(keys) <= 60 and len(set(keys)) == 20,
        f"本次压缩 {compacted.get('records_in')}→{compacted.get('records_out')}，读取 {len(keys)} 条 / {len(set(keys))} 个 key",
    )


def scenario_concurrent_offsets(api: Api, tag: str) -> None:
    topic = f"{tag}-concurrent"
    api.topic(topic, partitions=1)
    threads = 8
    per_thread = 15
    barrier = threading.Barrier(threads)
    errors: list[str] = []

    def worker(worker_id: int) -> None:
        try:
            client = httpx.Client(base_url=api.base, timeout=30.0)
            barrier.wait(timeout=5)
            for i in range(per_thread):
                response = client.post(
                    f"/topics/{topic}/records",
                    json={"records": [{"partition": 0, "value": f"w{worker_id}-{i}"}]},
                )
                if response.status_code != 201:
                    errors.append(f"{response.status_code}:{response.text[:80]}")
        except Exception as exc:  # pragma: no cover
            errors.append(repr(exc))

    pool = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join()
    body = api.fetch(topic, 0, 0, max_records=2000).json()
    offsets = [record["offset"] for record in body["records"]]
    check(
        "并发写入同分区不产生重复或丢失位点",
        not errors and len(offsets) == threads * per_thread and offsets == list(range(threads * per_thread)),
        f"写入 {len(offsets)} 条, 错误 {len(errors)}",
    )


def scenario_quota(api: Api, tag: str) -> None:
    topic = f"{tag}-quota"
    api.topic(topic, partitions=1, quota_bytes_per_sec=200)
    response = api.produce(topic, [{"partition": 0, "value": base64.b64encode(b"q" * 800).decode()}])
    body = response.json()
    check(
        "写入配额触发 429 并带 Retry-After",
        response.status_code == 429
        and body["error"]["code"] == "quota_exceeded"
        and "retry-after" in {k.lower() for k in response.headers},
        f"{response.status_code} retry_after_ms={body['error']['detail'].get('retry_after_ms')}",
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default=os.environ.get("SPINDLE_BASE", "http://127.0.0.1:8080"))
    parser.add_argument("--data", default=os.environ.get("SPINDLE_DATA_DIR", "./data"))
    args = parser.parse_args()
    tag = f"scn{int(time.time()) % 100000}"
    api = Api(args.base)
    print(f"目标 {args.base}，主题前缀 {tag}\n")
    scenarios = [
        scenario_idempotent_retry,
        scenario_sequence_gap,
        scenario_long_poll,
        scenario_rebalance_fencing,
        scenario_offset_regression,
        scenario_retention,
        scenario_compaction,
        scenario_concurrent_offsets,
        scenario_quota,
    ]
    for scenario in scenarios:
        try:
            scenario(api, tag)
        except Exception as exc:
            check(scenario.__name__, False, repr(exc))
    try:
        scenario_corruption(api, tag, Path(args.data).resolve())
    except Exception as exc:
        check("scenario_corruption", False, repr(exc))

    passed = sum(1 for _, ok, _ in RESULTS if ok)
    print(f"\n{passed}/{len(RESULTS)} 场景通过")
    return 0 if passed == len(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main())

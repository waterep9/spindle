"""基础压测：并发写入 + 并发消费，输出吞吐与延迟分位。

用法：

    python scripts/loadtest.py --base http://127.0.0.1:8080 --producers 16 --count 300

注意：如果主题配置了 quota_bytes_per_sec，压测会被令牌桶限流，这是预期行为。
"""

from __future__ import annotations

import argparse
import statistics
import sys
import threading
import time

import httpx


def percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = q * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8080")
    parser.add_argument("--topic", default="bench.events")
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--producers", type=int, default=8)
    parser.add_argument("--consumers", type=int, default=4)
    parser.add_argument("--count", type=int, default=200, help="每个生产者的请求数")
    parser.add_argument("--batch", type=int, default=10, help="每个请求携带的记录数")
    parser.add_argument("--payload", type=int, default=256, help="单条消息字节数")
    args = parser.parse_args()

    admin = httpx.Client(base_url=args.base, timeout=60.0)
    admin.post(
        "/admin/topics",
        json={
            "name": args.topic,
            "partitions": args.partitions,
            "retention_ms": 3_600_000,
            "retention_bytes": 512 * 1024 * 1024,
            "max_record_bytes": 64 * 1024,
            "cleanup_policy": "delete",
            "quota_bytes_per_sec": 0,
        },
    )
    payload = "p" * args.payload
    produce_latencies: list[float] = []
    produce_errors: list[str] = []
    lock = threading.Lock()
    start = threading.Barrier(args.producers + args.consumers + 1)
    stop = threading.Event()

    def producer(worker_id: int) -> None:
        client = httpx.Client(base_url=args.base, timeout=60.0)
        local: list[float] = []
        errors = 0
        start.wait()
        for i in range(args.count):
            records = [{"key": f"k{(worker_id * args.count + i) % 1000}", "value": payload} for _ in range(args.batch)]
            began = time.perf_counter()
            response = client.post(f"/topics/{args.topic}/records", json={"records": records})
            local.append((time.perf_counter() - began) * 1000)
            if response.status_code != 201:
                errors += 1
                if len(produce_errors) < 5:
                    produce_errors.append(f"{response.status_code}:{response.text[:120]}")
        with lock:
            produce_latencies.extend(local)
            if errors:
                produce_errors.append(f"worker{worker_id} errors={errors}")

    consumed = {"records": 0}
    fetch_latencies: list[float] = []

    def consumer(partition: int) -> None:
        client = httpx.Client(base_url=args.base, timeout=60.0)
        offset = 0
        start.wait()
        local: list[float] = []
        while not stop.is_set():
            began = time.perf_counter()
            response = client.get(
                f"/topics/{args.topic}/partitions/{partition}/records",
                params={"offset": offset, "max_records": 500, "max_bytes": 4 * 1024 * 1024, "wait_ms": 200},
            )
            local.append((time.perf_counter() - began) * 1000)
            if response.status_code != 200:
                break
            body = response.json()
            offset = body["next_offset"]
            with lock:
                consumed["records"] += len(body["records"])
        with lock:
            fetch_latencies.extend(local)

    threads = [threading.Thread(target=producer, args=(i,)) for i in range(args.producers)]
    threads += [threading.Thread(target=consumer, args=(i % args.partitions,)) for i in range(args.consumers)]
    for thread in threads:
        thread.start()
    overall = time.perf_counter()
    start.wait()
    producers = threads[: args.producers]
    for thread in producers:
        thread.join()
    produce_elapsed = time.perf_counter() - overall
    stop.set()
    for thread in threads[args.producers :]:
        thread.join()

    total_records = args.producers * args.count * args.batch
    total_bytes = total_records * (args.payload + 8)
    print("== 写入 ==")
    print(f"请求数          {args.producers * args.count}")
    print(f"记录数          {total_records}（{total_bytes / 1024 / 1024:.1f} MiB）")
    print(f"耗时            {produce_elapsed:.2f}s")
    print(f"吞吐            {total_records / produce_elapsed:.0f} 条/s  "
          f"{total_bytes / 1024 / 1024 / produce_elapsed:.2f} MiB/s")
    for label, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99)):
        print(f"{label} 延迟        {percentile(produce_latencies, q):.1f} ms")
    if produce_errors:
        print("错误            " + "; ".join(produce_errors[:5]))

    print("\n== 消费 ==")
    print(f"消费记录数      {consumed['records']}")
    print(f"拉取请求中位    {statistics.median(fetch_latencies) if fetch_latencies else 0:.1f} ms")
    print(f"p99 拉取        {percentile(fetch_latencies, 0.99):.1f} ms")
    state = admin.get(f"/topics/{args.topic}/partitions/0").json()
    print(f"分区 0 状态     next_offset={state['next_offset']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

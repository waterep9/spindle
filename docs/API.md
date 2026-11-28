# Spindle API 参考

Base URL：`http://<host>:8080`。所有请求与响应均为 `application/json`（`/metrics` 为纯文本）。

- 自动生成的可交互文档：`GET /docs`（Swagger UI）、`GET /openapi.json`
- 写接口支持 `X-Actor: <name>`，用于审计归属（缺省 `anonymous`）
- 所有响应带 `X-Request-Id`、`X-Elapsed-Ms`

## 错误结构

```json
{
  "error": {
    "code": "fenced",
    "message": "提交代际已过期",
    "detail": { "current_generation": 3 }
  }
}
```

| HTTP | code | 触发场景 |
| --- | --- | --- |
| 400 | `validation_error` | 参数非法、分区越界、位点超过水位、`sequence` 不连续之外的入参问题 |
| 400 | `out_of_order` | 幂等生产 sequence 空洞（`detail.expected_sequence` / `actual_sequence`） |
| 400 | `offset_out_of_range` | 读取位点早于分区最早位点（`detail.earliest` / `latest`） |
| 404 | `not_found` | 主题 / 分区 / 消费组不存在 |
| 409 | `conflict` | 主题重名、消费组绑定其它主题、位点回退、生产者 epoch 落后 |
| 409 | `fenced` | 消费组成员代际过期或已不在组内（`detail.current_generation`） |
| 413 | `payload_too_large` | 单条记录或 key 超过限制 |
| 429 | `quota_exceeded` | 主题写入配额不足（带 `Retry-After`，`detail.retry_after_ms`） |
| 500 | `storage_corruption` | 段文件头损坏，或读取落在不可跳过的损坏区间（`detail.corrupt_at`） |
| 503 | `unavailable` | 就绪检查失败 |

---

## 1. 运维探针

### `GET /healthz`

```json
{ "status": "ok", "uptime_ms": 18432 }
```

### `GET /readyz`

`200 {"status":"ready"}`；DB 不可用或数据目录不可写时 `503`。

### `GET /metrics`

Prometheus 文本格式，示例片段：

```
# TYPE spindle_produce_records_total counter
spindle_produce_records_total{topic="orders.events"} 360
# TYPE spindle_log_bytes gauge
spindle_log_bytes 70539
# TYPE spindle_produce_latency_milliseconds gauge
spindle_produce_latency_milliseconds{quantile="p99"} 12.4
```

---

## 2. 数据面

### 2.1 写入 `POST /topics/{topic}/records`

请求体：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `records` | array | 1..1000 条，见下表 |
| `producer_id` | string? | 幂等生产者标识；提供时必须同时给 `epoch` |
| `epoch` | int? | 生产者会话号，单调增 |

记录字段：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `key` | string? | 决定分区（`crc32(key) % partitions`），≤1024 字节 |
| `value` | string? | UTF-8 文本；缺省为空串 |
| `value_b64` | string? | 二进制值，优先于 `value`；非法 base64 返回 400 |
| `tombstone` | bool | `true` 表示 value 为 null（删除标记），优先于上面两者 |
| `headers` | object? | 字符串键值对，随记录持久化 |
| `partition` | int? | 显式指定分区，优先于 key 哈希 |
| `sequence` | int? | 幂等序号，需与 `producer_id` 同时使用 |
| `timestamp_ms` | int? | 业务时间戳，缺省为服务端当前时间 |

示例（幂等批次）：

```bash
curl -s -X POST localhost:8080/topics/orders.events/records \
  -H 'Content-Type: application/json' -H 'X-Actor: order-service' -d '{
  "producer_id": "order-service-1",
  "epoch": 3,
  "records": [
    {"key": "A-1001", "value": "{\"status\":\"paid\"}", "sequence": 41, "headers": {"trace-id": "t-9"}},
    {"key": "A-1002", "value": "{\"status\":\"created\"}", "sequence": 42}
  ]
}'
```

响应 `201`：

```json
{
  "topic": "orders.events",
  "records": 2,
  "bytes": 78,
  "duplicates": 0,
  "results": [
    { "partition": 2, "offset": 100, "duplicate": false },
    { "partition": 2, "offset": 101, "duplicate": false }
  ]
}
```

同一 `producer_id/epoch/sequence` 重发时：`duplicates` 计数增加，`offset` 为上次写入的位点，
`duplicate: true`，不会产生新记录。

`POST /topics/{topic}/records/batch` 与上面完全同语义，仅为客户端分包方便。

### 2.2 拉取 `GET /topics/{topic}/partitions/{partition}/records`

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `offset` | 0 | 起始位点（含） |
| `max_records` | 200 | 1..2000 |
| `max_bytes` | 524288 | 1..8 MiB，至少返回 1 条 |
| `wait_ms` | 0 | 长轮询等待上限，0..30000（受 `SPINDLE_FETCH_MAX_WAIT_MS` 约束） |

```bash
curl -s "localhost:8080/topics/orders.events/partitions/2/records?offset=100&max_records=10&wait_ms=2000"
```

```json
{
  "topic": "orders.events",
  "partition": 2,
  "records": [
    {
      "offset": 100,
      "timestamp_ms": 1764258123456,
      "key": "A-1001",
      "key_encoding": "utf-8",
      "value": "{\"status\":\"paid\"}",
      "value_encoding": "utf-8",
      "headers": { "trace-id": "t-9" },
      "size": 61
    }
  ],
  "next_offset": 101,
  "high_watermark": 101,
  "first_offset": 0,
  "waited": true,
  "elapsed_ms": 842.1
}
```

- `value_encoding` 取值 `utf-8` / `base64` / `tombstone` / `none`，非 UTF-8 内容自动回退 base64。
- `waited=true` 表示这次请求确实等到了新数据（长轮询命中）。
- `next_offset` 是下一次调用的起点；压缩后可能出现位点空洞，属正常。

### 2.3 分区状态 `GET /topics/{topic}/partitions/{partition}`

```json
{
  "topic": "orders.events",
  "partition": 0,
  "first_offset": 0,
  "next_offset": 90,
  "size_bytes": 10240,
  "segments": [
    {"base_offset": 0, "records": 90, "bytes": 10240, "first_offset": 0,
     "last_offset": 89, "first_ts": 1764258123000, "last_ts": 1764258124000,
     "closed": false, "degraded": false, "corrupt_at": null}
  ]
}
```

`degraded=true` + `corrupt_at=N` 表示该段第 N 号位点起不可读（详见 §2.4）。

### 2.4 损坏区间的读行为

| 读取起点 | 结果 |
| --- | --- |
| 小于 `corrupt_at` | `200`，返回直到损坏点之前的记录，`next_offset = corrupt_at` |
| 等于或大于 `corrupt_at` | `500 storage_corruption`，`detail.corrupt_at` 给出边界 |

系统不会跳过损坏区间继续返回后面的段——那会让消费者误以为"数据读完了"。
运维处置：`GET /admin/verify` 定位 → 备份 `data/` → 决定修复还是重建段。

---

## 3. 消费组

### 3.1 加入 `POST /groups/{group}/join`

```json
{ "topic": "orders.events", "member_id": "worker-1", "client_id": "billing" }
```

```json
{
  "group": "billing",
  "topic": "orders.events",
  "member_id": "worker-1",
  "generation": 2,
  "rebalanced": true,
  "members": ["worker-1", "worker-2"],
  "assignment": { "worker-1": [0, 2], "worker-2": [1, 3] },
  "partitions": [0, 2]
}
```

- 新成员加入 → `generation` +1，`rebalanced=true`；
- 同 `member_id` 重复 join → 只刷新心跳，代际不变，`rebalanced=false`；
- 组已绑定其它主题 → `409 conflict`。

### 3.2 心跳 `POST /groups/{group}/heartbeat`

```json
{ "member_id": "worker-1", "generation": 2 }
```

`200` 返回当前代际与分配；代际不符或成员已被判死 → `409 fenced`（`detail.current_generation`）。
建议心跳间隔为 `session_timeout / 3`。

### 3.3 离开 `POST /groups/{group}/leave`

```json
{ "member_id": "worker-1" }
```

```json
{ "group": "billing", "removed": true, "generation": 3,
  "assignment": { "worker-2": [0, 1, 2, 3] } }
```

### 3.4 提交位点 `POST /groups/{group}/offsets`

```json
{
  "member_id": "worker-1",
  "generation": 2,
  "offsets": [{ "partition": 0, "offset": 51 }, { "partition": 2, "offset": 8 }]
}
```

```json
{ "group": "billing", "generation": 2, "committed": { "0": 51, "2": 8 } }
```

约束：

- 一批位点在**同一个事务**中提交；
- 代际 / 成员校验失败 → `409 fenced`；
- 位点小于已提交值 → `409 conflict`（需要回拨请用管理端 reset）；
- 位点超过分区末尾 → `400 validation_error`（防止把进度推到未来）。

### 3.5 组详情 `GET /groups/{group}`

```json
{
  "group": "billing",
  "topic": "orders.events",
  "generation": 2,
  "total_lag": 100,
  "members": [
    {"member_id": "worker-1", "client_id": "billing", "last_heartbeat_at": 1764258199000,
     "partitions": [0, 2], "lag": 60}
  ],
  "partitions": [
    {"partition": 0, "committed": 30, "next_offset": 90, "first_offset": 0, "lag": 60}
  ]
}
```

### 3.6 滞后 `GET /groups/{group}/lag`

同上 `partitions` 部分，`total_lag` 为各分区之和。

---

## 4. 管理面

### 4.1 建主题 `POST /admin/topics`

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `name` | 必填 | `[A-Za-z0-9][A-Za-z0-9._-]*`，≤64 字符 |
| `partitions` | 3 | 1..512，创建后不可改 |
| `retention_ms` | 604800000 | ≥1000 |
| `retention_bytes` | 1073741824 | ≥65536 |
| `max_record_bytes` | 1048576 | 单条 value+key 上限 |
| `cleanup_policy` | `delete` | `delete` 或 `compact` |
| `quota_bytes_per_sec` | 0 | 0 表示不限；容量为其 2 倍 |

返回 `201`，内容为 `GET /admin/topics/{topic}` 的结构（含分区明细与关联消费组）。

### 4.2 主题列表 `GET /admin/topics`

返回 `{"topics":[...], "count": n}`。每项含 `size_bytes`、`approx_records`、
`earliest_offsets[]`、`latest_offsets[]`。

### 4.3 主题详情 `GET /admin/topics/{topic}`

在列表项基础上增加 `partitions_detail`（每分区的段列表）与 `groups`（绑定该主题的组）。

### 4.4 修改主题 `PATCH /admin/topics/{topic}`

可改 `retention_ms` / `retention_bytes` / `max_record_bytes` / `cleanup_policy` /
`quota_bytes_per_sec`。改 `partitions` 返回 `400`（不支持原地扩分区）。

```bash
curl -s -X PATCH localhost:8080/admin/topics/orders.events \
  -H 'Content-Type: application/json' -d '{"retention_ms": 86400000, "quota_bytes_per_sec": 1048576}'
```

### 4.5 删除主题 `DELETE /admin/topics/{topic}`

两阶段删除：

1. 标记 `state=deleting`，主题对读写立即不可见（后续请求 `404`）；
2. 删除段文件目录；
3. 删除元数据（主题、生产者状态、组、成员、位点）。

```json
{ "deleted": "orders.events", "partitions": 4, "files_removed": true }
```

若第 2 步因文件占用/权限失败，返回 `files_removed: false`，元数据保留在 `deleting` 状态，
后台线程与下次启动会重试清理（审计记录 `topic.delete_pending` → `topic.purge`）。
**数据不可恢复**，操作前请确认已备份。

### 4.6 总览 `GET /admin/overview`

```json
{
  "counts": {"topics": 3, "groups": 2, "members": 3, "audit": 6},
  "topics": [ ... ],
  "groups": [{"group":"billing","topic":"orders.events","generation":2,"members":2,"total_lag":0}],
  "log_bytes": 70539,
  "approx_records": 490,
  "total_lag": 100,
  "audit": [ ... ],
  "generated_at": 1764258200000
}
```

### 4.7 维护 `POST /admin/maintenance?compact=false`

同步执行一次保留期回收（`compact=true` 时额外压缩所有 `compact` 主题）：

```json
{
  "deleted_segments": 3,
  "compacted": [{"topic":"inventory.snapshots","partition":1,
                 "segments":2,"records_in":120,"records_out":40}],
  "elapsed_ms": 18.7
}
```

有实际动作时写审计 `maintenance.run`。

### 4.8 巡检 `GET /admin/verify?topic=`

```json
{
  "partitions": 4,
  "damaged": 0,
  "details": [
    {"topic":"orders.events","partition":0,"segments":1,"records":90,
     "damaged_segments":[], "degraded": false}
  ]
}
```

独立重扫磁盘，不使用缓存，因此可以发现运行期间被外部篡改的文件。

### 4.9 审计 `GET /admin/audit?action=&limit=`

`limit` 1..500，默认 50。条目结构：

```json
{"id": 12, "ts": 1764258123000, "actor": "alice", "action": "topic.create",
 "target": "orders.events", "detail": {"partitions": 4, "cleanup_policy": "delete"}}
```

记录的动作：`topic.create` `topic.update` `topic.delete` `topic.delete_pending` `topic.purge`
`group.rebalance` `group.leave` `group.member_expired` `group.offset_reset` `group.delete`
`maintenance.run`。

### 4.10 重置位点 `POST /admin/groups/{group}/reset-offsets`

```json
{ "target": "earliest", "partition": 0 }
```

`target` 为 `earliest` / `latest`；`partition` 省略时作用于全部分区。写审计
`group.offset_reset`。

### 4.11 删除消费组 `DELETE /admin/groups/{group}`

删除成员与位点。主题仍在，消费者重新 join 会从 `earliest` 重新开始（若未提交位点）。

---

## 5. 客户端示例：至少一次消费者

```python
import httpx, time

BASE = "http://127.0.0.1:8080"
GROUP, MEMBER, TOPIC = "billing", "worker-1", "orders.events"

client = httpx.Client(base_url=BASE, timeout=30)
joined = client.post(f"/groups/{GROUP}/join",
                     json={"topic": TOPIC, "member_id": MEMBER, "client_id": "py"}).json()
generation, offsets = joined["generation"], {}

while True:
    for partition in joined["partitions"]:
        position = offsets.get(partition, 0)
        body = client.get(f"/topics/{TOPIC}/partitions/{partition}/records",
                          params={"offset": position, "max_records": 100, "wait_ms": 2000}).json()
        for record in body["records"]:
            handle(record)                      # 业务处理（需自身幂等）
            offsets[partition] = record["offset"] + 1
        client.post(f"/groups/{GROUP}/offsets", json={
            "member_id": MEMBER, "generation": generation,
            "offsets": [{"partition": p, "offset": o} for p, o in offsets.items()],
        })
    # 心跳应独立线程按 session_timeout/3 发送；收到 409 fenced 时重新 join 并重读位点
    client.post(f"/groups/{GROUP}/heartbeat", json={"member_id": MEMBER, "generation": generation})
```

要点：

1. **先处理再提交**：提交位点意味着"这段数据不用再投"，提前提交会丢数据。
2. **业务处理要幂等**：系统只保证至少一次，重复投递必须能被业务消化。
3. **收到 `fenced` 立即停止提交并重新 join**；重新 join 后从服务端已提交位点继续。
4. **`offset_out_of_range` 用 `detail.earliest` 自动纠偏**（数据已被保留策略清理）。

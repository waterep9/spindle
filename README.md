# Spindle · 轻量分区事件流平台

> 把"消息写入 / 分区日志 / 消费组 / 位点 / 保留与压缩"这几件事，用一个单进程服务 +
> 本地磁盘讲清楚，并且每个关键决策都有可复现的测试与压测数据支撑。

`Spindle` 是一个**日志型事件流平台**（log-based event streaming），不是传统消息队列：
消息写入后按分区顺序持久化，消费者用**位点**（offset）表达"我读到哪了"，同一个分区可以被
多个消费组各自独立消费，历史数据在保留期内可反复重放。适合事件溯源、CDC 落库、审计流水、
异步任务分发、缓存失效广播这类场景。

![控制台概览](screenshots/console-overview.png)

---

## 1. 解决什么问题

直接上消息队列（或数据库轮询）常见四个坑，Spindle 分别用不同机制应对：

| 问题 | 典型症状 | Spindle 的做法 |
| --- | --- | --- |
| 写放大 / 随机写 | 每条消息一次 B+ 树插入，吞吐上不去 | 分区内**只追加**到段文件，顺序写 + 批量 fsync |
| 重试导致重复 | 客户端超时重发，消费端处理两遍 | 生产者 `producer_id + epoch + sequence` 幂等去重 |
| 消费进度丢失 / 重复消费 | 进程重启后不知道从哪继续 | 位点存 SQLite，组内代际（generation）隔离 |
| 历史数据无法重放 | 只有"取走即删除"的队列语义 | 保留期内按 offset 任意重读；压缩型主题保留每 key 最新值 |

它有意**不**做的事：不做跨节点复制、不做事务性多分区写、不做流处理 DSL。
这些是 Kafka / Pulsar 的战场，Spindle 的定位是"一台机器上足够可靠、结构足够清晰"的事件流。

---

## 2. 能力清单

| 能力 | 说明 |
| --- | --- |
| 分区追加日志 | 主题 N 分区、段文件滚动、稀疏索引、CRC 校验、崩溃后截断撕裂尾 |
| 生产者路由 | 显式分区 / key 哈希（CRC32）/ 轮询；单批可跨分区 |
| 幂等生产 | `producer_id + epoch + sequence`，重复返回原位点，空洞报 `out_of_order` |
| 写入配额 | 主题级字节速率令牌桶，超限 `429` + `Retry-After` |
| 长轮询消费 | 无数据时挂在分区条件变量上，新写入立即唤醒 |
| 消费组 | 服务端分配、成员心跳、判死剔除、rebalance 自增代际 |
| 位点管理 | 批量事务提交、只允许前进、代际 fencing、管理端 reset（写审计） |
| 保留策略 | 按时间 / 容量删除整段；活动段永不删除 |
| 日志压缩 | 压缩型主题按 key 保留最后一条（含墓碑），保留原始 offset |
| 完整性巡检 | 重扫所有段、比对 `valid_end`；损坏区间读到即停，拒绝静默跳过 |
| 可观测性 | Prometheus 文本指标、请求级日志（request-id / 耗时）、`/healthz` `/readyz` |
| 审计 | 主题增删改、位点 reset、维护任务，记录 actor 与明细 |
| 控制台 | 单文件原生 JS：概览 / 主题与分区 / 写入 / 读取 / 消费组 / 审计 / 指标 |

---

## 3. 架构

```mermaid
flowchart TB
    subgraph Client["调用方"]
        P[生产者 SDK / curl]
        C[消费者 / Worker]
        O[运维 / 控制台]
    end

    subgraph API["api 层（FastAPI）"]
        R1[数据面路由<br/>produce / fetch]
        R2[消费组路由<br/>join / heartbeat / commit]
        R3[管理面路由<br/>topic / maintenance / audit]
        MW[中间件：request-id · 耗时 · 指标]
    end

    subgraph SVC["service 层（领域服务）"]
        PS[ProducerService<br/>路由 · 幂等 · 配额]
        CS[ConsumerService<br/>分配 · 代际 · 位点 · 长轮询]
        AS[AdminService<br/>生命周期 · 维护 · 巡检]
        RP[Reaper 线程<br/>判死 · 保留 · 压缩]
        MT[Metrics 注册表]
    end

    subgraph STORE["存储层"]
        LM[LogManager<br/>分区缓存]
        PL[PartitionLog<br/>段文件 + 稀疏索引]
        DB[(SQLite<br/>主题 / 组 / 位点 / 审计)]
    end

    subgraph DISK["本地磁盘"]
        S1[00000000000000000000.log]
        S2[00000000000000001230.log]
        IDX[*.idx]
    end

    P --> R1 --> PS
    C --> R2 --> CS
    O --> R3 --> AS
    R1 --> MW
    MW --> MT
    PS --> PL
    CS --> PL
    CS --> DB
    AS --> PL
    AS --> DB
    RP --> AS
    RP --> CS
    PS --> DB
    LM --> PL
    PL --> S1
    PL --> S2
    PL --> IDX
```

### 分层职责

| 层 | 目录 | 职责 | 允许依赖 |
| --- | --- | --- | --- |
| 领域/存储 | `spindle/storage` | 帧编解码、段文件、稀疏索引、保留与压缩 | 仅标准库 |
| 元数据 | `spindle/meta` | SQLite 连接管理、主题/组/位点/审计仓储 | 存储层无依赖 |
| 服务 | `spindle/service` | 写入、消费、协调、维护、指标 | 上面两层 |
| 接口 | `spindle/api`、`spindle/web` | HTTP 路由、请求校验、控制台 | 服务层 |
| 装配 | `spindle/main.py` | 依赖注入、生命周期、错误映射 | 全部 |

依赖方向单向向下：`storage` 不知道 HTTP 存在，`service` 不知道 FastAPI 存在。
因此存储层的 20 个用例可以直接对 `PartitionLog` 做，不需要起服务。

---

## 4. 关键设计取舍

### 4.1 段文件 + 稀疏索引，而不是"一个文件一条记录"

每个分区是一串不可变段文件（`<base_offset>.log`，按 20 位零填充命名，字典序即位点序）。
写入只触碰最后一个段；写满即滚动。删除过期数据 = 删整个文件，**不需要原地改写**。

代价是"读任意位点"需要定位。于是每积累 4 KiB 记一个 `(offset, position)` 进内存稀疏索引，
滚动时落盘成 `.idx`：

- 读一个位点：二分索引 → 从最近位置顺序扫，最坏多扫 4 KiB；
- 重启：封闭段直接信任 `.idx`（mtime 校验），**只有活动段需要重扫**。
  实测 3 段 120 条记录的分区重开时 `scanned_segments == 1`，重启成本与历史数据量无关。

为什么不直接用嵌入式 KV（如 SQLite/LevelDB 存消息）？顺序追加是磁盘最便宜的写模式，
而且"整段删除"让保留策略变成 O(1) 文件操作；KV 方案在大量写入后需要 compaction 且难以做
"按 offset 范围重放"的高效实现。

### 4.2 元数据放 SQLite，日志放文件

两类数据的访问模式相反：日志是"大块顺序追加"，元数据是"小记录随机读写 + 事务"。
拆开后：

- 位点批量提交可以放进一个 SQLite 事务，天然"要么全可见要么全不可见"，不需要应用层两阶段；
- 组代际、成员心跳、审计都能用 SQL 表达，且并发下有 WAL + `busy_timeout` 兜底；
- 日志文件保持简单：只有追加和删除两种操作。

反过来，把消息体塞进 SQLite 会让单条 1 MiB 的记录产生大量页分裂，写吞吐断崖式下降。

### 4.3 服务端分配 + generation fencing

消费组有两种协调方式：客户端 leader 分配（Kafka 经典）或服务端分配（Kafka 新一代 / Pulsar）。
Spindle 选择**服务端分配**：成员只用 join/heartbeat，不需要实现分配协议，客户端逻辑极薄。
代价是协调逻辑集中在服务端、扩展性受单点限制——在单节点定位下这是划算的。

分配算法是**按加入顺序轮转**（`p_i → member[i % n]`），成员变化时分区尽量少搬。

关键防线是 `generation`：任何 rebalance（加入 / 离开 / 判死）都让代际 +1。
提交位点必须带 `(member_id, generation)`，不匹配一律 `409 fenced`。

> 为什么必须有 fencing？考虑网络抖动：消费者 A 被判死、分区被分给 B，A 恢复后把
> 旧位点提交上来，就会把 B 已经处理过的数据"退回去"，造成重复消费甚至数据错乱。
> 代际号让旧实例的写入直接失效——这是"用单调计数器解决分布式租约"的最小实现。

### 4.4 幂等生产者：宁可重复，不可丢失

生产者带 `producer_id + epoch + sequence`，服务端为每个 `(producer, partition)` 记住
`last_sequence / last_offset`：

```
sequence <= last_sequence       → 重试，返回上次位点，不落盘（duplicate=true）
sequence == last_sequence + 1   → 正常追加
其它                             → 400 out_of_order（不静默纠正乱序）
epoch 变大                       → 允许从任意 sequence 重新开始（生产者重启）
```

**落盘先于元数据更新**。如果进程在两者之间崩溃，重试会多写一条 —— 这是刻意选择：
在这个系统里"重复"可以由消费端用 offset 幂等消化，"丢失"无法补救。

### 4.5 单批跨段切分

一个 1000 条的批次可能有几 MB，超过段目标大小。实现上按剩余容量切块写入，
装不下就滚动新段（单条记录大于剩余空间时先滚再写）。

这样两个目标同时成立：**段大小可预测**（不会出现 10 MB 的巨型段），**批次内位点连续**
（同一批的记录 offset 依然递增且相邻）。代价是一次批量写可能触发多次 fsync，
压测中表现为 p99 抖动而非吞吐下降。

### 4.6 压缩保留原始 offset

压缩型主题（`cleanup_policy=compact`）重写封闭段时**保留每条记录的原始 offset**，
只删除"同 key 的旧版本"。消费者位点因此不需要搬迁，读到的是带空洞的位点序列——
这与 Kafka 的 compacted topic 语义一致。

活动段永远不压缩：它还在被追加，原地重写会破坏并发安全。所以压缩后"每个 key 只剩一条"
只在封闭段成立，测试与演练都按这个语义断言。

### 4.7 用条件变量实现长轮询，而不是异步框架

`fetch` 在没有新数据时挂到分区的 `Condition` 上，写入完成后 `notify_all`。
请求线程被唤醒后重新检查位点，超时则返回空结果（`waited=false`）。

好处是实现简单、语义清晰（没有"轮询间隔"这种调参项）；代价是每个等待中的请求占一个线程。
在单进程 + uvicorn 线程池的规模下，这个代价可接受；真要支撑上万空闲消费者，应改为
异步等待或独立的 push 长连接。

### 4.8 锁粒度与并发模型

| 操作 | 锁 | 理由 |
| --- | --- | --- |
| 分区追加 / 读取 / 删段 / 压缩 | 分区级 `RLock` | 段列表与活动段状态需一致视图；读也持锁，保证不被保留策略删掉正在读的文件 |
| 组成员变更 / 判死 | 全局协调锁 | 分配结果依赖完整成员集，避免两次 rebalance 交叉 |
| 位点提交 | 协调锁 + SQLite 事务 | 代际校验与写入必须原子，否则会出现"校验通过但代际已变" |
| 指标 | 内部小锁 | 计数器更新极短，不构成瓶颈 |

读持锁意味着**同一分区读请求串行**，不同分区并行。这是"正确性优先"的取舍：
换来的好处是读路径不需要引用计数或文件句柄回收逻辑。

---

## 5. 磁盘格式

### 5.1 段文件

```
+--------+--------+--------+--------+ ... 
| magic  | 保留   | 帧 1   | 帧 2   | ...
| 7B     | 9B     |        |
+--------+--------+--------+--------+
```

`magic = "SPNDL1\n"`，段头固定 16 字节。之后是连续的记录帧。

### 5.2 记录帧

| 字段 | 字节 | 说明 |
| --- | --- | --- |
| `payload_len` | 4 | 大端，payload 长度（上限 64 MiB，超出视为损坏） |
| `crc32` | 4 | payload 的 CRC32 |
| `offset` | 8 | 记录位点（压缩后保留原值） |
| `timestamp_ms` | 8 | 生产者时间戳 |
| `flags` | 1 | bit0 有 key / bit1 有 value / bit2 有 headers |
| `key_len` | 2 | key 长度（≤1024） |
| `value_len` | 4 | value 长度；flags 无 value 位表示墓碑 |
| `header_count` | 2 | header 个数 |
| `key` / `value` / `headers` | 变长 | headers 为 `(u16 len, name, u32 len, value)` 序列 |

固定开销 25 字节；1 KiB 消息额外开销约 3.2%。长度前缀 + CRC 让"写到一半崩溃"可被精确识别：
读取端在第一个长度越界或 CRC 不符的位置停下，恢复时把活动段截断到该位置。

### 5.3 索引文件

`"SPIDX2\n"` + 固定头（first_offset / last_offset / record_count / first_ts / last_ts /
valid_end / entry_count）+ 若干 `(offset, position)`。mtime 早于段文件即视为过期，重扫重建。

---

## 6. 快速开始

### 6.1 本地运行

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt     # Windows
# source .venv/bin/activate && pip install -r requirements-dev.txt  # macOS/Linux

.venv/Scripts/python -m uvicorn spindle.main:create_app --factory --port 8080
```

打开 <http://127.0.0.1:8080> 进入控制台（`/docs` 是自动生成的 OpenAPI 页面）。

### 6.2 Docker

```bash
docker build -t spindle:0.1.0 .
docker run --rm -p 8080:8080 -v spindle-data:/data spindle:0.1.0
# 或
docker compose up --build
```

### 6.3 五分钟跑通

```bash
# 1) 建主题：4 分区，按 key 压缩，写入配额 1 MiB/s
curl -s -X POST localhost:8080/admin/topics -H 'Content-Type: application/json' \
  -H 'X-Actor: alice' -d '{
    "name":"orders.events","partitions":4,"cleanup_policy":"delete",
    "retention_ms":86400000,"retention_bytes":268435456,"quota_bytes_per_sec":1048576
  }'

# 2) 写两条（key 决定分区）
curl -s -X POST localhost:8080/topics/orders.events/records \
  -H 'Content-Type: application/json' -d '{
    "records":[
      {"key":"A-1001","value":"{\"status\":\"paid\"}","headers":{"trace-id":"t-1"}},
      {"key":"A-1002","value":"{\"status\":\"created\"}"}
    ]}'

# 3) 组消费：加入 → 拿到分配 → 拉取 → 提交位点
curl -s -X POST localhost:8080/groups/billing/join -H 'Content-Type: application/json' \
  -d '{"topic":"orders.events","member_id":"m-1","client_id":"worker"}'

curl -s "localhost:8080/topics/orders.events/partitions/0/records?offset=0&max_records=10&wait_ms=1000"

curl -s -X POST localhost:8080/groups/billing/offsets -H 'Content-Type: application/json' \
  -d '{"member_id":"m-1","generation":1,"offsets":[{"partition":0,"offset":1}]}'

# 4) 看滞后与指标
curl -s localhost:8080/groups/billing/lag
curl -s localhost:8080/metrics | head
```

---

## 7. API 概览

完整字段、错误码与示例见 [docs/API.md](docs/API.md)。

### 数据面

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/topics/{topic}/records` | 写入（1..1000 条），支持幂等字段 |
| POST | `/topics/{topic}/records/batch` | 同语义独立路径，便于按批次控制预算 |
| GET | `/topics/{topic}/partitions/{p}/records` | 拉取，`offset` `max_records` `max_bytes` `wait_ms` |
| GET | `/topics/{topic}/partitions/{p}` | 分区状态（段列表、位点、字节数） |

### 消费组

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/groups/{g}/join` | 加入并获取分配与代际 |
| POST | `/groups/{g}/heartbeat` | 心跳，代际不符 409 |
| POST | `/groups/{g}/leave` | 主动离开（触发 rebalance） |
| POST | `/groups/{g}/offsets` | 批量提交位点（事务 + fencing + 只增） |
| GET | `/groups/{g}` / `/groups/{g}/lag` | 组详情 / 分区滞后 |

### 管理面

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST/GET | `/admin/topics` | 建主题 / 列表 |
| GET/PATCH/DELETE | `/admin/topics/{topic}` | 详情（含段明细）/ 改保留与配额 / 删除 |
| GET | `/admin/overview` | 总览：主题、组、滞后、最近审计 |
| POST | `/admin/maintenance?compact=` | 手动触发保留回收与压缩 |
| GET | `/admin/verify?topic=` | 段文件完整性巡检 |
| GET | `/admin/audit?action=&limit=` | 审计日志 |
| POST | `/admin/groups/{g}/reset-offsets` | 重置位点（earliest/latest） |
| DELETE | `/admin/groups/{g}` | 删除消费组 |
| GET | `/metrics` `/healthz` `/readyz` | 指标与探针 |

所有写接口支持 `X-Actor` 头（写入审计）；响应带 `X-Request-Id` 与 `X-Elapsed-Ms`。

---

## 8. 一致性语义

| 场景 | 语义 |
| --- | --- |
| 单分区内顺序 | 强顺序，offset 连续递增（压缩后出现空洞但顺序不变） |
| 跨分区 | 无全局顺序；同 key 落同分区，因此"同 key 有序"成立 |
| 生产重试 | 幂等（同 `producer_id/epoch/sequence` 只落一条）；不同 epoch 视为新会话 |
| 生产确认 | 返回 offset 时数据已 `fsync`（除非显式关闭） |
| 消费投递 | **至少一次**：位点未提交就 rebalance，分区会从上次提交位点重新投递 |
| 位点提交 | 原子（单事务），单调（回退 409），代际隔离（旧实例 409） |
| 保留删除 | 按段删除，删除后旧位点读请求返回 `offset_out_of_range` |
| 压缩 | 只作用于封闭段；每个 key 保留最后一条（含墓碑） |
| 损坏区间 | 读到损坏点即停；从损坏位点继续读返回 `500 storage_corruption`，绝不静默跳过 |
| 主题删除 | 两阶段：先标记不可见，再删文件，最后删元数据；文件删不掉时后台重试 |

---

## 9. 测试与验证

### 9.1 单元 / 集成测试

```bash
.venv/Scripts/python -m pytest -q      # 120 passed
.venv/Scripts/python -m pyflakes spindle tests scripts
```

| 文件 | 用例数 | 覆盖内容 |
| --- | --- | --- |
| `test_codec.py` | 13 | 帧往返、墓碑、header、CRC 篡改、截断、越界、多余字节 |
| `test_partition.py` | 20 | 追加/读取、跨段、稀疏索引、滚动、重启恢复、撕裂尾截断、损坏段、保留期、压缩、长轮询唤醒 |
| `test_meta.py` | 17 | 主题 CRUD 与校验、级联删除、生产者状态、成员序号、代际、位点、审计 |
| `test_producer.py` | 19 | 路由确定性、批次跨分区、幂等重试、空洞、epoch 升降级、配额 429、二进制/墓碑 |
| `test_consumer.py` | 19 | 分配与再平衡、fencing、位点回退、越界、判死、reset、长轮询、lag |
| `test_api.py` | 22 | 状态码与错误结构、控制台、指标文本、审计 actor、删除级联 |
| `test_maintenance.py` | 9 | 保留回收、压缩、reaper、并发写入位点唯一、并发幂等重试、指标计数 |

测试不需要 Docker、不需要网络：每个用例一个临时数据目录，关闭后台线程（`reaper_interval_ms=0`），
段文件 64 KiB 以便快速触发滚动。

### 9.2 端到端故障演练（真实 HTTP）

```bash
python -m uvicorn spindle.main:create_app --factory --port 8080
python scripts/scenarios.py --base http://127.0.0.1:8080 --data ./data
```

实测输出（本机）：

```
[PASS] 幂等重试只落一条记录  ·  retry duplicate=1 条, 分区记录数=1
[PASS] sequence 空洞被拒绝且给出期望值  ·  {"expected_sequence": 1, "actual_sequence": 3}
[PASS] 长轮询被新写入唤醒而非空转  ·  等待 439ms, records=1
[PASS] rebalance 后旧代际提交被 fencing  ·  旧=409/fenced 新=200 代际=1→2
[PASS] 位点回退被拒绝，只能在管理端 reset  ·  back=409/conflict
[PASS] 保留期回收段文件并让旧位点变成越界错误  ·  删除段=1 earliest=5035
[PASS] 压缩型主题：封闭段内每个 key 只保留最后一条  ·  读取 40 条 / 20 个 key
[PASS] 并发写入同分区不产生重复或丢失位点  ·  写入 120 条, 错误 0
[PASS] 写入配额触发 429 并带 Retry-After  ·  429 retry_after_ms=3341
[PASS] 段文件被篡改后巡检报 damaged，顺序读取止于损坏点并明确报错  ·  damaged=1 可读=4494/4500 末次错误=500/storage_corruption
10/10 场景通过
```

其中"段文件被篡改"是直接把段文件最后一个字节按位取反，再顺序读取并巡检：

- 巡检返回 `damaged=1`（独立重扫发现 CRC 不符）；
- 顺序读取只返回损坏点之前的 4494 条（共 4500 条），**不会把脏数据吐给消费者**；
- 从损坏位点再发起读取会得到 `500 storage_corruption`，而不是静默跳到下一段——
  "少读一条"必须让人知道，不能让消费者误以为数据读完了。

### 9.3 压测（本机 Windows 11 / Python 3.12 / 单 uvicorn 进程 / 单盘）

配置：4 分区、8 并发生产者 × 150 请求 × 10 条/请求、512B 负载、4 个消费者追赶。

| 配置 | 吞吐 | 写入 p50 | p95 | p99 | 消费 |
| --- | --- | --- | --- | --- | --- |
| 4 MiB 段 + fsync（默认） | 2663–2738 条/s（约 1.3 MiB/s） | 22–24 ms | 36–44 ms | 59–127 ms | 12000/12000 条，无丢失 |
| 4 MiB 段 + 关闭 fsync | 3205 条/s（1.59 MiB/s） | 17.7 ms | 36.4 ms | 51.5 ms | 12000/12000 条 |
| 256 KiB 段 + fsync | 2488 条/s（1.23 MiB/s） | 25.2 ms | 46.8 ms | 60.1 ms | 12000/12000 条 |

（每档为多轮运行的代表值；同一档内不同轮次吞吐波动约 ±3%，p99 受 Windows 文件系统抖动影响较大。）

结论与取舍：

- **fsync 值约 17% 吞吐 / 5 ms p50**。默认开启：事件流里"确认即持久"比这点吞吐重要；
  对日志类可容忍少量丢失的数据，可关掉换性能。
- **段大小影响滚动频率**：256 KiB 段在同样负载下多滚 16 倍段数，吞吐降 9%，
  且 p99 更差（多次 fsync）。默认 4 MiB 是"索引粒度 / 滚动开销"的折中。
- 上述单进程上限受 Python GIL 与单盘 fsync 限制，**是运行时瓶颈而非架构瓶颈**；
  横向扩展路径见第 12 节。

复现：`python scripts/loadtest.py --base http://127.0.0.1:8080 --producers 8 --count 150`

---

## 10. 运维

### 指标

`GET /metrics`（Prometheus 文本格式）：

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `spindle_produce_records_total{topic}` | counter | 写入记录数 |
| `spindle_produce_bytes_total{topic}` | counter | 写入字节数 |
| `spindle_produce_duplicates_total{topic}` | counter | 幂等去重命中数 |
| `spindle_quota_rejected_total{topic}` | counter | 配额拒绝次数 |
| `spindle_fetch_records_total{topic}` | counter | 拉取记录数 |
| `spindle_offset_commits_total{group}` | counter | 位点提交次数 |
| `spindle_commit_fenced_total{group}` | counter | 被代际拒绝的提交 |
| `spindle_rebalances_total{group}` | counter | rebalance 次数 |
| `spindle_members_expired_total` | counter | 判死成员数 |
| `spindle_retention_deleted_segments_total{topic}` | counter | 回收段数 |
| `spindle_compaction_removed_records_total{topic}` | counter | 压缩删除记录数 |
| `spindle_topics` `spindle_groups` `spindle_log_bytes` `spindle_consumer_lag` | gauge | 集群水位 |
| `spindle_produce_latency_milliseconds{quantile}` | gauge | 写入延迟分位 |
| `spindle_fetch_latency_milliseconds{quantile}` | gauge | 拉取延迟分位 |
| `spindle_api_requests_total{path,status}` | counter | 接口请求数（按路由模板聚合，避免基数爆炸） |

### 巡检与备份

- 巡检：`GET /admin/verify`，返回每个分区的 `damaged_segments`。建议每日跑一次并接告警。
- 备份：停机后拷贝 `data/` 目录即可（段文件不可变，只有活动段会变）。
  在线备份可先 `POST /admin/maintenance` 回收，再用文件系统快照；SQLite 用 `.backup` 命令。
- 恢复：把 `data/` 放回原位启动。活动段若因断电撕裂，启动时自动截断到最后一条完整记录。

---

## 11. 目录结构

```
spindle/
├── spindle/
│   ├── config.py            # 环境变量配置
│   ├── errors.py            # 领域错误 → HTTP 状态映射
│   ├── main.py              # 应用工厂、中间件、异常处理、生命周期
│   ├── storage/
│   │   ├── codec.py         # 帧编解码 + CRC
│   │   ├── partition.py     # 段文件、稀疏索引、恢复、保留、压缩
│   │   └── manager.py       # 分区懒加载与主题目录
│   ├── meta/
│   │   ├── db.py            # SQLite 连接（线程局部）+ 写事务
│   │   └── repository.py    # 主题/生产者/组/位点/审计仓储
│   ├── service/
│   │   ├── producer.py      # 路由、幂等、配额
│   │   ├── consumer.py      # 分配、代际、位点、长轮询
│   │   ├── admin.py         # 生命周期、维护、巡检、总览
│   │   ├── reaper.py        # 后台判死/保留/压缩
│   │   └── metrics.py       # 计数器/直方图/令牌桶
│   ├── api/                 # schemas + 路由
│   └── web/index.html       # 单文件控制台
├── tests/                   # 120 个用例
├── scripts/                 # demo_data / scenarios / loadtest
├── docs/API.md
├── ARCHITECTURE.md
├── Dockerfile / docker-compose.yml / Makefile
└── screenshots/
```

---

## 12. 已知局限与演进方向

**明确的局限（不打算隐藏）**

1. **单节点、无副本**：进程/磁盘故障即不可用。生产化第一步是"分区级副本 + leader/follower"，
   写入走 leader，follower 拉取段并维护高水位，选主用租约。
2. **无跨分区事务**：一批记录跨分区写入不是原子的（每个分区独立追加）。
   需要"全成功或全失败"应引入两阶段提交或把相关记录路由到同一分区。
3. **位点与日志同盘**：SQLite 与段文件共享一个磁盘，位点提交与写日志会互相争 IO。
   分离后可让位点走低延迟存储。
4. **压缩会持锁**：压缩期间该分区读写阻塞（重写 + fsync）。大段建议调小段大小或做"分段增量压缩"。
5. **无鉴权 / 无 TLS**：当前假设部署在内网或由反向代理做认证。`X-Actor` 只是审计归属，不是身份。
6. **内存索引**：每个已加载分区的稀疏索引常驻内存（约为日志体积的 1/400）。
   主题极多时应加 LRU 卸载。
7. **长轮询占用线程**：空闲消费者多时会耗尽线程池，需要改成异步等待。

**演进路线（按性价比排序）**

1. 分区副本与高水位（解决可用性）→ 2. 消费端 offset 幂等辅助（`/groups/{g}/offsets` 已有原子性，
   补"消费-提交"示范 SDK）→ 3. 鉴权（token/ACL）与 TLS → 4. 指标直方图改为固定桶（可聚合）→
   5. 压缩改为后台任务队列 + 分段重写（消除停顿）→ 6. 异步长轮询。

---

## 13. 文档索引

- [ARCHITECTURE.md](ARCHITECTURE.md)：存储布局、恢复算法、协调协议、生命周期与并发模型的深入说明
- [docs/API.md](docs/API.md)：完整接口、字段、错误码与调用示例
- 控制台截图：[概览](screenshots/console-overview.png) · [主题](screenshots/console-topics.png) ·
  [读取](screenshots/console-consume.png) · [消费组](screenshots/console-groups.png)

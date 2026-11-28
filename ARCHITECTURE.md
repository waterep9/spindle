# Spindle 架构说明

本文回答三个问题：**数据在磁盘上长什么样**、**并发与故障时系统怎么表现**、
**为什么选这些方案而不是别的**。README 偏使用，这里偏机制。

---

## 1. 不变量（Invariants）

系统所有实现都围绕下面 6 条不变量。任何改动若破坏其中一条，必须先在文档里说明原因。

| # | 不变量 | 保障手段 |
| --- | --- | --- |
| I1 | 同一分区内 offset 严格递增且唯一 | 分区锁内分配 `next_offset`，段文件顺序写 |
| I2 | 已向生产者确认的数据在崩溃后仍可读 | 追加后 `fsync`（可关闭，显式取舍） |
| I3 | 段文件一旦封闭不再修改 | 只有活动段可写；压缩用原子替换生成新段 |
| I4 | 读到的记录一定通过 CRC 校验 | 解码即校验；损坏处截断，不返回脏数据 |
| I5 | 旧代际的消费者不能推进位点 | `(member_id, generation)` 双重校验 |
| I6 | 删除只以"整段"为单位 | 保留策略只删封闭段，活动段永不删 |

---

## 2. 模块与依赖方向

```
       ┌────────────────────────────────────────────┐
       │ api（FastAPI 路由 / schema / 错误映射）     │
       │ web（单文件控制台，只用 HTTP）              │
       └───────────────┬────────────────────────────┘
                       │ 只调用服务对象
       ┌───────────────▼────────────────────────────┐
       │ service（producer / consumer / admin /      │
       │          reaper / metrics）                 │
       └───────┬─────────────────────┬──────────────┘
               │                     │
   ┌───────────▼─────────┐   ┌───────▼──────────────┐
   │ storage（日志段）    │   │ meta（SQLite 仓储）  │
   │ 仅标准库             │   │ 仅标准库             │
   └─────────────────────┘   └──────────────────────┘
```

`storage` 与 `meta` 之间没有依赖：日志不知道主题定义，元数据不碰消息体。
服务层是唯一知道"主题有多少分区、分区文件在哪"的地方。

---

## 3. 存储引擎

### 3.1 磁盘布局

```
data/
├── spindle.db                  # 元数据（WAL 模式）
├── spindle.db-wal
└── logs/
    └── orders.events/
        ├── 0/
        │   ├── 00000000000000000000.log     # 封闭段
        │   ├── 00000000000000000000.idx     # 稀疏索引
        │   ├── 00000000000000000872.log     # 活动段
        │   └── 00000000000000000872.idx     # 滚动后写出
        └── 1/ ...
```

段名是 20 位零填充的 base offset。字典序 = 位点序，因此排序不需要解析数字，
崩溃后也不存在"目录项顺序不确定"的问题。

### 3.2 写路径

```
ProducerService.append
  ├─ 校验：批量大小 / 单条大小 / key 长度
  ├─ 配额：TokenBucket.consume(bytes) → 不足抛 429（带 retry_after_ms）
  ├─ 路由：显式分区 > crc32(key) % N > 轮询
  ├─ 幂等：按分区读 producer_state，判断 duplicate / out_of_order / 正常
  └─ PartitionLog.append(records)
        ├─ 落 stamp：offset 从 next_offset 开始逐条 +1
        ├─ 逐条 encode（帧化 + CRC）
        ├─ 循环切块：
        │    space = segment_bytes - active.size
        │    若首条装不下 → 先 roll（新段 base = 该条 offset）
        │    否则装到装不下为止 → 写块 → fsync
        └─ 更新 active 统计 / next_offset / 索引；notify_all
  └─ 元数据：一个事务内更新各分区 producer_state（last_seq / last_offset）
```

这里有两个刻意的顺序选择：

1. **先 encode 再拿锁**。编码可能耗时（大消息），放在锁外减少临界区。
2. **先落盘再写 producer_state**。崩溃窗口内会重复一条而不是丢一条（见 §7）。

### 3.3 读路径与稀疏索引

```
read(start_offset, max_records, max_bytes)
  ├─ if start_offset < first_offset → OffsetOutOfRange(earliest, latest)
  ├─ 选段：最后一个 base_offset <= start_offset 的段
  ├─ position = segment.position_for(start_offset)   # 索引二分
  ├─ 顺序读帧，跳过 offset < start_offset（压缩空洞）
  └─ 达到条数/字节上限即停（至少返回 1 条，避免大记录永远读不出来）
```

索引项在写入时按"距上一个索引位置 ≥ 4 KiB"采样。因此：

- 索引大小 ≈ 日志体积 / 4096 × 16B ≈ 日志的 0.4%；
- 最坏情况多扫 4 KiB 才能定位，一次预读即可覆盖。

### 3.4 恢复算法

```python
for path in sorted(segment_paths):
    if is_last(path):
        seg = scan(path)                     # 必须全扫：它是写入前沿
        if seg.size > seg.valid_end:         # 尾部撕裂
            truncate(path, seg.valid_end)    # 只丢未完成的写
    else:
        seg = load_index(path) or scan(path) # 信任 .idx（mtime 校验）
```

关键点：

- **只截断活动段**。封闭段按不变量 I3 不该被追加；如果它损坏，说明磁盘/人为问题，
  此时保留证据（不写）、标记 `degraded`，读请求止于损坏点，巡检报告出来。
- **只重扫一个段**。重启成本与历史数据量无关：100 个封闭段也只有 1 次全扫。
- **CRC 先于语义**。`read_frame` 在长度越界、CRC 不符、payload 尾部有多余字节时都抛
  `CorruptRecord`，避免把"半条记录 + 下一条记录的头"误读成一条合法记录。

### 3.4.1 损坏区间的读语义

损坏可能在三个时刻被发现：打开分区（扫描）、读索引失败后重扫、以及**运行期读取**。
第三种最容易被忽略：文件被外部篡改后，进程内的 `Segment` 仍持有旧的 `valid_end`，
读到坏帧时如果只是 `return`，外层循环会继续读下一个段——消费者会**静默跳过**一段数据。

因此约定：

| 情形 | 行为 |
| --- | --- |
| 活动段尾部撕裂 | 启动时截断，视为正常（未完成的写） |
| 封闭段中间损坏 | 标记 `degraded=true`、`corrupt_at=<首条不可读位点>`；读到此点即停 |
| 从 `corrupt_at` 或其之后继续读 | 返回 `500 storage_corruption`，拒绝跳过 |
| 压缩遇到 `degraded` 段 | 拒绝压缩（重写会永久丢弃损坏点之后的数据，必须由人决策） |

`corrupt_at` 会出现在 `GET /topics/{t}/partitions/{p}` 的段信息里，方便运维定位。

### 3.5 保留策略

```
while 有封闭段:
    oldest = 最早的封闭段
    if oldest.last_ts < now - retention_ms: 删除；继续
    elif total_size > retention_bytes:      删除；继续
    else: break
```

按"最旧优先"删除，且**从不删活动段**，所以分区永远可写、位点永远有上界。
删除后 `first_offset` 前移，旧位点读取会得到 `offset_out_of_range`（带 earliest/latest，
便于客户端自动纠偏）。

### 3.6 压缩

```
closed = 所有封闭段
records = 依次读出 closed 的全部记录（含墓碑）
last[key] = 该 key 最后出现的位置
kept = [r for i, r in enumerate(records) if r.key is None or last[r.key] == i]
按 segment_bytes 切块 → 写 <base>.log.tmp → fsync → 原子替换
重建索引 → 替换内存段列表
```

细节：

- **保留墓碑**。否则"删除"会在下一轮压缩后复活（旧值被当成最新值）。
- **无 key 的记录不参与压缩**（语义上无法判断重复）。
- **保留原 offset**，位点空间出现空洞，但消费者顺序不变。
- **只压缩封闭段**：活动段在并发追加，原地重写不安全。
- **遇到损坏段直接拒绝**：压缩等于"永久丢弃损坏点之后的数据"，这个决定必须由人做。
- 失败时清理 `.tmp` 文件，原段不受影响（替换前不动旧文件）。

---

## 4. 元数据模型

```mermaid
erDiagram
    TOPICS ||--o{ PRODUCER_STATE : "按分区记录幂等状态"
    TOPICS ||--o{ CONSUMER_GROUPS : "组绑定主题"
    CONSUMER_GROUPS ||--o{ GROUP_MEMBERS : "成员"
    CONSUMER_GROUPS ||--o{ COMMITTED_OFFSETS : "分区位点"

    TOPICS {
        text name PK
        int partitions
        int retention_ms
        int retention_bytes
        int max_record_bytes
        text cleanup_policy
        int quota_bytes_per_sec
    }
    PRODUCER_STATE {
        text producer_id PK
        text topic PK
        int partition PK
        int epoch
        int last_sequence
        int last_offset
    }
    CONSUMER_GROUPS {
        text id PK
        text topic
        int generation
    }
    GROUP_MEMBERS {
        text group_id PK
        text member_id PK
        int ordinal
        int last_heartbeat_at
    }
    COMMITTED_OFFSETS {
        text group_id PK
        int partition PK
        bigint offset
    }
    AUDIT_LOG {
        int id PK
        int ts
        text actor
        text action
        text target
        text detail
    }
```

设计说明：

- **`ordinal` 而非 `joined_at` 排序**：心跳会更新 `last_heartbeat_at`，用它排序会导致成员顺序
  抖动 → 分配抖动。`ordinal` 只在首次加入时分配，保证分配稳定。
- **`generation` 存在组上**，不在成员上。成员靠"当前组代际"判断自己是否过期，
  一次 `UPDATE ... generation+1` 即让所有旧成员失效。
- **`committed_offsets` 主键不含 topic**：一个组只绑定一个主题，减少一次 join。
  `topic` 列保留用于校验与清理。
- **审计与业务表同库**：审计写入与主题变更可以放进同一事务（当前实现是分开的两次写，
  因为审计失败不应阻断业务；这是取舍，见 §10）。
- **`topics.state` 支持两阶段删除**：`active` / `deleting`。删除先改状态（对读写立即不可见），
  再删目录，最后删行。若目录删除失败（文件占用、权限），行保持 `deleting`，
  由 reaper 与启动流程重试——避免"元数据已删、磁盘还占着空间"的孤儿目录。
  这是被真实事故逼出来的：一次批量删除中途被打断，就留下了无法通过 API 清理的残留。

---

## 5. 写路径的状态机（幂等）

```mermaid
stateDiagram-v2
    [*] --> NoState: 首次写入
    NoState --> Committed: 追加成功，记录 (epoch, seq, offset)

    Committed --> Duplicate: 新 epoch == 旧 且 seq <= last_seq
    Committed --> Committed: seq == last_seq + 1
    Committed --> Rejected: seq > last_seq + 1（空洞）
    Committed --> Fenced: 新 epoch < 旧 epoch
    Committed --> Committed: 新 epoch > 旧 epoch（允许任意 seq 重开）

    Duplicate --> [*]: 返回原 offset，duplicate=true
    Rejected --> [*]: 400 out_of_order（expected/actual）
    Fenced --> [*]: 409 conflict
```

为什么 `epoch` 只允许单调增？生产者重启后可能忘记旧 sequence，简单地把 epoch +1 即可
重新开始；如果允许回退 epoch，就等于允许"用旧会话覆盖新会话"，会破坏幂等保证。

批量内的 sequence 必须连续（`seq[i+1] == seq[i]+1`），否则整批拒绝。这避免了
"客户端乱序但被服务端重排成正确顺序"的隐式修复——那会让 bug 永远藏起来。

---

## 6. 消费组协调

### 6.1 时序

```mermaid
sequenceDiagram
    participant M1 as 成员 m1
    participant M2 as 成员 m2
    participant S as Spindle
    participant DB as SQLite

    M1->>S: POST /groups/g/join {topic, m1}
    S->>DB: ensure_group + add_member(ordinal=1)
    S->>DB: generation = 1
    S-->>M1: {generation:1, partitions:[0,1,2,3]}

    M2->>S: join {topic, m2}
    S->>DB: add_member(ordinal=2), generation = 2
    S-->>M2: {generation:2, partitions:[1,3]}

    M1->>S: commit {generation:1, offset:5}
    S-->>M1: 409 fenced {current_generation:2}

    M2->>S: commit {generation:2, offset:9}
    S->>DB: 校验代际/成员/单调性 → 事务提交
    S-->>M2: 200
```

### 6.2 分配规则

```python
assign(partitions=N, members=[m1, m2, ...])  # 按 ordinal 排序
    m_i 获得 {p | p % len(members) == i}
```

性质：

- 全覆盖、无重叠（每个分区恰好一个成员）；
- 成员数不整除分区数时，前几个成员多拿一个；
- 成员按 ordinal 稳定 → 相同成员集合产生相同分配（幂等），不会因心跳刷新抖动；
- 加入/离开会改变 `len(members)`，因此会重新洗牌——这是"简单优先"的取舍，
  生产级实现应做 sticky/cooperative 分配以减少搬迁。

### 6.3 判死

后台线程每 `reaper_interval_ms` 扫描 `last_heartbeat_at < now - session_timeout` 的成员，
删除并按组自增代际。判死与主动 leave 走同一段代码，因此行为一致：
被删成员的后续提交必然 `409 fenced`。

会话超时（默认 10s）与 reaper 间隔共同决定"发现故障的延迟"：
最坏 `session_timeout + interval`。调小更快发现，但网络抖动会误判。

### 6.4 位点提交的四道校验

按顺序执行，任一失败即返回，且**全部在协调锁内**（避免"校验通过后代际被改"）：

1. 代际是否等于组当前代际 → 否则 `fenced`
2. 成员是否仍在组内 → 否则 `fenced`
3. 分区是否越界 / 位点是否为负 / 是否超过分区末尾（水位）→ `validation_error`
4. 是否小于已提交位点 → `conflict`（回退必须走管理端 reset，且写审计）

第 3 步的"不超过水位"很重要：它拦住了"客户端算错位点把消费进度推到未来"这类事故。

---

## 7. 故障模型

| 故障点 | 现象 | 系统行为 | 数据结果 |
| --- | --- | --- | --- |
| 追加中进程被杀 | 活动段尾部有半帧 | 重启时扫描到 CRC/长度异常，截断到 `valid_end` | 丢最后一条未确认记录；已确认的不受影响 |
| 追加完成、元数据未更新 | `producer_state` 落后 | 客户端重试会被当作新写入 | 可能重复一条（at-least-once） |
| 段文件被外部篡改 | CRC 不符 | 读到损坏点即停；再读损坏区间返回 500；`/admin/verify` 报 `damaged` | 不返回脏数据，也不静默跳过 |
| 主题删除时文件被占用 | `shutil.rmtree` 抛 OSError | 主题标记 `deleting`（读写不可见），后台重试清理 | 元数据保留，可恢复删除 |
| 磁盘满 | 追加抛 OSError | 500 `internal_error`，不更新 `next_offset` | 无部分写入（按块写，失败块丢弃） |
| 消费者卡死（不心跳） | 超过会话超时 | reaper 删除成员、代际 +1 | 分区被重新分配，从未提交位点重投 |
| 旧消费者复活提交 | 代际落后 | 409 `fenced` | 位点不被覆盖 |
| 压缩中途崩溃 | 存在 `.tmp` 文件 | 启动只扫 `*.log`，忽略 `.tmp`；旧段完好 | 无影响（下次重压） |
| SQLite 锁竞争 | `busy_timeout` 超时 | 500，客户端重试 | 位点提交要么成功要么无副作用 |

一个容易被忽略的点：**段文件删除失败（Windows 上文件被占用）不会让维护失败**。
`enforce_retention` 对 `FileNotFoundError` 宽容，其它 `OSError` 会抛给调用方（reaper 记日志），
下轮重试。这避免了"一次删不掉就崩溃"的连锁反应。

---

## 8. 并发模型

| 资源 | 保护 | 说明 |
| --- | --- | --- |
| `PartitionLog._segments / _next_offset / _size` | `RLock` | 读写删压共用一把锁；条件变量复用同一把锁实现长轮询 |
| `PartitionLog` 缓存 `dict` | `LogManager._lock` | 只保护字典，不保护分区内部 |
| 组成员/位点变更 | `ConsumerService._coord_lock` | 分配依赖完整成员集；提交需与代际校验原子 |
| SQLite 写 | `Database.write_lock` + `BEGIN IMMEDIATE` | 单写者，避免 `SQLITE_BUSY` 抖动 |
| SQLite 读 | 线程局部连接 + WAL | WAL 允许读写并发，读不阻塞写 |
| 指标 | `Metrics._lock` | 极短临界区 |

死锁预防：锁的获取顺序固定为 `协调锁 → 分区锁 → SQLite 写锁`。
唯一可能反向的地方是"维护任务持分区锁时写审计"——实现上维护任务在**释放分区锁后**
才写审计，因此不存在环。

`RLock` 的选择：`append` 内部调用 `_roll`，`read` 内部调用 `first_offset`，
都需要可重入。

**已知代价**：同一分区的读会被写阻塞，反之亦然。压测显示 4 分区下 8 生产者 + 4 消费者
吞吐 2738 条/s，说明分区级并行已足够；若要更高，应把读路径改为"段快照 + 引用计数"，
让读不持锁。

---

## 9. 可观测性

- **请求级**：中间件生成/透传 `X-Request-Id`，返回 `X-Elapsed-Ms`，日志一行一条；
  指标按**路由模板**聚合（`/topics/{topic}/partitions/{partition}/records`），避免
  topic 名进入标签导致基数爆炸。
- **业务级**：写入/拉取/去重/配额/代际拒绝/回收/压缩 都有计数器；延迟用 4 KiB 环形样本
  计算 p50/p95/p99。
- **审计级**：谁（`X-Actor`）在什么时候对什么对象做了什么（含明细 JSON）。审计查询支持按动作过滤。
- **巡检级**：`/admin/verify` 独立重扫，不复用缓存，能发现"运行中被篡改"的文件。

指标直方图的取舍：用环形样本 + 排序算分位，实现 20 行、零依赖；缺点是样本有偏、
无法跨进程聚合（Prometheus 的 histogram 需要固定桶）。当前定位下单进程够用，
多实例部署时应换成固定桶 `_bucket` 形式。

---

## 10. 为什么不用这些方案

| 备选 | 放弃原因 |
| --- | --- |
| 消息存 SQLite（一表一记录） | 大消息导致页分裂与写放大；按 offset 范围扫描慢；删除历史需要 vacuum |
| 单文件日志 + 内存偏移表 | 文件无限增长，删除历史只能重写整个文件；崩溃恢复要扫全量 |
| 客户端 leader 分配（Kafka 经典） | 客户端要实现分配协议与状态机，SDK 复杂度高；当前只有 HTTP 客户端 |
| 用 Redis Stream 当存储 | 内存成本高、持久化语义弱，违背"落盘即确认"的目标 |
| 位点存文件 | 多成员并发提交需要自己实现原子写与冲突合并；SQLite 免费提供事务 |
| 异步全链路（asyncio + aiofiles） | 存储层是同步文件 IO，异步化收益有限；线程模型更容易保证锁语义正确 |
| 段内消息批量压缩（zstd） | 随机读需要解压整块；当前优先"读放大最小"，压缩率让位于可预测延迟 |

---

## 11. 性能模型

单条记录写入成本 ≈ `encode + write + fsync`。实测（Windows 11 / NVMe / Python 3.12）：

| 配置 | 吞吐 | p50 | 说明 |
| --- | --- | --- | --- |
| 4 MiB 段 + fsync | 2738 条/s | 22.2 ms | 默认；每次请求一次 fsync（批量 10 条） |
| 4 MiB 段 + 无 fsync | 3205 条/s | 17.7 ms | 提升 17%，崩溃可能丢最后一帧 |
| 256 KiB 段 + fsync | 2488 条/s | 25.2 ms | 滚动频繁，段数 ×16，p99 变差 |

读路径成本 ≈ `索引二分 + 顺序读 + 解码`。压测中 4 个消费者追上 12000 条写入无积压，
单次拉取中位 28–38 ms（含长轮询等待）。

瓶颈判断：

- 写入受 **fsync 延迟** 与 **GIL** 双重限制；关闭 fsync 只提升 17%，说明编码与锁不是主因。
- 段数增加会显著拉低 p99（多次 fsync + 段切换），所以默认段不宜过小。
- 消费吞吐远高于写入，说明读路径不是瓶颈（但读持锁，热点分区会成为串行点）。

---

## 12. 扩展点

想把它推进到"能上生产"的下一步：

1. **副本**：`PartitionLog` 已是"只追加 + 不可变段"，天然适合 follower 拉取。
   加 `replication factor`，leader 维护 `high_watermark`，消费者只能读到 HW 之前的数据。
2. **选主**：用租约（lease）+ 单调 term，写入请求带 term，旧 leader 的写入被拒——
   与消费组 generation 是同一套思路。
3. **鉴权**：中间件解析 token → 主体；主题级 ACL 表；审计 actor 改为从 token 派生。
4. **压缩不停顿**：把压缩改成"每次只重写一个段 + 双缓冲切换"，把 O(全量) 降为 O(段)。
5. **索引卸载**：`LogManager` 加 LRU，按访问时间卸载空闲分区的内存索引。

---

## 13. 附：一次写入的完整字节轨迹

```
POST /topics/orders.events/records
{"records":[{"key":"A-1","value":"paid"}]}

# 路由：crc32("A-1") % 4 = 2 → 分区 2
# 分配 offset：分区 2 的 next_offset = 100

段文件追加（活动段 base=00000000000000000087.log）：
  帧头    00 00 00 1d          payload_len = 29
  CRC     a1 b2 c3 d4
  offset  00 00 00 00 00 00 00 64     (100)
  ts      00 00 01 92 8a 3f 12 34
  flags   03                          (key + value)
  klen    00 03
  vlen    00 00 00 04
  hdrs    00 00
  key     41 2d 31                    "A-1"
  value   70 61 69 64                 "paid"

索引：距上一个索引位置 ≥ 4096B 时记录 (100, <position>)
元数据：producer_state（若有 producer_id）与 offset 一起可见
响应：{"results":[{"partition":2,"offset":100,"duplicate":false}]}
```

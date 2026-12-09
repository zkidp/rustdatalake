# 实时反欺诈基准：特征契约（T33）

本文是 T34（RisingWave）、T35（Spark Structured Streaming）、T36（Flink）实现特征计算的**唯一依据**。引擎实现只看本文即可；结果必须与参考实现**逐行、逐值一致**，由 `rdl bench fraud check` 判定。设计背景见 `docs/FRAUD.md`，本文与设计冲突时以本文为准。

“必须 / 不得”是规范性要求；标“（说明）”的段落和 SQL 草图只是帮助理解，不是要求。

- 参考实现：`crates/rdl-fraud/src/reference.rs`（`RefState`）。它按 Kafka offset 顺序单线程折叠事件，是一致性检查的标准答案。
- 常量与键格式：`crates/rdl-fraud/src/contract.rs`。
- 判定服务、发生器、检查器都是公共代码，引擎卡**不得修改**；发现契约或公共代码有问题时停下汇报。

## 1. 分工

| 谁 | 做什么 |
| --- | --- |
| 引擎（T34–T36） | 从消息队列读 `txn`、`transfer`；计算 §5、§6 的四张表和告警；按 §7 写入特征存储；告警写入 `alerts` 主题 |
| 判定服务（T33） | 查询分桶，合并成 1 分钟、10 分钟、1 小时窗口；规则加评分；把交易和判定写入消息队列 |
| 发生器（T33） | W1 经判定服务发交易；W2 直接写 `transfer` 主题；测时延、新鲜度、告警时延 |
| 检查器（T33） | 用参考实现重算，与引擎导出的表和告警逐行比较 |

**引擎只算分桶聚合，不算滑动窗口。** 窗口合并只在判定服务里做，所以只要分桶一致，特征就一致。

## 2. 事件

每条 Kafka 记录的 value 是一个 UTF-8 JSON 对象，表示一个事件。引擎必须忽略未列出的字段。所有整数都是 64 位有符号整数（SQL `BIGINT`），JSON 中以整数字面量出现（例如 `4992346398065154184`，不带小数点和指数）。注意 Sparkov 的 `account_id` 超过 2^53，解析时**不得**经过双精度浮点。

### 2.1 W1 交易 `txn`

| 字段 | JSON 类型 | SQL 类型 | 单位 / 含义 |
| --- | --- | --- | --- |
| `txn_id` | integer | BIGINT | 交易号，全主题唯一 |
| `event_time` | integer | BIGINT | 事件时间，Unix 毫秒（UTC） |
| `account_id` | integer | BIGINT | 账户（卡）号 |
| `merchant_id` | integer | BIGINT | 商户号 |
| `category` | string | VARCHAR | 商户类别（Sparkov 的 14 类之一） |
| `amount_cents` | integer | BIGINT | 金额，**分**，整数 |
| `city_id` | integer | BIGINT | 城市（格网）号 |
| `device_id` | integer | BIGINT | 设备号（可为负数） |
| `channel` | string | VARCHAR | `pos` / `online` |

Kafka key：`account_id` 的十进制字符串。

### 2.2 W2 转账 `transfer`

| 字段 | JSON 类型 | SQL 类型 | 单位 / 含义 |
| --- | --- | --- | --- |
| `transfer_id` | integer | BIGINT | 转账号，全主题唯一 |
| `event_time` | integer | BIGINT | 事件时间，Unix 毫秒（UTC） |
| `from_account` | integer | BIGINT | 转出账户 |
| `to_account` | integer | BIGINT | 转入账户（可以等于 `from_account`） |
| `from_bank` | integer | BIGINT | 转出行 |
| `to_bank` | integer | BIGINT | 转入行 |
| `amount_cents` | integer | BIGINT | 金额，分（不论币种，按数值计算） |
| `currency` | string | VARCHAR | 币种名 |
| `payment_format` | string | VARCHAR | 支付方式 |

Kafka key：`from_account` 的十进制字符串。

### 2.3 其他主题（引擎只写 `alerts`）

- `decisions`：判定服务写，引擎可用于落湖，特征计算**不得**使用。格式：`txn_id`、`event_time`、`account_id`、`decision`（`approve|review|decline`）、`rules`（字符串数组）、`score`（浮点）、`decided_at`（毫秒）。
- `alerts`：引擎写，见 §6.3。

## 3. 消息队列

- 主题 `txn`、`decisions`、`transfer`、`alerts`，**每个主题 1 个分区**、副本数 1。harness 在引擎启动前创建，引擎不得自行创建或改变分区数。
- 单分区意味着 **offset 顺序就是全序**。凡是本文说“顺序”的地方，指的都是该主题的 offset 顺序。引擎可以读取 offset 元数据（RisingWave `INCLUDE offset`、Spark 的 `offset` 列、Flink 的 `offset` 元数据列），在批内按 offset 排序。
- 引擎必须从最早的 offset 开始读（每档都是全新的消息队列）。
- 地址：
  - 宿主机：`127.0.0.1:19092`；
  - compose 网络内：`broker:29092`（Redpanda 和 Kafka 都用别名 `broker`）。也可从环境变量 `RDL_FRAUD_BROKER` 读取。
- 方案 A 用 Redpanda，方案 B（`*-tuned-kafka` 组）用 Apache Kafka（KRaft），地址相同。

## 4. 时间、分桶与乱序

### 4.1 分桶函数（`event_time` 总是非负）

```
bucket_start = event_time - event_time % 10000       -- W1，10 秒桶
hour_start   = event_time - event_time % 3600000     -- W2，1 小时桶
day          = event_time - event_time % 86400000    -- UTC 日起点，毫秒
```

`day` 是 UTC 当天 00:00 的**毫秒时间戳**，不是日期，也不是天数。

### 4.2 水位线与迟到事件

- 允许乱序 2 秒。按主题 offset 顺序，设 `max_seen` 为此前（含本条）见过的最大 `event_time`；事件 `e` 是**迟到的**，当且仅当 `e.event_time < max_seen_before(e) - 2000`。恰好落后 2000 毫秒的事件**不**算迟到。
- 迟到事件丢弃，不进入任何表和告警，并计数。
- 正常运行时发生器不会产生迟到事件（W2 按时间顺序写入；W1 的乱序只来自判定时延的差异，在可持续档位内远小于 2 秒）。
- **一致性只在参考实现的迟到计数为 0 时才有定义。** 检查器在结果中报告参考实现的迟到数（`ref_late`）；不为 0 时，即使各表一致，该档也记为 `LATE`（不算通过），不一致的部分归因到迟到。这样 Spark 那种“按批推进水位线”的实现，在没有迟到事件时与逐条推进的实现结果相同。
- 引擎**应当**报告自己的丢弃数（§7.3），没有报告的写 `n/a`。

### 4.3 时间语义

所有聚合按**事件时间**分桶，不得使用处理时间。聚合以更新（upsert）方式输出，不得等窗口关闭才输出（不得使用 emit-on-window-close）：判定服务要看到当前桶的最新值。

## 5. W1 表

### 5.1 `w1_bucket`，主键 `(account_id, bucket_start)`

对每个账户、每个 10 秒桶内的全部（未迟到的）交易：

| 列 | 类型 | 定义 |
| --- | --- | --- |
| `account_id` | BIGINT | |
| `bucket_start` | BIGINT | §4.1 |
| `cnt` | BIGINT | 笔数 |
| `sum_cents` | BIGINT | `amount_cents` 之和（SQL 引擎注意：`SUM(BIGINT)` 可能返回 NUMERIC / DECIMAL，必须转回 BIGINT） |
| `max_cents` | BIGINT | `amount_cents` 最大值 |
| `small_cnt` | BIGINT | `amount_cents <= 100` 的笔数 |
| `last_event_time` | BIGINT | `event_time` 最大值 |
| `last_city_id` | BIGINT | 桶内 `(event_time, txn_id)` 字典序最大的那笔交易的 `city_id`。即取 `event_time` 最大的一笔；同一毫秒有多笔时取 `txn_id` 最大的那笔 |

所有列都与到达顺序无关，所以同一批事件不论以何种顺序处理，结果都相同。

（说明）SQL 草图：

```sql
SELECT account_id,
       event_time - event_time % 10000              AS bucket_start,
       COUNT(*)                                     AS cnt,
       CAST(SUM(amount_cents) AS BIGINT)            AS sum_cents,
       MAX(amount_cents)                            AS max_cents,
       COUNT(*) FILTER (WHERE amount_cents <= 100)  AS small_cnt,
       MAX(event_time)                              AS last_event_time,
       -- city of the row with the largest (event_time, txn_id)
       (ARRAY_AGG(city_id ORDER BY event_time DESC, txn_id DESC))[1] AS last_city_id
FROM txn
GROUP BY account_id, event_time - event_time % 10000;
```

`last_city_id` 也可以用 `(event_time, txn_id, city_id)` 的结构体取 MAX、Top-1 或 DataStream 状态实现；结果必须与上面的定义相同。

### 5.2 `w1_day_merchants`，主键 `(account_id, day)`

| 列 | 类型 | 定义 |
| --- | --- | --- |
| `account_id` | BIGINT | |
| `day` | BIGINT | §4.1，UTC 日起点毫秒 |
| `distinct_merchants` | BIGINT | 当天不同 `merchant_id` 的个数，**精确去重**。不得使用 HyperLogLog 等近似算法 |

### 5.3 保留期

- `w1_bucket`：引擎至少保留 `bucket_start >= bucket_start(max_event_time) - 3600000` 的桶（1 小时）。更早的桶可以清理（RisingWave 时间过滤、Spark 水位线清理、Flink 状态 TTL 等）。检查器只比较这个范围内的桶，范围之外的行两边都不比。
- `w1_day_merchants`：至少保留当天和前一天的行。检查器比较全部行（单档运行不超过一小时，正常情况下只涉及一到两天）。
- 判定服务只查询最近 360 个桶，所以清理得更早会改变判定结果，不允许。

## 6. W2 表与告警

### 6.1 `w2_bucket`，主键 `(account_id, hour_start)`

每笔转账对**转出账户**计一次“出”，对**转入账户**计一次“入”。自转账（`from_account = to_account`）对同一账户出、入各计一次。账户在该小时只要出现过一次（无论方向），就有一行，没有的方向为 0。

| 列 | 类型 | 定义 |
| --- | --- | --- |
| `account_id` | BIGINT | |
| `hour_start` | BIGINT | §4.1 |
| `out_cnt` | BIGINT | 该账户作为 `from_account` 的笔数 |
| `out_cents` | BIGINT | 上述转账 `amount_cents` 之和 |
| `in_cnt` | BIGINT | 该账户作为 `to_account` 的笔数 |
| `in_cents` | BIGINT | 上述转账 `amount_cents` 之和 |

（说明）SQL 草图：先把每笔转账展开成两行 `(from_account, 'out', amount)`、`(to_account, 'in', amount)`（`UNION ALL`），再按 `(account_id, hour_start)` 分组、用 `FILTER` 分方向求和。

### 6.2 `w2_day_counterparties`，主键 `(account_id, day)`

账户当天只要作为转出方或转入方出现过一次，就有一行。

| 列 | 类型 | 定义 |
| --- | --- | --- |
| `account_id` | BIGINT | |
| `day` | BIGINT | §4.1 |
| `distinct_senders` | BIGINT | 当天转入该账户的不同 `from_account` 个数（自转账时包括它自己），精确去重 |
| `distinct_receivers` | BIGINT | 当天该账户转出到的不同 `to_account` 个数，精确去重 |

保留期：W2 的两张表都至少保留到当天结束后 1 小时。检查器比较全部行。

### 6.3 告警 `w2_alert`

三条规则，阈值来自 profile 的 `[w2]` 段，并以环境变量传给引擎（§8.3）。默认值：

| 规则 `rule` | 告警账户 | 条件（当天，`day` 按触发事件的 `event_time` 计算） | 默认阈值 |
| --- | --- | --- | --- |
| `fan_in` | `to_account` | `distinct_senders >= N_in` | `RDL_FRAUD_FAN_IN_MIN_SENDERS=10` |
| `fan_out` | `from_account` | `distinct_receivers >= N_out` | `RDL_FRAUD_FAN_OUT_MIN_RECEIVERS=10` |
| `structuring` | `from_account` | 当天 `amount_cents` 在 `[MIN, MAX)` 内的转出笔数 `>= K`（只计转出方向） | `RDL_FRAUD_STRUCTURING_MIN_CENTS=900000`、`RDL_FRAUD_STRUCTURING_MAX_CENTS=1000000`（不含）、`RDL_FRAUD_STRUCTURING_MIN_COUNT=3` |

**语义（规范性）：**

1. 告警键为 `(account_id, day, rule)`。每个键**最多产出一次**，同一个键不得写出第二条（包括撤回、更新、重放）。
2. **首次成立时产出。** 把该账户当天的（未迟到的）事件按 `transfer` 主题的 **offset 顺序**逐条加入。使条件从不成立变为成立的那一条事件，就是**触发事件**：
   - `fan_in`：按 offset 顺序，`to_account` 当天第 `N_in` 个**不同**的 `from_account` **首次出现**的那一笔；
   - `fan_out`：`from_account` 当天第 `N_out` 个不同的 `to_account` 首次出现的那一笔；
   - `structuring`：`from_account` 当天第 `K` 笔金额落在区间内的转出。
   
   重复的对手方不推进计数。条件只会从不成立变为成立，不会反过来，所以触发事件唯一。
3. 告警必须在处理到触发事件时**立即**产出（Spark 为该微批结束时），不得等窗口或当天结束。
4. 一笔转账可以同时触发多条告警（例如同时满足 `structuring` 和 `fan_out`，以及对方账户的 `fan_in`）。

**告警消息**写入 `alerts` 主题，Kafka key 为 `account_id` 的十进制字符串，value 为 JSON：

| 字段 | JSON 类型 | 定义 |
| --- | --- | --- |
| `account_id` | integer | 告警账户 |
| `day` | integer | §4.1，按触发事件计算 |
| `rule` | string | `fan_in` / `fan_out` / `structuring` |
| `trigger_event_time` | integer | 触发事件的 `event_time` |
| `trigger_transfer_id` | integer | 触发事件的 `transfer_id`（发生器用它查实际发送时间，算告警时延） |

告警在主题中的先后顺序不作要求。检查器按键比较全部字段，并把重复键算作不一致。

（说明）各引擎的可行实现：

- RisingWave：对 `(to_account, day, from_account)` 取首次出现的 offset（`MIN(offset)`），再按 offset 对这些首次出现编号（`ROW_NUMBER() OVER (PARTITION BY to_account, day ORDER BY first_offset)`），取编号等于 `N_in` 的那一行；`structuring` 直接对区间内的转出按 offset 编号，取等于 `K` 的那一行。offset 单调递增，所以已确定的编号不会被撤回。用 append-only sink（`force_append_only`）写入 `alerts`。`INCLUDE offset` 的列是 VARCHAR，排序前必须转成 BIGINT。
- Spark：`flatMapGroupsWithState` / `transformWithState`，状态中保存去重集合、计数和“已产出”标记；批内先按 offset 排序再逐条处理。
- Flink：按告警账户 `keyBy` 的 `KeyedProcessFunction`，状态同上。单分区源保证同一键内按 offset 顺序到达。

## 7. 特征存储格式

### 7.1 Redis（`r/redis`、J 组、F 组、`ref` 组）

开发者 2026-12-09 确定（T33 卡原写为哈希，因 RisingWave v3.1.2 的 Redis sink 只能写字符串、不能设 TTL 而修改）：**每行一个字符串键，值为该行的 JSON 对象。**

| 表 | 键 | 值（JSON 对象，至少包含这些字段；可以有多余字段） | TTL |
| --- | --- | --- | --- |
| `w1_bucket` | `w1:{account_id}:{bucket_start}` | `account_id`、`bucket_start`、`cnt`、`sum_cents`、`max_cents`、`small_cnt`、`last_event_time`、`last_city_id` | 4200 秒 |
| `w1_day_merchants` | `w1d:{account_id}:{day}` | `account_id`、`day`、`distinct_merchants` | 172800 秒 |
| `w2_bucket` | `w2:{account_id}:{hour_start}` | `account_id`、`hour_start`、`out_cnt`、`out_cents`、`in_cnt`、`in_cents` | 90000 秒 |
| `w2_day_counterparties` | `w2d:{account_id}:{day}` | `account_id`、`day`、`distinct_senders`、`distinct_receivers` | 172800 秒 |

- 键中的数字是十进制整数，不补零，例如 `w1:4000000000000001:1765238400000`。
- 值中的整数写成 JSON 整数（读取方也接受十进制字符串，但推荐整数）。键中的数字必须与值中的键字段一致，检查器发现不一致直接报错。
- **写入是 upsert，值是该行最新的完整聚合，不是增量。** 不允许只写变化的字段。
- **过期：** 能设 TTL 的引擎（Spark、Flink、`ref`）每次写入都用 `SET key value EX ttl`。RisingWave 的 Redis sink 不能设 TTL，改为用 `FORMAT UPSERT ENCODE JSON` 加时间过滤：行离开保留期时产生撤回，sink 对它发 `DEL`。两种方式都必须满足 §5.3 和 §6.2 的保留期。
- 地址：宿主机 `redis://127.0.0.1:6379`，compose 网络内 `redis:6379`。

（说明）判定服务一次 `MGET` 读 361 个键（360 个桶加 1 个日去重键）。

### 7.2 PostgreSQL 协议（`r/direct`，RisingWave 物化视图）

- 物化视图（或表）名与列名、列类型严格如下，**全部 BIGINT**：
  - `w1_bucket(account_id, bucket_start, cnt, sum_cents, max_cents, small_cnt, last_event_time, last_city_id)`，主键 `(account_id, bucket_start)`；
  - `w1_day_merchants(account_id, day, distinct_merchants)`，主键 `(account_id, day)`；
  - `w2_bucket(account_id, hour_start, out_cnt, out_cents, in_cnt, in_cents)`，主键 `(account_id, hour_start)`；
  - `w2_day_counterparties(account_id, day, distinct_senders, distinct_receivers)`，主键 `(account_id, day)`。
- 判定服务使用以下**预编译语句**（`$n` 均为 BIGINT 参数），点查必须走主键前缀，不得全表扫描（T34 用 `EXPLAIN` 确认）：

```sql
-- window lookup (360 buckets)
SELECT bucket_start, cnt, sum_cents, max_cents, small_cnt, last_event_time, last_city_id
FROM w1_bucket WHERE account_id = $1 AND bucket_start >= $2 AND bucket_start <= $3;
-- distinct merchants of the day
SELECT distinct_merchants FROM w1_day_merchants WHERE account_id = $1 AND day = $2;
-- freshness probe
SELECT cnt FROM w1_bucket WHERE account_id = $1 AND bucket_start = $2;
```

- 检查器用 `SELECT <上述列> FROM <表>` 全量导出。
- 默认地址 `pg://root@127.0.0.1:4566/dev`，可在 `group.toml` 的 `store_url` 中改。

### 7.3 迟到计数（可选，推荐）

- Redis：字符串键 `rdl:late_dropped:w1`、`rdl:late_dropped:w2`，值为十进制整数。
- PostgreSQL：关系 `late_dropped(workload VARCHAR, n BIGINT)`，`workload` 为 `w1` / `w2`。
- 检查器另外用参考实现计算迟到数，二者都写进 `fraud_throughput.csv`。

## 8. 组目录与运行骨架

### 8.1 目录

```
bench/fraud/groups/<组名>/
  group.toml      必需
  compose.yaml    可选：本组的引擎容器
  ...             SQL、作业源码、Dockerfile 等
```

组名用连字符：`r-direct-default`、`r-direct-tuned`、`r-redis`、`j-default`、`j-tuned`、`j-tuned-kafka`、`f-default`、`f-tuned`、`f-tuned-kafka`。

### 8.2 `group.toml`

```toml
name = "r-redis"                 # 必须与目录名相同
description = "..."
workloads = ["w1", "w2"]         # 本组实现的负载
broker = "redpanda"              # redpanda | kafka
feature_store = "redis"          # redis | pg
store_url = "redis://127.0.0.1:6379"   # 可选；pg 默认 pg://root@127.0.0.1:4566/dev
compose = "compose.yaml"         # 可选
services = ["meta", "compute"]   # 可选：只启动这些服务；省略则启动 compose.yaml 中全部（无 profile 的）服务
ready_timeout_secs = 300
setup = [                        # 可选：topic 创建后、负载开始前依次执行（argv，工作目录为组目录）
  ["docker", "compose", "-p", "rdl-fraud", "exec", "-T", "frontend", "psql", "-f", "/sql/w1.sql"],
]
[[ready]]                        # 就绪检查，按顺序全部通过才继续
kind = "tcp"                     # tcp | http | command
address = "127.0.0.1:4566"
[env]                            # 可选：额外环境变量（compose 和 setup 都能看到）
FOO = "bar"
```

`builtin_engine = "ref"` 只用于 `ref` 组。

### 8.3 compose 约定

- harness 执行 `docker compose -p rdl-fraud -f bench/fraud/compose.yaml -f <组>/compose.yaml --profile <broker> [--profile redis] up -d --wait`，所以组内服务与公共服务在同一网络，可直接用 `broker:29092`、`redis:6379`。
- 每个容器都必须设置 `cpuset: "${RDL_FRAUD_STACK_CPUS}"` 和 `mem_limit`（内存取自 `RDL_FRAUD_MEM_*`，见 profile 的 `[memory]`），引擎、消息队列和 Redis 共用被测栈的 CPU。发生器和判定服务由 harness 用 `taskset` 固定在 `RDL_FRAUD_LOAD_CPUS` 上。
- 每个服务都要有 `healthcheck`（`--wait` 依赖它）。
- harness 提供的环境变量：

| 变量 | 含义 |
| --- | --- |
| `RDL_FRAUD_WORKLOAD` | `w1` 或 `w2` |
| `RDL_FRAUD_BROKER` | `broker:29092` |
| `RDL_FRAUD_STACK_CPUS` / `RDL_FRAUD_LOAD_CPUS` | CPU 列表 |
| `RDL_FRAUD_MEM_<KEY>` | profile `[memory]` 中的每一项，键名大写 |
| `RDL_FRAUD_FAN_IN_MIN_SENDERS` 等 5 个 | W2 阈值（§6.3） |

### 8.4 每档的流程

1. `down -v` 清场，`up -d --wait`；
2. 创建四个主题（§3），执行就绪检查，执行 `setup`；
3. 启动判定服务（W1）和内置引擎（仅 `ref`）；
4. 发生器预热，再测量；
5. 等特征存储稳定：每 2 秒导出一次全部表并读 `alerts` 的高水位，连续 3 次不变即视为稳定（上限 300 秒）；
6. 一致性检查（§9）；
7. 停止进程，`down -v --remove-orphans`。

引擎必须在第 2 步之后、第 4 步之前就能消费。从启动到能输出结果的时间计入冷启动，不计入时延。

## 9. 一致性检查

`rdl bench fraud check --results <档目录>`（`run` 会自动执行）：

1. 读出 `txn`（或 `transfer`）主题的全部记录，按 offset 顺序用参考实现折叠；
2. 从特征存储导出四张表（Redis 用 `SCAN` + `MGET`，PG 用全量 `SELECT`），读出 `alerts` 主题的全部告警；
3. 逐行比较：
   - W1：`w1_bucket`（只比 §5.3 保留期内的桶）、`w1_day_merchants`；
   - W2：`w2_bucket`、`w2_day_counterparties`、`w2_alert`；
   - 缺行、多行、值不同、告警键重复，都算 MISMATCH，列出前 20 条差异。
4. 判定服务（W1）在检查前先把所有已入队的 `txn` / `decisions` 记录刷到消息队列（`POST /admin/flush`），之后才开始等待稳定。
5. **离线判定一致性（W1）：** 特征稳定后，从 `txn` 主题按 offset 等间隔抽取 1 万笔（排除探针账户），以 `dry_run` 方式请求判定服务；判定结果、命中规则、分数（按位比较）、窗口特征和桶范围都必须与参考实现相同。

结果写进 `fraud_check.csv` 和档目录下的 `check.json`。

## 10. 判定服务读到的东西（说明，引擎无需实现）

- 对交易 `t`：`to = bucket_start(t.event_time)`，`from = to - 359 × 10000`；1 分钟窗口为 `bucket_start >= to - 50000`，10 分钟为 `>= to - 590000`，1 小时为整个范围。
- 窗口特征：各窗口的 `cnt`、`sum` 之和，`max_1m`、`max_1h`，`small_10m`；`last_event_time` / `last_city_id` 取 1 小时范围内 `last_event_time` 最大的桶；当天的 `distinct_merchants`。
- 规则（profile `[w1]`）：1 分钟笔数 ≥ 5 → review；金额 ≥ 30 天均额 × 10 且为新设备 → decline；10 分钟小额笔数 ≥ 3 → decline；与上一笔城市不同且间隔 < 30 分钟 → review；模型分数 ≥ 0.8 → review。
- 模型输入为 20 个特征（顺序见 `crates/rdl-fraud/src/features.rs` 的 `MODEL_FEATURES`）。

## 11. 示例（与参考实现单元测试一致）

设 `T0 = 1765238400000`（2025-12-09T00:00:00Z，同时是桶、小时和日的起点）。

**W1：** 账户 7 依次（offset 顺序）到达：

| txn_id | event_time | merchant | amount_cents | city |
| --- | --- | --- | --- | --- |
| 1 | T0+100 | 1 | 100 | 10 |
| 5 | T0+900 | 2 | 5000 | 11 |
| 3 | T0+900 | 2 | 50 | 12 |
| 9 | T0+50 | 3 | 70 | 13 |
| 10 | T0+10000 | 1 | 1 | 14 |

结果：

- `w1:7:T0` = `{cnt:4, sum_cents:5220, max_cents:5000, small_cnt:3, last_event_time:T0+900, last_city_id:11}`（T0+900 有两笔，取 `txn_id` 较大的 5）；
- `w1:7:T0+10000` = `{cnt:1, …, last_city_id:14}`；
- `w1d:7:T0` = `{distinct_merchants:3}`。

**迟到：** 依次到达 `event_time` 为 T0+5000、T0+3000、T0+2999 的三笔，第三笔迟到（落后 2001 毫秒），丢弃并计数；第二笔恰好落后 2000 毫秒，保留。

**W2 `fan_in`：** 账户 9 依次收到 15 笔转账，第 i 笔（i = 0..14，`transfer_id = i+1`，`event_time = T0 + i×1000`）的转出方为 `100+i`，只有 i = 3 时转出方是 100（重复）。不同转出方的个数在 i = 10 时第一次达到 10，所以只产出一条告警：

```json
{"account_id": 9, "day": T0, "rule": "fan_in", "trigger_event_time": T0+10000, "trigger_transfer_id": 11}
```

**W2 `structuring` / `fan_out`：** 账户 5 当天依次向 12 个不同账户各转 950000 分：第 3 笔（`transfer_id = 3`）触发 `structuring`，第 10 笔（`transfer_id = 10`）触发 `fan_out`。次日同样的条件会再各产出一次（`day` 不同）。金额恰好为 1000000 分的转账不计入 `structuring`。

## 12. 引擎卡自查清单

- [ ] 两个主题都从最早 offset 读，按 §2 的类型解析，`BIGINT` 不经过浮点。
- [ ] 分桶用 §4.1 的整数公式，按事件时间，2 秒水位线。
- [ ] `last_city_id` 按 `(event_time, txn_id)` 取最大。
- [ ] `sum_cents` 等列输出为 BIGINT。
- [ ] 去重精确，没有近似算法。
- [ ] 告警按 offset 顺序判定首次成立，每键只写一次，撤回和更新不写出。
- [ ] Redis：字符串键、JSON 值、完整行 upsert；过期方式满足保留期。
- [ ] PG：表名、列名、主键与 §7.2 相同，点查走主键。
- [ ] 所有容器有 cpuset、mem_limit、healthcheck。
- [ ] `rdl bench fraud run --group <组> --workload w1/w2 --source synthetic --rates 500` 的检查全部 MATCH，离线判定 MATCH。

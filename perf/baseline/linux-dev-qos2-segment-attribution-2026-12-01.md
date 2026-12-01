# Linux 开发服务器 QoS 2 分段归因（2026-12-01）

## 结论

QoS 2 的尾延迟**不是 inflight 窗口不足**造成的：

- 三轮诊断中 inflight 深度 p50 为 1、p95 为 2–3、p99 为 7–8，上限是 32；
- 把 `MaxInflight` 放大到 64 或 128，深度只升到 p99 9/11，p99 反而从 63 ms 升到
  70 ms 与 101 ms。

慢在 ACK 往返：

| 段 | p50 | p99 |
|---|---:|---:|
| 入站 PUBLISH → PUBREC 写出 | 6 µs | 17 µs |
| 出站 PUBLISH → 收到 PUBREC | 4.3 ms | 36.7 ms |
| 收到 PUBREC → 收到 PUBCOMP | 1.8 ms | 33.6 ms |
| 进入 inflight → PUBCOMP 完成 | 6.1 ms | 70.3 ms |

入站处理（去重、存储、PUBREC）是微秒级；订阅端的两个往返段是毫秒到几十毫秒级。

## 测量方式

- `serve --diagnostics true --fanout-probe-ms 1000`，broker 每秒向 stderr 输出一行
  `FANOUT {json}`，`run-cell.sh` 将其合并进 `broker.log`；取每轮最后一行。
- 3 轮诊断 + 2 轮窗口扫描，均为 `-SmokeMessages 3000`（无 warmup）、
  `THROUGHPUT_PUBLISH_INTERVAL_MS=10`、100 订阅、8 KiB。
- 诊断开启时每秒序列化一次快照，吞吐数字不作门禁；只用于段耗时与深度分布。

## 三轮诊断（MaxInflight=32）

| 轮 | 投递率 | p99 ms | P→PUBREC p50/p99 | PUBREC→PUBCOMP p50/p99 | Inflight→PUBCOMP p50/p99 | 深度 p50/p95/p99 |
|---|---:|---:|---:|---:|---:|---:|
| a | 9,660/s | 66 | 4,267 / 41,771 µs | 1,804 / 38,305 µs | 6,094 / 80,000 µs | 1 / 2 / 8 |
| b | 9,643/s | 61 | 5,116 / 33,636 µs | 2,154 / 29,537 µs | 7,387 / 61,689 µs | 1 / 3 / 7 |
| c | 9,732/s | 63 | 4,239 / 36,681 µs | 1,731 / 33,636 µs | 6,092 / 70,251 µs | 1 / 3 / 7 |

三轮方向一致，深度没有接近 32，所以窗口不是限制因素。

## 窗口扫描

| MaxInflight | 投递率 | p99 ms | 深度 p50/p95/p99 |
|---:|---:|---:|---:|
| 32 | 9,660/s | 63 | 1 / 3 / 7 |
| 64 | 9,667/s | 70 | 1 / 3 / 9 |
| 128 | 9,658/s | 101 | 1 / 5 / 11 |

放大窗口只会让更多消息同时处于握手状态，尾延迟变差；这条路线关闭。

## 可能的来源（下一轮验证，不在本轮实施）

1. **PUBREL 走 egress 控制队列**：`SendPubRelAsync` 使用 `coalesceOnShard: true`，
   PUBREL 与数据批次共用出站路径。`PUBREC→PUBCOMP` 的 p99 33.6 ms 包含这段排队。
   候选：让 PUBREL/PUBCOMP 走独立的高优先级控制通道，或测量它与数据批次的先后关系。
2. **订阅端 PUBLISH 写出时机**：`Publish→PUBREC` 的 p50 4.3 ms 说明从进入 inflight
   到消息真正写出存在延迟。候选：检查 `SelectBatch` 之后到 `FlushOutputAsync` 之间的
   调度间隔。
3. **客户端侧**：eMQTT-Bench 0.6.4 在同一 2 vCPU 上处理 100 条 QoS 2 订阅流，
   本身可能成为瓶颈。需要用 `outbound` 模式或独立客户端区分 broker 与客户端成本。

## 限制

- 三轮都是 smoke 口径（无 warmup、固定 10 ms 发布间隔），与正式三轮的 7,111/s、
  p99 83 ms 不同；分段比例可参考，绝对值不可混用。
- `MaxInflight` 扫描各只有 1 轮，只用于判断方向。
- `Publish→PUBREC` 的起点是进入 inflight 的时刻，包含编码与写出的时间。

## 原始数据

- `artifacts/emqtt-bench/qos2-seg-a/`、`qos2-seg-b/`、`qos2-seg-c/`
- `artifacts/emqtt-bench/qos2-win-64/`、`qos2-win-128/`
- 每轮 `broker.log` 末尾包含 `FANOUT` 快照，`summary.json` 含投递率与 p99。

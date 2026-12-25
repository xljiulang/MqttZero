# MQTTZero Egress 写入布局统一计划

> 状态：已拒绝，不再执行。两个快速失败格在固定路径和第二级回退后均出现
> 吞吐 `-28%` 至 `-38%`、delivery p99 `1.35x` 至 `1.52x` 回退，详见
> `perf/baseline/tencent-egress-write-layout-uniform-20261225.md`。后续仅删除
> 活动连接数条件，保留其余写入策略。
> 分支：在 `perf/egress-uniform-batch-budget` 上追加独立提交，不混入批次预算提交。
> 日期：2026-12-25

## 前置条件

- `perf/egress-uniform-batch-budget` 上“删除 `MqttZeroEgressBatchPolicy`、统一
  `OutboundBatchBytes`（512 KiB）/ `OutboundBatchMessages`（128）”的 Tencent A/B
  已完成，20 格全部通过吞吐、delivery p99 和 RSS 门禁，并已写入 `perf/baseline/`。
- 如果该 A/B 失败，先按批次计划回退，不启动本计划。
- 本计划的 A/B 基线是批次改动完成后的分支提交，不是 `master`，避免两个变量混在一起。
- 不触碰工作区里未提交的 `src/MqttZero.Client/packages.lock.json`。
- 旧分支 `perf/egress-per-connection-budget` 的提交不参与本次工作。

## 目标

删除 PUBLISH 写入布局按活动连接数、Payload 大小和属性自动选模式的策略，固定为一条可预测的路径：

- WebSocket：每条 MQTT 报文一个 WS 帧；逐条尝试整包 `SingleSpan`，内存池给不出连续
  Span 时回退分段编码。
- TCP：批次仍按 512 KiB / 128 条组批并一次 Flush；批内每条报文尝试整包 `SingleSpan`，
  失败回退 `StreamingEncode`。
- 删除 `MqttZeroPublishWritePolicy`、`MqttZeroPublishWriteMode`、`LowFanoutMaxConnections`
  和 `LargePayloadThreshold` 的一切运行时分支；不新增公开或 internal 选项。
- 从 Egress 和连接写入路径移除 `activeConnectionCount` 的读取与传参。

现有证据：

- `publish-writer-layout-bdn-20261207.md`：64 KiB 下 `SingleSpan` 在 1/100 订阅都最快
  （比 `HeaderThenPayload` 快 2%–4%，比 `StreamingEncode` 快 7%–10%）。
- `tencent-publish-writer-low-fanout-20261207.md`：低扇出 `SingleSpan` 在
  `QoS1 / 1 / exact 8/16/32/64 KiB` 达到 `1.020x/1.000x/1.065x/1.016x`。
- 尚未验证的风险只在高频小包、高扇出下连续 Span 对 Kestrel 内存池 RSS/p99 的影响，
  由本计划的 A/B 覆盖。

## 实现

### 写入路径

- 删除 `src/MqttZero.Server/Clients/MqttZeroPublishWritePolicy.cs` 与
  `MqttZeroPublishWriteMode.cs`。
- `MqttZeroBrokerClientConnection.WritePublishBatch`：删除模式解析，每条消息直接调用
  `MqttPublishPacketCodec.TryEncodeWholePacketToWriter`；返回 `false` 时调用
  `MqttPublishPacketCodec.Encode`（分段回退）。`WritePublishBatch` 不再接收
  `activeConnectionCount`。
- `WritePublishPacketAsync`（WebSocket 及单发路径）：删除 `ResolveSingle`，所有传输
  都先尝试 `TryEncodeWholePacketToWriter`，失败回退 `Encode`；WebSocket 仍保持
  “每条 MQTT 报文一次写入 + 一次 Flush”，即一条报文一个 WS 帧。
- 删除 `EncodePublishBatchAsync`、`SendPublishBatchAsync`、`WritePublishBatchCoreAsync`、
  `WritePublishBatch` 的 `activeConnectionCount` 参数；同步删除
  `MqttZeroSessionEgress.DrainQueuedMessagesAsync` / `ResumeInflightMessagesAsync` 中的读取与传参。
- `MqttZeroSessionEgressServices` 删除 `ActiveConnectionCount` 属性和构造参数；
  `MqttZeroBroker.Delivery.cs` 构造服务时删除 `() => ActiveConnectionCount`。
- 保留 `MqttPublishPacketCodec.EncodeToWriter` 供
  `benchmarks/MqttZero.Benchmarks/PublishPipeWriterLayoutBenchmarks.cs` 使用；
  `HeaderThenPayload` 仅作为基准对照存在，生产路径不再调用。

### 预设的失败处理

- 先跑固定路径（`SingleSpan → StreamingEncode`）的完整测试与 A/B。
- 如果高频小包、高扇出格出现超过 5% 的吞吐/p99/RSS 回退：按以下预定阶梯改为
  `SingleSpan → HeaderThenPayload（属性为空时）→ StreamingEncode`，即仅在连续 Span
  获取失败时使用 `EncodeToWriter`，仍不引入连接数/大小策略；然后用同一矩阵复测。
- 如果第二级回退仍不通过：整体回退本计划的写入布局提交，保留批次统一改动；不在本任务中
  调阈值或恢复连接数选择。

### 文档

- 重写 `docs/architecture/publish-writer.md`：删除三种写模式表和
  `LowFanoutMaxConnections` / `LargePayloadThreshold` 描述；改为“固定 SingleSpan 优先 +
  StreamingEncode 回退”“WebSocket 一帧一报文”两节，并记录 64 KiB 布局微基准和本次 A/B。
- 更新 `docs/architecture/runtime.md` 的 PUBLISH Writer 描述与
  `docs/architecture/egress-batching-theory.md` 中涉及写入布局的引用。
- 保持 `MqttZeroOptions` 不新增公开配置；如果最终决定不增加选项，文档明确写出这一点。

## 测试

- 删除 `tests/MqttZero.Tests/Broker/MqttZeroPublishWritePolicyTests.cs`。
- 更新 `tests/MqttZero.Tests/Broker/PublishBatchEncodingTests.cs`：
  - 去掉所有 `activeConnectionCount` 实参；
  - `LowFanoutBatchUsesSingleSpanForEveryPublish` 改为
    `BatchUsesSingleSpanForEveryPublish`，覆盖高低扇出同等行为；
  - `HighFanoutBatchUsesMasterZeroHintPath` 改为高扇出也断言
    `PositiveSpanCount == 消息数`、`ZeroSpanCount == 0`、每报文 `Advance` 一次；
  - `SegmentedLayoutUsesZeroHintSpansForV311AndV500` 改为“连续 Span 不可用时回退分段编码”，
    用一个不能提供连续块的测试 `PipeWriter` 触发 `TryEncodeWholePacketToWriter == false`，
    断言字节仍可被 `MqttPacketCodec` 解码；
  - `WebSocketBatchWritesOneSpanPerPublish` 保持断言：每报文一次写入、一次 Flush。
- 更新 `ClientWriteSerializationTests`、`PublishBatchEncodingTests` 等所有
  `SendPublishBatchAsync` / `EncodePublishBatchAsync` 调用点，去掉 `activeConnectionCount`。
- 热路径分配测试保持 `0 B/op`；WebSocket 单帧与 MQTT 3.1.1/5.0 字节一致性测试保持通过。

## A/B 与准入

- 测量机：Tencent Cloud（2 vCPU，3.6 GiB），驱动固定：
  `BROKER_CPU_SET=0 CLIENT_CPU_SET=1 taskset -c 1 dotnet <candidate>/MqttZero.BrokerBenchmarks.dll ab ...`
  `--max-pending 1024 --max-pending-bytes 67108864 --warmup 5 --seconds 20 --rounds 3
  --min-gain-percent -5 --max-delivery-p99-regression-percent 5`。
- 基线与候选：基线为当前批次统一提交（`perf/egress-uniform-batch-budget` 的 HEAD），
  候选为本计划的写入布局提交；两者都发布 linux-x64 程序集。
- 快速失败格（先跑）：`QoS0 / 100 / 8 KiB` 与 `QoS0 / 100 / 16 KiB`；两格都通过后再跑完整矩阵。
- 完整矩阵：`QoS0,1 × Subscribers=1,100 × Payload=8192,16384,32768,65536,131072`，
  另加 `QoS0,1 × Subscribers=500 × Payload=8192,16384,65536`。每格 3 轮。
- 准入：任一格吞吐或 delivery p99 相对基线回退超过 5%、RSS 中位数回退超过 5%，或出现
  失败、缺失、重复、顺序回退，即判失败；处理方式见“预设的失败处理”。保护格落在 5% 边界时
  按既有先例做同装配 A/A 并升到 10 轮再判。
- 失败/异常时清理 remote 上属于本 campaign 的 `serve` 子进程，避免遗留进程污染下一格。
- 通过后写 `perf/baseline/tencent-egress-write-layout-uniform-20261225.md`，复制原始 JSON 并
  更新 `perf/baseline/README.md` 索引；只提交到当前分支，不推送、不合并。

## 交付

- 写入布局统一提交（代码 + 测试 + 文档）。
- 若走第二级回退，额外记录该决定及触发它的 A/B 格。
- Tencent A/B 报告与原始 JSON；所有门禁数字在报告中可复核。

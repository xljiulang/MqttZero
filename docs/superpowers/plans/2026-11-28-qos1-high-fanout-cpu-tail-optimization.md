# MQTTZero QoS1 高扇出 CPU 与积压尾部优化实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在不牺牲现有正常 p99 和 64 KiB 扇出优势的前提下，降低 `QoS1 / 100 / 8 KiB` 饱和吞吐场景的 CPU 消耗和积压 p95/p99。

**Architecture:** 保留 Shard-owned Egress、不可变 Route Epoch、单连接串行写和现有批次常量。先测量 ACK 与无 Store 快路径的实际占比，再分别消除内存模式下的无效持久化调用，并将连续 PUBACK 合并为一个池化 Shard Work。每项优化独立测试、独立基准、独立回滚。

**Tech Stack:** .NET 10、ASP.NET Core Kestrel、MQTT 5、System.IO.Pipelines、eMQTT-Bench 0.6.4、MQTTnet Server、PowerShell 7

**Spec:** `perf/baseline/linux-dev-egress-empty-drain-2026-11-28.md`

## Global Constraints

- 基于 `master@84b86c9` 创建 `perf/qos1-high-fanout-cpu`，不使用 worktree。
- 公开 API、MQTT wire format、Dashboard 契约、配置项和默认值保持不变。
- 正式跨 Broker 对比继续使用 eMQTT-Bench `0.6.4` 和 MQTTnet Server。
- 当前 Linux 开发服务器只有 2 vCPU；结果只能标为开发级证据。
- 不扩大 Egress 批次大小，不恢复全局 `preferLocal`，不重新引入统一 Connection Writer。
- 目标格 `QoS1 / 100 / 8 KiB` 饱和吞吐：
  - 吞吐不低于 MQTTnet `1.00x`。
  - CPU / 1000 投递目标从 `8.7 ms` 降到 `<= 7.5 ms`。
  - 积压 p95/p99 目标从 `1.427x / 1.470x` 降到 `<= 1.30x`。
- 正常限速 `QoS1 / 100 / 8 KiB` 的 p99 仍必须 `<= MQTTnet`。
- `QoS1 / 500 / 64 KiB` 吞吐不得低于 MQTTnet，p99 相对当前 `1.002x` 不得恶化超过 `5%`。
- `QoS1 / 1 / 64 KiB` 吞吐回退不得超过 `5%`。
- 同步 Encode、Route、Queue、Signal、ACK 解码和内存 Store 快路径保持 `0 B/op`。
- Dashboard 和 Vue 测试不运行；最终执行核心、Benchmark、分配哨兵、覆盖率、格式、打包、消费者、漏洞和弃用检查。
- 每个未达到收益门槛的实验删除生产实现，只保留诊断和报告。

---

## 当前证据

最新同机正式结果：

| 场景 | MQTTZero | MQTTnet | 比值 |
|---|---:|---:|---:|
| `QoS1 / 100 / 8 KiB` 饱和吞吐 | 11674.7 delivery/s | 10463.8 | 1.116x |
| 同格 p95 积压时间 | 916 ms | 642 ms | 1.427x |
| 同格 p99 积压时间 | 954 ms | 649 ms | 1.470x |
| 同格 CPU / 1000 投递 | 8.7 ms | 5.8 ms | 1.500x |
| 正常限速 p99 | 10 ms | 10 ms | 1.000x |
| 正常限速 CPU / 1000 投递 | 44.0 ms | 41.6 ms | 1.058x |

代码路径显示两个高优先级候选：

1. 每个 QoS1 PUBACK 当前创建并调度 `MqttZeroAcknowledgementWork` 与
   `MqttZeroAcknowledgementShardWork` 两个池化工作对象，并登记一个
   `TaskCompletionSource`。
2. Message Store 关闭时，每个出站 QoS1 消息仍通过
   `TransitionQueuedToOutboundAsync`，每个 PUBACK 仍通过
   `DeleteMessageAsync`；两处都在进入后检查 `IsEnabled == false` 并返回。

饱和档约有 100,000 次投递和约 100,000 个 PUBACK，因此上述固定成本会被放大。

---

### Task 1: 增加 ACK 与内存 Store 阶段诊断

**Files:**
- Modify: `src/MqttZero.Server/Broker/MqttZeroFanoutDiagnostics.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroFanoutDiagnosticsSnapshot.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroBroker.Connections.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroBroker.Packets.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroBroker.Persistence.cs`
- Modify: `benchmarks/MqttZero.BrokerBenchmarks/BrokerMemoryProbeSnapshot.cs`
- Modify: `benchmarks/MqttZero.BrokerBenchmarks/Program.cs`
- Test: `tests/MqttZero.Tests/Broker/FanoutDiagnosticsTests.cs`
- Test: `tests/MqttZero.Tests/Broker/BrokerIntegrationTests.Acknowledgements.cs`

**Interfaces:**
- Produces: `RecordAcknowledgementBatch(int viewCount)`
- Produces: `RecordAcknowledgementCoreTiming(long elapsedTicks)`
- Produces: `RecordMessageStoreFastPath()`
- Produces snapshot fields:
  - `AcknowledgementBatchCount`
  - `AcknowledgementViewCount`
  - `MaxAcknowledgementBatchSize`
  - `TotalAcknowledgementCoreTicks`
  - `MaxAcknowledgementCoreTicks`
  - `MessageStoreFastPathCount`

- [x] **Step 1: 写失败的诊断累计测试**

在 `FanoutDiagnosticsTests.cs` 增加：

```csharp
[Fact]
public void DiagnosticsTrackAcknowledgementBatchesAndStoreFastPath()
{
    MqttZeroFanoutDiagnostics diagnostics = new(enabled: true);

    diagnostics.RecordAcknowledgementBatch(3);
    diagnostics.RecordAcknowledgementBatch(1);
    diagnostics.RecordAcknowledgementCoreTiming(20);
    diagnostics.RecordAcknowledgementCoreTiming(7);
    diagnostics.RecordMessageStoreFastPath();

    MqttZeroFanoutDiagnosticsSnapshot snapshot =
        diagnostics.GetSnapshot();
    Assert.Equal(2, snapshot.AcknowledgementBatchCount);
    Assert.Equal(4, snapshot.AcknowledgementViewCount);
    Assert.Equal(3, snapshot.MaxAcknowledgementBatchSize);
    Assert.Equal(27, snapshot.TotalAcknowledgementCoreTicks);
    Assert.Equal(20, snapshot.MaxAcknowledgementCoreTicks);
    Assert.Equal(1, snapshot.MessageStoreFastPathCount);
}
```

- [x] **Step 2: 运行测试并确认编译失败**

```powershell
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj `
  -c Release `
  --filter "FullyQualifiedName~FanoutDiagnosticsTests.DiagnosticsTrackAcknowledgementBatchesAndStoreFastPath"
```

- [x] **Step 3: 实现诊断字段**

`RecordAcknowledgementBatch(int count)`：

```csharp
if (!_enabled || count <= 0)
{
    return;
}

Interlocked.Increment(ref _acknowledgementBatchCount);
Interlocked.Add(ref _acknowledgementViewCount, count);
InterlockedMax(ref _maxAcknowledgementBatchSize, count);
```

其余 timing 与 fast-path 计数使用相同模式，并加入 `GetSnapshot`、`Reset` 和 memory probe。

- [x] **Step 4: 测量 ACK 核心处理时间**

在 `ProcessAcknowledgementCoreAsync` 中仅在诊断开启时记录总耗时。计时必须覆盖：

```text
Inflight 查找与移除
Message Store 删除
Message Release
Egress Signal
```

不得把读取线程的协议解码或队列等待混入该指标。

- [x] **Step 5: 记录无 Store 快路径**

在 `MqttZeroBroker.TransitionQueuedToOutboundAsync` 和
`MqttZeroBroker.DeleteMessageAsync` 的 `_messageStore.IsEnabled == false`
返回分支记录一次快路径候选。

该任务只增加诊断，不跳过现有调用。

- [x] **Step 6: 运行定向诊断测试**

```powershell
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj `
  -c Release `
  --filter "FullyQualifiedName~FanoutDiagnosticsTests|FullyQualifiedName~BrokerIntegrationTests.Acknowledgements"
pwsh ./perf/verify-allocation.ps1
```

- [x] **Step 7: 运行单轮饱和诊断**

```powershell
$env:MQTTZERO_SSH_CONFIG='D:/ssh/tencent/linux-dev.json'
$env:ENABLE_FANOUT_DIAGNOSTICS='1'
$env:ENABLE_MQTTZERO_MEMORY_PROBE='1'
pwsh -NoProfile -File eng/emqtt-bench/run-linux-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 1 -StartPort 21000 `
  -Campaign qos1-high-fanout-diagnostic
```

必须记录：

```text
投递数
AcknowledgementBatchCount
AcknowledgementViewCount
MaxAcknowledgementBatchSize
AckWorkCount
TotalAcknowledgementCoreTicks
MessageStoreFastPathCount
EgressDataBatchCount
EgressBatchMessageCount
平均 Egress Batch
Current/Max 待 Flush 数量
Pending/Inflight 最大深度
Broker CPU
```

- [x] **Step 8: 基础门禁并提交**

```powershell
dotnet build -c Release --no-restore
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj -c Release --no-build
pwsh ./perf/verify-allocation.ps1
dotnet format --verify-no-changes --no-restore
git diff --check
git add src benchmarks tests
git commit -m "perf: attribute acknowledgement and no-store costs"
```

---

### Task 2: Message Store 关闭时消除逐消息异步快路径

**Files:**
- Modify: `src/MqttZero.Server/Egress/MqttZeroSessionEgressServices.cs`
- Modify: `src/MqttZero.Server/Egress/MqttZeroSessionEgress.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroBroker.Delivery.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroBroker.Packets.cs`
- Test: `tests/MqttZero.Tests/Broker/OutboundDeliveryTests.cs`
- Test: `tests/MqttZero.Tests/Broker/BrokerIntegrationTests.ResidualPersistence.cs`
- Test: `tests/MqttZero.Tests/Broker/BrokerHotPathAllocationTests.cs`

**Interfaces:**
- Adds `internal bool MessageStoreEnabled { get; }` to `MqttZeroSessionEgressServices`.
- Preserves all Store-enabled behavior.
- Memory Store disabled invariant:
  - Egress batch transition loop is skipped entirely.
  - PUBACK delete call is skipped.
  - Inflight removal, Message Release and Egress Signal still执行。

- [x] **Step 1: 写内存模式不调用 Store 的失败测试**

使用记录调用次数的 `IMqttZeroMessageStore` 包装器，但设置 `IsEnabled = false`。投递并确认一条 QoS1 消息后断言：

```csharp
Assert.Equal(0, store.TransitionCalls);
Assert.Equal(0, store.DeleteCalls);
Assert.Equal(0, receiver.PendingMessages.Count);
Assert.Equal(0, receiver.InflightMessages.Count);
```

- [x] **Step 2: 写 Store 开启时调用不丢失的回归测试**

使用 `IsEnabled = true` 的 Store，投递和 PUBACK 后必须分别观察到：

```csharp
Assert.Equal(1, store.TransitionCalls);
Assert.Equal(1, store.DeleteCalls);
```

Transition 或 Delete 抛错时，现有 Inflight 恢复和 Shard 故障语义必须保持不变。

- [x] **Step 3: 运行测试并确认内存模式测试失败**

```powershell
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj `
  -c Release `
  --filter "FullyQualifiedName~MessageStoreDisabledSkipsPersistenceCalls|FullyQualifiedName~MessageStoreEnabledPreservesPersistenceCalls"
```

- [x] **Step 4: 向 Egress Services 暴露单个布尔快照**

在 `MqttZeroBroker.StartEgress` 创建 services 时传入 `_messageStore.IsEnabled`：

```csharp
MqttZeroSessionEgressServices services = new(
    _options,
    _timeProvider,
    _fanoutDiagnostics,
    _messageStore.IsEnabled,
    () => ActiveConnectionCount,
    DeleteMessageAsync,
    NotifyDroppedAsync,
    TransitionQueuedToOutboundAsync,
    RescheduleSessionMessageExpiry);
```

Store 在 Broker 生命周期内不可替换，因此布尔值不需要逐批重读。

- [x] **Step 5: 跳过无 Store 时的批量 Transition**

`DrainQueuedMessagesAsync` 只在 Store 启用时执行逐消息 `TransitionQueuedToOutboundAsync`。Store 关闭时仍保留：

```text
Packet Identifier 分配
Inflight Map 添加
顺序检查
QoS0/QoS1 混合批次规则
```

- [x] **Step 6: 跳过无 Store 时的 PUBACK Delete**

`ProcessOutboundPubAckAsync` 在 Store 关闭时直接进入 Message Release 和 Egress Signal。Store 开启时保留现有删除、失败恢复和异常传播顺序。

- [x] **Step 7: 运行定向和分配测试**

```powershell
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj `
  -c Release `
  --filter "FullyQualifiedName~OutboundDeliveryTests|FullyQualifiedName~ResidualPersistence|FullyQualifiedName~BrokerHotPathAllocationTests"
pwsh ./perf/verify-allocation.ps1
```

- [x] **Step 8: 饱和档淘汰门禁**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-linux-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 1 -StartPort 21100 `
  -Campaign qos1-no-store-fast-path
```

接受条件：

```text
投递完整且失败为 0
吞吐不低于实验前单轮
CPU / 1000 投递降低至少 3%
```

未达到 3% 时保留诊断改动，但删除本任务生产快路径。

- [x] **Step 9: 基础门禁并提交**

```powershell
dotnet build -c Release --no-restore
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj -c Release --no-build
pwsh ./perf/verify-allocation.ps1
dotnet format --verify-no-changes --no-restore
git diff --check
git add src tests
git commit -m "perf: skip no-op message store calls"
```

---

### Task 3: 合并连续 PUBACK 为一个 Shard Work

仅当 Task 1 显示 PUBACK 处理仍是主要剩余成本时执行。

**执行状态：跳过。** Task 1 测得 ACK 核心处理约 `43.3 ms`，占总 Broker CPU
`1100 ms` 的约 `3.9%`，低于计划的 `10%` 触发阈值。

**Files:**
- Create: `src/MqttZero.Server/Broker/MqttZeroAcknowledgementBatchWork.cs`
- Modify: `src/MqttZero.Server/Broker/AcceptedConnectionContext.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroBroker.Connections.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroBroker.Packets.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroObjectPoolSnapshot.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroBroker.cs`
- Test: `tests/MqttZero.Tests/Broker/AcknowledgementWorkPoolTests.cs`
- Test: `tests/MqttZero.Tests/Broker/BrokerIntegrationTests.Acknowledgements.cs`
- Test: `tests/MqttZero.Tests/Broker/BrokerHotPathAllocationTests.cs`

**Interfaces:**
- `MqttZeroAcknowledgementBatchWork : MqttZeroShardWork`
- Maximum batch size: `64`
- `Append(MqttZeroAcknowledgementView acknowledgement)`
- `ProcessQueuedAcknowledgementBatchAsync(MqttZeroAcknowledgementBatchWork work, CancellationToken cancellationToken)`
- Existing `MqttZeroAcknowledgementWork` and `MqttZeroAcknowledgementShardWork` are removed if no production references remain.
- Acknowledgement Drain registers one completion token per batch, not one per packet.

- [ ] **Step 1: 写单 Work 批处理失败测试**

把 64 个 PubAck View 放入同一个 batch，处理完后断言：

```csharp
Assert.Equal(0, session.InflightMessages.Count);
Assert.Equal(0, receiver.PendingMessages.Count);
Assert.Equal(64, diagnostics.GetSnapshot().AcknowledgementViewCount);
Assert.Equal(1, diagnostics.GetSnapshot().AcknowledgementBatchCount);
```

- [ ] **Step 2: 写 ACK 顺序和未知 ID 测试**

覆盖：

- 64 个有效 PUBACK。
- 有效与未知 Packet Identifier 混合。
- 重复 PUBACK。
- 错误 QoS 级别 PUBACK。
- 第 N 个 ACK 失败时连接关闭，后续批次不再访问连接。

未知或重复 ACK 不得释放两次 Inflight Message。

- [ ] **Step 3: 写连接清理测试**

连接在批次入队后关闭时：

```text
Batch Work 只 Release 一次
Acknowledgement Drain 最终归零
Lease/BufferPool 最终归零
后续 Shard 执行不得访问已释放的连接状态
```

- [ ] **Step 4: 实现固定容量池化 Batch Work**

每个池化实例持有固定 `64` 项的 `MqttZeroAcknowledgementView[]`，不逐批使用
`ArrayPool`。`Rent` 后清空 count，`Release` 清空 Session、Connection、Completion 和
回调后返回有界对象池。

- [ ] **Step 5: 在读取循环中收集连续 PUBACK**

`ProcessAcknowledgementAsync`：

```text
从当前 buffer 开始解析
连续 PubAck 最多收集 64 个
每个包单独 MarkPacketReceived
遇到非 PubAck 或不足完整包时停止
count == 0 时走现有通用 ACK 路径
count > 0 时只入队一个 Batch Work
```

不得延迟到下一次 Pipe 读取；只合并当前已到达缓冲区中的连续 ACK。

- [ ] **Step 6: 批内处理并只 Signal 一次**

Shard Work 内顺序调用 ACK 核心处理逻辑。逐条完成 Inflight 移除、Store 删除和 Message
Release；所有 ACK 完成后，如果仍有 Pending 消息，只调用一次 `SignalEgress`。

- [ ] **Step 7: 运行 ACK、QoS、停止和分配测试**

```powershell
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj `
  -c Release `
  --filter "FullyQualifiedName~AcknowledgementWorkPoolTests|FullyQualifiedName~BrokerIntegrationTests.Acknowledgements|FullyQualifiedName~OutboundDeliveryTests|FullyQualifiedName~BrokerHotPathAllocationTests"
pwsh ./perf/verify-allocation.ps1
```

- [ ] **Step 8: 饱和档诊断淘汰**

```powershell
$env:MQTTZERO_SSH_CONFIG='D:/ssh/tencent/linux-dev.json'
$env:ENABLE_FANOUT_DIAGNOSTICS='1'
$env:ENABLE_MQTTZERO_MEMORY_PROBE='1'
pwsh -NoProfile -File eng/emqtt-bench/run-linux-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 1 -StartPort 21200 `
  -Campaign qos1-batched-puback
```

接受条件：

```text
AcknowledgementBatchCount < AcknowledgementViewCount
MaxAcknowledgementBatchSize > 1
CPU / 1000 投递比 Task 2 再降低至少 5%
积压 p99 不恶化
投递完整且失败为 0
```

平均批次接近 1 且没有 5% CPU 收益时删除 Batch 实现。

- [ ] **Step 9: 基础门禁并提交**

```powershell
dotnet build -c Release --no-restore
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj -c Release --no-build
pwsh ./perf/verify-allocation.ps1
dotnet format --verify-no-changes --no-restore
git diff --check
git add src tests
git commit -m "perf: batch consecutive puback shard work"
```

---

### Task 4: 最终性能验证与证据

**Files:**
- Create: `perf/baseline/linux-dev-qos1-high-fanout-cpu-2026-11-28.md`
- Modify: `docs/performance/positioning.md`
- Modify: `docs/superpowers/plans/2026-11-28-qos1-high-fanout-cpu-tail-optimization.md`

**Interfaces:**
- 输入：Task 1 诊断、Task 2/3 保留的实验和原始 JSON。
- 输出：CPU、积压尾部、正常 p99 和保护格结论。

- [x] **Step 1: 运行三次饱和吞吐目标**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-linux-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 3 -StartPort 21300 `
  -Campaign qos1-high-fanout-final
```

门禁：

```text
吞吐 >= MQTTnet 1.00x
CPU / 1000 投递 <= 7.5 ms
积压 p95/p99 <= MQTTnet 1.30x
三次完整投递
```

- [x] **Step 2: 运行正常延迟与保护格**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-linux-dev.ps1 `
  -Mode latency -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 3 -StartPort 21320 `
  -Campaign qos1-high-fanout-latency

pwsh -NoProfile -File eng/emqtt-bench/run-linux-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 500 -Payload 65536 `
  -Repetitions 3 -StartPort 21340 `
  -Campaign qos1-high-fanout-large-guard

pwsh -NoProfile -File eng/emqtt-bench/run-linux-dev.ps1 `
  -Mode latency -Qos 1 -Subscribers 1 -Payload 65536 `
  -Repetitions 1 -StartPort 21360 `
  -Campaign qos1-high-fanout-single-guard
```

门禁：

```text
100 x 8 KiB 正常 p99 <= MQTTnet
500 x 64 KiB 吞吐 >= MQTTnet，p99 回退 <= 5%
1 x 64 KiB 吞吐/p99 回退 <= 5%
```

- [x] **Step 3: 运行完整工程门禁**

```powershell
dotnet restore --locked-mode
dotnet build -c Release --no-restore
pwsh ./eng/verify-coverage.ps1
dotnet test --project tests/MqttZero.BrokerBenchmarks.Tests/MqttZero.BrokerBenchmarks.Tests.csproj `
  -c Release --no-build
pwsh ./perf/verify-allocation.ps1
dotnet format --verify-no-changes --no-restore
pwsh ./eng/verify-packages.ps1
dotnet list MqttZero.slnx package --vulnerable --include-transitive
dotnet list MqttZero.slnx package --deprecated
```

- [x] **Step 4: 写报告**

报告必须包含：

```text
host.json 与 host-after.json
提交 SHA
完整命令
每轮吞吐、正常 p50/p95/p99、积压 p95/p99
失败数和完整性
Broker CPU / 1000 投递
峰值 RSS/PSS
AcknowledgementViewCount
AcknowledgementBatchCount
MaxAcknowledgementBatchSize
TotalAcknowledgementCoreTicks
MessageStoreFastPathCount
Egress Batch 数和平均消息数
保留或删除的实验
```

- [x] **Step 5: 更新定位与计划状态**

把本计划 `- [ ]` 改为 `- [x]`，并在 `positioning.md` 中只声明实际通过的单元格。
若 CPU 或积压尾部未达门槛，保留分支和实验报告，不合并 `master`。

- [x] **Step 6: 提交证据**

```powershell
git add perf docs
git commit -m "perf: validate qos1 high-fanout cpu optimization"
```

---

## 最终验收矩阵

| 场景 | 吞吐 | 尾延迟/CPU |
|---|---|---|
| `QoS1 / 100 / 8 KiB` 饱和吞吐 | `>= MQTTnet 1.00x` | p99 `<= 1.30x`；CPU/1000 `<= 7.5 ms` |
| `QoS1 / 100 / 8 KiB` 正常延迟 | 记录 | p99 `<= MQTTnet` |
| `QoS1 / 500 / 64 KiB` | `>= MQTTnet 1.00x` | p99 回退 `<= 5%` |
| `QoS1 / 1 / 64 KiB` | 回退 `<= 5%` | p99 回退 `<= 5%` |

## 停止条件

- Task 1 显示 PUBACK 与无 Store 快路径不足饱和 CPU 的 10%。
- Task 2 没有至少 3% CPU 收益。
- Task 3 的 PUBACK 平均批次接近 1，或没有至少 5% 的额外 CPU 收益。
- 任一实验使 `QoS1 / 100 / 8 KiB` 正常 p99 回退。
- 500×64 KiB 吞吐低于 MQTTnet，或 p99 回退超过 5%。
- 出现丢唤醒、重复 Inflight 移除、重复 Release、ACK 乱序语义变化或连接清理泄漏。

命中停止条件时删除对应生产路径，只保留诊断和报告；分支不合并。

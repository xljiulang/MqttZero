# Linux 开发服务器多 Publisher 验证（2026-12-01）

## 结论

取消传播修复后，`load --publishers 5` 不再卡死（之前 10 分钟无进度），但**MQTTZero 在 5 个
并发 publisher 下一条消息都发不出去**，MQTTnet 正常：

| Broker | 5 publisher 发布吞吐 | 说明 |
|---|---:|---|
| MQTTZero | **0 msg/s** | `PublishedMessages=0`，`FailedOperations=0` |
| MQTTnet | 116.39 msg/s | 约为单 publisher 的 5 倍 |

同一脚本、同一 raw 客户端、同一台 2 vCPU，只有 broker 不同，因此这是 MQTTZero 侧的缺陷，
不是 benchmark 的问题。多 publisher 的吞吐口径暂停，脚本保持 `-Publishers 1`。

## 修复内容

`BenchmarkLoadRunner.RunPublishersAsync` 原来用 `CancellationToken.None` 调 `PublishAsync`，
warmup 的 5 秒 token 取消后 publisher 仍在等 PUBACK，`Task.WhenAll` 永不返回。

修复后传入真实 token，QoS 1/2 的 `WaitAsync(cancellationToken)` 能退出；新增两条 fake
客户端测试覆盖“取消时退出”与“未取消时正常发布”。

## 复现

```powershell
pwsh -NoProfile -File ./eng/benchmark/run-raw-matrix.ps1 `
    -Qos 1 -Publishers 5 -Repetitions 1 -Warmup 2 -Seconds 5 `
    -StartPort 23300 -Campaign raw-matrix-pub5b
```

结果：

- `qos1-subs100-payload8192/mqttnet`：116.39 msg/s；
- `qos1-subs100-payload8192/mqttzero`：0 msg/s，`PublishedMessages=0`。

`load.log` 显示 warmup、measurement、drain 都完成，但计数全为 0，说明 5 条并发的
QoS 1 PUBLISH 在 5 秒 warmup 窗口内都没有收到 PUBACK，取消后按预期退出。

## 影响与下一步

- `run-raw-matrix.ps1` 保持默认 `-Publishers 1`；`>1` 目前只在 MQTTnet broker 上有效。
- 单 publisher 的延迟/CPU 基线不受影响（`linux-dev-raw-matrix-2026-12-01.md`）。
- MQTTZero 的多 publisher 问题需要单独排查：优先看并发连接下 QoS 1 PUBACK 的写路径
  （`SendAckDirectAsync` 的写锁竞争）与会话分片的 ACK 处理，而不是继续改 benchmark。

## 2026-12-01 后续排查

在 linux-dev 2 vCPU 上对 broker 侧做了以下实验，均未恢复：

| 实验 | 结果 | 排除项 |
|---|---|---|
| 5 publisher + 10 订阅（诊断开启） | `PublishCount=0`，`RAW-SEND done` 全部完成 | 不是客户端没写出 |
| `ss -tn` 看 broker 侧 socket | 15 个连接 `Recv-Q=0`、`Send-Q=0` | 数据已被 Kestrel 读走 |
| IO 队列数从 2 调到 4 | 仍为 0 | 不是 IO 线程不足 |
| `MaximumActorExecutionsPerPass` 64 → 4 | 仍为 0 | 不是单轮 Egress drain 太多 |
| `dotnet-sampled-thread-time` 抓 broker | 全是线程池/Pipe 等待，无 `RunConnectionAsync`、`ProcessFastPublishAsync`、`RoutePublishAsync` 样本 | 分片线程没有执行路由 |

结论：数据到达 broker 并被读入应用层，但 PUBLISH 没有进入路由；`EgressDrainCount=15`
说明 15 个连接都创建并执行过 Egress，`MaxEgressReadyToExecute` 达到 3.1 秒。根因尚未
定位到具体代码行，下一步需要在 `ProcessConnectionBufferAsync` 的
`ProcessFastPublishAsync` 前后加一次性日志（返回值与 `consumed`），确认 PUBLISH 是被
消费后丢弃，还是读循环在第一次调用前就卡住。

### 决定性证据（同日晚）

在两侧各加了一次性日志后，5 publisher / 10 订阅下得到：

- **publisher 侧**：`RAW-SEND before=0 encoded=8211 flushed=0`——完整的 8211 字节写进
  `PipeWriter`，`FlushAsync` 后 pipe 已排空（`UnflushedBytes=0`）。
- **broker 侧**：`PB before first=0x32 len=19`、`PB after action=NotHandled len=19`——
  `context.Buffer` 始终只有 19 字节（PUBLISH 固定头 + topic + packet id），payload 从未
  出现。

因此问题不在 broker 的读循环、路由或 Egress，而在 **Kestrel transport 层**：
publisher 把 8211 字节交给了 `NetworkStream`，broker 的 `context.Input` 只交付了 19 字节。
下一步应检查 `MqttZeroConnectionHandler` 对 `context.Transport.Input` 的使用，以及
Kestrel 在自定义连接处理器下的 Pipe 分段/背压行为。

### 直写 NetworkStream 对照（同日晚）

给 raw 客户端加了 `--direct-write`（编码到 `ArrayBufferWriter` 后直接 `NetworkStream.WriteAsync`），
同一 5 publisher / 10 订阅负载：

| 写入方式 | publisher 结果 | broker 结果 |
|---|---|---|
| `PipeWriter`（默认） | `encoded=8211`、`flushed=0` | `PublishCount=0` |
| `NetworkStream`（直写） | 写出成功 | `PublishCount=0` |

broker 侧每次 `ReadAsync` 的日志：

```text
READ len=27 completed=False
READ len=19 completed=False
READ len=27 completed=False
READ len=19 completed=False
```

`len=27` 是 CONNECT，`len=19` 是 PUBLISH 头部；每次 `ReadAsync` 只返回 19 字节，
payload 的 8192 从未出现在 Pipe 中。直写与 PipeWriter 表现一致，因此**问题不在客户端
的 `PipeWriter` 用法，而在更下面的传输层**（publisher 的 socket 写或 Kestrel 的读）。

下一步：用 `tcpdump -i lo port <port>` 或 `strace -f -e trace=write,sendto` 确认
publisher 实际发出的字节数，再决定是修 Kestrel 监听配置还是连接处理器。

### tcpdump 与 TryRead 取证

`tcpdump` 抓 `tcp port 27300`，publisher → broker 的 TCP payload 长度分布：

| payload | 次数 |
|---:|---:|
| 27（CONNECT） | 10 |
| 19（PUBLISH 头） | 20 |
| **8192（PUBLISH payload）** | **10** |

确认 publisher 发送了 `19 + 8192` 两段，数据到达 broker 的 socket。

在 `RunConnectionAsync` 的 `AdvanceTo` 之后调用 `context.Input.TryRead`：

- 1 publisher：`TRYREAD len=8211`；
- 5 publisher：`TRYREAD len=8211`。

**payload 已经在 Pipe 里，不是 Kestrel 丢数据，也不是客户端少发。**

把 `AdvanceTo(context.Buffer.Start, context.Examined)` 改为
`AdvanceTo(context.Buffer.Start, context.Buffer.End)` 并删除 `Examined` 后，
5 publisher 仍为 `published=0`，说明 `examined` 不是根因。

下一步：在 `ProcessFastPublishAsync` 的 `MqttPublishPacketCodec.TryDecode` 前后加日志，
确认 8211 字节是被解码后卡在 `RoutePublishLeaseFastAsync`，还是 `TryDecode` 直接失败。

## 原始数据

- 本地：`artifacts/raw-matrix/raw-matrix-pub5b/`
- 远程：`~/mqttzero-dev/raw-matrix/raw-matrix-pub5b/`

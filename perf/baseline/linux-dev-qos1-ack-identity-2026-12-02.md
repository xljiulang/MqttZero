# QoS 1 PUBACK packet id 为 0 的根因与修复（2026-12-02）

> 上级索引：[Performance baselines](README.md)

## 症状

`eng/verify-benchmark-smoke.ps1` 偶发在 **QoS1 / 1 发布 / 1 订阅 / 32 B**
的 mqttzero 格失败：客户端抛出 `The broker sent a malformed MQTT packet`，
接收循环退出，随后整格约 1.3 万次发布失败。

加诊断后拿到现场 4 字节：`40 02 00 00`，即一条 **成功但 packet id = 0** 的
PUBACK。MQTT 规定 PUBACK 的标识符不能为 0，客户端按协议拒绝。

## 复现条件

- 只出现在 QoS 1 小包；QoS 0 与 QoS 1 大包从未出现。
- 与机器负载相关：顺序单跑 11 次 0 失败；3 个冒烟并发跑，9 次里失败 2 次。
- 失败发生在测量阶段跑了约 1–2 千条之后，不在连接建立或预热。

## 根因

`MqttZeroBroker.DispatchQosOnePublishAsync` 在写 ACK 之前先释放了租约：

```csharp
if (!prepared.UsesSourceLease) { lease.Release(); }
prepared.Lease.Release();
...
await connection.SendPubAckAsync(lease.PacketIdentifier, ...);
```

入站工作项持有另一份引用；并发下它可以先完成并把引用计数降到 0，
`MqttZeroMessageLease.Reset()` 会把 `PacketIdentifier` 清成 0，于是 ACK 带上
了非法标识符。负载越高，工作项越容易抢在 ACK 读取之前完成，这解释了
“顺序跑不复现、并发跑必现”。

## 修复

- 在 `DispatchQosOnePublishAsync` 入口先保存 `ackPacketIdentifier`，两个 ACK
  分支都使用它，不再在释放之后读租约。
- 审计其余 ACK 点（`RoutePublishLeaseCoreAsync`、`RoutePublishLeaseFastAsync`、
  拦截器拒绝分支、`AcceptInboundQos2Async` 的 PUBREC）确认都在释放前取号；
  仅 `BrokerHotPathAllocationTests` 的合成租约缺少标识符，补成 1。
- `SendPubAckAsync`、`SendPubRecAsync`、`SendPubRelAsync`、`SendPubCompAsync`
  在标识符为 0 时抛出 `ArgumentOutOfRangeException`，把同类回归从“静默发坏包”
  变成确定性失败。
- 基准客户端的畸形报文异常保留 `length / packetLength / head` 十六进制信息。

## 验证

- 修复后 3 路并发冒烟 10 轮（30 次）全部 `gate=True`、0 失败单元；
  单实例 5 轮同样全通过。
- 新增测试：QoS 1 快路径连续 200 次发布的 PUBACK 标识符逐一匹配；
  四个 ACK 发送方法对 0 抛出且不写任何字节。
- `MqttZero.Tests` 869/869、`MqttZero.BrokerBenchmarks.Tests` 99/99、
  分配哨兵 24/24、`dotnet format` 无差异。

## 原始数据

```text
artifacts/benchmark-smoke-p1-1/raw-client.json   # 修复前失败样本
artifacts/smoke-stress-r*-*/raw-client.json      # 修复后 30 次并发
artifacts/smoke-single-*/raw-client.json         # 修复后 5 次单跑
```

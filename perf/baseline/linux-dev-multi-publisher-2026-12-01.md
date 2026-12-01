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

## 原始数据

- 本地：`artifacts/raw-matrix/raw-matrix-pub5b/`
- 远程：`~/mqttzero-dev/raw-matrix/raw-matrix-pub5b/`

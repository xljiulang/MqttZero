# 重复代码与复用审计（2026-12）

> 上级索引：[文档目录](../README.md)

## 方法

- 统计 `src` 下每个文件的行数，列出最大的 18 个文件；
- 搜索同一形状重复出现的方法（`PersistAsync` 调用点、ACK 发送方法、测试 Store 实现）；
- 对每处重复给出“本轮做/不做 + 理由”，不为了拆而拆。

## 本轮完成

| 位置 | 重复内容 | 处理 | 效果 |
|---|---|---|---|
| `MqttZeroBroker.Persistence.cs` | 3 个持久化消息构造器，其中 2 个只差 `Kind` 与 id 来源 | 合成 1 个核心构造器 + 2 个薄适配（队列消息版、租约版） | 构造逻辑单点 |
| `MqttZeroBroker.Persistence.cs` | 13 处 `PersistAsync(operation, key, tuple, static local, ct)` | 全部改为内联 static lambda，删除 13 个本地委托 | 每处少 6–8 行 |
| `MqttZeroClientConnection.cs` | 6 个 `SendPub*Async` 各自拼 first byte、各自做零值校验 | 共享 `SendAcknowledgementAsync`，公开方法一行转调 | 校验与参数顺序单点 |
| 测试 | 3 个 `IMqttZeroMessageStore` 实现各自重复 8 个成员 | 新增 `tests/MqttZero.Tests/Support/InMemoryMessageStore.cs`，三者继承它 | 测试 Store 实现从 3 份减到 1 份 |
本轮 `git diff --stat`：新增 189 行、删除 540 行，净减 351 行；公开 API 与测试断言零变化。

## 会话与写路径收敛（0.13）

| 位置 | 重复内容 | 处理 | 效果 |
|---|---|---|---|
| 两端确认报文 | 客户端与服务端各手写一份 4/6 字节 PUBACK 布局 | core `MqttZeroAcknowledgementEncoder` | 字节布局单点，带字节测试 |
| 两端 QoS 阶段 | `MqttZeroClientInflightStage`、`MqttZeroOutboundState` 与 core 枚举三份同值定义 | 统一 core `MqttZeroPublishAcknowledgementStage` + `MqttZeroPublishHandshake.InitialStage` | 阶段与初始映射单点 |
| 会话映射 | 服务端 `MqttZeroSessionMessageMap<T>`、客户端 `Dictionary<ushort, T>` | core `MqttZeroPacketMap<T>` | `Count`、`Remove(out)` 语义单点 |
| Topic Alias | 服务端 `MqttZeroTopicAliasTable`、客户端 `Dictionary<ushort, string>` | core `MqttZeroTopicAliasMap<T>` | 小别名定长数组规则单点 |
| 客户端发布 | 属性块写一次后又被解析两次，长度算两次 | 属性对象直接推布局 + 计划编码一次 | 每包少两次属性扫描、一次长度计算 |
| 客户端控制包 | `GetEncodedLength` 后再 `Encode`，长度算两次 | 编码进 scratch，复用写入长度 | 每包少一次长度计算 |
| 服务端发布 | 4 处手工拼 11 参数 `MqttZeroPublishView` | `MqttZeroMessageLease.CreatePublishView` | 参数顺序单点 |

## 评估后不做

| 候选 | 理由 |
|---|---|
| 拆分 `MqttZeroBroker.Connections.cs`（2229 行） | 纯移动、收益只在导航；该文件仍在频繁改动，拆分会产生大量合并冲突，等热点稳定后再做 |
| 拆分 `MqttZeroFanoutDiagnostics.cs`（1572 行） | 记录器位于热路径，表化/泛化会引入委托或字典查找，违反零分配约束 |
| 合并 `MqttZeroClientConnection` 里 12 处 `EnterWriteAsync + Write + FlushAsync` | 抽方法需要传委托，热点路径上会分配；现有写法虽然重复但零分配 |
| 拆分基准工具 `Program.cs` | 开发工具，不进入发布路径，优先级低于运行时与公开面 |
| 合并 `MqttZeroPersistedMessage.Kind` 与 `MqttZeroPersistedDeliveryState` | 会改变落盘格式，已在 `api-migration-0.13.md` 记为后续候选 |
| 合并两端 QoS 校验规则 | 客户端按阶段、服务端按 QoS；统一会改变协议错误与重复 PUBREC 的既有行为 |
| 把 SUBACK 字节映射下沉 core | 只有客户端解析 SUBACK，服务端不解析，不存在跨端重复 |

## 后续建议

1. 等 `MqttZeroBroker.Connections.cs` 的热点改动稳定后，按“接受连接 / 入站发布 / 确认处理”三块做纯移动拆分。
2. 若将来要给诊断记录器做表化，先补一条零分配基准，确保替换后仍是 `0 B/op`。

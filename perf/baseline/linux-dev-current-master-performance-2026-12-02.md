# 当前 master 综合性能基线与优化闭环（2026-12-02）

## 结论

本轮在 `master@50e5566` 的运行时上重新建立了 Raw 27 格开发矩阵、QoS1
多 Publisher 格、eMQTT-Bench 可持续负载延迟矩阵，以及三个重点格的
FANOUT、Egress、Ack 和 CPU trace 证据。

五个主格按以下权重计算几何平均综合分：

```text
吞吐 35%、CPU/1000 投递 30%、正常 p99 20%、RSS 15%
```

| 主格 | 吞吐比 | CPU/投递比 | 正常 p99 比 | RSS 比 | 综合分 |
|---|---:|---:|---:|---:|---:|
| QoS1 / 1 Publisher / 1 订阅 / 32 B | 0.920 | 1.102 | 1.500 | 1.037 | 0.870 |
| QoS1 / 5 Publisher / 100 订阅 / 32 B | 1.244 | 0.824 | 1.200 | 1.044 | 1.100 |
| QoS1 / 5 Publisher / 500 订阅 / 32 B | 0.947 | 1.076 | 0.962 | 0.896 | 0.980 |
| QoS1 / 1 Publisher / 100 订阅 / 8 KiB | 0.999 | 1.642 | 1.000 | 1.049 | 0.855 |
| QoS1 / 1 Publisher / 500 订阅 / 64 KiB | 1.079 | 1.124 | 1.114 | 1.095 | 0.945 |

五格几何平均综合分为 **0.947**，没有达到 `1.000`。当前差距不是单一架构
失效，而是固定 RTT、CPU/投递成本和高扇出发送成本共同造成。

本轮没有实施生产热路径优化。原因不是所有候选都未尝试，而是本轮证据没有
形成满足 `20% 可控阶段成本` 门槛的单一候选：

- 单订阅 Fanout 不是热点，trace 中没有 MQTTZero 应用方法进入 exclusive top 10。
- Egress Batch 的 p50/p95/p99 均为 1 条，Pending 深度通常只有 1–2。
- 同一读取缓冲区连续 PUBACK 最大为 2 条；约 391,000 个 PUBACK 中仅约
  1,400 个额外 PUBACK 可与前一条合并，理论收益约 `0.36%`。
- 100/64 KiB 的 Ack Work 累计等待很长，但 Ack 核心处理只占很小比例，
  `SysSend` 和运行时等待是主要采样点。
- 既有 PUBACK 直写、单写门、Egress 调度合并和 Shard Multiplexer 实验均已
  被关闭，本轮不重新打开。

因此本轮的正确交付是：修复 Benchmark 口径、建立当前基线、关闭无证据的
候选，并把后续优化限制到需要新的传输/调度证据才能开展的问题。

## 环境与口径

| 项目 | 值 |
|---|---|
| 主机 | Linux 开发服务器，`linux-dev-2vcpu` |
| CPU | AMD EPYC 7K62，2 vCPU |
| 内存 | 3,904,782,336 B |
| OS | Ubuntu 24.04 |
| .NET SDK | 10.0.115 |
| 外部客户端 | eMQTT-Bench 0.6.4 |
| 内部客户端 | Raw MQTT 5 Client |
| 对照 Broker | MQTTnet Server |
| 运行时基线 | `master@50e5566` |

结果均为开发级证据，不作为正式容量或全矩阵领先声明。

Raw 矩阵使用 5 秒预热、20 秒测量、交替两轮；离散超过 10% 的格追加第三轮。
外部固定速率延迟使用三轮；QoS1 是唯一正式跨 Broker 延迟门禁。饱和吞吐产生
的积压 p99 不解释为用户正常延迟。

## Raw 27 格

完整表见：

```text
artifacts/raw-matrix/current-master-baseline-20261201/summary.md
artifacts/raw-matrix/current-master-baseline-20261201/summary.json
```

### QoS0

QoS0 的领先信号在当前 master 上仍然成立。9 个格吞吐全部高于 MQTTnet，范围
约为 `1.027x–1.507x`；CPU/1000 投递多数低于 MQTTnet。

| 订阅 | 32 B tp/CPU/得分 | 8 KiB tp/CPU/得分 | 64 KiB tp/CPU/得分 |
|---:|---|---|---|
| 1 | 1.495 / 1.010 / 1.091 | 1.289 / 0.721 / 1.306 | 1.173 / 0.783 / 1.253 |
| 100 | 1.507 / 0.624 / 1.536 | 1.200 / 0.802 / 1.208 | 1.083 / 0.849 / 1.079 |
| 500 | 1.039 / 0.953 / 1.105 | 1.027 / 0.959 / 1.031 | 1.143 / 0.819 / 1.077 |

小包单订阅的 RSS 为 MQTTnet 的约 `1.46x`，其余格内存有高有低。QoS0 的优势
主要来自吞吐和 CPU，不应扩展为“所有负载内存都更低”的结论。

### QoS1

| 订阅 | 32 B tp/CPU/得分 | 8 KiB tp/CPU/得分 | 64 KiB tp/CPU/得分 |
|---:|---|---|---|
| 1 | 0.920 / 1.102 / 0.933 | 1.000 / 1.445 / 0.898 | 1.048 / 0.959 / 1.134 |
| 100 | 0.982 / 1.038 / 0.984 | 1.024 / 1.196 / 0.952 | 1.076 / 0.895 / 1.040 |
| 500 | 0.954 / 1.076 / 0.973 | 1.047 / 1.066 / 0.998 | 1.110 / 0.867 / 1.057 |

旧版“QoS1 32 B 全场景明显落后”的结论已经被当前 master 修正。单 Publisher
仍有小幅吞吐差距，但不再是 `0.79x–0.88x`。

QoS1 的主要缺点是中高扇出时的 CPU/投递，以及单订阅小包的固定 RTT。

### QoS2

| 订阅 | 32 B tp/d99 | 8 KiB tp/d99 | 64 KiB tp/d99 |
|---:|---|---|---|
| 1 | 0.866 / 2.065 | 0.999 / 1.014 | 不判定 |
| 100 | 1.019 / 1.547 | 1.043 / 1.010 | 1.185 / 1.073 |
| 500 | 0.990 / 1.649 | 1.276 / 1.001 | 1.079 / 1.028 |

QoS2/32 B 的闭环交付尾延迟仍是明确差距，但 Raw 闭环同时包含同步两步确认、
客户端恢复和负载反馈，不能把它直接解释为 Broker 单阶段服务时间。

QoS2/1/64 KiB 的重跑再次出现一次序号回退。按门禁规则该格无效，不外推性能
结论，也不隐藏这一异常。

上表是 QoS 2 早投递（`2728de3`）之前的基线。早投递上线后九格已全部重测，
结果与前后对照见
`linux-dev-tail-latency-attribution-2026-12-02.md` 的「G2 第六轮」；其中
32 B 的交付 p99 比从 2.065/1.547/1.649 降到 1.24/0.97/1.04，1/64 KiB
不再是无效格。

基准边界修复后的复核（两轮、每轮 5 s 预热 + 20 s 测量）：四份结果全部满足
`Published = Sent = Received`，序号回退、丢失与失败均为 0。历史数据没有保留
订阅端序号取证，因此这里只记为"未复现"，不宣称回退已经修复。

## 多 Publisher

5 Publisher、QoS1、32 B、三轮中位数：

| 订阅 | 吞吐比 | CPU/投递比 | 交付 p99 比 | RSS 比 | 综合分 |
|---:|---:|---:|---:|---:|---:|
| 1 | 1.043 | 0.987 | 0.398 | 1.067 | 1.213 |
| 100 | 1.244 | 0.824 | 0.771 | 1.044 | 1.198 |
| 500 | 0.947 | 1.076 | 0.928 | 0.896 | 0.991 |

这推翻了旧版 `5 Publisher / 1 订阅 = 0.768x` 的结果。当前 master 在并发低扇出
也能保持吞吐持平，在 100 订阅明显领先；500 订阅开始受发送成本限制。

证据：

```text
artifacts/raw-matrix/current-master-multipub5-20261202/summary.json
artifacts/raw-matrix/current-master-multipub5-20261202/summary.md
```

## eMQTT 可持续负载延迟

2 ms 统一间隔对高扇出大包会产生不可持续积压，只保留为压力诊断。正常业务延迟
使用以下最小间隔，使发送数据率低于对应 Broker 的已测吞吐能力：

- 1 订阅：2 ms。
- 100 订阅：50 ms。
- 500 订阅、32 B/8 KiB：50 ms。
- 500 订阅、64 KiB：200 ms。

| 订阅 | Payload | MQTTZero p95/p99 ms | MQTTnet p95/p99 ms | p99 比 | CPU/投递比 | RSS 比 | 综合分 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 32 B | 1 / 3 | 1 / 2 | 1.500 | 1.750 | 1.024 | 0.778 |
| 1 | 8 KiB | 1 / 2 | 1 / 3 | 0.667 | 1.902 | 0.994 | 0.902 |
| 1 | 64 KiB | 1 / 2 | 1 / 3 | 0.667 | 1.393 | 1.019 | 0.979 |
| 100 | 32 B | 5 / 6 | 4 / 5 | 1.200 | 1.881 | 1.045 | 0.794 |
| 100 | 8 KiB | 8 / 9 | 7 / 9 | 1.000 | 1.642 | 1.049 | 0.855 |
| 100 | 64 KiB | 25 / 33 | 21 / 25 | 1.320 | 1.560 | 0.977 | 0.832 |
| 500 | 32 B | 20 / 25 | 19 / 26 | 0.962 | 1.151 | 0.892 | 0.984 |
| 500 | 8 KiB | 33 / 45 | 31 / 37 | 1.216 | 1.176 | 1.036 | 0.898 |
| 500 | 64 KiB | 115 / 137 | 107 / 123 | 1.114 | 1.124 | 1.095 | 0.945 |

单订阅 p99 是 1–3 ms 量级的整数结果，方向只作诊断。中高扇出的 32 B、8 KiB
和 64 KiB 差距均在三轮可持续负载下可重复。

证据：

```text
artifacts/emqtt-bench/current-master-latency-20261202-retry1/
artifacts/emqtt-bench/current-master-sustainable-latency-100/
artifacts/emqtt-bench/current-master-sustainable-latency-500-small/
artifacts/emqtt-bench/current-master-sustainable-latency-500-64k/
artifacts/emqtt-bench/current-master-throughput-100-8k/
artifacts/emqtt-bench/current-master-throughput-500-64k/
```

## 归因

### 单订阅 32 B

- CPU trace 中无 MQTTZero 应用方法进入 exclusive top 10。
- 主要采样为 ThreadPool、Pipe、Socket 等待。
- 单订阅 Fanout 和 Egress 批次不构成可优化热点。
- 结论：连接建立后的固定 RTT 与 Kestrel/线程调度混合成本。

### 100 订阅 8 KiB

- Pending 深度通常为 1，Egress Batch 为 1。
- 总 Egress Ready 等待明显，但 CPU trace 仍以运行时等待为主。
- 可持续 p99 已与 MQTTnet 持平，主要损失转为 CPU/投递。
- 结论：没有单一应用 CPU 热点；优先关闭 Batch 扩大和 Actor 多批次方向。
- 后续复核表明该格的 `1.642x` CPU/投递是窗口效应：同一进程内 25–55 秒的
  稳态比值是 `1.027x`，`libclrjit` 占新进程 CPU 的 `23.2%`。CPU 对比改用
  “同速率预热 ≥25 秒 + 稳态窗口 ≥30 秒”，见
  `linux-dev-qos1-cpu-attribution-2026-12-02.md`。

### 100/500 订阅 64 KiB

- `SysSend` exclusive 达到 `6.39%`。
- Egress 输出 p50/p95/p99 约 `3.2/6.3/9.1 ms`。
- 388,000 个订阅端 PUBACK 的 Ack Work 队列累计等待约 54.6 秒。
- 连续 PUBACK 最大只有 2 条；约 391,000 个确认中只有约 1,400 个可合并，
  理论减少队列项少于 1%。
- 结论：批量合并 PUBACK 没有足够收益；下一步必须研究跨 100/500 连接的
  传输发送调度，而不是继续修改单条 Ack 路径。
- 复核（12-02 当晚，同一 100/64 KiB 口径三轮）：交付 p50/p95/p99 为
  `15/22/26 ms`，MQTTnet 为 `14/22/27 ms`，此前的 `25/33` 对 `21/25` 未能重现。
  该格不再作为待办差距。证据：`linux-dev-tail-latency-attribution-2026-12-02.md`。

## 关闭的方向

本轮证据不支持以下生产改动：

- Single-target Fast Fanout：单目标时 Fanout 不热。
- Egress 多 Batch/强制公平：Pending 和 Batch 已固定为 1。
- PUBACK 直写：之前实测队列等待下降但端到端收益不足。
- 连续 PUBACK 合并：最大合并量太小。
- Shard Egress Multiplexer 或统一 Connection Writer：没有新的热点证据。
- 扩大默认 Inflight、Batch 或队列深度：会改变资源边界，且当前瓶颈不是 Pending 数量。

## Benchmark 修复

本轮发现并修复了三个工具问题：

1. Raw matrix PowerShell 参数接受逗号列表，但远端只按单值解析；现已展开
   完整笛卡尔积并为每格分配独立端口块。
2. QoS2 预热取消时，Raw 驱动用“已写出 PUBLISH”计算期望投递数，而 QoS2
   最后一条可能尚未完成 PUBREL/PUBCOMP；现改为使用完整完成的发布数。
3. Linux eMQTT runner 未转发 `LATENCY_*` 参数，导致设置的 50/200 ms 实际
   仍使用默认 20 ms；现已转发消息数、预热数和发布间隔。

另外新增内部连续 PUBACK 前瞻计数，仅在 FANOUT 诊断开启时执行；普通生产
路径不读取时钟、不更新计数。

后续补充（分支 tip）：

4. 测量窗口到期不再取消在途发布：已写出的 PUBLISH 在共享的排空预算内完成确认，
   超预算的阶段直接判无效。完整性门禁与重跑判定改用已完成发布数。
5. `run-raw-matrix.ps1` 的 CPU/1000 投递少除了采样窗口时长，绝对值为真值的
   约 27 倍；已按"窗口内 CPU 速率 ÷ 投递速率"修正，跨 Broker 比值不受影响。

## 验证

最终门禁在分支 `perf/current-master-performance-closure` 上执行：

- Release 全解决构建：0 warning，0 error。
- 核心测试：864/864。
- Broker Benchmark 测试：97/97。
- 分配哨兵：24/24。
- eMQTT Python 测试：19/19，另有 1 项 Linux-only `/proc` 用例在 Windows 跳过。
- `dotnet format --verify-no-changes --no-restore`：通过。
- 文档链接：41 个目标、159 个文件通过。
- NuGet 四个包和两个仓库外消费者：通过。
- 漏洞和弃用包扫描：无发现。

Dashboard/Vue 按既有要求不运行。


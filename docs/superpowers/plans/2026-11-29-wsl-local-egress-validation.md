# MQTTZero 本机 WSL Egress 架构验证计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 将本机 WSL2 建立为稳定的开发级性能 A/B 环境，用同一机器、同一 WSL 实例验证 Shard-local Egress 多批执行能否带来至少 10% 的吞吐、CPU 或积压尾部改善。

**Architecture:** 保留 Kestrel、Route Epoch、Shard 所有权和 Session Egress。WSL 仅用于开发级相对比较；先建立固定主机指纹和 ext4 本地 runner，再增加 Egress 队列等待/批次数直方图。首个生产候选只允许“同一 Egress Actor 在固定预算内连续处理多个数据 Batch”，不同时重构 Writer、批次常量和路由。

**Tech Stack:** Windows 11、WSL2 Ubuntu 22.04、.NET 10.0.115、ASP.NET Core Kestrel、MQTT 5、eMQTT-Bench 0.6.4、MQTTnet Server、Python 3.10、PowerShell 7

**Spec:** `perf/baseline/linux-dev-qos1-high-fanout-cpu-2026-11-29.md`、`docs/architecture/sharded-actor-plan.md`

## Global Constraints

- WSL 配置固定为 `processors=8`、`memory=8GB`、`swap=0`。
- 固定主机标识为 `wsl-local-8vcpu`。
- WSL 主机指纹为：
  - Ubuntu 22.04
  - Intel Core i5-12450H
  - 8 logical CPU
  - 约 8 GB memory
  - .NET `10.0.115`
  - eMQTT-Bench `0.6.4`
  - `RLIMIT_NOFILE=10240`
- WSL 结果只能标记为 `wsl-local-development`，不得与 Linux 服务器结果混合，也不得作为容量声明。
- 仓库源码必须归档并解压到 WSL ext4 `/home/laojiu/mqttzero-dev/`，禁止从 `/mnt/d` 直接构建基准。
- Broker 和客户端必须在同一个 WSL 实例中运行，使用 `localhost`，禁止 Windows/WSL 混合负载。
- 每个候选 Broker 使用独立进程；MQTTZero 与 MQTTnet 在同一轮交替启动。
- 开发 A/B 至少三轮；吞吐离散超过 10% 时追加到五轮。
- 正式判断使用中位数；不得挑选单轮最好结果。
- 第一候选实验必须至少改善一个主指标的 `10%`，且其他指标回退不超过 `5%`。
- 公开 API、MQTT wire、Dashboard、配置默认值和包版本保持不变。
- Kestrel 是双方唯一生产传输。
- 不恢复全局 `preferLocal`、统一 Connection Writer、强制公平、Socket 传输或扩大大包批次。
- 热路径 Encode、Route、Enqueue 和 Signal 保持 `0 B/op`。
- 每项生产改动独立测试、独立提交、独立性能验收。

---

## 环境基线

当前已安装：

```text
DOTNET_ROOT=/home/laojiu/.dotnet
dotnet=/home/laojiu/.dotnet/dotnet
eMQTT=/home/laojiu/.local/share/emqtt-bench/0.6.4/bin/emqtt_bench
hostProfile=/home/laojiu/mqttzero-dev/wsl-host.json
```

已核验的 `host.json`：

```json
{
  "hostId": "wsl-local-8vcpu",
  "cpuModel": "12th Gen Intel(R) Core(TM) i5-12450H",
  "logicalCpuCount": 8,
  "memoryBytes": 8329527296,
  "os": "Ubuntu 22.04",
  "dotnetVersion": "10.0.115",
  "emqttVersion": "0.6.4",
  "fileDescriptorLimit": 10240
}
```

---

### Task 1: 固化 WSL 主机配置和指纹

**Files:**
- Host config: `C:/Users/Admin/.wslconfig`
- Runtime profile: WSL `/home/laojiu/mqttzero-dev/wsl-host.json`
- Create: `docs/performance/wsl-development-benchmark.md`
- Test: `tests/MqttZero.BrokerBenchmarks.Tests/MqttZero.BrokerBenchmarks.Tests.csproj`

**Interfaces:**
- Produces host id: `wsl-local-8vcpu`.
- Produces approved profile path: `/home/laojiu/mqttzero-dev/wsl-host.json`.
- Consumes unchanged `eng/emqtt-bench/host_preflight.py`.

- [x] **Step 1: 验证 `.wslconfig`**

内容必须为：

```ini
[wsl2]
processors=8
memory=8GB
swap=0
```

运行：

```powershell
wsl --shutdown
Start-Sleep -Seconds 3
wsl bash -lc "nproc; grep MemTotal /proc/meminfo; ulimit -n"
```

预期：

```text
8
MemTotal: approximately 8134304 kB
10240
```

- [x] **Step 2: 验证 SDK 和 eMQTT**

```powershell
wsl bash -lc "/home/laojiu/.dotnet/dotnet --version"
wsl bash -lc "/home/laojiu/.local/share/emqtt-bench/0.6.4/bin/emqtt_bench --help"
```

预期：`.NET 10.0.115`，eMQTT 输出 `pub | sub | conn` 帮助。

- [x] **Step 3: 重新生成并验证 host profile**

```powershell
wsl bash -lc 'set -euo pipefail; cd /mnt/d/github/mqttzero; export DOTNET_ROOT=/home/laojiu/.dotnet; export PATH="/home/laojiu/.dotnet:$PATH"; export EMQTT_BENCH_BIN=/home/laojiu/.local/share/emqtt-bench/0.6.4/bin/emqtt_bench; export MQTTZERO_BENCH_COMMIT=$(git rev-parse HEAD); python3 eng/emqtt-bench/host_preflight.py --host-id wsl-local-8vcpu --expected-cpus 8 --expected-min-memory-gib 7 --expected-fd-limit 10240 --output /home/laojiu/mqttzero-dev/wsl-host.json'
wsl bash -lc 'cat /home/laojiu/mqttzero-dev/wsl-host.json'
```

- [x] **Step 4: 写环境说明**

`wsl-development-benchmark.md` 必须说明：

```text
WSL2 nested virtualization
8 fixed vCPU
8 GB fixed memory
ext4-only source
same-instance A/B only
development-evidence-only
no cross-host comparison
```

- [x] **Step 5: 运行 eMQTT Python 测试**

```powershell
wsl bash -lc 'cd /home/laojiu/mqttzero-dev/source 2>/dev/null || cd /mnt/d/github/mqttzero; bash eng/emqtt-bench/run-tests.sh'
```

- [x] **Step 6: 提交**

```powershell
git add docs/performance/wsl-development-benchmark.md
git commit -m "docs: define the wsl development benchmark host"
```

---

### Task 2: 增加本机 WSL Runner

**Files:**
- Create: `eng/emqtt-bench/run-wsl-dev.ps1`
- Create: `eng/emqtt-bench/tests/test-run-wsl-dev-contract.ps1`
- Modify: `eng/emqtt-bench/README.md`

**Interfaces:**
- Inputs:
  - `-Distro Ubuntu`
  - `-Mode throughput|latency`
  - `-Qos`
  - `-Subscribers`
  - `-Payload`
  - `-Repetitions`
  - `-StartPort`
  - `-Campaign`
  - `-Quick`
  - `-DryRun`
- Outputs:
  - `artifacts/emqtt-bench-wsl/${Campaign}/results`
  - `host.json`
  - `host-after.json`

- [x] **Step 1: 写 DryRun 契约测试**

创建 `test-run-wsl-dev-contract.ps1`：

```powershell
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$script = Join-Path $root 'run-wsl-dev.ps1'

$output = & $script -DryRun `
    -Mode throughput `
    -Qos 1 `
    -Subscribers 100 `
    -Payload 8192 `
    -Repetitions 3

$required = @(
    'hostId=wsl-local-8vcpu',
    'distro=Ubuntu',
    'mode=throughput',
    'qos=1',
    'subscribers=100',
    'payload=8192',
    'repetitions=3'
)

foreach ($value in $required) {
    if ($output -notcontains $value) {
        throw "missing dry-run output: $value"
    }
}
```

- [x] **Step 2: 运行并确认失败**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/tests/test-run-wsl-dev-contract.ps1
```

预期：脚本不存在。

- [x] **Step 3: 实现归档和 ext4 目录**

固定路径：

```text
WSL home=/home/laojiu
source=/home/laojiu/mqttzero-dev/campaigns/<campaign>/source
publish=/home/laojiu/mqttzero-dev/campaigns/<campaign>/publish
results=/home/laojiu/mqttzero-dev/campaigns/<campaign>/results
```

流程：

```text
要求工作树干净
git archive HEAD 到 Windows 临时目录
通过 wsl cp 复制到 ext4 campaign
在 ext4 解压
restore/build/publish
生成 host.json
运行 run-remote-campaign.sh
生成并比较 host-after.json
复制 results/host 文件回 Windows artifacts
清理 source/publish/tar
```

- [x] **Step 4: 固定运行时环境**

WSL 执行命令必须显式设置：

```bash
export DOTNET_ROOT=/home/laojiu/.dotnet
export PATH="/home/laojiu/.dotnet:$PATH"
export EMQTT_BENCH_BIN=/home/laojiu/.local/share/emqtt-bench/0.6.4/bin/emqtt_bench
export HOST_PROFILE="$campaign_root/host.json"
export MQTTZERO_BENCH_COMMIT="<full commit>"
export MQTTZERO_BROKER_DIR="$campaign_root/publish"
```

- [x] **Step 5: 转发现有基准变量**

至少转发：

```text
MAX_BUFFERED_BYTES
OUTBOUND_BATCH_BYTES
OUTBOUND_BATCH_MESSAGES
OUTBOUND_BATCH_DURATION_US
EVENT_LOOP_SHARDS
IO_QUEUE_COUNT
ENABLE_FANOUT_DIAGNOSTICS
ENABLE_MQTTZERO_MEMORY_PROBE
MEMORY_PROBE_MS
MAX_PENDING
PROCESS_SAMPLE_MS
QOE_FLUSH_SECONDS
BROKER_CPU_SET
CLIENT_CPU_SET
```

- [x] **Step 6: 运行契约测试和 WSL 冒烟**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/tests/test-run-wsl-dev-contract.ps1
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode latency -Qos 1 -Subscribers 1 -Payload 8192 `
  -Repetitions 1 -StartPort 22000 -Campaign wsl-smoke
```

预期：MQTTZero/MQTTnet 均完整投递，主机前后指纹一致。

- [x] **Step 7: 提交**

```powershell
git add eng/emqtt-bench/run-wsl-dev.ps1 `
  eng/emqtt-bench/tests/test-run-wsl-dev-contract.ps1 `
  eng/emqtt-bench/README.md
git commit -m "bench: add local wsl campaign runner"
```

---

### Task 3: CPU 亲和性校准

**Files:**
- Modify: `eng/emqtt-bench/run-cell.sh`
- Test: `eng/emqtt-bench/tests/test-run-wsl-dev-contract.ps1`
- Modify: `eng/emqtt-bench/README.md`

**Interfaces:**
- `BROKER_CPU_SET` optional Linux CPU list.
- `CLIENT_CPU_SET` optional Linux CPU list.
- Empty value means no `taskset`.

- [x] **Step 1: 先写参数校验**

`run-cell.sh` 在启动进程前验证：

```bash
if [[ -n "${BROKER_CPU_SET:-}" || -n "${CLIENT_CPU_SET:-}" ]]; then
    command -v taskset >/dev/null || {
        echo "taskset is required for CPU affinity" >&2
        exit 2
    }
fi
```

- [x] **Step 2: 为 Broker 和客户端建立命令前缀**

```bash
broker_prefix=()
client_prefix=()
if [[ -n "${BROKER_CPU_SET:-}" ]]; then
    broker_prefix=(taskset -c "$BROKER_CPU_SET")
fi
if [[ -n "${CLIENT_CPU_SET:-}" ]]; then
    client_prefix=(taskset -c "$CLIENT_CPU_SET")
fi
```

所有 Broker 启动、warmup publisher、measurement publisher、subscriber 和 QoE dump
都必须使用对应前缀。采样进程不需要固定。

- [x] **Step 3: 校准两种拓扑**

温度已稳定后运行：

```text
U: no affinity
P: BROKER_CPU_SET=0-3, CLIENT_CPU_SET=4-7
```

每种配置对 `QoS1 / 100 / 8 KiB` 吞吐运行三轮。

选择规则：

```text
完整性均通过
优先选择吞吐中位数更高者
吞吐相差 <= 3% 时选择离散更小者
仍相同则选择 U，减少 WSL CPU 拓扑假设
```

结果：选择 P（Broker `0-3`、Client `4-7`）。P 的 MQTTZero/MQTTnet
三轮离散为 `7.82%/7.12%`；U 的五轮 MQTTZero 离散达到 `16.59%`。

- [x] **Step 4: 固化选择**

将选定值写入 WSL runner 默认参数和 README。后续 WSL campaign 不允许临时改变亲和性。

- [x] **Step 5: 提交**

```powershell
git add eng/emqtt-bench/run-cell.sh `
  eng/emqtt-bench/tests/test-run-wsl-dev-contract.ps1 `
  eng/emqtt-bench/README.md
git commit -m "bench: support stable wsl cpu affinity"
```

---

### Task 4: 增加 Egress 等待与批次直方图

**Files:**
- Create: `src/MqttZero.Server/Broker/MqttZeroMicrosecondHistogram.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroFanoutDiagnostics.cs`
- Modify: `src/MqttZero.Server/Broker/MqttZeroFanoutDiagnosticsSnapshot.cs`
- Modify: `src/MqttZero.Server/Egress/MqttZeroEgressScheduler.cs`
- Modify: `benchmarks/MqttZero.BrokerBenchmarks/BrokerMemoryProbeSnapshot.cs`
- Modify: `benchmarks/MqttZero.BrokerBenchmarks/Program.cs`
- Test: `tests/MqttZero.Tests/Broker/FanoutDiagnosticsTests.cs`
- Test: `tests/MqttZero.Tests/Egress/MqttZeroEgressSchedulerTests.cs`

**Interfaces:**
- `MqttZeroMicrosecondHistogram.RecordTicks(long ticks)`
- `double GetPercentileMicroseconds(double percentile)`
- Snapshot fields:
  - `EgressReadyP50Microseconds`
  - `EgressReadyP95Microseconds`
  - `EgressReadyP99Microseconds`
  - `EgressBatchP50Messages`
  - `EgressBatchP95Messages`
  - `EgressBatchP99Messages`
- Histogram 只在诊断开启时创建和记录。

- [x] **Step 1: 写直方图边界测试**

覆盖：

```text
0 us
1 us
10 us
1 ms
20 ms
1 s
> 1 s overflow
空直方图
```

- [x] **Step 2: 实现固定桶**

使用：

```text
0..10,000 us：1 us 线性桶
10,000 us..1 s：几何尾桶
> 1 s：overflow
ArrayPool<int> 支撑，Dispose 归零并归还
```

- [x] **Step 3: 记录 Egress ready wait**

在 `MqttZeroEgressScheduler` 消耗 ready timestamp 时记录等待直方图，保留现有 total/max 字段。

- [x] **Step 4: 记录 Batch 消息数**

在 `RecordEgressDataBatch` 时记录 `messageCount` 直方图。

- [x] **Step 5: 运行测试**

```powershell
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj `
  -c Release `
  --filter "FullyQualifiedName~FanoutDiagnosticsTests|FullyQualifiedName~MqttZeroEgressSchedulerTests"
pwsh ./perf/verify-allocation.ps1
```

- [x] **Step 6: 提交**

```powershell
git add src benchmarks tests
git commit -m "perf: histogram egress readiness and batch size"
```

---

### Task 5: 建立 WSL 当前基线

**Files:**
- Create: `perf/baseline/wsl-local-egress-baseline-2026-11-29.md`
- Store raw results under:
  - `artifacts/emqtt-bench-wsl/wsl-egress-baseline/`
  - `artifacts/emqtt-bench-wsl/wsl-egress-baseline-diagnostic/`

**Interfaces:**
- 输入：Task 1-4 的 WSL runner、亲和性和直方图。
- 输出：后续候选的固定对照基线。

- [x] **Step 1: 运行目标吞吐三次**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 3 -StartPort 22100 `
  -Campaign wsl-egress-baseline
```

- [x] **Step 2: 运行正常延迟三次**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode latency -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 3 -StartPort 22120 `
  -Campaign wsl-egress-latency-baseline
```

- [x] **Step 3: 运行保护格**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 500 -Payload 65536 `
  -Repetitions 3 -StartPort 22140 `
  -Campaign wsl-egress-large-guard

pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode latency -Qos 1 -Subscribers 1 -Payload 65536 `
  -Repetitions 1 -StartPort 22160 `
  -Campaign wsl-egress-single-guard
```

- [x] **Step 4: 运行诊断**

```powershell
$env:ENABLE_FANOUT_DIAGNOSTICS='1'
$env:ENABLE_MQTTZERO_MEMORY_PROBE='1'
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -Repetitions 1 -StartPort 22180 `
  -Campaign wsl-egress-baseline-diagnostic
```

- [x] **Step 5: 写基线报告**

必须记录：

```text
host.json 与 host-after.json
完整命令
CPU/客户端 CPU
吞吐、正常 p50/p95/p99
积压 p50/p95/p99
Egress ready wait p50/p95/p99
平均 Egress Batch 与分布
Drain/Batch
FlushWait
Pending/Inflight 最大深度
失败数、缺失数、排空时间
轮间离散
```

- [x] **Step 6: 提交**

```powershell
git add perf/baseline/wsl-local-egress-baseline-2026-11-29.md
git commit -m "perf: establish local wsl egress baseline"
```

---

### Task 6: 连续多 Batch Egress 执行实验

**Files:**
- Modify: `src/MqttZero.Server/Egress/MqttZeroSessionEgress.cs`
- Test: `tests/MqttZero.Tests/Egress/MqttZeroSessionEgressTests.cs`
- Test: `tests/MqttZero.Tests/Egress/MqttZeroEgressFlushTests.cs`
- Test: `tests/MqttZero.Tests/Broker/OutboundDeliveryTests.cs`
- Test: `tests/MqttZero.Tests/Broker/BrokerHotPathAllocationTests.cs`

**Interfaces:**
- Internal constants:
  - `MaximumDataBatchesPerExecution = 4`
  - `DataExecutionBudget = 250 us`
- 不新增公开配置。
- `FlushPending`、控制包待处理、Stopping 或 Pending 为空时立即停止连续执行。

- [x] **Step 1: 写确定性失败测试**

构造 8 个可同步 Flush 的 Batch，首次 Actor 执行最多完成 4 个；断言：

```text
所有包完整且顺序不变
第 5 个 Batch 未执行
Actor 只产生一个后续调度
```

- [x] **Step 2: 写让出边界测试**

覆盖：

```text
Pending 为空立即返回
FlushPending 立即返回
控制包到达后停止数据连续执行
Stop 取消
QoS0/1/2 Lease 只释放一次
```

- [x] **Step 3: 实现受限循环**

`ExecuteAsync` 数据路径执行：

```csharp
int completedBatches = 0;
long deadline = Stopwatch.GetTimestamp() + DataExecutionBudgetTimestampTicks;
while (completedBatches < MaximumDataBatchesPerExecution &&
    Stopwatch.GetTimestamp() < deadline)
{
    bool hasMore = await _drainData(cancellationToken).ConfigureAwait(false);
    completedBatches++;
    if (!hasMore ||
        Volatile.Read(ref _flushPending) != 0 ||
        Volatile.Read(ref _stopping) != 0 ||
        HasPendingControlWork())
    {
        break;
    }
}
```

预算未耗尽但仍有数据时，设置 `_dataSignaled=1` 并让出。

- [x] **Step 4: 定向、分配和关闭测试**

```powershell
dotnet test --project tests/MqttZero.Tests/MqttZero.Tests.csproj `
  -c Release `
  --filter "FullyQualifiedName~MqttZeroSessionEgressTests|FullyQualifiedName~MqttZeroEgressFlushTests|FullyQualifiedName~OutboundDeliveryTests|FullyQualifiedName~BrokerHotPathAllocationTests"
pwsh ./perf/verify-allocation.ps1
```

- [x] **Step 5: WSL 快速淘汰**

```powershell
pwsh -NoProfile -File eng/emqtt-bench/run-wsl-dev.ps1 `
  -Quick -Mode throughput -Qos 1 -Subscribers 100 -Payload 8192 `
  -StartPort 22200 -Campaign wsl-multibatch-quick
```

淘汰条件：

```text
吞吐低于基线
CPU 没有改善
最大 Batch 仍为 1
Drain/Batch 没有下降
```

- [x] **Step 6: WSL 五轮正式 A/B（未执行：快速淘汰失败）**

基线 Broker 使用 Task 5 保留的 Release assembly，候选使用当前 HEAD；同一
WSL、同一 Driver、交替顺序执行五轮。

接受条件：

```text
吞吐不低基线 95%
CPU / 1000 投递改善 >= 10%，或
积压 p99 改善 >= 10%，或
吞吐改善 >= 10%
正常 p99 回退 <= 5%
500 x 64 KiB 吞吐回退 <= 5%
1 x 64 KiB 回退 <= 5%
```

- [x] **Step 7: 未通过则删除**

删除生产循环和对应测试，只保留基线与失败报告。

- [ ] **Step 8: 通过后提交（未执行：候选未通过）**

```powershell
git add src tests
git commit -m "perf: execute bounded egress batches per shard turn"
```

---

### Task 7: WSL 结论和后续准入

**Files:**
- Create: `perf/baseline/wsl-local-egress-validation-2026-11-29.md`
- Modify: `docs/performance/positioning.md`
- Modify: `docs/architecture/sharded-actor-plan.md`
- Modify: this plan

**Interfaces:**
- 输入：Task 1-6 的原始结果。
- 输出：是否继续投入 Shard Egress Multiplexer。

- [x] **Step 1: 运行完整正确性门禁**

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

- [x] **Step 2: 写结论**

必须明确选择：

```text
多 Batch 实验有效，继续 Shard Egress Multiplexer
多 Batch 无效，停止 Egress 调度重构
WSL 噪声过大，结果不作为代码决策
```

- [x] **Step 3: 更新架构状态**

若实验有效，下一项才允许设计：

```text
Shard-local Ready Ring
per-session credit
control-first round robin
slow-client isolation
```

不得在未获新批准时直接实现。

- [x] **Step 4: 提交**

```powershell
git add perf docs
git commit -m "perf: record local wsl egress validation"
```

---

## 执行结果（2026-11-29）

- 固定主机：`wsl-local-8vcpu`，Broker `0-3`、Client `4-7`。
- 饱和基线：MQTTZero `1322.3/s`，MQTTnet `1330.3/s`，`0.994x`。
- 正常延迟：MQTTZero p99 `99 ms`，MQTTnet `107 ms`，`0.925x`。
- 500 / 64 KiB 五轮吞吐：`342.2/s` 对 `339.6/s`，`1.008x`；
  MQTTZero 离散 `14.29%`，作粗粒度保护。
- 单订阅 64 KiB：p99 `14 ms` 对 `17 ms`，`0.824x`。
- 诊断：`22000` 个 Batch、`22000` 条消息、`22000` 次同步 Flush；
  Batch p50/p95/p99 为 `1/1/1`，Drain/Batch 为 `1.019`。
- 连续多 Batch 候选：快速轮 `1314.1/s`，低于基线；CPU 仅改善
  `5.22%`，Batch 与 Drain/Batch 均未变化。
- 最终决定：删除候选实现，停止 Egress 调度重构，不启动 Shard Egress
  Multiplexer。

失败和最终结论分别记录在
`perf/baseline/wsl-local-egress-batch-rejection-2026-11-29.md` 与
`perf/baseline/wsl-local-egress-validation-2026-11-29.md`。

---

## 最终验收

| 场景 | 基线 | 候选要求 |
|---|---|---|
| WSL host identity | `wsl-local-8vcpu` | 前后完全一致 |
| QoS1 / 100 / 8 KiB 饱和 | Task 5 五轮值 | 吞吐/CPU/p99 至少一项改善 10% |
| 同格正常延迟 | Task 5 三轮值 | p99 回退 <= 5% |
| QoS1 / 500 / 64 KiB | Task 5 五轮值 | 吞吐回退 <= 5%，p99 回退 <= 5% |
| QoS1 / 1 / 64 KiB | Task 5 结果 | 吞吐和 p99 回退 <= 5% |
| 完整性 | 零失败 | 零失败、零缺失、零重复 |
| 热路径分配 | 0 B/op | 保持 0 B/op |

## 停止条件

- WSL host fingerprint 前后变化。
- 同一 WSL 启动周期内出现系统更新、重启或明显 Windows 后台负载。
- 吞吐离散超过 10% 且五轮后仍无法分类。
- 候选没有 10% 的主指标改善。
- 任一保护格回退超过 5%。
- 出现顺序、Inflight、Flush 或 Lease 生命周期回归。

命中停止条件时删除候选生产实现，保留 WSL 基线和失败证据。


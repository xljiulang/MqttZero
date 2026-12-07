# Raw benchmark matrix

`run-raw-matrix.ps1` 在 linux-dev 上用 `serve + load + sample-process.py`
做独立进程对比：本地发布 linux-x64 的 benchmark，上传后按轮次交替
`-Brokers` 指定的 Broker（默认 mqttzero/mqttnet，可选 touchsocket），
采集 broker 的 CPU/RSS/PSS，回传结果并生成
`summary.json` / `summary.md`。

## 用法

```powershell
pwsh -NoProfile -File ./eng/benchmark/run-raw-matrix.ps1 `
    -SshConfigPath 'D:\ssh\tencent\linux-dev.json' `
    -Qos 1,2 -Subscribers 100 -Payload 8192 `
    -Publishers 1 -Repetitions 3 -Warmup 5 -Seconds 20 `
    -StartPort 23100 -Campaign raw-matrix-formal
```

`-SshConfigPath` 没有内置路径：不传时读取环境变量 `MQTTZERO_SSH_CONFIG`，
两者都为空会直接报错。配置文件格式见下文的 host/port/key 与 ssh_config 别名两种写法。

`-MqttVersion` 选择 raw 客户端的协议版本（`5` 或 `3.1.1`，默认 `5`），
会作为 `load --mqtt-version` 传给每一轮；v3 格用于确认旧协议路径的
吞吐与延迟，不与 v5 数字混在同一张对比表里。

Raw 客户端直接管理 TCP `Socket`，并固定启用 `NoDelay=true`。QoS1/QoS2
的 8 KiB 对比依赖该设置；如果出现两个 Broker 同时固定在约 `40-44 ms`
往返，应首先检查 `TCP_NODELAY`，该数据不能作为 Broker 性能结论。

TouchSocket 对照 Broker 也固定设置 `NoDelay=true`，避免服务端
Nagle/delayed-ACK 污染小中包尾延迟。其发布并发仍固定为 `1`，因此
TouchSocket 的延迟结果应结合该限制解读。

`-Brokers` 指定参与对照的 Broker（逗号分隔，默认 `mqttzero,mqttnet`，
可选 `touchsocket`）。TouchSocket 只是开发期对照实现（Apache-2.0，仅进入
benchmark 项目），其发布并发固定为 1，保持单连接发布顺序。

`-DryRun` 只打印参数；`-SkipPublish` 复用已有的
`artifacts/publish-linux`。

## 后台 campaign：Background / Status / Fetch / Summarize

长时间矩阵（例如 18 格 × 3 轮 ≈ 55 分钟）用后台模式跑，SSH 断开不影响：

```powershell
pwsh -NoProfile -File ./eng/benchmark/run-raw-matrix.ps1 -Mode Background `
    -SshConfigPath 'D:\ssh\my-tencent\linux-dev.json' `
    -Qos 0,1,2 -Subscribers 1,100 -Payload 32,8192,65536 `
    -Publishers 1 -Repetitions 3 -Warmup 5 -Seconds 20 `
    -MaxPendingBytes 67108864 -StartPort 23100 `
    -BrokerCpuSet 0 -ClientCpuSet 1 `
    -Campaign tencent-full-20261207

pwsh -NoProfile -File ./eng/benchmark/run-raw-matrix.ps1 -Mode Status `
    -SshConfigPath 'D:\ssh\my-tencent\linux-dev.json' -Campaign tencent-full-20261207

pwsh -NoProfile -File ./eng/benchmark/run-raw-matrix.ps1 -Mode Fetch `
    -SshConfigPath 'D:\ssh\my-tencent\linux-dev.json' -Campaign tencent-full-20261207
```

- `-Mode Run`（默认）保持原来的前台逐格执行，行为不变。
- `-Mode Background` 要求工作树干净，上传 `run-raw-campaign.sh` + `cells.txt` +
  `campaign.env` + `campaign.json`，用 `setsid nohup` 启动后立即返回，并打印
  Status/Fetch 命令；远端在 `status.json` 写入 `state`、`cells_done`、`cells_failed`。
- 驱动逐格调用 `run-raw-matrix.sh`：已完成的格（`load.json` 数等于
  `Repetitions × Brokers`）直接跳过，失败格在结尾重跑一次，单格由
  `-CellTimeoutSeconds`（默认 900）兜底；`campaign.lock` 防止同一 campaign 并行。
- `-Mode Status` 打印进度与按已完成格均值推算的 ETA，并附带 `campaign.log` 尾部。
- `-Mode Fetch` 拉回 `results.tgz` 与状态文件，调用原有汇总逻辑生成
  `summary.json` / `summary.md`；campaign 未完成时需加 `-Force`。
- `-Mode Summarize` 纯本地重算汇总（无需 SSH），适合把
  `artifacts/raw-matrix/<campaign>/` 复制到另一台机器后再出表。
- 所有模式都支持 `-DryRun`：打印 18 个格、端口序列、`campaign.env` 关键键与
  `sshTarget`，用于脚本契约检查（`eng/benchmark/tests/test-raw-campaign-contract.ps1`）。

`-MaxPendingBytes` 控制负载端的「未投递字节预算」（默认 `4194304`，即 4 MiB）。
它只约束本机发布者跑得多靠前，不改变 broker 配置：预算过小时每发一条都要等到
本轮扇出收完，`64 KiB × 100 订阅`这类格会被钳成固定值（4 MiB 预算下两个 broker
都是 125 msg/s）；做饱和吞吐对比时把它调到 `67108864`（64 MiB）以上，并在报告里
写明口径，不同预算的数字不可直接比较。QoS 1/2 的 raw 客户端逐条等 ack，该预算
通常不生效；QoS 0 才是它的主要作用面。发布者的暂停由投递回调唤醒，不再用 1 ms
定时轮询。

SSH 目标既可以直接给 host/port/key，也可以走 ssh_config 别名：

```json
{
  "ssh": { "configHost": "instabox", "configPath": "C:/Users/me/.ssh/config" },
  "remote": {
    "workdir": "/data/workspace/mqttzero-bench",
    "dotnetRoot": "/data/home/.dotnet"
  }
}
```

`configHost` 存在时脚本改用 `ssh <别名>`，`configPath` 可省略（使用默认
`~/.ssh/config`）；`dotnetRoot` 用于远端未把 dotnet 加进非交互式 PATH 的环境。

QoS1 单订阅归因可同时启用：

```powershell
-EnableClientTiming
-EnableBrokerDiagnostics
-FanoutProbeMilliseconds 5000
```

前两个选项会增加诊断开销，只用于阶段归因，不得与关闭诊断的吞吐或 p99
结果混用。汇总文件会分别输出 Raw client acknowledgement timing 和
MQTTZero broker QoS1 acknowledgement timing。

## 限制

- **多 publisher 可用**：跨分片扇出死锁修复后，MQTTZero 在 5 个并发 publisher 下
  达到 121.3 msg/s（2 vCPU、8 KiB、10 订阅），约为单 publisher 的 5 倍。
  脚本默认仍为 `-Publishers 1`（延迟口径），调大即为吞吐口径。详见
  `perf/baseline/linux-dev-multi-publisher-2026-12-01.md`。
- **不是饱和吞吐**：raw 的 QoS 1/2 逐条同步，单 publisher 吞吐约
  `1 / 往返延迟`，因此这套工具用于延迟与每投递 CPU；饱和吞吐仍由
  eMQTT-Bench 的 QoS 0/1 提供。
- CPU 是单核百分比，来自 `/proc` 100 ms 采样；RSS/PSS 取峰值。

## 与其它工具的分工

| 工具 | 用途 |
|---|---|
| `compare`（同进程 raw） | 每次提交后的快速回归，QoS 0/1/2 |
| `run-raw-matrix.ps1`（独立进程 raw） | 正式延迟/CPU 测量 |
| eMQTT-Bench 0.6.4 | 第三方外部校验，仅 QoS 0/1 可作门禁 |

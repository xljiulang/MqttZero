# Linux 开发服务器 Raw 独立进程矩阵（2026-12-01）

## 结论

新的 `eng/benchmark/run-raw-matrix.ps1` 能在 linux-dev 上用 `serve + load + sample-process.py`
做独立进程压测，结果与同进程 `compare` 一致：

| 格 | 吞吐比 | 交付 p99 比 | CPU 比 | 峰值 RSS 比 |
|---|---:|---:|---:|---:|
| QoS 1 / 100 / 8 KiB | 0.984× | 1.009× | 1.29× | 1.04× |
| QoS 2 / 100 / 8 KiB | **1.037×** | **1.007×** | 1.24× | 1.05× |

QoS 2 的独立进程结果（1.037× / 1.007×）与同进程 `compare`（1.032× / 1.023×）一致，
说明脚本的进程管理与采样没有引入偏差。

## 逐格数据（3 轮中位数）

| 格 | Broker | 发布吞吐 | 发布 p50/p95/p99 µs | 交付 p50/p95/p99 µs | CPU % | 峰值 RSS MB | 峰值 PSS MB |
|---|---|---:|---:|---:|---:|---:|---:|
| QoS 1 | MQTTZero | 22.90 msg/s | 43,376 / 45,029 / 46,849 | 42,662 / 44,298 / 45,215 | 15.6 | 125.8 | 94.7 |
| QoS 1 | MQTTnet | 23.26 msg/s | 42,807 / 44,290 / 45,253 | 42,476 / 43,860 / 44,803 | 12.1 | 120.8 | 89.6 |
| QoS 2 | MQTTZero | 22.89 msg/s | 43,323 / 45,937 / 47,044 | 42,811 / 44,608 / 45,629 | 19.6 | 127.3 | 96.6 |
| QoS 2 | MQTTnet | 22.08 msg/s | 45,071 / 46,919 / 47,963 | 42,679 / 44,327 / 45,322 | 15.8 | 120.7 | 89.5 |

## 与其它口径的对照

| 口径 | QoS 2 吞吐比 | QoS 2 交付 p99 比 |
|---|---:|---:|
| `compare`（同进程 raw） | 1.032× | 1.023× |
| `run-raw-matrix`（独立进程 raw） | 1.037× | 1.007× |
| eMQTT-Bench 0.6.4 | 0.995× | 2.371× |

## 用法

```powershell
pwsh -NoProfile -File ./eng/benchmark/run-raw-matrix.ps1 `
    -SshConfigPath 'D:\ssh\my-tencent\linux-dev.json' `
    -Qos 1,2 -Subscribers 100 -Payload 8192 `
    -Publishers 1 -Repetitions 3 -Warmup 5 -Seconds 20 `
    -StartPort 23100 -Campaign raw-matrix-formal
```

脚本会：本地 `dotnet publish -r linux-x64`、上传到 `~/mqttzero-dev/raw-matrix/<campaign>`、
按轮次交替 broker 顺序、每轮用 `sample-process.py` 采 broker 的 CPU/RSS、回传结果并生成
`summary.json` / `summary.md`。

## 限制

- **只支持单 publisher**：`load` 模式在 `--publishers > 1` 时会卡住（本轮实测 5 个 publisher
  10 分钟无进度），所以脚本默认且当前只建议 `-Publishers 1`。
- **吞吐口径不是饱和吞吐**：raw 的 QoS 1/2 是逐条同步（每条等 ACK 才发下一条），
  22.90 msg/s ≈ 1 / 43.7 ms 的往返。它测的是延迟与 CPU，不能替代 eMQTT-Bench 的
  多 worker 吞吐测量。
- 结论只适用于 2 vCPU linux-dev；CPU 为单核百分比，来自 `/proc` 采样。

## 原始数据

- 本地：`artifacts/raw-matrix/raw-matrix-formal/`
- 远程：`~/mqttzero-dev/raw-matrix/raw-matrix-formal/`

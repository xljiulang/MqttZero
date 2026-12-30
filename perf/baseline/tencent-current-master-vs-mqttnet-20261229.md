# Tencent Current Master Versus MQTTnet

## Snapshot

This is a development-host performance comparison, not a capacity claim. The
completed 18-cell raw-client matrix shows that MQTTZero led in every QoS 0 cell,
was competitive on larger QoS 1 messages, and remained behind MQTTnet in most
small-message and high-fanout QoS 2 cells.

The clearest QoS 0 result is a `1.09x-1.23x` throughput advantage with lower
CPU cost per 1,000 deliveries in every cell. The clearest remaining gap is
`QoS1 / 1 subscriber / 32 B`: `0.88x` MQTTZero throughput and `1.18x` CPU per
1,000 deliveries. QoS 2 throughput ranged from `0.87x` to `1.07x`.

## Method

- MQTTZero commit: `5ecd29d`; MQTTnet `5.2.0.1603`.
- Host: Tencent Cloud Ubuntu Linux, kernel `6.8.0-138-generic`, two vCPUs,
  `3.6 GiB` RAM, .NET SDK `10.0.115`.
- Workload: MQTT 5, one publisher, `1` or `100` subscribers, `32 B`, `8 KiB`
  or `64 KiB` payload, QoS `0`, `1` and `2`.
- Parameters: three repetitions, five-second warmup, twenty-second
  measurement, `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Process placement: the runner selected Broker CPU `0` and load CPU `1`.
  The campaign metadata records the requested CPU sets, not a per-process
  `Cpus_allowed_list` capture.
- Ratios use MQTTZero divided by MQTTnet. For delivery p99 and CPU, a ratio
  below `1` favors MQTTZero. RSS is informational.

## Results

The primary values are medians across three repetitions. Throughput and RSS
ratios above one favor or describe MQTTZero respectively; p99 and CPU ratios
below one favor MQTTZero.

| QoS / subscribers / payload | MZ msg/s | MQTTnet msg/s | Throughput | MZ p99 ms | MQTTnet p99 ms | p99 | CPU ms/1k MZ / Net | CPU | RSS MB MZ / Net | RSS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 / 1 / 32 B | 64,518 | 56,969 | **1.13x** | 8.6 | 7.7 | 1.11x | 13.97 / 15.28 | **0.91x** | 88 / 70 | 1.26x |
| 0 / 1 / 8 KiB | 29,761 | 27,303 | **1.09x** | 27.3 | 43.0 | **0.63x** | 29.22 / 34.02 | **0.86x** | 116 / 103 | 1.13x |
| 0 / 1 / 64 KiB | 12,574 | 10,256 | **1.23x** | 32.7 | 120.6 | **0.27x** | 85.51 / 106.67 | **0.80x** | 116 / 327 | 0.36x |
| 0 / 100 / 32 B | 2,390 | 2,039 | **1.17x** | 8.7 | 11.8 | **0.74x** | 3.98 / 4.57 | **0.87x** | 76 / 74 | 1.03x |
| 0 / 100 / 8 KiB | 1,144 | 978 | **1.17x** | 20.4 | 25.0 | **0.82x** | 8.70 / 10.29 | **0.84x** | 110 / 119 | 0.93x |
| 0 / 100 / 64 KiB | 245 | 200 | **1.23x** | 98.1 | 118.7 | **0.83x** | 40.58 / 51.91 | **0.78x** | 183 / 105 | 1.75x |
| 1 / 1 / 32 B | 11,343 | 12,871 | 0.88x | 0.2 | 0.2 | 1.08x | 85.05 / 71.83 | 1.18x | 72 / 70 | 1.03x |
| 1 / 1 / 8 KiB | 8,118 | 8,357 | 0.97x | 0.3 | 0.5 | **0.57x** | 120.65 / 113.98 | 1.06x | 72 / 71 | 1.03x |
| 1 / 1 / 64 KiB | 4,957 | 4,723 | **1.05x** | 0.5 | 0.8 | **0.72x** | 189.78 / 199.88 | **0.95x** | 74 / 78 | 0.94x |
| 1 / 100 / 32 B | 428 | 417 | 1.03x | 6.2 | 6.3 | 0.99x | 22.64 / 22.53 | 1.00x | 76 / 74 | 1.03x |
| 1 / 100 / 8 KiB | 348 | 363 | 0.96x | 7.8 | 7.5 | 1.04x | 27.62 / 25.26 | 1.09x | 79 / 116 | 0.69x |
| 1 / 100 / 64 KiB | 138 | 147 | 0.94x | 24.1 | 28.5 | **0.84x** | 67.20 / 60.64 | 1.11x | 104 / 95 | 1.09x |
| 2 / 1 / 32 B | 5,605 | 6,420 | 0.87x | 0.2 | 0.2 | 1.09x | 174.28 / 139.55 | 1.25x | 73 / 70 | 1.04x |
| 2 / 1 / 8 KiB | 4,628 | 4,860 | 0.95x | 0.3 | 0.5 | **0.53x** | 206.45 / 191.02 | 1.08x | 73 / 71 | 1.04x |
| 2 / 1 / 64 KiB | 3,393 | 3,164 | **1.07x** | 0.5 | 0.8 | **0.62x** | 280.31 / 295.37 | **0.95x** | 74 / 76 | 0.98x |
| 2 / 100 / 32 B | 205 | 209 | 0.98x | 5.9 | 5.9 | 0.99x | 47.04 / 44.13 | 1.07x | 87 / 73 | 1.18x |
| 2 / 100 / 8 KiB | 182 | 199 | 0.91x | 6.9 | 6.2 | 1.11x | 53.20 / 45.89 | 1.16x | 79 / 119 | 0.67x |
| 2 / 100 / 64 KiB | 99 | 106 | 0.94x | 15.2 | 14.5 | 1.05x | 97.24 / 86.35 | 1.13x | 92 / 93 | 0.99x |

### Three-run range

These ranges are the minimum and maximum of the three paired per-round ratios.
They show where the aggregate ratio hides substantial round-to-round movement.

| Cell | Throughput ratio range | Delivery p99 ratio range |
|---|---:|---:|
| `QoS0 / 1 / 32 B` | 1.07x-1.20x | 0.77x-1.30x |
| `QoS0 / 1 / 8 KiB` | 1.07x-1.16x | 0.34x-0.64x |
| `QoS0 / 1 / 64 KiB` | 1.20x-1.43x | 0.26x-0.38x |
| `QoS0 / 100 / 32 B` | 1.15x-1.20x | 0.67x-0.76x |
| `QoS0 / 100 / 8 KiB` | 1.17x-1.19x | 0.80x-0.84x |
| `QoS0 / 100 / 64 KiB` | 1.21x-1.25x | 0.76x-0.87x |
| `QoS1 / 1 / 32 B` | 0.86x-0.93x | 0.98x-1.09x |
| `QoS1 / 1 / 8 KiB` | 0.95x-0.99x | 0.54x-0.63x |
| `QoS1 / 1 / 64 KiB` | 1.01x-1.08x | 0.71x-0.77x |
| `QoS1 / 100 / 32 B` | 0.80x-1.29x | 0.86x-1.17x |
| `QoS1 / 100 / 8 KiB` | 0.89x-0.97x | 1.00x-1.19x |
| `QoS1 / 100 / 64 KiB` | 0.89x-0.95x | 0.68x-0.89x |
| `QoS2 / 1 / 32 B` | 0.84x-0.94x | 0.97x-1.22x |
| `QoS2 / 1 / 8 KiB` | 0.93x-0.97x | 0.50x-0.53x |
| `QoS2 / 1 / 64 KiB` | 1.02x-1.11x | 0.58x-0.72x |
| `QoS2 / 100 / 32 B` | 0.96x-1.21x | 0.86x-1.13x |
| `QoS2 / 100 / 8 KiB` | 0.90x-0.94x | 1.08x-1.11x |
| `QoS2 / 100 / 64 KiB` | 0.92x-0.97x | 0.97x-1.10x |

The `QoS1 / 100 / 32 B` and `QoS2 / 100 / 32 B` throughput ranges cross one
and should not be treated as reliable wins or losses on this two-vCPU host.
The low-subscriber p99 ratios are partly driven by sub-millisecond absolute
values. RSS was mixed in both directions and is not used as a conclusion.

All `108` Broker runs had zero failed operations, missing deliveries, duplicate
deliveries and sequence regressions.

## Raw Results

- `tencent-current-master-vs-mqttnet-20261229/summary.json`
- `tencent-current-master-vs-mqttnet-20261229/summary.md`
- `tencent-current-master-vs-mqttnet-20261229/campaign.json`
- `tencent-current-master-vs-mqttnet-20261229/status.json`
- `tencent-current-master-vs-mqttnet-20261229/results/`

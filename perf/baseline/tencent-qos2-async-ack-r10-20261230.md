# Tencent QoS 2 Async ACK Dispatch Ten-Round Confirmation

## Decision

The asynchronous QoS 2 acknowledgement dispatch candidate is retained under
the reproducible-benefit criterion. The primary
`QoS2 / 100 / 8 KiB` cell improved in all three measured dimensions over ten
paired rounds:

- throughput: `+1.7%`, positive in `7/10` rounds;
- delivery p99: `0.99x`, lower in `6/10` rounds;
- CPU per 1,000 deliveries: `-2.8%`, lower in `9/10` rounds.

No median throughput or delivery-p99 metric regressed beyond five percent.
All 40 load runs had zero integrity failures. The candidate should proceed to
merge review without changing its implementation or thresholds.

## Scope

- Baseline: `master@12af722`.
- Candidate: `perf/qos2-async-ack-dispatch@07df5c7`.
- Host: Tencent Cloud, two vCPUs. Broker CPU `0`, load CPU `1`.
- Workload: MQTT 5, one publisher, 100 subscribers, five-second warmup,
  twenty-second measurement, ten alternating rounds.
- Configuration: `MaxPending=1024`, `MaxPendingBytes=64 MiB`, diagnostics
  disabled.
- Retention rule: no median throughput or p99 regression above five percent,
  zero integrity failures, and at least one primary metric improved in at least
  six of ten paired rounds.

## Results

Ratios are candidate divided by baseline. Delivery p99 and CPU ratios below one
favor the candidate.

| Cell | Throughput baseline / candidate | Change | Direction | p99 ratio | Direction | CPU change | Direction | RSS change |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `QoS2 / 100 / 8 KiB` | 189.0 / 192.2 msg/s | **+1.7%** | 7/10 | **0.99x** | 6/10 | **-2.8%** | 9/10 | -5.5% |
| `QoS2 / 100 / 64 KiB` | 98.0 / 98.7 msg/s | **+0.6%** | 8/10 | **0.97x** | 8/10 | **-1.1%** | 8/10 | -0.5% |

### Range across ten rounds

| Cell | Throughput ratio min / median / max | p99 ratio min / median / max | CPU ratio min / median / max |
|---|---:|---:|---:|
| `QoS2 / 100 / 8 KiB` | 0.99x / 1.02x / 1.27x | 0.75x / 0.98x / 1.03x | 0.76x / 0.97x / 1.00x |
| `QoS2 / 100 / 64 KiB` | 0.87x / 1.01x / 1.02x | 0.94x / 0.97x / 1.02x | 0.97x / 0.99x / 1.15x |

The `64 KiB` cell has one throughput outlier at `0.87x` and one CPU outlier at
`1.15x`, but its paired medians and all three direction counts remain positive.
No median result crosses the five-percent regression gate.

The change makes PUBREC, PUBREL and PUBCOMP use the existing pooled
acknowledgement queue instead of waiting for a synchronous shard command.
Session mutation remains serialized by the owning shard, and connection cleanup
waits through the existing acknowledgement drain.

## Raw Results

- `tencent-qos2-async-ack-r10-20261230/`

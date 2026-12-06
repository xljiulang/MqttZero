# 低扇出 S Writer 收口结果

## Decision

Do not merge `perf/publish-writer-low-fanout-span` into `master`.

The low-fanout S path produced stable gains, but the high-fanout protection
matrix did not pass all gates. The branch is retained and pushed for review.

## Implementation

The candidate keeps the master Writer for high fanout and uses one whole-packet
Span only when:

```text
AllowPacketFragmentation = true
AND activeConnections <= 2
```

`AllowPacketFragmentation=false` continues to use the pooled complete Packet
plus one `WriteAsync` path.

## Measurement Profile

- Tencent Cloud: 2 vCPU, 3.6 GiB RAM, Broker CPU `0`, Load CPU `1`.
- Instabox: 4 vCPU, Broker CPU `0-1`, Load CPU `2-3`.
- MQTT 5, one publisher, custom 128-KiB Kestrel pool.
- `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Tencent: 10-second warmup and 30-second measurement.
- Instabox protection: 5-second warmup and 20-second measurement.

The Tencent `intercom` Docker Compose services were stopped during tests.

## Low-Fanout Results

Tencent A/A, same Candidate assembly, `QoS1 / 1 / exact 16 KiB`:

| Throughput | Delivery p99 | Result |
|---:|---:|---|
| within 3% gate | `0.981x` | pass |

All candidate rows are Candidate / master over 5 rounds:

| Cell | Throughput | CPU/delivery | p99 | RSS | Result |
|---|---:|---:|---:|---:|---|
| `QoS1 / 1 / exact 8 KiB` | `1.020x` | `0.979x` | `0.979x` | `0.991x` | pass |
| `QoS1 / 1 / exact 16 KiB` | `1.000x` | `0.999x` | `1.005x` | `1.000x` | pass |
| `QoS1 / 1 / exact 32 KiB` | `1.065x` | `0.938x` | `0.915x` | `1.001x` | pass |
| `QoS1 / 1 / exact 64 KiB` | `1.016x` | `0.984x` | `0.964x` | `1.000x` | pass |

The low-fanout gate is satisfied: all cells are at least neutral, and 32 KiB
exceeds `1.03x`.

## High-Fanout Protection

| Host | Cell | Throughput | CPU/delivery | p99 | RSS | Result |
|---|---|---:|---:|---:|---:|---|
| Tencent | `QoS0 / 100 / exact 16 KiB` | `0.993x` | `1.007x` | `0.961x` | `1.078x` | fail on RSS |
| Tencent | `QoS1 / 100 / exact 16 KiB` | `1.023x` | `0.976x` | `0.949x` | `0.999x` | pass |
| Instabox | `QoS0 / 100 / exact 8 KiB` | `1.010x` | `1.000x` | `1.172x` | `0.980x` | fail on p99 |

Tencent same-assembly `QoS0 / 100 / exact 16 KiB` A/A measured `0.978x`
throughput and `1.027x` RSS. Instabox same-assembly `QoS0 / 100 / exact 8 KiB`
A/A measured `0.990x` throughput and `1.000x` delivery p99. These controls show
substantial host noise, but the formal `1.02x` gates still failed. The remaining
high-fanout cells were not run.

## Conclusion

The low-fanout-only selector is promising:

- 32 KiB improved `6.5%`;
- 8/16/64 KiB were neutral to `2%` faster;
- CPU and RSS were neutral or better.

However, high-fanout protection cannot be declared green on the tested hosts.
The branch remains unmerged until the high-fanout p99/RSS behavior or its
measurement method is independently resolved.

## Raw Results

All raw JSON files are in the adjacent directory.

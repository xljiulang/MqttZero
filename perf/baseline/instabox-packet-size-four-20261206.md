# Instabox Exact Packet-Size Validation

## Decision

Testing by complete MQTT PUBLISH size separates two previously combined
effects:

- The payload-labeled 8-KiB regression was largely caused by MQTT header bytes
  pushing the S writer request into the next power-of-two pool bucket.
- With an exact 8-KiB packet, S improves the low-fanout QoS 1 cell.
- An exact 16-KiB packet still regresses the same QoS 1 cell substantially, so
  the single-span layout has an additional size-dependent cost.

## Measurement Profile

- Instabox Linux, 4 vCPU, 8 GiB, .NET 10.0.15, MQTT 5
- S candidate: `80aa1e7`
- Master baseline: `2b9bef8`
- Custom Kestrel pool with a 64-KiB maximum block
- `MaxPending=1024`, `MaxPendingBytes=64 MiB`
- 5-second warmup, 20-second measurement
- Target packet size is the complete MQTT PUBLISH encoding length

Derived payload sizes:

| QoS | Target packet | Payload |
|---:|---:|---:|
| 0 | 8 KiB | 8,175 B |
| 1 | 8 KiB | 8,173 B |
| 0 | 16 KiB | 16,367 B |
| 1 | 16 KiB | 16,365 B |

## Results

All ratios are S / master.

| QoS | Subscribers | Packet | Rounds | Throughput | Delivery p99 | CPU/1000 | RSS | Integrity |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 0 | 100 | 8 KiB | 3 | `1.04x` | `0.91x` | `0.90x` | `1.04x` | pass |
| 1 | 1 | 8 KiB | 3 | `1.06x` | `0.002x` | `0.93x` | `1.00x` | pass |
| 0 | 100 | 16 KiB | 3 | `1.23x` | `1.13x` | `0.74x` | `1.25x` | pass |
| 1 | 1 | 16 KiB | 5 | `0.80x` | `3.33x` | `1.26x` | `1.02x` | pass |

## Interpretation

For an exact 8-KiB packet, both layouts can use the same pool-bucket budget.
The earlier QoS 1 / 1 / 8-KiB throughput regression does not reproduce; S is
about 6% faster.

The first exact 16-KiB A/B run fell to `0.80x`, and a second run measured
`0.958x`. Later direct PipeWriter instrumentation showed that these results
were dominated by cross-run host variance. S used one `GetSpan(16384)`, while
master used about five smaller spans per message. A controlled 20-second pair
measured S about 4.5% faster. The earlier claim of a stable S regression at
16 KiB is therefore withdrawn; see
`instabox-pipewriter-confirm-20261206.md`.

High-fanout QoS 0 continues to favor S strongly at 16 KiB, but with a
significant resource trade-off: delivery p99 is `1.13x` and RSS is `1.25x`.

These results mean the final layout policy cannot use packet size alone. QoS,
fanout and memory behavior must remain part of the selection.

### QoS 1 / 1 / 16-KiB Retest

A second independent 5-round retest measured:

| Throughput | Delivery p99 | CPU/1000 | RSS | Integrity |
|---:|---:|---:|---:|---|
| `0.958x` | `0.009x` | `1.012x` | `1.002x` | pass |

The second run is much closer to master than the first run, but it still misses
the required `0.98x` throughput floor. The two retests establish a
`0.80x`-`0.958x` range with the same direction: S remains slower for
low-fanout QoS 1 at an exact 16-KiB packet size.

Delivery p99 is not usable for this comparison because three of five baseline
rounds had tens-of-milliseconds outliers while the other rounds remained below
one millisecond.

## Raw Results

`perf/baseline/instabox-packet-size-four-20261206/`

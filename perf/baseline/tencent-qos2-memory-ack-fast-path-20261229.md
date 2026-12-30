# Tencent QoS 2 Memory ACK Fast-Path Result

## Decision

The no-store QoS 2 acknowledgement fast path is rejected and was not merged.
All six cells passed the five-percent regression gate and all 36 runs had zero
integrity failures, but the primary `QoS2 / 100 / 8 KiB` cell changed by only
`-0.4%` throughput and `+0.2%` CPU per 1,000 deliveries. This misses the
required gain of three percent by a wide margin.

The candidate removed calls to `SaveOutboundAsync` and `DeleteMessageAsync`
when the message store was disabled. The result confirms that those no-op
calls are not a material part of the QoS 2 cost.

## Scope

- Baseline: `12af722`.
- Rejected candidate: `60bbc68`.
- Host: Tencent Cloud, two vCPUs. Broker CPU `0`, load CPU `1`.
- Workload: MQTT 5, one publisher, five-second warmup, twenty-second
  measurement, three alternating rounds per Broker variant.
- Configuration: `MaxPending=1024`, `MaxPendingBytes=64 MiB`, diagnostics
  disabled.
- Gate: no throughput or delivery-p99 regression above five percent, zero
  integrity failures, and at least a three-percent throughput improvement or
  CPU-per-delivery reduction on the primary target.

## Results

Ratios and changes are candidate versus baseline. Delivery p99 and CPU ratios
below one favor the candidate.

| Cell | Baseline msg/s | Candidate msg/s | Throughput change | p99 ratio | CPU change | RSS change |
|---|---:|---:|---:|---:|---:|---:|
| `QoS2 / 1 / 32 B` | 5,617.9 | 5,691.3 | +1.3% | 0.99x | -0.9% | -0.1% |
| `QoS2 / 100 / 8 KiB` | 190.7 | 189.9 | **-0.4%** | 1.01x | **+0.2%** | +0.7% |
| `QoS2 / 100 / 64 KiB` | 100.8 | 99.1 | -1.7% | 1.03x | +1.9% | -0.1% |
| `QoS2 / 1 / 64 KiB` | 3,385.6 | 3,374.5 | -0.3% | 1.05x | -0.7% | -0.4% |
| `QoS0 / 100 / 8 KiB` | 1,136.1 | 1,144.8 | +0.8% | 1.04x | -0.2% | +0.8% |
| `QoS1 / 100 / 8 KiB` | 355.7 | 355.2 | -0.1% | 1.02x | +0.4% | +7.0% |

All 36 load runs had zero failed operations, missing deliveries, duplicate
deliveries and sequence regressions.

## Outcome

The experiment did not improve the target and was abandoned without merge.
The next experiment keeps the in-memory state changes and instead changes
when QoS 2 acknowledgements are submitted to the owning session shard.

## Raw Results

- `tencent-qos2-memory-ack-fast-path-20261229/`

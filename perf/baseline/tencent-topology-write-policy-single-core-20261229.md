# Tencent Single-Core Write Policy Validation

## Decision

The single-core threshold path does not reproduce the earlier `de3c7fc`
regression on the fail-fast cell: `QoS0 / 1 / 32 KiB` measured `-1.8%`
throughput and `1.000x` delivery p99, passing the gate.

The quick eight-cell matrix is not fully green. `QoS1 / 1 / 8 KiB` missed the
throughput gate by a boundary amount (`-5.0%`), and `QoS1 / 1 / 16 KiB` missed
the delivery-p99 gate (`1.091x`). The per-round values for both cells overlap,
so this result was classified as a boundary finding; the subsequent ten-round
confirmation and same-assembly A/A controls are recorded in
`tencent-topology-write-policy-single-core-r10-20261229.md`. On 2026-12-29 the
topology-aware policy was accepted under the throughput-priority tradeoff.

## Scope

- Baseline: `6a397e6` (original auto write policy / P0).
- Candidate: `8e5517f` (topology-aware write policy; production code is
  identical to `3f71f70`).
- Host: Tencent Cloud, Ubuntu 24.04.4 LTS, .NET 10.0.15, two vCPUs.
- CPU affinity: Broker CPU `0` (`taskset -c 0`, so the candidate uses its
  single-core 64 KiB threshold), load CPU `1` (`taskset -c 1`). Every captured
  broker `serve` process reported `Cpus_allowed_list: 0`; see
  `cpu-affinity.txt`.
- Workload: MQTT 5, one publisher, one subscriber, warmup `5 s`, measurement
  `20 s`, `3` rounds, `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Gate: throughput no worse than `-5%`, delivery-p99 ratio at most `1.05`, and
  zero failed operations, missing deliveries, duplicates or sequence
  regressions. RSS is recorded in the JSON but is not a gate for this round.

## Results

| Cell | Rounds | Baseline msg/s | Candidate msg/s | Throughput | Baseline p99 us | Candidate p99 us | p99 ratio | Gate |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `QoS0 / 1 / 8 KiB` | 3 | 28,539.6 | 29,863.2 | +4.6% | 2,343,190 | 2,122,299 | 0.906x | pass |
| `QoS0 / 1 / 16 KiB` | 3 | 21,985.8 | 20,975.1 | -4.6% | 2,856,335 | 2,252,201 | 0.788x | pass |
| `QoS0 / 1 / 32 KiB` | 3 | 13,124.8 | 12,885.2 | -1.8% | 3,481,857 | 3,481,857 | 1.000x | pass |
| `QoS0 / 1 / 64 KiB` | 3 | 8,762.8 | 8,999.0 | +2.7% | 3,481,857 | 3,216,697 | 0.924x | pass |
| `QoS1 / 1 / 8 KiB` | 3 | 8,371.0 | 7,951.5 | **-5.0%** | 504 | 524 | 1.040x | **fail** |
| `QoS1 / 1 / 16 KiB` | 3 | 7,626.9 | 7,292.1 | -4.4% | 540 | 589 | **1.091x** | **fail** |
| `QoS1 / 1 / 32 KiB` | 3 | 6,571.8 | 6,734.8 | +2.5% | 838 | 633 | 0.755x | pass |
| `QoS1 / 1 / 64 KiB` | 3 | 5,001.8 | 4,917.1 | -1.7% | 1,139 | 1,149 | 1.009x | pass |

All eight runs had zero failed operations, missing deliveries, duplicate
deliveries and sequence regressions. The two 64 KiB cells are controls: on both
single-core and baseline paths they use `SingleSpan`.

## Boundary Observations

- `QoS1 / 1 / 8 KiB`: baseline rounds `7,768 / 8,442 / 8,371` msg/s, median
  `8,371.0`; candidate rounds `7,951 / 8,265 / 7,828` msg/s, median `7,951.5`
  (`-5.01%`). Delivery p99 medians are `504 µs` and `524 µs` (`1.040x`).
- `QoS1 / 1 / 16 KiB`: baseline throughput rounds `7,266 / 7,707 / 7,627` msg/s,
  median `7,626.9`; candidate `7,168 / 7,542 / 7,292` msg/s, median `7,292.1`
  (`-4.39%`). Delivery p99 rounds are `782 / 540 / 518 µs` (median `540 µs`)
  versus `754 / 555 / 589 µs` (median `589 µs`, `1.091x`).
- The fail-fast `QoS0 / 1 / 32 KiB` cell is `-1.8%` throughput and `1.000x`
  p99, so the earlier `-10.4%` / `1.149x` result from `de3c7fc` was not
  reproduced in this single-core run.

## Outcome

The quick validation confirms that the single-core 64 KiB threshold path does
not reproduce the known `QoS0 / 1 / 32 KiB` regression. Six of eight cells are
green; the two QoS1 boundary cells were confirmed as real regressions and
accepted as documented exceptions under the throughput-priority tradeoff on
2026-12-29 (see the ten-round report).

## Raw Results

- `tencent-topology-write-policy-single-core-20261229/qos0-subs1-payload8192.json`
- `tencent-topology-write-policy-single-core-20261229/qos0-subs1-payload16384.json`
- `tencent-topology-write-policy-single-core-20261229/qos0-subs1-payload32768.json`
- `tencent-topology-write-policy-single-core-20261229/qos0-subs1-payload65536.json`
- `tencent-topology-write-policy-single-core-20261229/qos1-subs1-payload8192.json`
- `tencent-topology-write-policy-single-core-20261229/qos1-subs1-payload16384.json`
- `tencent-topology-write-policy-single-core-20261229/qos1-subs1-payload32768.json`
- `tencent-topology-write-policy-single-core-20261229/qos1-subs1-payload65536.json`
- `tencent-topology-write-policy-single-core-20261229/cpu-affinity.txt`

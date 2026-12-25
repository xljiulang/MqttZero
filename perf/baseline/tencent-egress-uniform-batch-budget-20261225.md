# Tencent Egress Uniform Batch Budget A/B

## Decision

The uniform egress batch budget candidate is accepted for the 2026-12-25
batch-budget change.

Candidate `220fec4` removes `MqttZeroEgressBatchPolicy`, uses the configured
`OutboundBatchBytes` (`512 KiB`) and `OutboundBatchMessages` (`128`) for every
QoS and payload size, removes the `500 us` batch-selection deadline, and
simplifies the PUBLISH write-mode selection.

All 20 planned cells pass the throughput and delivery-p99 gates with zero
failed operations, missing deliveries, duplicate deliveries or sequence
regressions. Eighteen cells pass on the original three rounds. The two
boundary cells that initially failed delivery p99, `QoS1 / 1 / 8 KiB` and
`QoS0 / 500 / 128 KiB`, pass on ten-round reruns.

RSS is recorded as diagnostic evidence but is not an acceptance gate for this
round.

## Change Attribution

The candidate combines three changes: removing the batch-selection deadline,
removing the size/fan-out batch policy, and simplifying the write-mode
selection.

- At low fanout (`1` subscriber), the baseline already uses the configured
  `512 KiB / 128` limits because it treats up to two active connections as low
  fanout. The improvements there, including `QoS0 / 1 / 8 KiB` at `+30.8%`
  throughput and `0.402x` delivery p99, come from removing the `500 us`
  deadline rather than from the batch policy change.
- At high fanout with payloads at or above `32 KiB`, the candidate permits
  larger batches than the baseline's shrunk policy. This is the main source of
  the `QoS0 / 100 / 32-128 KiB` throughput gains and p99 reductions, and it
  also explains the higher diagnostic working-set values noted below.
- QoS1 high-fanout cells remain close to neutral because the single publisher
  is acknowledged before the next publish and the larger batch limits are not
  fully exercised.

## Measurement

- Host: Tencent Cloud, 2 vCPU, 3.6 GiB, Ubuntu 24.04.4, .NET 10.0.15.
- CPU affinity: Broker CPU `0`, load process CPU `1`.
- Workload: MQTT 5, one publisher, warmup `5 s`, measurement `20 s`,
  `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Rounds: `3` per cell, except the two boundary cells confirmed with `10`
  rounds.
- Baseline: `e55d665`.
- Candidate: `220fec4`.
- Gate: candidate end-to-end throughput must not regress by more than `5%`,
  delivery p99 ratio must be at most `1.05`, and all integrity counters must be
  zero.

## Results

`p99` columns are median delivery p99 values in microseconds. `Ratio` is
candidate divided by baseline.

| Cell | Rounds | Baseline msg/s | Candidate msg/s | Throughput | Baseline p99 | Candidate p99 | p99 ratio | Gate |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| QoS0 / 1 / 128 KiB | 3 | 4743.3 | 5276.7 | +11.2% | 3,622,524 | 3,153,625 | 0.871x | pass |
| QoS0 / 1 / 32 KiB | 3 | 13415.2 | 14174.7 | +5.7% | 3,481,857 | 2,971,731 | 0.853x | pass |
| QoS0 / 1 / 64 KiB | 3 | 9351.3 | 9779.5 | +4.6% | 3,999,559 | 2,913,462 | 0.728x | pass |
| QoS0 / 1 / 8 KiB | 3 | 25311.5 | 33097.6 | +30.8% | 5,943,134 | 2,390,054 | 0.402x | pass |
| QoS0 / 100 / 128 KiB | 3 | 115.8 | 126.2 | +9.0% | 4,415,836 | 3,694,974 | 0.837x | pass |
| QoS0 / 100 / 32 KiB | 3 | 252.1 | 390.2 | +54.8% | 7,102,595 | 3,844,251 | 0.541x | pass |
| QoS0 / 100 / 64 KiB | 3 | 178.5 | 225.3 | +26.2% | 5,490,537 | 3,921,136 | 0.714x | pass |
| QoS0 / 100 / 8 KiB | 3 | 941.8 | 925.3 | -1.8% | 3,694,974 | 3,153,625 | 0.853x | pass |
| QoS0 / 500 / 128 KiB | 10 | 19.8 | 20.1 | +1.8% | 3,999,559 | 3,587,009 | 0.897x | pass |
| QoS0 / 500 / 64 KiB | 3 | 33.6 | 36.8 | +9.7% | 4,415,836 | 3,694,974 | 0.837x | pass |
| QoS1 / 1 / 128 KiB | 3 | 3468.0 | 3694.3 | +6.5% | 1,488 | 1,315 | 0.884x | pass |
| QoS1 / 1 / 32 KiB | 3 | 7000.6 | 7046.8 | +0.7% | 644 | 642 | 0.997x | pass |
| QoS1 / 1 / 64 KiB | 3 | 4616.3 | 5165.7 | +11.9% | 1,141 | 1,014 | 0.889x | pass |
| QoS1 / 1 / 8 KiB | 10 | 8521.1 | 8459.1 | -0.7% | 428 | 420 | 0.980x | pass |
| QoS1 / 100 / 128 KiB | 3 | 91.0 | 91.9 | +1.0% | 29,945 | 30,666 | 1.024x | pass |
| QoS1 / 100 / 32 KiB | 3 | 206.2 | 213.2 | +3.4% | 14,149 | 13,775 | 0.974x | pass |
| QoS1 / 100 / 64 KiB | 3 | 137.9 | 144.7 | +4.9% | 22,579 | 22,397 | 0.992x | pass |
| QoS1 / 100 / 8 KiB | 3 | 317.9 | 312.8 | -1.6% | 9,782 | 9,888 | 1.011x | pass |
| QoS1 / 500 / 128 KiB | 3 | 17.9 | 17.8 | -0.3% | 169,721 | 158,512 | 0.934x | pass |
| QoS1 / 500 / 64 KiB | 3 | 23.7 | 25.1 | +5.9% | 123,021 | 109,938 | 0.894x | pass |

## Boundary Confirmation

- `QoS1 / 1 / 8 KiB`: the initial three-round run measured delivery p99
  `1.088x` and failed the p99 gate. The ten-round rerun measured throughput
  `-0.7%` and delivery p99 `0.980x`, passing the gate.
- `QoS0 / 500 / 128 KiB`: the initial three-round run measured delivery p99
  `1.104x` and failed the p99 gate. The ten-round rerun measured throughput
  `+1.8%` and delivery p99 `0.897x`, passing the gate.

## Diagnostic RSS Observation

The benchmark process records broker peak working set per round. It is not
used as a gate here, but the candidate increases peak working set in several
high-fanout large-payload cells. The clearest median regressions are:

- `QoS0 / 500 / 64 KiB`: `446.4 -> 1071.6 MiB` (`2.40x`)
- `QoS0 / 100 / 64 KiB`: `244.2 -> 464.2 MiB` (`1.90x`)
- `QoS0 / 100 / 128 KiB`: `270.4 -> 408.7 MiB` (`1.51x`)
- `QoS0 / 100 / 32 KiB`: `171.7 -> 226.0 MiB` (`1.32x`)
- `QoS0 / 500 / 128 KiB` ten-round median: `715.4 -> 908.8 MiB` (`1.27x`)
- `QoS1 / 100 / 128 KiB`: `159.3 -> 185.8 MiB` (`1.17x`)

These values are retained for the next write-layout investigation and should
not be interpreted as an acceptance claim for memory.

## Raw Results

All final cell JSON files are under
`tencent-egress-uniform-batch-budget-20261225/`. The directory also retains
both failed three-round boundary attempts:

- `tencent-egress-uniform-batch-budget-20261225/qos0-subs500-payload131072.json`
  (three-round attempt; p99 gate failed)
- `tencent-egress-uniform-batch-budget-20261225/qos0-subs500-payload131072-r10.json`
- `tencent-egress-uniform-batch-budget-20261225/qos1-subs1-payload8192-r3-failed.json`
- `tencent-egress-uniform-batch-budget-20261225/qos1-subs1-payload8192-r10.json`

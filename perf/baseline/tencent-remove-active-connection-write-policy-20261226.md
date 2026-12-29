# Tencent Remove Active-Connection Write Policy A/B

## Decision

The narrow write-policy change that removed the `activeConnectionCount <= 2`
low-fanout condition is rejected and reverted.

The first two affected cells improved, but `QoS0 / 1 / 32 KiB` regressed
throughput by `10.4%` and delivery p99 by `14.9%`. The run stopped after that
quick-failure cell; the remaining six cells were not run.

The strategy commit `de3c7fc` was reverted by `e14b857`. The separately
committed linux-x64 package-lock entries (`d2338d0`) were retained.

## Scope

- Baseline: `d2338d0` (linux-x64 package-lock entries, original write policy).
- Candidate: `de3c7fc` (removed `activeConnectionCount <= 2` only).
- Host and workload: Tencent Cloud, 2 vCPU, Broker CPU `0`, load CPU `1`,
  MQTT 5, one publisher, warmup `5 s`, measurement `20 s`, `3` rounds,
  `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Gate: candidate end-to-end throughput must not regress by more than `5%`,
  delivery p99 ratio must be at most `1.05`, and all integrity counters must be
  zero. RSS is not a gate for this round.

## Results

`p99` columns are median delivery p99 values in microseconds. `Ratio` is
candidate divided by baseline.

| Cell | Baseline msg/s | Candidate msg/s | Throughput | Baseline p99 | Candidate p99 | p99 ratio | Gate |
|---|---:|---:|---:|---:|---:|---:|---|
| QoS0 / 1 / 8 KiB | 31426.1 | 31725.4 | +1.0% | 2,208,040 | 1,811,362 | 0.820x | pass |
| QoS0 / 1 / 16 KiB | 22368.0 | 22975.5 | +2.7% | 3,091,789 | 2,536,344 | 0.820x | pass |
| QoS0 / 1 / 32 KiB | 14578.4 | 13065.0 | -10.4% | 2,856,335 | 3,281,031 | 1.149x | fail |

All three runs had zero failed operations, missing deliveries, duplicate
deliveries and sequence regressions.

## Outcome

Removing the active-connection condition helped `8 KiB` and `16 KiB`
low-fanout cells, but did not generalize to `32 KiB`: the existing
`activeConnectionCount <= 2` path provides measurable protection for that
cell under the current workload. Per the accepted narrow-change plan,
thresholds or new connection-relative policies were not introduced; the whole
strategy change was reverted while keeping the lock-file commit.

## Raw Results

- `tencent-remove-active-connection-write-policy-20261226/qos0-subs1-payload8192.json`
- `tencent-remove-active-connection-write-policy-20261226/qos0-subs1-payload16384.json`
- `tencent-remove-active-connection-write-policy-20261226/qos0-subs1-payload32768.json`

# Tencent Single-Core Write Policy Ten-Round Confirmation

## Decision

The ten-round confirmation rejects the single-core topology-aware write path.
Both boundary cells failed the delivery-p99 gate in ten-round candidate/base
runs, while both same-assembly A/A controls passed. This is classified as a
real regression, not measurement noise. The branch is not merged.

## Scope

- Baseline: `6a397e6` (P0 original write policy).
- Candidate: `8e5517f` (topology-aware write policy; the current branch's
  `3b1ced6` only adds the previous validation report).
- Host: Tencent Cloud, Ubuntu 24.04.4 LTS, .NET 10.0.15, two vCPUs.
- CPU affinity: Broker CPU `0` (`taskset -c 0`, so `Environment.ProcessorCount`
  is 1 and the candidate uses its single-core 64 KiB threshold), load CPU `1`.
  Every captured broker `serve` process reported `Cpus_allowed_list: 0`; see
  `cpu-affinity.txt`.
- Workload: MQTT 5, one publisher, one subscriber, warmup `5 s`, measurement
  `20 s`, `10` rounds, `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Gate: throughput no worse than `-5%`, delivery-p99 ratio at most `1.05`, and
  zero failed operations, missing deliveries, duplicate deliveries or sequence
  regressions. RSS is recorded in the JSON but is not a gate for this round.

## Results

### Candidate versus baseline (10 rounds)

| Cell | Baseline msg/s | Candidate msg/s | Throughput | Baseline p99 us | Candidate p99 us | p99 ratio | Gate |
|---|---:|---:|---:|---:|---:|---:|---|
| `QoS1 / 1 / 8 KiB` | 7,941.6 | 7,809.6 | -1.7% | 508 | 567 | **1.116x** | **fail** |
| `QoS1 / 1 / 16 KiB` | 7,488.5 | 7,290.0 | -2.7% | 602 | 666 | **1.105x** | **fail** |

All ten-round runs had zero failed operations, missing deliveries, duplicate
deliveries and sequence regressions.

### Same-assembly A/A control (10 rounds)

| Cell | A/A baseline msg/s | A/A candidate msg/s | Throughput | A/A p99 ratio | Gate |
|---|---:|---:|---:|---:|---|
| `QoS1 / 1 / 8 KiB` | 7,788.4 | 7,712.9 | -1.0% | 0.991x | pass |
| `QoS1 / 1 / 16 KiB` | 7,436.7 | 7,295.5 | -1.9% | 0.957x | pass |

The A/A controls stay inside the 5% gate, so the ten-round p99 regressions in
the candidate/baseline comparison are reproducible on this host rather than
noise.

## Outcome

The single-core topology-aware write policy does not reproduce the earlier
`QoS0 / 1 / 32 KiB` regression, but it introduces a reproducible delivery-p99
regression on `QoS1 / 1 / 8 KiB` (`1.116x`) and `QoS1 / 1 / 16 KiB` (`1.105x`).
The branch must not be merged as-is. No code was changed and no threshold was
tuned in this round; the next step is the planned replacement of the
`ProcessorCount`-based threshold (or a unified threshold) followed by
single-core and multi-core revalidation.

## Raw Results

- `tencent-topology-write-policy-single-core-r10-20261229/qos1-subs1-payload8192-r10.json`
- `tencent-topology-write-policy-single-core-r10-20261229/qos1-subs1-payload16384-r10.json`
- `tencent-topology-write-policy-single-core-r10-20261229/qos1-subs1-payload8192-r10-aa.json`
- `tencent-topology-write-policy-single-core-r10-20261229/qos1-subs1-payload16384-r10-aa.json`
- `tencent-topology-write-policy-single-core-r10-20261229/cpu-affinity.txt`

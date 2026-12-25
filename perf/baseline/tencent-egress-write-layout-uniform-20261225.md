# Tencent Egress Write Layout Uniform A/B

## Decision

The uniform PUBLISH write-layout change is rejected and reverted.

Both quick-failure cells failed the throughput and delivery-p99 gates in the
initial fixed-path attempt and again after the planned empty-property
`HeaderThenPayload` fallback. The full matrix was not run. The write-layout
commits `0ff9e45` and `cb864e2` were reverted by `d3e9974`; the uniform batch
budget changes remain.

## Scope

- Baseline: `0e6ed62` (uniform batch budget, before write-layout changes).
- First candidate: `0ff9e45` (fixed `SingleSpan` attempt with segmented
  fallback).
- Second candidate: `cb864e2` (same path with empty-property
  `HeaderThenPayload` fallback).
- Host and workload: Tencent Cloud, 2 vCPU, Broker CPU `0`, load CPU `1`,
  MQTT 5, one publisher, warmup `5 s`, measurement `20 s`, `3` rounds,
  `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Gate: candidate end-to-end throughput must not regress by more than `5%`,
  delivery p99 ratio must be at most `1.05`, and all integrity counters must be
  zero. RSS is not a gate for this round.

## Quick-Fail Results

| Attempt | Cell | Baseline msg/s | Candidate msg/s | Throughput | Baseline p99 | Candidate p99 | p99 ratio | Gate |
|---|---|---:|---:|---:|---:|---:|---:|---|
| First path | QoS0 / 100 / 8 KiB | 1000.1 | 717.6 | -28.2% | 3,091,789 | 4,415,836 | 1.428x | fail |
| First path | QoS0 / 100 / 16 KiB | 672.9 | 415.0 | -38.3% | 3,281,031 | 4,779,843 | 1.457x | fail |
| Empty-property fallback | QoS0 / 100 / 8 KiB | 982.6 | 702.8 | -28.5% | 3,153,625 | 4,244,364 | 1.346x | fail |
| Empty-property fallback | QoS0 / 100 / 16 KiB | 661.1 | 419.7 | -36.5% | 3,091,789 | 4,686,120 | 1.516x | fail |

All four runs had zero failed operations, missing deliveries, duplicate
deliveries and sequence regressions.

## Outcome

The empty-property fallback did not recover either quick-failure cell. The
consistent regression in both attempts shows that forcing the whole-packet
contiguous-span attempt for small high-fanout publishes is the wrong path, not
the fallback encoder. Per the approved plan, thresholds and active-connection
selection were not reintroduced; the entire write-layout change was reverted
while retaining the accepted uniform batch budget.

## Raw Results

- `tencent-egress-write-layout-uniform-20261225/attempt1-qos0-subs100-payload8192.json`
- `tencent-egress-write-layout-uniform-20261225/attempt1-qos0-subs100-payload16384.json`
- `tencent-egress-write-layout-uniform-20261225/attempt2-qos0-subs100-payload8192.json`
- `tencent-egress-write-layout-uniform-20261225/attempt2-qos0-subs100-payload16384.json`

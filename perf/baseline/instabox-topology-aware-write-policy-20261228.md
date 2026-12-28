# Instabox Topology-Aware Write Policy Validation

## Decision

The topology-aware candidate (`P_top`) is rejected for production. All eight
Instabox cells improved or held throughput and had zero integrity failures,
but two high-fanout 32-KiB QoS0 cells exceeded the 5% delivery-p99 regression
gate.

`master` remains unchanged.

## Scope

- Baseline: `6a397e6` (current auto P0 policy).
- Candidate: `3f71f70` (P_top: available Broker cores select the SingleSpan
  payload threshold; `16 KiB` on multicore, `64 KiB` on single-core).
- Host topology: Instabox 4 vCPU, Broker CPU `0-1`, load CPU `2-3`,
  `EventLoopShards=2`, `IOQueueCount=2`.
- MQTT 5, one publisher, warmup `5 s`, measurement `20 s`, `5` rounds,
  `MaxPending=1024`, `MaxPendingBytes=64 MiB`, `drain-timeout=180 s`.
- Gate: throughput regression no more than `5%`, delivery p99 ratio no more
  than `1.05`, and all integrity counters zero.

## Results

Values are candidate end-to-end throughput change and delivery-p99 ratio
versus P0.

| Cell | Throughput | p99 ratio | Gate |
|---|---:|---:|---|
| QoS0 / f1 / 8 KiB | +7.5% | 0.82x | pass |
| QoS0 / f1 / 32 KiB | +11.0% | 0.55x | pass |
| QoS0 / f16 / 16 KiB | +0.5% | 0.94x | pass |
| QoS0 / f16 / 32 KiB | +20.2% | 1.27x | fail |
| QoS0 / f100 / 16 KiB | +6.0% | 1.02x | pass |
| QoS0 / f100 / 32 KiB | +17.0% | 1.04x | pass |
| QoS0 / f500 / 32 KiB | +9.3% | 1.13x | fail |
| QoS1 / f500 / 32 KiB | +7.5% | 0.97x | pass |

All cells had zero failed operations, missing deliveries, duplicate
deliveries and sequence regressions.

## Outcome

The core-count policy improved throughput, including the high-fanout cells,
but the p99 tail regression on `QoS0 / f16 / 32 KiB` and
`QoS0 / f500 / 32 KiB` violates the production gate. The candidate does not
proceed to Tencent single-core regression validation or production merge.

## Raw Results

- `instabox-topology-aware-write-policy-20261228/q0-f1-p8192.json`
- `instabox-topology-aware-write-policy-20261228/q0-f1-p32768.json`
- `instabox-topology-aware-write-policy-20261228/q0-f16-p16384.json`
- `instabox-topology-aware-write-policy-20261228/q0-f16-p32768.json`
- `instabox-topology-aware-write-policy-20261228/q0-f100-p16384.json`
- `instabox-topology-aware-write-policy-20261228/q0-f100-p32768.json`
- `instabox-topology-aware-write-policy-20261228/q0-f500-p32768.json`
- `instabox-topology-aware-write-policy-20261228/q1-f500-p32768.json`

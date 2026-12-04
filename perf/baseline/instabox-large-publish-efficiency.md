# Instabox Large-Publish CPU Optimization Result

## Decision

The A/A stability gate failed twice. The measurement cannot resolve the
planned `3%` CPU improvement, so neither production candidate was measured
with A/B or retained.

- Baseline: `master@4d979d9`
- Measurement support: `444cb11`
- Diagnostic timing candidate: `7402167`, reverted by `a768634`
- Large-publish header candidate: `7c1d2a3`, reverted by `a768634`
- Fixed-rate documentation: `0240dab`

The final branch retains the fixed-rate benchmark option, its tests, and this
negative result. It contains no unverified Broker optimization.

## Environment And Profile

- Instabox, AMD EPYC, 4 vCPU, 8 GB, Debian GNU/Linux 13
- .NET runtime `10.0.15`; eMQTT-Bench `0.6.4`
- MQTT 5, QoS 1, one publisher, 100 subscribers, 64 KiB Payload
- 20 msg/s, 25 second warmup, 30 second measurement
- `MaxPending=1024`, no Broker diagnostics or CPU trace
- Broker CPU is taken from the measurement phase only

The run-cell host profile used `hostId=instabox-4vcpu` and the host's soft
open-file limit of `1024`.

## A/A Results

All 12 runs completed with the expected `60,000` deliveries and latency
coverage above the validity threshold.

### First Six Runs

| Run | Delivery/s | CPU ms / 1000 deliveries | Delivery p99 (ms) |
|---:|---:|---:|---:|
| 1 | 1,950.95 | 56.000 | 14 |
| 2 | 1,983.18 | 57.667 | 16 |
| 3 | 1,982.18 | 53.667 | 14 |
| 4 | 1,980.12 | 59.333 | 17 |
| 5 | 1,981.85 | 59.500 | 16 |
| 6 | 1,981.57 | 56.667 | 15 |

| Pair | Throughput difference | CPU difference | p99 difference |
|---|---:|---:|---:|
| 1 / 2 | 1.64% | 2.93% | 13.33% (2 ms) |
| 3 / 4 | 0.10% | 10.03% | 19.35% (3 ms) |
| 5 / 6 | 0.01% | 4.88% | 6.45% (1 ms) |

### Full Revalidation

| Run | Delivery/s | CPU ms / 1000 deliveries | Delivery p99 (ms) |
|---:|---:|---:|---:|
| 1 | 1,966.71 | 60.000 | 18 |
| 2 | 1,965.20 | 57.167 | 16 |
| 3 | 1,968.18 | 58.000 | 16 |
| 4 | 1,965.09 | 61.000 | 16 |
| 5 | 1,965.37 | 61.833 | 15 |
| 6 | 1,983.08 | 57.500 | 15 |

| Pair | Throughput difference | CPU difference | p99 difference |
|---|---:|---:|---:|
| 1 / 2 | 0.08% | 4.84% | 11.76% (2 ms) |
| 3 / 4 | 0.16% | 5.04% | 0% |
| 5 / 6 | 0.90% | 7.26% | 0% |

The throughput is stable and all delivery completeness checks pass. The
per-1000-delivery CPU percentage still spans `4.84%` to `7.26%` in the
revalidation even with the same assembly. eMQTT-Bench reports p99 in whole
milliseconds, so a `1–3 ms` difference also produces a large relative change
at a `14–18 ms` p99.

## Candidate Protocol

Two candidates were implemented and locally tested before A/A completed:

1. Avoid diagnostic-only `Stopwatch` reads when fanout and egress diagnostics
   are disabled.
2. Pre-encode large PUBLISH headers into the pooled packet writer while keeping
   Payload writes fragmented through Kestrel-selected spans.

The header tests covered V3.1.1 and V5, QoS 0/1/2, properties, segmented
Payload, and `65,535`, `65,536`, and `131,072` byte Payloads. Allocation checks
passed after warmup. These tests prove correctness only; they do not prove an
end-to-end performance improvement.

Because the A/A signal is larger than the `3%` target, running candidate A/B
would produce an uninterpretable result. Both candidates were reverted without
an A/B claim. CPU trace was not run after the stability gate failed.

## Reproduce

The reusable Raw benchmark option is:

```text
load --publish-interval-ms <milliseconds>
```

Documentation is in `docs/performance/ab-harness.md`.

Compact local result archive:

```text
artifacts/emqtt-bench/large-publish-efficiency-20261205/results-summary.tgz
```

SHA256:

```text
f93bd4684da63a60c2f8463aa0b5943a68f651d5a9ae3bc88e91dd2d71600c16
```

Remote root:

```text
/data/workspace/mqttzero-bench/large-publish-efficiency-20261205/
```

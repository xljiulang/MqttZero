# Instabox Large-Publish Follow-Up

## Decision

The large-publish contiguous-span candidate passes the target A/B on Instabox
for QoS 0 and QoS 1. It is retained on `fix/three-broker-followup`.

TouchSocket now sets `NoDelay=true` and `PublishConcurrency=1` explicitly.
The NoDelay fix is retained as a benchmark-fairness correction, but it did not
remove TouchSocket's high p99 tail in the validation cell.

## Baseline And Candidate

- Baseline: `master@d7f5e73`
- Candidate: `4f166b9 perf: write large publishes through one pipe span`
- Instabox, AMD EPYC, 4 vCPU
- MQTT 5, 2 publishers, 100 subscribers, 64 KiB Payload
- 5 second warmup, 20 second measurement, 3 alternating rounds
- `MaxPending=1024`, `MaxPendingBytes=64 MiB`
- No Broker diagnostics or CPU trace during A/B

The candidate only changes the single-message large-PUBLISH write path:
request one contiguous `PipeWriter` span and copy the encoded header and
Payload into it once. Batch limits, Flush ownership, MaximumPacketSize,
message ordering and all non-large paths remain unchanged.

## QoS 0 Result

| Metric | Baseline median | Candidate median | Candidate / baseline |
|---|---:|---:|---:|
| End-to-end throughput | 212.68 msg/s | 302.02 msg/s | 1.420x |
| Publish p99 | 6,394 us | 4,809 us | 0.752x |
| Delivery p99 | 170,780 us | 97,990 us | 0.574x |
| CPU / 1000 deliveries | 42.31 ms | 25.46 ms | 0.602x |
| Peak RSS | 114.49 MB | 109.98 MB | 0.961x |

## QoS 1 Result

| Metric | Baseline median | Candidate median | Candidate / baseline |
|---|---:|---:|---:|
| End-to-end throughput | 173.92 msg/s | 199.30 msg/s | 1.146x |
| Publish p99 | 79,411 us | 77,516 us | 0.976x |
| Delivery p99 | 80,917 us | 77,760 us | 0.961x |
| CPU / 1000 deliveries | 53.34 ms | 40.71 ms | 0.763x |
| Peak RSS | 110.57 MB | 105.93 MB | 0.958x |

Every candidate round improved throughput and CPU over the paired baseline.
All runs completed with zero failures, missing, duplicate and unsequenced
deliveries.

## TouchSocket NoDelay Validation

`TouchSocketBrokerHost` now builds its service configuration through a tested
factory that sets `NoDelay=true`. The existing `PublishConcurrency=1` is
unchanged and remains part of the comparison profile.

The `QoS1 / 1 subscriber / 8 KiB` validation did not reproduce the earlier
improvement claim: p50 improved from `52` to `50 us` and p95 from `6,182` to
`4,984 us`, but p99 remained about `78 ms` for both baseline and candidate.
The NoDelay correction is therefore retained, while the 78 ms tail remains
unexplained and must not be attributed to MQTTZero.

## Raw Data

Remote root:

```text
/data/workspace/mqttzero-bench/raw-matrix/three-broker-p12-formal-20261205/
```

- `results/p2-q0-s100-p65536`: original full matrix evidence
- `results/p2-q1-s100-p65536`: original full matrix evidence
- `results-followup/q0`: candidate A/B
- `results-followup/q1`: candidate A/B
- `results-followup/touch-no-delay`: NoDelay validation
- `summary.md`, `summary.json`: original 18-cell three-Broker matrix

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

## Protection A/B

Two additional three-round cells were run before closing the branch:

| Cell | Throughput ratio | Publish p99 ratio | Delivery p99 ratio | CPU/1000 ratio | RSS ratio |
|---|---:|---:|---:|---:|---:|
| `P2 / QoS2 / 100 / 64 KiB` | 1.087x | 0.980x | 0.982x | 0.852x | 0.988x |
| `P1 / QoS0 / 100 / 64 KiB` | 1.298x | 0.833x | 0.832x | 0.671x | 0.955x |

The QoS2 protection cell also completed with zero failures, missing,
duplicates, sequence regressions and unsequenced deliveries. This confirms
that the contiguous-span path does not interfere with QoS2 Inflight or Flush
ownership. The single-publisher cell confirms the gain is not specific to the
two-publisher topology.

## TouchSocket NoDelay Validation

`TouchSocketBrokerHost` now builds its service configuration through a tested
factory that sets `NoDelay=true`. The existing `PublishConcurrency=1` is
unchanged and remains part of the comparison profile.

The `QoS1 / 1 subscriber / 8 KiB` validation did not reproduce the earlier
improvement claim: p50 improved from `52` to `50 us` and p95 from `6,182` to
`4,984 us`, but p99 remained about `78 ms` for both baseline and candidate.
The NoDelay correction is therefore retained, while the 78 ms tail remains
unexplained and must not be attributed to MQTTZero.

## QoS2 Small-Packet Retest

The original `2 Publisher / QoS2 / 100 subscribers / 32 B` cell reported a
`0.586x` MQTTZero/MQTTnet throughput ratio. The raw rounds showed a host-wide
tail event: MQTTZero had p99 spikes in two rounds and MQTTnet had one, while
another TouchSocket round also jumped. The ratio was not a stable Broker
property.

The cell was rerun with three brokers, three rounds and the corrected
TouchSocket configuration:

| Metric | MQTTnet | MQTTZero | MQTTZero / MQTTnet |
|---|---:|---:|---:|
| Throughput | 229.44 msg/s | 258.15 msg/s | 1.125x |
| Publish p99 | 76.18 ms | 76.21 ms | 1.000x |
| Delivery p50 | 1.006 ms | 0.811 ms | 0.806x |
| Delivery p95 | 3.379 ms | 2.625 ms | 0.777x |
| Delivery p99 | 73.24 ms | 72.75 ms | 0.993x |

All nine Broker runs completed with zero failed, missing, duplicate or
unsequenced deliveries. The previous `0.586x` is therefore rejected as a
nonreproducible cell result, not retained as evidence of a MQTTZero
regression.

TouchSocket still showed high delivery latency in this profile:

| Metric | TouchSocket | TouchSocket / MQTTnet |
|---|---:|---:|
| Throughput | 208.65 msg/s | 0.909x |
| Delivery p50 | 20.849 ms | 20.725x |
| Delivery p95 | 95.748 ms | 28.336x |
| Delivery p99 | 104.694 ms | 1.429x |

This confirms that TouchSocket's QoS2 tail is separate from the MQTTZero
anomaly and requires its own follow-up.

## Raw Data

Remote root:

```text
/data/workspace/mqttzero-bench/raw-matrix/three-broker-p12-formal-20261205/
```

- `results/p2-q0-s100-p65536`: original full matrix evidence
- `results/p2-q1-s100-p65536`: original full matrix evidence
- `results-followup/q0`: candidate A/B
- `results-followup/q1`: candidate A/B
- `results-followup/q2-p2`: QoS2 target protection A/B
- `results-followup/q0-p1`: single-publisher protection A/B
- `results-followup/touch-no-delay`: NoDelay validation
- `retest-p2-q2-32`: three-Broker QoS2 small-packet retest
- `summary.md`, `summary.json`: original 18-cell three-Broker matrix

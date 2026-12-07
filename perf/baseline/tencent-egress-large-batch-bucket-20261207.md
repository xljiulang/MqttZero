# Tencent Egress Length-Based Large Batch Bucket

## Decision

The fixed 256-KiB QoS0 large-message batch limit is replaced by a derived
budget:

```text
roundUpToPowerOfTwo(encodedLength * 2)
clamped to 128 KiB..512 KiB
```

This keeps the existing two-message cap while allowing:

- 64 KiB payload -> 256 KiB batch budget;
- 128 KiB payload -> 512 KiB batch budget;
- messages requiring more than 512 KiB -> one message per batch.

QoS1 continues to use the master 128-KiB single-message path.

The 128-KiB `QoS0 / 100` candidate improved throughput by `5.1%`, reduced
delivery p99 by `5.8%`, held CPU neutral and used substantially less peak RSS.
The candidate is retained.

## Repeated 36-Byte Cliff

The 128-KiB payload measured `131,090` encoded bytes:

```text
two packets = 262,180 bytes
old budget  = 262,144 bytes
excess      =      36 bytes
```

Diagnostics on the fixed-256-KiB base confirmed:

- `EgressBatchP50/P95/P99Messages = 1 / 1 / 1`;
- 137,200 deliveries produced 137,200 batches and 137,199 asynchronous Flushes;
- `MaxEncodedBytesAwaitingFlush = 13,109,000`, exactly
  `100 * 131,090`.

The same discontinuity that affected 64 KiB therefore existed at 128 KiB, but
the larger packet amortized Flush overhead enough to avoid the severe old
64-KiB regression.

## MQTTZero Versus MQTTnet At 128 KiB

Current `master@5235dbe`, `QoS0 / 100 / 128-KiB payload`, three rounds:

| Metric | MQTTZero | MQTTnet | Ratio |
|---|---:|---:|---:|
| Throughput | 132.02 msg/s | 129.39 msg/s | `1.020x` |
| CPU / 1000 deliveries | 73.30 ms | 73.67 ms | `0.995x` |
| Delivery p99 | 91,473 us | 85,779 us | `1.066x` |
| Peak RSS | 106.3 MiB | 129.5 MiB | `0.821x` |

All runs had zero failures, missing deliveries, duplicates and sequence
regressions.

## Candidate A/B

Baseline: `master@5235dbe`.
Candidate: `2a1d888`.
Tencent Cloud, five rounds, 5-second warmup and 20-second measurement.

| Metric | Baseline | Candidate | Ratio |
|---|---:|---:|---:|
| Throughput | 111.00 msg/s | 116.64 msg/s | `1.051x` |
| Broker CPU | 25,310 ms | 25,360 ms | `1.002x` |
| Delivery p99 | 4,594,236 us | 4,329,251 us | `0.942x` |
| Peak RSS | 326.9 MiB | 263.0 MiB | `0.805x` |

The benchmark gate reported zero failures, missing deliveries, duplicates and
sequence regressions. The default ten-percent A/B target remained false
because this is a bounded follow-up optimization, but the candidate clears the
three-percent retention threshold with improved p99, CPU and RSS.

## Raw Results

- `tencent-egress-large-batch-bucket-20261207/target-q0-s100-p128k.json`
- `tencent-egress-large-batch-bucket-20261207/mqttzero-vs-mqttnet-summary.json`
- `tencent-egress-large-batch-bucket-20261207/mqttzero-vs-mqttnet-summary.md`
- `tencent-egress-large-batch-bucket-20261207/publish-128k-diagnostics.tgz`

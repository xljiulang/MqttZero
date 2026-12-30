# Tencent QoS 2 Attribution

## Finding

The diagnostic evidence attributes the QoS 2 gap primarily to fixed work around
the two acknowledgement exchanges, not to payload encoding or broker write
batching. QoS 2 requires PUBLISH/PUBREC and PUBREL/PUBCOMP for every outbound
delivery. On a high-fanout publish this cost is paid independently for every
subscriber connection.

Three observations support that conclusion:

- `QoS2 / 1 / 32 B` has an unchanged publish write time and subscriber
  turnaround, but MQTTZero's first acknowledgement wait is `13 us` longer than
  MQTTnet's (`66 us` versus `53 us`). This is a repeated `1.19x` first-half
  round-trip difference.
- The egress data batch averaged exactly one message in every cell and every
  repetition, including 100-subscriber fanout. The normal multi-message batch
  path therefore cannot amortize QoS 2 handshakes.
- The CPU trace has no dominant MQTTZero method. Socket send and distributed
  runtime/ThreadPool work are visible, while individual broker methods are
  below one percent exclusive. The cost is spread across per-packet work and
  async scheduling rather than concentrated in one encoder or state operation.

The clean cross-Broker matrix remains the performance authority. Diagnostic
timing overhead changed the diagnostic throughput ordering in some cells; for
example, `QoS2 / 100 / 32 B` moved from approximately parity in the clean
matrix to a large apparent MQTTZero win here. Diagnostic throughput must not
be substituted for the clean result.

## Method

- MQTTZero commit: `12af722`; MQTTnet `5.2.0.1603`.
- Host: Tencent Cloud Ubuntu Linux, kernel `6.8.0-138-generic`, two vCPUs,
  .NET SDK `10.0.115`.
- Matrix: QoS 2, `1` or `100` subscribers, `32 B`, `8 KiB` or `64 KiB`
  payload, MQTT 5, one publisher.
- Parameters: three repetitions, five-second warmup, twenty-second
  measurement, `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Process placement: the runner selected Broker CPU `0` and load CPU `1`.
- Diagnostics: raw client QoS 2 timing, MQTTZero broker diagnostics and a
  five-second fanout probe were enabled together.
- CPU trace: one additional MQTTZero-only `QoS2 / 100 / 8 KiB` run used
  `dotnet-sampled-thread-time`. The initial thirty-second collection outlived
  the Broker process and produced an unreadable truncated trace; the retained
  twenty-second collection completed and was reported successfully. The trace
  is attribution evidence only, not a timing benchmark.

## Client Half-Round-Trip Timing

`Total` measures the publisher call through receipt of PUBREC, before PUBREL
and PUBCOMP. `Ack wait` is the portion after the PUBLISH write. `Turnaround`
is the subscriber's elapsed time from reading PUBLISH to writing PUBREC.
Values are medians across three repetitions, in microseconds.

| Cell | Total MZ / MQTTnet | Total ratio and round range | Ack wait MZ / Net | Turnaround MZ / Net |
|---|---:|---:|---:|---:|
| `QoS2 / 1 / 32 B` | 87 / 73 | **1.19x** (1.18x-1.19x) | 66 / 53 | 19 / 19 |
| `QoS2 / 1 / 8 KiB` | 121 / 112 | 1.08x (1.05x-1.10x) | 77 / 67 | 19 / 21 |
| `QoS2 / 1 / 64 KiB` | 182 / 194 | 0.94x (0.93x-0.94x) | 108 / 121 | 21 / 21 |
| `QoS2 / 100 / 32 B` | 2,258 / 2,782 | 0.81x (0.76x-0.97x) | 2,227 / 2,735 | 15 / 17 |
| `QoS2 / 100 / 8 KiB` | 2,602 / 2,569 | 1.01x (0.87x-1.12x) | 2,550 / 2,520 | 16 / 16 |
| `QoS2 / 100 / 64 KiB` | 4,083 / 4,097 | 1.00x (0.99x-1.00x) | 3,940 / 3,984 | 17 / 17 |

The single-subscriber 32-byte result is stable and localized: lock wait and
payload write match MQTTnet, subscriber turnaround matches, and the gap appears
in the acknowledgement wait. The 8-KiB gap narrows, while the 64-KiB result
reverses. For 100 subscribers the first-half ratios are not consistent enough
to explain the complete clean-matrix gap by themselves; the second half must
also be considered.

## MQTTZero Broker Segments

Values are medians across three repetitions in microseconds. Each segment
shows `P50 (P95)`. These are observation timestamps, not additive exclusive CPU
measurements; queueing can appear in more than one interval.

| Cell | Inbound PUBLISH to PUBREC | Outbound PUBLISH to PUBREC | PUBREC to PUBCOMP | Inflight to PUBCOMP |
|---|---:|---:|---:|---:|
| `QoS2 / 1 / 32 B` | 5 (17) | 85 (164) | 84 (164) | 169 (319) |
| `QoS2 / 1 / 8 KiB` | 5 (19) | 99 (184) | 90 (192) | 189 (367) |
| `QoS2 / 1 / 64 KiB` | 5 (18) | 146 (276) | 115 (248) | 262 (506) |
| `QoS2 / 100 / 32 B` | 16 (90) | 2,481 (5,586) | 2,079 (5,064) | 4,569 (9,919) |
| `QoS2 / 100 / 8 KiB` | 21 (91) | 2,844 (6,137) | 2,164 (5,540) | 5,038 (10,906) |
| `QoS2 / 100 / 64 KiB` | 30 (111) | 6,331 (12,419) | 3,585 (10,906) | 10,443 (20,886) |

The inbound broker segment is a small fraction of the exchange. The second
half, PUBREC to PUBCOMP, is nearly as large as PUBLISH to PUBREC in every
cell. Both halves must therefore be treated as part of the QoS 2 cost; the
early-delivery optimization has removed waiting for PUBREL before delivery,
but it does not remove the acknowledgement exchange itself.

The acknowledgement shard waits also grow with fanout:

| Cell | PUBREC P50 / P95 | PUBREL P50 / P95 | PUBCOMP P50 / P95 |
|---|---:|---:|---:|
| `QoS2 / 1 / 32 B` | 3 / 12 | 3 / 9 | 3 / 12 |
| `QoS2 / 1 / 8 KiB` | 3 / 10 | 3 / 10 | 5 / 14 |
| `QoS2 / 1 / 64 KiB` | 3 / 13 | 3 / 9 | 5 / 18 |
| `QoS2 / 100 / 32 B` | 67 / 651 | 43 / 388 | 52 / 424 |
| `QoS2 / 100 / 8 KiB` | 70 / 659 | 45 / 430 | 52 / 417 |
| `QoS2 / 100 / 64 KiB` | 95 / 1,157 | 71 / 1,147 | 70 / 855 |

The high-fanout P95 waits are hundreds of microseconds. They are not the whole
round trip, but they provide a credible contention path because every
delivery carries multiple control packets that must return to the owning
session shard.

Control-frame writing and acknowledgement-core work are individually small:
median average control-write work was `1.3-2.1 us` per frame and
acknowledgement-core work was `1.1-1.9 us` per acknowledgement. The problem is
their multiplicity, together with runtime scheduling and socket send work,
across hundreds of thousands of QoS 2 frames.

## CPU Trace

The successful MQTTZero-only sample recorded no single broker method as a
dominant exclusive hotspot. Notable sampled entries included:

- socket send: `3.76%` inclusive and `2.99%` exclusive;
- egress scheduler drain: `0.79%` inclusive;
- pending-message drain: `0.49%` inclusive;
- connection read/write and codec methods: each approximately `1%` inclusive
  or less;
- ThreadPool dispatch and runtime execution-context work were visible, but
  include waits and cannot be presented as CPU attribution by themselves.

The sampled trace is consistent with many small per-packet costs rather than a
single expensive method. Full top-50 output and collection logs are retained
with this report; the binary trace remains in the local artifact directory.

## Next Optimization Direction

The next code experiment should target the in-memory, same-shard QoS 2
acknowledgement path for PUBREC and PUBCOMP:

- avoid extra scheduling and async continuation hops when the connection and
  session already belong to the handling shard;
- test whether disabled-store save/delete calls can be bypassed without
  changing state transitions, retransmission behavior or ordering;
- keep the control handshake intact and retain cross-shard handling for
  sessions whose ownership differs.

The evidence does not support changing payload encoding, the 512-KiB/128-message
egress budget, or control-frame batching first. Any such candidate requires a
clean A/B with QoS 0 and QoS 1 protection cells.

## Raw Results

- `tencent-qos2-attribution-20261229/summary.json`
- `tencent-qos2-attribution-20261229/campaign.json`
- `tencent-qos2-attribution-20261229/results/` — per-run load JSON and Broker
  diagnostics logs
- `tencent-qos2-attribution-20261229/cpu-trace/broker-cpu-trace-top50.txt`
- `tencent-qos2-attribution-20261229/cpu-trace/load.json`
- `tencent-qos2-attribution-20261229/cpu-trace/broker.log`

The in-memory and CPU-trace runs had zero failed operations, missing
deliveries, duplicate deliveries or sequence regressions. Persistent stores
were not enabled, so persistence cost is outside this attribution.

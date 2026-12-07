# Instabox PUBLISH Writer Ordering Analysis

## Conclusion

The investigation did not identify a code path through which the S single-span
writer directly reorders QoS 0 messages. The anomaly remains a real blocker
because it appeared twice, but it is rare and did not reproduce after adding
deterministic Payload validation.

Merged into `master` on 2026-12-07 on the maintainer's decision while the
anomaly stays open: the MQTT 5 high-fanout writer is unchanged from `master`
and the ordinal diagnostics remain available for the next recurrence. This
document is not proof that the anomaly was explained.

## Observed Anomalies

Two candidate runs reported a short contiguous regression followed by a
duplicate:

```text
QoS 0; 100 subscribers; 32 KiB
subscriber 60: 4524, 4518, 4519, 4520, 4521, 4522, 4523, 4524

QoS 0; 100 subscribers; 8 KiB
subscriber 23: 45048, 45046, 45047, 45048
```

No message was missing or unsequenced in either sample.

## Traced Data Flow

The QoS 0 path is:

```text
connection read loop
    -> QoS 0 direct route or deferred publisher-shard route
    -> target-shard Fanout Scheduler
    -> session PendingMessages
    -> SessionEgress single-actor batch selection
    -> connection write gate
    -> Kestrel PipeWriter
    -> subscriber TCP stream
```

The S branch changes the last MQTT encoding part of this chain:

- Header is encoded into the connection scratch writer.
- One `GetSpan(EncodedLength)` is requested.
- Header and Payload are copied in source order.
- One `Advance` is issued.

It does not change Fanout scheduling, session queues, dequeuing order, the
connection write gate or subscriber-side parsing.

## Checks Completed

- Writer batches preserve sequence order for 1/2/8/128 messages, V3.1.1/V5,
  8/32/64 KiB, and single/multi-segment Payloads.
- Broker QoS 0 fanout order tests pass with 1/10/50/100 subscribers.
- Concurrent connection write tests show no overlapping connection writes.
- S/S `QoS0 / 100 / 8 KiB`, 20 rounds with deterministic Payload validation:
  zero regressions, duplicates or pattern mismatches.
- S/S `QoS0 / 100 / 32 KiB`, 10 long rounds with deterministic Payload
  validation: zero regressions, duplicates or pattern mismatches.

The diagnostics now capture, for each anomaly, both publish timestamps and
whether the deterministic Payload pattern matches its sequence.

## Current Best Explanation

Three explanations remain:

1. A pre-existing rare ordering race exposed by S write timing.
2. Buffer reuse/corruption outside the MQTT writer ordering logic.
3. A Benchmark/client-side false positive that has not yet been reproduced
   with the stronger diagnostics.

The repeated shape is suspicious, so explanation 3 is not accepted without
proof. The static code currently provides no direct evidence for explanation 1,
because S does not own any queue or scheduler ordering decision.

## Next Required Instrumentation

If the anomaly recurs, assign a diagnostic-only monotonic enqueue ordinal to
each queued PUBLISH and record it at:

1. target-shard Fanout delivery;
2. session PendingMessages enqueue;
3. SessionEgress dequeue;
4. connection write-gate entry;
5. successful PipeWriter Advance.

The first boundary where ordinals diverge identifies the owning component.
This should be gated behind a diagnostic switch and must not enter the hot path
when disabled.

## Raw Results

`perf/baseline/instabox-publish-writer-ordering-analysis-20261206/`

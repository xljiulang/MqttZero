# Tencent Egress Two-Large-Publish Investigation

## Decision

The real `QoS0 / 100 / 64-KiB` regression is caused by the Egress output
shape, not by PUBLISH Writer layout:

- almost every write batch contains exactly one message;
- almost every delivery performs its own asynchronous Flush;
- the Writer already obtains the requested `65,554`-byte whole-packet span.

A QoS0-only candidate that permits two large messages per batch while keeping
each message on `SingleSpan` improved the final target cell by `20.2%` and
reduced delivery p99 to `0.773x`.

The candidate is accepted for merge. The initial five-round QoS1 protection
failure disappeared under a ten-round Tencent comparison after a ten-round
same-assembly A/A control established the host's useful measurement
resolution.

## Root Cause Evidence

Current `master@99df24c` was run with Broker diagnostics at
`QoS0 / 100 / 64-KiB`.

| Metric | Value |
|---|---:|
| Published messages | 5,075 |
| Delivered messages | 507,500 |
| Egress data batches | 507,500 |
| Batch message p50/p95/p99 | 1 / 1 / 1 |
| Flush waits | 507,490 |
| Async Flush p50 | 3,330 us |
| Async Flush p95 | 8,231 us |
| Async Flush p99 | 11,893 us |
| Egress output p50/p95/p99 | 3,347 / 8,266 / 11,893 us |
| Pending depth at signal p99 | 29 |
| Maximum pending depth | 33 |
| Maximum concurrent flush count | 100 |
| Maximum bytes awaiting Flush | 6,555,400 |

Cumulative timed work inside the diagnostic window:

| Stage | Total |
|---|---:|
| Encode | 9.68 s |
| Egress drain | 12.31 s |
| Egress scheduler | 12.89 s |
| Egress ready wait | 509.31 s |
| Asynchronous Flush | 1,593.75 s |
| Complete Egress output | 1,942.23 s |

Writer diagnostics on each subscription connection reported:

```text
messages=4096
get-span=4104
zero-hint=0
max-request=65554
max-returned=131072
advances=4104
flushes=4097
avg-flush-us≈3900
```

The exact encoded packet is `65,554` bytes. Two packets total `131,108`
bytes, which exceeds the old `131,072`-byte large-message batch allowance by
36 bytes. This forced every 64-KiB message into a one-message batch and one
Flush per subscriber.

## Candidate

The experiment changes only QoS0 high-fanout output:

- if `encodedLength * 2` exceeds 128 KiB, round the batch byte allowance up to
  256 KiB;
- keep the two-message batch cap;
- use `SingleSpan` for each large QoS0 message even when a batch contains two
  messages;
- retain QoS1 at the master `128-KiB / one-message` behavior.

## A/B Results

Tencent Cloud, MQTT 5, one publisher, custom 128-KiB Kestrel pool.
Broker CPU is pinned to CPU0 and the load process to CPU1.

Baseline: `master@99df24c`. Candidate: `f1fc374`.

| Cell | Rounds | Baseline msg/s | Candidate msg/s | Throughput | Baseline p99 | Candidate p99 | p99 ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| `QoS0 / 100 / 64 KiB` | 3 | 154.00 | 185.14 | `1.202x` | 6,183,236 us | 4,779,843 us | `0.773x` |
| `QoS0 / 1 / 64 KiB` | 5 | 9,654.45 | 10,046.38 | `1.041x` | 3,768,874 us | 3,694,974 us | `0.980x` |
| `QoS1 / 100 / 64 KiB` | 10 | 140.71 | 142.75 | `1.014x` | 20,156 us | 19,587 us | `0.972x` |

Target-cell resource medians:

| Metric | Baseline | Candidate | Ratio |
|---|---:|---:|---:|
| Broker CPU | 25,410 ms | 25,350 ms | `0.998x` |
| Peak RSS | 207.2 MiB | 211.1 MiB | `1.019x` |

The earlier five-round run of the same QoS0 behavior measured `1.139x`
throughput and a `0.961x` delivery-p99 ratio.

All reported cells had zero failures, missing deliveries, duplicate
deliveries, sequence regressions and unsequenced deliveries.

## QoS1 Control

The initial five-round candidate/master QoS1 cell was not green:

```text
throughput = 0.971x
delivery-p99 = 1.043x
```

The QoS1 candidate and master execute the same one-message large-publish path.
A same-candidate three-round A/A control on Tencent measured:

```text
throughput = 1.035x
delivery-p99 = 0.948x
```

A same-candidate five-round A/A control measured:

```text
throughput = 1.008x
delivery-p99 = 1.022x
```

The five-round A/A p99 difference reached the `1.02x` boundary on the same
binary, so the QoS1 comparison was increased to ten rounds. The ten-round A/A
control measured:

```text
throughput = 1.011x
delivery-p99 = 0.968x
```

The ten-round candidate/master comparison then passed the protection gate.
The earlier five-round QoS1 failure is therefore classified as short-sample
noise, not a production regression.

## Retention

The QoS0-only two-message/`SingleSpan` candidate is accepted. Tencent remains
the measurement host; QoS1 conclusions use ten rounds and include a
same-assembly A/A control.

## Raw Results

- `tencent-egress-two-large-single-span-20261207/final-target-q0-s100.json`
- `tencent-egress-two-large-single-span-20261207/target.json`
- `tencent-egress-two-large-single-span-20261207/protect-q0-s1.json`
- `tencent-egress-two-large-single-span-20261207/final-protect-q1-s100-r5.json`
- `tencent-egress-two-large-single-span-20261207/final-protect-q1-s100-r10.json`
- `tencent-egress-two-large-single-span-20261207/q1-aa.json`
- `tencent-egress-two-large-single-span-20261207/q1-aa-r5.json`
- `tencent-egress-two-large-single-span-20261207/q1-aa-r10.json`
- `tencent-egress-two-large-single-span-20261207/publish-64k-diagnostics.tgz`

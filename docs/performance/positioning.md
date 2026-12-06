# MQTTZero Performance Positioning

> 上级索引：[文档目录](../README.md)

MQTTZero is an MQTT 5 broker for ASP.NET Core Kestrel. Its release quality is
defined by protocol correctness, bounded resources, zero allocation in selected
synchronized hot paths and stable operation.

## Supported Strengths

- MQTT 5 protocol completeness, including QoS 1/2, sessions, retained messages,
  wills, message expiry and property semantics.
- Zero-allocation fast paths for PUBLISH decode, route planning, QoS queues,
  acknowledgement decoding and memory transport.
- Shared reference-counted payload ownership and bounded pooled memory.
- Kestrel TCP, TLS and WebSocket integration with ASP.NET Core dependency
  injection.
- Routing and retained-message indexes designed for subscription rebuilds.

## Release Gate

An ordinary alpha release requires all correctness tests, allocation sentinels,
real transport tests and the Dashboard tests to pass. It also requires that no
benchmark cell regress throughput by more than five percent from the
same-machine stable baseline, with zero failed operations, connection failures,
drain timeouts or lease leaks.

## Performance-Claim Gate

The nightly comparison against MQTTnet is intentionally stricter. A cell may be
described as ahead of MQTTnet only after three repetitions show higher median
throughput and no worse p99. The strict matrix does not block an ordinary alpha
release.

The strict gate remains cell-scoped. The measured `QoS 1 / 500 / 64 KiB` and
`QoS 1 / 100 / 8 KiB` cells pass after the 2026-11-28 Egress follow-up, but the
full matrix has not been rerun. Passing cells do not imply a universal
zero-allocation or cross-matrix performance claim.

## Shard-Owned Egress Status

The design described above is now part of `master`. The
`refactor/shard-owned-egress-timers` branch delivered:

- one `MqttZeroSessionEgress` as the sole outbound owner for each Session;
- one four-level hierarchical timer wheel per Shard;
- Shard-confined Session mutation with lock-free management snapshots;
- removal of Session `SyncRoot`, mutation locks and mutation leases.

Correctness, allocation, Release build, formatting, supply-chain and NuGet
consumer gates pass. The merge was held for a while by sub-95-percent retained
throughput on several development-matrix cells. The regression came from the
cross-Shard command allocation on the session mutation path and from per-frame
control flushing; both were repaired before the merge. The earlier
investigation is recorded in
`perf/baseline/shard-owned-egress-ab-investigation-2026-11-26.md` and
`perf/baseline/shard-owned-egress-control-diag-2026-11-27.md`.

The final alternating same-machine verdict (`master@ec8ba3f` versus
`refactor/shard-owned-egress-timers@6820982`, three rounds, 5 s warm-up and
20 s measurement) is recorded in
`perf/baseline/shard-owned-egress-final2-2026-11-27.md`:

| Cell | Throughput | Delivery p99 ratio | Verdict |
|---|---:|---:|---|
| QoS 1 / 100 / 64 KiB | +1.5% | 0.835 | pass |
| QoS 2 / 100 / 8 KiB | +3.4% | 0.885 | pass |
| QoS 0 / 100 / 32 B | 0.0% | 1.000 | pass |
| QoS 0 / 100 / 8 KiB | +9.0% | 0.888 | pass |

QoS 1 / 1 / 64 KiB only becomes decidable after the in-flight window is reduced
to eight: the end-to-end five-round ratio is `0.961`. The earlier `1.243` came
from a three-round sample whose own baseline was noisy; the per-round ratio
median over eight rounds is `0.999`.

The merge closed the regression against MQTTZero's own baseline. It did not
establish leadership over MQTTnet, and no such claim is made.

## MQTTnet Comparison Status

The final external comparison client is now eMQTT-Bench `0.6.4`. The Linux
runner records end-to-end throughput, a throttled QoE latency profile, broker
and client CPU, peak RSS, peak PSS and thread count. Results from the current
two-vCPU development host are development evidence only.

The benchmark-only Raw client remains the internal diagnostic client for
microsecond latency, sequence integrity and paused-reader backpressure. It is
not used as the final independent-client comparison.

Three same-machine comparisons used 8 logical cores:

- `perf/baseline/compare-8core-2026-11-26.md` (MQTTnet client): all three cells
  below the strict gate (`0.973`, `0.866`, `0.865`).
- `perf/baseline/compare-8core-2026-11-27.md` (MQTTnet client): two cells at or
  above parity (`1.040`, `1.029`), QoS 1 / 100 / 64 KiB behind (`0.896`).
- `perf/baseline/compare-8core-raw-client-2026-11-27.md` (raw client): `0.981`,
  `0.998` and `0.909` throughput with delivery p99 ratios of `0.504`, `0.692`
  and `0.385`.

The load client is a first-order variable. Switching only the client from
MQTTnet to the benchmark-only raw client raised single-broker throughput by
1.7–2.6x and moved all three ratios toward 1.0. The “two cells above parity”
result therefore reflects the MQTTnet client's per-message cost rather than a
broker advantage. Latency is consistent across both clients: MQTTZero keeps a
lower delivery p99 in every raw-client cell.

MQTTnet's own absolute throughput also moved 16–46 percent between 11-26 and
11-27 on an unchanged MQTTnet build, so no cross-date comparison is valid. No
sample satisfies the three-repetition leadership gate; treat every record as
dated, same-machine evidence only.

## Next Performance Step

The 2026-11-28 Egress follow-up closed the measured small-message p99 gap by
skipping empty drains and draining ready actors on the owning shard after
scheduled fanout. The 2026-12-01 CPU attribution closed two open questions:

- Combining PUBLISH encoding and Flush under one connection write gate is
  rejected. Linux formal throughput fell 3.0%, and the WSL 4/8-core rerun was
  `0.949x` / `0.947x`. Method traces put `Flush`, `BeginFlush` and
  `EnterWriteAsync` outside the top hot methods.
- QoS 2 / 100 / 8 KiB is no longer unmeasured. Throughput is at parity
  (`0.995x`), but delivery p99 is `2.371x` MQTTnet and broker CPU is `1.28x`.
  The segment and shard-wait rounds put only 6%–7% of the
  `Publish→PUBREC` round trip inside the broker egress path, and both the
  inflight window and cross-shard dispatch were ruled out; the remainder is the
  eMQTT-Bench 0.6.4 QoS 2 client. `compare` could not run QoS 2 after the
  benchmark client became raw at `5ef39ac`; the raw client now implements it.
- The raw benchmark client now supports QoS 2, and the same cell measures
  `1.032x` throughput, `1.005x` publish p99 and `1.023x` delivery p99 against
  MQTTnet. The `2.371x` p99 is specific to eMQTT-Bench; broker-side QoS 2
  tuning is closed.

Remaining work needs new evidence:

1. Do not reopen broker-side QoS 2 tuning: the window, cross-shard dispatch and
   egress share have all been measured and are not the cause.
   Internal regression now runs on the raw client: `compare` for same-process
   smoke and `eng/benchmark/run-raw-matrix.ps1` for the isolated-process
   latency/CPU matrix. eMQTT-Bench stays as external validation and its QoS 2
   cells are not gateable.
2. Attribute the 500-subscriber send cost. `SocketPal.SysSend` is the only
   application-level exclusive hotspot there (`0.27%` versus under `0.01%` for
   MQTTnet), so per-connection flush frequency is the next measurement.
3. Rerun the full measured matrix before making a cross-cell performance claim.
4. Do not pipeline QoS2 PUBLISH unless the full PUBREC/PUBREL persistence and
   ordering suite remains green.
5. Do not reopen Fast Fanout or the Publish Sequencer until routing or fanout
   is measured as the bottleneck.

Development regression checks may use two repetitions to keep iteration cost
bounded. Final performance claims and published comparison matrices still
require three repetitions. A two-run development sample must be repeated with
a third run only when end-to-end throughput spread exceeds ten percent or a
run has failures or incomplete delivery. P99 is recorded in development but
does not trigger a third run because short-run tail noise is too high.

Universal MQTTnet superiority across every benchmark cell remains outside the
ordinary release gate. Performance claims are limited to measured cells and
named metrics.

## Current Decision

The Shard-owned egress work is merged and the ordinary release gate is green.
The branch is no longer blocked and no compatibility shim is planned.
Performance claims stay limited to the four passing cells of the final A/B.
The QoS 1 / 100 / 64 KiB gap against MQTTnet is tracked in
`perf/baseline/compare-8core-2026-11-27.md`.

## 2026-11-28 Linux Development Gate

The current convergence branch is split into two review units:

1. Linux benchmark harness and methodology.
2. Egress diagnostics and large-message batch behavior.

The target cell `QoS1 / 500 / 64 KiB` passes the strict five-run gate:

- throughput: `1.082x` MQTTnet;
- p95: `0.985x`;
- p99: `0.991x`;
- peak RSS: `0.949x`.

The latency protection cell `QoS1 / 100 / 8 KiB` now closes the strict p99
gate after removing empty Egress drains and draining ready Egress actors on
the owning shard after scheduled fanout. Three formal runs report `10 ms`
versus MQTTnet's `10 ms`, an effective `1.000x` ratio, with complete delivery
and 99-100 percent QoE coverage. The target cell remains at `1.015x`
throughput and `1.002x` p99 in the same follow-up campaign. Results are
recorded in `perf/baseline/linux-dev-egress-empty-drain-2026-11-28.md` and
`perf/baseline/linux-dev-mqttnet-release-gate.md`.

## 2026-11-29 High-Fanout CPU Follow-Up

The memory-only persistence fast path removes 44,000 no-op Store calls in the
`QoS1 / 100 / 8 KiB` diagnostic cell. In the three-run saturation gate,
MQTTZero reports `1.035x` MQTTnet throughput, `1.110x` backlog p99 and
`7.5 ms` Broker CPU per 1,000 deliveries. Normal throttled latency remains at
or below MQTTnet, and the five-run `QoS1 / 500 / 64 KiB` guard reports
`1.024x` throughput. PUBACK batching was not implemented because ACK core
processing was only about four percent of Broker CPU.

Detailed results are recorded in
`perf/baseline/linux-dev-qos1-high-fanout-cpu-2026-11-29.md`.

## 2026-11-29 Local WSL Egress Validation

The local WSL2 development environment now provides a fixed
`wsl-local-8vcpu` fingerprint, ext4-only campaigns and fixed CPU affinity:
Broker `0-3`, clients `4-7`. All results are `wsl-local-development` evidence
and are not mixed with the Linux development server.

The fixed baseline reports:

| Cell | MQTTZero | MQTTnet | Ratio |
|---|---:|---:|---:|
| QoS1 / 100 / 8 KiB throughput | 1322.3/s | 1330.3/s | 0.994x |
| QoS1 / 100 / 8 KiB normal p99 | 99 ms | 107 ms | 0.925x |
| QoS1 / 500 / 64 KiB median throughput | 342.2/s | 339.6/s | 1.008x |
| QoS1 / 1 / 64 KiB p99 | 14 ms | 17 ms | 0.824x |

The diagnostic cell shows `22,000` Egress batches, `22,000` messages,
`22,000` synchronous flushes and Batch p50/p95/p99 of `1/1/1`. A candidate
that allowed one Actor execution to process up to four batches or run for
250 us did not change those counts. Its throughput was `1.61%` below the
diagnostic baseline and CPU improved only `5.22%`, below the `10%` experiment
gate. The candidate was removed.

Decision: stop the current Egress scheduling refactor and do not start the
Shard Egress Multiplexer. The next performance proposal must first demonstrate
why Pending usually contains one item and whether per-message Flush can be
reduced without changing the single-connection writer ownership or adding
fixed waits.

Evidence:
`perf/baseline/wsl-local-egress-baseline-2026-11-29.md`,
`perf/baseline/wsl-local-egress-batch-rejection-2026-11-29.md` and
`perf/baseline/wsl-local-egress-validation-2026-11-29.md`.

## 2026-11-29 Egress Flush Cost Attribution

Internal diagnostics now measure synchronous/asynchronous Flush duration, the complete
PUBLISH output path, Pending arrival gaps and Pending queue-depth distributions. On the
2 vCPU Linux development host, Encode+Flush is a material part of Egress output, while
method-level traces show most sampled time in ThreadPool and Pipe waits.

A single-write-gate candidate combined PUBLISH encoding and Flush under one connection
gate. WSL showed lower CPU and p95/p99, but Linux formal throughput was `10098.5/s`
versus the MQTTZero baseline `10412.9/s` (`0.970x`) and MQTTnet `11662.3/s`
(`0.866x`). The candidate was removed.

Evidence: `perf/baseline/egress-flush-attribution-2026-11-29.md`.

## 2026-12-01 QoS1 / 32 B Publisher Acknowledgement Check

The old single-publisher raw matrix overstated the QoS1 small-packet throughput
gap. With five publishers, `QoS1 / 100 / 32 B` is `1.240x` MQTTnet with a
`0.798x` delivery p99. The `1` and `500` subscriber cells still vary and trail
at `0.768x` / `0.916x`, so the result is not universal leadership.

New internal diagnostics separate PUBLISH-to-inbound-enqueue, inbound-enqueue
to PUBACK submission, PUBACK queue wait and PUBACK write. In the main
`QoS1 / 100 / 32 B` diagnostic round, PUBLISH-to-PUBACK submission is
`16/54/122 us` (p50/p95/p99), queue wait is `64/213/401 us`, and write is
`5/16/36 us`. Against a `50.8 ms` publish-call p95, eliminating the whole
PUBACK control path cannot produce the required 10% gain. The direct PUBACK
candidate is therefore rejected before production implementation.

Evidence: `perf/baseline/linux-dev-qos1-32-puback-2026-12-01.md`.

The follow-up direct-PUBACK experiment also failed. All `12,155` diagnostic
PUBACKs bypassed the control queue and the queue-wait p50 fell from `14 us` to
`1 us`, but paired WSL throughput moved only about `0.2%`. On Linux the
candidate reached `0.875x` MQTTnet throughput and `1.125x` delivery p99, so the
implementation and candidate tests were removed. The single-subscriber gap is
therefore not caused primarily by PUBACK control queueing. Evidence:
`perf/baseline/linux-dev-qos1-direct-puback-rejection-2026-12-01.md`.

## 2026-12-01 Single-Subscriber QoS1 RTT Attribution

The topology sweep and transport traces classify the remaining
`QoS1 / 1 / 32 B` gap as mixed:

- `2 Shard / 2 IOQueue` is `0.870x` MQTTnet.
- `1 Shard / 1 IOQueue` improves the ratio to `0.901x`, but does not reach the
  `0.95x` topology-only gate.
- Loopback PUBLISH to PUBACK p50 is `36.0 us` for MQTTZero and `29.8 us` for
  MQTTnet.
- A stable in-memory Pipe sample is `29.8 us` at p50, between the threshold for
  Kestrel/loopback dominance and the threshold for a Broker-primary cause.
- No MQTTZero application method enters the top ten exclusive CPU samples;
  ThreadPool, Pipe and socket waits dominate both brokers.

The internal RTT runner now defaults to 5,000 samples and bounds every run with
a 60-second timeout. Timeout output is explicitly incomplete and exits
non-zero. No production hot-path change follows from this round. Evidence:
`perf/baseline/linux-dev-qos1-single-rtt-attribution-2026-12-01.md`.

Raw client segmentation at `1 Shard / 1 IOQueue` rules out the final benchmark
task continuation: PUBLISH write p50 is `18 us` and publish-call resume p50 is
`2-3 us` for both brokers. The remaining gap is PUBLISH-write-complete to
PUBACK-observed, `46 us` for MQTTZero versus `37 us` for MQTTnet. The next
measurement target is the Broker/Kestrel acknowledgement interval.

Joint Broker and client diagnostics now account for only about `11 us` p50
inside MQTTZero's measured managed path: decode, inbound enqueue,
route/PUBACK submission, control-queue wait and PUBACK write. PUBACK queue wait
is the largest broker component (`6 us` p50, `28 us` p99), but the previously
rejected direct-write candidate means it is not a new production target. The
majority of the remaining acknowledgement interval is transport/thread
scheduling.

## 2026-12-02 Current-Master Performance Closure

The 27-cell Raw development matrix, five formal multi-publisher cells and nine
sustainable-rate eMQTT latency cells were rerun from the current `master`
runtime. The five-cell weighted geometric score is `0.947`, so MQTTZero does not
yet have a universal performance lead at this scale.

- QoS 0 retains a consistent throughput advantage across all nine Raw cells,
  ranging from `1.027x` to `1.507x`.
- QoS 1 single-publisher 32 B has recovered to `0.920x`, `0.982x` and `0.954x`
  for 1, 100 and 500 subscribers. The old `0.79x–0.88x` description is stale.
- Five publishers now measure `1.043x`, `1.244x` and `0.947x` for 1, 100 and
  500 subscribers. The old single-subscriber loss no longer reproduces.
- QoS 2 small-packet closed-loop delivery p99 remains a cell-scoped gap, but the
  Raw value mixes two acknowledgement legs and client resume time.
- Sustainable QoS 1 latency shows the clearest actionable gap at 100 and 500
  subscribers with 8 KiB and 64 KiB, where CPU/delivery is `1.18x–1.64x` in
  short windows. The 8 KiB number is window-sensitive: after a 25-second
  warmup the steady-state ratio is `1.027x`, so it is not a per-delivery
  regression. See
  `perf/baseline/linux-dev-qos1-cpu-attribution-2026-12-02.md`.

The attribution does not justify another application hot-path candidate.
Single-target Fanout is cold, Pending/Batch depth is one, and contiguous PUBACK
batching can remove only about `0.36%` of acknowledgement work items. CPU traces
place the visible cost in socket send and runtime scheduling. Direct PUBACK,
single write gate, Actor multi-batch and the Shard Egress Multiplexer remain
closed until a new transport-stage measurement changes that evidence.

Full results:
`perf/baseline/linux-dev-current-master-performance-2026-12-02.md`.

## 2026-12-02 Kestrel Pipe Span And Shared ByteArrayPool

The historical Kestrel-selected Pipe span behavior was restored: fragmented
PUBLISH payload writes now consume `PipeWriter.GetSpan(0)` chunks instead of
requesting a payload-sized span.

One 8-KiB ByteArrayPool is shared by every Kestrel IOQueue wrapper created by a
host. ByteArrayPool keeps one array per thread in a trackable ThreadLocal slot
and falls through to a scalable LIFO ByteArrayBucket. The transport has no
additional byte cap or ArrayPool fallback.

The final three-run target against `master@cc9b7ee` retained `0.988x`
throughput with a `0.950x` delivery-p99 ratio. The 500-subscriber 64-KiB cell
reduced managed allocation from about 49.9 KiB to 788 B per delivery and peak
RSS from about 207.8 MB to 183.7 MB.

Evidence:
`perf/baseline/linux-dev-kestrel-span-buffer-pool-2026-12-02.md`.

## 2026-12-03 Fixed 8-KiB Kestrel Buffer Pool

The scalable 8-KiB transport pool was replaced by one fixed block size. Every
Kestrel request up to 8 KiB uses a pinned 8-KiB block; larger requests fall
back to `ArrayPool<byte>.Shared`. A process-wide shared buffer pool is paired
with a per-wrapper owner stack, and the public idle-cache setting defaults to
32 MiB.

On the two-vCPU Linux development host, the selected 32-MiB configuration
reached `209.98 msg/s` against default Kestrel's `202.13 msg/s` (`+3.9%`) with
a `0.960x` delivery-p99 ratio and `0.94x` broker CPU per 1,000 deliveries.
Against scalable 8 KiB it measured `204.79` versus `207.62 msg/s` (`-1.4%`)
with a `0.925x` delivery-p99 ratio and `0.977x` peak RSS. The 500-subscriber
64-KiB probe reduced median peak managed heap from `88.60 MB` to `76.05 MB`
and peak Broker buffer commitment from `652,544 B` to `521,472 B`.

Against `master@cc9b7ee`, the target cell measured `209.77` versus
`205.90 msg/s` with a `1.046x` delivery-p99 ratio, passing the final
`>=0.97x` / `<=1.10x` gate. All completed runs had zero failures, missing
deliveries, duplicates or sequence regressions. These are development-grade
results on two vCPUs, not a capacity claim.

Evidence:
`perf/baseline/linux-dev-kestrel-fixed-buffer-pool-2026-12-03.md`.

## Kestrel Shared-style Pool

The custom pool has a fixed layout of `1/2/4/8/16/32/64/128 KiB` buckets.
There is no public maximum-size option. It uses CPU partitions, 32 slots per
partition, and one TLS slot per bucket. Requests above 128 KiB, or requests
that exhaust the custom capacity, use `MemoryPool<byte>.Shared` directly.

The process-wide `MqttZeroKestrelBlockMemoryPool` and its backing pool are
static and unique. Every factory returns `MqttZeroKestrelBlockMemoryPool.Shared`;
calling `Dispose()` does not release the process pool. Bucket owners are
24-byte objects and are never reused; Shared fallback returns the Shared pool's
own owner.

This is a capacity-aligned replacement for Shared below the fixed 128-KiB
maximum, not a claim of better performance without A/B evidence. The only
performance baseline for this pool is the system `MemoryPool<byte>.Shared`.
The required gates are throughput `>= 0.98x`, delivery p99 `<= 1.02x`,
broker CPU per delivery `<= 1.02x`, and peak RSS `<= 1.02x`.

The current microbenchmark and owner-lifetime analysis are recorded in
[`kestrel-pool-fixed-128k-2026-12-06.md`](../../perf/baseline/kestrel-pool-fixed-128k-2026-12-06.md).

Run the isolated Rent/Return comparison on each target host:

```bash
dotnet MqttZero.BrokerBenchmarks.dll pool \
  --payload 8192 \
  --iterations 2000000 \
  --warmup 200000 \
  --threads 1 \
  --rounds 5
```

Repeat with payloads `1024`, `8192`, `65536`, `131072`, and with `--threads`
set to the host CPU count. The command fails when the custom/shared throughput
ratio is below `0.97` or when either path allocates after warmup.

For statistically stable measurements, use the BenchmarkDotNet comparison:

```powershell
dotnet run -c Release `
  --project benchmarks/MqttZero.Benchmarks `
  -- --filter '*KestrelMemoryPoolBenchmarks*'
```

That benchmark compares the internal `MqttZeroKestrelBlockMemoryPool` instance
with `MemoryPool<byte>.Shared` for 1 KiB, 8 KiB, 64 KiB, and 128 KiB, plus the
Shared fallback path. It uses `MediumRun` so the result records Mean, Error,
StdDev, Ratio, allocation, and Gen0. The in-process toolchain is intentional
so historical `artifacts/` checkouts cannot create ambiguous project names.

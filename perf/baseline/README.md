# MQTTZero Performance Baselines

## Current Comparison Client

MQTTZero/MQTTnet performance comparisons now use eMQTT-Bench `0.6.4` through
`eng/emqtt-bench`. Reports include broker CPU and memory collected from Linux
`/proc`. The current two-vCPU development host is suitable only for development
evidence. Historical MQTTnet Client and Raw Client reports remain as dated
evidence and must not be mixed with eMQTT-Bench numbers.

The first resource-aware development run is recorded in
`emqtt-bench-2026-11-27.md`.

The restoration of Kestrel-selected Pipe spans is recorded in
`linux-dev-kestrel-span-buffer-pool-2026-12-02.md`. A shared 8-KiB
ByteArrayPool reduced 500-subscriber 64-KiB managed allocation from about
49.9 KiB to 788 B and peak RSS from about 207.8 MB to 183.7 MB. The final
100-subscriber target retained `0.988x` throughput with a `0.950x` p99 ratio.

The follow-up fixed-pool selection is recorded in
`linux-dev-kestrel-fixed-buffer-pool-2026-12-03.md`. That historical
configuration used one 8-KiB block size with a 32-MiB idle cache. Against default
Kestrel it reached `+3.9%` target-cell throughput, a `0.960x` delivery-p99
ratio and `0.94x` broker CPU per 1,000 deliveries on the two-vCPU development
host.

The historical Shared-style multi-bucket owner-reuse smoke is recorded in
`kestrel-shared-style-pool-local-2026-12-05.md`. Its `0 B/op` result is no
longer valid after the 2026-12-06 owner-lifetime correction. The post-fix
BenchmarkDotNet result is recorded in
`kestrel-pool-post-owner-isolation-2026-12-06.md`: custom Rent/Dispose is
`15.819-16.999 ns/op` and `40 B/op`, versus Shared at `9.135-9.426 ns/op`
and `24 B/op` on the local development host.

The fixed 128-KiB singleton-pool follow-up is recorded in
`kestrel-pool-fixed-128k-2026-12-06.md`. Matching the system Shared owner's
sequential-idempotent Dispose removed the dominant `Interlocked.Exchange`
cost. Final Rent/Dispose is `9.417-11.551 ns/op` and `24 B/op` for
1/8/64/128 KiB; 1 KiB is faster than Shared, 8 KiB is near parity and the
largest two sizes retain a measured 5.6%-8.7% gap.

The block-size sweep is recorded in `linux-dev-kestrel-block-size-2026-12-03.md`.
16 KiB gained about `+2.2%` target-cell throughput but cost `+5.5%` peak
working set at 500 subscribers and did not clear the `+3%` default-change
gate. The current Shared-style pool replaces these historical knobs with a
fixed 128-KiB maximum and no public maximum-size configuration.

The raw client now speaks MQTT 3.1.1 (`--mqtt-version 3.1.1`); the validation is
recorded in `linux-dev-raw-client-mqtt311-2026-12-03.md`. In the
`QoS1 / 100 / 8 KiB` cell the v3.1.1 and v5 numbers were within noise on both
brokers, so no v3-specific throughput or tail-latency penalty was observed.

The Instabox large-message batching experiment is recorded in
`instabox-egress-large-message-batching-2026-12-04.md`. Allowing two 64-KiB
messages per flush improved the `QoS0 / 100` target by 2.7%, below the 3%
retention gate, and regressed the single-subscriber delivery p99; the
experiment and adaptive controller were removed.

The follow-up fixed-rate large-publish CPU experiment is recorded in
`instabox-large-publish-efficiency.md`. Two independent A/A runs still had
paired CPU differences of `4.84%–10.03%` on the same assembly, so the `3%`
candidate gate was not measurable. Diagnostic-timing and large-header
candidates were reverted without an A/B claim.

The three-Broker follow-up is recorded in
`instabox-large-publish-followup-2026-12-05.md`. A contiguous Pipe span for
large single-message PUBLISH batches improved `QoS0 / 2 publishers / 100
subscribers / 64 KiB` throughput to `1.420x` and reduced CPU per delivery to
`0.602x`; QoS1 improved to `1.146x` throughput and `0.763x` CPU. TouchSocket
benchmark configuration now explicitly disables Nagle, but its high p99 tail
was not reproduced as fixed and remains under review.
- The low-fanout-only S Writer improved formal 8/16/32/64-KiB
  single-subscriber cells by `1.020x/1.000x/1.065x/1.016x`, but high-fanout
  protection still failed: Tencent `QoS0/100/16-KiB` RSS was `1.078x`, and
  Instabox `QoS0/100/8-KiB` delivery p99 was `1.172x`. The branch remains
  unmerged. See `tencent-publish-writer-low-fanout-20261207.md`.
- The isolated 64-KiB PUBLISH Writer BenchmarkDotNet matrix records
  `SingleSpan` as the fastest layout at both 1 and 100 subscribers. At 100
  subscribers it is about 2%-4% faster than `HeaderThenPayload` and 7%-10%
  faster than `StreamingEncode`. See
  `publish-writer-layout-bdn-20261207.md`.
- Tencent diagnostics show that `QoS0/100/64-KiB` used one-message batches and
  one asynchronous Flush per delivery. A QoS0-only two-message/`SingleSpan`
  candidate improved the target by `20.2%` at a `0.773x` delivery-p99 ratio,
  while ten-round QoS0 and QoS1 protection cells passed. See
  `tencent-egress-two-large-single-span-20261207.md`.
- The fixed 256-KiB large-message budget was generalized to a length-derived
  128-512-KiB power-of-two bucket. At `QoS0/100/128-KiB` it improved
  throughput by `5.1%`, delivery p99 to `0.942x`, held CPU neutral and reduced
  peak RSS to `0.805x`. See
  `tencent-egress-large-batch-bucket-20261207.md`.
- The uniform egress batch budget passed the complete 20-cell Tencent A/B
  after ten-round confirmation of the two boundary cells. `QoS0/1/8-KiB`
  improved by `30.8%` with delivery p99 `0.402x`, and `QoS0/100/32-KiB`
  improved by `54.8%` with delivery p99 `0.541x`. Diagnostic broker working
  set increased in several high-fanout large-payload cells and is not an
  acceptance gate for this round. See
  `tencent-egress-uniform-batch-budget-20261225.md`.
- The uniform PUBLISH write-layout follow-up was rejected and reverted after
  both quick-failure cells regressed throughput by `28%-38%` and delivery p99
  by `1.35x-1.52x`; the empty-property fallback did not recover either cell.
  The full matrix was not run and the accepted uniform batch budget was
  retained. See `tencent-egress-write-layout-uniform-20261225.md`.
- Removing only the `activeConnectionCount <= 2` write-policy condition was
  also rejected and reverted. `QoS0/1/8-KiB` and `16-KiB` improved, but
  `QoS0/1/32-KiB` regressed throughput by `10.4%` and delivery p99 by
  `14.9%`; the remaining cells were not run. See
  `tencent-remove-active-connection-write-policy-20261226.md`.
- The topology-aware write-policy candidate improved throughput in all eight
  Instabox cells and was accepted on 2026-12-29 under the throughput-priority
  tradeoff, with `QoS0/f16/32-KiB` (`1.27x`) and `QoS0/f500/32-KiB` (`1.13x`)
  retained as documented p99 exceptions. See
  `instabox-topology-aware-write-policy-20261228.md`.
- The single-core Tencent validation did not reproduce the prior
  `QoS0/1/32-KiB` regression (`-1.8%` throughput, `1.000x` p99, pass).
  Six of eight cells passed; `QoS1/1/8-KiB` (`-5.0%` throughput) and
  `QoS1/1/16-KiB` (`1.091x` p99) were confirmed by the ten-round run and
  accepted under the same tradeoff. See
  `tencent-topology-write-policy-single-core-20261229.md`.
- The ten-round single-core confirmation found reproducible p99 regressions
  on the topology-aware candidate:
  `QoS1/1/8-KiB` reached `1.116x` p99 and `QoS1/1/16-KiB` `1.105x`, while both
  same-assembly A/A controls passed (`0.991x`, `0.957x`). On 2026-12-29 the
  policy was accepted for production under the throughput-priority tradeoff;
  these cells remain documented exceptions. See
  `tencent-topology-write-policy-single-core-r10-20261229.md`.
- The current-master raw cross-Broker matrix completed all 18 QoS 0/1/2 cells
  with zero integrity failures. MQTTZero led all six QoS 0 cells by
  `1.09x-1.23x` throughput with lower CPU per delivery; QoS 1 remained
  competitive on larger payloads but lagged by `0.88x` on
  `QoS1/1/32-B`, while QoS 2 ranged from `0.87x-1.07x`. These are directional
  results from the two-vCPU development host, not capacity figures. See
  `tencent-current-master-vs-mqttnet-20261229.md`.
- QoS 2 diagnostic timing attributes the gap to work repeated around both
  acknowledgement exchanges rather than payload encoding or multi-message
  batching. Every egress batch averaged one message; the second half
  (`PUBREC -> PUBCOMP`) was nearly as large as the first, and high-fanout ACK
  shard waits reached hundreds of microseconds at P95. A CPU trace found no
  single dominant Broker method, consistent with distributed per-frame and
  async/socket costs. Performance still comes from the clean matrix because
  diagnostics change throughput. See `tencent-qos2-attribution-20261229.md`.
- Removing the no-op message-store calls from the disabled-store QoS 2
  acknowledgement path was rejected. It produced `+1.3%` throughput on
  `QoS2/1/32-B`, `-0.4%` and `+0.2%` CPU on the primary
  `QoS2/100/8-KiB` target, and no regression beyond the five-percent gate.
  All 36 runs were integrity-clean, but the primary target missed the
  three-percent retention threshold. See
  `tencent-qos2-memory-ack-fast-path-20261229.md`.
- Routing PUBREC, PUBREL and PUBCOMP through the existing asynchronous
  acknowledgement queue was retained by ten-round confirmation. The primary
  `QoS2/100/8-KiB` cell improved throughput by `1.7%`, reduced CPU per 1,000
  deliveries by `2.8%`, and reduced delivery p99 to `0.99x`; the paired
  directions occurred in `7/10`, `9/10` and `6/10` rounds respectively.
  `QoS2/100/64-KiB` also improved in all three metrics. All 40 runs were
  integrity-clean. See `tencent-qos2-async-ack-r10-20261230.md`.
`0.3.0-alpha.1`、`0.4.0-alpha.1` 与 `0.4.1-alpha.1` 均使用 BenchmarkDotNet 采集，不作为跨硬件容量承诺。0.4 仅进行目录和 namespace 重构，保留 0.3 结果用于对照。

## 环境

- Windows 11，12th Gen Intel Core i5-12450H，12 逻辑核 / 8 物理核
- .NET SDK 10.0.400
- .NET 10.0.15，X64 RyuJIT x86-64-v3
- BenchmarkDotNet 0.15.8；完整集合使用 `ShortRun`：3 warmup、3 iteration、1 launch
- Header-only 专项使用 `MediumRun`：10 warmup、15 iteration、2 launch
- MQTTnet 5.2.0.1603

## 结论

- `DecodeFast`、`EncodeFast`、`RouteMqttZero` 和内存端到端 `PublishQos0` 均为 `0 B/op`。
- 0.4 的 8 KiB 单段 fast PUBLISH 解码约 `67.99 ns`；MQTTnet 解码约 `434.61 ns`。
- 0.4 的 64 KiB 十段 fast PUBLISH 解码约 `108.54 ns`；MQTTnet 解码约 `3769.45 ns`。
- 0.4 的 8 KiB 内存端到端 QoS 0 路径约 `372.0 ns`，`0 B/op`；同工作负载 MQTTnet decode+match+encode 约 `536.5 ns` 且每次分配约 `8368 B`，当前相对吞吐约 `1.44x`。
- 0.4 的 1/100/1000 订阅者路由分别约 `32.977 ns`、`1767.864 ns`、`18331.680 ns`，均为 `0 B/op`。

## 尚未达成的计划门槛

- MQTTZero 的“将 Payload 复制进目标 Writer”编码与 MQTTnet 的“Payload 以独立 Sequence 返回”不是完全同构；当前 fast encode 的绝对耗时高于 MQTTnet，不能宣称编码 `1.5x`。
- 当前路由在每个消息上展开全部匹配投递候选；与 MQTTnet 仅执行字符串匹配的基线相比，100/1000 全命中场景未达到 `1.5x`。
- 端到端目前使用 MQTTnet packet codec 加 Topic 匹配作为公开可比基线，而不是另一个完整 Broker；`1.2x` 仅在该明确口径下成立。

只有同时满足零分配、性能门槛和稳定性要求的后续版本，才能把上述项目改写为通过。

## 文件

- `broker-phase0-2026-11-25.json`
- `broker-phase0-2026-11-25.md`
- `broker-phase1-2026-11-25.json`
- `broker-phase1-2026-11-25.md`
- `broker-phase2-2026-11-25.json`
- `broker-phase2-2026-11-25.md`
- `broker-phase2-nonblocking-2026-11-25.json`
- `broker-phase2-nonblocking-2026-11-25.md`
- `broker-phase2-official-2026-11-25.json`
- `broker-phase4-2026-11-25.json`
- `broker-phase4-2026-11-25.md`
- `broker-phase4.5-2026-11-25.json`
- `broker-phase4.5-2026-11-25.md`
- `broker-transport-ab-2026-11-25.json`
- `instabox-egress-large-message-batching-2026-12-04.md`
- `kestrel-pool-fixed-128k-2026-12-06.md`
- `broker-transport-ab-2026-11-25.md`
- `broker-phase4.6-diagnostic-2026-11-25.json`
- `broker-phase4.6-in-progress-2026-11-25.md`
- `broker-phase0-same-machine-2026-11-25.json`
- `broker-phase4.6-2026-11-25.json`
- `broker-phase4.6-2026-11-25.md`
- `broker-phase4.6-scheduled-ack-q1-single-2026-11-25.json`
- `broker-phase4.6-scheduled-ack-q1-100-2026-11-25.json`
- `broker-phase4.6-architecture-review-2026-11-25.md`
- `memory-phase3-2026-11-25.md`
- Phase 0 local development profile: QoS 0/1, 1/100 subscribers, 32 B/8 KiB/64 KiB, 2 s warmup, 6 s measurement and one repetition.
- Phase 0 nightly stable profile: QoS 0/1/2, 1/100 subscribers, 32 B/8 KiB/64 KiB, 5 s warmup, 20 s measurement and three repetitions.
- The 1,000-subscriber cells are deferred until the final performance gate.
- A red Phase 0 performance gate means the toolchain completed and recorded the
  actual result; it does not mean the benchmark infrastructure failed.
- Phase 1 adds event loop shards, removes the Channel Inbound Dispatcher and
  aligns Kestrel IOQueueCount with the logical Shard count.
- Phase 1's 5% regression gate is red in 5 of 12 development cells. The report
  lists each regression; no performance improvement claim is made.
- Phase 2 moves data delivery to a Shard-owned Egress Actor and removes the
  Pump/Writer classes. Its regression gate remains red in 5 of 12 cells.
- The nonblocking Flush revision reduces Phase 2 failures to 4 of 12 cells.
- The write-lock-free revision pools encoded control frames and removes direct
  control writers from attached connections. It also lets Kestrel choose
  PipeWriter segment sizes instead of passing payload-sized hints. Correctness
  and zero-allocation control tests pass; the QoS 0/100/8-KiB development cell
  remains red.
- The Phase 2 official 5x20x3 stability run passes QoS 1/100/8-KiB against the
  Phase 0 tolerance. QoS 0/100/8-KiB retains 97.6% throughput but an 8.72x p99
  regression. Matched counters show lower allocation and GC than MQTTnet, so
  the remaining work moves to Phase 4 aggregated fanout rather than further
  Egress micro-tuning.
- Phase 4 replaces snapshot rebuilds and per-subscriber fanout with immutable
  Route Epochs, persistent HAMTs, stable shared cursors, Shard-aware planning
  and target-Shard fanout batches.
- The Phase 4 development gate passes 9 of 12 cells against Phase 0. The
  strict MQTTnet gate passes 2 of 12 cells. The report keeps those cells red;
  it does not claim the final performance target.
- Phase 4.5 adds QoS 0 Fanout pipelining, low-priority Egress scheduling,
  allocation-free queue insertion fast paths and topology A/B controls. It
  raises QoS 0/100/32-B throughput but still misses the 12-cell development
  gate; Phase 5 remains blocked.
- Phase 3 removes the per-Session QoS 0 candidate array, packs each owned
  message into one Slab and lazily creates Topic Alias storage. Broker private
  memory in the 100-subscriber 8-KiB workload falls from about 308 MB to
  143.6 MB while the Phase 4.5 Egress bottleneck remains.
- Phase 7-Lite adds an internal transport boundary and evaluates an experimental
  SocketAsyncEventArgs TCP transport. The prototype is rejected and removed:
  interleaved repetitions on QoS 0/100/8-KiB show about 11.1% lower throughput
  for Socket despite about 7.8% lower p99. Kestrel remains the only production
  transport; no Socket performance claim is made.
- Phase 4.6 adds a per-Shard Egress Scheduler, Actor-ready deduplication and
  configuration-driven batch limits. The warmup drain stall was traced to a
  lost data signal while `FlushPending`, and the stalled cell now completes.
  The phase remains red: the strict MQTTnet gate passes only 2 of 12 cells,
  and the same-machine Phase 0 development gate passes about 5 of 12.
- QoS 1 now acknowledges after all non-empty Fanout Batches enter their target
  Shard queues while Message Store mode keeps the completion barrier. The
  64-KiB single-subscriber cell improves about 22% in throughput and 23% in
  p99, but remains below the strict MQTTnet gate.
- Persistent per-Shard Fanout Schedulers reuse one high-priority Shard work,
  deduplicate bursts and cap each pass at 250 microseconds. A 1,000-cycle
  release test and the 500-subscriber development matrix pass without
  connection failures or drain timeouts.
- The direct Kestrel `PipeWriter.WriteAsync` experiment for 64-KiB payloads
  was rejected after reducing QoS 1 single-subscriber throughput to about
  0.23x MQTTnet; the production path was restored.
- The Phase 4.6 architecture review identifies the dominant remaining cost as
  the per-message Session/Egress/Flush scheduling chain, with average fanout
  batches near 1.2 messages and almost every QoS 0/1 64-KiB batch waiting on an
  asynchronous Flush. More Encode or batch-constant tuning is not the next step.
- A complete connection-writer experiment improved QoS 1 / 100 / 64 KiB to
  `1.055x` MQTTnet throughput with `0.707x` p99, but regressed single-subscriber
  64-KiB QoS 0 and QoS 1 throughput beyond the five-percent gate. The
  implementation was rejected and removed.
- The current benchmark client still copies each MQTTnet payload with
  `payload.ToArray()`, and its reported latency is the publisher API-call
  duration. Benchmark correction and final subscriber-drain measurement are
  prerequisites for the next architecture experiment.
- The corrected Benchmark contract now reuses the MQTTnet Client payload,
  separates publish-window and end-to-end throughput, enforces final
  subscriber drain and reports publisher API-call p99 explicitly.
- Corrected six-cell 64-KiB development baseline:
  `egress-corrected-development-2026-11-26.json` and
  `egress-corrected-development-2026-11-26.md`.
- Exact MQTT PUBLISH packet-size diagnostics separate protocol overhead from
  Payload sizing. The original 8-KiB QoS 1 regression was largely a pool-bucket
  crossing effect. See `instabox-packet-size-four-20261206.md`.
- Direct PipeWriter instrumentation records zero-hint versus full-packet span
  requests, Advance and Flush behavior. See
  `instabox-pipewriter-confirm-20261206.md`.
- Deliveries now have duplicate/regression separation, timestamped anomaly
  samples and optional deterministic Payload validation. The unresolved
  ordering evidence is recorded in
  `instabox-publish-writer-ordering-analysis-20261206.md`.
- Bounded forced-fairness Shard scheduling was evaluated over QoS 0/1,
  100/500 subscribers and 64-KiB payloads. It did not produce a repeatable
  ten-percent gain and regressed two critical cells by more than five percent,
  so the scheduling behavior was reverted. The result is recorded in
  `egress-fairness-result-2026-11-26.md`.
- Adaptive Direct/Backlog Egress execution and Flush-completion reuse were
  rejected after short-run gains disappeared under a 5-second warmup /
  20-second measurement comparison. The production implementation was
  removed. The conditional QoS 0 borrowed-input path was not started because
  Payload copy is too small relative to the remaining tail latency. Evidence:
  `egress-adaptive-send-result-2026-11-26.md`.
- The investigation closure, retained tooling/diagnostics and final verification
  record are summarized in `egress-closure-final-2026-11-26.md`. No production
  hot-path performance experiment was retained and no performance-claim matrix
  was published.
- The shard-owned Session Egress, per-Shard timer wheel and Session de-lock
  branch passes correctness, allocation, build, format, supply-chain and NuGet
  consumer gates. Its same-machine development matrix remains blocked:
  MQTTZero throughput retention is below 95% in every development cell, while
  the MQTTnet control also drifted. The branch is not merged and no release is
  prepared. Evidence:
  `shard-owned-egress-timers-2026-11-26.md` and the associated
  `shard-owned-egress-timers-qos*.json` files.
- The next step is alternating same-machine A/B regression investigation with
  stable Broker/client processes. New Egress, fairness or timer-wheel
  optimization must wait until the regression is explained.
- The alternating A/B investigation is complete. The dominant regression is
  `d14f433`, which creates a `MqttZeroShardInvocation<T>` and
  `TaskCompletionSource<T>` for each network PUBLISH crossing from the
  connection reader to its Session Shard. The later `6eca005` de-lock commit is
  neutral, and `ec8ba3f` is not a confirmed throughput cause. Evidence:
  `shard-owned-egress-ab-investigation-2026-11-26.md`.
- QoS0/QoS1 hotpath repair now matches the pre-regression per-message
  allocation profile and restores the primary throughput cells. The branch
  remains blocked by QoS0 tail latency, QoS0 / 100 / 8 KiB throughput and
  several QoS2 tail cells. Evidence: `shard-command-hotpath-2026-11-27.md`.
- The control-frame attribution round explained the remaining QoS 2 tail.
  QoS 2 wrote 100% of its control frames directly on the Shard, one batched
  frame per flush, and each flush could block the Shard for 6–9 ms. Routing
  the PUBREL and PUBCOMP handshake frames through the egress queue changed the
  cell from a 20–41% p99 regression to `-4.0%` throughput at a `1.007` p99
  ratio. PUBACK and PUBREC cannot be queued: a queued PUBREC is overtaken by
  the following DISCONNECT. Evidence:
  `shard-owned-egress-control-diag-2026-11-27.md`.
- The alternating same-machine verdict now passes every planned cell. Against
  `master@ec8ba3f`, QoS 1 / 100 / 64 KiB gained 1.5% at a `0.835`
  delivery-p99 ratio, QoS 2 / 100 / 8 KiB gained 3.4% at `0.885`,
  QoS 0 / 100 / 32 B stayed flat at `1.000`, and QoS 0 / 100 / 8 KiB gained
  9.0% at `0.888`. QoS 1 / 1 / 64 KiB is decidable only with
  `--max-pending 8`, where five rounds give `0.961`. The branch was merged and
  the ordinary release gate is green. Evidence:
  `shard-owned-egress-final2-2026-11-27.md`.
- The MQTTnet comparison was repeated on 2026-11-27 and now records
  `DeliveryLatencyP50/P95/P99/MaxMicroseconds`, which the 2026-11-26 JSON
  lacks. Two cells are at or above parity (`1.040`, `1.029`) and
  QoS 1 / 100 / 64 KiB is still behind (`0.896`). MQTTnet's own absolute
  throughput moved 16–46 percent between the two days, so the samples cannot be
  compared across dates. Evidence: `compare-8core-2026-11-27.md`.
- The same-day comparison was repeated with the benchmark-only raw client to
  remove MQTTnet client overhead. Single-broker throughput rose 1.7–2.6x and
  the three ratios moved to `0.981`, `0.998` and `0.909`, so the two-cell
  parity seen with the MQTTnet client was client-side amplification rather than
  a broker advantage. MQTTZero keeps a lower delivery p99 in all three cells
  (`0.504`, `0.692`, `0.385`). QoS 2 is not covered because the raw client
  implements QoS 0/1 only. Evidence: `compare-8core-raw-client-2026-11-27.md`.
- The 2026-12-01 Linux CPU attribution compared both brokers with
  `dotnet-sampled-thread-time`. MQTTZero's outbound path crosses three layers
  (`EventLoop.DrainAsync` → `EgressScheduler.DrainReadyActorsAsync` →
  `SessionEgress.DrainQueuedMessagesAsync`, 1.8%–2.2% inclusive) where MQTTnet
  uses one send loop. `Flush` and `EnterWriteAsync` are not top hotspots, so
  the single-write-gate candidate stays rejected. Evidence:
  `linux-dev-cpu-attribution-2026-12-01.md`.
- QoS 2 / 100 / 8 KiB now has a formal three-run baseline at a 10 ms publish
  interval: throughput `0.995x`, delivery p99 `2.371x`, broker CPU `1.28x`,
  peak RSS `0.997x`. The interval is required because eMQTT-Bench 0.6.4 ends a
  QoS 2 publish early at interval 0. Evidence:
  `linux-dev-qos2-100-8k-2026-12-01.md`.
- The QoS 2 segment attribution shows the inflight window is not the limit:
  depth p99 is 7–8 against a limit of 32, and raising MaxInflight to 64/128
  moved p99 from 63 ms to 70/101 ms. Inbound PUBLISH → PUBREC is 6 µs at p50,
  while the subscriber-side PUBLISH → PUBREC and PUBREC → PUBCOMP legs are
  4.3/36.7 ms and 1.8/33.6 ms at p50/p99. Evidence:
  `linux-dev-qos2-segment-attribution-2026-12-01.md`.
- The acknowledgement shard wait is now measured: PUBREC p50/p95/p99 is
  61–67 / 307–341 / 748–997 µs and PUBCOMP is 35–48 / 278–426 / 775–1,212 µs,
  about 1%–2% of the 74–186 ms delivery p99. The QoS 1 control keeps all three
  counters at zero because PUBACK still uses the work queue. Cross-shard
  scheduling is not the QoS 2 bottleneck. Evidence:
  `linux-dev-ack-shard-wait-2026-12-01.md`.
- The QoS 2 broker share is 5.9%–7.0%: Ready wait, drain, encode and flush add
  up to 294–355 µs against a 4.5–6.1 ms `Publish→PUBREC` round trip. QoS 1 pays
  629 µs on the same path, so egress did not get slower for QoS 2. Broker-side
  QoS 2 tuning is closed; at that point `compare` could not run QoS 2 because
  the benchmark client was raw without QoS 2 support. Evidence:
  `linux-dev-qos2-egress-share-2026-12-01.md`.
- The raw client now supports QoS 2, and the same cell measures `1.032x`
  throughput, `1.005x` publish p99 and `1.023x` delivery p99. The `2.371x`
  gap is specific to eMQTT-Bench 0.6.4; broker-side QoS 2 work is closed.
  Evidence: `linux-dev-qos2-raw-client-2026-12-01.md`.
- `eng/benchmark/run-raw-matrix.ps1` runs the raw client in an isolated
  process. QoS 2 measures `1.037x` throughput and `1.007x` delivery p99,
  matching the same-process compare (`1.032x` / `1.023x`). It is a
  latency/CPU matrix (single publisher, synchronised publishes), not a
  saturation throughput one. Evidence: `linux-dev-raw-matrix-2026-12-01.md`.
- Multi-publisher runs work after the cross-shard fanout deadlock fix: 5
  concurrent publishers reach 121.3 msg/s on the 2 vCPU host (QoS 1, 8 KiB,
  10 subscribers), about 5x the single publisher rate, and deliveries equal
  publishes times subscribers. Evidence:
  `linux-dev-multi-publisher-2026-12-01.md`.
- A benchmark window now stops only *starting* publishes: in-flight PUBLISHes
  finish their acknowledgement inside a budget shared with the subscriber
  drain (30 s by default), and a stage that exceeds it fails instead of being
  counted. The delivery-integrity gate and the repetition policy therefore use
  completed publishes (`PublishedMessages`); `MeasurementSentMessages` is
  diagnostic only. Raw-client writes still do not follow the caller's
  cancellation (10 s write timeout), because a cancelled flush can leave the
  `PipeWriter` mid-packet and stall the next publish.
- The QoS1 / 32 B replay with five publishers removes the old single-publisher
  interpretation: `100` subscribers is already `1.240x` MQTTnet, while `1` and
  `500` remain locally variable. PUBACK stage diagnostics account for only a
  few hundred microseconds against the main cell's publish RTT, so the direct
  PUBACK candidate was rejected before production implementation. Evidence:
  `linux-dev-qos1-32-puback-2026-12-01.md`.
- A later direct-PUBACK implementation achieved a 100% direct-write hit rate
  and reduced diagnostic queue wait from `14 us` to `1 us`, but reached only
  `0.875x` MQTTnet throughput and `1.125x` delivery p99 on the single-subscriber
  Linux cell. The candidate was removed. Evidence:
  `linux-dev-qos1-direct-puback-rejection-2026-12-01.md`.
- The 27-cell raw matrix plus a five-cell formal rerun shows QoS 0 ahead
  everywhere (1.015–1.480x), QoS 1 32 B behind by 12–21% and QoS 2 32 B
  delivery p99 behind by 1.5–1.9x. The matrix also exposed and fixed three
  client issues: an unbounded pending byte budget, a warmup off-by-one and
  cross-cell GC pressure. Evidence: `linux-dev-full-matrix-2026-12-01.md`.
- The single-subscriber QoS1 RTT attribution is mixed. `IOQueueCount=1`
  improves MQTTZero from `0.870x` to `0.901x` MQTTnet, loopback packet p50
  differs by `6.2 us`, and a stable in-memory Pipe sample is `29.8 us` at p50.
  Neither topology, Broker pipeline nor Kestrel alone explains the result, and
  no MQTTZero-specific method enters the top ten CPU samples. The RTT runner
  now defaults to 5,000 samples with a 60-second timeout; timed-out runs are
  marked incomplete and exit with code 2. Evidence:
  `linux-dev-qos1-single-rtt-attribution-2026-12-01.md`.
- Raw client acknowledgement attribution now separates PUBLISH write, PUBACK
  observation and publish-call resume. At `1 Shard / 1 IOQueue`, write p50 is
  `18 us` for both brokers and resume p50 is `2-3 us`; the remaining gap is the
  write-complete -> PUBACK-observed interval (`46 us` versus `37 us`). Joint
  Broker diagnostics account for only about `11 us` p50 inside MQTTZero, so the
  remaining cost is primarily transport/thread scheduling rather than the
  measured decode, route, acknowledgement-queue or write stages.
- The QoS1 / 100 / 8 KiB CPU ratio is window-sensitive. In one process at
  20 publishes/s, CPU per 1,000 deliveries peaks around `10-15 s` at `128 ms`
  (MQTTZero) and `101 ms` (MQTTnet), then settles to `64-66` and `62-64 ms`
  over `25-55 s`, a `1.027x` ratio. `libclrjit` is `23.2%` of MQTTZero's
  fresh-process CPU samples versus `17.6%` for MQTTnet, and 100 idle
  connections cost `0.7%` of one core, so there is no idle spin. CPU
  comparisons must warm up for at least 25 s and sample at least 30 s.
  Evidence: `linux-dev-qos1-cpu-attribution-2026-12-02.md`.
- The 64 KiB tail-latency gap did not reproduce: three fresh rounds at
  `100 subscribers / 64 KiB` give `p50/p95/p99 = 15/22/26 ms` against MQTTnet's
  `14/22/27 ms`. The earlier `25/33` versus `21/25` sample is retired. Egress
  batching stays at one message and the flush queue peaks at 100 sessions, so
  the fan-out is queueing normally. Evidence:
  `linux-dev-tail-latency-attribution-2026-12-02.md`.
- The QoS 2 / 32 B gap reproduces only on the delivery side: Broker
  `PUBLISH → PUBREC` is `2/6/11 µs`, acknowledgement shard wait is `3/19/25 µs`
  and the outbound write is `2/5/6 µs`, yet the subscriber sees the message at
  `149/263 µs` against MQTTnet's `74/136 µs`. Routing PUBREL inline instead of
  re-queuing it removes about `14 µs` at p99; the rest is client-side and is
  left open with that evidence. A follow-up client histogram shows the
  subscriber answers PUBREC in `3/20/29 µs` for both brokers, `EventLoopShards=1`
  changes nothing and `IOQueueCount=1` is slightly worse, so the remaining
  ~130 µs sits between the Broker write and the subscriber read (Kestrel pipe to
  socket callback plus loopback), outside the application code.
- Non-persistent sessions now deliver QoS 2 on the first PUBLISH instead of
  waiting for PUBREL, with duplicate PUBLISH still answering PUBREC only and
  retained or stored messages keeping the old path. Single-subscriber delivery
  p99 falls from `277` to `159 µs` (`1.12x` MQTTnet, was `1.93x`) and
  100-subscriber p99 from `7,527` to `4,846 µs` (`0.98x`), with zero
  regressions, duplicates or missing deliveries. Single-subscriber throughput
  stays at `0.89x` because the publish call still waits for the PUBREL/PUBCOMP
  leg.
- Writing PUBCOMP directly when the egress is idle (instead of forcing the
  coalescing queue) moved 145k→296k control frames onto the direct path but left
  publish p50 at `145-149 µs` and throughput at `6,342/s`, so the remaining
  PUBREL/PUBCOMP cost is kernel/client round-trip time. The change was reverted.
- An intermittent `malformed MQTT packet` in the QoS1 / 32 B smoke cell was a
  PUBACK with packet identifier 0: `DispatchQosOnePublishAsync` released the
  lease before reading `lease.PacketIdentifier`, and the in-flight work item
  could drop the last reference first, zeroing the identifier. The identifier is
  now captured at entry, acknowledgement senders reject 0, and 30 concurrent
  plus 5 single smoke runs pass. Evidence:
  `linux-dev-qos1-ack-identity-2026-12-02.md`.
- `codec-0.3.0-alpha.1.*`
- `routing-0.3.0-alpha.1.*`
- `memory-transport-0.3.0-alpha.1.*`
- `codec-0.4.0-alpha.1.*`
- `routing-0.4.0-alpha.1.*`
- `memory-transport-0.4.0-alpha.1.*`
- `codec-0.4.1-alpha.1.*`
- `codec-header-medium-0.4.1-alpha.1.*`
- `fanout-0.4.1-alpha.1.*`
- `queue-0.4.1-alpha.1.*`
- `payload-copy-0.4.1-alpha.1.*`
- `routing-0.4.1-alpha.1.*`
- `shared-routing-0.4.1-alpha.1.*`
- `memory-transport-0.4.1-alpha.1.*`

## 0.4.1 优化结果

- Header-only MediumRun 的六个场景均值约 `32.13–35.62 ns`、中位数约 `32.05–33.67 ns`，全部 `0 B/op`。连续 Span 写入消除了旧实现中 8 KiB 单段约 66 ns 的异常退化。
- ShortRun 中 Header-only 对 MQTTnet 的比值约为 `0.89–1.09`。MediumRun 跨运行数据仍显示小报文和 64 KiB 多段场景约 `1.07–1.14` 倍；`≤1.05x` 尚未稳定达成。
- 1000 个相同 Topic Filter 的路由约 `10.19 us`，全部 `0 B/op`，相对 0.4 的约 `18.33 us` 提升约 44%。
- 共享订阅按 1/100/1000 候选分别约 `109.7 ns`、`2.39 us`、`24.48 us`，全部 `0 B/op`，运行时不再创建去重字典或列表。
- QoS 0 的 1/10/100 订阅者扇出约 `182 ns`、`1.48 us`、`16.78 us`；QoS 1 约 `268 ns`、`2.09 us`、`22.72 us`，全部 `0 B/op`。
- 队列深度 1/1000 的完整 Enqueue+Dequeue 分别约 `4.87 ns`、`6.14 us`，全部 `0 B/op`。
- 8 KiB 内存 Transport QoS 0 约 `317.4 ns`，全部 `0 B/op`；同工作负载 MQTTnet codec+match 基线约 `463.7 ns` 且每次分配约 `8368 B`。
- 32 B、8 KiB、64 KiB 的 Payload 复制下界分别约 `2.07 ns`、`56.9 ns`、`1.17 us`。
- 公平 Full Writer ShortRun 为约 `48 / 109 / 1341 ns`（32 B / 8 KiB / 64 KiB），仍未在所有场景优于 MQTTnet，也尚未稳定优于 0.4 的旧 Writer 基线。生产发送路径继续使用已通过协议测试的通用 Encode。
- 控制包属性编码和 CONNACK/DISCONNECT 直接写入使 1000 轮控制包分配哨兵从 `624000 B` 降至 `0 B`。

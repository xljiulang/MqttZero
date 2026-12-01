# Linux Development QoS1 Single-Subscriber RTT Attribution

> Parent index: [Performance baselines](README.md)

## Decision

The result is **mixed**.

No single network, topology, broker-pipeline or client-scheduling category
explains the complete `QoS1 / 1 Publisher / 1 Subscriber / 32 B` result:

- Reducing Kestrel `IOQueueCount` from `2` to `1` improves MQTTZero from
  `0.870x` to `0.901x` MQTTnet. The topology matters, but `1/1` does not meet
  the `0.95x` topology-only gate.
- The loopback PUBLISH -> PUBACK packet p50 is `36.0 us` for MQTTZero and
  `29.8 us` for MQTTnet, a `6.2 us` difference.
- The stable 5,000-message in-memory Pipe sample is `29.8 us` at p50. That is
  above the `20 us` threshold for "Kestrel/loopback dominates", but below the
  `55 us` threshold for treating the Broker pipeline as the primary cause.
- Client acknowledgement attribution rules out the final `TaskCompletionSource`
  continuation as the main cause: publish-call resume p50 is `2-3 us` for both
  brokers. The gap remains in the PUBLISH write-complete -> PUBACK-observed
  interval.
- Broker QoS1 diagnostics measure only about `11 us` p50 inside the managed
  Broker path. Decode, inbound enqueue, routing/PUBACK submission, control-queue
  wait and PUBACK write therefore do not explain most of the `46 us` client
  acknowledgement interval.
- The 15-second CPU traces do not place a MQTTZero-specific application method
  in the top ten exclusive samples. Thread-pool waits, Pipe waits, socket
  operations and their continuations dominate both brokers.

This investigation therefore does not justify another production hot-path
change. The branch contains internal diagnostics and benchmark tooling only.
It is intentionally not merged or pushed.

## Machine

### Linux development server

- Ubuntu 24.04.4 LTS, kernel `6.8.0-138-generic`, KVM.
- AMD EPYC 7K62, 2 vCPU, one thread per core, single NUMA node.
- .NET SDK `10.0.115`; runtime `10.0.15`.
- Results are development evidence only, not capacity claims.

### Local validation host

- Windows host with Intel Core i5-12450H, 8 physical / 12 logical cores.
- .NET SDK `10.0.115`; runtime `10.0.15`.
- Used only to validate the in-memory Pipe runner.

## Branch And Commits

- Base `master`: `2a926d7`.
- Branch: `perf/qos1-single-rtt-attribution`.
- Runtime/tooling implementation: `d35dfd9`.
- No public API, MQTT wire, Dashboard, configuration default or package version
  change is part of this investigation.

## Commands

The Raw comparison used one publisher, synchronized QoS 1 publishes, one
subscriber, 32-byte payloads, 5-second warm-up, 20-second measurement and three
alternating repetitions:

```powershell
pwsh ./eng/benchmark/run-raw-matrix.ps1 `
  -SshConfigPath D:\ssh\tencent\linux-dev.json `
  -Qos 1 -Subscribers 1 -Payload 32 -Repetitions 3 `
  -Warmup 5 -Seconds 20 -Publishers 1 -MaxPending 1024 `
  -EventLoopShards <1|2> -IoQueueCount <1|2>
```

MQTTZero and MQTTnet used the same Kestrel `IOQueueCount`. MQTTZero alone used
the requested Event Loop Shard count.

The in-memory runner command was:

```powershell
dotnet MqttZero.BrokerBenchmarks.dll rtt `
  --payload 32 --warmup 1000 --count 5000 `
  --timeout-seconds 60 `
  --event-loop-shards 2 `
  --output linux-inmemory-rtt-5000.json
```

CPU traces were collected with `dotnet-trace 10.0.750501`:

```bash
dotnet-trace collect \
  --profile dotnet-sampled-thread-time \
  --process-id "$broker_pid" \
  --duration 00:00:15 \
  --output broker-cpu.nettrace
```

Packet capture used `tcpdump` on loopback. PUBLISH/PUBACK pairs were matched by
TCP stream and MQTT packet identifier. Raw pcap and nettrace files remain on the
Linux server because their combined size is hundreds of megabytes.

## Topology Matrix

| Shard / IOQueue | MQTTZero msg/s | MQTTnet msg/s | Throughput ratio | MQTTZero publish p50 | MQTTnet publish p50 | MQTTZero delivery p99 | MQTTnet delivery p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2 / 2 | 12,465.00 | 14,330.02 | 0.870x | 74 us | 64 us | 179 us | 167 us |
| 1 / 1 | 12,683.66 | 14,083.99 | 0.901x | 72 us | 64 us | 189 us | 181 us |
| 1 / 2 | 12,448.11 | 14,338.02 | 0.868x | 73 us | 64 us | 178 us | 173 us |
| 2 / 1 | 12,675.43 | 14,115.55 | 0.898x | 71 us | 64 us | 186 us | 177 us |

`IOQueueCount=1` is the only repeatable topology improvement. Event Loop Shard
count has little effect once the IO queue count is fixed.

Raw per-round throughput values, shown as MQTTZero / MQTTnet:

| Shard / IOQueue | Round 1 | Round 2 | Round 3 |
|---|---:|---:|---:|
| 2 / 2 | 12,560.02 / 14,462.00 | 12,354.37 / 14,254.12 | 12,465.00 / 14,330.02 |
| 1 / 1 | 12,683.66 / 14,132.71 | 12,602.16 / 14,083.99 | 12,739.12 / 14,058.16 |
| 1 / 2 | 12,477.02 / 14,272.72 | 12,402.08 / 14,338.02 | 12,448.11 / 14,363.59 |
| 2 / 1 | 12,642.61 / 14,115.55 | 12,752.92 / 14,374.49 | 12,675.43 / 13,785.68 |

Every matrix run reported zero failed operations, missing deliveries, duplicate
deliveries, sequence regressions and unsequenced deliveries.

Resource medians for the uninstrumented CPU-trace topology (`2/2`):

| Broker | Broker CPU | Peak RSS | Peak PSS |
|---|---:|---:|---:|
| MQTTZero | 105.6% | 97.0 MiB | 61.4 MiB |
| MQTTnet | 102.1% | 93.6 MiB | 58.1 MiB |

## In-Memory Pipe RTT

The runner uses a real `MqttZeroBroker`, two memory-duplex `Pipe` connections and
no TCP/Kestrel transport. The publisher performs one QoS 1 PUBLISH and waits
for its matching PUBACK before the next sample. The subscriber uses QoS 0 so
the receiving side does not add an acknowledgement path to the measurement.

| Host | Warm-up | Measured | p50 | p95 | p99 | Allocation | Integrity |
|---|---:|---:|---:|---:|---:|---:|---|
| Windows | 1,000 | 20,000 | 40.3 us | 62.0 us | 86.4 us | 33,341,456 B | complete |
| Windows | 1,000 | 5,000 | 36.1 us | 55.1 us | 90.0 us | 6,518,216 B | complete |
| Linux | 1,000 | 5,000 | 29.8 us | 45.9 us | 65.4 us | 6,520,096 B | complete |

The allocation value is the benchmark-process delta and includes its
measurement storage and synchronization. It is not a broker hot-path
allocation claim.

### Runner limitation

Repeated 20,000-message runs can stall nondeterministically in the same-process
Pipe harness. A valid Windows 20,000-message run completed with the metrics
above. A later Windows retry stalled between 2,000 and 4,000 records, and a Linux
retry stalled at approximately 15,000 records. A stack dump showed both MQTT
readers waiting on their Pipes and no runnable Event Loop work.

The 5,000-message samples are therefore the stable evidence used for the RTT
classification. The 20,000-message command remains the requested benchmark
shape, but its lack of repeatability is a harness limitation and not hidden or
presented as proof that the requested shape is repeatable.

### Harness closure

The runner now defaults to 5,000 measured messages and a 60-second total
timeout. A timed-out run writes a JSON result with `Complete=false` and a
`FailureReason`, then exits with code `2`. A 20,000-message run remains
available through an explicit `--count 20000`; it is no longer the default
shape that can leave an interactive process waiting indefinitely.

This closes the benchmark-tool issue without changing Broker production code.

## Client Acknowledgement Attribution

The Raw client can now optionally record three QoS1 segments without changing
the normal benchmark path:

- PUBLISH call start -> PUBLISH bytes flushed.
- PUBLISH bytes flushed -> PUBACK observed by the receive loop.
- PUBACK observed -> the synchronous publish call resumes.

The `1 Shard / 1 IOQueue` workload used 5-second warm-up, 20-second measurement,
one publisher, one subscriber, 32-byte payloads and three alternating
repetitions:

```powershell
pwsh ./eng/benchmark/run-raw-matrix.ps1 `
  -SshConfigPath D:\ssh\tencent\linux-dev.json `
  -Qos 1 -Subscribers 1 -Payload 32 -Repetitions 3 `
  -Warmup 5 -Seconds 20 -Publishers 1 -MaxPending 1024 `
  -EventLoopShards 1 -IoQueueCount 1 -EnableClientTiming
```

| Broker | Throughput msg/s | Publish p50/p95/p99 | Delivery p50/p95/p99 | Broker CPU | Peak RSS |
|---|---:|---:|---:|---:|---:|
| MQTTZero | 12,571.28 | 73/115/170 us | 86/123/186 us | 102.3% | 96.7 MiB |
| MQTTnet | 14,163.66 | 63/102/159 us | 78/110/175 us | 97.1% | 93.8 MiB |

The throughput ratio is `0.888x`.

Client timing medians:

| Broker | Write p50 | Ack p50/p95/p99 | Resume p50/p95/p99 |
|---|---:|---:|---:|
| MQTTZero | 18 us | 46/85/132 us | 3/19/25 us |
| MQTTnet | 18 us | 37/75/120 us | 3/18/25 us |

Per-round Raw client timing:

| Round | Broker | Write p50 | Ack p50/p95/p99 | Resume p50/p95/p99 | Max resume |
|---:|---|---:|---:|---:|---:|
| 1 | MQTTZero | 18 us | 45/85/132 us | 3/17/25 us | 4,225 us |
| 1 | MQTTnet | 18 us | 37/75/121 us | 3/18/25 us | 2,450 us |
| 2 | MQTTZero | 18 us | 46/87/132 us | 3/19/25 us | 1,199 us |
| 2 | MQTTnet | 18 us | 35/73/115 us | 2/18/25 us | 775 us |
| 3 | MQTTZero | 18 us | 46/85/129 us | 3/19/25 us | 1,622 us |
| 3 | MQTTnet | 18 us | 37/75/120 us | 3/18/25 us | 799 us |

The write and resume segments are effectively equal. The p50 gap between
write completion and PUBACK observation is `8-11 us`, consistent with the pcap
difference and with the remaining Raw delivery p50 difference. This excludes
the benchmark client's final task continuation as the dominant bottleneck.

All runs had zero failed operations, missing deliveries, duplicate deliveries
and sequence regressions. The smoke run used only to validate the summary
layout is not a performance result.

## Broker Acknowledgement Attribution

The existing MQTTZero diagnostics were enabled together with Raw client timing
for one 5-second warm-up / 20-second diagnostic run. Broker snapshots were
written every five seconds. The FANOUT probe itself changes CPU and memory, so
this round is used only for stage attribution and not for a performance gate.

```powershell
pwsh ./eng/benchmark/run-raw-matrix.ps1 `
  -SshConfigPath D:\ssh\tencent\linux-dev.json `
  -Qos 1 -Subscribers 1 -Payload 32 -Repetitions 1 `
  -Warmup 5 -Seconds 20 -Publishers 1 -MaxPending 1024 `
  -EventLoopShards 1 -IoQueueCount 1 `
  -EnableClientTiming -EnableBrokerDiagnostics `
  -FanoutProbeMilliseconds 5000
```

Client-side segments from the same diagnostic run:

| Broker | Write p50 | Ack p50/p95/p99 | Resume p50/p95/p99 |
|---|---:|---:|---:|
| MQTTZero | 18 us | 46/85/126 us | 3/20/26 us |
| MQTTnet | 18 us | 36/75/120 us | 2/18/25 us |

MQTTZero Broker segments:

| Stage | p50 | p95 | p99 |
|---|---:|---:|---:|
| PUBLISH decode | 1 us | 2 us | 4 us |
| PUBLISH -> inbound queued | 3 us | 5 us | 12 us |
| Inbound queued -> PUBACK submitted | 1 us | 2 us | 4 us |
| PUBACK control queue wait | 6 us | 13 us | 28 us |
| PUBACK write | 1 us | 2 us | 5 us |

The sequential Broker approximation is `11/22/49 us` at p50/p95/p99. It is
derived from separate percentiles, so it is not an exact latency sum. Even at
p99, roughly `77 us` of the MQTTZero client's `126 us` acknowledgement interval
is outside these managed Broker stages. PUBACK control-queue wait is the largest
measured Broker component, but the direct-write experiment already showed that
removing it does not improve this synchronous single-subscriber workload.

This leaves Kestrel socket completion, loopback scheduling, connection read
wake-up and test-client scheduling as the remaining mixed cost. There is no new
production optimization justified by this round.

## Loopback Packet Capture

The `2/2` workload was captured in plaintext on loopback:

| Broker | Sized QoS1 pairs | PUBLISH -> PUBACK p50 | p95 | p99 | Mean |
|---|---:|---:|---:|---:|---:|
| MQTTZero | 280,387 | 36.0 us | 72.0 us | 129.0 us | 42.1 us |
| MQTTnet | 125,016 | 29.8 us | 71.0 us | 114.0 us | 36.8 us |

The p50 difference is `6.2 us`; p99 differs by `15 us`. The corresponding Raw
client delivery p50 values were `84 us` and `75 us`, leaving about `3 us` of
the p50 difference outside this packet-level interval. This is evidence of a
mixed network/service and client/user-space scheduling difference.

Remote evidence paths:

```text
/home/ubuntu/mqttzero-dev/pcap-single1/loopback.pcap
/home/ubuntu/mqttzero-dev/pcap-single1-mqttnet2/loopback.pcap
```

The MQTTZero pcap is approximately 117 MiB. The MQTTnet capture reached the
configured 500,000-packet limit, so its 125,016 sized pairs are the prefix used
for this comparison.

## CPU Trace

The 15-second trace files were generated for both brokers:

```text
/home/ubuntu/mqttzero-dev/raw-matrix/qos1-s1-rtt-cpu-trace-15-retry/results/qos1/qos1-subs1-payload32/repetition-1/mqttzero/broker-cpu-trace-top50.txt
/home/ubuntu/mqttzero-dev/raw-matrix/qos1-s1-rtt-cpu-trace-15-retry/results/qos1/qos1-subs1-payload32/repetition-1/mqttnet/broker-cpu-trace-top50.txt
```

No MQTTZero application method enters the top ten exclusive samples. The most
visible MQTTZero application entries are:

| Method | Inclusive | Exclusive |
|---|---:|---:|
| `MqttZeroEventLoop.DrainAsync` | 0.58% | 0.01% |
| `SocketConnection.DoSend` | 2.29% | 0.01% |
| `MqttZeroBroker.RunConnectionAsync` | 0.50% | 0.01% |
| `MqttZeroSessionEgress.DrainQueuedMessagesAsync` | 0.09% | 0.01% |
| `MqttZeroBroker.EnqueueInboundAsync` | 0.09% | 0.00% |

MQTTnet shows the same shape: ThreadPool, semaphore, monitor and socket wait and
continuation methods dominate. There is no MQTTZero-only top-ten method that can
be selected as the next optimization candidate from this trace.

## Artifact Index

Local Raw results:

```text
artifacts/raw-matrix/qos1-s1-rtt-topology-2x2-trace/
artifacts/raw-matrix/qos1-s1-rtt-topology-1x1/
artifacts/raw-matrix/qos1-s1-rtt-topology-1x2-retry/
artifacts/raw-matrix/qos1-s1-rtt-topology-2x1-retry/
artifacts/raw-matrix/qos1-s1-rtt-cpu-trace-15-retry/
artifacts/raw-matrix/qos1-s1-client-wakeup-20261201-retry/
artifacts/raw-matrix/qos1-s1-client-timing-smoke-20261201/
artifacts/raw-matrix/qos1-s1-joint-attribution-20261201-retry2/
artifacts/raw-matrix/qos1-s1-joint-timing-smoke-20261201/
```

In-memory RTT results:

```text
artifacts/single-rtt-full-local.json
artifacts/qos1-single-rtt/windows-rtt-5000-current.json
artifacts/qos1-single-rtt/linux-inmemory-rtt-5000.json
artifacts/qos1-single-rtt/default-count.json
artifacts/qos1-single-rtt/timeout-contract.json
```

These paths are ignored performance artifacts. The tracked report records the
commands, raw values, medians, integrity and final attribution.

## Next Step

Do not reopen direct PUBACK writes, larger batches, a unified connection writer,
the Shard Egress Multiplexer or forced fairness based on this result. The client
task continuation is not the gap. A future step should attribute the remaining
write-complete -> PUBACK-observed interval between Kestrel socket completion,
Broker inbound work and PUBACK egress. Until that narrower measurement is
repeatable, production changes would not have a single confirmed target.

# PUBLISH PipeWriter Layout BenchmarkDotNet

## Decision

The 64-KiB PUBLISH Writer microbenchmark does not support the hypothesis that
the whole-packet single span is inherently slower under high fanout.

At 100 subscribers, `SingleSpan` was the fastest layout for both exact packet
sizes and both sequential and concurrent fanout. The observed Broker-level
`QoS0/100/64-KiB` regression therefore cannot be explained by this isolated
Writer layout alone.

## Environment

- BenchmarkDotNet 0.15.8
- .NET 10.0.15, X64 RyuJIT
- Windows 11
- Intel Core i5-12450H, 12 logical / 8 physical cores
- InProcessEmitToolchain, 10 warmups and 15 measured iterations
- MQTT 5, QoS 0, empty Properties
- `System.IO.Pipelines.Pipe` with `MemoryPool<byte>.Shared`,
  128-KiB minimum segments and a 16-MiB pause threshold
- One PUBLISH and one `FlushAsync` per subscriber

The InProcess toolchain is required because this repository retains multiple
historical copies of `MqttZero.Benchmarks.csproj` under `artifacts/`; the default
BenchmarkDotNet subprocess project discovery rejects the non-unique project
name.

## Matrix

- Layouts: `SingleSpan`, `HeaderThenPayload`, `StreamingEncode`
- Size modes:
  - `Packet64KiB`: complete encoded PUBLISH is exactly `65,536` bytes;
  - `Payload64KiB`: Payload is `65,536` bytes, encoded PUBLISH is `65,567`
    bytes.
- Subscribers: `1`, `100`
- Fanout: sequential and concurrent
- Total: 24 BenchmarkDotNet cases

All three layouts produced byte-identical PUBLISH packets in the setup
validator.

## Results

Lower values are better. Ratios use `SingleSpan = 1.00`.

| Fanout | Subscribers | Size | Layout | Mean | Error | StdDev | Ratio |
|---|---:|---|---|---:|---:|---:|---:|
| Concurrent | 1 | Packet64KiB | SingleSpan | 2.104 us | 0.112 us | 0.093 us | 1.00 |
| Concurrent | 1 | Packet64KiB | HeaderThenPayload | 2.118 us | 0.089 us | 0.083 us | 1.01 |
| Concurrent | 1 | Packet64KiB | StreamingEncode | 2.242 us | 0.033 us | 0.028 us | 1.07 |
| Concurrent | 1 | Payload64KiB | SingleSpan | 2.060 us | 0.047 us | 0.039 us | 1.00 |
| Concurrent | 1 | Payload64KiB | HeaderThenPayload | 2.052 us | 0.038 us | 0.033 us | 1.00 |
| Concurrent | 1 | Payload64KiB | StreamingEncode | 2.163 us | 0.032 us | 0.028 us | 1.05 |
| Concurrent | 100 | Packet64KiB | SingleSpan | 199.497 us | 3.328 us | 3.113 us | 1.00 |
| Concurrent | 100 | Packet64KiB | HeaderThenPayload | 205.242 us | 2.850 us | 2.380 us | 1.03 |
| Concurrent | 100 | Packet64KiB | StreamingEncode | 215.224 us | 2.289 us | 2.029 us | 1.08 |
| Concurrent | 100 | Payload64KiB | SingleSpan | 200.222 us | 5.387 us | 5.039 us | 1.00 |
| Concurrent | 100 | Payload64KiB | HeaderThenPayload | 203.245 us | 1.855 us | 1.735 us | 1.02 |
| Concurrent | 100 | Payload64KiB | StreamingEncode | 214.771 us | 2.792 us | 2.612 us | 1.07 |
| Sequential | 1 | Packet64KiB | SingleSpan | 1.900 us | 0.020 us | 0.019 us | 1.00 |
| Sequential | 1 | Packet64KiB | HeaderThenPayload | 1.993 us | 0.063 us | 0.059 us | 1.05 |
| Sequential | 1 | Packet64KiB | StreamingEncode | 2.185 us | 0.034 us | 0.032 us | 1.15 |
| Sequential | 1 | Payload64KiB | SingleSpan | 2.009 us | 0.145 us | 0.136 us | 1.00 |
| Sequential | 1 | Payload64KiB | HeaderThenPayload | 1.959 us | 0.060 us | 0.053 us | 0.98 |
| Sequential | 1 | Payload64KiB | StreamingEncode | 2.068 us | 0.031 us | 0.027 us | 1.03 |
| Sequential | 100 | Packet64KiB | SingleSpan | 195.961 us | 2.082 us | 1.948 us | 1.00 |
| Sequential | 100 | Packet64KiB | HeaderThenPayload | 203.029 us | 1.863 us | 1.651 us | 1.04 |
| Sequential | 100 | Packet64KiB | StreamingEncode | 214.842 us | 2.084 us | 1.740 us | 1.10 |
| Sequential | 100 | Payload64KiB | SingleSpan | 196.649 us | 1.903 us | 1.589 us | 1.00 |
| Sequential | 100 | Payload64KiB | HeaderThenPayload | 204.430 us | 3.198 us | 2.835 us | 1.04 |
| Sequential | 100 | Payload64KiB | StreamingEncode | 216.311 us | 3.973 us | 3.717 us | 1.10 |

## Findings

- At 100 subscribers, `SingleSpan` saves about 2%-4% over
  `HeaderThenPayload` and 7%-10% over `StreamingEncode`.
- Concurrent fanout did not expose a large-buffer contention reversal:
  `SingleSpan` remained fastest for both size modes.
- Streaming Encode was consistently the slowest at 100 subscribers.
- The 100-connection concurrent cases completed about 100 ThreadPool work
  items per invocation, as expected from one asynchronous pipe flush per
  connection. Measured lock contention remained effectively zero.
- The only result where another layout beat `SingleSpan` was the sequential
  single-subscriber Payload case: HeaderThenPayload was 2.5% faster. Concurrent
  single-subscriber measurement was neutral, so this is not a stable 100-client
  crossover.

MemoryDiagnoser reported only small managed allocations because Pipe buffers
come from `MemoryPool<byte>.Shared`; its `Allocated` column does not include
rented pooling traffic.

## Follow-Up

The next investigation of the real `QoS0 / 100 / 64-KiB` Broker regression
should focus on factors outside Writer layout:

- one-message Egress batches and per-message Flush frequency;
- Kestrel output Pipe and socket scheduling;
- per-session Egress actor and write-gate timing;
- allocation and cache behavior from 100 independent output pipes;
- packet-size and batch-budget discontinuities.

No production Writer behavior is changed by this benchmark.

## Reproduction

```powershell
dotnet build .\benchmarks\MqttZero.Benchmarks\MqttZero.Benchmarks.csproj `
    -c Release --no-restore

dotnet run -c Release --no-build `
    --project .\benchmarks\MqttZero.Benchmarks\MqttZero.Benchmarks.csproj `
    -- --filter '*PublishPipeWriterLayoutBenchmarks*'
```

The local run completed all 24 cases in 8 minutes 07 seconds. Raw generated
files are under the ignored `BenchmarkDotNet.Artifacts/results/` directory:

```text
MqttZero.Benchmarks.PublishPipeWriterLayoutBenchmarks-report-github.md
MqttZero.Benchmarks.PublishPipeWriterLayoutBenchmarks-report.csv
MqttZero.Benchmarks.PublishPipeWriterLayoutBenchmarks-report.html
```

Instabox could not be used for the repeat because the configured SSH proxy
rejected public-key authentication. A Tencent Linux attempt was stopped before
the first case converged after 59 measured iterations, so it is not reported as
evidence.

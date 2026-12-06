# Kestrel Pool Benchmark After Owner Isolation

## Environment

- Commit: `ef455eb`
- Host: local development machine
- BenchmarkDotNet: `0.15.8`
- Runtime: `.NET 10.0.15`
- Job: `ShortRun`, in-process emit
- Warmup: 3 iterations
- Measurement: 3 iterations

Command:

```powershell
dotnet run -c Release --project benchmarks/MqttZero.Benchmarks `
  --no-build -- --filter '*KestrelMemoryPoolBenchmarks*'
```

## Results

| Payload | MQTTZero pool | Shared pool | Custom allocation | Shared allocation |
|---|---:|---:|---:|---:|
| 1 KiB | 16.999 ns | 9.368 ns | 40 B/op | 24 B/op |
| 8 KiB | 15.999 ns | 9.426 ns | 40 B/op | 24 B/op |
| 64 KiB | 15.819 ns | 9.135 ns | 40 B/op | 24 B/op |

The custom pool is approximately `1.68x-1.82x` slower than Shared for a
single-threaded Rent/Dispose microbenchmark after owner objects were made
non-reusable. The extra `16 B/op` corresponds to the separate owner object
required to prevent stale `Dispose` calls from returning a newer lease's
buffer.

## Interpretation

This result replaces the earlier owner-reuse measurement that reported
approximately `4.7 ns/op` and `0 B/op`. That result was not lifetime-safe.

The microbenchmark now shows that array pooling alone does not make the custom
pool faster than Shared. Any future owner-reuse optimization must preserve
generation-safe disposal; optimizing only the atomic return check is
insufficient.

This is a ShortRun microbenchmark and does not by itself reject the pool. The
remaining decision must use end-to-end Broker CPU, throughput, p99, and RSS
with identical transport settings.

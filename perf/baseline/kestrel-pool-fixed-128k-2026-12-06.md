# Fixed 128 KiB Kestrel Pool Result

## Scope

- Branch: `refactor/kestrel-pool-fixed-128k`
- Baseline: system `MemoryPool<byte>.Shared`
- No `master` performance comparison was run.
- No Instabox A/B was run because performance work moved back to the
  Shared-style owner path after the first short precheck.

The custom transport pool remains fixed at eight buckets:
`1/2/4/8/16/32/64/128 KiB`. Requests above 128 KiB use
`MemoryPool<byte>.Shared`.

## Root Cause

The first 8 KiB comparison showed custom Rent/Dispose at `16.89 ns` against
Shared at `10.48 ns`. The custom pool itself was not the bottleneck:

| Payload | Custom raw TryRent/Return | ArrayPool raw Rent/Return |
|---:|---:|---:|
| 8 KiB | `5.66 ns/op` | `6.46 ns/op` |
| 64 KiB | `5.42 ns/op` | `6.17 ns/op` |
| 128 KiB | `5.61 ns/op` | `7.52 ns/op` |

The measured custom raw pool has zero allocation and was faster than the
system pool at every tested size.

The difference was in owner lifetime. The custom owner used
`Interlocked.Exchange(ref _buffer, null)` on every Dispose. The system
`ArrayMemoryPoolBuffer.Dispose` uses a plain read, null assignment and return.
Replacing the atomic exchange with the same sequential-idempotent pattern
reduced the controlled 8 KiB measurement from `16.89 ns` to `9.98 ns`
against Shared at `8.80 ns`.

The owner now matches the system Shared semantics: repeated sequential
`Dispose` returns the array once; concurrent double Dispose is not supported.
The owner object remains non-reusable and is exactly `24 B/op`.

## Final MediumRun

Host:

- Windows 11
- Intel Core i5-12450H, 12 logical / 8 physical cores
- .NET 10.0.15, X64 RyuJIT
- BenchmarkDotNet 0.15.8, `MediumRun`

| Payload | Custom | Shared | Custom / Shared | Allocated |
|---:|---:|---:|---:|---:|
| 1 KiB | `9.417 ns` | `9.995 ns` | `0.942x` | `24 B` |
| 8 KiB | `11.551 ns` mean / `10.665 ns` median | `10.489 ns` mean / `10.152 ns` median | `1.101x` mean / `1.051x` median | `24 B` |
| 64 KiB | `10.594 ns` | `10.035 ns` | `1.056x` | `24 B` |
| 128 KiB | `10.472 ns` | `9.634 ns` | `1.087x` | `24 B` |

The 8 KiB mean contains one `18.06 ns` iteration; its median is within about
five percent of Shared. All custom paths allocate only the 24-byte owner.

The dedicated fallback benchmark measured:

| Path | Mean | Median | Allocated |
|---|---:|---:|---:|
| Custom wrapper -> Shared fallback | `12.07 ns` | `11.79 ns` | `24 B` |
| Direct Shared MemoryPool | `12.37 ns` | `9.66 ns` | `24 B` |

Fallback mean is effectively at parity; both paths have high variance.

## Decision

- Keep the fixed 128-KiB static pool, singleton MemoryPool and Shared-style
  owner lifetime.
- Do not restore atomic owner disposal or owner reuse.
- Do not make further size-specific shortcuts for benchmark-only workloads.
- Instabox end-to-end A/B remains the next performance step if this branch is
  resumed; it is not claimed as completed here.

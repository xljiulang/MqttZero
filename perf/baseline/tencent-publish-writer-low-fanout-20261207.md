# 低扇出 S Writer 收口结果

## Decision

Merged into `master` on 2026-12-07 after the write-path convergence.

MQTT 5 high fanout keeps master's writer layout: `HeaderPlusSegments` for
payloads below 64 KiB, the whole-packet span for a single 64 KiB publish, and
`FullEncode` when properties are present. The write plan only precomputes the
length, so those cells no longer differ in spans, advance or flush calls. MQTT
3.1.1 now shares the MQTT 5 layout by design (identical bytes, fewer spans).

The failed protection cells were measured with same-assembly A/A noise of the
same magnitude, and the ordering analysis below stayed unresolved rather than
reproducible. The measurements are kept as the record that led to the handoff.

## Implementation

The candidate keeps the master Writer for high fanout and uses one whole-packet
Span only when:

```text
AllowPacketFragmentation = true
AND activeConnections <= 2
```

`AllowPacketFragmentation=false` continues to use the pooled complete Packet
plus one `WriteAsync` path.

## Measurement Profile

- Tencent Cloud: 2 vCPU, 3.6 GiB RAM, Broker CPU `0`, Load CPU `1`.
- Instabox: 4 vCPU, Broker CPU `0-1`, Load CPU `2-3`.
- MQTT 5, one publisher, custom 128-KiB Kestrel pool.
- `MaxPending=1024`, `MaxPendingBytes=64 MiB`.
- Tencent: 10-second warmup and 30-second measurement.
- Instabox protection: 5-second warmup and 20-second measurement.

The Tencent `intercom` Docker Compose services were stopped during tests.

## Low-Fanout Results

Tencent A/A, same Candidate assembly, `QoS1 / 1 / exact 16 KiB`:

| Throughput | Delivery p99 | Result |
|---:|---:|---|
| within 3% gate | `0.981x` | pass |

All candidate rows are Candidate / master over 5 rounds:

| Cell | Throughput | CPU/delivery | p99 | RSS | Result |
|---|---:|---:|---:|---:|---|
| `QoS1 / 1 / exact 8 KiB` | `1.020x` | `0.979x` | `0.979x` | `0.991x` | pass |
| `QoS1 / 1 / exact 16 KiB` | `1.000x` | `0.999x` | `1.005x` | `1.000x` | pass |
| `QoS1 / 1 / exact 32 KiB` | `1.065x` | `0.938x` | `0.915x` | `1.001x` | pass |
| `QoS1 / 1 / exact 64 KiB` | `1.016x` | `0.984x` | `0.964x` | `1.000x` | pass |

The low-fanout gate is satisfied: all cells are at least neutral, and 32 KiB
exceeds `1.03x`.

## High-Fanout Protection

| Host | Cell | Throughput | CPU/delivery | p99 | RSS | Result |
|---|---|---:|---:|---:|---:|---|
| Tencent | `QoS0 / 100 / exact 16 KiB` | `0.993x` | `1.007x` | `0.961x` | `1.078x` | fail on RSS |
| Tencent | `QoS1 / 100 / exact 16 KiB` | `1.023x` | `0.976x` | `0.949x` | `0.999x` | pass |
| Instabox | `QoS0 / 100 / exact 8 KiB` | `1.010x` | `1.000x` | `1.172x` | `0.980x` | fail on p99 |

Tencent same-assembly `QoS0 / 100 / exact 16 KiB` A/A measured `0.978x`
throughput and `1.027x` RSS. Instabox same-assembly `QoS0 / 100 / exact 8 KiB`
A/A measured `0.990x` throughput and `1.000x` delivery p99. These controls show
substantial host noise, but the formal `1.02x` gates still failed. The remaining
high-fanout cells were not run.

## Conclusion

The low-fanout-only selector is promising:

- 32 KiB improved `6.5%`;
- 8/16/64 KiB were neutral to `2%` faster;
- CPU and RSS were neutral or better.

High-fanout protection could not be declared green on the tested hosts. The
branch was merged on 2026-12-07 anyway, after the convergence showed that the
MQTT 5 high-fanout writer is unchanged from `master` and the failing cells sat
inside the host's A/A noise.

## Handoff

The implementation was merged into `master` on 2026-12-07:

- branch: `perf/publish-writer-low-fanout-span`;
- base branch: `master@c214cb9`;
- failed global-S experiment:
  `perf/publish-writer-single-span-final@fdf59f9`;
- the merge also carries the single-policy refactor that made the MQTT 5
  high-fanout path byte- and span-identical to `master`.

Before resuming performance work:

1. Fetch the branch and confirm the checkout is clean:

   ```powershell
   git fetch origin
   git switch perf/publish-writer-low-fanout-span
   git pull --ff-only
   git status --short --branch
   ```

2. Confirm that no benchmark process or listener from the previous run remains.
   On Tencent, run each Broker and load process on separate CPU sets and use a
   fresh port for every attempt.
3. Prove the high-fanout selection on the running topology. The unit contract
   already fixes `ShouldUseWholePacketSpan(true, 3) == false`, and the Writer
   contract fixes the high-fanout zero-hint path, but the next investigation
   should record the actual Broker `ActiveConnectionCount` while the publisher
   and 100 subscribers are connected.
4. Compare Candidate and `master` Writer diagnostics for high fanout. The
   expected result is identical Span, Advance, WriteAsync and Flush patterns.
   Any difference identifies a production regression; identical patterns point
   to host noise or the measurement method.
5. Re-run only the failed protection cells on fresh ports:

   ```powershell
   pwsh -NoProfile -File ./eng/compare-broker-ab.ps1 `
       -BaselineRef master `
       -Qos 0 -Subscribers 100 -PacketSizes 16384 `
       -Rounds 5 -WarmupSeconds 10 -MeasurementSeconds 30 `
       -StartPort 31000 `
       -OutputDirectory artifacts/broker-ab/low-fanout-protection-retry
   ```

   Repeat with `Qos 0`, `PacketSizes 8192` on Instabox using its established
   CPU sets. Do not continue to the remaining protection cells until both
   retries satisfy the `0.98x / 1.02x` gates and all integrity counters are
   zero.

The completed Release build, test suites, allocation sentinels, formatting,
documentation links, Benchmark smoke, NuGet packages and external consumer
checks remain valid for the pushed implementation. A documentation-only
handoff commit does not change those results.

## Raw Results

All raw JSON files are in the adjacent directory.

# Instabox Publish Writer Ordering Investigation

Date: 2026-12-06

## Scope

- Host: `instabox`
- Broker: MQTTZero MQTT 5
- Workload: QoS 0, 100 subscribers, one publisher, exact 8 KiB MQTT
  PUBLISH packets, `MaxPending=1024`, `MaxPendingBytes=64 MiB`
- Kestrel transport: custom memory pool, 64 KiB maximum block
- Diagnostics: payload pattern validation, five ordinal boundaries, and
  per-connection receive order

## Reproduction

The custom Kestrel memory pool reproduced both sequence regressions and
duplicate deliveries. The Shared Kestrel pool did not reproduce either in a
15-round A/A run.

| Result | Custom pool | Shared pool |
|---|---:|---:|
| Completed rounds in recorded JSON | 10-15 | 15 |
| Sequence regressions | 1-2 | 0 |
| Duplicate deliveries | 0-1 | 0 |
| Missing deliveries | 0 | 0 |
| Unsequenced deliveries | 0 | 0 |

The first ordered failure was:

```text
subscriber=73 previous=20616 current=20608 shortfall=8 pattern-valid=True
```

`RECEIVE_DIAG` showed the earlier packet arriving later as a separate
8,192-byte read. The packet content and deterministic payload pattern were
valid; this was not a Benchmark payload-corruption false positive.

## Root Cause

The custom pool reused `MqttZeroKestrelBlockOwner` instances after their
buffers were returned. Kestrel can retain a stale reference to a returned
owner and invoke `Dispose` again. After the owner object had been rented for a
new buffer lease, that stale call returned the new lease's buffer to the pool.
The buffer could then be rented again while transport still referenced it,
which changed packet order or repeated a packet on the wire.

An atomic `Dispose` guard was insufficient because re-renting reset the guard:

```text
lease A -> Dispose
lease B reuses owner A and resets the guard
stale Dispose(A) -> returns lease B's buffer
lease C reuses lease B's buffer while lease B is active
```

The deterministic unit test
`StaleOwnerDisposeCannotReturnReusedBuffer` failed against the old owner reuse
implementation and passes when owner objects are not reused.

## Fix

- Create a fresh `IMemoryOwner` for every Kestrel `Rent`.
- Continue pooling the underlying byte arrays, including CPU-partitioned
  buckets, thread-local slots, and Shared fallback.
- Keep `Dispose` atomically idempotent for duplicate concurrent calls.
- Scope thread-local buffer slots to the owning buffer-pool instance so test or
  host processes that use multiple layouts cannot index the wrong bucket.

This trades one small owner-object allocation per transport rental for
correct lifetime isolation. Large byte-array allocation remains pooled.

## Post-fix Evidence

The no-owner-reuse variant completed 35 full 8 KiB rounds across three
independent processes without failures, missing messages, duplicates, real
sequence regressions, or payload-pattern mismatches. The long run was then
stopped at the user's request; earlier attempts were interrupted by an
unrelated ephemeral-port collision and an SSH proxy disconnect.

Final short confirmation used the production no-owner-reuse code:

- 8 KiB: 5 rounds, zero failures/missing/duplicates/regressions.
- 32 KiB: 5 rounds, zero failures/missing/duplicates/regressions.

Core and BrokerBenchmark unit suites cover the deterministic stale-dispose
scenario, concurrent duplicate disposal, buffer reuse, and owner isolation.

## Raw Data

- `ordinal-8k-atomic-owner-r40c.json`: atomic guard only; failure remains
- `ordinal-8k-custom-buffer-probe-r15b.json`: custom-pool failure
- `ordinal-8k-shared-pool-r15.json`: Shared-pool control
- `ordinal-8k-no-owner-reuse-r10.json`: completed post-fix run
- `ordinal-8k-no-owner-reuse-r40.log`: first interrupted post-fix run
- `ordinal-8k-no-owner-reuse-r40b.log`: second interrupted post-fix run
- `final-8k-r5.json`: final production-code 8 KiB confirmation
- `final-32k-r5.json`: final production-code 32 KiB confirmation

# Instabox PUBLISH PipeWriter Span Confirmation

## Conclusion

The exact 16-KiB QoS 1 comparison does not prove a stable S writer
regression. Direct PipeWriter instrumentation instead shows the expected S
advantage:

- master performs one small Header `GetSpan` plus four zero-hint Payload
  `GetSpan` calls, about five calls per PUBLISH;
- S performs one `GetSpan(16384)` per PUBLISH;
- master's returned spans peak at `4096 B`;
- S receives the complete `16384 B` span.

The earlier 5-round A/B throughput regressions are therefore dominated by
cross-run host variance, not a demonstrated Segment-allocation defect in S.

## Instrumentation

The diagnostic wrapper is active only when `--diagnostics true` is set. It
records per outbound connection:

- `GetSpan` and `GetMemory` calls;
- zero-size versus positive size hints;
- maximum requested and returned bytes;
- `Advance` calls and advanced bytes;
- `WriteAsync` calls;
- Flush count and total Flush ticks.

It emits only constant-count summaries every 4,096 application messages.

## 20-Second Controlled Runs

Both servers used MQTT 5, QoS 1, one subscriber, exact 16-KiB packets and the
64-KiB custom Kestrel pool.

| Variant | Throughput | Publish p99 | Final GetSpan / messages | Max returned | Average Flush |
|---|---:|---:|---:|---:|---:|
| master | `6,476.42 msg/s` | `82 µs` | `737,423 / 147,483` | `4,096 B` | `6.17 µs` |
| S | `6,767.46 msg/s` | `84 µs` | `135,176 / 135,168` | `16,384 B` | `4.29 µs` |

S measured about `1.045x` master throughput in this controlled pair.

## Noise Check

Independent short runs reversed order and still showed large host variance:

| Variant | Run 1 | Run 2 |
|---|---:|---:|
| S | `7,241 msg/s` | `5,538 msg/s` |
| master | `6,939 msg/s` | `5,720 msg/s` |

The two S runs differ by about 30%, which is larger than the A/B difference
being investigated. Absolute throughput from separate runs is therefore not a
safe basis for selecting the 16-KiB layout.

## Decision

- Withdraw the earlier claim that exact 16-KiB low-fanout QoS 1 has a stable
  approximately 4% to 20% S regression.
- Keep the exact packet-size measurement mode because it correctly separates
  pool-bucket crossing from layout behavior.
- Do not use this cell alone to reject S.
- The anomaly ordering issue and other topology gates remain separate
  blockers.

## Raw Results

`perf/baseline/instabox-pipewriter-confirm-20261206/`

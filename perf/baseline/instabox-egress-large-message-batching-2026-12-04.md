# Instabox Egress Large-Message Batching Experiment

## Decision

The experiment is rejected. The static two-message candidate did not clear
the required 3% throughput improvement on the target `QoS0 / 100 / 64 KiB`
cell, and the `QoS0 / 1 / 64 KiB` protection cell regressed in delivery p99.
The adaptive four-message controller is therefore removed together with the
static candidate.

## Root Cause

A 64 KiB PUBLISH plus MQTT header and topic exceeds 65,536 encoded bytes. The
old 128 KiB large-message limit could therefore never contain two complete
64 KiB messages, so batching always fell back to one message per flush.
Changing the static limit to 256 KiB makes two-message batches possible.

## Instabox A/B

- 4 vCPU AMD EPYC, Linux
- MQTT 5, one publisher, 5 second warmup, 20 second measurement, 3 runs
- `MaxPendingBytes=64 MiB`, `TCP_NODELAY=true`
- Baseline: `master@dd8c432`
- Candidate: static `256 KiB / 2 messages`

| Cell | Baseline throughput | Candidate throughput | Ratio | Baseline delivery p99 | Candidate delivery p99 | Ratio |
|---|---:|---:|---:|---:|---:|---:|
| QoS0 / 1 / 64 KiB | 40,886.01 | 39,815.86 | 0.974x | 22,181 us | 29,208 us | 1.317x |
| QoS0 / 100 / 64 KiB | 814.66 | 836.64 | 1.027x | 31,836 us | 29,689 us | 0.933x |
| QoS0 / 500 / 64 KiB | 142.97 | 141.15 | 0.987x | 37,087 us | 35,530 us | 0.958x |

All completed runs had zero failures, missing deliveries, duplicate
deliveries, and sequence regressions.

## Gate Result

- Target throughput improvement: `2.7%`, below the required `3%`.
- `QoS0 / 1` delivery p99 regression: `31.7%`, above the allowed `2%`.
- `QoS0 / 500` throughput regression: `1.3%`, within the protection limit.

The static candidate therefore failed its retention gate. Under the plan,
QoS1/QoS2 continuation and the adaptive controller were stopped rather than
adding complexity to a change without demonstrated benefit.

## Raw Data

- Baseline: `artifacts/raw-matrix/egress-ab-base-20261204/`
- Static candidate: `artifacts/raw-matrix/egress-ab-static2d-20261204/`

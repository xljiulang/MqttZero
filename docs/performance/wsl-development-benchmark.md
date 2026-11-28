# Local WSL Development Benchmark

## Purpose

The local WSL2 instance is a development-only performance environment for
same-instance MQTTZero and MQTTnet comparisons. It is used to decide whether an
architecture experiment is worth retaining before a later, independent Linux
validation.

WSL results must always be labeled `wsl-local-development`. They must not be
combined with cloud-host results, used for capacity claims, or compared across
different physical laptops.

## Fixed Host

| Item | Value |
|---|---|
| Host id | `wsl-local-8vcpu` |
| Windows host CPU | Intel Core i5-12450H |
| WSL distribution | Ubuntu 22.04 |
| Logical CPUs | 8 |
| Memory | approximately 8 GB |
| Swap | disabled |
| .NET SDK | 10.0.115 |
| eMQTT-Bench | 0.6.4 |
| File descriptor limit | 10240 |

The Windows `.wslconfig` profile is:

```ini
[wsl2]
processors=8
memory=8GB
swap=0
```

After editing it, apply the profile with:

```powershell
wsl --shutdown
```

## Installed Paths

```text
DOTNET_ROOT=/home/laojiu/.dotnet
dotnet=/home/laojiu/.dotnet/dotnet
eMQTT=/home/laojiu/.local/share/emqtt-bench/0.6.4/bin/emqtt_bench
hostProfile=/home/laojiu/mqttzero-dev/wsl-host.json
```

The eMQTT binary must be the Ubuntu 22.04 build. The Ubuntu 24.04 archive
requires a newer glibc and cannot run in the current WSL distribution.

## Host Profile

The approved fingerprint was generated with:

```bash
cd /mnt/d/github/mqttzero
export DOTNET_ROOT=/home/laojiu/.dotnet
export PATH="/home/laojiu/.dotnet:$PATH"
export EMQTT_BENCH_BIN=/home/laojiu/.local/share/emqtt-bench/0.6.4/bin/emqtt_bench
export MQTTZERO_BENCH_COMMIT="$(git rev-parse HEAD)"
python3 eng/emqtt-bench/host_preflight.py \
  --host-id wsl-local-8vcpu \
  --expected-cpus 8 \
  --expected-min-memory-gib 7 \
  --expected-fd-limit 10240 \
  --output /home/laojiu/mqttzero-dev/wsl-host.json
```

## Execution Rules

- Build and run from the WSL ext4 filesystem, never directly from `/mnt/d`.
- Run MQTTZero, MQTTnet and eMQTT-Bench inside the same WSL instance.
- Use a separate process for every broker run.
- Alternate MQTTZero and MQTTnet order between repetitions.
- Keep Windows background workloads off the machine during a campaign.
- Reject a campaign when the host fingerprint changes before and after the run.
- Use at least three repetitions for development decisions.
- Add two repetitions when end-to-end throughput spread exceeds ten percent.
- Use medians, never the best individual run.

## Affinity

CPU affinity is an experiment variable. Compare unpinned execution with a
broker/client split before selecting a default. Once selected, keep the value
fixed for all candidate A/B runs.

## Result Locations

WSL campaigns return artifacts to:

```text
artifacts/emqtt-bench-wsl/<campaign>/
```

Raw host validation files, per-run summaries, process resource samples and
logs remain inside that directory.

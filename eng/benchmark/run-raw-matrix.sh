#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 23 ]]; then
    echo "usage: $0 <publish-dir> <results-dir> <qos> <subscribers> <payload> <repetitions> <warmup> <seconds> <start-port> <publishers> <max-pending> <event-loop-shards> <io-queue-count> <enable-cpu-trace> <trace-seconds> <trace-profile> <enable-client-timing> <enable-broker-diagnostics> <fanout-probe-ms> <sample-script> <mqtt-version> <brokers> <max-pending-bytes>" >&2
    exit 2
fi

publish_dir=$1
results_dir=$2
qos=$3
subscribers=$4
payload=$5
repetitions=$6
warmup=$7
seconds=$8
start_port=$9
publishers=${10}
max_pending=${11}
event_loop_shards=${12}
io_queue_count=${13}
enable_cpu_trace=${14}
trace_seconds=${15}
trace_profile=${16}
enable_client_timing=${17}
enable_broker_diagnostics=${18}
fanout_probe_ms=${19}
sample_script=${20}
mqtt_version=${21}
brokers_csv=${22}
max_pending_bytes=${23}
trace_bin=${DOTNET_TRACE_BIN:-"$HOME/.dotnet/tools/dotnet-trace"}
client_timing_value=false
if [[ "$enable_client_timing" == "1" ]]; then
    client_timing_value=true
fi

benchmark_dll="$publish_dir/MqttZero.BrokerBenchmarks.dll"
if [[ ! -f "$benchmark_dll" ]]; then
    echo "benchmark assembly not found: $benchmark_dll" >&2
    exit 2
fi
if [[ ! -f "$sample_script" ]]; then
    echo "sample script not found: $sample_script" >&2
    exit 2
fi

mkdir -p "$results_dir"
port=$start_port

stop_process() {
    local pid=$1
    if [[ -z "$pid" ]] || ! kill -0 "$pid" 2>/dev/null; then
        return 0
    fi

    local signal
    for signal in INT TERM KILL; do
        kill "-$signal" "$pid" 2>/dev/null || true
        local attempt
        for attempt in {1..20}; do
            if ! kill -0 "$pid" 2>/dev/null; then
                wait "$pid" 2>/dev/null || true
                return 0
            fi
            sleep 0.05
        done
    done
}

wait_for_ready() {
    local log=$1
    local pid=$2
    local attempt
    for attempt in {1..600}; do
        if grep -q '^READY$' "$log"; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "broker exited before READY" >&2
            cat "$log" >&2
            return 1
        fi
        sleep 0.1
    done
    echo "timed out waiting for broker readiness" >&2
    cat "$log" >&2
    return 1
}

broker_values=()
IFS=',' read -r -a raw_brokers <<< "$brokers_csv"
for raw_broker in "${raw_brokers[@]}"; do
    broker=$(echo "$raw_broker" | xargs)
    if [[ -z "$broker" ]]; then
        continue
    fi
    if [[ "$broker" != "mqttzero" && "$broker" != "mqttnet" && "$broker" != "touchsocket" ]]; then
        echo "unsupported broker: $broker" >&2
        exit 2
    fi
    broker_values+=("$broker")
done
if (( ${#broker_values[@]} == 0 )); then
    echo "broker list is empty" >&2
    exit 2
fi

for ((repetition = 1; repetition <= repetitions; repetition++)); do
    brokers=()
    if ((repetition % 2 == 1)); then
        brokers=("${broker_values[@]}")
    else
        for ((broker_index = ${#broker_values[@]} - 1; broker_index >= 0; broker_index--)); do
            brokers+=("${broker_values[$broker_index]}")
        done
    fi

    for broker in "${brokers[@]}"; do
        run_dir="$results_dir/qos${qos}-subs${subscribers}-payload${payload}/repetition-${repetition}/${broker}"
        mkdir -p "$run_dir"
        port=$((port + 1))

        echo "raw-matrix repetition=$repetition broker=$broker port=$port"
        broker_arguments=(
            serve
            --broker "$broker"
            --port "$port"
        )
        if [[ "$broker" == "mqttzero" && "$event_loop_shards" -gt 0 ]]; then
            broker_arguments+=(--event-loop-shards "$event_loop_shards")
        fi
        if [[ "$io_queue_count" -gt 0 ]]; then
            broker_arguments+=(--io-queue-count "$io_queue_count")
        fi
        if [[ "$broker" == "mqttzero" &&
            "$enable_broker_diagnostics" == "1" ]]; then
            broker_arguments+=(
                --diagnostics true
                --fanout-probe-ms "$fanout_probe_ms"
            )
        fi

        dotnet "$benchmark_dll" "${broker_arguments[@]}" \
            >"$run_dir/broker.log" 2>&1 &
        broker_pid=$!
        trace_pid=""

        if ! wait_for_ready "$run_dir/broker.log" "$broker_pid"; then
            stop_process "$broker_pid"
            exit 1
        fi

        if [[ "$enable_cpu_trace" == "1" ]]; then
            trace_duration=$(printf '%02d:%02d:%02d' \
                "$((trace_seconds / 3600))" \
                "$(((trace_seconds % 3600) / 60))" \
                "$((trace_seconds % 60))")
            "$trace_bin" collect \
                --profile "$trace_profile" \
                --process-id "$broker_pid" \
                --duration "$trace_duration" \
                --output "$run_dir/broker-cpu.nettrace" \
                >"$run_dir/broker-cpu-trace.log" 2>&1 &
            trace_pid=$!
        fi

        python3 "$sample_script" \
            --pid "$broker_pid" \
            --output "$run_dir/broker-samples.csv" \
            --interval-ms 100 \
            >"$run_dir/sampler.log" 2>&1 &
        sampler_pid=$!
        sleep 1

        if ! dotnet "$benchmark_dll" load \
            --port "$port" \
            --qos "$qos" \
            --subscribers "$subscribers" \
            --payload "$payload" \
            --publishers "$publishers" \
            --warmup "$warmup" \
            --seconds "$seconds" \
            --max-pending "$max_pending" \
            --max-pending-bytes "$max_pending_bytes" \
            --mqtt-version "$mqtt_version" \
            --client-timing "$client_timing_value" \
            --output "$run_dir/load.json" \
            >"$run_dir/load.log" 2>&1; then
            echo "load failed for broker=$broker repetition=$repetition" >&2
            cat "$run_dir/load.log" >&2
            kill -INT "$sampler_pid" 2>/dev/null || true
            wait "$sampler_pid" 2>/dev/null || true
            stop_process "$broker_pid"
            exit 1
        fi

        kill -INT "$sampler_pid" 2>/dev/null || true
        wait "$sampler_pid" 2>/dev/null || true
        stop_process "$broker_pid"
        if [[ -n "$trace_pid" ]]; then
            wait "$trace_pid" 2>/dev/null || true
            if [[ -f "$run_dir/broker-cpu.nettrace" ]]; then
                "$trace_bin" report \
                    "$run_dir/broker-cpu.nettrace" \
                    topN \
                    -n 50 \
                    >"$run_dir/broker-cpu-trace-top50.txt" \
                    2>"$run_dir/broker-cpu-trace-report.log" || true
            fi
        fi
    done
done

echo "raw-matrix complete: $results_dir"

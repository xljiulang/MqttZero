#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 12 ]]; then
    echo "usage: $0 <publish-dir> <results-dir> <qos> <subscribers> <payload> <repetitions> <warmup> <seconds> <start-port> <publishers> <max-pending> <sample-script>" >&2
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
sample_script=${12}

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

for ((repetition = 1; repetition <= repetitions; repetition++)); do
    if ((repetition % 2 == 1)); then
        brokers=(mqttzero mqttnet)
    else
        brokers=(mqttnet mqttzero)
    fi

    for broker in "${brokers[@]}"; do
        run_dir="$results_dir/qos${qos}-subs${subscribers}-payload${payload}/repetition-${repetition}/${broker}"
        mkdir -p "$run_dir"
        port=$((port + 1))

        echo "raw-matrix repetition=$repetition broker=$broker port=$port"
        dotnet "$benchmark_dll" serve \
            --broker "$broker" \
            --port "$port" \
            >"$run_dir/broker.log" 2>&1 &
        broker_pid=$!

        if ! wait_for_ready "$run_dir/broker.log" "$broker_pid"; then
            stop_process "$broker_pid"
            exit 1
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
    done
done

echo "raw-matrix complete: $results_dir"

#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo "usage: $0 [--plan] <campaign-dir>" >&2
    echo "  <campaign-dir> 需包含 campaign.env、cells.txt、run-raw-matrix.sh、sample-process.py 与 publish/" >&2
    exit 2
}

plan_only=0
if [[ $# -eq 2 && "$1" == "--plan" ]]; then
    plan_only=1
    shift
fi
if [[ $# -ne 1 ]]; then
    usage
fi

campaign_dir=$1
campaign_dir=${campaign_dir%/}
env_file="$campaign_dir/campaign.env"
cells_file="$campaign_dir/cells.txt"
matrix_script="$campaign_dir/run-raw-matrix.sh"
lock_file="$campaign_dir/campaign.lock"
status_file="$campaign_dir/status.json"
status_log="$campaign_dir/status.jsonl"
log_dir="$campaign_dir/logs"

if [[ ! -f "$env_file" ]]; then
    echo "campaign.env not found: $env_file" >&2
    exit 2
fi
if [[ ! -f "$cells_file" ]]; then
    echo "cells.txt not found: $cells_file" >&2
    exit 2
fi
if [[ ! -f "$matrix_script" ]]; then
    echo "run-raw-matrix.sh not found: $matrix_script" >&2
    exit 2
fi

# shellcheck disable=SC1090
source "$env_file"

: "${CAMPAIGN:=unknown}"
: "${GIT_COMMIT:=unknown}"
: "${START_PORT:=23000}"
: "${PORT_STRIDE:=100}"
: "${CELL_TIMEOUT:=900}"
# SECONDS 是 bash 内建计数器，测量时长必须使用独立名字，避免被赋值后持续自增。
: "${MEASUREMENT_SECONDS:=20}"

if (( MEASUREMENT_SECONDS < 1 || MEASUREMENT_SECONDS > 600 )); then
    echo "MEASUREMENT_SECONDS must be between 1 and 600: $MEASUREMENT_SECONDS" >&2
    exit 2
fi
if (( WARMUP < 0 || WARMUP > 600 )); then
    echo "WARMUP must be between 0 and 600: $WARMUP" >&2
    exit 2
fi

if [[ -n "${BROKER_CPU_SET:-}" ]]; then
    export BROKER_CPU_SET
fi
if [[ -n "${CLIENT_CPU_SET:-}" ]]; then
    export CLIENT_CPU_SET
fi

IFS=',' read -r -a broker_array <<< "${BROKERS:-mqttzero,mqttnet}"
broker_count=0
for broker in "${broker_array[@]}"; do
    broker=$(echo "$broker" | xargs)
    if [[ -n "$broker" ]]; then
        broker_count=$((broker_count + 1))
    fi
done
if (( broker_count == 0 )); then
    echo "BROKERS is empty" >&2
    exit 2
fi
expected_runs=$(( REPETITIONS * broker_count ))

cells_qos=()
cells_subscribers=()
cells_payload=()
while IFS= read -r line || [[ -n "$line" ]]; do
    line=$(echo "$line" | tr -d '\r' | xargs)
    [[ -z "$line" ]] && continue
    read -r cell_qos cell_subscribers cell_payload <<< "$line"
    if [[ -z "$cell_qos" || -z "$cell_subscribers" || -z "$cell_payload" ]]; then
        echo "invalid cell line: $line" >&2
        exit 2
    fi
    cells_qos+=("$cell_qos")
    cells_subscribers+=("$cell_subscribers")
    cells_payload+=("$cell_payload")
done < "$cells_file"

cells_total=${#cells_qos[@]}
if (( cells_total == 0 )); then
    echo "cells.txt is empty" >&2
    exit 2
fi

cell_name() {
    local index=$1
    echo "qos${cells_qos[$index]}-subs${cells_subscribers[$index]}-payload${cells_payload[$index]}"
}

cell_port() {
    local index=$1
    echo $(( START_PORT + index * PORT_STRIDE ))
}

cells_done=0
cells_failed=0
cells_skipped=0
started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)

write_status() {
    local state=$1
    local current=$2
    local updated_at
    updated_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    local tmp="$status_file.tmp"
    {
        printf '{"campaign":"%s",' "$CAMPAIGN"
        printf '"state":"%s",' "$state"
        printf '"cells_total":%d,' "$cells_total"
        printf '"cells_done":%d,' "$cells_done"
        printf '"cells_failed":%d,' "$cells_failed"
        printf '"cells_skipped":%d,' "$cells_skipped"
        printf '"current_cell":"%s",' "$current"
        printf '"git_commit":"%s",' "$GIT_COMMIT"
        printf '"started_at":"%s",' "$started_at"
        printf '"updated_at":"%s"' "$updated_at"
        printf '}\n'
    } > "$tmp"
    mv "$tmp" "$status_file"
}

log_event() {
    local event=$1
    local cell=$2
    local detail=${3:-}
    local ts
    ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    printf '{"ts":"%s","event":"%s","cell":"%s","detail":"%s"}\n' \
        "$ts" "$event" "$cell" "$detail" >> "$status_log"
    echo "[$(date -u +%H:%M:%SZ)] $event $cell $detail"
}

build_command() {
    local index=$1
    local qos=${cells_qos[$index]}
    local subscribers=${cells_subscribers[$index]}
    local payload=${cells_payload[$index]}
    local port
    port=$(cell_port "$index")
    printf 'bash %q %q %q %s %s %s %s %s %s %s %s %s %s %s %s %s %q %s %s %s %q %q %q %s' \
        "$matrix_script" \
        "$PUBLISH_DIR" \
        "$campaign_dir/results/qos$qos" \
        "$qos" "$subscribers" "$payload" \
        "$REPETITIONS" "$WARMUP" "$MEASUREMENT_SECONDS" "$port" \
        "$PUBLISHERS" "$MAX_PENDING" "$EVENT_LOOP_SHARDS" \
        "$IO_QUEUE_COUNT" "$ENABLE_CPU_TRACE" "$TRACE_SECONDS" \
        "$TRACE_PROFILE" "$ENABLE_CLIENT_TIMING" \
        "$ENABLE_BROKER_DIAGNOSTICS" "$FANOUT_PROBE_MS" \
        "$SAMPLE_SCRIPT" "$MQTT_VERSION" "$BROKERS" \
        "$MAX_PENDING_BYTES"
}

run_cell() {
    local index=$1
    local name
    name=$(cell_name "$index")
    local log="$log_dir/$name.log"
    local command
    command=$(build_command "$index")
    log_event "cell-start" "$name" "port=$(cell_port "$index")"
    write_status "running" "$name"
    local code=0
    timeout "$CELL_TIMEOUT" bash -c "$command" > "$log" 2>&1 || code=$?
    if (( code == 0 )); then
        log_event "cell-done" "$name" "ok"
        return 0
    fi
    log_event "cell-failed" "$name" "exit=$code"
    return 1
}

cell_complete() {
    local index=$1
    local qos=${cells_qos[$index]}
    local cell_dir
    cell_dir="$campaign_dir/results/qos$qos/$(cell_name "$index")"
    if [[ ! -d "$cell_dir" ]]; then
        return 1
    fi
    local count
    count=$(find "$cell_dir" -name 'load.json' 2>/dev/null | wc -l)
    (( count >= expected_runs ))
}

if (( plan_only == 1 )); then
    for ((index = 0; index < cells_total; index++)); do
        echo "$(build_command "$index")"
    done
    exit 0
fi

if [[ -f "$lock_file" ]]; then
    existing_pid=$(cat "$lock_file" 2>/dev/null || true)
    if [[ -n "$existing_pid" ]] && kill -0 "$existing_pid" 2>/dev/null; then
        echo "another campaign is already running (pid=$existing_pid)" >&2
        exit 3
    fi
    echo "removing stale lock (pid=$existing_pid)" >&2
    rm -f "$lock_file"
fi

mkdir -p "$log_dir"
echo "$$" > "$lock_file"
cleanup() {
    rm -f "$lock_file"
}
trap cleanup EXIT

log_event "campaign-start" "$CAMPAIGN" \
    "cells=$cells_total expected_runs=$expected_runs"
write_status "running" ""

declare -a failed_indices=()

for ((index = 0; index < cells_total; index++)); do
    name=$(cell_name "$index")
    if cell_complete "$index"; then
        cells_done=$((cells_done + 1))
        cells_skipped=$((cells_skipped + 1))
        log_event "cell-skipped" "$name" "already-complete"
        write_status "running" ""
        continue
    fi

    if run_cell "$index"; then
        cells_done=$((cells_done + 1))
    else
        cells_failed=$((cells_failed + 1))
        failed_indices+=("$index")
    fi
    write_status "running" ""
done

if (( ${#failed_indices[@]} > 0 )); then
    log_event "retry-start" "$CAMPAIGN" "cells=${#failed_indices[@]}"
    remaining_failed=()
    for index in "${failed_indices[@]}"; do
        name=$(cell_name "$index")
        if run_cell "$index"; then
            cells_done=$((cells_done + 1))
            cells_failed=$((cells_failed - 1))
        else
            remaining_failed+=("$index")
        fi
        write_status "running" ""
    done
    failed_indices=("${remaining_failed[@]}")
    if (( ${#failed_indices[@]} > 0 )); then
        log_event "retry-failed" "$CAMPAIGN" "cells=${#failed_indices[@]}"
    else
        log_event "retry-done" "$CAMPAIGN" "all-recovered"
    fi
fi

if (( cells_failed == 0 )); then
    final_state="completed"
else
    final_state="failed"
fi
write_status "$final_state" ""
log_event "campaign-done" "$CAMPAIGN" \
    "state=$final_state done=$cells_done failed=$cells_failed"

if [[ -d "$campaign_dir/results" ]]; then
    tar -C "$campaign_dir" -czf "$campaign_dir/results.tgz" results
    log_event "results-packed" "$CAMPAIGN" "results.tgz"
fi

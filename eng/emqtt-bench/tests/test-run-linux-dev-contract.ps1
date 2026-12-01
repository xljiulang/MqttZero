$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
$script = Join-Path $root 'run-linux-dev.ps1'
$env:LATENCY_MESSAGE_COUNT = '100'
$env:LATENCY_WARMUP_MESSAGES = '10'
$env:LATENCY_PUBLISH_INTERVAL_MS = '50'
$output = & $script -DryRun `
    -Mode throughput `
    -Qos 1 `
    -Subscribers 500 `
    -Payload 65536 `
    -Repetitions 1

if ($LASTEXITCODE -ne 0) {
    throw "Dry run failed."
}

$required = @(
    'hostId=linux-dev-2vcpu',
    'mode=throughput',
    'qos=1',
    'subscribers=500',
    'payload=65536',
    'repetitions=1',
    'latencyMessageCount=100',
    'latencyWarmupMessages=10',
    'latencyPublishIntervalMilliseconds=50'
)

foreach ($value in $required) {
    if ($output -notcontains $value) {
        throw "缺少 dry-run 输出：$value"
    }
}

Remove-Item Env:LATENCY_MESSAGE_COUNT
Remove-Item Env:LATENCY_WARMUP_MESSAGES
Remove-Item Env:LATENCY_PUBLISH_INTERVAL_MS

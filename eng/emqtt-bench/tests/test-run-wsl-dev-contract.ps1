$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
$script = Join-Path $root 'run-wsl-dev.ps1'

$output = & $script -DryRun `
    -Mode throughput `
    -Qos 1 `
    -Subscribers 100 `
    -Payload 8192 `
    -Repetitions 3

if ($LASTEXITCODE -ne 0)
{
    throw "Dry run failed."
}

$required = @(
    'hostId=wsl-local-8vcpu',
    'distro=Ubuntu',
    'mode=throughput',
    'qos=1',
    'subscribers=100',
    'payload=8192',
    'repetitions=3',
    'brokerCpuSet=0-3',
    'clientCpuSet=4-7'
)

foreach ($value in $required)
{
    if ($output -notcontains $value)
    {
        throw "Missing dry-run output: $value"
    }
}

$affinityOutput = wsl bash -lc @'
cd /mnt/d/github/mqttzero
PRINT_BROKER_ARGS=1 \
BROKER_CPU_SET=0-3 \
CLIENT_CPU_SET=4-7 \
bash eng/emqtt-bench/run-cell.sh \
    mqttzero 22001 1 1 8192 10 1 /tmp/wsl-affinity-contract
'@
if ($LASTEXITCODE -ne 0)
{
    throw "CPU affinity contract run failed."
}

foreach ($value in @('brokerCpuSet=0-3', 'clientCpuSet=4-7'))
{
    if ($affinityOutput -notcontains $value)
    {
        throw "Missing affinity output: $value"
    }
}

$previousBrokerCpuSet = $env:BROKER_CPU_SET
try
{
    $env:BROKER_CPU_SET = '0-7'
    & $script -DryRun `
        -Mode throughput `
        -Qos 1 `
        -Subscribers 100 `
        -Payload 8192 `
        -Repetitions 3
    throw 'Expected an incompatible WSL broker affinity to fail.'
}
catch
{
    if ($_.Exception.Message -notmatch 'BROKER_CPU_SET=0-3')
    {
        throw
    }
}
finally
{
    $env:BROKER_CPU_SET = $previousBrokerCpuSet
}

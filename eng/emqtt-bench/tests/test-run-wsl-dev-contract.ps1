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
    'repetitions=3'
)

foreach ($value in $required)
{
    if ($output -notcontains $value)
    {
        throw "Missing dry-run output: $value"
    }
}

[CmdletBinding()]
param(
    [string]$Distro = 'Ubuntu',
    [ValidateSet('throughput', 'latency')]
    [string]$Mode = 'throughput',
    [string]$Qos = '0,1,2',
    [string]$Subscribers = '1,100,500',
    [string]$Payload = '32,8192,65536',
    [ValidateRange(1, 20)]
    [int]$Repetitions = 3,
    [ValidateRange(1, 65535)]
    [int]$StartPort = 22000,
    [string]$Campaign = (Get-Date -Format 'yyyyMMdd-HHmmss'),
    [switch]$Quick,
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
$hostId = 'wsl-local-8vcpu'
$wslRoot = '/home/laojiu/mqttzero-dev'
$dotnetRoot = '/home/laojiu/.dotnet'
$emqttBin = '/home/laojiu/.local/share/emqtt-bench/0.6.4/bin/emqtt_bench'
$brokerCpuSet = '0-3'
$clientCpuSet = '4-7'
$Mode = $Mode.Trim()
$Qos = $Qos.Trim()
$Subscribers = $Subscribers.Trim()
$Payload = $Payload.Trim()

if (-not [string]::IsNullOrEmpty($env:BROKER_CPU_SET) -and $env:BROKER_CPU_SET -ne $brokerCpuSet)
{
    throw "WSL campaigns require BROKER_CPU_SET=$brokerCpuSet."
}
if (-not [string]::IsNullOrEmpty($env:CLIENT_CPU_SET) -and $env:CLIENT_CPU_SET -ne $clientCpuSet)
{
    throw "WSL campaigns require CLIENT_CPU_SET=$clientCpuSet."
}

if ($Qos -notmatch '^[0-9,]+$')
{
    throw 'Qos must be a comma-separated numeric list.'
}
if ($Subscribers -notmatch '^[0-9,]+$')
{
    throw 'Subscribers must be a comma-separated numeric list.'
}
if ($Payload -notmatch '^[0-9,]+$')
{
    throw 'Payload must be a comma-separated numeric list.'
}
if ($Quick)
{
    if ($Mode -ne 'throughput')
    {
        throw 'Quick mode only supports throughput.'
    }

    $Repetitions = 1
}

if ($DryRun)
{
    "hostId=$hostId"
    "distro=$Distro"
    "mode=$Mode"
    "qos=$Qos"
    "subscribers=$Subscribers"
    "payload=$Payload"
    "repetitions=$Repetitions"
    "startPort=$StartPort"
    "campaign=$Campaign"
    "quick=$($Quick.IsPresent)"
    "brokerCpuSet=$brokerCpuSet"
    "clientCpuSet=$clientCpuSet"
    exit 0
}

if ($Campaign -notmatch '^[A-Za-z0-9._-]+$')
{
    throw 'Campaign may contain only letters, digits, dot, underscore and hyphen.'
}

$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $repoRoot
try
{
    $status = @(git status --porcelain)
    if ($LASTEXITCODE -ne 0)
    {
        throw 'Unable to read Git worktree status.'
    }
    if ($status.Count -gt 0)
    {
        throw "WSL performance tests require a clean worktree:`n$($status -join "`n")"
    }

    $commit = (git rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0 -or $commit -notmatch '^[0-9a-f]{40}$')
    {
        throw 'Unable to resolve the current commit SHA.'
    }
}
finally
{
    Pop-Location
}

$remoteCampaign = "$wslRoot/campaigns/$Campaign"
$localCampaign = Join-Path $repoRoot "artifacts/emqtt-bench-wsl/$Campaign"
$tempRoot = Join-Path ([IO.Path]::GetTempPath()) "mqttzero-wsl-$([Guid]::NewGuid())"
$archivePath = Join-Path $tempRoot 'source.tar.gz'
$scriptPath = Join-Path $tempRoot 'run.sh'

function Invoke-Wsl
{
    param(
        [Parameter(Mandatory)]
        [string[]]$Arguments
    )

    & wsl -d $Distro -- @Arguments
    if ($LASTEXITCODE -ne 0)
    {
        throw "WSL command failed with exit code $LASTEXITCODE."
    }
}

function Convert-ToWslPath
{
    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    $fullPath = [IO.Path]::GetFullPath($Path)
    if ($fullPath -match '^([A-Za-z]):\\(.*)$')
    {
        $drive = $Matches[1].ToLowerInvariant()
        $rest = $Matches[2].Replace('\', '/')
        return "/mnt/$drive/$rest"
    }

    throw "Unable to convert Windows path to WSL path: $Path"
}

New-Item -ItemType Directory -Path $tempRoot -Force | Out-Null
New-Item -ItemType Directory -Path $localCampaign -Force | Out-Null

try
{
    Push-Location $repoRoot
    try
    {
        & git archive --format=tar.gz "--output=$archivePath" $commit
        if ($LASTEXITCODE -ne 0)
        {
            throw 'git archive failed.'
        }
    }
    finally
    {
        Pop-Location
    }

    $archiveWslPath = Convert-ToWslPath $archivePath
    $localCampaignWslPath = Convert-ToWslPath $localCampaign
    Invoke-Wsl @(
        'mkdir',
        '-p',
        $remoteCampaign
    )

    Invoke-Wsl @(
        'test',
        '!',
        '-e',
        "$remoteCampaign/source"
    )

    Invoke-Wsl @(
        'cp',
        $archiveWslPath,
        "$remoteCampaign/source.tar.gz"
    )

    $forwardedNames = @(
        'MAX_BUFFERED_BYTES',
        'OUTBOUND_BATCH_BYTES',
        'OUTBOUND_BATCH_MESSAGES',
        'OUTBOUND_BATCH_DURATION_US',
        'EVENT_LOOP_SHARDS',
        'IO_QUEUE_COUNT',
        'ENABLE_FANOUT_DIAGNOSTICS',
        'ENABLE_MQTTZERO_MEMORY_PROBE',
        'ENABLE_CPU_TRACE',
        'DOTNET_TRACE_BIN',
        'CPU_TRACE_SECONDS',
        'CPU_TRACE_PROFILE',
        'MEMORY_PROBE_MS',
        'MAX_INFLIGHT',
        'MAX_PENDING',
        'PROCESS_SAMPLE_MS',
        'QOE_FLUSH_SECONDS',
        'THROUGHPUT_PUBLISH_INTERVAL_MS',
        'BROKER_CPU_SET',
        'CLIENT_CPU_SET'
    )
    $forwardedLines = foreach ($name in $forwardedNames)
    {
        $value = if ($name -eq 'BROKER_CPU_SET')
        {
            $brokerCpuSet
        }
        elseif ($name -eq 'CLIENT_CPU_SET')
        {
            $clientCpuSet
        }
        else
        {
            [Environment]::GetEnvironmentVariable($name)
        }
        if ($Quick -and $name -eq 'QOE_FLUSH_SECONDS')
        {
            $value = '1'
        }
        if ([string]::IsNullOrEmpty($value))
        {
            continue
        }
        if ($value -notmatch '^[A-Za-z0-9._,-]+$')
        {
            throw "Environment variable $name contains unsupported characters."
        }

        "export $name='$value'"
    }

    $shell = @'
set -euo pipefail

campaign_root="__REMOTE_CAMPAIGN__"
source_root="$campaign_root/source"
publish_root="$campaign_root/publish"
results_root="$campaign_root/results"
host_profile="$campaign_root/host.json"

mkdir -p "$source_root"
tar -xzf "$campaign_root/source.tar.gz" -C "$source_root"
cd "$source_root"

export DOTNET_ROOT="__DOTNET_ROOT__"
export PATH="__DOTNET_ROOT__:__DOTNET_ROOT__/tools:$PATH"
export EMQTT_BENCH_BIN="__EMQTT_BIN__"
export HOST_PROFILE="$host_profile"
export MQTTZERO_BROKER_DIR="$publish_root"
export MQTTZERO_DEV_ROOT="__WSL_ROOT__"
export MQTTZERO_BENCH_COMMIT="__COMMIT__"
export NUGET_HTTP_CACHE_PATH="$campaign_root/nuget-http-cache"
__BENCHMARK_ENV__

dotnet restore \
    benchmarks/MqttZero.BrokerBenchmarks/MqttZero.BrokerBenchmarks.csproj \
    --locked-mode
dotnet publish \
    benchmarks/MqttZero.BrokerBenchmarks/MqttZero.BrokerBenchmarks.csproj \
    -c Release \
    --self-contained false \
    --no-restore \
    -p:UseAppHost=false \
    -o "$publish_root"
dotnet build-server shutdown >/dev/null 2>&1 || true

python3 eng/emqtt-bench/host_preflight.py \
    --host-id "__HOST_ID__" \
    --expected-cpus 8 \
    --expected-min-memory-gib 7 \
    --expected-fd-limit 10240 \
    --output "$host_profile"

REPETITIONS="__REPETITIONS__" \
START_PORT="__START_PORT__" \
bash eng/emqtt-bench/run-remote-campaign.sh \
    "__MODE__" \
    "$results_root" \
    "__QOS__" \
    "__SUBSCRIBERS__" \
    "__PAYLOAD__"

cd "$source_root"
python3 eng/emqtt-bench/host_preflight.py \
    --host-id "__HOST_ID__" \
    --expected-cpus 8 \
    --expected-min-memory-gib 7 \
    --expected-fd-limit 10240 \
    --output "$campaign_root/host-after.json"
cmp "$host_profile" "$campaign_root/host-after.json"
'@

    $shell = $shell.
        Replace('__REMOTE_CAMPAIGN__', $remoteCampaign).
        Replace('__DOTNET_ROOT__', $dotnetRoot).
        Replace('__EMQTT_BIN__', $emqttBin).
        Replace('__WSL_ROOT__', $wslRoot).
        Replace('__COMMIT__', $commit).
        Replace('__HOST_ID__', $hostId).
        Replace('__REPETITIONS__', $Repetitions.ToString()).
        Replace('__START_PORT__', $StartPort.ToString()).
        Replace('__MODE__', $Mode).
        Replace('__QOS__', $Qos).
        Replace('__SUBSCRIBERS__', $Subscribers).
        Replace('__PAYLOAD__', $Payload).
        Replace('__BENCHMARK_ENV__', $forwardedLines -join "`n")
    $shell = $shell.Replace("`r", '')
    [IO.File]::WriteAllText($scriptPath, $shell, [Text.UTF8Encoding]::new($false))

    $scriptWslPath = Convert-ToWslPath $scriptPath
    Invoke-Wsl @(
        'bash',
        $scriptWslPath
    )

    Invoke-Wsl @(
        'cp',
        '-r',
        "$remoteCampaign/results",
        $localCampaignWslPath
    )
    Invoke-Wsl @(
        'cp',
        "$remoteCampaign/host.json",
        "$remoteCampaign/host-after.json",
        $localCampaignWslPath
    )

    $cleanupTargets = @(
        "$remoteCampaign/source",
        "$remoteCampaign/publish",
        "$remoteCampaign/source.tar.gz",
        "$remoteCampaign/nuget-http-cache"
    )
    Invoke-Wsl (@('rm', '-rf') + $cleanupTargets)
}
finally
{
    Remove-Item -LiteralPath $tempRoot -Recurse -Force -ErrorAction SilentlyContinue
}

Write-Output "campaign=$Campaign"
Write-Output "results=$localCampaign"

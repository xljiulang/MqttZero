[CmdletBinding()]
param(
    [string]$SshConfigPath = 'D:\ssh\my-tencent\linux-dev.json',
    [string]$Qos = '1,2',
    [string]$Subscribers = '100',
    [string]$Payload = '8192',
    [ValidateRange(1, 20)]
    [int]$Repetitions = 3,
    [ValidateRange(0, 600)]
    [int]$Warmup = 5,
    [ValidateRange(1, 600)]
    [int]$Seconds = 20,
    [ValidateRange(1, 1000)]
    [int]$Publishers = 1,
    [ValidateRange(1024, 65535)]
    [int]$StartPort = 23000,
    [ValidateRange(1, 1000000)]
    [int]$MaxPending = 1024,
    [ValidateRange(0, 256)]
    [int]$EventLoopShards = 0,
    [ValidateRange(0, 256)]
    [int]$IoQueueCount = 0,
    [switch]$EnableClientTiming,
    [switch]$EnableCpuTrace,
    [ValidateRange(1, 600)]
    [int]$CpuTraceSeconds = 30,
    [string]$CpuTraceProfile = 'dotnet-sampled-thread-time',
    [string]$Campaign = (Get-Date -Format 'yyyyMMdd-HHmmss'),
    [switch]$SkipPublish,
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$localCampaign = Join-Path $repoRoot "artifacts/raw-matrix/$Campaign"
$publishDirectory = Join-Path $repoRoot 'artifacts/publish-linux'
$benchmarkProject = Join-Path $repoRoot 'benchmarks/MqttZero.BrokerBenchmarks/MqttZero.BrokerBenchmarks.csproj'
$remoteScript = Join-Path $PSScriptRoot 'run-raw-matrix.sh'
$sampleScript = Join-Path $repoRoot 'eng/emqtt-bench/sample-process.py'
$qosValues = @($Qos.Split(',') | ForEach-Object { $_.Trim() } | Where-Object { $_ })

foreach ($value in $qosValues) {
    if ($value -notmatch '^[0-2]$') {
        throw "Qos 只能包含 0、1 或 2：$value"
    }
}

if ($DryRun) {
    "campaign=$Campaign"
    "qos=$($qosValues -join ',')"
    "subscribers=$Subscribers"
    "payload=$Payload"
    "repetitions=$Repetitions"
    "warmup=$Warmup"
    "seconds=$Seconds"
    "publishers=$Publishers"
    "startPort=$StartPort"
    "maxPending=$MaxPending"
    "eventLoopShards=$EventLoopShards"
    "ioQueueCount=$IoQueueCount"
    "enableClientTiming=$($EnableClientTiming.IsPresent)"
    "enableCpuTrace=$($EnableCpuTrace.IsPresent)"
    "cpuTraceSeconds=$CpuTraceSeconds"
    "cpuTraceProfile=$CpuTraceProfile"
    "publish=$publishDirectory"
    "results=$localCampaign"
    exit 0
}

if (-not (Test-Path -LiteralPath $SshConfigPath -PathType Leaf)) {
    throw "SSH 配置不存在：$SshConfigPath"
}

$config = Get-Content -LiteralPath $SshConfigPath -Raw |
    ConvertFrom-Json
$hostName = [string]$config.ssh.host
$port = [int]$config.ssh.port
$user = [string]$config.ssh.user
$identityFile = [string]$config.ssh.authentication.identityFile
$remoteWorkdir = [string]$config.remote.workdir
$remoteCampaign = "$remoteWorkdir/raw-matrix/$Campaign"
$target = "$user@$hostName"
$sshArguments = @(
    '-o', 'BatchMode=yes',
    '-o', 'StrictHostKeyChecking=yes',
    '-i', $identityFile,
    '-p', $port.ToString()
)
$scpArguments = @(
    '-q',
    '-o', 'BatchMode=yes',
    '-o', 'StrictHostKeyChecking=yes',
    '-i', $identityFile,
    '-P', $port.ToString()
)

if (-not $SkipPublish) {
    dotnet publish $benchmarkProject `
        -c Release `
        -r linux-x64 `
        --self-contained false `
        -o $publishDirectory `
        --nologo
    if ($LASTEXITCODE -ne 0) {
        throw "发布 linux-x64 benchmark 失败。"
    }
}

New-Item -ItemType Directory -Path $localCampaign -Force | Out-Null

& ssh @sshArguments $target "mkdir -p '$remoteCampaign' '$remoteCampaign/publish'"
if ($LASTEXITCODE -ne 0) {
    throw "创建远程目录失败。"
}
& scp @scpArguments -r "$publishDirectory/." "${target}:$remoteCampaign/publish/"
if ($LASTEXITCODE -ne 0) {
    throw "上传 publish 失败。"
}
& scp @scpArguments $remoteScript "${target}:$remoteCampaign/run-raw-matrix.sh"
if ($LASTEXITCODE -ne 0) {
    throw "上传矩阵脚本失败。"
}
& scp @scpArguments $sampleScript "${target}:$remoteCampaign/sample-process.py"
if ($LASTEXITCODE -ne 0) {
    throw "上传采样脚本失败。"
}

$startPort = $StartPort
foreach ($qosValue in $qosValues) {
    $resultsDirectory = "$remoteCampaign/results/qos$qosValue"
    $remoteCommand = @(
        "bash '$remoteCampaign/run-raw-matrix.sh'",
        "'$remoteCampaign/publish'",
        "'$resultsDirectory'",
        $qosValue,
        $Subscribers,
        $Payload,
        $Repetitions,
        $Warmup,
        $Seconds,
        $startPort,
        $Publishers,
        $MaxPending,
        $EventLoopShards,
        $IoQueueCount,
        $(if ($EnableCpuTrace) { 1 } else { 0 }),
        $CpuTraceSeconds,
        "'$CpuTraceProfile'",
        $(if ($EnableClientTiming) { 1 } else { 0 }),
        "'$remoteCampaign/sample-process.py'"
    ) -join ' '
    & ssh @sshArguments $target $remoteCommand
    if ($LASTEXITCODE -ne 0) {
        throw "raw 矩阵执行失败：QoS $qosValue"
    }

    $startPort += 100
}

& scp @scpArguments -r "${target}:$remoteCampaign/results/." $localCampaign
if ($LASTEXITCODE -ne 0) {
    throw "拉回结果失败。"
}

function Write-RawMatrixSummary {
    param(
        [Parameter(Mandatory)]
        [string]$CampaignDirectory
    )

    $entries = @()
    foreach ($repetitionDirectory in Get-ChildItem -LiteralPath $CampaignDirectory -Recurse -Directory -Filter 'repetition-*') {
        $cellName = $repetitionDirectory.Parent.Name
        foreach ($brokerDirectory in Get-ChildItem -LiteralPath $repetitionDirectory.FullName -Directory) {
            $loadPath = Join-Path $brokerDirectory.FullName 'load.json'
            if (-not (Test-Path -LiteralPath $loadPath)) {
                continue
            }

            $sample = $null
            $samplePath = Join-Path $brokerDirectory.FullName 'broker-samples.csv'
            if (Test-Path -LiteralPath $samplePath) {
                $sample = Read-ProcessSamples -Path $samplePath
            }

            $entries += [pscustomobject]@{
                Cell = $cellName
                Broker = $brokerDirectory.Name
                Load = Get-Content -LiteralPath $loadPath -Raw |
                    ConvertFrom-Json
                Sample = $sample
            }
        }
    }

    $summaries = @()
    foreach ($group in $entries | Group-Object Cell, Broker) {
        $first = $group.Group[0]
        $sampleRows = @(
            $group.Group |
                Where-Object { $null -ne $_.Sample } |
                ForEach-Object { $_.Sample })
        $summaries += [pscustomobject]@{
            Cell = $first.Cell
            Broker = $first.Broker
            Runs = $group.Count
            Throughput = Get-Median (@($group.Group | ForEach-Object { $_.Load.PublishWindowThroughputPerSecond }))
            PublishP50 = Get-Median (@($group.Group | ForEach-Object { $_.Load.PublishCallLatencyP50Microseconds }))
            PublishP95 = Get-Median (@($group.Group | ForEach-Object { $_.Load.PublishCallLatencyP95Microseconds }))
            PublishP99 = Get-Median (@($group.Group | ForEach-Object { $_.Load.PublishCallLatencyP99Microseconds }))
            DeliveryP50 = Get-Median (@($group.Group | ForEach-Object { $_.Load.DeliveryLatencyP50Microseconds }))
            DeliveryP95 = Get-Median (@($group.Group | ForEach-Object { $_.Load.DeliveryLatencyP95Microseconds }))
            DeliveryP99 = Get-Median (@($group.Group | ForEach-Object { $_.Load.DeliveryLatencyP99Microseconds }))
            CpuPercent = Get-Median (@($sampleRows | ForEach-Object { $_.CpuPercent }))
            PeakRssMb = (Get-Median (@($sampleRows | ForEach-Object { $_.PeakResidentBytes }))) / 1MB
            PeakPssMb = (Get-Median (@($sampleRows | ForEach-Object { $_.PeakPssBytes }))) / 1MB
            ClientTimingCount = Get-Median (@($group.Group | ForEach-Object { [double]($_.Load.ClientAcknowledgementTiming.Count ?? 0) }))
            ClientWriteP50 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Load.ClientAcknowledgementTiming.WriteP50Microseconds ?? 0) }))
            ClientAckP50 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Load.ClientAcknowledgementTiming.AckP50Microseconds ?? 0) }))
            ClientAckP95 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Load.ClientAcknowledgementTiming.AckP95Microseconds ?? 0) }))
            ClientAckP99 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Load.ClientAcknowledgementTiming.AckP99Microseconds ?? 0) }))
            ClientResumeP50 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Load.ClientAcknowledgementTiming.ResumeP50Microseconds ?? 0) }))
            ClientResumeP95 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Load.ClientAcknowledgementTiming.ResumeP95Microseconds ?? 0) }))
            ClientResumeP99 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Load.ClientAcknowledgementTiming.ResumeP99Microseconds ?? 0) }))
        }
    }

    $summaryJson = Join-Path $CampaignDirectory 'summary.json'
    $summaries |
        ConvertTo-Json -Depth 4 |
        Set-Content -LiteralPath $summaryJson -Encoding utf8

    $lines = @(
        '# Raw benchmark matrix',
        '',
        '| Cell | Broker | Runs | Throughput | Publish p50/p95/p99 µs | Delivery p50/p95/p99 µs | CPU % | Peak RSS MB | Peak PSS MB |',
        '|---|---|---:|---:|---:|---:|---:|---:|---:|'
    )
    foreach ($summary in $summaries | Sort-Object Cell, Broker) {
        $lines += (
            '| {0} | {1} | {2} | {3:N2} | {4:N0}/{5:N0}/{6:N0} | {7:N0}/{8:N0}/{9:N0} | {10:N1} | {11:N1} | {12:N1} |' -f
            $summary.Cell,
            $summary.Broker,
            $summary.Runs,
            $summary.Throughput,
            $summary.PublishP50,
            $summary.PublishP95,
            $summary.PublishP99,
            $summary.DeliveryP50,
            $summary.DeliveryP95,
            $summary.DeliveryP99,
            $summary.CpuPercent,
            $summary.PeakRssMb,
            $summary.PeakPssMb)
    }

    $lines += ''
    foreach ($cellGroup in $summaries | Group-Object Cell) {
        $zero = $cellGroup.Group | Where-Object { $_.Broker -eq 'mqttzero' }
        $net = $cellGroup.Group | Where-Object { $_.Broker -eq 'mqttnet' }
        if ($null -eq $zero -or $null -eq $net) {
            continue
        }
        $ratio = if ($net.Throughput -gt 0) { $zero.Throughput / $net.Throughput } else { 0 }
        $p99Ratio = if ($net.DeliveryP99 -gt 0) { $zero.DeliveryP99 / $net.DeliveryP99 } else { 0 }
        $lines += (
            '- {0}: throughput {1:N3}x, delivery p99 {2:N3}x' -f
            $cellGroup.Name,
            $ratio,
            $p99Ratio)
    }

    $timedSummaries = @(
        $summaries |
            Where-Object { $_.ClientTimingCount -gt 0 } |
            Sort-Object Cell, Broker)
    if ($timedSummaries.Count -gt 0) {
        $lines += ''
        $lines += '## Raw client QoS1 acknowledgement timing'
        $lines += ''
        $lines += '| Cell | Broker | Samples | Write p50 µs | Ack p50/p95/p99 µs | Resume p50/p95/p99 µs |'
        $lines += '|---|---|---:|---:|---:|---:|'
        foreach ($summary in $timedSummaries) {
            $lines += (
                '| {0} | {1} | {2:N0} | {3:N0} | {4:N0}/{5:N0}/{6:N0} | {7:N0}/{8:N0}/{9:N0} |' -f
                $summary.Cell,
                $summary.Broker,
                $summary.ClientTimingCount,
                $summary.ClientWriteP50,
                $summary.ClientAckP50,
                $summary.ClientAckP95,
                $summary.ClientAckP99,
                $summary.ClientResumeP50,
                $summary.ClientResumeP95,
                $summary.ClientResumeP99)
        }
    }

    $summaryMarkdown = Join-Path $CampaignDirectory 'summary.md'
    $lines | Set-Content -LiteralPath $summaryMarkdown -Encoding utf8
}

function Read-ProcessSamples {
    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    $rows = @(Import-Csv -LiteralPath $Path)
    if ($rows.Count -lt 2) {
        return [pscustomobject]@{
            CpuPercent = 0
            PeakResidentBytes = 0
            PeakPssBytes = 0
        }
    }

    $first = $rows[0]
    $last = $rows[$rows.Count - 1]
    $clockTicks = [double]$first.ClockTicksPerSecond
    $elapsedTicks = ([double]$last.UserTicks + [double]$last.SystemTicks) -
        ([double]$first.UserTicks + [double]$first.SystemTicks)
    $elapsedSeconds = ([double]$last.TimestampNs - [double]$first.TimestampNs) / 1e9
    $cpuPercent = if ($elapsedSeconds -gt 0 -and $clockTicks -gt 0) {
        ($elapsedTicks / $clockTicks) / $elapsedSeconds * 100
    } else {
        0
    }

    $peakRss = ($rows | ForEach-Object { [double]$_.PeakResidentBytes } | Measure-Object -Maximum).Maximum
    $peakPss = ($rows | ForEach-Object { [double]$_.PssBytes } | Measure-Object -Maximum).Maximum

    return [pscustomobject]@{
        CpuPercent = $cpuPercent
        PeakResidentBytes = $peakRss
        PeakPssBytes = $peakPss
    }
}

function Get-Median {
    param(
        [Parameter(Mandatory)]
        [double[]]$Values
    )

    $sorted = @($Values | Sort-Object)
    $count = $sorted.Count
    if ($count -eq 0) {
        return 0
    }
    if ($count % 2 -eq 1) {
        return $sorted[[int](($count - 1) / 2)]
    }
    return ($sorted[$count / 2 - 1] + $sorted[$count / 2]) / 2
}

Write-RawMatrixSummary -CampaignDirectory $localCampaign

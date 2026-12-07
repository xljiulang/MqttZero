[CmdletBinding()]
param(
    [string]$SshConfigPath = $env:MQTTZERO_SSH_CONFIG,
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
    [ValidateRange(1048576, 4294967296)]
    [long]$MaxPendingBytes = 4194304,
    [ValidateSet('5', '3.1.1', 'v5', 'v311')]
    [string]$MqttVersion = '5',
    [string]$Brokers = 'mqttzero,mqttnet',
    [ValidateRange(0, 256)]
    [int]$EventLoopShards = 0,
    [ValidateRange(0, 256)]
    [int]$IoQueueCount = 0,
    [switch]$EnableClientTiming,
    [switch]$EnableBrokerDiagnostics,
    [string]$BrokerCpuSet = '',
    [string]$ClientCpuSet = '',
    [ValidateRange(100, 60000)]
    [int]$FanoutProbeMilliseconds = 500,
    [switch]$EnableCpuTrace,
    [ValidateRange(1, 600)]
    [int]$CpuTraceSeconds = 30,
    [string]$CpuTraceProfile = 'dotnet-sampled-thread-time',
    [string]$Campaign = (Get-Date -Format 'yyyyMMdd-HHmmss'),
    [ValidateSet('Run', 'Background', 'Status', 'Fetch', 'Summarize')]
    [string]$Mode = 'Run',
    [ValidateRange(60, 7200)]
    [int]$CellTimeoutSeconds = 900,
    [switch]$Force,
    [switch]$SkipPublish,
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$localCampaign = Join-Path $repoRoot "artifacts/raw-matrix/$Campaign"
$publishDirectory = Join-Path $repoRoot 'artifacts/publish-linux'
$benchmarkProject = Join-Path $repoRoot 'benchmarks/MqttZero.BrokerBenchmarks/MqttZero.BrokerBenchmarks.csproj'
$remoteScript = Join-Path $PSScriptRoot 'run-raw-matrix.sh'
$remoteCampaignScript = Join-Path $PSScriptRoot 'run-raw-campaign.sh'
$sampleScript = Join-Path $repoRoot 'eng/emqtt-bench/sample-process.py'
$qosValues = @($Qos.Split(',') | ForEach-Object { $_.Trim() } | Where-Object { $_ })
$brokerValues = @(
    $Brokers.Split(',') |
        ForEach-Object { $_.Trim() } |
        Where-Object { $_ })
if ($brokerValues.Count -eq 0) {
    throw 'Brokers 不能为空。'
}

foreach ($brokerValue in $brokerValues) {
    if ($brokerValue -notin @('mqttzero', 'mqttnet', 'touchsocket')) {
        throw "Brokers 只支持 mqttzero、mqttnet、touchsocket：$brokerValue"
    }
}

$subscriberValues = @(
    $Subscribers.Split(',') |
        ForEach-Object { $_.Trim() } |
        Where-Object { $_ })
$payloadValues = @(
    $Payload.Split(',') |
        ForEach-Object { $_.Trim() } |
        Where-Object { $_ })

foreach ($value in $qosValues) {
    if ($value -notmatch '^[0-2]$') {
        throw "Qos 只能包含 0、1 或 2：$value"
    }
}

foreach ($value in $subscriberValues) {
    if ($value -notmatch '^[1-9][0-9]*$') {
        throw "Subscribers 只能包含正整数：$value"
    }
}

foreach ($value in $payloadValues) {
    if ($value -notmatch '^[1-9][0-9]*$') {
        throw "Payload 只能包含正整数：$value"
    }
}

$gitCommit = & git -C $repoRoot rev-parse HEAD 2>$null
if ($LASTEXITCODE -ne 0 -or -not $gitCommit) {
    $gitCommit = 'unknown'
}
else {
    $gitCommit = ([string]$gitCommit).Trim()
}

$gitDirty = $false
$gitStatus = & git -C $repoRoot status --porcelain 2>$null
if ($LASTEXITCODE -eq 0 -and $gitStatus) {
    # -r linux-x64 的 publish 会重写 packages.lock.json 的 RID 段，不视为脏改动。
    $unexpected = @(
        $gitStatus | Where-Object { $_ -notmatch 'packages\.lock\.json' })
    if ($unexpected.Count -gt 0) {
        $gitDirty = $true
    }
}

$cells = @()
$cellIndex = 0
foreach ($qosValue in $qosValues) {
    foreach ($subscriberValue in $subscriberValues) {
        foreach ($payloadValue in $payloadValues) {
            $cells += [pscustomobject]@{
                Index = $cellIndex
                Qos = $qosValue
                Subscribers = $subscriberValue
                Payload = $payloadValue
                Name = "qos$qosValue-subs$subscriberValue-payload$payloadValue"
                Port = $StartPort + ($cellIndex * 100)
            }
            $cellIndex++
        }
    }
}

function Get-SshTarget {
    param(
        [Parameter(Mandatory)]
        [string]$ConfigPath
    )

    if (-not (Test-Path -LiteralPath $ConfigPath -PathType Leaf)) {
        throw "SSH 配置不存在：$ConfigPath"
    }

    $config = Get-Content -LiteralPath $ConfigPath -Raw |
        ConvertFrom-Json
    $remoteWorkdir = [string]$config.remote.workdir
    if (-not $remoteWorkdir) {
        throw 'SSH 配置缺少 remote.workdir。'
    }

    $dotnetRoot = [string]$config.remote.dotnetRoot
    $remotePrefix = if ($dotnetRoot) {
        "export DOTNET_ROOT='$dotnetRoot'; export PATH='$dotnetRoot':" + '$PATH' + '; '
    }
    else {
        ''
    }

    $configHost = [string]$config.ssh.configHost
    if ($configHost) {
        # 通过 ssh_config 别名连接（例如 instabox 的本机代理），不需要 host/port/key。
        $sshConfigPath = [string]$config.ssh.configPath
        if ($sshConfigPath -and
            -not (Test-Path -LiteralPath $sshConfigPath -PathType Leaf)) {
            throw "ssh_config 不存在：$sshConfigPath"
        }

        $target = $configHost
        $sshArguments = @()
        $scpArguments = @('-q', '-O')
        if ($sshConfigPath) {
            $sshArguments += @('-F', $sshConfigPath)
            $scpArguments += @('-F', $sshConfigPath)
        }

        $sshArguments += @(
            '-o', 'BatchMode=yes',
            '-o', 'ServerAliveInterval=5',
            '-o', 'ServerAliveCountMax=3'
        )
        $scpArguments += @('-o', 'BatchMode=yes')
    }
    else {
        $hostName = [string]$config.ssh.host
        $port = [int]$config.ssh.port
        $user = [string]$config.ssh.user
        $identityFile = [string]$config.ssh.authentication.identityFile
        $target = "$user@$hostName"
        $sshArguments = @(
            '-o', 'BatchMode=yes',
            '-o', 'StrictHostKeyChecking=yes',
            '-o', 'ServerAliveInterval=5',
            '-o', 'ServerAliveCountMax=3',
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
    }

    return [pscustomobject]@{
        Target = $target
        SshArguments = $sshArguments
        ScpArguments = $scpArguments
        RemoteWorkdir = $remoteWorkdir
        RemotePrefix = $remotePrefix
    }
}

function Get-CampaignRemotePath {
    param(
        [Parameter(Mandatory)]
        $Ssh
    )

    return "$($Ssh.RemoteWorkdir)/raw-matrix/$Campaign"
}

function Invoke-RemoteCommand {
    param(
        [Parameter(Mandatory)]
        $Ssh,

        [Parameter(Mandatory)]
        [string]$Command
    )

    $sshArguments = @($Ssh.SshArguments)
    & ssh @sshArguments $Ssh.Target $Command
    if ($LASTEXITCODE -ne 0) {
        throw "远程命令执行失败（exit=$LASTEXITCODE）：$Command"
    }
}

function Send-RemoteFile {
    param(
        [Parameter(Mandatory)]
        $Ssh,

        [Parameter(Mandatory)]
        [string]$LocalPath,

        [Parameter(Mandatory)]
        [string]$RemotePath
    )

    $scpArguments = @($Ssh.ScpArguments)
    & scp @scpArguments $LocalPath "$($Ssh.Target):$RemotePath"
    if ($LASTEXITCODE -ne 0) {
        throw "上传失败：$LocalPath -> $RemotePath"
    }
}

function Invoke-PublishBenchmark {
    if ($SkipPublish) {
        return
    }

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

function Write-CampaignFiles {
    param(
        [Parameter(Mandatory)]
        [string]$Directory,

        [Parameter(Mandatory)]
        [string]$RemoteCampaign
    )

    New-Item -ItemType Directory -Path $Directory -Force | Out-Null

    $cellText = (@(
        $cells | ForEach-Object {
            "$($_.Qos) $($_.Subscribers) $($_.Payload)"
        }
    ) -join "`n") + "`n"
    [System.IO.File]::WriteAllText(
        (Join-Path $Directory 'cells.txt'),
        $cellText)

    $envText = ((Get-CampaignEnvLines -RemoteCampaign $RemoteCampaign) -join "`n") + "`n"
    [System.IO.File]::WriteAllText(
        (Join-Path $Directory 'campaign.env'),
        $envText)

    $metadata = [ordered]@{
        campaign = $Campaign
        gitCommit = $gitCommit
        gitDirty = $gitDirty
        generatedAtUtc = [datetimeoffset]::UtcNow.ToString('o')
        qos = @($qosValues)
        subscribers = @($subscriberValues)
        payload = @($payloadValues)
        publishers = $Publishers
        repetitions = $Repetitions
        warmupSeconds = $Warmup
        measurementSeconds = $Seconds
        brokers = @($brokerValues)
        mqttVersion = $MqttVersion
        maxPending = $MaxPending
        maxPendingBytes = $MaxPendingBytes
        startPort = $StartPort
        portStride = 100
        cellTimeoutSeconds = $CellTimeoutSeconds
        eventLoopShards = $EventLoopShards
        ioQueueCount = $IoQueueCount
        brokerCpuSet = $BrokerCpuSet
        clientCpuSet = $ClientCpuSet
        cells = @($cells | ForEach-Object {
                [ordered]@{
                    index = $_.Index
                    name = $_.Name
                    qos = $_.Qos
                    subscribers = $_.Subscribers
                    payload = $_.Payload
                    port = $_.Port
                }
            })
    }
    [System.IO.File]::WriteAllText(
        (Join-Path $Directory 'campaign.json'),
        ($metadata | ConvertTo-Json -Depth 6))
}

function Get-CampaignEnvLines {
    param(
        [Parameter(Mandatory)]
        [string]$RemoteCampaign
    )

    return @(
        "CAMPAIGN=$Campaign"
        "GIT_COMMIT=$gitCommit"
        "REMOTE_CAMPAIGN=$RemoteCampaign"
        "PUBLISH_DIR=$RemoteCampaign/publish"
        "SAMPLE_SCRIPT=$RemoteCampaign/sample-process.py"
        "REPETITIONS=$Repetitions"
        "WARMUP=$Warmup"
        "MEASUREMENT_SECONDS=$Seconds"
        "PUBLISHERS=$Publishers"
        "MAX_PENDING=$MaxPending"
        "MAX_PENDING_BYTES=$MaxPendingBytes"
        "MQTT_VERSION=$MqttVersion"
        "BROKERS=$($brokerValues -join ',')"
        "START_PORT=$StartPort"
        "PORT_STRIDE=100"
        "CELL_TIMEOUT=$CellTimeoutSeconds"
        "EVENT_LOOP_SHARDS=$EventLoopShards"
        "IO_QUEUE_COUNT=$IoQueueCount"
        "ENABLE_CPU_TRACE=$(if ($EnableCpuTrace) { 1 } else { 0 })"
        "TRACE_SECONDS=$CpuTraceSeconds"
        "TRACE_PROFILE=$CpuTraceProfile"
        "ENABLE_CLIENT_TIMING=$(if ($EnableClientTiming) { 1 } else { 0 })"
        "ENABLE_BROKER_DIAGNOSTICS=$(if ($EnableBrokerDiagnostics) { 1 } else { 0 })"
        "FANOUT_PROBE_MS=$FanoutProbeMilliseconds"
        "BROKER_CPU_SET=$BrokerCpuSet"
        "CLIENT_CPU_SET=$ClientCpuSet"
    )
}

function Get-CellRemoteCommand {
    param(
        [Parameter(Mandatory)]
        $Ssh,

        [Parameter(Mandatory)]
        $Cell
    )

    $remoteCampaign = Get-CampaignRemotePath -Ssh $Ssh
    $resultsDirectory = "$remoteCampaign/results/qos$($Cell.Qos)"
    return (@(
        "bash '$remoteCampaign/run-raw-matrix.sh'",
        "'$remoteCampaign/publish'",
        "'$resultsDirectory'",
        $Cell.Qos,
        $Cell.Subscribers,
        $Cell.Payload,
        $Repetitions,
        $Warmup,
        $Seconds,
        $Cell.Port,
        $Publishers,
        $MaxPending,
        $EventLoopShards,
        $IoQueueCount,
        $(if ($EnableCpuTrace) { 1 } else { 0 }),
        $CpuTraceSeconds,
        "'$CpuTraceProfile'",
        $(if ($EnableClientTiming) { 1 } else { 0 }),
        $(if ($EnableBrokerDiagnostics) { 1 } else { 0 }),
        $FanoutProbeMilliseconds,
        "'$remoteCampaign/sample-process.py'",
        "'$MqttVersion'",
        "'$($brokerValues -join ',')'",
        $MaxPendingBytes
    ) -join ' ')
}

function Send-CampaignPayload {
    param(
        [Parameter(Mandatory)]
        $Ssh
    )

    $remoteCampaign = Get-CampaignRemotePath -Ssh $Ssh
    Invoke-RemoteCommand -Ssh $Ssh -Command (
        "mkdir -p '$remoteCampaign' '$remoteCampaign/publish' " +
        "'$remoteCampaign/logs'")

    $publishArchive = Join-Path $localCampaign 'publish.tgz'
    if (-not (Test-Path -LiteralPath $publishArchive)) {
        & tar -czf $publishArchive -C $publishDirectory .
        if ($LASTEXITCODE -ne 0) {
            throw "压缩 publish 失败。"
        }
    }

    Send-RemoteFile -Ssh $Ssh -LocalPath $publishArchive `
        -RemotePath "$remoteCampaign/publish.tgz"
    Invoke-RemoteCommand -Ssh $Ssh -Command (
        "tar -xzf '$remoteCampaign/publish.tgz' -C '$remoteCampaign/publish'")
    Send-RemoteFile -Ssh $Ssh -LocalPath $remoteScript `
        -RemotePath "$remoteCampaign/run-raw-matrix.sh"
    Send-RemoteFile -Ssh $Ssh -LocalPath $remoteCampaignScript `
        -RemotePath "$remoteCampaign/run-raw-campaign.sh"
    Send-RemoteFile -Ssh $Ssh -LocalPath $sampleScript `
        -RemotePath "$remoteCampaign/sample-process.py"
    Send-RemoteFile -Ssh $Ssh -LocalPath (Join-Path $localCampaign 'cells.txt') `
        -RemotePath "$remoteCampaign/cells.txt"
    Send-RemoteFile -Ssh $Ssh -LocalPath (Join-Path $localCampaign 'campaign.env') `
        -RemotePath "$remoteCampaign/campaign.env"
    Send-RemoteFile -Ssh $Ssh -LocalPath (Join-Path $localCampaign 'campaign.json') `
        -RemotePath "$remoteCampaign/campaign.json"
}

function Read-RemoteStatus {
    param(
        [Parameter(Mandatory)]
        $Ssh
    )

    $remoteCampaign = Get-CampaignRemotePath -Ssh $Ssh
    $sshArguments = @($Ssh.SshArguments)
    $text = & ssh @sshArguments $Ssh.Target `
        "cat '$remoteCampaign/status.json' 2>/dev/null"
    if ($LASTEXITCODE -ne 0 -or -not $text) {
        return $null
    }

    $json = (@($text) -join "`n").Trim()
    if (-not $json) {
        return $null
    }

    return $json | ConvertFrom-Json
}

function Invoke-RawMatrixFetchCore {
    param(
        [Parameter(Mandatory)]
        $Ssh
    )

    $remoteCampaign = Get-CampaignRemotePath -Ssh $Ssh
    New-Item -ItemType Directory -Path $localCampaign -Force | Out-Null
    Invoke-RemoteCommand -Ssh $Ssh -Command (
        "test -f '$remoteCampaign/results.tgz' || " +
        "tar -C '$remoteCampaign' -czf '$remoteCampaign/results.tgz' results")

    $scpArguments = @($Ssh.ScpArguments)
    & scp @scpArguments `
        "$($Ssh.Target):$remoteCampaign/results.tgz" `
        "$localCampaign/results.tgz"
    if ($LASTEXITCODE -ne 0) {
        throw "拉回结果失败。"
    }
    & tar -xzf "$localCampaign/results.tgz" -C $localCampaign
    if ($LASTEXITCODE -ne 0) {
        throw "解压结果失败。"
    }

    foreach ($name in @('status.json', 'status.jsonl', 'campaign.json', 'campaign.log')) {
        & scp @scpArguments `
            "$($Ssh.Target):$remoteCampaign/$name" `
            "$localCampaign/$name" 2>$null
    }

    Write-RawMatrixSummary -CampaignDirectory $localCampaign
}

function Invoke-RawMatrixRun {
    param(
        [Parameter(Mandatory)]
        $Ssh
    )

    Invoke-PublishBenchmark
    New-Item -ItemType Directory -Path $localCampaign -Force | Out-Null
    Write-CampaignFiles -Directory $localCampaign `
        -RemoteCampaign (Get-CampaignRemotePath -Ssh $Ssh)
    Send-CampaignPayload -Ssh $Ssh

    foreach ($cell in $cells) {
        $remoteCommand = Get-CellRemoteCommand -Ssh $Ssh -Cell $cell
        Invoke-RemoteCommand -Ssh $Ssh -Command ($Ssh.RemotePrefix + $remoteCommand)
    }

    Invoke-RawMatrixFetchCore -Ssh $Ssh
}

function Invoke-RawMatrixBackground {
    param(
        [Parameter(Mandatory)]
        $Ssh
    )

    if ($gitDirty) {
        throw '工作树不干净：后台 campaign 只接受已提交的代码，请先提交或清理工作区。'
    }

    Invoke-PublishBenchmark
    New-Item -ItemType Directory -Path $localCampaign -Force | Out-Null
    $remoteCampaign = Get-CampaignRemotePath -Ssh $Ssh
    Write-CampaignFiles -Directory $localCampaign `
        -RemoteCampaign $remoteCampaign
    Send-CampaignPayload -Ssh $Ssh

    Invoke-RemoteCommand -Ssh $Ssh -Command (
        "cd '$remoteCampaign' && " +
        "setsid --fork nohup bash './run-raw-campaign.sh' './' " +
        "> './campaign.log' 2>&1 < /dev/null; echo launched")

    for ($attempt = 0; $attempt -lt 20; $attempt++) {
        Start-Sleep -Seconds 1
        $status = Read-RemoteStatus -Ssh $Ssh
        if ($null -ne $status) {
            "backgroundStarted=true"
            "state=$($status.state)"
            "cells=$($status.cells_done)/$($status.cells_total)"
            "remoteCampaign=$remoteCampaign"
            "statusCommand=pwsh -NoProfile -File eng/benchmark/run-raw-matrix.ps1 -Mode Status -SshConfigPath '$SshConfigPath' -Campaign $Campaign"
            "fetchCommand=pwsh -NoProfile -File eng/benchmark/run-raw-matrix.ps1 -Mode Fetch -SshConfigPath '$SshConfigPath' -Campaign $Campaign"
            return
        }
    }

    $sshArguments = @($Ssh.SshArguments)
    $logTail = & ssh @sshArguments $Ssh.Target `
        "tail -n 20 '$remoteCampaign/campaign.log' 2>/dev/null"
    throw ("后台 campaign 启动后 20 秒内没有写出 status.json；" +
        "campaign.log 尾部：`n" + (@($logTail) -join "`n"))
}

function Invoke-RawMatrixStatus {
    param(
        [Parameter(Mandatory)]
        $Ssh
    )

    $remoteCampaign = Get-CampaignRemotePath -Ssh $Ssh
    $status = Read-RemoteStatus -Ssh $Ssh
    if ($null -eq $status) {
        "status=unknown"
        "hint=campaign 可能尚未启动，或 status.json 尚未写出"
    }
    else {
        "campaign=$Campaign"
        "state=$($status.state)"
        "cells=$($status.cells_done)/$($status.cells_total)"
        "failed=$($status.cells_failed) skipped=$($status.cells_skipped)"
        "current=$($status.current_cell)"
        "startedAt=$($status.started_at)"
        "updatedAt=$($status.updated_at)"
        if ([double]$status.cells_done -gt 0 -and $status.started_at) {
            $started = [datetimeoffset]::Parse(
                [string]$status.started_at,
                [System.Globalization.CultureInfo]::InvariantCulture)
            $elapsedMinutes = ([datetimeoffset]::UtcNow - $started).TotalMinutes
            $perCellMinutes = $elapsedMinutes / [double]$status.cells_done
            $remainingMinutes =
                ([double]$status.cells_total - [double]$status.cells_done) *
                $perCellMinutes
            "perCellMinutes={0:N1}" -f $perCellMinutes
            "etaMinutes={0:N1}" -f $remainingMinutes
        }
    }

    "--- campaign.log tail"
    $sshArguments = @($Ssh.SshArguments)
    & ssh @sshArguments $Ssh.Target `
        "tail -n 15 '$remoteCampaign/campaign.log' 2>/dev/null"
}

function Invoke-RawMatrixFetch {
    param(
        [Parameter(Mandatory)]
        $Ssh
    )

    $status = Read-RemoteStatus -Ssh $Ssh
    if ($null -eq $status) {
        throw '远程没有 status.json：请确认 campaign 已启动。'
    }
    if ($status.state -ne 'completed' -and -not $Force) {
        throw ("campaign 尚未完成（state={0}，done={1}/{2}）；" +
            '确需拉取部分结果请加 -Force。') -f `
            $status.state, $status.cells_done, $status.cells_total
    }

    Invoke-RawMatrixFetchCore -Ssh $Ssh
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

            $fanout = Read-BrokerFanoutProbe -Path (
                Join-Path $brokerDirectory.FullName 'broker.log')
            $entries += [pscustomobject]@{
                Cell = $cellName
                Broker = $brokerDirectory.Name
                Load = Get-Content -LiteralPath $loadPath -Raw |
                    ConvertFrom-Json
                Sample = $sample
                Fanout = $fanout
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
            CpuMilliseconds = Get-Median (@($sampleRows | ForEach-Object { $_.CpuMilliseconds }))
            CpuPercent = Get-Median (@($sampleRows | ForEach-Object { $_.CpuPercent }))
            CpuMillisecondsPer1000Deliveries = Get-Median (@(
                $group.Group |
                    ForEach-Object {
                        if ($null -eq $_.Sample -or
                            $_.Sample.ElapsedSeconds -le 0 -or
                            $_.Load.EndToEndThroughputPerSecond -le 0 -or
                            $_.Load.PublishedMessages -le 0) {
                            return 0
                        }

                        $deliveriesPerPublish =
                            $_.Load.MeasurementReceivedMessages /
                                $_.Load.PublishedMessages
                        $deliveriesPerSecond =
                            $_.Load.EndToEndThroughputPerSecond *
                                $deliveriesPerPublish
                        if ($deliveriesPerSecond -le 0) {
                            return 0
                        }

                        ($_.Sample.CpuMilliseconds /
                            $_.Sample.ElapsedSeconds) /
                            $deliveriesPerSecond * 1000
                    }))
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
            BrokerQos1Count = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PublishAckCount ?? 0) }))
            BrokerDecodeP50 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PublishDecodeP50Microseconds ?? 0) }))
            BrokerDecodeP95 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PublishDecodeP95Microseconds ?? 0) }))
            BrokerDecodeP99 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PublishDecodeP99Microseconds ?? 0) }))
            BrokerToInboundP50 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PublishToInboundQueuedP50Microseconds ?? 0) }))
            BrokerToInboundP95 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PublishToInboundQueuedP95Microseconds ?? 0) }))
            BrokerToInboundP99 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PublishToInboundQueuedP99Microseconds ?? 0) }))
            BrokerInboundToSubmitP50 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1InboundQueuedToPubAckSubmittedP50Microseconds ?? 0) }))
            BrokerInboundToSubmitP95 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1InboundQueuedToPubAckSubmittedP95Microseconds ?? 0) }))
            BrokerInboundToSubmitP99 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1InboundQueuedToPubAckSubmittedP99Microseconds ?? 0) }))
            BrokerPubAckQueueP50 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PubAckQueueWaitP50Microseconds ?? 0) }))
            BrokerPubAckQueueP95 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PubAckQueueWaitP95Microseconds ?? 0) }))
            BrokerPubAckQueueP99 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PubAckQueueWaitP99Microseconds ?? 0) }))
            BrokerPubAckWriteP50 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PubAckWriteP50Microseconds ?? 0) }))
            BrokerPubAckWriteP95 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PubAckWriteP95Microseconds ?? 0) }))
            BrokerPubAckWriteP99 = Get-Median (@($group.Group | ForEach-Object { [double]($_.Fanout.Qos1PubAckWriteP99Microseconds ?? 0) }))
        }
    }

    $summaryJson = Join-Path $CampaignDirectory 'summary.json'
    $summaries |
        ConvertTo-Json -Depth 4 |
        Set-Content -LiteralPath $summaryJson -Encoding utf8

    $lines = @(
        '# Raw benchmark matrix',
        '',
        '| Cell | Broker | Runs | Throughput | Publish p50/p95/p99 µs | Delivery p50/p95/p99 µs | CPU ms/1000 deliveries | CPU % | Peak RSS MB | Peak PSS MB |',
        '|---|---|---:|---:|---:|---:|---:|---:|---:|---:|'
    )
    foreach ($summary in $summaries | Sort-Object Cell, Broker) {
        $lines += (
            '| {0} | {1} | {2} | {3:N2} | {4:N0}/{5:N0}/{6:N0} | {7:N0}/{8:N0}/{9:N0} | {10:N2} | {11:N1} | {12:N1} | {13:N1} |' -f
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
            $summary.CpuMillisecondsPer1000Deliveries,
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
        $cpuRatio = if ($zero.CpuMillisecondsPer1000Deliveries -gt 0 -and
            $net.CpuMillisecondsPer1000Deliveries -gt 0) {
            $zero.CpuMillisecondsPer1000Deliveries /
                $net.CpuMillisecondsPer1000Deliveries
        } else {
            0
        }
        $p99Ratio = if ($net.DeliveryP99 -gt 0) { $zero.DeliveryP99 / $net.DeliveryP99 } else { 0 }
        $rssRatio = if ($net.PeakRssMb -gt 0) { $zero.PeakRssMb / $net.PeakRssMb } else { 0 }
        $score = if ($ratio -gt 0 -and $cpuRatio -gt 0 -and
            $p99Ratio -gt 0 -and $rssRatio -gt 0) {
            [Math]::Pow($ratio, 0.35) *
                [Math]::Pow(1 / $cpuRatio, 0.30) *
                [Math]::Pow(1 / $p99Ratio, 0.20) *
                [Math]::Pow(1 / $rssRatio, 0.15)
        } else {
            0
        }
        $lines += (
            '- {0}: throughput {1:N3}x, CPU/1000 deliveries {2:N3}x, delivery p99 {3:N3}x, RSS {4:N3}x, composite score {5:N3}' -f
            $cellGroup.Name,
            $ratio,
            $cpuRatio,
            $p99Ratio,
            $rssRatio,
            $score)

        $touch = $cellGroup.Group | Where-Object { $_.Broker -eq 'touchsocket' }
        if ($null -ne $touch) {
            $touchThroughputRatio = if ($net.Throughput -gt 0) {
                $touch.Throughput / $net.Throughput
            } else {
                0
            }
            $touchCpuRatio = if ($touch.CpuMillisecondsPer1000Deliveries -gt 0 -and
                $net.CpuMillisecondsPer1000Deliveries -gt 0) {
                $touch.CpuMillisecondsPer1000Deliveries /
                    $net.CpuMillisecondsPer1000Deliveries
            } else {
                0
            }
            $touchP99Ratio = if ($net.DeliveryP99 -gt 0) {
                $touch.DeliveryP99 / $net.DeliveryP99
            } else {
                0
            }
            $touchRssRatio = if ($net.PeakRssMb -gt 0) {
                $touch.PeakRssMb / $net.PeakRssMb
            } else {
                0
            }
            $lines += (
                '- {0} (touchsocket vs mqttnet): throughput {1:N3}x, CPU/1000 deliveries {2:N3}x, delivery p99 {3:N3}x, RSS {4:N3}x' -f
                $cellGroup.Name,
                $touchThroughputRatio,
                $touchCpuRatio,
                $touchP99Ratio,
                $touchRssRatio)
        }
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

    $brokerDiagnosticSummaries = @(
        $summaries |
            Where-Object { $_.BrokerQos1Count -gt 0 } |
            Sort-Object Cell, Broker)
    if ($brokerDiagnosticSummaries.Count -gt 0) {
        $lines += ''
        $lines += '## MQTTZero broker QoS1 acknowledgement timing'
        $lines += ''
        $lines += '| Cell | Broker | Samples | Decode p50/p95/p99 µs | Publish→inbound p50/p95/p99 µs | Inbound→submit p50/p95/p99 µs | PUBACK queue p50/p95/p99 µs | PUBACK write p50/p95/p99 µs |'
        $lines += '|---|---|---:|---:|---:|---:|---:|---:|'
        foreach ($summary in $brokerDiagnosticSummaries) {
            $lines += (
                '| {0} | {1} | {2:N0} | {3:N0}/{4:N0}/{5:N0} | {6:N0}/{7:N0}/{8:N0} | {9:N0}/{10:N0}/{11:N0} | {12:N0}/{13:N0}/{14:N0} | {15:N0}/{16:N0}/{17:N0} |' -f
                $summary.Cell,
                $summary.Broker,
                $summary.BrokerQos1Count,
                $summary.BrokerDecodeP50,
                $summary.BrokerDecodeP95,
                $summary.BrokerDecodeP99,
                $summary.BrokerToInboundP50,
                $summary.BrokerToInboundP95,
                $summary.BrokerToInboundP99,
                $summary.BrokerInboundToSubmitP50,
                $summary.BrokerInboundToSubmitP95,
                $summary.BrokerInboundToSubmitP99,
                $summary.BrokerPubAckQueueP50,
                $summary.BrokerPubAckQueueP95,
                $summary.BrokerPubAckQueueP99,
                $summary.BrokerPubAckWriteP50,
                $summary.BrokerPubAckWriteP95,
                $summary.BrokerPubAckWriteP99)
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
            CpuMilliseconds = 0
            ElapsedSeconds = 0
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
        CpuMilliseconds = $elapsedTicks / $clockTicks * 1000
        ElapsedSeconds = $elapsedSeconds
        PeakResidentBytes = $peakRss
        PeakPssBytes = $peakPss
    }
}

function Read-BrokerFanoutProbe {
    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    if (-not (Test-Path -LiteralPath $Path)) {
        return $null
    }

    $line = Get-Content -LiteralPath $Path |
        Where-Object { $_.StartsWith('FANOUT ', [StringComparison]::Ordinal) } |
        Select-Object -Last 1
    if ($null -eq $line) {
        return $null
    }

    return $line.Substring('FANOUT '.Length) |
        ConvertFrom-Json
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

if ($DryRun) {
    "mode=$Mode"
    "campaign=$Campaign"
    "sshConfig=$SshConfigPath"
    "qos=$($qosValues -join ',')"
    "subscribers=$($subscriberValues -join ',')"
    "payload=$($payloadValues -join ',')"
    "repetitions=$Repetitions"
    "warmup=$Warmup"
    "seconds=$Seconds"
    "publishers=$Publishers"
    "startPort=$StartPort"
    "maxPending=$MaxPending"
    "maxPendingBytes=$MaxPendingBytes"
    "eventLoopShards=$EventLoopShards"
    "ioQueueCount=$IoQueueCount"
    "enableClientTiming=$($EnableClientTiming.IsPresent)"
    "enableBrokerDiagnostics=$($EnableBrokerDiagnostics.IsPresent)"
    "fanoutProbeMilliseconds=$FanoutProbeMilliseconds"
    "enableCpuTrace=$($EnableCpuTrace.IsPresent)"
    "cpuTraceSeconds=$CpuTraceSeconds"
    "cpuTraceProfile=$CpuTraceProfile"
    "brokerCpuSet=$BrokerCpuSet"
    "clientCpuSet=$ClientCpuSet"
    "gitCommit=$gitCommit"
    "gitDirty=$gitDirty"
    "publish=$publishDirectory"
    "results=$localCampaign"
    "cellTimeoutSeconds=$CellTimeoutSeconds"
    "cells=$($cells.Count)"
    foreach ($cell in $cells) {
        "cell=index:$($cell.Index) name:$($cell.Name) port:$($cell.Port)"
    }
    $placeholderSsh = [pscustomobject]@{
        RemoteWorkdir = '<remote-workdir>'
    }
    "command=$(Get-CellRemoteCommand -Ssh $placeholderSsh -Cell $cells[0])"
    foreach ($line in Get-CampaignEnvLines -RemoteCampaign (
        '<remote-workdir>/raw-matrix/' + $Campaign)) {
        "env=$line"
    }
    if ($SshConfigPath -and (Test-Path -LiteralPath $SshConfigPath -PathType Leaf)) {
        $dryRunSsh = Get-SshTarget -ConfigPath $SshConfigPath
        "sshTarget=$($dryRunSsh.Target)"
        "remoteCampaign=$($dryRunSsh.RemoteWorkdir)/raw-matrix/$Campaign"
        "sshArgumentCount=$(@($dryRunSsh.SshArguments).Count)"
    }
    else {
        "sshTarget=<not-configured>"
        "remoteCampaign=<not-configured>"
    }
    exit 0
}

if ($Mode -eq 'Summarize') {
    if (-not (Test-Path -LiteralPath (Join-Path $localCampaign 'results'))) {
        throw "本地 campaign 目录缺少 results：$localCampaign"
    }

    Write-RawMatrixSummary -CampaignDirectory $localCampaign
    exit 0
}

if (-not $SshConfigPath) {
    throw '请用 -SshConfigPath 或环境变量 MQTTZERO_SSH_CONFIG 指定 SSH 目标配置（格式见 eng/benchmark/README.md）。'
}

$ssh = Get-SshTarget -ConfigPath $SshConfigPath

switch ($Mode) {
    'Run' {
        Invoke-RawMatrixRun -Ssh $ssh
    }
    'Background' {
        Invoke-RawMatrixBackground -Ssh $ssh
    }
    'Status' {
        Invoke-RawMatrixStatus -Ssh $ssh
    }
    'Fetch' {
        Invoke-RawMatrixFetch -Ssh $ssh
    }
}

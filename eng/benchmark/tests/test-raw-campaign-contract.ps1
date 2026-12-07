$ErrorActionPreference = 'Stop'

$script = Join-Path (Split-Path -Parent $PSScriptRoot) 'run-raw-matrix.ps1'
$campaign = 'contract-20260101'
$configPath = Join-Path ([System.IO.Path]::GetTempPath()) (
    "mqttzero-raw-campaign-$([guid]::NewGuid().ToString('N')).json")

$config = [ordered]@{
    ssh = [ordered]@{
        host = '127.0.0.1'
        port = 22
        user = 'bench'
        authentication = [ordered]@{
            identityFile = 'C:/keys/bench'
        }
    }
    remote = [ordered]@{
        workdir = '/srv/mqttzero'
    }
}

[System.IO.File]::WriteAllText(
    $configPath,
    ($config | ConvertTo-Json -Depth 5))

$commonArguments = @(
    '-Qos', '0,1,2',
    '-Subscribers', '1,100',
    '-Payload', '32,8192,65536',
    '-Publishers', '1',
    '-Repetitions', '3',
    '-Warmup', '5',
    '-Seconds', '20',
    '-MaxPendingBytes', '67108864',
    '-StartPort', '23100',
    '-BrokerCpuSet', '0',
    '-ClientCpuSet', '1',
    '-Campaign', $campaign
)

try {
    $background = & pwsh -NoProfile -File $script `
        -Mode Background `
        -SshConfigPath $configPath `
        -DryRun `
        @commonArguments
    if ($LASTEXITCODE -ne 0) {
        throw 'Background dry run failed.'
    }

    $required = @(
        'mode=Background',
        'cells=18',
        'cell=index:0 name:qos0-subs1-payload32 port:23100',
        'cell=index:17 name:qos2-subs100-payload65536 port:24800',
        'cellTimeoutSeconds=900',
        'env=REPETITIONS=3',
        'env=MEASUREMENT_SECONDS=20',
        'env=MAX_PENDING_BYTES=67108864',
        'env=BROKER_CPU_SET=0',
        'env=CLIENT_CPU_SET=1',
        'env=PORT_STRIDE=100',
        'sshTarget=bench@127.0.0.1',
        "remoteCampaign=/srv/mqttzero/raw-matrix/$campaign"
    )

    foreach ($value in $required) {
        if ($background -notcontains $value) {
            throw "缺少 DryRun 输出：$value"
        }
    }
    if ($background -contains 'env=SECONDS=20') {
        throw 'campaign.env 不得使用 bash 内建变量名 SECONDS。'
    }

    $fetch = & pwsh -NoProfile -File $script `
        -Mode Fetch `
        -SshConfigPath $configPath `
        -DryRun `
        @commonArguments
    if ($LASTEXITCODE -ne 0) {
        throw 'Fetch dry run failed.'
    }
    foreach ($value in @('mode=Fetch', 'sshTarget=bench@127.0.0.1')) {
        if ($fetch -notcontains $value) {
            throw "缺少 DryRun 输出：$value"
        }
    }

    $summarize = & pwsh -NoProfile -File $script `
        -Mode Summarize `
        -DryRun `
        @commonArguments
    if ($LASTEXITCODE -ne 0) {
        throw 'Summarize dry run failed.'
    }
    if ($summarize -notcontains 'mode=Summarize') {
        throw '缺少 DryRun 输出：mode=Summarize'
    }
    if ($summarize -notcontains 'sshTarget=<not-configured>') {
        throw 'Summarize 模式不应要求 SSH 配置。'
    }
}
finally {
    Remove-Item -LiteralPath $configPath -Force -ErrorAction SilentlyContinue
}

Write-Output 'Raw campaign contract passed.'

# Run in a fresh pwsh process. Fixed Compose ports must be free.
param([switch]$SqlBenchmark, [switch]$PoolBenchmark, [switch]$FullSuite)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '../..')
if (Test-Path .env) { throw 'Use an isolated checkout without .env overrides.' }
if ($FullSuite) {
    # Run before bringing up Compose so Testcontainers stays independent.
    mvn -B test
    if ($LASTEXITCODE) { throw 'Maven regression failed' }
}
$project = 'notify-verify-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$env:COMPOSE_PROJECT_NAME = $project
$env:COMPOSE_FILE = Join-Path $PWD "target/$project.yml"
$env:SENDER_METRICS_PORT = '19102'
$env:API_METRICS_PORT = '0'
$env:NOTIFY_PACED_RETRY = 'true'
New-Item -ItemType Directory -Path target -Force | Out-Null
$config = Get-Content docker-compose.yml -Raw -Encoding utf8
$config.Replace('container_name: notify-', "container_name: $project-").Replace(' - ./', ' - ../') |
    Set-Content -LiteralPath $env:COMPOSE_FILE -Encoding utf8
try {
    docker compose up -d
    if ($LASTEXITCODE) { throw 'Compose startup failed' }
    if ($FullSuite) {
        # NacosDynamicConfigComposeTest runs multiple senders on the same host.
        $env:SENDER_METRICS_PORT = '0'
        mvn -B test '-Dcompose=true' '-Dload=true' '-Dtest=*ComposeTest' '-Dsurefire.failIfNoSpecifiedTests=false'
        if ($LASTEXITCODE) { throw 'Compose regression failed' }
        return
    }
    if ($PoolBenchmark) {
        & "$PSScriptRoot/pool-benchmark.ps1"
        return
    }
    if ($SqlBenchmark) {
        $env:API_METRICS_PORT = '19101'
        foreach ($level in 'DEBUG','INFO') {
            $env:NOTIFY_SQL_LOG_LEVEL = $level
            mvn -B test '-Dcompose=true' '-Dload=true' '-Dbenchmark=true' '-Dtest=ConcurrentSmsComposeTest#repeatedBurst' '-Dsurefire.failIfNoSpecifiedTests=false' |
                Tee-Object -FilePath "target/$project-$level.log"
            if ($LASTEXITCODE) { throw "Benchmark failed at $level" }
        }
        return
    }
    foreach ($suite in @('BacklogComposeTest,BrokerOutageComposeTest,ProcessCrashComposeTest,ApiOutageRemindComposeTest', 'ReceiptCrashComposeTest', 'ConcurrentSmsComposeTest')) {
        mvn -B test '-Dcompose=true' '-Dload=true' "-Dtest=$suite" '-Dsurefire.failIfNoSpecifiedTests=false'
        if ($LASTEXITCODE) { throw "Failed suite: $suite" }
    }
} finally {
    # Only the isolated project created above owns these volumes.
    docker compose -p $project -f $env:COMPOSE_FILE down --volumes
}

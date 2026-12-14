# Called from verify.ps1 inside a disposable Compose project.
param([ValidateSet('500-30','100-30','50-30','100-20','100-50')][string]$StartAt='500-30')
$ErrorActionPreference = 'Stop'
if ($env:COMPOSE_PROJECT_NAME -notlike 'notify-*' -or !(Test-Path $env:COMPOSE_FILE)) {
    throw 'Run verify.ps1 -PoolBenchmark'
}
$env:API_METRICS_PORT = '19101'
$env:NOTIFY_SQL_LOG_LEVEL = 'INFO'
$prefix = "target/$env:COMPOSE_PROJECT_NAME"
$sql = @"
SELECT UNIX_TIMESTAMP(), COALESCE(SUM(COUNT_STAR),0), COALESCE(SUM(SUM_TIMER_WAIT),0),
 (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME='Innodb_row_lock_waits'),
 (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME='Innodb_row_lock_time')
 FROM performance_schema.events_transactions_summary_by_user_by_event_name WHERE USER='notify_api'
"@
function Read-DatabaseSample {
    $row = docker compose exec -T mysql mysql -uroot -proot -N -B -e $sql
    if ($LASTEXITCODE) { throw 'MySQL sample failed' }
    return $row
}
$cases = @('500-30','100-30','50-30','100-20','100-50')
foreach ($case in $cases[$cases.IndexOf($StartAt)..($cases.Length - 1)]) {
    $env:NOTIFY_API_BATCH_SIZE, $env:NOTIFY_API_POOL_SIZE = $case.Split('-')
    "$case before $(Read-DatabaseSample)" | Add-Content "$prefix-db.tsv"
    mvn -B test '-Dcompose=true' '-Dload=true' '-Dbenchmark=true' '-Dtest=ConcurrentSmsComposeTest#repeatedBurst' '-Dsurefire.failIfNoSpecifiedTests=false' *> "$prefix-$case.log"
    if ($LASTEXITCODE) { throw "Failed $case, see $prefix-$case.log" }
    "$case after $(Read-DatabaseSample)" | Add-Content "$prefix-db.tsv"
}

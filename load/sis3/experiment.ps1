param(
 [Parameter(Mandatory=$true)][ValidateSet('pool10','baseline','replica','partition','combined')][string]$Variant,
 [int]$Repeat=1
)
$ErrorActionPreference='Stop'
$repo=(Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Set-Location $repo
$pool=if($Variant -eq 'pool10'){10}else{50}
$replica=$Variant -in @('replica','combined')
$readHost=if($replica){'postgres-replica'}else{'postgres'}
$target=Join-Path $PSScriptRoot ('results\controlled-'+$Variant+'-r'+$Repeat+'-'+(Get-Date -Format 'yyyyMMdd-HHmmss-fff'))
New-Item -ItemType Directory $target | Out-Null
$compose=@('-f',(Join-Path $repo 'docker-compose.yaml'),'-f',(Join-Path $repo 'docker-compose.replica.yaml'))
function Sql([string]$query){
 $result=docker compose @compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U pastebin -d pastebin -At -c $query
 if($LASTEXITCODE -ne 0){throw 'Database query failed'}
 return ($result -join "`n").Trim()
}
function Ready {
 for($n=0;$n -lt 30;$n++){
  $code=& curl.exe --noproxy '*' --silent --max-time 2 --output NUL --write-out '%{http_code}' http://127.0.0.1:8080/metrics
  if($LASTEXITCODE -eq 0 -and "$code" -eq '200'){return}
  Start-Sleep -Seconds 1
 }
 throw 'App not ready; inspect app logs'
}
function Snapshot([string]$name){
 & curl.exe --noproxy '*' --silent --show-error --max-time 5 --output (Join-Path $target "$name-metrics.txt") http://127.0.0.1:8080/metrics
 if($LASTEXITCODE -ne 0){throw 'Cannot save app metrics'}
 Sql "SELECT now(); SELECT count(*) FROM pastes; SELECT count(*) FROM paste_creation_keys; SELECT state,sync_state,replay_lag FROM pg_stat_replication; SELECT wait_event_type,wait_event,count(*) FROM pg_stat_activity WHERE datname='pastebin' GROUP BY 1,2;" | Set-Content (Join-Path $target "$name-database.txt")
 docker stats --no-stream | Set-Content (Join-Path $target "$name-docker.txt")
}
# Refuse the wrong schema instead of silently changing it or its migration history.
$kind=Sql "SELECT relkind FROM pg_class WHERE oid='paste_creation_keys'::regclass;"
$expected=if($Variant -in @('partition','combined')){'p'}else{'r'}
if($kind -ne $expected){throw "Wrong schema for $Variant. Expected relkind=$expected, got $kind. Apply/roll back the partition migration first."}
if(-not (Get-Content (Join-Path $repo 'internal\app\app.go') -Raw).Contains('os.Getenv("DB_POOL_SIZE")')){throw 'Run enable-pool-setting.ps1 and rebuild app first'}
docker compose @compose stop app
if($LASTEXITCODE -ne 0){throw 'Cannot stop app'}
if($replica){
 # Off-mode runs can outlive retained WAL. Rebootstrap only the verified replica volume.
 $replicaId=docker compose @compose ps -a -q postgres-replica
 if($LASTEXITCODE -ne 0 -or -not $replicaId){throw 'Replica container missing; inspect setup before continuing'}
 $inspectJson=docker inspect "$replicaId"
 if($LASTEXITCODE -ne 0){throw 'Cannot inspect replica; refusing to remove it'}
 $inspectData=@(($inspectJson -join "`n") | ConvertFrom-Json)
 if($inspectData.Count -ne 1){throw 'Expected exactly one replica container'}
 $dataMounts=@($inspectData[0].Mounts | Where-Object { $_.Destination -eq '/var/lib/postgresql/data' })
 if($dataMounts.Count -ne 1 -or $dataMounts[0].Type -ne 'volume' -or $dataMounts[0].Name -ne 'pastebin_postgres_replica_data'){throw 'Unexpected replica volume; refusing to remove it'}
 Write-Host 'Rebuilding replica copy only (pastebin_postgres_replica_data); primary volume is preserved.'
 docker compose @compose stop postgres-replica
 if($LASTEXITCODE -ne 0){throw 'Cannot stop replica'}
 docker compose @compose rm -f postgres-replica
 if($LASTEXITCODE -ne 0){throw 'Cannot remove replica container'}
 docker volume rm pastebin_postgres_replica_data
 if($LASTEXITCODE -ne 0){throw 'Cannot remove replica volume'}
 docker compose @compose up -d --no-deps postgres-replica
}else{
 docker compose @compose stop postgres-replica
}
if($LASTEXITCODE -ne 0){throw 'Cannot configure replica state'}
if($replica){
 Write-Host 'Waiting for initial replica backup and streaming before resetting seed...'
 $streaming=$false
 for($n=0;$n -lt 180;$n++){
  if((Sql "SELECT count(*) FROM pg_stat_replication WHERE state='streaming';") -eq '1'){$streaming=$true;break}
  Start-Sleep -Seconds 2
 }
 if(-not $streaming){throw 'Replica failed to start streaming; inspect replica logs'}
}
& (Join-Path $PSScriptRoot 'reset-benchmark-data.ps1') -ComposeArgs $compose -ReplicaOff:(-not $replica)
if(-not $replica -and (Sql 'SELECT count(*) FROM pg_stat_replication;') -ne '0'){throw 'Unexpected active replica in replica-off experiment'}
$routing=Join-Path $target 'routing.yaml'
@"
services:
  app:
    environment:
      CACHE_ENABLED: "false"
      DB_POOL_SIZE: "$pool"
      READ_DATABASE_URL: "postgres://pastebin:pastebin_local@${readHost}:5432/pastebin?sslmode=disable"
"@ | Set-Content $routing -Encoding utf8
$compose+=@('-f',$routing)
docker compose @compose up -d --no-deps --force-recreate app
if($LASTEXITCODE -ne 0){throw 'Cannot start app'}
Ready
$logs=docker compose @compose logs --tail=40 app
$logs | Set-Content (Join-Path $target 'app-start.txt')
if(-not (($logs -join "`n") -match "Primary pool MaxConns=$pool\b")){throw 'Running app does not confirm the expected pool; rebuild image'}
$image=docker image inspect grafana/k6:latest --format '{{.Id}}'
if($LASTEXITCODE -ne 0){throw 'Local grafana/k6:latest image missing'}
$image="$image".Trim()
docker compose @compose images | Set-Content (Join-Path $target 'images.txt')
docker version | Set-Content (Join-Path $target 'docker-version.txt')
git rev-parse HEAD | Set-Content (Join-Path $target 'git-head.txt')
git diff -- internal/app/app.go internal/repository | Set-Content (Join-Path $target 'source-diff.txt')
Sql 'SELECT version(); SHOW shared_buffers; SHOW max_connections; SHOW synchronous_commit; SELECT relname,pg_total_relation_size(oid) FROM pg_class WHERE relname LIKE ''paste_creation_keys%'' OR relname=''pastes'';' | Set-Content (Join-Path $target 'database-settings.txt')
@{variant=$Variant;repeat=$Repeat;primary_pool=$pool;read_pool=20;replica=$replica;read_host=$readHost;partitioned=($kind -eq 'p');get_rps=1000;create_rps=1000;duration='60s';warmup='30s GET only';seed_rows_each=100000;k6_image=$image;started_utc=[DateTime]::UtcNow.ToString('o')} | ConvertTo-Json | Set-Content (Join-Path $target 'conditions.json')
$warmupExit=0
$measureExit=0
foreach($phase in @('warmup','measurement')){
 $warm=$phase -eq 'warmup'
 $duration=if($warm){'30s'}else{'60s'}
 $readOnly=if($warm){'true'}else{'false'}
 if(-not $warm){
  if((Sql 'SELECT (SELECT count(*) FROM pastes), (SELECT count(*) FROM paste_creation_keys);') -ne '100000|100000'){throw 'Database changed during warmup; measurement aborted'}
  if($replica -and (Sql "SELECT count(*) FROM pg_stat_replication WHERE state='streaming';") -ne '1'){throw 'Replication not streaming before measurement'}
 }
 Snapshot "$phase-before"
 [DateTime]::UtcNow.ToString('o') | Set-Content (Join-Path $target "$phase-start-utc.txt")
 Write-Host "$Variant / $phase : GET=1000/s; CREATE=$(if($warm){0}else{1000})/s"
 docker run --rm -v "${PSScriptRoot}:/work:ro" -v "${target}:/results" $image run -e "MODE=$Variant" -e "PHASE=$phase" -e GET_RPS=1000 -e CREATE_RPS=1000 -e "DURATION=$duration" -e "READ_ONLY_WARMUP=$readOnly" /work/mixed-load.js
 $exitCode=$LASTEXITCODE
 [DateTime]::UtcNow.ToString('o') | Set-Content (Join-Path $target "$phase-end-utc.txt")
 if($warm){$warmupExit=$exitCode}else{$measureExit=$exitCode}
 Snapshot "$phase-after"
 if($exitCode -ne 0 -and $exitCode -ne 99){throw "k6 failed with exit=$exitCode. Evidence: $target"}
}
$replicationValid=if($replica){(Sql "SELECT count(*) FROM pg_stat_replication WHERE state='streaming';") -eq '1'}else{(Sql 'SELECT count(*) FROM pg_stat_replication;') -eq '0'}
$results=Get-Content (Join-Path $target 'measurement-compact.json') -Raw | ConvertFrom-Json
$table=$results | ForEach-Object {
 [pscustomobject]@{Variant=$Variant;Repeat=$Repeat;Operation=$_.operation;Pool=$pool;TargetRPS=1000;p50_ms=$_.latency_ms.med;p95_ms=$_.latency_ms.'p(95)';p99_ms=$_.latency_ms.'p(99)';ErrorRate=$_.failed.rate;SuccessRPS=$_.successful.rate;Dropped=$_.dropped.count;WarmupExit=$warmupExit;MeasurementExit=$measureExit;ReplicationStateValid=$replicationValid;Results=$target}
}
$table | Export-Csv (Join-Path $target 'comparison.csv') -NoTypeInformation -Encoding utf8
$table | Format-Table Variant,Operation,p95_ms,p99_ms,SuccessRPS,Dropped -AutoSize
$all=Get-ChildItem (Join-Path $PSScriptRoot 'results') -Directory -Filter 'controlled-*' | ForEach-Object { $csv=Join-Path $_.FullName 'comparison.csv'; if(Test-Path $csv){Import-Csv $csv} }
$all | Export-Csv (Join-Path $PSScriptRoot 'results\controlled-comparison.csv') -NoTypeInformation -Encoding utf8
& (Join-Path $PSScriptRoot 'render-results.ps1')
@{warmup_exit=$warmupExit;measurement_exit=$measureExit;replication_state_valid=$replicationValid;scope='Fresh-seed test; GET-only warmup, CREATE startup included. No CPU/disk isolation. Replication checked at boundaries, not continuously.'} | ConvertTo-Json | Set-Content (Join-Path $target 'status.json')
Write-Host "Saved: $target"
Write-Host 'Combined CSV: results\controlled-comparison.csv'
if($measureExit -ne 0 -or $warmupExit -ne 0 -or -not $replicationValid){Write-Warning 'Not a clean pass. Keep dropped counts and status in the report.'}

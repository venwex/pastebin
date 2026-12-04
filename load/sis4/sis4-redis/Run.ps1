param(
 [ValidateRange(1,10000)][int]$GetRps=900,
 [ValidateRange(1,10000)][int]$CreateRps=100,
 [ValidateRange(1,10)][int]$Repeats=3,
 [ValidateRange(10,600)][int]$Seconds=60,
 [switch]$ResetTestData
)
$ErrorActionPreference='Stop'
if(-not $ResetTestData){throw 'Use -ResetTestData: both tables in the SIS4 test database will be reset before every repeat. Compose SIS3 is not touched.'}
$ctx='kind-pastebin-sis4'; $ns='pastebin-sis4'
. (Join-Path $PSScriptRoot 'Select-AppPod.ps1')
function K([string[]]$Arguments){
 Write-Host ("[{0}] kubectl {1}" -f (Get-Date -Format 'HH:mm:ss'),($Arguments -join ' '))
 $requestTimeout='15s'
 if($Arguments[0] -in @('wait','rollout')){$requestTimeout='240s'}
 $output=& kubectl --request-timeout=$requestTimeout --context $ctx -n $ns @Arguments
 if($LASTEXITCODE -ne 0){throw "kubectl failed: $($Arguments -join ' ')"}
 return $output
}
function SQL([string]$Pod,[string]$Query){return ((K @('exec',$Pod,'--','psql','-v','ON_ERROR_STOP=1','-U','pastebin','-d','pastebin','-Atc',$Query)) -join "`n").Trim()}
function SaveJson($Value,[string]$Path){
 Write-Host "Saving JSON: $Path"
 $json=Microsoft.PowerShell.Utility\ConvertTo-Json -InputObject $Value -Depth 30
 [System.IO.File]::WriteAllText($Path,$json,(New-Object System.Text.UTF8Encoding($false)))
}
function ApplyObject($Value,[string]$Path){SaveJson $Value $Path; K @('apply','-f',$Path) | Out-Host}
function Snapshot([string]$Prefix){
 K @('exec','deployment/redis','--','redis-cli','INFO','server') | Set-Content "$Prefix-redis-server.txt" -Encoding UTF8
 K @('exec','deployment/redis','--','redis-cli','INFO','stats') | Set-Content "$Prefix-redis-stats.txt" -Encoding UTF8
 K @('exec','deployment/redis','--','redis-cli','INFO','memory') | Set-Content "$Prefix-redis-memory.txt" -Encoding UTF8
 K @('exec','deployment/redis','--','redis-cli','INFO','commandstats') | Set-Content "$Prefix-redis-commands.txt" -Encoding UTF8
 K @('get','pods','-o','json') | Set-Content "$Prefix-pods.json" -Encoding UTF8
 SQL 'postgres-0' "SELECT json_build_object('time',clock_timestamp(),'pastes',(SELECT count(*) FROM pastes),'keys',(SELECT count(*) FROM paste_creation_keys),'replication',(SELECT json_agg(r) FROM (SELECT application_name,state,sync_state,replay_lag,pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn) AS lag_bytes FROM pg_stat_replication) r));" | Set-Content "$Prefix-db.json" -Encoding UTF8
 K @('exec','deployment/app','--','wget','-qO-','http://localhost:8080/metrics') | Set-Content "$Prefix-metrics.txt" -Encoding UTF8
}
function WaitReplica {
 Write-Host 'Checking replication and waiting for WAL replay...'
 $target=SQL 'postgres-0' 'SELECT pg_current_wal_lsn();'
 $replicaDeadline=(Get-Date).AddSeconds(120)
 while((Get-Date) -lt $replicaDeadline){
  $caught=SQL 'postgres-replica-0' "SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= '$target'::pg_lsn;"
  $stream=SQL 'postgres-0' "SELECT count(*) FROM pg_stat_replication WHERE application_name='sis4_replica' AND state='streaming' AND sync_state='async';"
  if($caught -eq 't' -and $stream -eq '1'){Write-Host 'Replica caught up.';return}
  Write-Host "Replica: replay caught up=$caught; streaming connections=$stream"
  Start-Sleep -Seconds 2
 }
 throw 'Replica did not catch up within 120s; benchmark stopped.'
}
function Phase([string]$Name,[int]$Duration,[int]$Repeat,[string]$Folder){
 $podName='k6-'+$runId+'-r'+$Repeat+'-'+$Name
 $warm=if($Name -eq 'warmup'){'true'}else{'false'}
 $shell='k6 run /scripts/load.js; rc=$?; echo "$rc" > /results/exit.tmp; mv /results/exit.tmp /results/exit-code; exec tail -f /dev/null'
 $envs=@{GET_RPS="$GetRps";CREATE_RPS="$CreateRps";DURATION="${Duration}s";READ_ONLY_WARMUP=$warm;PHASE=$Name;MODE='sis4-redis';REPEAT="$Repeat"}
 $pod=@{apiVersion='v1';kind='Pod';metadata=@{name=$podName;namespace=$ns;labels=@{app='sis4-k6';run=$runId}};spec=@{
  restartPolicy='Never';securityContext=@{fsGroup=12345};containers=@(@{
   name='k6';image='grafana/k6:1.0.0';imagePullPolicy='IfNotPresent';command=@('sh','-c',$shell)
   env=@($envs.GetEnumerator() | ForEach-Object {@{name=$_.Key;value=$_.Value}})
   resources=@{requests=@{cpu='500m';memory='256Mi'};limits=@{memory='1Gi'}}
   volumeMounts=@(@{name='script';mountPath='/scripts';readOnly=$true},@{name='results';mountPath='/results'})
  });volumes=@(@{name='script';configMap=@{name=$configName}},@{name='results';emptyDir=@{}})
 }}
 ApplyObject $pod (Join-Path $Folder "$Name-pod.yaml.json")
 try {
  K @('wait','--for=condition=Ready',"pod/$podName",'--timeout=180s') | Out-Host
  $p=K @('get','pod',$podName,'-o','json') | ConvertFrom-Json
  $image=$p.status.containerStatuses[0].imageID
  if($script:k6Image -and $script:k6Image -ne $image){throw 'k6 image changed within this series'}
  $script:k6Image=$image
  $image | Set-Content (Join-Path $Folder "$Name-image.txt")
  $deadline=(Get-Date).AddSeconds($Duration+90)
  $code=$null
  while((Get-Date) -lt $deadline){
   $state=K @('get','pod',$podName,'-o','json') | ConvertFrom-Json
   if($state.status.phase -in @('Failed','Succeeded')){throw 'Load container terminated before results were collected'}
   $raw=& kubectl --context $ctx -n $ns exec $podName -- sh -c 'if [ -f /results/exit-code ]; then cat /results/exit-code; fi'
   if($LASTEXITCODE -ne 0){throw 'Cannot read k6 status'}
   if(($raw -join '').Trim() -match '^\d+$'){$code=[int](($raw -join '').Trim());break}
   SQL 'postgres-0' "SELECT json_build_object('time',clock_timestamp(),'activity',(SELECT json_agg(a) FROM (SELECT state,wait_event_type,wait_event,count(*) FROM pg_stat_activity WHERE datname='pastebin' GROUP BY 1,2,3) a),'replication',(SELECT json_agg(r) FROM (SELECT state,sync_state,pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn) AS lag_bytes FROM pg_stat_replication) r));" | Add-Content (Join-Path $Folder "$Name-db-samples.jsonl") -Encoding UTF8
   Start-Sleep -Seconds 5
  }
  if($null -eq $code){throw 'k6 did not finish within its time budget'}
  foreach($file in @("$Name-compact.json","$Name-summary.json")){
   K @('exec',$podName,'--','cat',"/results/$file") | Set-Content (Join-Path $Folder $file) -Encoding UTF8
  }
  K @('logs',$podName) | Set-Content (Join-Path $Folder "$Name.log") -Encoding UTF8
  $code | Set-Content (Join-Path $Folder "$Name-exit.txt")
  if($code -notin @(0,99)){throw "k6 failed with exit $code"}
  if($code -eq 99){Write-Warning "$Name thresholds exceeded; evidence saved. This is not a clean pass."}
  K @('delete','pod',$podName,'--wait=false') | Out-Host
  return $code
 } catch {
  & kubectl --context $ctx -n $ns logs $podName 2>&1 | Set-Content (Join-Path $Folder "$Name-error.log") -Encoding UTF8
  & kubectl --context $ctx -n $ns get pod $podName -o json | Set-Content (Join-Path $Folder "$Name-error-pod.json") -Encoding UTF8
  Write-Warning "Retained pod $podName for inspection."
  throw
 }
}

# Read-only preflight before reset; always use the dedicated SIS4 context.
Write-Host 'Starting SIS4 Redis preflight. No tables have been reset yet.'
$dep=K @('get','deployment','app','-o','json') | ConvertFrom-Json
$appEnv=$dep.spec.template.spec.containers[0].env
$viewMode=($appEnv | Where-Object name -eq 'VIEW_MODE').value
if($viewMode -and $viewMode -ne 'off'){throw 'View analytics is enabled. This runner does not reset Kafka/analytics; use the dedicated analytics experiment instead.'}
foreach($pair in @(@('CACHE_ENABLED','true'),@('GRPC_ENABLED','false'),@('DB_POOL_SIZE','50'))){
 if(($appEnv | Where-Object name -eq $pair[0]).value -ne $pair[1]){throw "Unexpected $($pair[0]); refusing to label this baseline"}
}
$read=$appEnv | Where-Object name -eq 'READ_DATABASE_URL'
if($read.valueFrom.secretKeyRef.name -ne 'database' -or $read.valueFrom.secretKeyRef.key -ne 'READ_DATABASE_URL'){throw 'Unexpected replica URL configuration'}
if($dep.spec.replicas -ne 1){throw 'Baseline requires exactly one application replica'}
$hpas=K @('get','hpa','-o','json') | ConvertFrom-Json
if(@($hpas.items | Where-Object {$_.spec.scaleTargetRef.name -eq 'app'}).Count){throw 'Disable HPA before baseline'}
if((SQL 'postgres-0' "SELECT relkind FROM pg_class WHERE oid='paste_creation_keys'::regclass;") -ne 'p'){throw 'Expected partitioned key table'}
WaitReplica
$runId=(Get-Date -Format 'yyyyMMdd-HHmmss')+'-'+(Get-Random -Minimum 100 -Maximum 999)
$out=Join-Path $PSScriptRoot ('results/redis-'+$runId)
New-Item -ItemType Directory -Force $out | Out-Null
Write-Host "Results folder: $out"
$lock=$null
try {
 Write-Host 'Acquiring local benchmark lock...'
 $lock=[System.IO.File]::Open((Join-Path (Split-Path $PSScriptRoot -Parent) 'sis4-baseline/running.lock'),[System.IO.FileMode]::OpenOrCreate,[System.IO.FileAccess]::ReadWrite,[System.IO.FileShare]::None)
 Write-Host 'Lock acquired. Reading k6 script...'
 $configName='k6-'+$runId
 $loadSource=[System.IO.File]::ReadAllText((Join-Path $PSScriptRoot 'load.js'))
 Write-Host 'Preparing k6 ConfigMap...'
 ApplyObject @{apiVersion='v1';kind='ConfigMap';metadata=@{name=$configName;namespace=$ns};data=@{'load.js'=$loadSource}} (Join-Path $out 'script-config.json')
 Copy-Item (Join-Path $PSScriptRoot 'load.js'),(Join-Path $PSScriptRoot 'reset-seed.sql') -Destination $out
 SaveJson @{getRps=$GetRps;createRps=$CreateRps;seconds=$Seconds;repeats=$Repeats;warmupSeconds=30;vusPerOperation=200;distribution='uniform 80000 active seed pastes';seedCount=100000;context=$ctx;namespace=$ns;startedUtc=[DateTime]::UtcNow.ToString('o')} (Join-Path $out 'conditions.json')
 SaveJson $dep (Join-Path $out 'app-deployment.json')
 K @('get','statefulsets','-o','json') | Set-Content (Join-Path $out 'statefulsets.json') -Encoding UTF8
 $allRows=@()
 for($repeat=1;$repeat -le $Repeats;$repeat++){
  $folder=Join-Path $out "repeat-$repeat"; New-Item -ItemType Directory -Force $folder | Out-Null
  Write-Host "Repeat $repeat/${Repeats}: resetting only the SIS4 test database"
  K @('scale','deployment/app','--replicas=0') | Out-Host
  try {
   K @('wait','--for=delete','pod','-l','app=app','--timeout=60s') | Out-Host
   Get-Content (Join-Path $PSScriptRoot 'reset-seed.sql') -Raw | & kubectl --context $ctx -n $ns exec -i postgres-0 -- psql -v ON_ERROR_STOP=1 -U pastebin -d pastebin | Out-Host
   if($LASTEXITCODE -ne 0){throw 'Seed failed; no benchmark executed'}
   if((SQL 'postgres-0' 'SELECT (SELECT count(*) FROM pastes)::text || chr(124) || (SELECT count(*) FROM paste_creation_keys)::text;') -ne '100000|100000'){throw 'Seed counts mismatch'}
   K @('exec','deployment/redis','--','redis-cli','FLUSHDB','SYNC') | Out-Host
   if(((K @('exec','deployment/redis','--','redis-cli','DBSIZE')) -join '').Trim() -ne '0'){throw 'Redis not empty after reset'}
   SQL 'postgres-0' 'CHECKPOINT;' | Out-Host
   WaitReplica
  } finally {K @('scale','deployment/app','--replicas=1') | Out-Host}
  K @('rollout','status','deployment/app','--timeout=180s') | Out-Host
  $appPod=Get-ReadyRedisAppPod
  $startupLog=K @('logs',$appPod,'-c','app')
  if(($startupLog -join "
") -notmatch 'Connected to Redis'){throw 'Application did not connect to Redis; benchmark refused'}
  Start-Sleep -Seconds 10
  $warm=Phase 'warmup' 30 $repeat $folder
  WaitReplica
  Snapshot (Join-Path $folder 'before')
  $start=[DateTime]::UtcNow.ToString('o')
  $exit=Phase 'measurement' $Seconds $repeat $folder
  $end=[DateTime]::UtcNow.ToString('o')
  Snapshot (Join-Path $folder 'after')
  K @('logs','deployment/app','--tail=100') | Set-Content (Join-Path $folder 'app.log') -Encoding UTF8
  $stream=SQL 'postgres-0' "SELECT count(*) FROM pg_stat_replication WHERE application_name='sis4_replica' AND state='streaming' AND sync_state='async';"
  SaveJson @{warmupExit=$warm;measurementExit=$exit;replicationStreamingAfter=($stream -eq '1');startUtc=$start;endUtc=$end;complete=$true} (Join-Path $folder 'status.json')
  $rows=Get-Content (Join-Path $folder 'measurement-compact.json') -Raw | ConvertFrom-Json
  foreach($r in $rows){$allRows += [pscustomobject]@{Repeat=$repeat;Operation=$r.operation;TargetRPS=$r.requested_rps;p50_ms=$r.latency_ms.med;p95_ms=$r.latency_ms.'p(95)';p99_ms=$r.latency_ms.'p(99)';ErrorRate=$r.failed.rate;SuccessRPS=$r.successful.rate;Dropped=$r.dropped.count;WarmupExit=$warm;MeasurementExit=$exit;ReplicationStreamingAfter=($stream -eq '1')}}
  $beforeStats=[System.IO.File]::ReadAllText((Join-Path $folder 'before-redis-stats.txt'))
  $afterStats=[System.IO.File]::ReadAllText((Join-Path $folder 'after-redis-stats.txt'))
  $cacheSummary=@{}
  $beforeServer=[System.IO.File]::ReadAllText((Join-Path $folder 'before-redis-server.txt'))
  $afterServer=[System.IO.File]::ReadAllText((Join-Path $folder 'after-redis-server.txt'))
  $beforeRun=[regex]::Match($beforeServer,'(?m)^run_id:([^\r\n]+)').Groups[1].Value
  $afterRun=[regex]::Match($afterServer,'(?m)^run_id:([^\r\n]+)').Groups[1].Value
  if(-not $beforeRun -or $beforeRun -ne $afterRun){throw 'Redis restarted during measurement; counters are not comparable. Raw evidence retained.'}
  foreach($key in @('keyspace_hits','keyspace_misses','evicted_keys','expired_keys')){
   $bm=[regex]::Match($beforeStats,"(?m)^"+$key+":(\d+)")
   $am=[regex]::Match($afterStats,"(?m)^"+$key+":(\d+)")
   if(-not $bm.Success -or -not $am.Success){throw "Missing Redis counter: $key"}
   $cacheSummary[$key]=[long]$am.Groups[1].Value-[long]$bm.Groups[1].Value
  }
  $total=$cacheSummary.keyspace_hits+$cacheSummary.keyspace_misses
  $cacheSummary['hit_ratio']=if($total -gt 0){$cacheSummary.keyspace_hits/$total}else{$null}
  SaveJson $cacheSummary (Join-Path $folder 'cache-summary.json')
  Write-Host ("Cache hits={0}; misses={1}; hit ratio={2:P1}; evicted={3}" -f $cacheSummary.keyspace_hits,$cacheSummary.keyspace_misses,$cacheSummary.hit_ratio,$cacheSummary.evicted_keys)
  $allRows | Export-Csv (Join-Path $out 'comparison.csv') -NoTypeInformation -Encoding UTF8
  $allRows | ConvertTo-Html -Title 'SIS4 Redis' -Head '<meta charset="utf-8"><style>body{font:16px system-ui;margin:32px}table{border-collapse:collapse}th,td{padding:10px;border:1px solid #ccc}th{background:#eee}</style>' -PreContent '<h1>SIS4 Redis</h1><p>900/100 is the default; actual requested rates are in TargetRPS. Latencies are milliseconds. Each repeat is separate. Exit 99 indicates failed thresholds; dropped iterations were not sent to the server. ErrorRate=0 alone is not a clean pass. See conditions.json and per-repeat status.json.</p>' | Set-Content (Join-Path $out 'report.html') -Encoding UTF8
  $allRows | Format-Table -AutoSize | Out-Host
  if($stream -ne '1'){throw 'Replication lost: evidence retained; remaining repeats stopped'}
 }
 K @('delete','configmap',$configName) | Out-Host
} finally {
 if($lock){$lock.Dispose()}
 Write-Host "Results: $out"
}

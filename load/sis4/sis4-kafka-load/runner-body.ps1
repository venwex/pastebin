# This body is combined with the unchanged load/snapshot helpers by build-runner.ps1.
function Counter([string]$Path,[string]$Mode,[string]$Result){
 $text=[IO.File]::ReadAllText($Path)
 $lines=@($text -split "`n" | Where-Object {$_ -match '^pastebin_view_submissions_total\{' -and $_ -match ('mode="'+$Mode+'"') -and $_ -match ('result="'+$Result+'"')})
 $sum=0.0
 foreach($line in $lines){$sum += [double]::Parse(($line.Trim() -split '\s+')[-1],[Globalization.CultureInfo]::InvariantCulture)}
 return $sum
}
function AnalyticsCounts {
 return (SQL 'postgres-0' "SELECT json_build_object('events',(SELECT count(*) FROM processed_view_events),'views',(SELECT coalesce(sum(views),0) FROM paste_view_counts));" | ConvertFrom-Json)
}
function ConsumerLag([string]$Group,[string]$Topic,[string]$File){
 $raw=K @('exec','kafka-0','--','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--group',$Group)
 $raw | Set-Content $File -Encoding UTF8
 $sum=0L; $partitions=0
 foreach($line in $raw){
  $fields=$line.Trim() -split '\s+'
  if($fields.Count -ge 6 -and $fields[0] -eq $Group -and $fields[1] -eq $Topic){
   if($fields[5] -notmatch '^\d+$'){return $null}
   $sum += [long]$fields[5]; $partitions++
  }
 }
 if($partitions -ne 3){return $null}
 return $sum
}
function Reports {
 $allRows | Export-Csv (Join-Path $out 'comparison.csv') -NoTypeInformation -Encoding UTF8
 $deliveryRows | Export-Csv (Join-Path $out 'delivery.csv') -NoTypeInformation -Encoding UTF8
 $html='<html><head><meta charset="utf-8"><title>SIS4 sync / Kafka</title><style>body{font:16px system-ui;margin:24px}table{border-collapse:collapse;margin-bottom:28px}td,th{padding:8px;border:1px solid #ccc}th{background:#eee}.scroll{overflow:auto}</style></head><body><h1>Sync / Kafka</h1><p>Latency: milliseconds. Same seed, Redis enabled, 900 GET/s + 100 CREATE/s by default. Warmup has analytics OFF in both modes. Broker stays running; worker runs only for Kafka. Results are separate repeats, not pooled percentiles.</p><h2>HTTP</h2><div class="scroll">'
 $html += ($allRows | ConvertTo-Html -Fragment | Out-String)
 $html += '</div><h2>View delivery</h2><p>Accepted = confirmed submissions. Unknown = failed or ambiguous submissions; HTTP can still succeed. Lag = uncommitted Kafka messages. DrainSeconds is an upper bound measured after collecting HTTP results, not an exact completion timestamp. HTTP error rate zero does not prove analytics delivery. Exit 99 means load thresholds failed.</p><div class="scroll">'
 $html += ($deliveryRows | ConvertTo-Html -Fragment | Out-String)
 $html += '</div></body></html>'
 [IO.File]::WriteAllText((Join-Path $out 'report.html'),$html,(New-Object Text.UTF8Encoding($true)))
}

Write-Host 'SIS4 sync / Kafka comparison. No reset performed yet.'
$dep=K @('get','deployment','app','-o','json') | ConvertFrom-Json
$worker=K @('get','deployment','views-worker','-o','json') | ConvertFrom-Json
$appEnv=$dep.spec.template.spec.containers[0].env
foreach($pair in @(@('CACHE_ENABLED','true'),@('GRPC_ENABLED','false'),@('DB_POOL_SIZE','50'))){
 if(($appEnv | Where-Object name -eq $pair[0]).value -ne $pair[1]){throw "Unexpected $($pair[0])"}
}
if(-not ($appEnv | Where-Object name -eq 'VIEW_MODE')){throw 'Install the Kafka package first'}
$read=$appEnv | Where-Object name -eq 'READ_DATABASE_URL'
if($read.valueFrom.secretKeyRef.key -ne 'READ_DATABASE_URL'){throw 'Expected read replica configuration'}
if($dep.spec.replicas -ne 1){throw 'Expected one app pod'}
$hpas=K @('get','hpa','-o','json') | ConvertFrom-Json
if(@($hpas.items | Where-Object {$_.spec.scaleTargetRef.name -in @('app','views-worker')}).Count){throw 'Disable app/worker HPA for this comparison'}
if((SQL 'postgres-0' "SELECT relkind FROM pg_class WHERE oid='paste_creation_keys'::regclass;") -ne 'p'){throw 'Expected partitioned key table'}
SQL 'postgres-0' 'SELECT count(*) FROM processed_view_events;' | Out-Host
WaitReplica
$seriesId=(Get-Date -Format 'yyyyMMdd-HHmmss')+'-'+(Get-Random -Minimum 100 -Maximum 999)
$out=Join-Path $PSScriptRoot ('results/compare-'+$seriesId)
New-Item -ItemType Directory -Force $out | Out-Null
$lock=$null; $allRows=@(); $deliveryRows=@()
try {
 $lock=[IO.File]::Open((Join-Path (Split-Path $PSScriptRoot -Parent) 'sis4-baseline/running.lock'),[IO.FileMode]::OpenOrCreate,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
 $active=K @('get','pods','-l','app=sis4-k6','-o','json') | ConvertFrom-Json
 if(@($active.items).Count){throw 'Existing k6 pods found; inspect them before starting another test'}
 SaveJson $dep (Join-Path $out 'original-app.json'); SaveJson $worker (Join-Path $out 'original-worker.json')
 Copy-Item "$PSScriptRoot/load.js","$PSScriptRoot/reset-seed.sql","$PSScriptRoot/Run.ps1" $out
 SaveJson @{getRps=$GetRps;createRps=$CreateRps;seconds=$Seconds;repeats=$Repeats;warmupSeconds=30;warmupAnalytics='off';primaryPool=50;workerPool=5;brokerBothModes=$true;consumerOnlyKafka=$true;seedCount=100000;distribution='uniform 80000 active pastes';context=$ctx;namespace=$ns;startedUtc=[DateTime]::UtcNow.ToString('o')} (Join-Path $out 'conditions.json')
 $configName='k6-'+$seriesId
 ApplyObject @{apiVersion='v1';kind='ConfigMap';metadata=@{name=$configName;namespace=$ns};data=@{'load.js'=[IO.File]::ReadAllText("$PSScriptRoot/load.js")}} (Join-Path $out 'script-config.json')
 for($repeat=1;$repeat -le $Repeats;$repeat++){
  $order=if($repeat % 2 -eq 1){@('sync','kafka')}else{@('kafka','sync')}
  foreach($mode in $order){
   $runId=$seriesId+'-'+$mode
   $folder=Join-Path $out "$mode-$repeat"; New-Item -ItemType Directory -Force $folder | Out-Null
   Write-Host "=== Pair $repeat/$Repeats : $mode ==="
   K @('scale','deployment/app','deployment/views-worker','--replicas=0') | Out-Host
   K @('wait','--for=delete','pod','-l','app=app','--timeout=90s') | Out-Host
   K @('wait','--for=delete','pod','-l','app=views-worker','--timeout=90s') | Out-Host
   K @('set','env','deployment/app','VIEW_MODE=off') | Out-Host
   Get-Content "$PSScriptRoot/reset-seed.sql" -Raw | & kubectl --context $ctx -n $ns exec -i postgres-0 -- psql -v ON_ERROR_STOP=1 -U pastebin -d pastebin | Out-Host
   if($LASTEXITCODE -ne 0){throw 'Seed failed; app remains stopped'}
   if((SQL 'postgres-0' 'SELECT (SELECT count(*) FROM pastes)::text || chr(124) || (SELECT count(*) FROM paste_creation_keys)::text;') -ne '100000|100000'){throw 'Seed count mismatch'}
   K @('exec','deployment/redis','--','redis-cli','FLUSHDB','SYNC') | Out-Host
   SQL 'postgres-0' 'CHECKPOINT;' | Out-Host
   WaitReplica
   K @('scale','deployment/app','--replicas=1') | Out-Host
   K @('rollout','status','deployment/app','--timeout=180s') | Out-Host
   $warm=Phase 'warmup' 30 $repeat $folder
   $topic='sis4.views.'+$seriesId+'.r'+$repeat
   $group='sis4-views-'+$seriesId+'-r'+$repeat
   if($mode -eq 'kafka'){
    foreach($t in @($topic,($topic+'.dlq'))){
     K @('exec','kafka-0','--','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:9092','--create','--topic',$t,'--partitions','3','--replication-factor','1','--config','retention.ms=21600000','--config','retention.bytes=134217728') | Out-Host
    }
    K @('set','env','deployment/views-worker',"KAFKA_TOPIC=$topic","KAFKA_GROUP=$group") | Out-Host
    K @('scale','deployment/views-worker','--replicas=1') | Out-Host
    K @('rollout','status','deployment/views-worker','--timeout=180s') | Out-Host
   }
   K @('set','env','deployment/app',"VIEW_MODE=$mode","KAFKA_TOPIC=$topic") | Out-Host
   K @('rollout','status','deployment/app','--timeout=180s') | Out-Host
   $appPod=Get-ReadyRedisAppPod
   $podBefore=K @('get','pod',$appPod,'-o','json') | ConvertFrom-Json
   $restartBefore=($podBefore.status.containerStatuses | Where-Object name -eq 'app').restartCount
   $startupLog=K @('logs',$appPod,'-c','app')
   $startupLog | Set-Content (Join-Path $folder 'startup.log')
   if(($startupLog -join "`n") -notmatch 'Connected to Redis'){throw 'Redis connection not confirmed'}
   Start-Sleep -Seconds 10
   WaitReplica
   $counts=AnalyticsCounts
   if($counts.events -ne 0 -or $counts.views -ne 0){throw 'Unexpected view events before measurement'}
   K @('get','deployment','app','views-worker','-o','json') | Set-Content (Join-Path $folder 'deployments.json')
   Snapshot (Join-Path $folder 'before')
   $start=[DateTime]::UtcNow.ToString('o')
   $exit=Phase 'measurement' $Seconds $repeat $folder
   $end=[DateTime]::UtcNow.ToString('o'); $drainStart=Get-Date
   Snapshot (Join-Path $folder 'after')
   $nowPod=Get-ReadyRedisAppPod
   if($nowPod -ne $appPod){throw 'App pod changed during measurement; results retained but comparison stopped'}
   $podAfter=K @('get','pod',$appPod,'-o','json') | ConvertFrom-Json
   if(($podAfter.status.containerStatuses | Where-Object name -eq 'app').restartCount -ne $restartBefore){throw 'App container restarted; metric deltas are not comparable'}
   $accepted=(Counter "$folder/after-metrics.txt" $mode 'accepted')-(Counter "$folder/before-metrics.txt" $mode 'accepted')
   $unknown=(Counter "$folder/after-metrics.txt" $mode 'failed_or_unknown')-(Counter "$folder/before-metrics.txt" $mode 'failed_or_unknown')
   $immediate=AnalyticsCounts; $lagBefore=$null; $lagAfter=$null; $drained=$true; $drainSeconds=0
   if($mode -eq 'kafka'){
    $deadline=(Get-Date).AddSeconds(300); $sample=0; $drained=$false
    do {
     $sample++
     $lagAfter=ConsumerLag $group $topic (Join-Path $folder "lag-$sample.txt")
     if($sample -eq 1){$lagBefore=$lagAfter}
     $counts=AnalyticsCounts
     SaveJson @{utc=[DateTime]::UtcNow.ToString('o');lag=$lagAfter;events=$counts.events;views=$counts.views} (Join-Path $folder "drain-$sample.json")
     if($null -ne $lagAfter -and $lagAfter -eq 0 -and $counts.events -ge $accepted){$drained=$true;break}
     Write-Host "Draining Kafka: lag=$lagAfter; stored=$($counts.events); accepted=$accepted"
     Start-Sleep -Seconds 10
    } while((Get-Date) -lt $deadline)
    $drainSeconds=[math]::Round(((Get-Date)-$drainStart).TotalSeconds,2)
    K @('exec','deployment/views-worker','--','wget','-qO-','http://localhost:8081/metrics') | Set-Content (Join-Path $folder 'worker-metrics.txt')
    K @('logs','deployment/views-worker','--tail=100') | Set-Content (Join-Path $folder 'worker.log')
   }
   $final=AnalyticsCounts
   $rows=Get-Content (Join-Path $folder 'measurement-compact.json') -Raw | ConvertFrom-Json
   $getCount=($rows | Where-Object operation -eq 'get').successful.count
   $deliveryOk=$drained -and $unknown -eq 0 -and $final.events -eq $accepted -and $final.views -eq $accepted -and $accepted -eq $getCount
   $delivery=[pscustomobject]@{Mode=$mode;Repeat=$repeat;SuccessfulGET=$getCount;Accepted=$accepted;Unknown=$unknown;StoredAfterHTTP=$immediate.events;StoredFinal=$final.events;ViewsFinal=$final.views;LagFirst=$lagBefore;LagFinal=$lagAfter;DrainSeconds=$drainSeconds;DeliveryVerified=$deliveryOk}
   $deliveryRows += $delivery; SaveJson $delivery (Join-Path $folder 'delivery.json')
   $stream=SQL 'postgres-0' "SELECT count(*) FROM pg_stat_replication WHERE application_name='sis4_replica' AND state='streaming' AND sync_state='async';"
   foreach($r in $rows){$allRows += [pscustomobject]@{Mode=$mode;Repeat=$repeat;Operation=$r.operation;TargetRPS=$r.requested_rps;p50_ms=$r.latency_ms.med;p95_ms=$r.latency_ms.'p(95)';p99_ms=$r.latency_ms.'p(99)';ErrorRate=$r.failed.rate;SuccessRPS=$r.successful.rate;Dropped=$r.dropped.count;WarmupExit=$warm;MeasurementExit=$exit;DeliveryVerified=$deliveryOk}}
   SaveJson @{startUtc=$start;endUtc=$end;warmupExit=$warm;measurementExit=$exit;replicationStreaming=($stream -eq '1');deliveryVerified=$deliveryOk;drained=$drained;complete=$true;topic=$topic;group=$group} (Join-Path $folder 'status.json')
   Reports
   $allRows | Format-Table -AutoSize | Out-Host
   if(-not $drained){throw 'Consumer did not drain within 300s; backlog preserved. Remaining runs stopped.'}
   if(-not $deliveryOk){Write-Warning 'HTTP success does not imply complete analytics; inspect delivery.json'}
   if($stream -ne '1'){throw 'Replication lost; remaining runs stopped'}
  }
 }
 K @('delete','configmap',$configName) | Out-Host
 Write-Host 'Complete. App remains in the last measured mode/topic. Evidence and test topics retained.'
} finally {
 if($lock){$lock.Dispose()}
 Write-Host "Results: $out"
}

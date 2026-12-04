param([ValidateRange(60,300)][int]$Seconds=120,[switch]$HpaOnly)
$ErrorActionPreference='Stop'
$ctx='kind-pastebin-sis4';$ns='pastebin-sis4'
$out=Join-Path $PSScriptRoot ('results/'+(Get-Date -Format 'yyyyMMdd-HHmmss-fff'))
New-Item -ItemType Directory -Force $out | Out-Null
function K([string[]]$Arguments){
 Write-Host ('kubectl '+($Arguments -join ' '))
 $timeout=if($Arguments[0] -in @('wait','rollout')){'240s'}else{'30s'}
 $namespaceArgs=@()
 if($Arguments -notcontains '-n' -and $Arguments -notcontains '--namespace'){$namespaceArgs=@('-n',$ns)}
 $r=& kubectl --context $ctx @namespaceArgs --request-timeout=$timeout @Arguments
 if($LASTEXITCODE -ne 0){throw "kubectl failed: $($Arguments -join ' ')"};return $r
}
function Save($Object,[string]$Name){$Object | ConvertTo-Json -Depth 40 | Set-Content (Join-Path $out $Name) -Encoding UTF8}
function DbScalar([string]$Query){return ((K @('exec','postgres-0','--','psql','-v','ON_ERROR_STOP=1','-U','pastebin','-d','pastebin','-Atc',$Query)) -join '').Trim()}
function GetPaste([string]$Code){
 $p=Invoke-RestMethod -TimeoutSec 10 -Uri "http://localhost:18080/api/v1/pastes/$Code"
 if($p.content -ne $content){throw 'Unexpected paste content'}
}
function Views([string]$Code){return [long](DbScalar "SELECT coalesce((SELECT views FROM paste_view_counts WHERE short_code='$Code'),0);")}
function Lag([string]$Name){
 $raw=K @('exec','kafka-0','--','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--group',$group)
 $raw | Set-Content (Join-Path $out $Name)
 $total=0L;$n=0
 foreach($line in $raw){$f=$line.Trim() -split '\s+';if($f.Count -ge 6 -and $f[0] -eq $group -and $f[1] -eq $topic){if($f[5] -notmatch '^\d+$'){return $null};$total += [long]$f[5];$n++}}
 if($n -ne 3){return $null};return $total
}
function WaitDrain([int]$Budget,[string]$Prefix){
 $deadline=(Get-Date).AddSeconds($Budget);$i=0
 do {$i++;$lag=Lag "$Prefix-lag-$i.txt";Write-Host "Kafka lag: $lag";if($null -ne $lag -and $lag -eq 0){return $true};Start-Sleep -Seconds 5}while((Get-Date) -lt $deadline)
 return $false
}
function Check([string]$Name,[scriptblock]$Action){
 try {& $Action; $script:checks += [pscustomobject]@{Check=$Name;Result='PASS';Detail='Verified'}}
 catch {$script:checks += [pscustomobject]@{Check=$Name;Result='FAIL';Detail=$_.Exception.Message};Write-Warning $_.Exception.Message}
 Save $script:checks 'checks.json'
}
$script:checks=@();$lock=$null
try {
 $lock=[IO.File]::Open((Join-Path (Split-Path $PSScriptRoot -Parent) 'sis4-baseline/running.lock'),[IO.FileMode]::OpenOrCreate,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
 $active=K @('get','pods','-l','app=sis4-k6','-o','json') | ConvertFrom-Json
 if(@($active.items).Count){throw 'Another load pod exists; no new test started'}
 $app=K @('get','deployment','app','-o','json') | ConvertFrom-Json
 $worker=K @('get','deployment','views-worker','-o','json') | ConvertFrom-Json
 Save $app 'original-app.json';Save $worker 'original-worker.json'
 $envs=$app.spec.template.spec.containers[0].env
 if(($envs | Where-Object name -eq 'VIEW_MODE').value -ne 'kafka' -or ($envs | Where-Object name -eq 'CACHE_ENABLED').value -ne 'true'){throw 'Expected Kafka mode and Redis enabled'}
 $topic=($envs | Where-Object name -eq 'KAFKA_TOPIC').value
 $workerEnv=$worker.spec.template.spec.containers[0].env
 $group=($workerEnv | Where-Object name -eq 'KAFKA_GROUP').value
 if(-not $topic -or -not $group -or ($workerEnv | Where-Object name -eq 'KAFKA_TOPIC').value -ne $topic){throw 'App and worker topics do not match'}
 if($worker.spec.replicas -ne 1 -or $app.spec.replicas -ne 1){throw 'Start this final check with one app and one worker'}
 $redis=K @('get','deployment','redis','-o','json') | ConvertFrom-Json
 if($redis.spec.replicas -ne 1){throw 'Expected one Redis replica'}
 $hpas=K @('get','hpa','-o','json') | ConvertFrom-Json
 if(@($hpas.items | Where-Object {$_.spec.scaleTargetRef.name -eq 'app'}).Count){throw 'An app HPA already exists; inspect it before rerunning this script'}
 if(-not $HpaOnly){
 Write-Host '1. Checking delivery of existing Kafka events (no database reset).'
 $drained=WaitDrain 180 'existing'
 $counts=DbScalar "SELECT json_build_object('events',(SELECT count(*) FROM processed_view_events),'views',(SELECT coalesce(sum(views),0) FROM paste_view_counts));" | ConvertFrom-Json
 Save @{topic=$topic;group=$group;drained=$drained;counts=$counts;utc=[DateTime]::UtcNow.ToString('o');expectedForOriginalRun=53958} 'existing-delivery.json'
 if(-not $drained){throw 'Old queue not drained yet. Saved counts and lag; no additional load started.'}
 if($topic -eq 'sis4.views.20261204-194715-701.r1'){
  $script:checks += [pscustomobject]@{Check='Original Kafka run delivery';Result=$(if($counts.events -eq 53958 -and $counts.views -eq 53958){'PASS'}else{'UNCONFIRMED'});Detail="Stored events=$($counts.events); views=$($counts.views); expected=53958; lag=0"}
 }
 $content='SIS4 final '+[guid]::NewGuid().ToString()
 $created=Invoke-RestMethod -TimeoutSec 10 -Method Post -Uri 'http://localhost:18080/api/v1/pastes' -ContentType 'application/json' -Headers @{'Idempotency-Key'=[guid]::NewGuid().ToString()} -Body (@{content=$content;visibility='public';expires_in=3600} | ConvertTo-Json -Compress)
 $code=[string]$created.short_code
 if($code -notmatch '^[A-Za-z0-9]{8}$'){throw 'Invalid short code'}
 Save @{shortCode=$code;topic=$topic;group=$group} 'smoke-paste.json'
 Check 'GET succeeds while Redis is unavailable' {
  try {
   K @('scale','deployment/redis','--replicas=0') | Out-Host
   K @('wait','--for=delete','pod','-l','app=redis','--timeout=60s') | Out-Host
   GetPaste $code
  } finally {K @('scale','deployment/redis','--replicas=1') | Out-Host;K @('rollout','status','deployment/redis','--timeout=120s') | Out-Host}
 }
 if(-not (WaitDrain 90 'after-redis')){throw 'Cannot start worker test with pending events'}
 Check 'GET during worker outage; event processed after recovery' {
  $before=Views $code
  try {
   K @('scale','deployment/views-worker','--replicas=0') | Out-Host
   K @('wait','--for=delete','pod','-l','app=views-worker','--timeout=60s') | Out-Host
   GetPaste $code
   if((Views $code) -ne $before){throw 'View was processed despite stopped worker'}
  } finally {K @('scale','deployment/views-worker','--replicas=1') | Out-Host;K @('rollout','status','deployment/views-worker','--timeout=120s') | Out-Host}
  if(-not (WaitDrain 90 'worker-recovered')){throw 'Worker did not drain queue after restart'}
  if((Views $code) -ne ($before+1)){throw 'Expected exactly one new view after recovery'}
 }
 Check 'Duplicate event increments views only once' {
  $before=Views $code;$eventId=[guid]::NewGuid().ToString()
  $event=@{version=1;event_id=$eventId;short_code=$code;viewed_at=[DateTime]::UtcNow.ToString('o')} | ConvertTo-Json -Compress
  @($event,$event) | & kubectl --context $ctx -n $ns --request-timeout=60s exec -i kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic $topic
  if($LASTEXITCODE -ne 0){throw 'Event publication failed'}
  if(-not (WaitDrain 90 'duplicate')){throw 'Duplicate test queue did not drain'}
  if((Views $code) -ne ($before+1)){throw 'Unexpected duplicate count'}
  Save @{eventId=$eventId;before=$before;after=(Views $code)} 'dedup.json'
 }
 K @('logs','deployment/views-worker','--tail=100') | Set-Content (Join-Path $out 'worker.log')
 } else {
  Write-Host 'HPA-only: previous resilience checks are not repeated; evidence remains in the earlier results folder.'
  if(-not (WaitDrain 60 'before-hpa')){throw 'Queue is not drained; no new load started'}
 }
 Write-Host '2. Installing Metrics Server only if absent, then enabling HPA.'
 $ms=K @('get','deployment','metrics-server','-n','kube-system','--ignore-not-found','-o','name')
 if(-not $ms){
  $url='https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.8.0/components.yaml'
  Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile (Join-Path $out 'metrics-server.yaml')
  K @('apply','-n','kube-system','-f',(Join-Path $out 'metrics-server.yaml')) | Out-Host
  $patch=@(@{op='add';path='/spec/template/spec/containers/0/args/-';value='--kubelet-insecure-tls'})
  ConvertTo-Json -InputObject $patch -Depth 10 | Set-Content (Join-Path $out 'metrics-patch.json')
  K @('patch','deployment','metrics-server','-n','kube-system','--type=json','--patch-file',(Join-Path $out 'metrics-patch.json')) | Out-Host
 }
 K @('rollout','status','deployment/metrics-server','-n','kube-system','--timeout=180s') | Out-Host
 $metricsReady=$false
 for($i=0;$i -lt 12;$i++){
  try { $top=& kubectl --context $ctx -n $ns --request-timeout=10s top pods -l app=app 2>&1 } catch { $top=@(); Start-Sleep -Seconds 5; continue }
  if($LASTEXITCODE -eq 0 -and ($top -join '') -match 'app-'){$metricsReady=$true;$top | Set-Content (Join-Path $out 'top-before.txt');break}
  Start-Sleep -Seconds 5
 }
 if(-not $metricsReady){throw 'CPU metrics unavailable. HPA test not started.'}
 # Two app pods * 30 primary connections + worker 5 = 65, leaving PostgreSQL headroom.
 K @('set','env','deployment/app','DB_POOL_SIZE=30') | Out-Host
 K @('rollout','status','deployment/app','--timeout=180s') | Out-Host
 $hpa=@{apiVersion='autoscaling/v2';kind='HorizontalPodAutoscaler';metadata=@{name='app';namespace=$ns};spec=@{scaleTargetRef=@{apiVersion='apps/v1';kind='Deployment';name='app'};minReplicas=1;maxReplicas=2;metrics=@(@{type='Resource';resource=@{name='cpu';target=@{type='Utilization';averageUtilization=60}}});behavior=@{scaleDown=@{stabilizationWindowSeconds=60}}}}
 Save $hpa 'hpa.json'; K @('apply','-f',(Join-Path $out 'hpa.json')) | Out-Host
 if([int](DbScalar "SELECT count(*) FROM pastes WHERE short_code ~ '^S3[0-9]{6}$' AND expires_at > now();") -lt 80000){throw 'Expected 80000 live seed pastes; no reset or load performed'}
 # Reuse the exact previously tested k6 script and Phase helper. No benchmark runner is invoked.
 $runner=Join-Path (Split-Path $PSScriptRoot -Parent) 'sis4-kafka-load/Run.ps1'
 $tok=$null;$errs=$null;$ast=[Management.Automation.Language.Parser]::ParseFile($runner,[ref]$tok,[ref]$errs)
 if($errs.Count){throw 'Existing load helper has syntax errors'}
 $phase=$ast.FindAll({param($n) $n -is [Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -eq 'Phase'},$false)
 $phaseText=$phase[0].Extent.Text
 # Poll HPA alongside the existing five-second load progress polling.
 $phaseText=$phaseText.Replace("`$state=K @('get','pod',`$podName,'-o','json') | ConvertFrom-Json", "RecordHpa; `$state=K @('get','pod',`$podName,'-o','json') | ConvertFrom-Json")
 Invoke-Expression $phaseText
 function SQL([string]$Pod,[string]$Query){return ((K @('exec',$Pod,'--','psql','-v','ON_ERROR_STOP=1','-U','pastebin','-d','pastebin','-Atc',$Query)) -join "`n").Trim()}
 function ApplyObject($Value,[string]$Path){$Value | ConvertTo-Json -Depth 40 | Set-Content $Path -Encoding UTF8;K @('apply','-f',$Path) | Out-Host}
 $script:maxReady=0;$script:maxDesired=0;$script:hpaSamples=0
 function RecordHpa {
  $script:hpaSamples++
  $h=K @('get','hpa','app','-o','json') | ConvertFrom-Json
  $d=K @('get','deployment','app','-o','json') | ConvertFrom-Json
  $script:maxReady=[math]::Max($script:maxReady,[int]$d.status.readyReplicas)
  $script:maxDesired=[math]::Max($script:maxDesired,[int]$h.status.desiredReplicas)
  Save @{utc=[DateTime]::UtcNow.ToString('o');hpa=$h;deploymentStatus=$d.status} ('hpa-sample-'+$script:hpaSamples+'.json')
 }
 $GetRps=900;$CreateRps=100;$mode='sis4-hpa';$runId='final-'+(Get-Date -Format 'yyyyMMdd-HHmmss');$configName='k6-'+$runId
 $load=[IO.File]::ReadAllText((Join-Path (Split-Path $PSScriptRoot -Parent) 'sis4-kafka-load/load.js'))
 ApplyObject @{apiVersion='v1';kind='ConfigMap';metadata=@{name=$configName;namespace=$ns};data=@{'load.js'=$load}} (Join-Path $out 'load-config.json')
 Save @{seconds=$Seconds;getRps=$GetRps;createRps=$CreateRps;primaryPoolPerApp=30;maxAppPods=2;cpuTargetPercent=60;reset=$false;cache=$true;viewMode='kafka';purpose='HPA smoke/load test, not controlled comparison with earlier seed-reset runs'} 'hpa-conditions.json'
 $exit=Phase 'measurement' $Seconds 1 $out
 RecordHpa
 $script:checks += [pscustomobject]@{Check='HPA requested and reached two ready app pods during load';Result=$(if($script:maxDesired -ge 2 -and $script:maxReady -ge 2){'PASS'}else{'NOT OBSERVED'});Detail="maxDesired=$script:maxDesired; maxReady=$script:maxReady; k6 exit=$exit"}
 K @('describe','hpa','app') | Set-Content (Join-Path $out 'hpa-describe.txt')
 K @('get','pods','-o','wide') | Set-Content (Join-Path $out 'pods-after.txt')
 $lag=Lag 'hpa-lag-after.txt'
 Save @{lag=$lag;note='Pending analytics after HPA load is retained for the consumer; HTTP completion is not analytics completion'} 'hpa-backlog.json'
 K @('delete','configmap',$configName) | Out-Host
 Save $script:checks 'checks.json'
 Write-Host 'Finished. HPA remains enabled (1-2 app pods), primary pool=30 per app. Consumer continues processing queued views.'
} catch {
 $_ | Out-String | Set-Content (Join-Path $out 'error.txt')
 Write-Warning $_.Exception.Message
 throw
} finally {
 Save $script:checks 'checks.json'
 $script:checks | Format-Table -AutoSize | Out-Host
 $script:checks | ConvertTo-Html -Title 'SIS4 final checks' -Head '<meta charset="utf-8"><style>body{font:16px system-ui;margin:24px}td,th{padding:10px;border:1px solid #ccc}table{border-collapse:collapse}</style>' -PreContent '<h1>SIS4 final checks</h1><p>PASS only means the named check succeeded. See measurement-compact.json for HTTP latency, errors and dropped load; hpa-backlog.json for pending events. If error.txt exists, the script stopped early.</p>' | Set-Content (Join-Path $out 'report.html') -Encoding UTF8
 if($lock){$lock.Dispose()}
 Write-Host "Results: $out"
}

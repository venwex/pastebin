$ErrorActionPreference='Stop'
$ctx='kind-pastebin-sis4';$ns='pastebin-sis4'
function K([string[]]$Arguments){
 $r=& kubectl --context $ctx -n $ns --request-timeout=30s @Arguments
 if($LASTEXITCODE -ne 0){throw "kubectl failed: $($Arguments -join ' ')"};return $r
}
function Views([string]$Code){return [long]((K @('exec','postgres-0','--','psql','-U','pastebin','-d','pastebin','-Atc',"SELECT COALESCE((SELECT views FROM paste_view_counts WHERE short_code='$Code'),0);")) -join '').Trim()}
function WaitViews([string]$Code,[long]$Expected){
 for($i=0;$i -lt 30;$i++){
  $count=Views $Code
  if($count -eq $Expected){return}
  if($count -gt $Expected){throw "Double counting: expected $Expected, got $count"}
  Start-Sleep -Seconds 2
 }
 throw "View count did not reach $Expected; inspect worker logs and submission errors."
}
$app=K @('get','deployment','app','-o','json') | ConvertFrom-Json
if(($app.spec.template.spec.containers[0].env | Where-Object name -eq 'VIEW_MODE').value -ne 'kafka'){throw 'This check requires VIEW_MODE=kafka'}
$workerPod=$null
for($i=0;$i -lt 30;$i++){
 $pods=K @('get','pods','-l','app=views-worker','-o','json') | ConvertFrom-Json
 $ready=@($pods.items | Where-Object {-not $_.metadata.deletionTimestamp -and $_.status.phase -eq 'Running' -and @($_.status.conditions | Where-Object {$_.type -eq 'Ready' -and $_.status -eq 'True'}).Count -gt 0})
 if($ready.Count -eq 1){$workerPod=$ready[0].metadata.name;break}
 Start-Sleep -Seconds 2
}
if(-not $workerPod){throw 'Expected one ready consumer pod'}
$out=Join-Path $PSScriptRoot ('checks/'+(Get-Date -Format 'yyyyMMdd-HHmmss-fff'))
New-Item -ItemType Directory -Force $out | Out-Null
$created=Invoke-RestMethod -Method Post -Uri 'http://localhost:18080/api/v1/pastes' -ContentType 'application/json' -Headers @{'Idempotency-Key'=[guid]::NewGuid().ToString()} -Body '{"content":"Kafka smoke check","visibility":"public","expires_in":3600}'
$code=[string]$created.short_code
if($code -notmatch '^[A-Za-z0-9]{8}$'){throw 'Unexpected short code'}
$paste=Invoke-RestMethod -Uri ('http://localhost:18080/api/v1/pastes/'+$code)
if($paste.content -ne 'Kafka smoke check'){throw 'Wrong REST content'}
WaitViews $code 1
Write-Host 'REST GET produced a view; consumer saved it in PostgreSQL.'
$beforeMetrics=(K @('exec',$workerPod,'--','wget','-qO-','http://localhost:8081/metrics')) -join "`n"
$beforeMatch=[regex]::Match($beforeMetrics,'(?m)^pastebin_view_processing_total\{result="duplicate"\} ([0-9.eE+-]+)')
$duplicatesBefore=if($beforeMatch.Success){[double]::Parse($beforeMatch.Groups[1].Value,[Globalization.CultureInfo]::InvariantCulture)}else{0}
$id=[guid]::NewGuid().ToString()
$event=@{version=1;event_id=$id;short_code=$code;viewed_at=[DateTime]::UtcNow.ToString('o')} | ConvertTo-Json -Compress
@($event,$event) | & kubectl --context $ctx -n $ns --request-timeout=60s exec -i kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic paste.views.v1
if($LASTEXITCODE -ne 0){throw 'Could not send duplicate test events'}
WaitViews $code 2
# Wait until the consumer has actually observed the duplicate, not just the first copy.
$duplicateSeen=$false
for($i=0;$i -lt 30;$i++){
 $metrics=(K @('exec',$workerPod,'--','wget','-qO-','http://localhost:8081/metrics')) -join "`n"
 $afterMatch=[regex]::Match($metrics,'(?m)^pastebin_view_processing_total\{result="duplicate"\} ([0-9.eE+-]+)')
 if($afterMatch.Success -and [double]::Parse($afterMatch.Groups[1].Value,[Globalization.CultureInfo]::InvariantCulture) -gt $duplicatesBefore){$duplicateSeen=$true;break}
 Start-Sleep -Seconds 2
}
if(-not $duplicateSeen){throw 'No duplicate processing observed yet'}
if((Views $code) -ne 2){throw 'Duplicate event incremented the counter'}
K @('exec','postgres-0','--','psql','-U','pastebin','-d','pastebin','-c',"SELECT * FROM paste_view_counts WHERE short_code='$code'; SELECT event_id,short_code FROM processed_view_events WHERE short_code='$code';") | Set-Content (Join-Path $out 'database.txt') -Encoding UTF8
K @('exec','kafka-0','--','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--group','paste-views-v1') | Set-Content (Join-Path $out 'consumer-group.txt') -Encoding UTF8
$metrics | Set-Content (Join-Path $out 'worker-metrics.txt') -Encoding UTF8
K @('get','pods','-o','json') | Set-Content (Join-Path $out 'pods.json') -Encoding UTF8
@{short_code=$code;duplicate_event_id=$id;expectedViews=2;observedViews=(Views $code);checkedUtc=[DateTime]::UtcNow.ToString('o')} | ConvertTo-Json | Set-Content (Join-Path $out 'result.json') -Encoding UTF8
Write-Host "Passed: one REST view + the same extra event sent twice = 2 views, not 3. Evidence: $out"

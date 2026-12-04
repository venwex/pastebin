$ErrorActionPreference='Stop'
$ctx='kind-pastebin-sis4';$ns='pastebin-sis4'
function K([string[]]$Arguments){
 $r=& kubectl --context $ctx -n $ns --request-timeout=30s @Arguments
 if($LASTEXITCODE -ne 0){throw "kubectl failed: $($Arguments -join ' ')"};return $r
}
$worker=K @('get','deployment','views-worker','-o','json') | ConvertFrom-Json
$envs=$worker.spec.template.spec.containers[0].env
$topic=($envs | Where-Object name -eq 'KAFKA_TOPIC').value
$group=($envs | Where-Object name -eq 'KAFKA_GROUP').value
if(-not $topic -or -not $group){throw 'Cannot identify current worker topic/group'}
$raw=K @('exec','kafka-0','--','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--group',$group)
$lag=0L;$partitions=0;$known=$true
foreach($line in $raw){$f=$line.Trim() -split '\s+';if($f.Count -ge 6 -and $f[0] -eq $group -and $f[1] -eq $topic){$partitions++;if($f[5] -match '^\d+$'){$lag += [long]$f[5]}else{$known=$false}}}
if($partitions -ne 3 -or -not $known){$lag=$null}
$sql="SELECT json_build_object('events',(SELECT count(*) FROM processed_view_events),'views',(SELECT coalesce(sum(views),0) FROM paste_view_counts));"
$counts=((K @('exec','postgres-0','--','psql','-v','ON_ERROR_STOP=1','-U','pastebin','-d','pastebin','-Atc',$sql)) -join '') | ConvertFrom-Json
$result=[pscustomobject]@{utc=[DateTime]::UtcNow.ToString('o');topic=$topic;group=$group;lag=$lag;processedEvents=$counts.events;totalViews=$counts.views;queueDrained=($null -ne $lag -and $lag -eq 0);note='Lag zero confirms consumed offsets, not absence of failed producer submissions or DLQ records. Global database counts include functional checks and previous tests.'}
$folder=Join-Path $PSScriptRoot ('evidence/delivery-'+(Get-Date -Format 'yyyyMMdd-HHmmss-fff'))
New-Item -ItemType Directory -Force $folder | Out-Null
$raw | Set-Content (Join-Path $folder 'consumer-group.txt') -Encoding UTF8
$result | ConvertTo-Json | Set-Content (Join-Path $folder 'result.json') -Encoding UTF8
$result | Format-List
Write-Host "Saved: $folder"

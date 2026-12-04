param([switch]$ResetTestData)
$ErrorActionPreference='Stop'
if(-not $ResetTestData){throw 'Use -ResetTestData to enable Redis and run three repeats with a reset of the SIS4 test database and Redis.'}
$ctx='kind-pastebin-sis4';$ns='pastebin-sis4'
function K([string[]]$Arguments){
 Write-Host ("kubectl "+($Arguments -join ' '))
 $result=& kubectl --context $ctx -n $ns --request-timeout=240s @Arguments
 if($LASTEXITCODE -ne 0){throw 'kubectl failed; see output above'}
 return $result
}
$active=K @('get','pods','-l','app=sis4-k6','-o','json') | ConvertFrom-Json
if(@($active.items).Count -gt 0){throw 'Existing SIS4 k6 pods found. Finish or inspect that run before enabling cache.'}
$ping=K @('exec','deployment/redis','--','redis-cli','PING')
if(($ping -join '').Trim() -ne 'PONG'){throw 'Redis is not responding'}
$state=K @('get','deployment','app','-o','json') | ConvertFrom-Json
if($state.spec.replicas -ne 1){throw 'Expected one application replica'}
$backup=Join-Path $PSScriptRoot ('changes/'+(Get-Date -Format 'yyyyMMdd-HHmmss-fff'))
New-Item -ItemType Directory -Force $backup | Out-Null
$state | ConvertTo-Json -Depth 30 | Set-Content (Join-Path $backup 'app-before.json') -Encoding UTF8
K @('set','env','deployment/app','CACHE_ENABLED=true') | Out-Host
K @('rollout','status','deployment/app','--timeout=180s') | Out-Host
. (Join-Path $PSScriptRoot 'Select-AppPod.ps1')
$appPod=Get-ReadyRedisAppPod
Write-Host "Checking active app pod: $appPod"
$logs=K @('logs',$appPod,'-c','app','--tail=60')
$logs | Out-Host
if(($logs -join "`n") -notmatch 'Connected to Redis'){throw 'No confirmed Redis connection in app logs; refusing to run a misleading cache benchmark.'}
Write-Host 'Redis enabled. Starting the unchanged 900 GET/s + 100 CREATE/s workload, three repeats.'
& (Join-Path $PSScriptRoot 'Run.ps1') -ResetTestData

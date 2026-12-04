param([Parameter(Mandatory=$true)][ValidateSet('off','sync','kafka')][string]$Mode)
$ErrorActionPreference='Stop'
$ctx='kind-pastebin-sis4';$ns='pastebin-sis4'
$pods=& kubectl --context $ctx -n $ns --request-timeout=15s get pods -l app=sis4-k6 -o json | ConvertFrom-Json
if($LASTEXITCODE -ne 0){throw 'Cannot inspect load generators'}
if(@($pods.items).Count){throw 'Finish the running k6 experiment before switching modes'}
& kubectl --context $ctx -n $ns --request-timeout=30s set env deployment/app "VIEW_MODE=$Mode"
if($LASTEXITCODE -ne 0){throw 'Cannot set analytics mode'}
& kubectl --context $ctx -n $ns --request-timeout=200s rollout status deployment/app --timeout=180s
if($LASTEXITCODE -ne 0){throw 'Rollout failed'}
Write-Host "VIEW_MODE=$Mode. No load test started. Worker stays running to drain existing events."

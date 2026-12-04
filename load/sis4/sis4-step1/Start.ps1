param([string]$Repository=(Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path)
$ErrorActionPreference='Stop'
function Run([string]$Exe,[string[]]$Arguments){
 & $Exe @Arguments
 if($LASTEXITCODE -ne 0){throw "$Exe failed ($LASTEXITCODE). See output above."}
}
function K([string[]]$Arguments){Run 'kubectl' (@('--context','kind-pastebin-sis4','-n','pastebin-sis4')+$Arguments)}
foreach($name in @('docker','kind','kubectl')){Get-Command $name -ErrorAction Stop | Out-Null}
if(-not(Test-Path -LiteralPath (Join-Path $Repository 'go.mod'))){throw 'Repository not found'}
Run 'docker' @('info','--format','{{.ServerVersion}}')
$clusters=& kind get clusters
if($LASTEXITCODE -ne 0){throw 'Cannot list kind clusters'}
if($clusters -notcontains 'pastebin-sis4'){
 Run 'kind' @('create','cluster','--name','pastebin-sis4','--config',(Join-Path $PSScriptRoot 'kind.yaml'),'--wait','180s')
}
$expected=(Get-Content -LiteralPath (Join-Path $PSScriptRoot 'patch/original.sha256') -Raw).Trim()
if((Get-FileHash -LiteralPath (Join-Path $Repository 'internal/app/app.go')).Hash -ne $expected){throw 'app.go changed since preparation. Refresh the patch before building.'}
$build=Join-Path $PSScriptRoot ('build/source-'+(Get-Date -Format 'yyyyMMdd-HHmmss-fff'))
New-Item -ItemType Directory -Force $build | Out-Null
foreach($name in @('go.mod','go.sum','Dockerfile','cmd','internal','gen','proto')){Copy-Item -LiteralPath (Join-Path $Repository $name) -Destination $build -Recurse}
Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'patch/app.go') -Destination (Join-Path $build 'internal/app/app.go') -Force
Run 'docker' @('build','-t','pastebin-sis4:baseline',$build)
Run 'docker' @('build','-t','pastebin-sis4-migrate:baseline','-f',(Join-Path $PSScriptRoot 'Dockerfile.migrate'),$Repository)
Run 'kind' @('load','docker-image','--name','pastebin-sis4','pastebin-sis4:baseline','pastebin-sis4-migrate:baseline')
Run 'kubectl' @('--context','kind-pastebin-sis4','apply','-f',(Join-Path $PSScriptRoot 'namespace.json'))
K @('apply','-f',(Join-Path $PSScriptRoot 'database.json'))
K @('apply','-f',(Join-Path $PSScriptRoot 'redis.json'))
K @('rollout','status','statefulset/postgres','--timeout=240s')
$config=& kubectl --context kind-pastebin-sis4 -n pastebin-sis4 create configmap migrations --from-file="$Repository\internal\migrations" --dry-run=client -o json
if($LASTEXITCODE -ne 0){throw 'Cannot prepare migrations'}
$config | kubectl --context kind-pastebin-sis4 -n pastebin-sis4 apply -f -
if($LASTEXITCODE -ne 0){throw 'Cannot apply migrations configmap'}
# Only this disposable Job is replaced; PostgreSQL data is preserved.
K @('delete','job','migrate-baseline','--ignore-not-found=true','--wait=true')
K @('apply','-f',(Join-Path $PSScriptRoot 'migration.json'))
try {K @('wait','--for=condition=complete','job/migrate-baseline','--timeout=200s')} catch {
 & kubectl --context kind-pastebin-sis4 -n pastebin-sis4 logs job/migrate-baseline
 throw
}
# Verify the intended partitioned baseline.
$schema=& kubectl --context kind-pastebin-sis4 -n pastebin-sis4 exec postgres-0 -- psql -U pastebin -d pastebin -Atc "SELECT relkind FROM pg_class WHERE oid='public.paste_creation_keys'::regclass;"
if($LASTEXITCODE -ne 0 -or ($schema -join '').Trim() -ne 'p'){throw 'Expected a partitioned key table for baseline; no data was reset.'}
Get-Content -LiteralPath (Join-Path $PSScriptRoot 'replication.sql') -Raw | kubectl --context kind-pastebin-sis4 -n pastebin-sis4 exec -i postgres-0 -- psql -v ON_ERROR_STOP=1 -U pastebin -d pastebin
if($LASTEXITCODE -ne 0){throw 'Cannot configure replication role/slot'}
K @('apply','-f',(Join-Path $PSScriptRoot 'replica.json'))
K @('rollout','status','statefulset/postgres-replica','--timeout=360s')
$streaming=$false
for($i=0;$i -lt 30;$i++){
 $state=& kubectl --context kind-pastebin-sis4 -n pastebin-sis4 exec postgres-0 -- psql -U pastebin -d pastebin -Atc "SELECT count(*) FROM pg_stat_replication WHERE application_name='sis4_replica' AND state='streaming' AND sync_state='async';"
 if($LASTEXITCODE -eq 0 -and ($state -join '').Trim() -eq '1'){$streaming=$true;break}
 Start-Sleep -Seconds 2
}
if(-not $streaming){throw 'Replica is not streaming; inspect replica logs'}
K @('apply','-f',(Join-Path $PSScriptRoot 'app.json'))
K @('rollout','restart','deployment/app')
K @('rollout','status','deployment/app','--timeout=180s')
K @('rollout','status','deployment/redis','--timeout=180s')
# Functional check: create, repeat the same key, then read.
$key=[guid]::NewGuid().ToString()
$body=@{content='SIS4 baseline smoke test';visibility='public';expires_in=3600} | ConvertTo-Json -Compress
$headers=@{'Idempotency-Key'=$key}
$created=Invoke-RestMethod -Method Post -Uri 'http://localhost:18080/api/v1/pastes' -Headers $headers -ContentType 'application/json' -Body $body
$repeated=Invoke-RestMethod -Method Post -Uri 'http://localhost:18080/api/v1/pastes' -Headers $headers -ContentType 'application/json' -Body $body
if($created.short_code -ne $repeated.short_code){throw 'Idempotency check failed'}
$paste=Invoke-RestMethod -Uri ('http://localhost:18080/api/v1/pastes/'+$created.short_code)
if($paste.content -ne 'SIS4 baseline smoke test'){throw 'Content check failed'}
# Verify that the new paste reached the replica, not only the application's fallback.
$replicated=$false
for($i=0;$i -lt 30;$i++){
 $seen=& kubectl --context kind-pastebin-sis4 -n pastebin-sis4 exec postgres-replica-0 -- psql -U pastebin -d pastebin -Atc "SELECT count(*) FROM pastes WHERE short_code='$($created.short_code)' AND pg_is_in_recovery();"
 if($LASTEXITCODE -eq 0 -and ($seen -join '').Trim() -eq '1'){$replicated=$true;break}
 Start-Sleep -Seconds 2
}
if(-not $replicated){throw 'Smoke paste did not reach replica within 60 seconds'}
K @('apply','-f',(Join-Path $PSScriptRoot 'monitoring.json'))
K @('rollout','status','deployment/prometheus','--timeout=240s')
K @('rollout','status','deployment/grafana','--timeout=240s')
K @('get','pods,svc,pvc')
Write-Host 'Baseline deployed. REST create / repeat / GET / replication passed. No load test has run.'
Write-Host 'HTTP: http://localhost:18080    Metrics: http://localhost:18080/metrics'

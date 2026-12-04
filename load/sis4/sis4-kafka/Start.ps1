param([string]$Repository=(Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path)
$ErrorActionPreference='Stop'
$ctx='kind-pastebin-sis4';$ns='pastebin-sis4'
function Run([string]$Exe,[string[]]$Arguments){Write-Host "$Exe $($Arguments -join ' ')"; & $Exe @Arguments; if($LASTEXITCODE -ne 0){throw "$Exe failed ($LASTEXITCODE)"}}
function K([string[]]$Arguments){
 Write-Host "kubectl $($Arguments -join ' ')"
 $result=& kubectl --context $ctx -n $ns --request-timeout=300s @Arguments
 if($LASTEXITCODE -ne 0){throw 'kubectl failed'}
 return $result
}
$lockPath=Join-Path (Split-Path $PSScriptRoot -Parent) 'sis4-baseline/running.lock'
$lock=[System.IO.File]::Open($lockPath,[System.IO.FileMode]::OpenOrCreate,[System.IO.FileAccess]::ReadWrite,[System.IO.FileShare]::None)
try {
$pods=K @('get','pods','-l','app=sis4-k6','-o','json') | ConvertFrom-Json
if(@($pods.items).Count){throw 'A k6 pod still exists: finish/inspect that experiment before changing the application.'}
$app=K @('get','deployment','app','-o','json') | ConvertFrom-Json
if($app.spec.replicas -ne 1){throw 'Expected one app replica'}
if(($app.spec.template.spec.containers[0].env | Where-Object name -eq 'CACHE_ENABLED').value -ne 'true'){throw 'Expected Redis enabled for this step'}
if(($app.spec.template.spec.containers[0].env | Where-Object name -eq 'GRPC_ENABLED').value -ne 'false'){throw 'Expected REST-only configuration'}
Run 'docker' @('info','--format','{{.ServerVersion}}')
$step1=Join-Path (Split-Path $PSScriptRoot -Parent) 'sis4-step1'
$expected=(Get-Content (Join-Path $step1 'patch/original.sha256') -Raw).Trim()
if((Get-FileHash (Join-Path $Repository 'internal/app/app.go')).Hash -ne $expected){throw 'Repository app.go changed. Refresh the overlay before building.'}
$build=Join-Path $PSScriptRoot ('build/source-'+(Get-Date -Format 'yyyyMMdd-HHmmss-fff'))
New-Item -ItemType Directory -Force $build | Out-Null
$app | ConvertTo-Json -Depth 30 | Set-Content (Join-Path $build 'app-before.json') -Encoding UTF8
foreach($name in @('go.mod','go.sum','cmd','internal','gen','proto')){Copy-Item -LiteralPath (Join-Path $Repository $name) -Destination $build -Recurse}
Copy-Item -Path (Join-Path $PSScriptRoot 'overlay/*') -Destination $build -Recurse -Force
Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'Dockerfile') -Destination $build
Run 'docker' @('build','-t','pastebin-sis4:views',$build)
Run 'kind' @('load','docker-image','pastebin-sis4:views','--name','pastebin-sis4')
K @('apply','-f',(Join-Path $PSScriptRoot 'kafka.json')) | Out-Host
K @('rollout','status','statefulset/kafka','--timeout=300s') | Out-Host
foreach($job in @(@('create-view-topics','topics.json'),@('migrate-views','migration.json'))){
 K @('delete','job',$job[0],'--ignore-not-found=true','--wait=true') | Out-Host
 K @('apply','-f',(Join-Path $PSScriptRoot $job[1])) | Out-Host
 try {K @('wait','--for=condition=complete',('job/'+$job[0]),'--timeout=260s') | Out-Host} catch {
  & kubectl --context $ctx -n $ns logs ('job/'+$job[0]);throw
 }
}
K @('apply','-f',(Join-Path $PSScriptRoot 'worker.json')) | Out-Host
K @('rollout','restart','deployment/views-worker') | Out-Host
K @('rollout','status','deployment/views-worker','--timeout=180s') | Out-Host
# Patch the current Deployment, preserving its resources, pool sizes and Redis setting.
$patch=@{spec=@{template=@{spec=@{containers=@(@{name='app';image='pastebin-sis4:views';imagePullPolicy='Never';env=@(@{name='VIEW_MODE';value='kafka'},@{name='KAFKA_BROKERS';value='kafka:9092'},@{name='KAFKA_TOPIC';value='paste.views.v1'})})}}}}
$patch | ConvertTo-Json -Depth 20 | Set-Content (Join-Path $build 'app-patch.json') -Encoding UTF8
K @('patch','deployment','app','--type=strategic','--patch-file',(Join-Path $build 'app-patch.json')) | Out-Host
K @('rollout','restart','deployment/app') | Out-Host
K @('rollout','status','deployment/app','--timeout=180s') | Out-Host
K @('apply','-f',(Join-Path $PSScriptRoot 'monitoring-config.json')) | Out-Host
K @('rollout','restart','deployment/prometheus') | Out-Host
K @('rollout','restart','deployment/grafana') | Out-Host
K @('rollout','status','deployment/prometheus','--timeout=180s') | Out-Host
K @('rollout','status','deployment/grafana','--timeout=180s') | Out-Host
Write-Host 'Kafka deployed. Running a small functional check; no load test and no table reset.'
& (Join-Path $PSScriptRoot 'Check.ps1')
} finally { $lock.Dispose() }

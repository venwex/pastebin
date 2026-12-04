function Get-ReadyRedisAppPod {
 $deadline=(Get-Date).AddSeconds(60)
 do {
  $pods=K @('get','pods','-l','app=app','-o','json') | ConvertFrom-Json
  $ready=@($pods.items | Where-Object {
   -not $_.metadata.deletionTimestamp -and
   $_.status.phase -eq 'Running' -and
   @($_.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' }).Count -gt 0 -and
   @($_.spec.containers | Where-Object { $_.name -eq 'app' } | ForEach-Object { $_.env } | Where-Object { $_.name -eq 'CACHE_ENABLED' -and $_.value -eq 'true' }).Count -gt 0
  })
  if($ready.Count -eq 1){return [string]$ready[0].metadata.name}
  Write-Host "Waiting for exactly one ready cache-enabled app pod; found $($ready.Count)..."
  Start-Sleep -Seconds 2
 } while((Get-Date) -lt $deadline)
 throw 'Could not select exactly one ready Redis-enabled app pod.'
}

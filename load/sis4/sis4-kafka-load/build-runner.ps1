$ErrorActionPreference='Stop'
$source=Join-Path (Split-Path $PSScriptRoot -Parent) 'sis4-redis'
Copy-Item "$source/load.js","$source/Select-AppPod.ps1" $PSScriptRoot
$seed=[IO.File]::ReadAllText("$source/reset-seed.sql").Replace('TRUNCATE TABLE paste_creation_keys, pastes;','TRUNCATE TABLE processed_view_events, paste_view_counts, paste_creation_keys, pastes;')
[IO.File]::WriteAllText("$PSScriptRoot/reset-seed.sql",$seed)
$original=[IO.File]::ReadAllText("$source/Run.ps1")
$prefix=$original.Substring(0,$original.IndexOf('# Read-only preflight'))
$prefix=$prefix.Replace("MODE='sis4-redis'","MODE=`$mode")
$prefix=$prefix.Replace('both tables in the SIS4 test database','the four tables in the SIS4 test database')
$tail=[IO.File]::ReadAllText("$PSScriptRoot/runner-body.ps1")
[IO.File]::WriteAllText("$PSScriptRoot/Run.ps1",$prefix+$tail,(New-Object Text.UTF8Encoding($true)))

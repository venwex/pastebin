$ErrorActionPreference='Stop'
$csv=Join-Path $PSScriptRoot 'results\controlled-comparison.csv'
$rows=@(Import-Csv $csv)
$json=ConvertTo-Json -InputObject $rows -Depth 5 -Compress
$json=$json.Replace('<','\u003c')
$template=[IO.File]::ReadAllText((Join-Path $PSScriptRoot 'report-template.html'))
[IO.File]::WriteAllText((Join-Path $PSScriptRoot 'results\controlled-report.html'),$template.Replace('__DATA__',$json),(New-Object Text.UTF8Encoding($false)))

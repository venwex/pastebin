param([string[]]$ComposeArgs=@(
    '-f','C:\Users\HUAWEI\Desktop\coding\pastebin\docker-compose.yaml',
    '-f','C:\Users\HUAWEI\Desktop\coding\pastebin\docker-compose.replica.yaml'
), [switch]$ReplicaOff)
$ErrorActionPreference='Stop'
# Destructive benchmark-only helper; can also be invoked directly.
Write-Host 'Resetting BOTH benchmark tables to the fixed 100000-row seed; app will be stopped.'
docker compose @ComposeArgs stop app
if($LASTEXITCODE -ne 0){throw 'Cannot stop app; reset aborted'}
$seed=Get-Content (Join-Path $PSScriptRoot 'seed.sql') -Raw
if($seed -notmatch '(?m)^BEGIN;\s*$'){throw 'Seed transaction marker not found'}
$sql=$seed -replace '(?m)^BEGIN;\s*$', "BEGIN;`nTRUNCATE TABLE paste_creation_keys, pastes;"
$sql | docker compose @ComposeArgs exec -T postgres psql -X -v ON_ERROR_STOP=1 -U pastebin -d pastebin
if($LASTEXITCODE -ne 0){throw 'Seed reset failed; app remains stopped'}
$counts=docker compose @ComposeArgs exec -T postgres psql -X -At -U pastebin -d pastebin -c 'SELECT (SELECT count(*) FROM pastes), (SELECT count(*) FROM paste_creation_keys);'
if($LASTEXITCODE -ne 0 -or "$counts".Trim() -ne '100000|100000'){throw "Unexpected seed counts: $counts"}
# Finish the explicit bulk-write checkpoint before starting the measured work.
docker compose @ComposeArgs exec -T postgres psql -X -v ON_ERROR_STOP=1 -U pastebin -d pastebin -c 'CHECKPOINT;'
if($LASTEXITCODE -ne 0){throw 'Checkpoint failed'}
$lsn=docker compose @ComposeArgs exec -T postgres psql -X -At -U pastebin -d pastebin -c 'SELECT pg_current_wal_lsn();'
if($LASTEXITCODE -ne 0){throw 'Cannot read primary WAL position'}
$lsn="$lsn".Trim()
if($lsn -notmatch '^[0-9A-F]+/[0-9A-F]+$'){throw 'Invalid WAL position'}
Write-Host 'Waiting for the replica to replay the seed writes...'
$caughtUp=[bool]$ReplicaOff
for($attempt=0; -not $caughtUp -and $attempt -lt 120;$attempt++){
    $state=docker compose @ComposeArgs exec -T postgres psql -X -At -U pastebin -d pastebin -c "SELECT EXISTS (SELECT 1 FROM pg_stat_replication WHERE state='streaming' AND replay_lsn >= '$lsn'::pg_lsn);"
    if($LASTEXITCODE -ne 0){throw 'Cannot inspect replication'}
    if("$state".Trim() -eq 't'){$caughtUp=$true;break}
    Start-Sleep -Seconds 2
}
if(-not $caughtUp){throw 'Replica did not catch up; app remains stopped. Inspect replica logs before benchmarking.'}
Write-Host 'Reset complete: 100000 pastes, 100000 keys. Waiting 10 seconds.'
Start-Sleep -Seconds 10

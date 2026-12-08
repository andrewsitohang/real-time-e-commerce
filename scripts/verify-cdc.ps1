$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $phase2Path = 'logs/phase2-ingestion.json'
    if (-not (Test-Path -LiteralPath $phase2Path)) { throw 'Verify Phase 2 ingestion first.' }
    $phase2 = Get-Content -Raw -LiteralPath $phase2Path | ConvertFrom-Json
    $batch = [guid]::Empty
    if ($phase2.phase -ne 2 -or $phase2.result -ne 'PASS' -or
        -not [guid]::TryParse($phase2.batch, [ref]$batch)) { throw 'Invalid Phase 2 acceptance receipt.' }

    $dockerInfo = docker info --format '{{.OSType}}'
    if ($LASTEXITCODE -or $dockerInfo -ne 'linux') { throw 'A reachable Docker Linux engine is required.' }
    & ./scripts/setup.ps1

    $secretPath = Join-Path (Get-Location).Path '.env.cdc'
    if (-not (Test-Path -LiteralPath $secretPath)) {
        $bytes = New-Object byte[] 32
        $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
        try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
        $encoded = [Text.Encoding]::ASCII.GetBytes("CDC_POSTGRES_PASSWORD=$([Convert]::ToBase64String($bytes))")
        $file = [IO.File]::Open($secretPath, 'CreateNew', 'Write', 'None')
        try { $file.Write($encoded, 0, $encoded.Length) } finally { $file.Dispose() }
    }
    $setting = (Get-Content -Raw -LiteralPath $secretPath).Trim()
    if ($setting -cmatch '^CDC_POSTGRES_PASSWORD=([A-Za-z0-9+/]{43}=)$') {
        $password = $Matches[1]
    } else { throw 'Expected a generated CDC credential in .env.cdc.' }
    $oldPassword = $env:CDC_POSTGRES_PASSWORD
    $env:CDC_POSTGRES_PASSWORD = $password
    $restorePassword = $true
    $compose = @('compose','--env-file','.env','--env-file','.env.cdc','-f','compose.yaml','-f','compose.cdc.yaml')
    $psql = @('exec','-T','postgres','psql','-Xq','-v','ON_ERROR_STOP=1','-U','platform_admin','-d','operational')

    docker @compose up -d --wait --wait-timeout 180 postgres kafka
    if ($LASTEXITCODE) { throw 'PostgreSQL or Kafka failed to start.' }
    $setupSql = Get-Content -Raw -LiteralPath 'infra/connect/setup.sql'
    ("\set cdc_password $password" + [char]10 + $setupSql) | docker @compose @psql *> $null
    if ($LASTEXITCODE) { throw 'Could not provision the replication role and publication.' }
    docker @compose up -d --wait --wait-timeout 120 connect
    if ($LASTEXITCODE) { throw 'Kafka Connect failed to start.' }

    $rest = 'http://127.0.0.1:18083'
    $connector = 'olist-operations'
    $prefix = 'olist'
    $warehouseSql = @('exec','-T','postgres','psql','-XAtq','-v','ON_ERROR_STOP=1','-U','platform_admin','-d','warehouse')
    $selector = docker @compose @warehouseSql -c "SELECT to_regclass('landing.cdc_source');"
    if ($LASTEXITCODE) { throw 'Could not read the warehouse CDC source.' }
    if ($selector) {
        $activeJson = docker @compose @warehouseSql -c 'SELECT row_to_json(s) FROM landing.cdc_source AS s;'
        if ($LASTEXITCODE) { throw 'Could not read the warehouse CDC source.' }
        $active = $activeJson | ConvertFrom-Json
        $connector = $active.connector_name
        $prefix = $active.topic_prefix
        if ($connector -cnotmatch '^[a-z0-9_-]+$' -or $prefix -cnotmatch '^[a-z0-9_]+$') { throw 'Invalid warehouse CDC source.' }
    }
    $deadline = [datetime]::UtcNow.AddMinutes(2)
    do {
        $available = $false
        try {
            $plugins = Invoke-RestMethod "$rest/connector-plugins" -UseBasicParsing -TimeoutSec 5
            $available = $plugins.class -contains 'io.debezium.connector.postgresql.PostgresConnector'
        } catch {
            # The HTTP endpoint can be unreachable while the container starts.
        }
        if (-not $available) { Start-Sleep -Seconds 2 }
    } until ($available -or [datetime]::UtcNow -ge $deadline)
    if (-not $available) { throw 'PostgreSQL connector plugin is unavailable on port 18083.' }

    if ($prefix -eq 'olist') {
        $config = Get-Content -Raw -LiteralPath 'infra/connect/operational.json'
        try {
            Invoke-RestMethod "$rest/connectors/$connector/config" -UseBasicParsing -Method Put -ContentType 'application/json' -Body $config -TimeoutSec 45 | Out-Null
        } catch { throw 'Kafka Connect rejected the PostgreSQL connector configuration.' }
    }

    $topic = "$prefix.ops.customers"
    $offsetPattern = '^' + [regex]::Escape($topic) + ':0:(\d+)$'
    $kafka = @('exec','-T','-e','KAFKA_HEAP_OPTS=-Xms32m -Xmx128m','kafka')
    $bootstrap = @('--bootstrap-server','kafka:9092','--topic',$topic)
    function Get-TopicEndOffset {
        $offsets = docker @compose @kafka /opt/kafka/bin/kafka-get-offsets.sh @bootstrap --time -1
        if ($LASTEXITCODE -ne 0 -or -not $offsets) { return [long]0 }
        if (@($offsets).Count -ne 1 -or $offsets -notmatch $offsetPattern) {
            throw "Expected one partition for $topic."
        }
        return [long]$Matches[1]
    }

    Write-Host 'Waiting for a snapshot record in Kafka...'
    $deadline = [datetime]::UtcNow.AddMinutes(5)
    $offset = [long]0
    $statusPublished = $false
    do {
        $status = $null
        try {
            $status = Invoke-RestMethod "$rest/connectors/$connector/status" -UseBasicParsing -TimeoutSec 10
        } catch {
            # Connect can accept the configuration before it publishes connector status.
            if (-not $_.Exception.Response -or [int]$_.Exception.Response.StatusCode -ne 404) { throw }
        }
        if ($status) {
            $statusPublished = $true
            if ($status.connector.state -eq 'FAILED' -or $status.tasks.state -contains 'FAILED') {
                throw 'Debezium connector failed. Inspect the Connect service logs.'
            }
            if ($status.connector.state -eq 'RUNNING' -and $status.tasks.state -contains 'RUNNING') {
                $offset = Get-TopicEndOffset
            }
        }
        if ($offset -eq 0) { Start-Sleep -Seconds 3 }
    } until ($offset -gt 0 -or [datetime]::UtcNow -ge $deadline)
    if (-not $statusPublished) { throw 'Connector status was still unavailable after 5 minutes. Inspect the Connect service logs.' }
    if ($offset -eq 0) { throw 'No snapshot records arrived on the customers topic.' }
    $snapshotJson = docker @compose @kafka /opt/kafka/bin/kafka-console-consumer.sh @bootstrap --partition 0 --offset earliest --max-messages 1 --timeout-ms 10000
    if ($LASTEXITCODE -or -not $snapshotJson) { throw 'Unable to read a snapshot record from Kafka.' }
    $snapshot = $snapshotJson | ConvertFrom-Json
    if ($snapshot.op -cne 'r' -or $snapshot.source.schema -cne 'ops' -or $snapshot.source.table -cne 'customers') {
        throw 'Earliest retained customers record did not prove the initial snapshot.'
    }

    # Read from an offset captured before committing a new and uniquely keyed probe.
    $offset = Get-TopicEndOffset
    if ($offset -eq 0) { throw 'Unable to determine the offset before the probe.' }
    $probe = [guid]::NewGuid().ToString('N')
    Write-Host "Committing PostgreSQL probe $probe and checking Kafka..."
    @"
SET ROLE olist_cdc_probe;
BEGIN;
INSERT INTO ops.customers (customer_id, customer_unique_id, zip_prefix, city, state, origin)
VALUES ('$probe', '$probe', '01000', 'CDC probe', 'SP', 'synthetic');
COMMIT;
BEGIN;
UPDATE ops.customers SET city = 'CDC probe updated' WHERE customer_id = '$probe';
COMMIT;
BEGIN;
DELETE FROM ops.customers WHERE customer_id = '$probe';
COMMIT;
"@ | docker @compose @psql
    if ($LASTEXITCODE) { throw 'PostgreSQL probe failed.' }

    # Filter in the broker container so the host only receives records for the probe key.
    $consumer = @'
timeout 180 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
    --topic "$1" --partition 0 --offset "$2" --timeout-ms 90000 \
    --property print.offset=true --property print.key=true --property null.literal=null |
    awk -F '\t' -v key="$3" 'index($2, key) {print; fflush(); if (++found == 4) exit}'
# The final comment absorbs the Windows line ending appended to stdin.
'@
    $records = @($consumer.Replace("`r", '') | docker @compose @kafka sh -s -- $topic $offset $probe)
    if ($LASTEXITCODE -or $records.Count -ne 4) { throw 'Kafka did not return all four probe records.' }
    $metadata = @()
    $previousOffset = $offset - 1
    $expected = @('c','u','d','tombstone')
    for ($i = 0; $i -lt $expected.Count; $i++) {
        $position, $keyJson, $valueJson = $records[$i] -split "`t", 3
        if ($position -notmatch '^Offset:(\d+)$') { throw 'Kafka record is missing its offset.' }
        $recordOffset = [long]$Matches[1]
        $key = $keyJson | ConvertFrom-Json
        if ($recordOffset -le $previousOffset -or $key.customer_id -cne $probe) {
            throw 'Kafka record ordering or probe key did not match.'
        }
        $record = [ordered]@{operation=$expected[$i]; partition=0; offset=$recordOffset; key=$probe}
        if ($expected[$i] -eq 'tombstone') {
            if ($valueJson -cne 'null') { throw 'Expected a tombstone after the delete.' }
        } else {
            $event = $valueJson | ConvertFrom-Json
            if ($event.op -cne $expected[$i] -or $event.source.schema -cne 'ops' -or
                $event.source.table -cne 'customers' -or $null -eq $event.source.lsn -or $null -eq $event.source.txId) {
                throw 'Expected a matching PostgreSQL WAL event.'
            }
            if (($event.op -eq 'd' -and ($event.before.customer_id -cne $probe -or $null -ne $event.after)) -or
                ($event.op -ne 'd' -and $event.after.customer_id -cne $probe) -or
                ($event.op -eq 'u' -and $event.after.city -cne 'CDC probe updated')) {
                throw 'Kafka envelope did not match the committed row.'
            }
            $record['lsn'] = $event.source.lsn
            $record['tx_id'] = $event.source.txId
        }
        $metadata += $record
        $previousOffset = $recordOffset
    }
    New-Item -ItemType Directory -Force logs | Out-Null
    [ordered]@{
        phase=3; milestone='postgres-to-kafka'; result='PASS'; phase2_batch="$batch"
        verified_utc=[datetime]::UtcNow.ToString('o'); topic=$topic; snapshot_op=$snapshot.op; records=$metadata
    } | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 logs/phase3-cdc.json
    Write-Host 'PASS: PostgreSQL snapshot and WAL events observed in Kafka.'
} finally {
    if ($restorePassword) { $env:CDC_POSTGRES_PASSWORD = $oldPassword }
    Pop-Location
}

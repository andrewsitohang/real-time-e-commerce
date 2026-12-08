param([ValidateRange(1, 99)][int]$Generation = 1)

$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $engine = docker info --format '{{.OSType}}'
    if ($LASTEXITCODE -or $engine -ne 'linux') { throw 'A reachable Docker Linux engine is required.' }
    & ./scripts/setup.ps1
    $compose = @('compose','--env-file','.env','--env-file','.env.cdc','--env-file','.env.streaming',
        '-f','compose.yaml','-f','compose.cdc.yaml','-f','compose.streaming.yaml','--profile','streaming')
    $psql = @('exec','-T','postgres','psql','-XAtq','-v','ON_ERROR_STOP=1','-U','platform_admin','-d')
    $rest = 'http://127.0.0.1:18083/connectors'
    $suffix = '{0:00}' -f $Generation
    $prefix = "olist_recovery_$suffix"
    $connector = "olist-operations-recovery-$suffix"
    $slot = "olist_ops_recovery_$suffix"
    $keys = [ordered]@{
        customers=@('customer_id'); sellers=@('seller_id'); products=@('product_id'); orders=@('order_id')
        order_items=@('order_id','order_item_id'); payments=@('order_id','payment_sequential')
        refunds=@('refund_id'); inventory=@('seller_id','product_id'); inventory_movements=@('movement_id')
    }

    function Invoke-Sql([string]$Database, [string]$Sql) {
        $result = $Sql | docker @compose @psql $Database
        if ($LASTEXITCODE) { throw "CDC recovery SQL failed in $Database." }
        return $result
    }
    function Read-Connect([string]$Path, [switch]$AllowNotFound) {
        for ($attempt = 1; $attempt -le 12; $attempt++) {
            try { return (Invoke-RestMethod "$rest/$Path" -UseBasicParsing -DisableKeepAlive -TimeoutSec 5) }
            catch {
                $code = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode }
                if ($code -eq 404 -and $AllowNotFound) { return }
                if ($code -and $code -notin @(409, 502, 503, 504)) { throw }
                if ($attempt -eq 12) {
                    $reason = if ($code) { "HTTP $code" } else { $_.Exception.GetBaseException().Message }
                    throw "Kafka Connect GET $Path did not respond after $attempt attempts. Last error: $reason"
                }
                Start-Sleep -Seconds 2
            }
        }
    }
    function Invoke-RecoverySpark {
        $output = docker @compose run --rm --no-deps -T -e "CDC_TOPIC_PREFIX=$prefix" spark
        if ($LASTEXITCODE) { throw 'Spark recovery batch failed.' }
        $output | ForEach-Object { Write-Host $_ }
        $query = $output | Where-Object { $_ -match '^Spark query [0-9a-f-]+, run [0-9a-f-]+$' } | Select-Object -Last 1
        if ($query -notmatch '^Spark query ([0-9a-f-]+), run ') { throw 'Spark did not report a recovery query ID.' }
        return $Matches[1]
    }

    $source = (Invoke-Sql 'warehouse' 'SELECT row_to_json(s) FROM landing.cdc_source AS s;') | ConvertFrom-Json
    if ($source.topic_prefix -cnotmatch '^[a-z0-9_]+$' -or $source.connector_name -cnotmatch '^[a-z0-9_-]+$') {
        throw 'Invalid warehouse CDC source.'
    }
    if ($source.topic_prefix -eq $prefix) {
        if ($source.recovery_receipt) {
            $source.recovery_receipt | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 logs/phase3-cdc-recovery.json
        }
        Write-Host "$prefix is already selected. Run scripts/verify-analytics.ps1."
        return
    }
    $disk = docker @compose exec -T postgres df -Pk /var/lib/postgresql/data
    if ($LASTEXITCODE -or -not $disk) { throw 'Could not check free space for PostgreSQL WAL.' }
    $diskFields = ($disk | Select-Object -Last 1).Trim() -split '\s+'
    $availableKiB = [long]0
    if ($diskFields.Count -lt 5 -or -not [long]::TryParse($diskFields[3], [ref]$availableKiB)) {
        throw 'Could not determine the available space on the PostgreSQL volume.'
    }
    if ($availableKiB -lt (4GB / 1KB)) { throw 'Free at least 4 GiB on the Docker disk before starting this snapshot.' }
    docker @compose up -d --wait --wait-timeout 180 kafka connect
    if ($LASTEXITCODE) { throw 'Kafka or Kafka Connect is unavailable.' }
    $oldConfig = Read-Connect "$($source.connector_name)/config"
    $oldSlot = $oldConfig.'slot.name'
    if ($oldSlot -cnotmatch '^[a-z0-9_]+$' -or $oldSlot -eq $slot) { throw 'Invalid or reused original slot.' }
    $oldWalStatus = Invoke-Sql 'operational' "SELECT wal_status FROM pg_replication_slots WHERE slot_name='$oldSlot';"
    if ($oldWalStatus -cne 'lost') { throw "Expected the selected CDC slot $oldSlot to be lost. Current status: $oldWalStatus." }
    $newWalStatus = Invoke-Sql 'operational' "SELECT wal_status FROM pg_replication_slots WHERE slot_name='$slot';"
    if ($newWalStatus -ceq 'lost') { throw "The recovery slot $slot is also lost. Choose an unused generation with -Generation." }

    docker @compose build spark
    if ($LASTEXITCODE) { throw 'Could not build the recovery Spark image.' }

    # Stop the obsolete connector, preserving both its configuration and its offsets.
    $oldState = Read-Connect "$($source.connector_name)/status" -AllowNotFound
    if ($oldState.connector.state -ne 'STOPPED') {
        Invoke-RestMethod "$rest/$($source.connector_name)/stop" -Method Put -ContentType 'application/json' -Body '{}' -UseBasicParsing -DisableKeepAlive -TimeoutSec 15 | Out-Null
    }

    # Create even empty business topics so the Spark subscription is complete.
    $topics = @($keys.Keys | ForEach-Object { "$prefix.ops.$_" })
    $topics += @("$prefix.ops.cdc_heartbeat", "__debezium-heartbeat.$prefix")
    foreach ($topic in $topics) {
        docker @compose exec -T -e 'KAFKA_HEAP_OPTS=-Xms32m -Xmx128m' kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1
        if ($LASTEXITCODE) { throw "Could not create recovery topic $topic." }
    }
    $existing = Read-Connect "$connector/config" -AllowNotFound
    if ($existing) {
        if ($existing.'topic.prefix' -cne $prefix -or $existing.'slot.name' -cne $slot -or
            $existing.'publication.name' -cne $oldConfig.'publication.name' -or
            $existing.'heartbeat.interval.ms' -ne '5000' -or
            $existing.'heartbeat.action.query' -cne 'UPDATE ops.cdc_heartbeat SET updated_at=clock_timestamp() WHERE id=1') {
            throw 'Existing recovery connector has a different configuration. Choose an unused generation.'
        }
    } else {
        $config = Get-Content -Raw -LiteralPath infra/connect/operational.json | ConvertFrom-Json
        $config.'slot.name' = $slot
        $config.'topic.prefix' = $prefix
        $config.'snapshot.mode' = 'initial'
        Invoke-RestMethod "$rest/$connector/config" -Method Put -ContentType 'application/json' -Body ($config | ConvertTo-Json -Compress) -UseBasicParsing -DisableKeepAlive -TimeoutSec 45 | Out-Null
    }

    # Fingerprint every primary key in each table, including composite keys.
    $sourceQueries = foreach ($table in $keys.Keys) {
        $keyArgs = ($keys[$table] | ForEach-Object { "'$_', $_" }) -join ', '
        "SELECT '$table' AS table_name, jsonb_build_object($keyArgs) AS business_key FROM ops.$table"
    }
    $tableList = ($keys.Keys | ForEach-Object { "('$_')" }) -join ', '
    $fingerprint = @"
SELECT tables.table_name, count(keys_in.business_key),
       encode(sha256(convert_to(coalesce(string_agg(keys_in.business_key::text, '|' ORDER BY keys_in.business_key::text COLLATE "C"), ''), 'UTF8')), 'hex')
FROM (VALUES $tableList) AS tables(table_name) LEFT JOIN input_rows AS keys_in USING (table_name)
GROUP BY tables.table_name ORDER BY tables.table_name;
"@
    $operationalSql = 'WITH input_rows AS (' + ($sourceQueries -join ' UNION ALL ') + ')' + [char]10 + $fingerprint
    $warehouseSql = @"
WITH input_rows AS (
    SELECT split_part(topic, '.', 3) AS table_name, business_key FROM landing.cdc_state
    WHERE split_part(topic, '.', 1) = '$prefix' AND operation <> 'd'
)
$fingerprint
"@
    $sourceFinanceSql = @'
SELECT jsonb_build_array(
    (SELECT sum(price) FROM ops.order_items), (SELECT sum(freight_value) FROM ops.order_items),
    (SELECT sum(amount) FROM ops.payments), (SELECT sum(amount) FROM ops.refunds))::text;
'@
    $warehouseFinanceSql = @"
SELECT jsonb_build_array(
    sum(staging.cdc_decimal(payload->'price', 2)::numeric(14,2)) FILTER (WHERE topic='$prefix.ops.order_items'),
    sum(staging.cdc_decimal(payload->'freight_value', 2)::numeric(14,2)) FILTER (WHERE topic='$prefix.ops.order_items'),
    sum(staging.cdc_decimal(payload->'amount', 2)::numeric(14,2)) FILTER (WHERE topic='$prefix.ops.payments'),
    sum(staging.cdc_decimal(payload->'amount', 2)::numeric(14,2)) FILTER (WHERE topic='$prefix.ops.refunds'))::text
FROM landing.cdc_state
WHERE topic IN ('$prefix.ops.order_items', '$prefix.ops.payments', '$prefix.ops.refunds') AND operation <> 'd';
"@
    $deadline = [datetime]::UtcNow.AddMinutes(10)
    $matched = $false
    do {
        $status = Read-Connect "$connector/status" -AllowNotFound
        if ($status.connector.state -in @('FAILED','PAUSED','STOPPED') -or $status.tasks.state -contains 'FAILED') {
            throw 'Recovery connector is not operational. Inspect its task status and Connect logs.'
        }
        if ($status.connector.state -eq 'RUNNING' -and $status.tasks.state -contains 'RUNNING') {
            $sparkId = Invoke-RecoverySpark
            $expectedKeys = @(Invoke-Sql 'operational' $operationalSql)
            $actualKeys = @(Invoke-Sql 'warehouse' $warehouseSql)
            $matched = $expectedKeys.Count -eq $keys.Count -and ($expectedKeys -join [char]10) -ceq ($actualKeys -join [char]10)
            if ($matched) {
                $matched = (Invoke-Sql 'operational' $sourceFinanceSql) -ceq (Invoke-Sql 'warehouse' $warehouseFinanceSql)
            }
        }
        if (-not $matched) { Start-Sleep -Seconds 5 }
    } until ($matched -or [datetime]::UtcNow -ge $deadline)
    if (-not $matched) { throw 'Recovery snapshot did not reconcile. The warehouse source was not switched.' }

    # A fresh insert and delete prove that the new stream has left snapshot mode.
    $probe = [guid]::NewGuid().ToString('N')
    $probeNeedsCleanup = $true
    Invoke-Sql 'operational' @"
SET ROLE olist_cdc_probe;
BEGIN;
INSERT INTO ops.customers VALUES ('$probe','$probe','01000','CDC recovery probe','SP','synthetic');
COMMIT;
DELETE FROM ops.customers WHERE customer_id='$probe';
"@
    $probeNeedsCleanup = $false
    $deadline = [datetime]::UtcNow.AddMinutes(3)
    $probePassed = $false
    $probeSql = @"
SELECT EXISTS (SELECT FROM landing.cdc_state WHERE topic='$prefix.ops.customers'
    AND business_key=jsonb_build_object('customer_id','$probe') AND operation='d')
AND EXISTS (
    SELECT FROM bronze.kafka_records
    WHERE topic='$prefix.ops.customers' AND kafka_key=convert_to('{"customer_id":"$probe"}','UTF8')
      AND kafka_value IS NOT NULL AND convert_from(kafka_value, 'UTF8')::jsonb->>'op'='c'
);
"@
    do {
        $sparkId = Invoke-RecoverySpark
        $probePassed = (Invoke-Sql 'warehouse' $probeSql) -ceq 't'
        if (-not $probePassed) { Start-Sleep -Seconds 3 }
    } until ($probePassed -or [datetime]::UtcNow -ge $deadline)
    if (-not $probePassed) { throw 'New CDC changes did not reach Spark. The warehouse source was not switched.' }
    $heartbeatBefore = Invoke-Sql 'operational' 'SELECT (extract(epoch FROM updated_at) * 1000000)::bigint FROM ops.cdc_heartbeat WHERE id=1;'
    $walBarrier = Invoke-Sql 'operational' 'SELECT pg_current_wal_insert_lsn();'
    if ($heartbeatBefore -cnotmatch '^\d+$' -or $walBarrier -cnotmatch '^[0-9A-F]+/[0-9A-F]+$') {
        throw 'Could not read the heartbeat and WAL checkpoint for recovery.'
    }
    Write-Host 'Waiting for a heartbeat and PostgreSQL WAL acknowledgement before the warehouse switch...'
    $deadline = [datetime]::UtcNow.AddSeconds(90)
    do {
        $heartbeatPassed = (Invoke-Sql 'operational' @"
SELECT EXISTS (
    SELECT FROM pg_replication_slots s CROSS JOIN ops.cdc_heartbeat h
    WHERE s.slot_name='$slot' AND s.active AND s.wal_status IN ('reserved','extended')
      AND s.confirmed_flush_lsn >= '$walBarrier'::pg_lsn
      AND h.id=1 AND (extract(epoch FROM h.updated_at) * 1000000)::bigint > $heartbeatBefore
);
"@) -ceq 't'
        if (-not $heartbeatPassed) { Start-Sleep -Seconds 3 }
    } until ($heartbeatPassed -or [datetime]::UtcNow -ge $deadline)
    if (-not $heartbeatPassed) { throw 'The recovery slot did not acknowledge the new heartbeat. The warehouse source was not switched.' }
    $expectedKeys = @(Invoke-Sql 'operational' $operationalSql)
    $actualKeys = @(Invoke-Sql 'warehouse' $warehouseSql)
    if (($expectedKeys -join [char]10) -cne ($actualKeys -join [char]10) -or
        (Invoke-Sql 'operational' $sourceFinanceSql) -cne (Invoke-Sql 'warehouse' $warehouseFinanceSql)) {
        throw 'Source changed during recovery. Pause writes and retry reconciliation.'
    }
    $receipt = [ordered]@{
        result='PASS'; verified_utc=[datetime]::UtcNow.ToString('o')
        previous_topic_prefix=$source.topic_prefix; previous_slot=$oldSlot
        topic_prefix=$prefix; connector=$connector; slot=$slot; query_id=$sparkId
        table_fingerprints=$expectedKeys; probe_key=$probe; heartbeat_verified=$true
        wal_barrier=$walBarrier; wal_gap_replayed=$false
    } | ConvertTo-Json -Depth 5
    $receiptSql = $receipt.Replace("'", "''")
    $promoted = Invoke-Sql 'warehouse' "UPDATE landing.cdc_source SET topic_prefix='$prefix', connector_name='$connector', recovery_receipt='$receiptSql'::jsonb WHERE topic_prefix='$($source.topic_prefix)' AND connector_name='$($source.connector_name)' RETURNING topic_prefix;"
    if ($promoted -cne $prefix) { throw 'Warehouse source changed concurrently.' }
    New-Item -ItemType Directory -Force logs | Out-Null
    $receipt | Set-Content -Encoding UTF8 logs/phase3-cdc-recovery.json
    Write-Host "PASS: CDC recovered and $prefix now feeds warehouse landing."
} finally {
    if ($probeNeedsCleanup) {
        try { Invoke-Sql 'operational' "DELETE FROM ops.customers WHERE customer_id='$probe';" | Out-Null }
        catch { Write-Warning "Could not remove the CDC recovery probe $probe." }
    }
    Pop-Location
}

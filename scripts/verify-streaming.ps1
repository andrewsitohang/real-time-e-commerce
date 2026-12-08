$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if (-not (Test-Path -LiteralPath logs/phase3-cdc.json)) { throw 'Run scripts/verify-cdc.ps1 first.' }
    $cdc = Get-Content -Raw logs/phase3-cdc.json | ConvertFrom-Json
    if ($cdc.result -cne 'PASS' -or $cdc.milestone -cne 'postgres-to-kafka') { throw 'Expected a passing CDC receipt.' }
    $dockerInfo = docker info --format '{{.OSType}}'
    if ($LASTEXITCODE -or $dockerInfo -ne 'linux') { throw 'A reachable Docker Linux engine is required.' }
    & ./scripts/setup.ps1

    $secretPath = Join-Path (Get-Location).Path '.env.streaming'
    if (-not (Test-Path -LiteralPath $secretPath)) {
        $bytes = New-Object byte[] 32
        $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
        try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
        $encoded = [Text.Encoding]::ASCII.GetBytes("STREAM_POSTGRES_PASSWORD=$([Convert]::ToBase64String($bytes))")
        $file = [IO.File]::Open($secretPath, 'CreateNew', 'Write', 'None')
        try { $file.Write($encoded, 0, $encoded.Length) } finally { $file.Dispose() }
    }
    if ((Get-Content -Raw -LiteralPath $secretPath).Trim() -cmatch '^STREAM_POSTGRES_PASSWORD=([A-Za-z0-9+/]{43}=)$') {
        $password = $Matches[1]
    } else { throw 'Expected a generated warehouse writer credential in .env.streaming.' }

    $oldPassword = $env:STREAM_POSTGRES_PASSWORD
    $env:STREAM_POSTGRES_PASSWORD = $password
    $restorePassword = $true
    $compose = @('compose','--env-file','.env','--env-file','.env.cdc','--env-file','.env.streaming',
        '-f','compose.yaml','-f','compose.cdc.yaml','-f','compose.streaming.yaml','--profile','streaming')
    $psql = @('exec','-T','postgres','psql','-XAtq','-v','ON_ERROR_STOP=1','-U','platform_admin','-d')
    $kafka = @('exec','-T','-e','KAFKA_HEAP_OPTS=-Xms32m -Xmx128m','kafka')
    function Invoke-Sql([string]$Database, [string]$Sql) {
        $result = $Sql | docker @compose @psql $Database
        if ($LASTEXITCODE) { throw "Acceptance SQL failed in $Database." }
        return $result
    }
    $prefix = Invoke-Sql 'warehouse' 'SELECT topic_prefix FROM landing.cdc_source;'
    if ($prefix -cnotmatch '^[a-z0-9_]+$') { throw 'Invalid warehouse CDC source.' }
    $topic = "$prefix.ops.customers"
    $bootstrap = @('--bootstrap-server','kafka:9092','--topic',$topic)
    $offsetPattern = '^' + [regex]::Escape($topic) + ':0:(\d+)$'
    function Get-EndOffset {
        $value = docker @compose @kafka /opt/kafka/bin/kafka-get-offsets.sh @bootstrap --time -1
        if ($LASTEXITCODE -or @($value).Count -ne 1 -or $value -notmatch $offsetPattern) {
            throw 'Could not read the customers topic end offset.'
        }
        return [long]$Matches[1]
    }
    function Wait-ForProbe([long]$Offset, [string[]]$ExpectedOps) {
        $deadline = [datetime]::UtcNow.AddMinutes(2)
        $pending = [Collections.Generic.HashSet[string]]::new([string[]]$ExpectedOps)
        do {
            $end = Get-EndOffset
            if ($Offset -lt $end) {
                $count = [int][Math]::Min($end - $Offset, 1000)
                $lines = docker @compose @kafka /opt/kafka/bin/kafka-console-consumer.sh @bootstrap --partition 0 --offset $Offset --max-messages $count --timeout-ms 10000 --property print.key=true
                if ($LASTEXITCODE) { throw 'Could not consume the PostgreSQL probe from Kafka.' }
                foreach ($line in $lines) {
                    $recordKey, $recordValue = $line -split "`t", 2
                    if ($recordKey -ceq $key) {
                        if ($recordValue -ceq 'null') {
                            [void]$pending.Remove('tombstone')
                        } elseif ($recordValue -and $recordValue.StartsWith('{')) {
                            $change = $recordValue | ConvertFrom-Json
                            if ($change.op) { [void]$pending.Remove($change.op) }
                        }
                        if ($pending.Count -eq 0) { return }
                    }
                }
                $Offset += $count
            } else { Start-Sleep -Seconds 2 }
        } until ([datetime]::UtcNow -ge $deadline)
        throw "Timed out waiting for the PostgreSQL probe operations: $($pending -join ', ')."
    }
    function Run-Spark {
        $output = docker @compose run --rm --no-deps -T spark
        if ($LASTEXITCODE) { throw 'Spark streaming run failed.' }
        $query = $output | Where-Object { $_ -match '^Spark query [0-9a-f-]+, run [0-9a-f-]+$' } | Select-Object -Last 1
        if ($query -notmatch '^Spark query ([0-9a-f-]+), run ([0-9a-f-]+)$') { throw 'Spark did not report its checkpoint query ID.' }
        return [pscustomobject]@{id=$Matches[1]; run=$Matches[2]}
    }
    function Assert-Warehouse([string]$Op, [string]$City, [int]$RawCount, [int]$Rejected, [int]$Tombstones) {
        $expectVisible = [int]($Op -ne 'd')
        $sql = @"
SELECT json_build_array(
    (SELECT count(*) FROM landing.cdc_state WHERE topic='$topic' AND business_key='$key'::jsonb),
    (SELECT operation FROM landing.cdc_state WHERE topic='$topic' AND business_key='$key'::jsonb),
    (SELECT coalesce(payload->>'city','') FROM landing.cdc_state WHERE topic='$topic' AND business_key='$key'::jsonb),
    (SELECT count(*) FROM landing.cdc_current WHERE topic='olist.ops.customers' AND business_key='$key'::jsonb),
    (SELECT count(*) FROM bronze.kafka_records WHERE topic='$topic' AND kafka_key=convert_to('$key','UTF8')),
    (SELECT count(*) FROM quarantine.kafka_records q JOIN bronze.kafka_records b USING (topic,partition_id,kafka_offset)
      WHERE q.topic='$topic' AND b.kafka_key=convert_to('$key','UTF8')
        AND b.kafka_value=convert_to('malformed-$probe','UTF8')),
    (SELECT count(*) FROM bronze.kafka_records WHERE topic='$topic'
      AND kafka_key=convert_to('$key','UTF8') AND kafka_value IS NULL)
);
"@
        $actual = (Invoke-Sql 'warehouse' $sql) | ConvertFrom-Json
        if ($actual[0] -ne 1 -or $actual[1] -cne $Op -or $actual[2] -cne $City -or
            $actual[3] -ne $expectVisible -or $actual[4] -ne $RawCount -or $actual[5] -ne $Rejected -or
            $actual[6] -ne $Tombstones) { throw "Warehouse did not reconcile probe operation $Op." }
    }

    $roleSql = Get-Content -Raw -LiteralPath streaming/setup.sql
    ("\set stream_password $password" + [char]10 + $roleSql) | docker @compose @psql warehouse *> $null
    if ($LASTEXITCODE) { throw 'Could not provision the streaming warehouse role.' }
    docker @compose up -d --wait --wait-timeout 180 kafka connect
    if ($LASTEXITCODE) { throw 'Could not start Kafka and Connect.' }
    docker @compose build spark
    if ($LASTEXITCODE) { throw 'Could not build the Spark streaming image.' }

    $probe = [guid]::NewGuid().ToString('N')
    $key = '{"customer_id":"' + $probe + '"}'
    $offset = Get-EndOffset
    Invoke-Sql 'operational' "SET ROLE olist_cdc_probe; INSERT INTO ops.customers VALUES ('$probe','$probe','01000','Spark probe','SP','synthetic');"
    $cleanupProbe = $true
    Wait-ForProbe $offset 'c'
    Write-Host 'Starting Spark and verifying the insert...'
    $first = Run-Spark
    Assert-Warehouse 'c' 'Spark probe' 1 0 0
    $snapshot = Invoke-Sql 'warehouse' "SELECT EXISTS (SELECT FROM landing.cdc_state WHERE topic='$topic' AND operation='r');"
    if ($snapshot -cne 't') { throw 'No customers snapshot rows reached warehouse landing.' }

    $offset = Get-EndOffset
    Invoke-Sql 'operational' "SET ROLE olist_cdc_probe; UPDATE ops.customers SET city='Spark probe updated' WHERE customer_id='$probe';"
    Wait-ForProbe $offset 'u'
    "$key|malformed-$probe" | docker @compose @kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic $topic --sync --property parse.key=true --property 'key.separator=|' --producer-property acks=all
    if ($LASTEXITCODE) { throw 'Could not publish the quarantine probe.' }
    Write-Host 'Restarting Spark from the same checkpoint to verify the update and quarantine...'
    $second = Run-Spark
    Assert-Warehouse 'u' 'Spark probe updated' 3 1 0

    $offset = Get-EndOffset
    Invoke-Sql 'operational' "SET ROLE olist_cdc_probe; DELETE FROM ops.customers WHERE customer_id='$probe';"
    $cleanupProbe = $false
    Wait-ForProbe $offset @('d','tombstone')
    Write-Host 'Verifying delete and tombstone through the same checkpoint...'
    $third = Run-Spark
    Assert-Warehouse 'd' '' 5 1 1
    $runIds = @($first.run,$second.run,$third.run)
    if ($first.id -ne $second.id -or $first.id -ne $third.id -or
        @($runIds | Select-Object -Unique).Count -ne 3) {
        throw 'Spark runs did not share one persistent checkpoint.'
    }
    [ordered]@{
        phase=3; milestone='kafka-to-warehouse'; result='PASS'; phase2_batch=$cdc.phase2_batch
        verified_utc=[datetime]::UtcNow.ToString('o'); query_id=$first.id; topic=$topic
        probe_key=$probe; runs=$runIds; bronze=5; quarantined=1; tombstones=1
    } | ConvertTo-Json | Set-Content -Encoding UTF8 logs/phase3-streaming.json
    Write-Host 'PASS: Spark CDC landing and checkpoint recovery verified.'
} finally {
    if ($cleanupProbe) {
        try { Invoke-Sql 'operational' "SET ROLE olist_cdc_probe; DELETE FROM ops.customers WHERE customer_id='$probe';" }
        catch { Write-Warning "Could not remove synthetic probe $probe." }
    }
    if ($restorePassword) { $env:STREAM_POSTGRES_PASSWORD = $oldPassword }
    Pop-Location
}

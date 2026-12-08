param(
    [Parameter(Mandatory)][ValidatePattern('^[a-f0-9]{32}$')][string]$OrderId,
    [ValidateRange(1, 10000)][int]$TailPerTopic = 1000
)

$ErrorActionPreference = 'Stop'
$OrderId = $OrderId.ToLowerInvariant()
$pg = @('exec','-i','olist-platform-postgres-1','psql','-XAtq','-v','ON_ERROR_STOP=1','-U','platform_admin','-d')
function Read-DiagnosticSql([string]$Database, [string]$Sql) {
    $result = $Sql | docker @pg $Database
    if ($LASTEXITCODE) { throw "CDC diagnostic could not query $Database." }
    return $result
}

$source = (Read-DiagnosticSql 'warehouse' 'SELECT row_to_json(s) FROM landing.cdc_source AS s;') | ConvertFrom-Json
$prefix = $source.topic_prefix
$connector = $source.connector_name
if ($prefix -cnotmatch '^[a-z0-9_]+$' -or $connector -cnotmatch '^[a-z0-9_-]+$') { throw 'Invalid CDC source.' }
$rest = "http://127.0.0.1:18083/connectors/$connector"
Write-Host "Order $OrderId | connector=$connector | prefix=$prefix"
try {
    $status = Invoke-RestMethod "$rest/status" -UseBasicParsing -TimeoutSec 5
    Write-Host "Connect state: $($status.connector.state) | tasks: $($status.tasks.state -join ',')"
} catch { Write-Warning 'Connect REST status unavailable.' }

Write-Host 'PostgreSQL CDC slots (slot | active | wal_status | restart_lsn | confirmed_lsn | current_lsn | safe_wal_bytes)'
Read-DiagnosticSql 'operational' @'
SELECT slot_name, active, wal_status, restart_lsn, confirmed_flush_lsn, pg_current_wal_lsn(), safe_wal_size
FROM pg_replication_slots WHERE database='operational' ORDER BY slot_name;
'@

Write-Host 'Warehouse events (topic | bronze rows | quarantined rows | reasons | landing rows)'
$warehouse = Read-DiagnosticSql 'warehouse' @"
WITH raw AS (
    SELECT b.topic, count(*) AS records, count(q.kafka_offset) AS rejected,
           string_agg(DISTINCT q.reason, ', ') AS reasons
    FROM bronze.kafka_records b LEFT JOIN quarantine.kafka_records q
        USING (topic, partition_id, kafka_offset)
    WHERE position(convert_to('$OrderId', 'UTF8') in b.kafka_key) > 0
    GROUP BY b.topic
), landed AS (
    SELECT topic, count(*) AS records
    FROM landing.cdc_state
    WHERE business_key->>'order_id'='$OrderId'
    GROUP BY topic
)
SELECT coalesce(raw.topic, landed.topic), coalesce(raw.records, 0),
       coalesce(raw.rejected, 0), raw.reasons, coalesce(landed.records, 0)
FROM raw FULL JOIN landed USING (topic)
ORDER BY 1;
"@
if ($warehouse) { $warehouse } else { Write-Host 'No matching warehouse events.' }

$kafka = @('exec','-i','-e','KAFKA_HEAP_OPTS=-Xms32m -Xmx128m','olist-platform-kafka-1')
Write-Host 'Kafka events (topic | scanned | matching order keys)'
foreach ($table in 'orders','order_items','payments') {
    $topic = "$prefix.ops.$table"
    $bootstrap = @('--bootstrap-server','kafka:9092','--topic',$topic)
    $pattern = '^' + [regex]::Escape($topic) + ':0:(\d+)$'
    $earliest = docker @kafka /opt/kafka/bin/kafka-get-offsets.sh @bootstrap --time -2
    if ($LASTEXITCODE -or $earliest -notmatch $pattern) { Write-Warning "Cannot read earliest offset for $topic."; continue }
    $first = [long]$Matches[1]
    $latest = docker @kafka /opt/kafka/bin/kafka-get-offsets.sh @bootstrap --time -1
    if ($LASTEXITCODE -or $latest -notmatch $pattern) { Write-Warning "Cannot read latest offset for $topic."; continue }
    $end = [long]$Matches[1]
    $start = [math]::Max($first, $end - $TailPerTopic)
    if ($end -le $start) { "$topic|0|0"; continue }
    $lines = @(docker @kafka /opt/kafka/bin/kafka-console-consumer.sh @bootstrap --partition 0 --offset $start --max-messages ($end-$start) --timeout-ms 12000 --property print.key=true --property print.value=false)
    if ($LASTEXITCODE) { Write-Warning "Kafka read failed for $topic."; continue }
    $matching = @($lines | Where-Object { $_ -like "*$OrderId*" }).Count
    "$topic|$($lines.Count)|$matching"
}

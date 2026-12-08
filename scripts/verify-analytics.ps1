param([switch]$Demo)

$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $receiptPath = 'logs/phase3-streaming.json'
    if (-not (Test-Path -LiteralPath $receiptPath)) { throw 'Run scripts/verify-streaming.ps1 first.' }
    $streaming = Get-Content -Raw -LiteralPath $receiptPath | ConvertFrom-Json
    if ($streaming.result -cne 'PASS' -or $streaming.milestone -cne 'kafka-to-warehouse') {
        throw 'Expected a passing Spark streaming receipt.'
    }
    $dockerInfo = docker info --format '{{.OSType}}'
    if ($LASTEXITCODE -or $dockerInfo -ne 'linux') { throw 'A reachable Docker Linux engine is required.' }
    & ./scripts/setup.ps1

    $secretPath = Join-Path (Get-Location).Path '.env.analytics'
    $secretNames = @('DBT_POSTGRES_PASSWORD','METABASE_APP_PASSWORD','METABASE_READER_PASSWORD','METABASE_ADMIN_PASSWORD')
    if (-not (Test-Path -LiteralPath $secretPath)) {
        $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
        try {
            $settings = foreach ($name in $secretNames) {
                $bytes = New-Object byte[] 32
                $rng.GetBytes($bytes)
                "$name=Aa1$([Convert]::ToBase64String($bytes))"
            }
        } finally { $rng.Dispose() }
        $encoded = [Text.Encoding]::ASCII.GetBytes(($settings -join [char]10) + [char]10)
        $file = [IO.File]::Open($secretPath, 'CreateNew', 'Write', 'None')
        try { $file.Write($encoded, 0, $encoded.Length) } finally { $file.Dispose() }
    }
    $secrets = @{}
    foreach ($line in Get-Content -LiteralPath $secretPath) {
        if ($line -cmatch '^([A-Z_]+)=(Aa1[A-Za-z0-9+/]{43}=)$' -and $Matches[1] -in $secretNames -and -not $secrets.ContainsKey($Matches[1])) {
            $secrets[$Matches[1]] = $Matches[2]
        } else { throw 'Expected generated credentials in .env.analytics.' }
    }
    if ($secrets.Count -ne $secretNames.Count) { throw 'Expected four generated credentials in .env.analytics.' }
    $savedEnvironment = @{}
    foreach ($name in $secretNames) {
        $savedEnvironment[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
        [Environment]::SetEnvironmentVariable($name, $secrets[$name], 'Process')
    }
    $compose = @('compose','--env-file','.env','--env-file','.env.cdc','--env-file','.env.streaming',
        '--env-file','.env.analytics','-f','compose.yaml','-f','compose.cdc.yaml',
        '-f','compose.streaming.yaml','-f','compose.analytics.yaml','--profile','analytics','--profile','streaming')
    $psql = @('exec','-T','postgres','psql','-XAtq','-v','ON_ERROR_STOP=1','-U','platform_admin','-d')

    function Invoke-Sql([string]$Database, [string]$Sql) {
        $value = $Sql | docker @compose @psql $Database
        if ($LASTEXITCODE) { throw "Analytics SQL failed in $Database." }
        return $value
    }
    $activeSource = (Invoke-Sql 'warehouse' 'SELECT row_to_json(s) FROM landing.cdc_source AS s;') | ConvertFrom-Json
    $activePrefix = $activeSource.topic_prefix
    if ($activePrefix -cnotmatch '^[a-z0-9_]+$' -or $activeSource.connector_name -cnotmatch '^[a-z0-9_-]+$') {
        throw 'Invalid warehouse CDC source.'
    }

    $setup = @(
        "\set dbt_password $($secrets.DBT_POSTGRES_PASSWORD)"
        "\set bi_password $($secrets.METABASE_READER_PASSWORD)"
        "\set app_password $($secrets.METABASE_APP_PASSWORD)"
        (Get-Content -Raw -LiteralPath analytics/setup.sql)
    ) -join [char]10
    $setup | docker @compose @psql warehouse *> $null
    if ($LASTEXITCODE) { throw 'Could not provision analytics database roles.' }

    function Invoke-Spark {
        $output = docker @compose run --rm --no-deps -T -e "CDC_TOPIC_PREFIX=$activePrefix" spark
        if ($LASTEXITCODE) { throw 'Spark refresh failed.' }
        $output | ForEach-Object { Write-Host $_ }
        $query = $output | Where-Object { $_ -match '^Spark query [0-9a-f-]+, run [0-9a-f-]+$' } | Select-Object -Last 1
        if ($query -notmatch '^Spark query ([0-9a-f-]+), run ') { throw 'Spark did not report its checkpoint query ID.' }
        $script:analyticsSparkQueryId = $Matches[1]
    }
    function Invoke-DbtBuild {
        docker @compose run --rm --no-deps -T dbt build
        if ($LASTEXITCODE) { throw 'dbt build or tests failed.' }
    }
    function Wait-ForOperationalConnector {
        $connectorUrl = "http://127.0.0.1:18083/connectors/$($activeSource.connector_name)"
        $deadline = [datetime]::UtcNow.AddSeconds(60)
        $restartRequested = $false
        $slotName = $null
        $lastState = 'status unavailable'
        do {
            $status = $null
            try {
                $status = Invoke-RestMethod "$connectorUrl/status" -UseBasicParsing -TimeoutSec 5
            } catch {
                $code = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode }
                if ($code -and $code -notin @(404, 409, 503)) { throw }
                $lastState = if ($code) { "HTTP $code" } else { 'status endpoint unreachable' }
            }
            if ($status) {
                $connectorState = $status.connector.state
                $tasks = @($status.tasks | Where-Object { $null -ne $_ })
                $lastState = "connector=$connectorState; tasks=$($tasks.state -join ',')"
                if ($connectorState -in @('PAUSED', 'STOPPED') -or $tasks.state -contains 'PAUSED') {
                    throw "Debezium $($activeSource.connector_name) is paused or stopped ($lastState). Resume it before verifying analytics."
                }
                if (-not $slotName) {
                    $config = Invoke-RestMethod "$connectorUrl/config" -UseBasicParsing -TimeoutSec 5
                    $slotName = $config.'slot.name'
                    if ($slotName -cnotmatch '^[a-z0-9_]+$') { throw 'Debezium returned an invalid replication slot name.' }
                }
                $slotJson = Invoke-Sql 'operational' @"
SELECT json_build_object('active', active, 'wal_status', wal_status, 'safe_wal_bytes', safe_wal_size)
FROM pg_replication_slots WHERE slot_name='$slotName';
"@
                $slot = if ($slotJson) { $slotJson | ConvertFrom-Json }
                if ($slot.wal_status -ceq 'lost') {
                    throw "Debezium replication slot '$slotName' has wal_status=lost. CDC needs a controlled snapshot rebuild before analytics can continue."
                }
                $lastState = "$lastState; slot=$slotName; active=$($slot.active); wal_status=$($slot.wal_status); safe_wal_bytes=$($slot.safe_wal_bytes)"
                if ($connectorState -eq 'RUNNING' -and $tasks.Count -gt 0 -and
                    -not ($tasks | Where-Object state -ne 'RUNNING') -and
                    $slot.active -eq $true -and $slot.wal_status -in @('reserved', 'extended')) { return }
                if (-not $restartRequested -and ($connectorState -eq 'FAILED' -or $tasks.state -contains 'FAILED')) {
                    Write-Host 'Debezium has failed instances. Restarting only the failed connector or tasks...'
                    try {
                        Invoke-RestMethod "$connectorUrl/restart?includeTasks=true&onlyFailed=true" -Method Post `
                            -ContentType 'application/json' -Body '{}' -UseBasicParsing -TimeoutSec 10 | Out-Null
                        $restartRequested = $true
                    } catch {
                        if (-not $_.Exception.Response -or [int]$_.Exception.Response.StatusCode -ne 409) { throw }
                        $lastState = "$lastState (Connect is rebalancing)"
                    }
                }
            }
            Start-Sleep -Seconds 3
        } until ([datetime]::UtcNow -ge $deadline)
        throw "Debezium $($activeSource.connector_name) is not ready ($lastState). Inspect the Kafka Connect service logs."
    }
    function Wait-ForWarehouse([string]$PaymentStatus) {
        $check = if ($PaymentStatus -eq 'deleted') {
            @"
SELECT count(*) = 5 AND bool_and(operation = 'd')
FROM landing.cdc_state
WHERE topic IN ('$activePrefix.ops.orders', '$activePrefix.ops.order_items', '$activePrefix.ops.payments')
  AND business_key->>'order_id' = '$order';
"@
        } else {
            @"
SELECT count(*) = 5
   AND count(*) FILTER (WHERE topic='olist.ops.payments' AND business_key->>'payment_sequential'='2'
                        AND payload->>'status'='$PaymentStatus') = 1
FROM landing.cdc_current
WHERE topic IN ('olist.ops.orders', 'olist.ops.order_items', 'olist.ops.payments')
  AND business_key->>'order_id' = '$order';
"@
        }
        $deadline = [datetime]::UtcNow.AddMinutes(3)
        do {
            Wait-ForOperationalConnector
            Invoke-Spark
            if ((Invoke-Sql 'warehouse' $check) -ceq 't') { return }
            Start-Sleep -Seconds 2
        } until ([datetime]::UtcNow -ge $deadline)
        $observed = Invoke-Sql 'warehouse' @"
SELECT topic, operation, count(*)
FROM landing.cdc_state
WHERE topic IN ('$activePrefix.ops.orders', '$activePrefix.ops.order_items', '$activePrefix.ops.payments')
  AND business_key->>'order_id' = '$order'
GROUP BY topic, operation
ORDER BY topic, operation;
"@
        $details = if ($observed) { $observed -join '; ' } else { 'no matching rows' }
        try { & ./scripts/diagnose-analytics-cdc.ps1 -OrderId $order }
        catch { Write-Warning 'Could not collect additional CDC diagnostics.' }
        throw "Warehouse did not receive probe state $PaymentStatus (order $order; observed: $details)."
    }
    function Get-DashboardTotals([int]$CardId) {
        $result = Invoke-Metabase 'Post' "/api/card/$CardId/query" @{ignore_cache=$true}
        if ($result.status -ne 'completed' -or $null -eq $result.data) { throw 'Metabase card query failed.' }
        foreach ($row in $result.data.rows) {
            if ($row[0] -ceq $businessDate) {
                return [pscustomobject]@{orders=[decimal]$row[1]; merchandise=[decimal]$row[2]; freight=[decimal]$row[3]; collected=[decimal]$row[4]}
            }
        }
        return [pscustomobject]@{orders=0; merchandise=0; freight=0; collected=0}
    }
    function Assert-Delta($Before, $After, [decimal]$Orders, [decimal]$Merchandise, [decimal]$Freight, [decimal]$Collected) {
        if (($After.orders - $Before.orders) -ne $Orders -or
            ($After.merchandise - $Before.merchandise) -ne $Merchandise -or
            ($After.freight - $Before.freight) -ne $Freight -or
            ($After.collected - $Before.collected) -ne $Collected) {
            throw 'Metabase totals do not match the expected change.'
        }
    }

    function Show-DemoStep([string]$Step, $Totals, [string]$NextAction) {
        Write-Host "`n$Step"
        Write-Host "Dashboard $metabaseUrl/dashboard/$($dashboard.dashboard_id)"
        Write-Host "Daily sales reconciliation | $businessDate (America/Sao_Paulo)"
        Write-Host "Orders $($Totals.orders) | Merchandise BRL $($Totals.merchandise) | Freight BRL $($Totals.freight) | Collected BRL $($Totals.collected)"
        [void](Read-Host "Refresh Metabase, then press Enter to $NextAction")
    }

    function Start-AnalyticsCdc {
        docker @compose up -d --wait --wait-timeout 180 kafka connect
        if (-not $LASTEXITCODE) { return }

        $kafkaId = docker @compose ps --all --quiet kafka
        if (-not $LASTEXITCODE -and $kafkaId) {
            $health = docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}' $kafkaId
            if (-not $LASTEXITCODE -and $health -eq 'unhealthy') {
                Write-Host 'Kafka is unhealthy. Restarting only Kafka, then checking CDC readiness again...'
                docker @compose restart --no-deps kafka
                if (-not $LASTEXITCODE) {
                    docker @compose up -d --wait --wait-timeout 180 kafka connect
                    if (-not $LASTEXITCODE) { return }
                }
            }
            docker inspect --format 'Kafka status={{.State.Status}} OOMKilled={{.State.OOMKilled}} exitCode={{.State.ExitCode}}{{if .State.Health}} health={{.State.Health.Status}}{{range .State.Health.Log}}{{println}}{{.ExitCode}}: {{.Output}}{{end}}{{end}}' $kafkaId
        }
        docker @compose logs --tail 30 kafka
        throw 'Could not start the CDC services. See the Kafka health check and broker logs above.'
    }
    Start-AnalyticsCdc
    Wait-ForOperationalConnector
    docker @compose build dbt
    if ($LASTEXITCODE) { throw 'Could not build the dbt image.' }
    Invoke-Spark
    Invoke-DbtBuild
    $operational = Invoke-Sql 'operational' @'
SELECT json_build_array(count(DISTINCT i.order_id), coalesce(sum(i.price),0), coalesce(sum(i.freight_value),0))
FROM ops.order_items i JOIN ops.orders o USING (order_id)
WHERE o.status NOT IN ('canceled','unavailable');
'@
    $warehouse = Invoke-Sql 'warehouse' @'
SELECT json_build_array(count(DISTINCT i.order_id), coalesce(sum(i.price),0), coalesce(sum(i.freight_value),0))
FROM intermediate.fact_order_items i JOIN intermediate.fact_orders o USING (order_id)
WHERE o.status NOT IN ('canceled','unavailable');
'@
    $sourceValues = $operational | ConvertFrom-Json
    $warehouseValues = $warehouse | ConvertFrom-Json
    if ($sourceValues[0] -le 0 -or $sourceValues[0] -ne $warehouseValues[0] -or
        $sourceValues[1] -ne $warehouseValues[1] -or $sourceValues[2] -ne $warehouseValues[2]) {
        throw 'Operational order-item totals do not reconcile to the warehouse facts.'
    }

    docker @compose up -d metabase
    if ($LASTEXITCODE) { throw 'Could not start Metabase.' }
    $metabaseUrl = 'http://127.0.0.1:7730'
    . ./dashboards/metabase/provision.ps1
    $dashboard = Initialize-Metabase $secrets.METABASE_ADMIN_PASSWORD $secrets.METABASE_READER_PASSWORD
    $businessDate = Invoke-Sql 'operational' "SELECT to_char(now() AT TIME ZONE 'America/Sao_Paulo','YYYY-MM-DD');"
    if ($businessDate -notmatch '^\d{4}-\d{2}-\d{2}$') { throw 'Could not determine the business date.' }
    $baseline = Get-DashboardTotals $dashboard.card_id
    if ($Demo) { Show-DemoStep '1/3 Before the test order' $baseline 'insert the test order' }
    $order = [guid]::NewGuid().ToString('N')
    Invoke-Sql 'operational' @"
BEGIN;
INSERT INTO ops.orders(order_id, customer_id, status, purchased_at, origin)
VALUES ('$order', (SELECT customer_id FROM ops.customers ORDER BY customer_id LIMIT 1),
        'approved', TIMESTAMP '$businessDate 12:00:00' AT TIME ZONE 'America/Sao_Paulo', 'synthetic');
INSERT INTO ops.order_items(order_id, order_item_id, product_id, seller_id, price, freight_value, origin)
SELECT '$order', v.item_id, p.product_id, s.seller_id, v.price, v.freight, 'synthetic'
FROM (VALUES (1, 20.00, 2.00), (2, 30.00, 3.00)) AS v(item_id, price, freight)
CROSS JOIN (SELECT product_id FROM ops.products ORDER BY product_id LIMIT 1) p
CROSS JOIN (SELECT seller_id FROM ops.sellers ORDER BY seller_id LIMIT 1) s;
INSERT INTO ops.payments(order_id, payment_sequential, payment_type, installments, amount, status, event_time, origin)
VALUES ('$order', 1, 'credit_card', 1, 25.00, 'succeeded', clock_timestamp(), 'synthetic'),
       ('$order', 2, 'credit_card', 1, 30.00, 'pending', clock_timestamp(), 'synthetic');
COMMIT;
"@
    $orderCommitted = [datetime]::UtcNow
    $cleanup = $true
    $probeCounts = Invoke-Sql 'operational' @"
SELECT concat_ws('|',
    (SELECT count(*) FROM ops.orders WHERE order_id='$order'),
    (SELECT count(*) FROM ops.order_items WHERE order_id='$order'),
    (SELECT count(*) FROM ops.payments WHERE order_id='$order'));
"@
    if ($probeCounts -cne '1|2|2') { throw "Probe $order did not commit one order, two items, and two payments in PostgreSQL." }
    Wait-ForWarehouse 'pending'
    Invoke-DbtBuild
    $afterInsert = Get-DashboardTotals $dashboard.card_id
    Assert-Delta $baseline $afterInsert 1 50 5 25
    $orderLag = [math]::Round(([datetime]::UtcNow - $orderCommitted).TotalSeconds, 3)
    if ($Demo) { Show-DemoStep "2/3 Test order $order is visible" $afterInsert 'complete the second payment' }

    Invoke-Sql 'operational' "UPDATE ops.payments SET status='succeeded', event_time=clock_timestamp() WHERE order_id='$order' AND payment_sequential=2;"
    $paymentCommitted = [datetime]::UtcNow
    Wait-ForWarehouse 'succeeded'
    Invoke-DbtBuild
    $afterPayment = Get-DashboardTotals $dashboard.card_id
    Assert-Delta $afterInsert $afterPayment 0 0 0 30
    $paymentLag = [math]::Round(([datetime]::UtcNow - $paymentCommitted).TotalSeconds, 3)
    if ($Demo) { Show-DemoStep '3/3 Second payment succeeded' $afterPayment 'remove the test order and verify cleanup' }

    $delete = "BEGIN; DELETE FROM ops.payments WHERE order_id='$order'; DELETE FROM ops.order_items WHERE order_id='$order'; DELETE FROM ops.orders WHERE order_id='$order'; COMMIT;"
    Invoke-Sql 'operational' $delete
    Wait-ForWarehouse 'deleted'
    Invoke-DbtBuild
    Assert-Delta $baseline (Get-DashboardTotals $dashboard.card_id) 0 0 0 0
    $cleanup = $false

    [ordered]@{
        phase=4; result='PASS'; verified_utc=[datetime]::UtcNow.ToString('o')
        phase3_query_id=$script:analyticsSparkQueryId; cdc_topic_prefix=$activePrefix
        dashboard_url="$metabaseUrl/dashboard/$($dashboard.dashboard_id)"
        order_id=$order; business_date=$businessDate
        operational_reconciliation=@{orders_with_items=$sourceValues[0]; merchandise_brl=$sourceValues[1]; freight_brl=$sourceValues[2]}
        order_to_dashboard_seconds=$orderLag; payment_to_dashboard_seconds=$paymentLag
    } | ConvertTo-Json -Depth 4 | Set-Content -Encoding UTF8 logs/phase4-analytics.json
    Write-Host "PASS: dbt reconciliation and Metabase CDC analytics verified. $metabaseUrl/dashboard/$($dashboard.dashboard_id)"
} finally {
    if ($cleanup) {
        try {
            Invoke-Sql 'operational' "BEGIN; DELETE FROM ops.payments WHERE order_id='$order'; DELETE FROM ops.order_items WHERE order_id='$order'; DELETE FROM ops.orders WHERE order_id='$order'; COMMIT;"
            Write-Warning 'The test order was removed. A Spark and dbt refresh will clear its dashboard values.'
        } catch { Write-Warning "Could not remove analytics probe $order." }
    }
    if ($savedEnvironment) {
        foreach ($name in $savedEnvironment.Keys) {
            [Environment]::SetEnvironmentVariable($name, $savedEnvironment[$name], 'Process')
        }
    }
    Pop-Location
}

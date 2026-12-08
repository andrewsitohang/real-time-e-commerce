param([Parameter(Mandatory=$true)][guid]$Batch, [datetime]$Cutoff = '2018-09-01')
$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $compose = @('compose','-f','compose.yaml','-f','compose.ingestion.yaml')
    function Job([string[]]$JobArgs) {
        docker @compose run --rm -T ingestion @JobArgs
        if ($LASTEXITCODE) { throw "Ingestion job failed ($($JobArgs[0]))" }
    }
    function Snapshot {
        $q = @'
SELECT jsonb_build_array(
 (SELECT count(*) FROM ops.orders),(SELECT count(*) FROM ops.order_items),
 (SELECT count(*) FROM ops.payments),(SELECT sum(amount) FROM ops.payments),
 (SELECT sum(price+freight_value) FROM ops.order_items),(SELECT count(*) FROM ops.refunds),
 (SELECT count(*) FROM ops.inventory_movements),(SELECT sum(on_hand) FROM ops.inventory));
'@
        $value = docker compose exec -T postgres psql -XAt -U platform_admin -d operational -c $q
        if ($LASTEXITCODE -or -not $value) { throw 'Snapshot failed' }
        return $value
    }
    $date = $Cutoff.ToString('yyyy-MM-dd')
    foreach ($pass in 1,2) {
        Job @('load','--batch',"$Batch",'--cutoff',$date)
        Job @('replay','--batch',"$Batch",'--cutoff',$date,'--rate','100')
        Job @('simulate','--run','phase2-acceptance','--count','10','--rate','100')
        Job @('audit','--batch',"$Batch",'--cutoff',$date)
        $current = Snapshot
        if ($pass -eq 1) { $first = $current }
        elseif ($current -ne $first) { throw 'Duplicate ingestion changed counts or totals' }
    }
    docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U platform_admin -d operational -f /project/tests/ingestion.sql
    if ($LASTEXITCODE) { throw 'Database reconciliation failed' }
    New-Item -ItemType Directory -Force logs | Out-Null
    [ordered]@{phase=2; result='PASS'; batch="$Batch"; verified_utc=[DateTime]::UtcNow.ToString('o'); totals=$first} |
        ConvertTo-Json | Set-Content -Encoding UTF8 logs/phase2-ingestion.json
    Write-Host 'PASS: Phase 2 ingestion checks.'
} finally { Pop-Location }

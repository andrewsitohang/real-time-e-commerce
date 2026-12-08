$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($db in 'operational','warehouse') {
        docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U platform_admin -d $db -f "/project/tests/$db.sql"
        if ($LASTEXITCODE) { throw "Acceptance test failed in $db" }
    }
    Write-Host 'PASS: Phase 1 database acceptance checks.'
} finally { Pop-Location }

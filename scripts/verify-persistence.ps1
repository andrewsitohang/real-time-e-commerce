$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    function Get-MigrationRecord($database) {
        $query = "SELECT sha256 || ' ' || applied_at::text FROM public.schema_migrations WHERE name='001_foundation.sql'"
        $row = docker compose exec -T postgres psql -XAt -v ON_ERROR_STOP=1 -U platform_admin -d $database -c $query
        if ($LASTEXITCODE -ne 0 -or -not $row) { throw "Missing migration record in $database" }
        return $row
    }

    $before = @{}
    foreach ($database in 'operational','warehouse') {
        $before[$database] = Get-MigrationRecord $database
    }
    docker compose up -d --no-deps --force-recreate --wait --wait-timeout 150 postgres
    if ($LASTEXITCODE -ne 0) { throw 'PostgreSQL recreation failed' }
    & (Join-Path $PSScriptRoot 'setup.ps1')
    foreach ($database in 'operational','warehouse') {
        if ((Get-MigrationRecord $database) -ne $before[$database]) {
            throw "Migration history changed in $database"
        }
    }
    & (Join-Path $PSScriptRoot 'verify.ps1')
    $receipt = [ordered]@{
        phase = 1
        result = 'PASS'
        verified_utc = [DateTime]::UtcNow.ToString('o')
        migrations_preserved = $before
    }
    New-Item -ItemType Directory -Force -Path logs | Out-Null
    $receipt | ConvertTo-Json | Set-Content -Encoding UTF8 logs/phase1-persistence.json
    Write-Host 'PASS: Phase 1 persistence and database checks.'
} finally { Pop-Location }

$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    & ./scripts/setup.ps1
    if (-not (Select-String -Quiet -Path .env -Pattern '^MSSQL_SA_PASSWORD=.+')) {
        if (Select-String -Quiet -Path .env -Pattern '^MSSQL_SA_PASSWORD=') { throw 'Fill the existing blank MSSQL_SA_PASSWORD in .env' }
        $bytes = New-Object byte[] 32
        $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
        try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
        Add-Content -Encoding ASCII -LiteralPath .env -Value ("`nMSSQL_SA_PASSWORD=Aa1!" + [Convert]::ToBase64String($bytes))
    }
    $compose = @('compose','-f','compose.yaml','-f','compose.ingestion.yaml')
    docker @compose up -d --wait --wait-timeout 240 sqlserver
    if ($LASTEXITCODE) { throw 'SQL Server startup failed' }
    docker @compose exec -T sqlserver sh -c 'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -i /stage-sql/001_staging.sql'
    if ($LASTEXITCODE) { throw 'Staging migration failed' }
    docker @compose build ingestion
    if ($LASTEXITCODE) { throw 'Python ingestion image build failed' }
} finally { Pop-Location }

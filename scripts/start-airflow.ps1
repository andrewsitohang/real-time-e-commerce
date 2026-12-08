$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($file in '.env', '.env.cdc', '.env.streaming', '.env.analytics') {
        if (-not (Test-Path -LiteralPath $file)) {
            throw "Missing $file. Complete the CDC, streaming and analytics verification first."
        }
    }
    $compose = @('compose', '--env-file', '.env', '--env-file', '.env.cdc',
        '--env-file', '.env.streaming', '--env-file', '.env.analytics',
        '-f', 'compose.yaml', '-f', 'compose.cdc.yaml', '-f', 'compose.streaming.yaml',
        '-f', 'compose.analytics.yaml', '-f', 'compose.airflow.yaml')
    docker @compose build airflow
    if ($LASTEXITCODE) { throw 'Could not build the Airflow image.' }
    docker @compose run --rm --no-deps airflow-volume-init
    if ($LASTEXITCODE) { throw 'Could not prepare the Spark volumes for Airflow.' }
    docker @compose up -d --wait --wait-timeout 180 airflow metabase
    if ($LASTEXITCODE) { throw 'Could not start Airflow and the analytics services.' }
    Write-Host 'Airflow is available at http://127.0.0.1:18080. Sign in as admin.'
} finally {
    Pop-Location
}

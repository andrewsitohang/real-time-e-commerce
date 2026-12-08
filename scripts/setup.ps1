$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if (-not (Test-Path -LiteralPath '.env')) {
        $bytes = New-Object byte[] 32
        $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
        try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
        $password = [Convert]::ToBase64String($bytes)
        $config = (Get-Content -Raw .env.example).Replace('POSTGRES_PASSWORD=', "POSTGRES_PASSWORD=$password")
        # CreateNew protects an existing configuration during concurrent starts.
        $stream = [IO.File]::Open((Join-Path (Get-Location) '.env'), 'CreateNew', 'Write', 'None')
        try {
            $encoded = [Text.Encoding]::ASCII.GetBytes($config)
            $stream.Write($encoded, 0, $encoded.Length)
        } finally { $stream.Dispose() }
    }
    docker compose up -d --wait --wait-timeout 150 postgres
    if ($LASTEXITCODE) { throw 'PostgreSQL startup failed. Inspect docker compose logs postgres.' }
    function Invoke-Sql($database, $sql) {
        $sql | docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U platform_admin -d $database
        if ($LASTEXITCODE) { throw "SQL failed in $database" }
    }
    Invoke-Sql 'operational' @'
SELECT pg_advisory_lock(708213);
SELECT 'CREATE DATABASE warehouse' WHERE NOT EXISTS
    (SELECT FROM pg_database WHERE datname = 'warehouse')
\gexec
'@
    foreach ($database in 'operational','warehouse') {
        foreach ($file in (Get-ChildItem "sql/$database/*.sql" | Sort-Object Name)) {
            if ($file.Name -notmatch '^\d{3}_[a-z_]+\.sql$') { throw "Invalid migration name $file" }
            $name = $file.Name
            $hash = (Get-FileHash $file.FullName -Algorithm SHA256).Hash
            Invoke-Sql $database @"
BEGIN;
SELECT pg_advisory_xact_lock(708214);
CREATE TABLE IF NOT EXISTS public.schema_migrations (
    name text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now()
);
SELECT EXISTS(SELECT FROM public.schema_migrations WHERE name='$name') AS applied \gset
\if :applied
    SELECT 1 / count(*) FROM public.schema_migrations WHERE name='$name' AND sha256='$hash';
\else
    \i /project/sql/$database/$name
    INSERT INTO public.schema_migrations(name,sha256) VALUES ('$name','$hash');
\endif
COMMIT;
"@
        }
    }
    Write-Host 'Foundation migrations applied. Run scripts/verify.ps1.'
} finally { Pop-Location }

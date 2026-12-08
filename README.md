# Real-Time E-Commerce Data Platform

A local data engineering portfolio project built around Brazilian marketplace orders. The business questions are how much merchandise sold, how split payments affect reconciliation, and whether a seller has enough stock for the next order. Phase 1 establishes the database contracts for answering these questions. No cloud account or dataset download is required to run it.

**Phases 1–3 passed host acceptance on 4 December 2026.** Both PostgreSQL databases retained their migration records across container recreation. The [Phase 2 ingestion runbook](docs/phase2.md) verifies the completed SSIS batch, historical load, replay and simulator. Phase 3 covers [PostgreSQL CDC to Kafka](docs/phase3-cdc.md) and [Spark streaming to the warehouse](docs/phase3-streaming.md). The [Phase 4 analytics runbook](docs/phase4-analytics.md) covers dbt and Metabase acceptance.

## Start on Windows

Use PowerShell in the repository root and Docker Desktop in Linux container mode. Allow the initial public image download. Hardware estimates for this phase are 2 cores, 8 GB host RAM and 10 GB free disk. For later phases aim for 4+ cores, 16 GB and 40 GB disk, with SQL Server staging shut down between loads. Docker Desktop is free for personal use. The later Windows SSIS module targets Visual Studio Community and SQL Server Developer for individual development and testing.

```powershell
docker version
docker compose version
.\scripts\setup.ps1
.\scripts\verify.ps1
docker compose ps
```

Expect a server section from docker version, a healthy postgres service and `PASS: Phase 1 database acceptance checks.` Setup generates an ignored .env with a random password on first use. To customize it first, copy .env.example to .env, supply a strong local password and choose a free host port. A blank password prevents startup. Default host connection for DBeaver is 127.0.0.1:55432, user platform_admin, database operational or warehouse. Compose clients later use postgres:5432.

## Verify persistence and repeatability

Run after the first successful setup. The sequence temporarily stops this project's container. It keeps the named volume and compares the original migration timestamp across recreation. Each setup also verifies the checksum of every applied migration. Add future changes as new numbered migrations.

```powershell
$query = "SELECT applied_at FROM public.schema_migrations WHERE name='001_foundation.sql'"
$before = docker compose exec -T postgres psql -XAt -U platform_admin -d operational -c $query
if ($LASTEXITCODE -or -not $before) { throw 'Missing original migration' }
docker compose down
if ($LASTEXITCODE) { throw 'Could not stop project' }
.\scripts\setup.ps1
$after = docker compose exec -T postgres psql -XAt -U platform_admin -d operational -c $query
if ($LASTEXITCODE -or $before -ne $after) { throw 'Migration history changed' }
.\scripts\verify.ps1
```

The live tests insert a two-line order settled with two payments, reconcile BRL 33 in item and freight charges, exercise the refund and movement relationships, and check rejection of duplicate orders, orphaning deletes, mislabeled inventory and negative balances. Test fixtures roll back. The warehouse check requires all four namespaces and its migration record. These tests exercise Phase 1 database behavior. The seven downstream scenarios depend on later milestones.

For checks without a running daemon, use the Docker CLI with Compose and Python 3.9+. The first command validates configuration without printing resolved secrets. If .env does not exist, run setup once or supply a temporary POSTGRES_PASSWORD environment variable.

```powershell
docker compose config --quiet
python -m unittest discover -s tests -p "test_*.py" -v
```

## Repository map

| Path | Purpose |
|---|---|
| compose.yaml | PostgreSQL 16, health check, logical WAL, resource cap, loopback port, persistent volume |
| .env.example, .gitignore, .gitattributes | Local settings template, excluded data/secrets, stable migration line endings |
| scripts/setup.ps1 | Start service, create warehouse, apply ordered transactional migrations with checksum and advisory lock |
| scripts/verify.ps1 | Run both live acceptance suites with SQL errors propagated |
| sql/operational/001_foundation.sql | Nine business tables, natural keys, domain checks and foreign keys |
| sql/warehouse/001_foundation.sql | landing, staging, intermediate and marts namespaces |
| tests/operational.sql, tests/warehouse.sql | Live database acceptance tests |
| tests/test_foundation.py | Offline Compose and migration contract tests |
| docs/design.md | Final architecture diagram, ERD, dependency matrix and milestone gates |
| docs/mapping.md | Six source-file mappings, field dictionary and time/provenance assumptions |

See [architecture and phase gates](docs/design.md) and [source-to-target mapping](docs/mapping.md).

## Troubleshooting

| Symptom | Action |
|---|---|
| Docker named-pipe access denied | Open Docker Desktop under your Windows login, select Linux containers and run docker version in that user's PowerShell. If it works there, run setup from that shell. A restricted agent can lack engine access even when Desktop is running. |
| Port already allocated | Change PG_HOST_PORT in .env, then run setup again. |
| Image pull fails or startup times out | Check engine status, image registry access, available disk and docker compose logs postgres. Rerun setup. |
| Password rejected after editing .env | The image initializes credentials only on a new volume. Restore the original .env password or intentionally rotate the role password using psql and update .env to match. |
| Migration reports division by zero | An applied filename has different bytes. Restore its original content and LF line endings, then add the change as the next migration. |
| A migration fails midway | Its transaction rolls back. Earlier versions remain recorded. Correct the unapplied migration and rerun setup. |
| SQL scripts inaccessible | Open the project from a directory shared with Docker Desktop and rerun setup. |
| Services stopped | Run setup to recreate containers and reuse pgdata. Avoid down -v unless intentionally discarding the entire database. |

## Portfolio evidence

For a Phase 1 demonstration, capture the healthy service, the verification result and the ERD. Record the image digest, hardware and date with any later throughput or latency measurements. The seven end-to-end scenarios enter the portfolio only after ingestion, streaming and analytics can run together. Local Git history can be published to a personal GitHub repository after review. Credentials and dataset exports are excluded.

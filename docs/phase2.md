# Phase 2 — Historical ingestion and simulated transactions

Phase 1 passed on the host at 2026-12-04 03:00:22 UTC. Phase 2 uses a separate Compose override so the foundation still starts with one service. SQL Server 2022 Developer stores SSIS staging on a named volume. A disposable Python container reads a completed batch, validates typed fields, and writes PostgreSQL. The SQL Server 2022 image uses Microsoft's rolling 2022 tag. Record its digest at acceptance for reproducibility. The stack is for individual development/testing. The staging and PostgreSQL bootstrap accounts are reused for this local phase. Limit access to the workstation and use dedicated service roles before sharing a deployment.

## Files and prerequisites

| Path | Contents |
|---|---|
| compose.ingestion.yaml | SQL Server Developer, loopback port 51433, 3 GB cap, health check and ingestion job |
| scripts/setup-ingestion.ps1 | Starts services, initializes staging and builds the worker |
| sql/sqlserver/001_staging.sql | Staging database, six raw tables, batch and reject logs |
| ssis/OlistStaging/README.md | Visual Studio package creation, connection managers, error outputs and logging |
| services/ingestion/ | Dockerfile, requirements.txt, contract.py, history.py, simulator.py and run.py |
| scripts/verify-ingestion.ps1 | Runs baseline, replay and simulator twice, compares totals, writes acceptance receipt |
| tests/ingestion.sql, tests/test_ingestion.py | Live reconciliation and offline field conversion tests |

Use x86-64 Linux containers with at least 4 GB available to Docker for this phase. Docker builds the Python 3.11 worker with Faker, psycopg, pymssql and timezone data. No host ODBC installation is needed for the Python worker. SSIS uses Windows and an OLE DB driver. Original source files stay on the workstation.

## Run on Windows

In PowerShell from the project directory:

```powershell
python scripts/fetch-olist.py
.\scripts\setup-ingestion.ps1
```

This starts the free SQL Server Developer image with its developer EULA accepted. Setup creates MSSQL_SA_PASSWORD in the ignored .env. Configure MSSQL_HOST_PORT if 51433 is occupied. Changing the password string after database initialization also requires rotating the SQL login. Follow [the package guide](../ssis/OlistStaging/README.md) to import all six files and copy the ready batch_id.

```powershell
$batch = Read-Host 'Ready SSIS batch GUID'
.\scripts\verify-ingestion.ps1 -Batch $batch
```

From Git Bash, invoke the same scripts through Windows PowerShell:

```bash
python scripts/fetch-olist.py
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ./scripts/setup-ingestion.ps1
# After running SSIS, paste its ready GUID at the prompt
read -rp 'Ready batch GUID: ' batch
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ./scripts/verify-ingestion.ps1 -Batch "$batch"
```

If Kaggle requires browser sign-in on your network, download the archive using the dataset page and run `python scripts/fetch-olist.py --zip "path/to/archive.zip"`. This imports the six required CSVs into a fresh data/raw/olist directory after checking their headers.

Default split is 1 September 2018 in America/Sao_Paulo. Earlier orders populate the baseline. Later orders replay in purchase-time order, one atomic transaction per order with all items and tenders. Change -Cutoff for a smaller test extract with rows on both sides. The replay retains original lifecycle timestamps and final historical status. It simulates arrival of complete orders. It does not reconstruct undocumented payment event times.

For a slower demo or to run a single job:

```powershell
$compose = @('compose','-f','compose.yaml','-f','compose.ingestion.yaml')
docker @compose run --rm ingestion load --batch $batch
docker @compose run --rm ingestion replay --batch $batch --rate 2
docker @compose run --rm ingestion simulate --run portfolio-demo --rate 1 --count 20
```

Rate limits committed order transactions per second. One order may generate multiple CDC changes. Baseline uses set-based writes, replay uses indexed temporary tables. Business keys deduplicate retries. The loader rejects conflicting existing payloads and foreign-key violations. Appending new records to a published batch is outside the staging contract. Use a new batch for corrected extracts. SQL Server rows retain their original source values for diagnosis.

Synthetic run IDs seed stable keys, Faker cities and BRL prices. Each run seeds 20 units for one seller/product pair. Every fifth attempt starting at index zero declines. Every seventh order ending its cycle with a successful payment is refunded and stock released. Every tenth attempt adds eight units. A guarded update prevents negative stock. Purchase, payment status, optional refund and movements share a transaction. Reusing the run ID and count performs no extra business writes. A new run ID creates independent demo activity.

## Acceptance and recovery

Expected final line is PASS: Phase 2 ingestion checks. The runner checks each distinct typed staging row against its operational counterpart, both purchase-date partitions, idempotent counts and financial totals, synthetic stock and payment/refund integrity. The audit prints actual row counts. The receipt is logs/phase2-ingestion.json. Run a dedicated acceptance session without concurrent simulation while comparing totals.

A stopped worker can be rerun with the same batch, cutoff and run ID. Missing drivers or incorrect server certificates appear in SSIS connection tests. SQL Server startup may take several minutes on first pull. Inspect docker compose -f compose.yaml -f compose.ingestion.yaml logs sqlserver. For a conflicting duplicate, group the named stg table by its natural key within the batch, compare raw rows and rerun SSIS with corrected inputs. An unrecognized source timestamp or bad currency value logs the raw row_id in stg.rejects and aborts the load.

Offline checks: python -m unittest discover -s tests -v. The Docker and SSIS integration checks require live services and the Olist files.

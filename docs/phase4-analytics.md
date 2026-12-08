# Phase 4 analytics

Run from Windows PowerShell in the project directory after Spark streaming acceptance. Stop any continuous Spark process and pause other order simulators during acceptance so changes can be attributed to the test order.

```powershell
.\scripts\verify-analytics.ps1
```

The script refreshes Kafka landing with Spark, runs `dbt build`, reconciles operational and warehouse item totals, and provisions the **Olist Marketplace Analytics** dashboard. Metabase uses PostgreSQL for its application database and a separate read-only warehouse role. Open [Metabase](http://127.0.0.1:7730) after startup. The local admin is `admin@olist.local` and its generated password is the `METABASE_ADMIN_PASSWORD` entry in the ignored `.env.analytics` file.

Daily sales group orders by purchase date in `America/Sao_Paulo`. Merchandise and freight exclude canceled and unavailable orders. Historical recorded tenders, successful synthetic collections, and refunds are shown independently by purchase date. Payment success rate uses synthetic attempts with a terminal status. The per-minute model exposes separate purchase-time and operational processing-time series in UTC.

The acceptance script adds one temporary order with two items and split payments. It checks the actual Metabase question before the order, after insertion, and after a pending payment succeeds. The receipt records elapsed seconds from each PostgreSQL commit through Spark and dbt refresh to a matching dashboard query. The script removes the test order and confirms that the dashboard returns to its starting totals.

Expected last line: `PASS: dbt reconciliation and Metabase CDC analytics verified.` Evidence and the dashboard URL are written to `logs/phase4-analytics.json`.

## Airflow analytics refresh

After Phase 4 passes, run `./scripts/start-airflow.ps1` from PowerShell. This adds a local Airflow instance to the Docker Compose project with its own persistent metadata and task logs. The existing Kafka topics, PostgreSQL warehouse and Spark checkpoints are reused.

1. Open [Airflow](http://127.0.0.1:18080) and sign in as `admin`. Read the generated password locally with `docker exec olist-platform-airflow-1 cat /opt/airflow/state/simple_auth_manager_passwords.json.generated`.
2. Open `olist_analytics_refresh`, click **Trigger**, then use **Graph** or **Grid** to open the log for each task.
3. After the run succeeds, refresh the Metabase dashboard to see the latest data. With no new source events, a successful refresh keeps the same totals.

| Task | Expected result |
|---|---|
| `refresh_spark` | The active Debezium connector is running and Spark processes the available Kafka offsets. |
| `build_dbt` | The dbt models build and their data tests pass. |
| `validate_warehouse` | Daily order counts, merchandise, freight and collections reconcile with the warehouse detail. |

Run Airflow, continuous Spark and `verify-analytics.ps1` at separate times when they would use the same Spark checkpoint. The DAG runs on demand and processes existing events. To create a temporary order and inspect the dashboard at each stage, use the separate `./scripts/verify-analytics.ps1 -Demo` workflow.

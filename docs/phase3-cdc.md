# Phase 3 PostgreSQL change capture

From Windows PowerShell in the project directory, with Docker Desktop running in Linux container mode:

```powershell
.\scripts\verify-cdc.ps1
```

The script reads the Phase 2 receipt, provisions a PostgreSQL replication role and the `olist_ops` publication, and starts Apache Kafka 4.1.0 in KRaft mode with Debezium 3.3.2.Final. The replication role can read the nine published `ops` tables. The connector uses `pgoutput` and the persistent logical slot `olist_ops`. Connect REST is on `127.0.0.1:18083`, and the broker is reachable by Compose clients at `kafka:9092`. Kafka records and Connect offsets persist in the `kafka_data` named volume. The generated role credential is stored in ignored `.env.cdc`.

The script reads a snapshot event from `olist.ops.customers`, commits an insert, update and delete for one synthetic customer, then consumes from the offset captured before the insert. It checks the key, envelope, operation order, PostgreSQL transaction ID, WAL position and a tombstone after the delete. The test row is deleted from PostgreSQL by the probe's last transaction.

The expected last line is `PASS: PostgreSQL snapshot and WAL events observed in Kafka.`. The receipt at `logs/phase3-cdc.json` records the topic and probe offsets. Continue with the [Spark streaming runbook](phase3-streaming.md).

If startup fails after the script creates the local credential, check the services without printing the resolved Compose configuration:

```powershell
docker compose --env-file .env --env-file .env.cdc -f compose.yaml -f compose.cdc.yaml ps
docker compose --env-file .env --env-file .env.cdc -f compose.yaml -f compose.cdc.yaml logs --tail 100 kafka connect
```

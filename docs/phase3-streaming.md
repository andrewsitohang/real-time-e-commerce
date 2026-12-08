# Phase 3 Spark Structured Streaming

After the [CDC acceptance](phase3-cdc.md) passes, run in Windows PowerShell from the project directory:

```powershell
.\scripts\verify-streaming.ps1
```

The first run builds the Spark 3.5.8, Python 3.11 and Java 17 image and downloads the matching Scala 2.12 Kafka integration from Maven Central. The script uses the existing Kafka broker, operational PostgreSQL and warehouse databases. The warehouse writer has its own generated credential. Initial consumption starts at the earliest retained Kafka offset for each of the nine business topics.

| Warehouse object | Contents |
|---|---|
| `bronze.kafka_records` | Original key and envelope bytes, including null Kafka values, keyed by topic, partition and offset |
| `quarantine.kafka_records` | Validation reason and a reference to the raw record |
| `landing.cdc_state` | Latest snapshot or mutation per topic and business key, including the last delete offset |
| `landing.cdc_current` | Visible rows with their JSON payload and source position |

Chunks write raw records, quarantine references and current state in one PostgreSQL transaction. Reprocessing the same offset leaves bronze unchanged. Older changes cannot replace newer state, including deleted keys. This ordering assumes the single-partition business topics configured for Phase 3. Incoming payloads retain Debezium's encodings, including decimal values.

The acceptance script starts three Spark runs using the same checkpoint volume. It checks an inserted customer, the update after restart, one malformed Kafka record in quarantine, and the delete plus tombstone. It checks the same Spark query ID and a distinct run ID for each restart. A successful run writes `logs/phase3-streaming.json`.

For continuous consumption after verification, start the same job with a five-second micro-batch trigger:

```powershell
docker compose --env-file .env --env-file .env.cdc --env-file .env.streaming -f compose.yaml -f compose.cdc.yaml -f compose.streaming.yaml run --rm --no-deps -T -e STREAM_MODE=continuous spark
```

Use one Spark process per checkpoint. Stop the continuous run before a new acceptance run.

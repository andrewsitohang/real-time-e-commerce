# Recover a lost CDC replication slot

This procedure starts a new Debezium snapshot after PostgreSQL reports `wal_status=lost` for the selected CDC slot. Pause any order simulators and stop continuous Spark jobs before starting. PostgreSQL, Kafka and Connect original volumes, topics and offsets remain available. The expired WAL gap cannot be replayed from the lost slot.

From the project directory in Windows PowerShell with Docker Desktop running:

```powershell
.\scripts\recover-cdc.ps1
```

The script stops the obsolete connector and starts `olist-operations-recovery-01`, using slot `olist_ops_recovery_01` and Kafka topics under `olist_recovery_01.ops.*`. Spark writes these events through a new checkpoint. Reruns reuse the new generation and its offsets. If that generation also has a lost slot, run with the next unused generation, such as `-Generation 2`. Setup applies the WAL limit change when recreating PostgreSQL with its existing volume. The recovery preflight checks free space on that volume before taking a snapshot.

The warehouse source switches only after all nine business tables match by business-key fingerprint and counts, sales, freight, payment and refund totals match, and a new insert and delete reach the candidate pipeline. It also checks that the heartbeat row advances and the slot acknowledges a new WAL position. The heartbeat topic stays outside the Spark business subscription. dbt keeps its existing logical table names. The receipt is saved in `logs/phase3-cdc-recovery.json` and in the warehouse source record.

After the recovery prints `PASS: CDC recovered`, refresh dbt and verify the live dashboard changes:

```powershell
.\scripts\verify-analytics.ps1
```

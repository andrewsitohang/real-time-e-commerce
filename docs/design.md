# Architecture and milestone contracts

```mermaid
flowchart TD
  CSV[Olist CSV] --> SSIS[Windows SSIS] --> STG[SQL Server Developer staging]
  STG --> LOAD[Python historical loader] --> OPS[(PostgreSQL operational)]
  SIM[Python replay and Faker] --> OPS
  OPS --> CDC[Debezium / Kafka Connect] --> K[Kafka topics] --> SP[Spark Structured Streaming]
  SP --> B[Append-only bronze]
  SP --> Q[Quarantine]
  SP --> WH[(Warehouse landing)]
  WH --> DBT[dbt Core] --> MART[Warehouse marts]
  MART --> MB[Metabase OSS]
  MART --> EX[Manual snapshot export] --> DB[Databricks Free Edition / Delta]
```

```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : places
    ORDERS ||--o{ ORDER_ITEMS : contains
    ORDERS ||--o{ PAYMENTS : receives
    PAYMENTS ||--o{ REFUNDS : credits
    SELLERS ||--o{ ORDER_ITEMS : sells
    PRODUCTS ||--o{ ORDER_ITEMS : identifies
    SELLERS ||--o{ INVENTORY : holds
    PRODUCTS ||--o{ INVENTORY : stocks
    INVENTORY ||--o{ INVENTORY_MOVEMENTS : records
    ORDERS o|--o{ INVENTORY_MOVEMENTS : causes
```

One PostgreSQL instance saves memory. Separate databases isolate operational migrations and analytical objects. Phase 1 uses a local bootstrap admin. Before onboarding services, introduce separate writer, replication, transformation, and dashboard read-only roles. Publish only ops tables. A single local instance and named volume offer persistence across container recreation, with no high availability or off-host backup.

## Planned increments

| Phase | Planned paths (created when needed) | Acceptance evidence |
|---|---|---|
| 2 | ssis/OlistStaging/, sql/sqlserver/, services/loader/, services/simulator/, tests/ingestion/ | SSIS package log, rejected rows, per-file counts and totals, repeat load with zero extra rows, atomic stock decrement and refund bounds |
| 3 | infra/connect/, streaming/, tests/streaming/ | Observe snapshot and WAL changes including deletes. Preserve key, envelope, topic, partition and offset. Restart with persistent checkpoint, verify stable business keys and quarantine malformed input. |
| 4 | analytics/dbt/, dashboards/metabase/, tests/analytics/ | Run dbt build, test fact grains, validate dashboard query values before and after a new order and payment status change. Measure event-to-mart lag including dbt refresh. |
| 5 | databricks/notebooks/, scripts/export/, docs/demo/ | Manually upload a small snapshot, demonstrate managed Delta bronze/silver/gold and SQL queries, record results and screenshots on Free Edition. |

The historical loader and replay must use disjoint order manifests. Bulk-load a baseline and reserve a dated slice for paced replay so INSERT events are observable. Both paths use original IDs. A repeated command must be recognized inside the same transaction as its business effects. Seed synthetic opening balances before simulating stock deductions. Historical loading must not fabricate stock history.

The streaming design assumes at-least-once input. Preserve raw envelopes and tombstones for forensic replay. Keep topic/partition/offset identity and durable checkpoints. Phase 3 must prove ordered, idempotent application of updates and deletes before publishing results. The 4 GB logical-slot retention cap bounds WAL exposure at checkpoint time. A Debezium heartbeat updates one row in the operational database so the slot can acknowledge WAL even when most writes are in the warehouse database. A long outage can still invalidate the slot and require a controlled snapshot rebuild.

Warehouse dimensions will be dim_customer (customer_id with repeat-customer attribute), dim_product, dim_seller and dim_date. Facts retain separate grains for orders, items, payments and inventory movements. Sum item prices for merchandise revenue, keep freight separate, report refunds separately, and document cancellation exclusions. Aggregate payment and item facts independently to order grain before joining. mart_daily_sales and mart_order_fulfillment serve demand and delivery analysis. mart_payment_performance uses synthetic attempts for success rates and reports historical recorded tenders separately. mart_inventory_health uses seller/product balance and movement history. Publish both event-time and processing-time views for orders per minute.

## Dependency decisions

| Component | Compatibility or restriction |
|---|---|
| PostgreSQL / Docker | Phase 1 pins postgres:16.11-bookworm. Use Linux engine and Compose supporting up --wait. Ports bind only to loopback. Refresh the image through a tested maintenance change. |
| SQL Server / SSIS | Phase 2 targets the 2022 Developer Linux image on x86-64, plus Visual Studio Community 2022 and the Integration Services Projects extension on Windows. Select SQL Server 2022 package target and matching 64-bit OLE DB driver. Development and testing only. |
| Python | Phase 2 target Python 3.11 in a container, including Faker. Host Python is optional for Phase 1. |
| Kafka / Debezium | Plan one KRaft broker, one Connect worker, PostgreSQL pgoutput and a dedicated publication/slot. Pin the Debezium release and its tested Kafka version together in Phase 3. |
| Spark | Candidate Spark 3.5.8, Scala 2.12 distribution, Java 17, Python 3.11 and matching spark-sql-kafka-0-10_2.12:3.5.8. Resolve and smoke-test the full dependency set in Phase 3. |
| dbt / Metabase | Self-hosted dbt Core and dbt-postgres in a separate environment. Use Metabase Open Source with a persistent application database. Pin releases and test PG16 connectivity in Phase 4. |
| Databricks / Delta | Optional noncommercial Free Edition workspace only. Small manual uploads and serverless quotas apply. No private networking or classic compute. Use the managed runtime's Delta version and check individual notebook operations in the workspace. |

References: [Docker personal licensing](https://docs.docker.com/subscription-billing/desktop-license/), [SQL Server container setup](https://learn.microsoft.com/sql/linux/quickstart-install-connect-docker), [VS Community](https://visualstudio.microsoft.com/vs/community/), [SSIS extension](https://learn.microsoft.com/en-us/visualstudio/releases/2022/port-migrate-and-upgrade-visual-studio-projects), [Debezium support matrix](https://debezium.io/databases/), [Spark Kafka artifact](https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html), [Databricks limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), [manual upload](https://docs.databricks.com/aws/en/ingestion/create-or-modify-table).

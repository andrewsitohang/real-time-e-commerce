import base64
import json
import os
import re
from itertools import islice
from functools import partial


KEYS = {
    "customers": ("customer_id",),
    "sellers": ("seller_id",),
    "products": ("product_id",),
    "orders": ("order_id",),
    "order_items": ("order_id", "order_item_id"),
    "payments": ("order_id", "payment_sequential"),
    "refunds": ("refund_id",),
    "inventory": ("seller_id", "product_id"),
    "inventory_movements": ("movement_id",),
}
ID_PATTERN = re.compile(r"[0-9a-f]{32}")
UUID_PATTERN = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def json_object(raw):
    value = json.loads(raw.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    try:
        encoded = json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, UnicodeError) as error:
        raise ValueError("JSON value cannot be stored as jsonb") from error
    # jsonb cannot store NUL. Exclude escaped backslashes from the check.
    if re.search(rb'(?<!\\)(?:\\\\)*\\u0000', encoded):
        raise ValueError("JSON contains a NUL character")
    return value


def valid_key(field, value):
    if field in ("order_item_id", "payment_sequential"):
        return type(value) is int and 0 < value <= 2147483647
    pattern = UUID_PATTERN if field in ("refund_id", "movement_id") else ID_PATTERN
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def parse_record(topic, partition, raw_key, raw_value, topic_prefix="olist"):
    family = f"{topic_prefix}.ops."
    table = topic.removeprefix(family)
    if table not in KEYS or topic != family + table:
        raise ValueError("unexpected topic")
    if partition != 0:
        raise ValueError("unexpected partition for single-partition topic")
    if raw_key is None:
        raise ValueError("missing Kafka key")
    key = json_object(raw_key)
    if set(key) != set(KEYS[table]) or not all(valid_key(field, value) for field, value in key.items()):
        raise ValueError("invalid business key")
    if raw_value is None:
        return key, "tombstone", None
    envelope = json_object(raw_value)
    source = envelope.get("source")
    op = envelope.get("op")
    if op not in ("r", "c", "u", "d") or not isinstance(source, dict):
        raise ValueError("invalid Debezium envelope")
    if (source.get("db"), source.get("schema"), source.get("table")) != ("operational", "ops", table):
        raise ValueError("Debezium source does not match topic")
    row = envelope.get("before" if op == "d" else "after")
    if not isinstance(row, dict) or any(
        type(row.get(field)) is not type(value) or row[field] != value for field, value in key.items()
    ):
        raise ValueError("Debezium row does not match business key")
    if op == "d" and envelope.get("after") is not None:
        raise ValueError("delete has a non-null after image")
    return key, op, None if op == "d" else row


def bytes_base64(value):
    return None if value is None else base64.b64encode(value).decode("ascii")


def sink_record(row, topic_prefix="olist"):
    record = {
        "topic": row.topic,
        "partition_id": row.partition,
        "kafka_offset": row.offset,
        "kafka_timestamp": row.timestamp.isoformat() + "Z" if row.timestamp is not None else None,
        "kafka_key": bytes_base64(row.key),
        "kafka_value": bytes_base64(row.value),
    }
    try:
        key, op, payload = parse_record(row.topic, row.partition, row.key, row.value, topic_prefix)
    except (ValueError, RecursionError) as error:
        reason = str(error) if type(error) is ValueError else "invalid UTF-8 or JSON encoding"
        record["reason"] = reason
    else:
        record.update(business_key=key, operation=op, payload=payload)
    return record


BRONZE = """
INSERT INTO bronze.kafka_records (topic, partition_id, kafka_offset, kafka_timestamp, kafka_key, kafka_value)
SELECT topic, partition_id, kafka_offset, kafka_timestamp, decode(kafka_key, 'base64'), decode(kafka_value, 'base64')
FROM jsonb_to_recordset(%s) AS batch(topic text, partition_id integer, kafka_offset bigint,
    kafka_timestamp timestamptz, kafka_key text, kafka_value text)
ON CONFLICT DO NOTHING
"""
QUARANTINE = """
INSERT INTO quarantine.kafka_records (topic, partition_id, kafka_offset, reason)
SELECT topic, partition_id, kafka_offset, reason
FROM jsonb_to_recordset(%s) AS batch(topic text, partition_id integer, kafka_offset bigint, reason text)
ON CONFLICT DO NOTHING
"""
UPSERT = """
INSERT INTO landing.cdc_state (topic, business_key, partition_id, kafka_offset, operation, payload)
SELECT DISTINCT ON (topic, business_key) topic, business_key, partition_id, kafka_offset, operation, payload
FROM jsonb_to_recordset(%s) AS batch(topic text, business_key jsonb, partition_id integer,
    kafka_offset bigint, operation text, payload jsonb)
ORDER BY topic, business_key, kafka_offset DESC
ON CONFLICT (topic, business_key) DO UPDATE
SET kafka_offset = EXCLUDED.kafka_offset, operation = EXCLUDED.operation, payload = EXCLUDED.payload
WHERE landing.cdc_state.kafka_offset < EXCLUDED.kafka_offset
"""


def write_batch(frame, batch_id, *, topic_prefix):
    import psycopg
    from psycopg.types.json import Jsonb

    rows = iter(frame.toLocalIterator())
    count = 0
    with psycopg.connect(connect_timeout=10) as connection:
        while chunk := list(islice(rows, 2000)):
            records = [sink_record(row, topic_prefix) for row in chunk]
            rejected = [row for row in records if "reason" in row]
            changed = [row for row in records if row.get("operation") in ("r", "c", "u", "d")]
            with connection.transaction():
                connection.execute(BRONZE, (Jsonb(records),))
                if rejected:
                    connection.execute(QUARANTINE, (Jsonb(rejected),))
                if changed:
                    connection.execute(UPSERT, (Jsonb(changed),))
            count += len(records)
    print(f"Spark batch {batch_id}: {count} Kafka records processed", flush=True)


def main():
    import psycopg
    from pyspark.sql import SparkSession

    mode = os.environ.get("STREAM_MODE", "available-now")
    triggers = {"available-now": {"availableNow": True}, "continuous": {"processingTime": "5 seconds"}}
    if mode not in triggers:
        raise ValueError("STREAM_MODE must be available-now or continuous")
    topic_prefix = os.environ.get("CDC_TOPIC_PREFIX")
    if topic_prefix is None:
        with psycopg.connect(connect_timeout=10) as connection:
            topic_prefix = connection.execute("SELECT topic_prefix FROM landing.cdc_source").fetchone()[0]
    if not re.fullmatch(r"[a-z0-9_]+", topic_prefix):
        raise ValueError("Invalid CDC topic prefix")
    topics = ",".join(f"{topic_prefix}.ops.{table}" for table in KEYS)
    checkpoint = "/stream/checkpoint" if topic_prefix == "olist" else f"/stream/recovery/{topic_prefix}"
    spark = SparkSession.builder.appName("olist-warehouse-cdc").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", topics)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", 25000)
            .load()
        )
        query = (
            source.writeStream.foreachBatch(partial(write_batch, topic_prefix=topic_prefix))
            .option("checkpointLocation", checkpoint)
            .trigger(**triggers[mode])
            .start()
        )
        print(f"Spark query {query.id}, run {query.runId}", flush=True)
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

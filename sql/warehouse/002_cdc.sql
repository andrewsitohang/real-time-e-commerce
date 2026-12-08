CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS quarantine;

CREATE TABLE IF NOT EXISTS bronze.kafka_records (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL,
    kafka_timestamp timestamptz,
    kafka_key bytea,
    kafka_value bytea,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (topic, partition_id, kafka_offset)
);

CREATE TABLE IF NOT EXISTS quarantine.kafka_records (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL,
    reason text NOT NULL,
    PRIMARY KEY (topic, partition_id, kafka_offset),
    FOREIGN KEY (topic, partition_id, kafka_offset)
        REFERENCES bronze.kafka_records (topic, partition_id, kafka_offset)
);

CREATE TABLE IF NOT EXISTS landing.cdc_state (
    topic text NOT NULL,
    business_key jsonb NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL,
    operation text NOT NULL CHECK (operation IN ('r', 'c', 'u', 'd')),
    payload jsonb,
    CHECK ((operation = 'd') = (payload IS NULL)),
    PRIMARY KEY (topic, business_key),
    FOREIGN KEY (topic, partition_id, kafka_offset)
        REFERENCES bronze.kafka_records (topic, partition_id, kafka_offset)
);

CREATE OR REPLACE VIEW landing.cdc_current AS
SELECT topic, business_key, partition_id, kafka_offset, payload
FROM landing.cdc_state
WHERE operation <> 'd';

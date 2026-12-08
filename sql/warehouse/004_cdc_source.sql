CREATE TABLE landing.cdc_source (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    topic_prefix text NOT NULL CHECK (topic_prefix ~ '^[a-z0-9_]+$'),
    connector_name text NOT NULL CHECK (connector_name ~ '^[a-z0-9_-]+$'),
    recovery_receipt jsonb
);

INSERT INTO landing.cdc_source (topic_prefix, connector_name)
VALUES ('olist', 'olist-operations');

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'olist_stream') THEN
        GRANT SELECT ON landing.cdc_source TO olist_stream;
    END IF;
END;
$$;

-- dbt sees stable logical names while the physical Kafka names remain on stored records.
CREATE OR REPLACE VIEW landing.cdc_current AS
SELECT 'olist.ops.' || split_part(state.topic, '.', 3) AS topic,
       state.business_key, state.partition_id, state.kafka_offset, state.payload
FROM landing.cdc_state AS state
CROSS JOIN landing.cdc_source AS source
WHERE state.operation <> 'd'
  AND split_part(state.topic, '.', 1) = source.topic_prefix;

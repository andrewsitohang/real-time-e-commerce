CREATE TABLE ops.cdc_heartbeat (
    id integer PRIMARY KEY CHECK (id = 1),
    updated_at timestamptz NOT NULL
);

INSERT INTO ops.cdc_heartbeat (id, updated_at) VALUES (1, clock_timestamp());

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'olist_cdc') THEN
        GRANT SELECT, UPDATE ON ops.cdc_heartbeat TO olist_cdc;
    END IF;
    IF EXISTS (SELECT FROM pg_publication WHERE pubname = 'olist_ops')
        AND NOT EXISTS (
            SELECT FROM pg_publication_tables
            WHERE pubname = 'olist_ops' AND schemaname = 'ops' AND tablename = 'cdc_heartbeat'
        ) THEN
        ALTER PUBLICATION olist_ops ADD TABLE ops.cdc_heartbeat;
    END IF;
END;
$$;

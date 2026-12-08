BEGIN;
SELECT pg_advisory_xact_lock(708216);
SELECT 'CREATE ROLE olist_stream LOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'olist_stream')
\gexec
SET LOCAL password_encryption = 'scram-sha-256';
ALTER ROLE olist_stream PASSWORD :'stream_password';
GRANT CONNECT ON DATABASE warehouse TO olist_stream;
GRANT USAGE ON SCHEMA bronze, quarantine, landing TO olist_stream;
GRANT SELECT, INSERT ON bronze.kafka_records, quarantine.kafka_records TO olist_stream;
GRANT SELECT, INSERT, UPDATE ON landing.cdc_state TO olist_stream;
GRANT SELECT ON landing.cdc_source TO olist_stream;
COMMIT;

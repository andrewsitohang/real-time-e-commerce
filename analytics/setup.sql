SELECT pg_advisory_lock(708217);
SELECT 'CREATE ROLE ' || quote_ident(role_name) || ' LOGIN'
FROM (VALUES ('olist_dbt'), ('olist_bi'), ('olist_metabase_app')) AS roles(role_name)
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = roles.role_name)
\gexec
SET password_encryption TO 'scram-sha-256';
ALTER ROLE olist_dbt PASSWORD :'dbt_password';
ALTER ROLE olist_bi PASSWORD :'bi_password';
ALTER ROLE olist_metabase_app PASSWORD :'app_password';

GRANT CONNECT ON DATABASE warehouse TO olist_dbt, olist_bi;
GRANT USAGE ON SCHEMA landing TO olist_dbt;
GRANT SELECT ON landing.cdc_current TO olist_dbt;
GRANT USAGE, CREATE ON SCHEMA staging, intermediate, marts TO olist_dbt;
GRANT USAGE ON SCHEMA marts TO olist_bi;
GRANT SELECT ON ALL TABLES IN SCHEMA marts TO olist_bi;
ALTER DEFAULT PRIVILEGES FOR ROLE olist_dbt IN SCHEMA marts GRANT SELECT ON TABLES TO olist_bi;
ALTER ROLE olist_bi IN DATABASE warehouse SET default_transaction_read_only = on;

SELECT 'CREATE DATABASE metabase_app OWNER olist_metabase_app'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'metabase_app')
\gexec
REVOKE CONNECT ON DATABASE metabase_app FROM PUBLIC;
GRANT CONNECT ON DATABASE metabase_app TO olist_metabase_app;

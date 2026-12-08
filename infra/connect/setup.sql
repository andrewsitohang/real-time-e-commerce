BEGIN;
SELECT pg_advisory_xact_lock(708215);

SELECT 'CREATE ROLE olist_cdc LOGIN REPLICATION'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'olist_cdc')
\gexec
SET LOCAL password_encryption = 'scram-sha-256';
ALTER ROLE olist_cdc PASSWORD :'cdc_password';
GRANT CONNECT ON DATABASE operational TO olist_cdc;
GRANT USAGE ON SCHEMA ops TO olist_cdc;
GRANT SELECT ON ops.customers, ops.sellers, ops.products, ops.orders, ops.order_items,
    ops.payments, ops.refunds, ops.inventory, ops.inventory_movements TO olist_cdc;
GRANT SELECT, UPDATE ON ops.cdc_heartbeat TO olist_cdc;

SELECT 'CREATE PUBLICATION olist_ops'
WHERE NOT EXISTS (SELECT FROM pg_publication WHERE pubname = 'olist_ops')
\gexec
ALTER PUBLICATION olist_ops SET TABLE
    ops.customers, ops.sellers, ops.products, ops.orders, ops.order_items,
    ops.payments, ops.refunds, ops.inventory, ops.inventory_movements, ops.cdc_heartbeat;

SELECT 'CREATE ROLE olist_cdc_probe NOLOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'olist_cdc_probe')
\gexec
GRANT USAGE ON SCHEMA ops TO olist_cdc_probe;
GRANT INSERT, UPDATE (city), DELETE, SELECT (customer_id) ON ops.customers TO olist_cdc_probe;
COMMIT;

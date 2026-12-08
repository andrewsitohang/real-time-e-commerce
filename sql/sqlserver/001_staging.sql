IF DB_ID('olist_stage') IS NULL CREATE DATABASE olist_stage;
GO
USE olist_stage;
GO
SET XACT_ABORT ON;
BEGIN TRANSACTION;
IF SCHEMA_ID('stg') IS NULL EXEC('CREATE SCHEMA stg');
IF OBJECT_ID('stg.batches') IS NULL
CREATE TABLE stg.batches (
 batch_id uniqueidentifier PRIMARY KEY, started_at datetime2 DEFAULT SYSUTCDATETIME(),
 finished_at datetime2, status varchar(10) NOT NULL CHECK(status IN ('loading','ready','failed'))
);
IF OBJECT_ID('stg.rejects') IS NULL
CREATE TABLE stg.rejects (
 batch_id uniqueidentifier REFERENCES stg.batches, filename nvarchar(260) NOT NULL,
 detail nvarchar(max) NOT NULL, logged_at datetime2 DEFAULT SYSUTCDATETIME()
);
IF OBJECT_ID('stg.customers') IS NULL
CREATE TABLE stg.customers (
 batch_id uniqueidentifier NOT NULL REFERENCES stg.batches,
 row_id bigint IDENTITY PRIMARY KEY,
 customer_id nvarchar(255),
 customer_unique_id nvarchar(255),
 customer_zip_code_prefix nvarchar(255),
 customer_city nvarchar(255),
 customer_state nvarchar(255)
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('stg.customers') AND name='ix_batch')
CREATE INDEX ix_batch ON stg.customers(batch_id);
IF OBJECT_ID('stg.sellers') IS NULL
CREATE TABLE stg.sellers (
 batch_id uniqueidentifier NOT NULL REFERENCES stg.batches,
 row_id bigint IDENTITY PRIMARY KEY,
 seller_id nvarchar(255),
 seller_zip_code_prefix nvarchar(255),
 seller_city nvarchar(255),
 seller_state nvarchar(255)
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('stg.sellers') AND name='ix_batch')
CREATE INDEX ix_batch ON stg.sellers(batch_id);
IF OBJECT_ID('stg.products') IS NULL
CREATE TABLE stg.products (
 batch_id uniqueidentifier NOT NULL REFERENCES stg.batches,
 row_id bigint IDENTITY PRIMARY KEY,
 product_id nvarchar(255),
 product_category_name nvarchar(255),
 product_name_lenght nvarchar(255),
 product_description_lenght nvarchar(255),
 product_photos_qty nvarchar(255),
 product_weight_g nvarchar(255),
 product_length_cm nvarchar(255),
 product_height_cm nvarchar(255),
 product_width_cm nvarchar(255)
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('stg.products') AND name='ix_batch')
CREATE INDEX ix_batch ON stg.products(batch_id);
IF OBJECT_ID('stg.orders') IS NULL
CREATE TABLE stg.orders (
 batch_id uniqueidentifier NOT NULL REFERENCES stg.batches,
 row_id bigint IDENTITY PRIMARY KEY,
 order_id nvarchar(255),
 customer_id nvarchar(255),
 order_status nvarchar(255),
 order_purchase_timestamp nvarchar(255),
 order_approved_at nvarchar(255),
 order_delivered_carrier_date nvarchar(255),
 order_delivered_customer_date nvarchar(255),
 order_estimated_delivery_date nvarchar(255)
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('stg.orders') AND name='ix_batch')
CREATE INDEX ix_batch ON stg.orders(batch_id);
IF OBJECT_ID('stg.order_items') IS NULL
CREATE TABLE stg.order_items (
 batch_id uniqueidentifier NOT NULL REFERENCES stg.batches,
 row_id bigint IDENTITY PRIMARY KEY,
 order_id nvarchar(255),
 order_item_id nvarchar(255),
 product_id nvarchar(255),
 seller_id nvarchar(255),
 shipping_limit_date nvarchar(255),
 price nvarchar(255),
 freight_value nvarchar(255)
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('stg.order_items') AND name='ix_batch')
CREATE INDEX ix_batch ON stg.order_items(batch_id);
IF OBJECT_ID('stg.order_payments') IS NULL
CREATE TABLE stg.order_payments (
 batch_id uniqueidentifier NOT NULL REFERENCES stg.batches,
 row_id bigint IDENTITY PRIMARY KEY,
 order_id nvarchar(255),
 payment_sequential nvarchar(255),
 payment_type nvarchar(255),
 payment_installments nvarchar(255),
 payment_value nvarchar(255)
);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('stg.order_payments') AND name='ix_batch')
CREATE INDEX ix_batch ON stg.order_payments(batch_id);
COMMIT;

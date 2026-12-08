# Source contract and operational dictionary

Use the original CSV headers. Download the Brazilian E-Commerce Public Dataset by Olist manually from [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) into ignored `data/raw/olist/` in Phase 2. Credit Olist in demonstrations. Keep the data and derived extracts out of the public code repository. Source figures describe the dataset, not records loaded by this project.

Each CSV below uses the prefix `olist_` and suffix `_dataset.csv`. SQL Server staging will retain the source headers, original timestamp strings, filename, batch ID and rejected row details. In PostgreSQL, names match the source unless shown below.

| CSV stem | Operational table and key | Source → target |
|---|---|---|
| customers | customers, customer_id | customer_unique_id is a repeatable person identifier. customer_zip_code_prefix → zip_prefix, customer_city → city, customer_state → state |
| sellers | sellers, seller_id | seller_zip_code_prefix → zip_prefix, seller_city → city, seller_state → state |
| products | products, product_id | product_category_name → category, product_name_lenght → name_length, product_description_lenght → description_length, product_photos_qty → photos, product_weight_g → weight_g, product_length_cm → length_cm, product_height_cm → height_cm, product_width_cm → width_cm. The two spellings of “lenght” are source headers. |
| orders | orders, order_id | customer_id, order_status → status, order_purchase_timestamp → purchased_at, order_approved_at → approved_at, order_delivered_carrier_date → delivered_carrier_at, order_delivered_customer_date → delivered_customer_at, order_estimated_delivery_date → estimated_delivery_at |
| order_items | order_items, (order_id, order_item_id) | product_id, seller_id, shipping_limit_date → shipping_limit_at, price, freight_value. Each line represents one unit. |
| order_payments | payments, (order_id, payment_sequential) | payment_type, payment_installments → installments, payment_value → amount. Assign status recorded. Leave event_time null. |

Reviews, geolocation, and category translations are outside the six-file core. ZIP prefixes are strings padded to five digits after validating digits and length. IDs preserve the source's 32 lowercase hexadecimal characters. Synthetic IDs can use uuid4().hex. Money uses BRL with two decimal places. Preserve zero amounts and zero installments present in source data. Empty optional product attributes and missing milestones map to NULL. Invalid keys or values go to staging rejects. Preserve source spelling in raw data.

**Time semantics.** The CSV timestamp strings carry no UTC offset. The proposed loader interprets them using America/Sao_Paulo as an explicit project assumption, retaining the original strings for audit. PostgreSQL timestamptz stores the instant and sessions display UTC by default in this container. Avoid a fixed -03 offset across historical DST. Use purchased_at for historical order demand and processed_at for replay throughput. An approval date belongs to the order, not to each payment.

| Synthetic table | Grain | Field meaning |
|---|---|---|
| inventory | One seller/product pair | on_hand counts available units, including zero. |
| inventory_movements | One immutable movement_id | delta is signed. reason distinguishes opening stock, purchase, release and adjustment. order_id ties purchases/releases to an order. event_time gives business time and processed_at gives arrival time. |
| refunds | One refund_id per credit | (order_id, payment_sequential) identifies the payment. amount is a positive credit in BRL. Phase 2 must serialize refund creation against the payment and cap total refunds at captured value. |

Each business table requires origin. Rows copied from historical CSVs retain olist even when replayed. Generated rows use synthetic. Inventory and refunds enforce synthetic origin. Future simulated status changes on historical records must carry event-level simulation provenance in the producer/audit design. Phase 2 should generate failures and mutations on synthetic orders by default. processed_at columns default to insertion time. Writers must set them explicitly for subsequent state changes.

The authoritative types, column nullability, keys, checks and indexes are in [the operational migration](../sql/operational/001_foundation.sql).

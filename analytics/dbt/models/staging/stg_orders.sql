select
    payload ->> 'order_id' as order_id,
    payload ->> 'customer_id' as customer_id,
    payload ->> 'status' as status,
    payload ->> 'origin' as origin,
    (payload ->> 'purchased_at')::timestamptz as purchased_at,
    (payload ->> 'approved_at')::timestamptz as approved_at,
    (payload ->> 'delivered_carrier_at')::timestamptz as delivered_carrier_at,
    (payload ->> 'delivered_customer_at')::timestamptz as delivered_customer_at,
    (payload ->> 'estimated_delivery_at')::timestamptz as estimated_delivery_at,
    (payload ->> 'processed_at')::timestamptz as processed_at
from {{ source('landing', 'cdc_current') }}
where topic = 'olist.ops.orders'

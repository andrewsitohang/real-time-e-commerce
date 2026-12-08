select
    payload ->> 'movement_id' as movement_id,
    payload ->> 'seller_id' as seller_id,
    payload ->> 'product_id' as product_id,
    payload ->> 'order_id' as order_id,
    payload ->> 'reason' as reason,
    payload ->> 'origin' as origin,
    (payload ->> 'delta')::integer as delta,
    (payload ->> 'event_time')::timestamptz as event_time,
    (payload ->> 'processed_at')::timestamptz as processed_at
from {{ source('landing', 'cdc_current') }}
where topic = 'olist.ops.inventory_movements'

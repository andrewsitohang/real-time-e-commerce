select
    payload ->> 'order_id' as order_id,
    payload ->> 'product_id' as product_id,
    payload ->> 'seller_id' as seller_id,
    payload ->> 'origin' as origin,
    (payload ->> 'order_item_id')::integer as order_item_id,
    (payload ->> 'shipping_limit_at')::timestamptz as shipping_limit_at,
    staging.cdc_decimal(payload -> 'price', 2)::numeric(14,2) as price,
    staging.cdc_decimal(payload -> 'freight_value', 2)::numeric(14,2) as freight_value
from {{ source('landing', 'cdc_current') }}
where topic = 'olist.ops.order_items'

select
    payload ->> 'seller_id' as seller_id,
    payload ->> 'product_id' as product_id,
    payload ->> 'origin' as origin,
    (payload ->> 'on_hand')::integer as on_hand
from {{ source('landing', 'cdc_current') }}
where topic = 'olist.ops.inventory'

select
    payload ->> 'refund_id' as refund_id,
    payload ->> 'order_id' as order_id,
    payload ->> 'origin' as origin,
    (payload ->> 'payment_sequential')::integer as payment_sequential,
    (payload ->> 'event_time')::timestamptz as event_time,
    (payload ->> 'processed_at')::timestamptz as processed_at,
    staging.cdc_decimal(payload -> 'amount', 2)::numeric(14,2) as amount
from {{ source('landing', 'cdc_current') }}
where topic = 'olist.ops.refunds'

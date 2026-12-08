select
    payload ->> 'order_id' as order_id,
    payload ->> 'payment_type' as payment_type,
    payload ->> 'status' as status,
    payload ->> 'origin' as origin,
    (payload ->> 'payment_sequential')::integer as payment_sequential,
    (payload ->> 'installments')::integer as installments,
    (payload ->> 'event_time')::timestamptz as event_time,
    (payload ->> 'processed_at')::timestamptz as processed_at,
    staging.cdc_decimal(payload -> 'amount', 2)::numeric(14,2) as amount
from {{ source('landing', 'cdc_current') }}
where topic = 'olist.ops.payments'

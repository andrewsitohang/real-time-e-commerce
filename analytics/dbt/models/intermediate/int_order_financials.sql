with items as (
    select order_id, sum(price) as merchandise_brl, sum(freight_value) as freight_brl
    from {{ ref('fact_order_items') }}
    group by order_id
), payments as (
    select order_id,
           sum(amount) filter (where status = 'recorded') as recorded_tender_brl,
           sum(amount) filter (where status = 'succeeded') as collected_brl
    from {{ ref('fact_payments') }}
    group by order_id
), refunds as (
    select order_id, sum(amount) as refund_brl
    from {{ ref('fact_refunds') }}
    group by order_id
)
select orders.order_id,
       (orders.purchased_at at time zone 'America/Sao_Paulo')::date as business_date,
       orders.status not in ('canceled', 'unavailable') as included_in_sales,
       coalesce(items.merchandise_brl, 0) as merchandise_brl,
       coalesce(items.freight_brl, 0) as freight_brl,
       coalesce(payments.recorded_tender_brl, 0) as recorded_tender_brl,
       coalesce(payments.collected_brl, 0) as collected_brl,
       coalesce(refunds.refund_brl, 0) as refund_brl
from {{ ref('fact_orders') }} as orders
left join items using (order_id)
left join payments using (order_id)
left join refunds using (order_id)

-- Recompute each measure from its own fact grain, then compare every day.
with orders as (
    select order_id, (purchased_at at time zone 'America/Sao_Paulo')::date as business_date,
           status not in ('canceled', 'unavailable') as eligible
    from {{ ref('fact_orders') }}
), counts as (
    select business_date, count(*) filter (where eligible) as orders
    from orders
    group by 1
), items as (
    select business_date, sum(price) as merchandise, sum(freight_value) as freight
    from {{ ref('fact_order_items') }} join orders using (order_id)
    where eligible
    group by 1
), payments as (
    select business_date, sum(amount) filter (where status = 'recorded') as recorded,
           sum(amount) filter (where status = 'succeeded') as collected
    from {{ ref('fact_payments') }} join orders using (order_id)
    group by 1
), refunds as (
    select business_date, sum(amount) as refunded
    from {{ ref('fact_refunds') }} join orders using (order_id)
    group by 1
)
select coalesce(counts.business_date, mart.business_date) as business_date
from counts
full join {{ ref('mart_daily_sales') }} as mart using (business_date)
left join items using (business_date)
left join payments using (business_date)
left join refunds using (business_date)
where mart.order_count is distinct from counts.orders
   or mart.merchandise_brl is distinct from coalesce(items.merchandise, 0)
   or mart.freight_brl is distinct from coalesce(items.freight, 0)
   or mart.recorded_tender_brl is distinct from coalesce(payments.recorded, 0)
   or mart.collected_brl is distinct from coalesce(payments.collected, 0)
   or mart.refund_brl is distinct from coalesce(refunds.refunded, 0)

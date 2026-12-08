select (orders.purchased_at at time zone 'America/Sao_Paulo')::date as business_date,
       payments.payment_type,
       count(*) filter (where payments.status = 'recorded') as historical_tenders,
       coalesce(sum(payments.amount) filter (where payments.status = 'recorded'), 0) as recorded_tender_brl,
       count(*) filter (where payments.origin = 'synthetic') as synthetic_attempts,
       count(*) filter (where payments.status = 'pending') as pending_attempts,
       count(*) filter (where payments.status = 'succeeded') as successful_attempts,
       count(*) filter (where payments.status = 'failed') as failed_attempts,
       count(*) filter (where payments.status = 'succeeded')::numeric
         / nullif(count(*) filter (where payments.status in ('succeeded', 'failed')), 0) as success_rate
from {{ ref('fact_payments') }} as payments
join {{ ref('fact_orders') }} as orders using (order_id)
group by 1, 2

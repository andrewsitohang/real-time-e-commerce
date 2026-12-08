with customers as (
    select * from {{ ref('stg_customers') }}
), purchases as (
    select customers.customer_unique_id, count(*) as order_count
    from {{ ref('fact_orders') }} as orders
    join customers using (customer_id)
    where orders.status not in ('canceled', 'unavailable')
    group by 1
)
select customers.*, coalesce(purchases.order_count, 0) as order_count,
       coalesce(purchases.order_count > 1, false) as is_repeat_customer
from customers left join purchases using (customer_unique_id)

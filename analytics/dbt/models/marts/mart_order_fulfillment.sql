select order_id, status, purchased_at, approved_at, delivered_carrier_at,
       delivered_customer_at, estimated_delivery_at,
       extract(epoch from (delivered_customer_at - purchased_at)) / 3600 as fulfillment_hours,
       case when delivered_customer_at is not null and estimated_delivery_at is not null
            then delivered_customer_at <= estimated_delivery_at end as delivered_on_time
from {{ ref('fact_orders') }}

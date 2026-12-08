select 'event_time' as time_basis,
       date_trunc('minute', purchased_at at time zone 'UTC') at time zone 'UTC' as minute_utc,
       count(*) as order_count
from {{ ref('fact_orders') }}
group by 1, 2
union all
select 'processing_time',
       date_trunc('minute', processed_at at time zone 'UTC') at time zone 'UTC',
       count(*)
from {{ ref('fact_orders') }}
group by 1, 2

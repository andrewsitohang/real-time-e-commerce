with bounds as (
    select min(purchased_at at time zone 'America/Sao_Paulo')::date as first_day,
           max(purchased_at at time zone 'America/Sao_Paulo')::date as last_day
    from {{ ref('fact_orders') }}
)
select first_day + days.day_offset as business_date
from bounds cross join lateral generate_series(0, last_day - first_day) as days(day_offset)

select business_date,
       count(*) filter (where included_in_sales) as order_count,
       count(*) filter (where not included_in_sales) as excluded_order_count,
       coalesce(sum(merchandise_brl) filter (where included_in_sales), 0) as merchandise_brl,
       coalesce(sum(freight_brl) filter (where included_in_sales), 0) as freight_brl,
       sum(recorded_tender_brl) as recorded_tender_brl,
       sum(collected_brl) as collected_brl,
       sum(refund_brl) as refund_brl
from {{ ref('int_order_financials') }}
group by business_date

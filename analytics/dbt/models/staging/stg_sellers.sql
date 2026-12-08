select
    payload ->> 'seller_id' as seller_id,
    payload ->> 'zip_prefix' as zip_prefix,
    payload ->> 'city' as city,
    payload ->> 'state' as state,
    payload ->> 'origin' as origin
from {{ source('landing', 'cdc_current') }}
where topic = 'olist.ops.sellers'

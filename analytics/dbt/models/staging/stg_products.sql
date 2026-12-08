select
    payload ->> 'product_id' as product_id,
    payload ->> 'category' as category,
    payload ->> 'origin' as origin,
    (payload ->> 'name_length')::integer as name_length,
    (payload ->> 'description_length')::integer as description_length,
    (payload ->> 'photos')::integer as photos,
    (payload ->> 'weight_g')::integer as weight_g,
    (payload ->> 'length_cm')::integer as length_cm,
    (payload ->> 'height_cm')::integer as height_cm,
    (payload ->> 'width_cm')::integer as width_cm
from {{ source('landing', 'cdc_current') }}
where topic = 'olist.ops.products'

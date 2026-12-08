select *
from {{ ref('stg_inventory_movements') }}

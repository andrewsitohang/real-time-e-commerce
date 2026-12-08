with movements as (
    select seller_id, product_id, sum(delta) as movement_balance, max(event_time) as last_movement_at
    from {{ ref('fact_inventory_movements') }}
    group by 1, 2
)
select stock.seller_id, stock.product_id, stock.on_hand,
       coalesce(movements.movement_balance, 0) as movement_balance, movements.last_movement_at
from {{ ref('stg_inventory') }} as stock
left join movements using (seller_id, product_id)

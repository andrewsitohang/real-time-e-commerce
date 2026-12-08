DO $test$
DECLARE
    n integer;
BEGIN
    -- Stable product key for the ten-order phase2-acceptance fixture.
    IF (SELECT on_hand FROM ops.inventory WHERE product_id='44ac0b6b6f0e59efa5cd8dec2e343521') IS DISTINCT FROM 21 THEN
        RAISE EXCEPTION 'Expected 20 opening units - 8 purchased + 1 released + 8 adjusted';
    END IF;
    IF (SELECT count(*) FROM ops.order_items i JOIN ops.payments p USING(order_id)
        WHERE i.product_id='44ac0b6b6f0e59efa5cd8dec2e343521' AND p.status='failed') <> 2 THEN
        RAISE EXCEPTION 'Expected two failed synthetic payments';
    END IF;
    IF NOT EXISTS (SELECT FROM ops.orders WHERE origin='olist') THEN RAISE EXCEPTION 'Missing historical orders'; END IF;
    IF NOT EXISTS (SELECT FROM ops.payments WHERE origin='olist') THEN RAISE EXCEPTION 'Missing Olist tenders'; END IF;
    IF EXISTS (SELECT FROM ops.payments WHERE origin='olist' AND (status<>'recorded' OR event_time IS NOT NULL)) THEN
        RAISE EXCEPTION 'Historical payment metadata fabricated';
    END IF;
    SELECT count(*) INTO n FROM (
        SELECT i.seller_id,i.product_id FROM ops.inventory i
        LEFT JOIN ops.inventory_movements m USING(seller_id,product_id)
        GROUP BY i.seller_id,i.product_id,i.on_hand
        HAVING i.on_hand <> coalesce(sum(m.delta),0) OR i.on_hand < 0
    ) discrepancies;
    IF n>0 THEN RAISE EXCEPTION 'Stock differs from signed movements'; END IF;
    IF EXISTS (SELECT FROM ops.refunds r JOIN ops.payments p USING(order_id,payment_sequential)
               GROUP BY r.order_id,r.payment_sequential,p.amount,p.status
               HAVING sum(r.amount)>p.amount OR p.status<>'succeeded') THEN RAISE EXCEPTION 'Invalid refunds'; END IF;
    IF EXISTS (SELECT FROM ops.payments p WHERE p.origin='synthetic' AND p.status='succeeded'
               AND p.amount<>(SELECT sum(price+freight_value) FROM ops.order_items i WHERE i.order_id=p.order_id)) THEN
        RAISE EXCEPTION 'Synthetic purchase amount mismatch';
    END IF;
END
$test$;

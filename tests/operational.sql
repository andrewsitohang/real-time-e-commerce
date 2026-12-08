BEGIN;
SET LOCAL search_path = ops, public;
DO $test$
DECLARE
    c text := replace(gen_random_uuid()::text,'-','');
    s text := replace(gen_random_uuid()::text,'-','');
    p text := replace(gen_random_uuid()::text,'-','');
    o text := replace(gen_random_uuid()::text,'-','');
    total numeric;
BEGIN
    IF current_setting('wal_level') <> 'logical' THEN RAISE EXCEPTION 'Logical WAL required'; END IF;
    IF NOT EXISTS (SELECT FROM public.schema_migrations WHERE name='001_foundation.sql') THEN
        RAISE EXCEPTION 'Migration missing';
    END IF;
    INSERT INTO customers VALUES (c,c,'01234','Sao Paulo','SP','synthetic');
    INSERT INTO sellers VALUES (s,'01234','Sao Paulo','SP','synthetic');
    INSERT INTO products(product_id,origin) VALUES (p,'synthetic');
    INSERT INTO orders(order_id,customer_id,status,purchased_at,origin)
        VALUES (o,c,'created','2017-01-01 12:00:00-02','synthetic');
    INSERT INTO order_items(order_id,order_item_id,product_id,seller_id,price,freight_value,origin)
        VALUES (o,1,p,s,20,2,'synthetic'),(o,2,p,s,10,1,'synthetic');
    INSERT INTO payments(order_id,payment_sequential,payment_type,installments,amount,status,origin)
        VALUES (o,1,'voucher',1,3,'succeeded','synthetic'),(o,2,'credit_card',1,30,'succeeded','synthetic');
    SELECT sum(amount) INTO total FROM payments WHERE order_id=o;
    IF total <> 33 OR total <> (SELECT sum(price+freight_value) FROM order_items WHERE order_id=o) THEN
        RAISE EXCEPTION 'Split tender reconciliation failed';
    END IF;
    INSERT INTO refunds VALUES (gen_random_uuid(),o,1,1,now(),DEFAULT,'synthetic');
    INSERT INTO inventory VALUES (s,p,3,'synthetic');
    INSERT INTO inventory_movements VALUES (gen_random_uuid(),s,p,o,'purchase',-1,now(),DEFAULT,'synthetic');
    BEGIN
        UPDATE inventory SET on_hand=-1 WHERE seller_id=s AND product_id=p;
        RAISE EXCEPTION 'Negative stock accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO orders SELECT * FROM orders WHERE order_id=o;
        RAISE EXCEPTION 'Duplicate order accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        DELETE FROM products WHERE product_id=p;
        RAISE EXCEPTION 'Orphaned lines accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        UPDATE inventory SET origin='olist' WHERE product_id=p AND seller_id=s;
        RAISE EXCEPTION 'Synthetic stock lost its provenance';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
END
$test$;
ROLLBACK;

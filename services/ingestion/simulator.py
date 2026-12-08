from decimal import Decimal
from uuid import NAMESPACE_URL, uuid5
import time
from faker import Faker


def simulate(pg, args, log):
    # Stable IDs make a restarted run safe. Separate the fixture from Olist identities.
    def uid(value):
        return uuid5(NAMESPACE_URL, f"olist-portfolio/{args.run}/{value}")
    seller, product = uid("seller").hex, uid("product").hex
    with pg.transaction():
        pg.execute("INSERT INTO ops.sellers VALUES (%s,'01000','São Paulo','SP','synthetic') ON CONFLICT DO NOTHING",(seller,))
        pg.execute("INSERT INTO ops.products(product_id,category,origin) VALUES (%s,'demo','synthetic') ON CONFLICT DO NOTHING",(product,))
        opened = pg.execute("INSERT INTO ops.inventory VALUES (%s,%s,20,'synthetic') ON CONFLICT DO NOTHING RETURNING on_hand",(seller,product)).fetchone()
        if opened:
            pg.execute("INSERT INTO ops.inventory_movements VALUES (%s,%s,%s,NULL,'opening',20,now(),DEFAULT,'synthetic')",(uid("opening"),seller,product))
    fake = Faker("pt_BR")
    for index in range(args.count):
        order, customer = uid(f"order/{index}").hex, uid(f"customer/{index}").hex
        fake.seed_instance(uid(f"customer/{index}").int)
        price = Decimal(fake.random_int(min=100,max=25000)) / 100
        with pg.transaction():
            pg.execute("INSERT INTO ops.customers VALUES (%s,%s,'01000',%s,'SP','synthetic') ON CONFLICT DO NOTHING",(customer,customer,fake.city()))
            new = pg.execute("INSERT INTO ops.orders(order_id,customer_id,status,purchased_at,origin) VALUES (%s,%s,'created',now(),'synthetic') ON CONFLICT DO NOTHING RETURNING order_id",(order,customer)).fetchone()
            if not new:
                continue
            pg.execute("INSERT INTO ops.order_items VALUES (%s,1,%s,%s,NULL,%s,0,'synthetic')",(order,product,seller,price))
            stock = (seller,product)
            def move(reason,delta):
                updated = pg.execute("UPDATE ops.inventory SET on_hand=on_hand+%s WHERE seller_id=%s AND product_id=%s AND on_hand+%s>=0 RETURNING on_hand",(delta,*stock,delta)).fetchone()
                if updated:
                    pg.execute("INSERT INTO ops.inventory_movements VALUES (%s,%s,%s,%s,%s,%s,now(),DEFAULT,'synthetic')",(uid(f"{order}/{reason}"),*stock,order,reason,delta))
                return bool(updated)
            if index % 10 == 9:
                move("adjustment",8)
            paid = index % 5 != 0 and move("purchase",-1)
            status = "approved" if paid else "canceled"
            pg.execute("INSERT INTO ops.payments(order_id,payment_sequential,payment_type,installments,amount,status,event_time,origin) VALUES (%s,1,'credit_card',1,%s,'pending',now(),'synthetic')",(order,price))
            pg.execute("UPDATE ops.payments SET status=%s, processed_at=clock_timestamp() WHERE order_id=%s AND payment_sequential=1",("succeeded" if paid else "failed",order))
            if paid and index % 7 == 6:
                pg.execute("INSERT INTO ops.refunds VALUES (%s,%s,1,%s,now(),DEFAULT,'synthetic')",(uid(f"refund/{index}"),order,price))
                move("release",1)
                status = "canceled"
            pg.execute("UPDATE ops.orders SET status=%s, approved_at=CASE WHEN %s THEN now() END,processed_at=clock_timestamp() WHERE order_id=%s",(status,paid,order))
        log("synthetic_order_committed",order_id=order,status=status)
        time.sleep(1 / args.rate)

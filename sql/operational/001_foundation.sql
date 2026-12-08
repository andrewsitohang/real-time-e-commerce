CREATE SCHEMA ops;
SET LOCAL search_path = ops, public;
CREATE TYPE origin AS ENUM ('olist', 'synthetic');
CREATE DOMAIN source_id AS text CHECK (VALUE ~ '^[0-9a-f]{32}$');
CREATE DOMAIN zip_prefix AS text CHECK (VALUE ~ '^[0-9]{5}$');
CREATE DOMAIN state_code AS text CHECK (VALUE ~ '^[A-Z]{2}$');
CREATE DOMAIN brl AS numeric(14,2) CHECK (VALUE >= 0 AND VALUE <> 'NaN'::numeric);

CREATE TABLE customers (
    customer_id source_id PRIMARY KEY,
    customer_unique_id source_id NOT NULL,
    zip_prefix zip_prefix NOT NULL,
    city text NOT NULL,
    state state_code NOT NULL,
    origin origin NOT NULL
);
CREATE INDEX customers_person_idx ON customers(customer_unique_id);

CREATE TABLE sellers (
    seller_id source_id PRIMARY KEY,
    zip_prefix zip_prefix NOT NULL,
    city text NOT NULL,
    state state_code NOT NULL,
    origin origin NOT NULL
);
CREATE TABLE products (
    product_id source_id PRIMARY KEY,
    category text,
    name_length integer CHECK (name_length >= 0),
    description_length integer CHECK (description_length >= 0),
    photos integer CHECK (photos >= 0),
    weight_g integer CHECK (weight_g >= 0),
    length_cm integer CHECK (length_cm >= 0),
    height_cm integer CHECK (height_cm >= 0),
    width_cm integer CHECK (width_cm >= 0),
    origin origin NOT NULL
);
CREATE TABLE orders (
    order_id source_id PRIMARY KEY,
    customer_id source_id NOT NULL REFERENCES customers,
    status text NOT NULL CHECK (status IN ('created','approved','invoiced','processing','shipped','delivered','unavailable','canceled')),
    purchased_at timestamptz NOT NULL,
    approved_at timestamptz,
    delivered_carrier_at timestamptz,
    delivered_customer_at timestamptz,
    estimated_delivery_at timestamptz,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    origin origin NOT NULL
);
CREATE INDEX orders_customer_idx ON orders(customer_id);
CREATE INDEX orders_purchased_idx ON orders(purchased_at);

CREATE TABLE order_items (
    order_id source_id NOT NULL REFERENCES orders,
    order_item_id integer NOT NULL CHECK (order_item_id > 0),
    product_id source_id NOT NULL REFERENCES products,
    seller_id source_id NOT NULL REFERENCES sellers,
    shipping_limit_at timestamptz,
    price brl NOT NULL,
    freight_value brl NOT NULL,
    origin origin NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);
CREATE INDEX items_product_idx ON order_items(product_id);
CREATE INDEX items_seller_idx ON order_items(seller_id);

CREATE TABLE payments (
    order_id source_id NOT NULL REFERENCES orders,
    payment_sequential integer NOT NULL CHECK (payment_sequential > 0),
    payment_type text NOT NULL,
    installments integer NOT NULL CHECK (installments >= 0),
    amount brl NOT NULL,
    status text NOT NULL CHECK (status IN ('recorded','pending','succeeded','failed')),
    event_time timestamptz,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    origin origin NOT NULL,
    PRIMARY KEY (order_id, payment_sequential)
);
CREATE TABLE refunds (
    refund_id uuid PRIMARY KEY,
    order_id source_id NOT NULL,
    payment_sequential integer NOT NULL,
    amount brl NOT NULL CHECK (amount > 0),
    event_time timestamptz NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    origin origin NOT NULL CHECK (origin = 'synthetic'),
    FOREIGN KEY (order_id, payment_sequential) REFERENCES payments
);
CREATE INDEX refunds_payment_idx ON refunds(order_id,payment_sequential);

CREATE TABLE inventory (
    seller_id source_id NOT NULL REFERENCES sellers,
    product_id source_id NOT NULL REFERENCES products,
    on_hand integer NOT NULL CHECK (on_hand >= 0),
    origin origin NOT NULL CHECK (origin = 'synthetic'),
    PRIMARY KEY (seller_id, product_id)
);
CREATE INDEX inventory_product_idx ON inventory(product_id);

CREATE TABLE inventory_movements (
    movement_id uuid PRIMARY KEY,
    seller_id source_id NOT NULL,
    product_id source_id NOT NULL,
    order_id source_id REFERENCES orders,
    reason text NOT NULL CHECK (reason IN ('opening','purchase','release','adjustment')),
    delta integer NOT NULL CHECK (delta <> 0),
    event_time timestamptz NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    origin origin NOT NULL CHECK (origin = 'synthetic'),
    FOREIGN KEY (seller_id, product_id) REFERENCES inventory,
    CHECK (reason <> 'purchase' OR (delta < 0 AND order_id IS NOT NULL)),
    CHECK (reason <> 'release' OR (delta > 0 AND order_id IS NOT NULL)),
    CHECK (reason <> 'opening' OR delta > 0)
);
CREATE INDEX movements_stock_time_idx ON inventory_movements(seller_id,product_id,event_time);
CREATE INDEX movements_order_idx ON inventory_movements(order_id);

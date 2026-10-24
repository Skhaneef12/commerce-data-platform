-- Source ERP schema (Oracle). Every table carries UPDATED_AT, which drives
-- incremental (watermark-based) extraction into the bronze layer.
-- Statements are separated by a line containing only "/".

CREATE TABLE customers (
    customer_id   NUMBER(12)     PRIMARY KEY,
    first_name    VARCHAR2(80),
    last_name     VARCHAR2(80),
    email         VARCHAR2(200),
    phone         VARCHAR2(40),
    country_code  VARCHAR2(2),
    segment       VARCHAR2(20),
    created_at    TIMESTAMP      NOT NULL,
    updated_at    TIMESTAMP      NOT NULL
)
/
CREATE TABLE products (
    product_id    NUMBER(12)     PRIMARY KEY,
    sku           VARCHAR2(40)   NOT NULL,
    product_name  VARCHAR2(200)  NOT NULL,
    category      VARCHAR2(60),
    list_price    NUMBER(12,2),
    is_active     NUMBER(1)      DEFAULT 1,
    updated_at    TIMESTAMP      NOT NULL
)
/
CREATE TABLE price_list (
    price_id      NUMBER(12)     PRIMARY KEY,
    product_id    NUMBER(12)     NOT NULL REFERENCES products(product_id),
    currency      VARCHAR2(3)    NOT NULL,
    unit_price    NUMBER(12,2)   NOT NULL,
    valid_from    DATE           NOT NULL,
    valid_to      DATE,
    updated_at    TIMESTAMP      NOT NULL
)
/
CREATE TABLE orders (
    order_id      NUMBER(12)     PRIMARY KEY,
    customer_id   NUMBER(12)     NOT NULL REFERENCES customers(customer_id),
    order_ts      TIMESTAMP      NOT NULL,
    status        VARCHAR2(20)   NOT NULL,
    currency      VARCHAR2(3)    NOT NULL,
    channel       VARCHAR2(20),
    updated_at    TIMESTAMP      NOT NULL
)
/
CREATE TABLE order_lines (
    order_line_id NUMBER(12)     PRIMARY KEY,
    order_id      NUMBER(12)     NOT NULL REFERENCES orders(order_id),
    product_id    NUMBER(12)     NOT NULL REFERENCES products(product_id),
    quantity      NUMBER(6)      NOT NULL,
    unit_price    NUMBER(12,2)   NOT NULL,
    discount_pct  NUMBER(5,2)    DEFAULT 0,
    updated_at    TIMESTAMP      NOT NULL
)
/
CREATE TABLE quotes (
    quote_id      NUMBER(12)     PRIMARY KEY,
    customer_id   NUMBER(12)     NOT NULL REFERENCES customers(customer_id),
    product_id    NUMBER(12)     NOT NULL REFERENCES products(product_id),
    quantity      NUMBER(6)      NOT NULL,
    quoted_price  NUMBER(12,2)   NOT NULL,
    status        VARCHAR2(20)   NOT NULL,
    created_at    TIMESTAMP      NOT NULL,
    expires_at    TIMESTAMP,
    updated_at    TIMESTAMP      NOT NULL
)
/
CREATE TABLE subscriptions (
    subscription_id NUMBER(12)   PRIMARY KEY,
    customer_id   NUMBER(12)     NOT NULL REFERENCES customers(customer_id),
    product_id    NUMBER(12)     NOT NULL REFERENCES products(product_id),
    plan          VARCHAR2(20)   NOT NULL,
    mrr           NUMBER(12,2)   NOT NULL,
    status        VARCHAR2(20)   NOT NULL,
    start_date    DATE           NOT NULL,
    end_date      DATE,
    updated_at    TIMESTAMP      NOT NULL
)
/
CREATE INDEX ix_orders_updated ON orders(updated_at)
/
CREATE INDEX ix_order_lines_updated ON order_lines(updated_at)
/
CREATE INDEX ix_customers_updated ON customers(updated_at)
/

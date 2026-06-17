-- StarHarbour / BeanFlow — Cassandra schema (query-first design)
--
-- One table per access pattern (Q1..Q7). Data is denormalized on purpose:
-- in Cassandra we model around queries, not entities, and never join at read
-- time. Each table below is annotated with the query ID it serves.

CREATE KEYSPACE IF NOT EXISTS starharbour
    WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};

USE starharbour;

-- ---------------------------------------------------------------- Q1
-- Q1: show a customer's order history, most recent order first.
-- Partition = one customer; clustered by time DESC so "newest first" is the
-- natural read order.
CREATE TABLE IF NOT EXISTS orders_by_customer (
    customer_id    uuid,
    order_ts       timestamp,
    order_id       uuid,
    store_id       uuid,
    status         text,
    total_amount   decimal,
    payment_method text,
    PRIMARY KEY ((customer_id), order_ts, order_id)
) WITH CLUSTERING ORDER BY (order_ts DESC, order_id ASC);

-- ---------------------------------------------------------------- Q2
-- Q2: show all line items for a given order.
-- Partition = one order (~3 items), so the whole order is one fast read.
CREATE TABLE IF NOT EXISTS order_items_by_order (
    order_id     uuid,
    product_id   uuid,
    product_name text,        -- denormalized from products (no join at read)
    quantity     int,
    unit_price   decimal,
    PRIMARY KEY ((order_id), product_id)
);

-- ---------------------------------------------------------------- Q3
-- Q3: look up a customer profile by customer_id.
CREATE TABLE IF NOT EXISTS customers_by_id (
    customer_id    uuid PRIMARY KEY,
    full_name      text,
    email          text,
    phone          text,
    signup_date    date,
    loyalty_tier   text,
    loyalty_points int
);

-- ---------------------------------------------------------------- Q4
-- Q4: look up a customer profile by email (used at login).
-- Alternate-key table: a dedicated query table instead of a secondary index.
CREATE TABLE IF NOT EXISTS customers_by_email (
    email          text PRIMARY KEY,
    customer_id    uuid,
    full_name      text,
    phone          text,
    signup_date    date,
    loyalty_tier   text,
    loyalty_points int
);

-- ---------------------------------------------------------------- Q5
-- Q5: list all orders at a given store on a given day, newest first.
-- Partition = (store, day) so a busy store's orders are split per day and
-- never grow without bound.
CREATE TABLE IF NOT EXISTS orders_by_store_day (
    store_id       uuid,
    order_day      date,
    order_ts       timestamp,
    order_id       uuid,
    customer_id    uuid,
    employee_id    uuid,
    status         text,
    total_amount   decimal,
    payment_method text,
    PRIMARY KEY ((store_id, order_day), order_ts, order_id)
) WITH CLUSTERING ORDER BY (order_ts DESC, order_id ASC);

-- ---------------------------------------------------------------- Q6
-- Q6: show the top-selling products for a store in a given month.
-- Counter table incremented once per line item at sale time. The partition
-- (store, month) holds at most ~300 rows (one per SKU), so the app reads the
-- whole partition and sorts by units_sold to get the top sellers.
CREATE TABLE IF NOT EXISTS product_sales_by_store_month (
    store_id    uuid,
    sales_month text,         -- 'YYYY-MM'
    product_id  uuid,
    units_sold  counter,
    PRIMARY KEY ((store_id, sales_month), product_id)
);

-- Supporting reference table (NOT one of the 7 query tables): resolves product
-- names for Q6. ~300 rows total, fully cacheable. A counter table cannot hold
-- non-counter columns, so the name lives here.
CREATE TABLE IF NOT EXISTS products_by_id (
    product_id uuid PRIMARY KEY,
    name       text,
    category   text,
    size       text,
    price      decimal,
    is_active  boolean
);

-- ---------------------------------------------------------------- Q7
-- Q7: show all reviews for a product, newest first.
-- BUCKETED by month: a popular drink can attract hundreds of thousands of
-- reviews, which would be an unbounded partition on a single node. The bucket
-- caps each partition; reads go newest-bucket-first.
CREATE TABLE IF NOT EXISTS reviews_by_product (
    product_id    uuid,
    bucket        text,       -- 'YYYY-MM'
    review_ts     timestamp,
    review_id     uuid,
    customer_id   uuid,
    customer_name text,       -- denormalized
    rating        int,
    comment       text,
    PRIMARY KEY ((product_id, bucket), review_ts, review_id)
) WITH CLUSTERING ORDER BY (review_ts DESC, review_id ASC);

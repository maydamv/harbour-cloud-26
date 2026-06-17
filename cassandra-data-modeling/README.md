# StarHarbour — Cassandra data modeling (L7)

Query-first redesign of the StarHarbour relational schema for Apache Cassandra.

## Files
- **`schema.cql`** — `CREATE KEYSPACE` + one `CREATE TABLE` per access pattern
  (Q1–Q7), each commented with the query it serves.
- **`DESIGN.md`** — design rationale: query→table mapping, partition-size
  analysis, denormalization, decisions on the alternate key / aggregates /
  many-to-many, the write fan-out for a new order, and how updates are handled.
- **`docker-compose.yaml`** — the provided 3-node Cassandra 5.0 cluster.

## Run

```bash
# start the cluster (3 nodes; sequential, ~a few minutes)
docker compose up -d

# apply the schema once a node accepts CQL
docker exec -i cassandra-1 cqlsh < schema.cql

# check the tables
docker exec -i cassandra-1 cqlsh -e "USE starharbour; DESCRIBE TABLES;"
```

The keyspace uses `NetworkTopologyStrategy` with RF=3 on `datacenter1`, matching
the 3-node cluster. (Validated on a single node too — DDL applies cleanly, with
only the expected "RF 3 > 1 node" warning.)

## The 7 query tables

| Query | Table |
|-------|-------|
| Q1 customer order history (newest first) | `orders_by_customer` |
| Q2 line items for an order | `order_items_by_order` |
| Q3 customer by id | `customers_by_id` |
| Q4 customer by email (login) | `customers_by_email` |
| Q5 store's orders on a day (newest first) | `orders_by_store_day` |
| Q6 top-selling products for a store/month | `product_sales_by_store_month` (+ `products_by_id`) |
| Q7 product reviews (newest first, bucketed) | `reviews_by_product` |

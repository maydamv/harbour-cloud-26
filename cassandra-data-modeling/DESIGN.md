# StarHarbour — Cassandra design rationale

Query-first redesign of the normalized PostgreSQL schema for Apache Cassandra.
The guiding rule: **model around queries, not entities**, duplicate data instead
of joining, and keep every partition bounded (well under ~100 MB / ~100,000 rows).

## 1. Query → table → predicate mapping

| ID | Query | Table | Partition key | Clustering (order) |
|----|-------|-------|---------------|--------------------|
| Q1 | Customer's order history, newest first | `orders_by_customer` | `customer_id` | `order_ts DESC, order_id` |
| Q2 | All line items for an order | `order_items_by_order` | `order_id` | `product_id` |
| Q3 | Customer profile by id | `customers_by_id` | `customer_id` | — |
| Q4 | Customer profile by email (login) | `customers_by_email` | `email` | — |
| Q5 | Orders at a store on a day, newest first | `orders_by_store_day` | `(store_id, order_day)` | `order_ts DESC, order_id` |
| Q6 | Top-selling products for a store in a month | `product_sales_by_store_month` | `(store_id, sales_month)` | `product_id` (counter, sorted in app) |
| Q7 | Reviews for a product, newest first | `reviews_by_product` | `(product_id, bucket)` | `review_ts DESC, review_id` |

Every query reads from **one partition of one table**, with no joins and no
secondary indexes.

## 2. Partition-size analysis

Working at the scale from Section 2 of the brief (1,500 stores, 300 SKUs,
8M customers, 1,200 orders/store/day, ~3 items/order).

| Table | One partition holds | Rows / partition | Bounded? |
|-------|---------------------|------------------|----------|
| `orders_by_customer` | one customer's orders, all time | a daily buyer ≈ 365×years; ~hundreds to a few thousand | Yes (< 100k). Bucket by year only if a customer could ever exceed it |
| `order_items_by_order` | one order's items | ~3 | Yes, tiny |
| `customers_by_id` | one customer | 1 | Yes |
| `customers_by_email` | one email | 1 | Yes |
| `orders_by_store_day` | one store on one day | ~1,200 | Yes (the day caps it) |
| `product_sales_by_store_month` | one store in one month | ≤ 300 (one per SKU) | Yes (SKU count caps it) |
| `reviews_by_product` | one product in one month | popular drink: thousands–tens of thousands | Yes, **via the month bucket** |

**Unbounded partition that had to be redesigned:** reviews. Keyed by
`product_id` alone, a popular drink with hundreds of thousands of reviews would
pile them all onto one node forever. Adding a **month bucket** to the partition
key (`(product_id, bucket)`) caps each partition. Assumption: monthly buckets
keep even a viral product under the limit; if a single product exceeded
~100k reviews/month we'd switch to weekly buckets.

## 3. Denormalization — what is duplicated and why

| Duplicated data | Lives in | Why |
|-----------------|----------|-----|
| Customer profile fields | `customers_by_id` **and** `customers_by_email` | Serve Q3 and Q4 as single-partition lookups without a secondary index |
| Order summary (`store_id`, `status`, `total_amount`, `payment_method`) | `orders_by_customer` **and** `orders_by_store_day` | Q1 and Q5 each read their own table; no join back to an orders table |
| `product_name` | `order_items_by_order` (and `products_by_id`) | Show the order without joining to products |
| `customer_name` | `reviews_by_product` | Show the reviewer's name without joining to customers |

The trade-off of duplication is that an update must touch every copy (see §6).

## 4. Decisions called out by the brief

**Alternate key (Q4, by email).** Modeled as its own table `customers_by_email`,
not as a secondary index on `customers_by_id`. A secondary index on a
high-cardinality column over an 8M-row table scatters the query across the whole
cluster; a dedicated query table makes login a single-partition point lookup.
Cost: profile changes must be written to both tables, and an email change is a
delete-old-row + insert-new-row (email is the partition key).

**Aggregates (Q6).** A `counter` column `units_sold`, incremented once per line
item at sale time, keyed by `(store_id, sales_month)` + `product_id`. The
partition holds at most ~300 rows (the SKU count), so the app reads the whole
partition and sorts by `units_sold` to get the top sellers — cheap and bounded.
Caveat: **counters are not idempotent**, so an at-least-once retry can
double-count. That's acceptable for a near-real-time leaderboard; if the numbers
must be exact, recompute the monthly aggregate from the immutable order data in
batch instead.

**Many-to-many (`product_supplier`).** None of Q1–Q7 query suppliers, inventory
or employees, so — being strictly query-first — we **do not model them**. If a
"suppliers for a product" / "products from a supplier" query appears later, we'd
add two tables (one per direction), duplicating the link both ways. Modeling
them now would be tables nobody reads.

## 5. Write fan-out for a new order

Creating one order with ~3 line items writes to **4 tables**:

| Table | Rows written |
|-------|--------------|
| `orders_by_customer` (Q1) | 1 |
| `orders_by_store_day` (Q5) | 1 |
| `order_items_by_order` (Q2) | ~3 (one per line item) |
| `product_sales_by_store_month` (Q6) | ~3 counter increments |

The two order rows + the item rows can go in a single `LOGGED BATCH` for
atomicity; the **counter** increments must be a separate statement, because
counter and non-counter tables can't share an atomic batch. This write
amplification is the deliberate cost of read-optimized, denormalized tables.

## 6. How updates are handled (application perspective)

- **Loyalty points / tier / phone change:** update both `customers_by_id` and
  `customers_by_email` (the profile is duplicated).
- **Email change:** delete the old row in `customers_by_email`, insert the new
  one (email is the partition key), and update the `email` column in
  `customers_by_id`.
- **Order status change (pending → paid → done):** update the matching row in
  both `orders_by_customer` (addressed by `customer_id`, `order_ts`, `order_id`)
  and `orders_by_store_day` (addressed by `store_id`, `order_day`, `order_ts`,
  `order_id`). We keep those identifiers on the order so both rows are reachable.
- **Product price / name change:** update `products_by_id`. Past orders keep the
  `unit_price` and `product_name` captured at sale time on purpose (history must
  not change retroactively).
- **Reviews:** treated as immutable; an edit overwrites the same
  `(product_id, bucket, review_ts, review_id)` row.

## 7. Consistency note

The cluster is RF=3 in `datacenter1`. For the read paths (profile, history,
menu) `QUORUM` reads/writes give strong consistency (R + W > RF). The Q6
leaderboard can run at a lower level (e.g. `ONE`) since a slightly stale count
is acceptable — the same like-counter-vs-bank-balance trade-off from the theory.

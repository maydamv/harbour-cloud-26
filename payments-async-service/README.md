# Async sharded payments service

Homework 1 sent each payment synchronously. This service turns that into an
**asynchronous, database-backed** flow, and stores payments in a **sharded**
relational database (Postgres).

## What it does

1. `POST /requests` — receives a bulk batch of payments, stores them in the
   database and immediately returns a **request id** (HTTP 202). It does not
   wait for the payments to be sent.
2. `GET /requests/{id}` — the client polls the status of that request by id.
3. A **background worker** takes the stored payments and, for each one,
   creates an entry in the **remote system** (the StarHarbour Payments Service
   from homework 1). When every payment of a request is processed, the request
   is marked `DONE`.

## Sharding

- The **payments** table is spread across **more than one Postgres instance**
  (2 by default). Each payment is routed by `md5(payment_id) % NUM_SHARDS`.
- The number of shards is **statically configurable** via `NUM_SHARDS` (no
  resharding is implemented, as the task allows).
- The small **requests** (job) table lives on a single shard (`META_SHARD`);
  the status endpoint fans out across all shards to aggregate progress.

## Architecture

```
  client ── POST /requests ─────────▶ FastAPI ──┐ store payments (PENDING),
         ◀── { requestId } (202) ───────────────┘ routed across shards
                                            ┌───────────────┬───────────────┐
                                            │ shard0 :5433  │ shard1 :5434  │  payments
                                            │ + requests    │               │
                                            └───────────────┴───────────────┘
  client ── GET /requests/{id} ────▶ FastAPI  (reads all shards → status)

  worker (thread): claim PENDING ─▶ POST to remote StarHarbour (:9091) ─▶ DONE
```

Idempotency: the `payment_id` is used as the `Idempotency-Key` sent to the
remote system, so a retry after a crash/timeout never creates a duplicate.

## Run

Requires the remote StarHarbour service running (homework 1) on `:9091`, plus:

```bash
# 1. start the two Postgres shards
docker compose up -d

# 2. install deps
pip install -r requirements.txt

# 3. start the API (auto-creates tables, starts the worker)
#    note: bind 127.0.0.1 and pick a free port (8000 is often taken)
uvicorn app.main:app --host 127.0.0.1 --port 8088

# 4. in another terminal, send the sample CSV as one bulk request
python send_bulk.py ../coffee-place-client/payments_sample.csv store-async-1
```

### Configuration (env vars)

| Var | Default | Meaning |
|-----|---------|---------|
| `NUM_SHARDS` | `2` | number of database shards (static) |
| `SHARD_0_DSN`, `SHARD_1_DSN`, ... | localhost:5433, 5434 | per-shard connection string |
| `REMOTE_BASE_URL` | `http://localhost:9091` | the remote system (Toxiproxy → StarHarbour) |
| `REMOTE_MAX_ATTEMPTS` | `5` | retries before a payment is marked FAILED |
| `WORKER_BATCH` | `25` | payments claimed per shard per loop |

## Inspecting the shards

```bash
# count payments on each shard — should be split, not all on one
docker compose exec shard0 psql -U coffee -d coffee -c "SELECT status, count(*) FROM payments GROUP BY status;"
docker compose exec shard1 psql -U coffee -d coffee -c "SELECT status, count(*) FROM payments GROUP BY status;"
```

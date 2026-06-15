"""Async payments API.

POST /requests   -> stores a bulk batch (sharded), returns a request id at once
GET  /requests/{id} -> current status of that request
GET  /health

The actual sending to the remote system happens in the background worker.
"""
import uuid
from collections import defaultdict
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from . import config, db, worker

VALID_COFFEE_TYPES = {
    "ESPRESSO", "DOUBLE_ESPRESSO", "AMERICANO", "LATTE", "CAPPUCCINO",
    "FLAT_WHITE", "MOCHA", "CORTADO", "MACCHIATO", "COLD_BREW",
}


class PaymentIn(BaseModel):
    coffeeType: str
    price: float
    currency: str
    loyaltyCardId: str


class BulkRequest(BaseModel):
    storeId: str
    payments: list[PaymentIn]


def validate_payment(p: PaymentIn):
    """Return an error message if the payment is invalid, else None."""
    if p.coffeeType.upper() not in VALID_COFFEE_TYPES:
        return f"invalid coffeeType: {p.coffeeType}"
    if p.price <= 0:
        return "price must be greater than zero"
    currency = p.currency.upper()
    if not (len(currency) == 3 and currency.isalpha()):
        return "currency must be a 3-letter code"
    if not p.loyaltyCardId.strip():
        return "loyaltyCardId is required"
    return None


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_pools()
    db.init_schema()
    worker.start()
    yield
    worker.stop()
    db.close_pools()


app = FastAPI(title="Coffee Place — async sharded payments", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok", "shards": config.NUM_SHARDS}


@app.post("/requests", status_code=202)
def create_request(req: BulkRequest):
    if not req.payments:
        raise HTTPException(status_code=400, detail="payments must not be empty")

    request_id = str(uuid.uuid4())

    # 1) record the job on the meta shard
    with db.shard_conn(config.META_SHARD) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO requests (request_id, store_id, total, status) VALUES (%s, %s, %s, 'PENDING')",
            (request_id, req.storeId, len(req.payments)),
        )

    # 2) route each payment to its shard; invalid ones are stored as FAILED
    rows_by_shard = defaultdict(list)
    for p in req.payments:
        payment_id = str(uuid.uuid4())
        shard = db.shard_for(payment_id)
        err = validate_payment(p)
        rows_by_shard[shard].append((
            payment_id, request_id, req.storeId, p.coffeeType.upper(),
            float(p.price), p.currency.upper(), p.loyaltyCardId,
            "FAILED" if err else "PENDING", err,
        ))

    for shard, rows in rows_by_shard.items():
        with db.shard_conn(shard) as conn, conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO payments
                   (payment_id, request_id, store_id, coffee_type, price,
                    currency, loyalty_card_id, status, last_error)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                rows,
            )

    distribution = {i: len(rows_by_shard.get(i, [])) for i in range(config.NUM_SHARDS)}
    return {"requestId": request_id, "total": len(req.payments), "shardDistribution": distribution}


@app.get("/requests/{request_id}")
def get_request(request_id: str):
    with db.shard_conn(config.META_SHARD) as conn:
        cur = db.dict_cursor(conn)
        cur.execute(
            "SELECT request_id, store_id, total, status, created_at FROM requests WHERE request_id=%s",
            (request_id,),
        )
        request_row = cur.fetchone()
    if request_row is None:
        raise HTTPException(status_code=404, detail="unknown request id")

    # fan out to every shard and aggregate payment statuses
    counts = {"PENDING": 0, "PROCESSING": 0, "DONE": 0, "FAILED": 0}
    for shard in range(config.NUM_SHARDS):
        with db.shard_conn(shard) as conn:
            cur = db.dict_cursor(conn)
            cur.execute(
                "SELECT status, COUNT(*) AS c FROM payments WHERE request_id=%s GROUP BY status",
                (request_id,),
            )
            for row in cur.fetchall():
                counts[row["status"]] = counts.get(row["status"], 0) + row["c"]

    return {
        "requestId": request_id,
        "status": request_row["status"],
        "total": request_row["total"],
        "done": counts["DONE"],
        "pending": counts["PENDING"] + counts["PROCESSING"],
        "failed": counts["FAILED"],
    }

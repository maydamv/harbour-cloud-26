"""Database access and shard routing.

Each shard is an independent Postgres instance. The payments table exists on
every shard; the requests table lives only on the META_SHARD. A payment is
routed to a shard by a stable hash of its payment_id.
"""
import contextlib
import hashlib

from psycopg2.pool import ThreadedConnectionPool
from psycopg2.extras import RealDictCursor

from . import config

# One connection pool per shard, indexed by shard number.
_pools: dict = {}

PAYMENTS_DDL = """
CREATE TABLE IF NOT EXISTS payments (
    payment_id        UUID PRIMARY KEY,
    request_id        UUID NOT NULL,
    store_id          TEXT NOT NULL,
    coffee_type       TEXT NOT NULL,
    price             NUMERIC(12, 2) NOT NULL,
    currency          TEXT NOT NULL,
    loyalty_card_id   TEXT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'PENDING',  -- PENDING / PROCESSING / DONE / FAILED
    remote_payment_id TEXT,
    attempts          INT  NOT NULL DEFAULT 0,
    last_error        TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_payments_request ON payments(request_id);
CREATE INDEX IF NOT EXISTS idx_payments_status  ON payments(status);
"""

REQUESTS_DDL = """
CREATE TABLE IF NOT EXISTS requests (
    request_id UUID PRIMARY KEY,
    store_id   TEXT NOT NULL,
    total      INT  NOT NULL,
    status     TEXT NOT NULL DEFAULT 'PENDING',  -- PENDING / DONE
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def init_pools():
    for i, dsn in enumerate(config.SHARD_DSNS):
        _pools[i] = ThreadedConnectionPool(minconn=1, maxconn=10, dsn=dsn)


def close_pools():
    for pool in _pools.values():
        pool.closeall()
    _pools.clear()


def init_schema():
    # payments table on every shard...
    for shard in range(config.NUM_SHARDS):
        with shard_conn(shard) as conn, conn.cursor() as cur:
            cur.execute(PAYMENTS_DDL)
    # ...requests (job) table only on the meta shard.
    with shard_conn(config.META_SHARD) as conn, conn.cursor() as cur:
        cur.execute(REQUESTS_DDL)


def shard_for(key: str) -> int:
    """Map a key to a shard with a STABLE hash.

    We deliberately do NOT use Python's built-in hash(): it is salted per
    process, so the same key would land on different shards across restarts.
    md5 gives a deterministic distribution.
    """
    digest = hashlib.md5(key.encode("utf-8")).hexdigest()
    return int(digest, 16) % config.NUM_SHARDS


@contextlib.contextmanager
def shard_conn(shard: int):
    """Borrow a connection for a shard, commit on success, roll back on error."""
    pool = _pools[shard]
    conn = pool.getconn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def dict_cursor(conn):
    return conn.cursor(cursor_factory=RealDictCursor)

"""Static configuration, read from environment variables.

Everything here is set once at startup. The number of shards is configured
statically (NUM_SHARDS) — there is no resharding at runtime, as the task
allows.
"""
import os

# --- Sharding ---------------------------------------------------------------
# How many database shards the payments table is spread across. Configured
# statically; to add a shard you bump this AND provide its DSN below.
NUM_SHARDS = int(os.getenv("NUM_SHARDS", "2"))


def _shard_dsn(i: int) -> str:
    # Default: the docker-compose Postgres shards on localhost:5433, 5434, ...
    return os.getenv(
        f"SHARD_{i}_DSN",
        f"postgresql://coffee:coffee@localhost:{5433 + i}/coffee",
    )


# Connection string per shard, indexed by shard number.
SHARD_DSNS = [_shard_dsn(i) for i in range(NUM_SHARDS)]

# The small `requests` (job) table lives on a single shard; the payments
# themselves are spread across ALL shards.
META_SHARD = 0

# --- Remote system (the StarHarbour Payments Service from homework 1) -------
REMOTE_BASE_URL = os.getenv("REMOTE_BASE_URL", "http://localhost:9091")
REMOTE_TIMEOUT = float(os.getenv("REMOTE_TIMEOUT", "3.0"))
REMOTE_MAX_ATTEMPTS = int(os.getenv("REMOTE_MAX_ATTEMPTS", "5"))

# --- Background worker ------------------------------------------------------
WORKER_POLL_SECONDS = float(os.getenv("WORKER_POLL_SECONDS", "1.0"))
WORKER_BATCH = int(os.getenv("WORKER_BATCH", "25"))

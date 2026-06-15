#!/usr/bin/env python3
"""Demo client: send a CSV as one bulk request, then poll its status.

    python send_bulk.py ../coffee-place-client/payments_sample.csv store-async-1
"""
import csv
import json
import sys
import time
import os
from urllib import request

API = os.getenv("API_URL", "http://127.0.0.1:8088")


def main():
    csv_file = sys.argv[1]
    store_id = sys.argv[2] if len(sys.argv) > 2 else "store-async-1"

    payments = []
    with open(csv_file, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            payments.append({
                "coffeeType": row["coffeeType"],
                "price": float(row["price"]) if row["price"].strip() else 0,
                "currency": row["currency"],
                "loyaltyCardId": row["loyaltyCardId"],
            })

    body = json.dumps({"storeId": store_id, "payments": payments}).encode("utf-8")
    req = request.Request(f"{API}/requests", data=body,
                          headers={"Content-Type": "application/json"}, method="POST")
    with request.urlopen(req) as resp:
        created = json.loads(resp.read())

    request_id = created["requestId"]
    print(f"submitted {created['total']} payments")
    print(f"request id : {request_id}")
    print(f"shard split: {created['shardDistribution']}")
    print("polling status...")

    while True:
        with request.urlopen(f"{API}/requests/{request_id}") as resp:
            status = json.loads(resp.read())
        print(f"  status={status['status']}  done={status['done']} "
              f"pending={status['pending']} failed={status['failed']}")
        if status["status"] == "DONE":
            break
        time.sleep(1)
    print("finished.")


if __name__ == "__main__":
    main()

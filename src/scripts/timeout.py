#!/usr/bin/env python3
"""Stop mock delivery, prove timeout releases the hold, then send a late success."""
import json
import os
import subprocess

from smoke import auth_webhook, checkout, eventually, expect, order_status, reserve, setup, stock_read

def compose(*args):
    return subprocess.run(["docker", "compose", *args], check=True, text=True, capture_output=True).stdout

def run():
    timeout = int(os.getenv("PAYMENT_TIMEOUT_SECONDS", "25"))
    compose("stop", "payment")
    try:
        store, [owner] = setup(1)
        hold = expect(reserve(store, owner), 200, 201)["reservation_id"]
        order = expect(checkout(hold, owner, "timeout"), 200, 201, 202)["id"]
        eventually(lambda: order_status(order, owner), "CANCELLED", seconds=timeout + 10)
        eventually(lambda: stock_read(store), 1)
        expect(auth_webhook(order, "SUCCEEDED"), 200)
        assert order_status(order, owner) == "CANCELLED"
    finally:
        compose("start", "payment")
    def refunded():
        sql = f"SELECT refunded::text FROM worker.payments WHERE order_id='{order}'"
        return compose("exec", "-T", "postgres", "psql", "-U", "blinkut", "-d", "blinkut", "-Atc", sql).strip()
    assert order.isalnum(), "unexpected order ID shape"
    eventually(refunded, "true", seconds=10)
    return {"payment_timeout_seconds": timeout, "order_status": "CANCELLED", "stock_restored": 1,
            "late_success_refunded": True}

if __name__ == "__main__":
    print(json.dumps(run(), indent=2))

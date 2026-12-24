#!/usr/bin/env python3
"""Exercise Blinkut's public contract against a running eval-enabled deployment."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import json
import os
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

BASE = os.getenv("BASE_URL", "http://127.0.0.1:8088").rstrip("/")
SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
PRODUCT = "festival-snack"

def call(path, body=None, token=None, key=None, headers=None, raw=None):
    headers = dict(headers or {})
    if token:
        headers["Authorization"] = "Bearer " + token
    if key:
        headers["Idempotency-Key"] = key
    if body is not None or raw is not None:
        headers["Content-Type"] = "application/json"
    payload = json.dumps(body).encode() if body is not None else raw
    request = Request(BASE + path, data=payload, headers=headers)
    try:
        response = urlopen(request, timeout=5)
    except HTTPError as err:
        response = err
    with response:
        data = response.read()
        return response.status, json.loads(data) if data else {}, response.headers

def expect(response, *statuses):
    status, data, _ = response
    assert status in statuses, f"expected {statuses}, received {status}: {data}"
    return data

def setup(stock, users=1):
    store = "smoke-" + uuid4().hex[:12]
    seeded = expect(call("/api/eval/setup", {
        "store_id": store, "product_id": PRODUCT, "stock": stock, "users": users,
    }), 200)
    return store, [user["token"] for user in seeded["users"]]

def reserve(store, token, qty=1, key=None):
    return call("/api/cart/reserve", {
        "store_id": store, "product_id": PRODUCT, "qty": qty,
    }, token, key)

def checkout(reservation, token, key):
    return call("/api/checkout", {"reservation_id": reservation}, token, key)

def auth_webhook(order, status, event=None, signature=True, age=0):
    raw = json.dumps({"event_id": event or uuid4().hex, "order_id": order, "status": status},
                     separators=(",", ":")).encode()
    stamp = str(int(time.time()) - age)
    digest = hmac.new(SECRET.encode(), stamp.encode() + b"." + raw, hashlib.sha256).hexdigest()
    return call("/api/payments/webhook", raw=raw, headers={
        "X-Signature": f"t={stamp},v1={digest if signature else '0' * 64}",
    })

def eventually(fn, wanted, seconds=7):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        actual = fn()
        if actual == wanted:
            return
        time.sleep(.05)
    raise AssertionError(f"expected eventual result {wanted!r}, received {actual!r}")

def stock_read(store):
    response = expect(call(f"/api/stores/{store}/products"), 200)
    matches = [p for p in response["products"] if p["product_id"] == PRODUCT]
    return matches[0]["available"] if matches else None

def order_status(order, token):
    return expect(call(f"/api/orders/{order}", token=token), 200)["status"]

def run(ttl):
    expect(call("/healthz"), 200)
    store, users = setup(23, 192)
    expect(reserve(store, None), 401)
    expect(reserve(store, users[0], qty=0), 400)
    expect(reserve(store, users[0], qty=24), 409)
    with ThreadPoolExecutor(max_workers=80) as pool:
        responses = list(pool.map(lambda user: reserve(store, user), users))
    winners = []
    for user, response in zip(users, responses):
        data = expect(response, 200, 201, 409, 429)
        status, _, headers = response
        if status in (200, 201):
            winners.append((user, data["reservation_id"]))
        if status == 429:
            assert headers.get("Retry-After")
    assert len(winners) == 23, f"expected 23 winners, got {len(winners)}"
    assert len({reservation for _, reservation in winners}) == 23
    eventually(lambda: stock_read(store), 0)

    success_store, [owner, stranger] = setup(1, 2)
    with ThreadPoolExecutor(max_workers=6) as pool:
        same = list(pool.map(lambda _: expect(reserve(success_store, owner, key="reserve-once"), 200, 201), range(6)))
    reservation = same[0]["reservation_id"]
    assert all(item["reservation_id"] == reservation for item in same)
    expect(reserve(success_store, owner, qty=2, key="reserve-once"), 409)

    with ThreadPoolExecutor(max_workers=8) as pool:
        same = list(pool.map(lambda _: expect(checkout(reservation, owner, "same-order"), 200, 201, 202), range(8)))
    order = same[0]["id"]
    assert all(item["id"] == order for item in same)
    assert expect(checkout(reservation, owner, "other-key"), 200, 201, 202)["id"] == order
    expect(checkout(uuid4().hex, owner, "same-order"), 409)
    expect(call(f"/api/orders/{order}", token=stranger), 404)
    expect(auth_webhook(order, "SUCCEEDED", signature=False), 401)
    expect(auth_webhook(order, "SUCCEEDED", age=600), 401)
    event = "smoke:" + uuid4().hex
    with ThreadPoolExecutor(max_workers=5) as pool:
        list(pool.map(lambda _: expect(auth_webhook(order, "SUCCEEDED", event), 200), range(5)))
    expect(auth_webhook(order, "FAILED", event), 409)
    eventually(lambda: order_status(order, owner), "CONFIRMED")
    expect(reserve(success_store, owner), 409)

    failed_store, [owner] = setup(1)
    held = expect(reserve(failed_store, owner), 200, 201)["reservation_id"]
    failed = expect(checkout(held, owner, "failure"), 200, 201, 202)["id"]
    expect(auth_webhook(failed, "FAILED"), 200)
    eventually(lambda: order_status(failed, owner), "CANCELLED")
    eventually(lambda: stock_read(failed_store), 1)
    expect(auth_webhook(failed, "SUCCEEDED"), 200)
    assert order_status(failed, owner) == "CANCELLED"
    expect(reserve(failed_store, owner), 200, 201)

    if ttl:
        expiry_store, [owner] = setup(1)
        expect(reserve(expiry_store, owner), 200, 201)
        eventually(lambda: stock_read(expiry_store), 0)
        eventually(lambda: stock_read(expiry_store), 1, seconds=ttl + 5)
        expect(reserve(expiry_store, owner), 200, 201)

    return {"oversell_count": len(winners) - 23, "accepted": len(winners), "attempts": len(users),
            "catalog_convergence": "passed", "checkout_idempotency": "passed",
            "reserve_idempotency": "passed", "signed_webhook_replay": "passed",
            "compensation": "passed", "expiry": "passed" if ttl else "not exercised"}

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ttl", type=int, default=0, help="Also exercise a configured reservation TTL in seconds.")
    args = parser.parse_args()
    print(json.dumps(run(args.ttl), indent=2))

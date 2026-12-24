#!/usr/bin/env python3
"""Verify nearest-store fallback and sales-velocity recommendations."""
import json

from smoke import auth_webhook, call, checkout, eventually, expect, order_status, setup

def run():
    _, [owner] = setup(0)
    def full_products():
        data = expect(call("/api/stores/demo-001/products"), 200)
        return [row for row in data["products"] if row["available"] == 5]
    eventually(lambda: bool(full_products()), True, seconds=25)
    item = {"product_id": full_products()[0]["product_id"], "qty": 5,
            "latitude": 12.906, "longitude": 77.53}
    first = expect(call("/api/cart/reserve-nearest", item, owner), 201)
    assert first["store_id"] == "demo-001", first
    order = expect(checkout(first["reservation_id"], owner, "nearby-confirmation"), 202)["id"]
    expect(auth_webhook(order, "SUCCEEDED"), 200)
    eventually(lambda: order_status(order, owner), "CONFIRMED")
    item["qty"] = 1
    next_store = expect(call("/api/cart/reserve-nearest", item, owner), 201)
    assert next_store["store_id"] != first["store_id"], next_store
    suggestion = {}
    def suggested():
        data = expect(call("/api/stores/demo-001/restock"), 200)
        for row in data["suggestions"]:
            if row["product_id"] == item["product_id"]:
                suggestion.update(row)
                return row["suggested_qty"] >= 10
        return False
    eventually(suggested, True, seconds=15)
    return {"closest_store": first["store_id"], "fallback_store": next_store["store_id"],
            "order_status": "CONFIRMED", "restock_suggestion": suggestion}

if __name__ == "__main__":
    print(json.dumps(run(), indent=2))

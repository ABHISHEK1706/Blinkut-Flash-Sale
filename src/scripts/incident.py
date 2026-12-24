#!/usr/bin/env python3
"""Generate a brief checkout incident and query the copilot for its evidence."""
from datetime import datetime, timezone
import json
import subprocess
import time

from smoke import checkout, expect, reserve, setup

def compose(*args):
    return subprocess.run(["docker", "compose", *args], check=True, text=True, capture_output=True).stdout

def run():
    store, [owner] = setup(1)
    reservation = expect(reserve(store, owner), 201)["reservation_id"]
    # Let the initialized zero counters reach Prometheus first.
    time.sleep(3)
    compose("stop", "checkout")
    at = datetime.now(timezone.utc)
    try:
        for n in range(8):
            expect(checkout(reservation, owner, f"incident-{n}"), 503)
            time.sleep(.25)
    finally:
        compose("start", "checkout")
    time.sleep(4)
    report = json.loads(compose("run", "--rm", "-T", "ops", "why", "--at", at.isoformat(), "--minutes", "1"))
    assert report["logs_available"] and not report["query_errors"], report
    assert any(item["reason"] == "upstream_unavailable" for item in report["contributors"]), report
    assert any(item["labels"]["status"] == "503" and item["value"] > 0
               for item in report["signals"]["checkout_http_responses"]), report
    assert report["log_counts"].get("gateway:operation_failed:upstream_unavailable", 0) >= 8
    return report

if __name__ == "__main__":
    print(json.dumps(run(), indent=2))

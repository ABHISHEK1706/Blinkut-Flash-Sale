#!/usr/bin/env python3
"""Crash catalog after a stream delivery and confirm pending entries are recovered."""
import json
import os
import subprocess
import time

from smoke import eventually, setup, stock_read

def compose(*args, overrides=None):
    return subprocess.run(["docker", "compose", *args], check=True, text=True,
                          env={**os.environ, **(overrides or {})}, capture_output=True).stdout

def pending():
    raw = compose("exec", "-T", "redis", "redis-cli", "--raw", "XPENDING",
                  "blinkut:events:v1", "catalog")
    return int(raw.splitlines()[0])

def run():
    eventually(pending, 0, seconds=15)
    compose("up", "-d", "--no-deps", "--force-recreate", "catalog",
            overrides={"CHAOS_CATALOG_ACK_DELAY_MS": "15000"})
    try:
        store, _ = setup(17)
        eventually(lambda: pending() > 0, True, seconds=10)
        before = pending()
        compose("kill", "-s", "SIGKILL", "catalog")
        after = pending()
        assert after > 0, "no pending delivery survived the crash"
    finally:
        compose("up", "-d", "--no-deps", "--force-recreate", "catalog",
                overrides={"CHAOS_CATALOG_ACK_DELAY_MS": "0"})
    start = time.monotonic()
    eventually(pending, 0, seconds=12)
    eventually(lambda: stock_read(store), 17, seconds=8)
    return {"consumer": "catalog", "signal": "SIGKILL", "pending_before_crash": before,
            "pending_after_crash": after, "pending_after_recovery": pending(),
            "catalog_available": stock_read(store), "recovery_seconds": round(time.monotonic() - start, 3)}

if __name__ == "__main__":
    print(json.dumps(run(), indent=2))

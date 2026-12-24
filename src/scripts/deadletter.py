#!/usr/bin/env python3
"""Quarantine a poison message and replay an archived, valid replacement."""
import json
from pathlib import Path
import subprocess
import tempfile

from smoke import eventually, setup, stock_read

def compose(*args):
    return subprocess.run(["docker", "compose", *args], check=True, text=True,
                          capture_output=True).stdout.strip()

def sql(query):
    return compose("exec", "-T", "postgres", "psql", "-U", "blinkut", "-d", "blinkut", "-Atc", query)

def run():
    store, _ = setup(3)
    eventually(lambda: stock_read(store), 3)
    stream_id = compose("exec", "-T", "redis", "redis-cli", "XADD", "blinkut:events:v1", "*", "event", "{")
    assert all(part.isdigit() for part in stream_id.split("-")), stream_id
    criteria = f"consumer='catalog' AND stream_id='{stream_id}'"
    eventually(lambda: sql(f"SELECT count(*) FROM bus.dead_letters WHERE {criteria}"), "1")
    assert store.removeprefix("smoke-").isalnum(), store
    event = sql(f"""
      SELECT jsonb_build_object(
        'id',id,'type',kind,'schema_version',1,'aggregate_key',aggregate_key,
        'correlation_id',correlation_id,'occurred_at',occurred_at,'data',data)
      FROM bus.outbox WHERE aggregate_key='{store}/festival-snack'
      ORDER BY id DESC LIMIT 1
    """)
    with tempfile.TemporaryDirectory(prefix="blinkut-replay-") as directory:
        file = Path(directory) / "corrected.json"
        file.write_text(event)
        file.chmod(0o644)
        compose("run", "--rm", "--no-deps", "-v", f"{file}:/tmp/corrected.json:ro",
                "-e", "REPLAY_EVENT_FILE=/tmp/corrected.json", "migrate",
                "replay-dead-letter", "catalog", stream_id)
    assert sql(f"SELECT (replayed_at IS NOT NULL)::text FROM bus.dead_letters WHERE {criteria}") == "true"
    assert stock_read(store) == 3
    return {"poison_stream_id": stream_id, "catalog_quarantined": True, "replay_recorded": True,
            "available_after_duplicate_snapshot": 3}

if __name__ == "__main__":
    print(json.dumps(run(), indent=2))

#!/usr/bin/env python3
"""Read-only incident investigation for Blinkut. Runs over MCP stdio or as a CLI."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from urllib.parse import urlencode
from urllib.request import urlopen

TOOL = {
    "name": "why_checkout_errors_spiked",
    "description": (
        "Compare checkout signals with the preceding window, correlate logs, and return likely "
        "contributors with trace IDs. Convert the user's incident time (e.g. 20:03) to RFC3339 "
        "using their specified timezone. With no time, inspect the most recent completed window."
    ),
    "inputSchema": {
        "type": "object",
        "properties": {
            "at": {"type": "string", "description": "RFC3339 incident time with timezone."},
            "minutes": {"type": "integer", "minimum": 1, "maximum": 30, "default": 4},
        },
        "additionalProperties": False,
    },
}

TRACE_TOOL = {
    "name": "trace_correlation_id",
    "description": (
        "Return every structured log line, across all services, that carries one correlation ID. "
        "Use it on IDs from why_checkout_errors_spiked to follow one request through gateway, "
        "checkout, inventory, payment and the event consumers."
    ),
    "inputSchema": {
        "type": "object",
        "properties": {
            "correlation_id": {"type": "string", "minLength": 1, "maxLength": 96},
            "limit": {"type": "integer", "minimum": 1, "maximum": 500, "default": 100},
        },
        "required": ["correlation_id"],
        "additionalProperties": False,
    },
}

# What each failure reason means, so the answer says why and not just what.
EXPLAIN = {
    "upstream_unavailable": "the gateway could not reach a backend service (crashed, restarting or overloaded)",
    "checkout_unavailable": "checkout could not write the order (database error or 800 ms timeout)",
    "checkout_busy": "load shedding: every checkout worker slot was busy, so requests got 429",
    "user_rate_limit": "load shedding: individual users exceeded their per-second request limit",
    "inventory_busy": "load shedding: the reserve query exceeded its 650 ms budget (hot stock row contention)",
    "waiting_room_full": "load shedding: the per-product waiting room was full or its wait expired",
    "inventory_rpc_retry": "the saga's calls to inventory failed or timed out and are being retried",
    "inventory_unavailable": "inventory could not reach the database",
    "payment_timeout": "orders were cancelled because no payment arrived before the deadline",
    "payment_failed": "the payment provider declined payments, so orders were compensated",
    "payment_webhook_retry": "the payment provider could not deliver webhooks to checkout",
    "webhook_unavailable": "checkout failed to record incoming payment webhooks",
    "invalid_webhook_signature": "webhooks arrived with bad or expired signatures",
    "outbox_publish_failed": "the relay could not publish events to Redis, so downstream steps stalled",
    "reservation_unavailable": "checkouts referenced reservations that had expired or been released",
    "event_delivery_retry": "event consumers failed to apply events and are retrying",
    "dead_letter": "events were quarantined in the dead-letter table",
    "saga_worker_failed": "the checkout saga worker hit database errors",
}
# Normal outcomes that are counted alongside failures but are not problems.
BENIGN = {"confirmed", "refunded", "stale_cache_served"}

def prom(query, at):
    host = os.getenv("PROMETHEUS_URL", "http://127.0.0.1:9098").rstrip("/")
    query_string = urlencode({"query": query, "time": at.timestamp()})
    with urlopen(f"{host}/api/v1/query?{query_string}", timeout=3) as response:
        data = json.load(response)
    if data["status"] != "success":
        raise RuntimeError(data.get("error", "Prometheus query failed"))
    return [{"labels": row["metric"], "value": round(float(row["value"][1]), 3)}
            for row in data["data"]["result"] if row["value"][1] not in ("NaN", "+Inf", "-Inf")]

def read_logs(start, end):
    signals = Counter()
    traces = {}
    log_dir = Path(os.getenv("LOG_DIR", "./ops/logs"))
    roles = {"checkout", "payment", "inventory", "gateway", "relay"}
    for path in sorted(log_dir.glob("*.jsonl")):
        if path.stem not in roles:
            continue
        # Limit each service to the last four MiB. Report any truncation in the result.
        with path.open("rb") as log:
            size = path.stat().st_size
            seek = max(0, size - 4 * 1024 * 1024)
            log.seek(seek)
            if seek:
                log.readline()
                signals["log_window_truncated"] += 1
            for line in log:
                try:
                    entry = json.loads(line)
                    ts = datetime.fromisoformat(entry["time"])
                    if not start <= ts <= end:
                        continue
                except (ValueError, TypeError, KeyError, UnicodeError):
                    continue
                reason = entry.get("reason")
                message = entry.get("msg", "")
                if not reason and entry.get("status", 0) in (429, 500, 502, 503, 504):
                    reason = f'http_{entry["status"]}'
                if not reason and message == "payment_decision" and entry.get("outcome") == "FAILED":
                    reason = "provider_decline"
                if not reason:
                    continue
                key = f'{entry.get("service", path.stem)}:{message}:{reason}'
                signals[key] += 1
                if entry.get("correlation_id") and len(traces.setdefault(key, [])) < 3:
                    traces[key].append(entry["correlation_id"])
    return dict(signals.most_common()), traces, str(log_dir), log_dir.is_dir()

def investigate(at=None, minutes=4):
    if not isinstance(minutes, int) or not 1 <= minutes <= 30:
        raise ValueError("minutes must be between 1 and 30")
    window = timedelta(minutes=minutes)
    if at:
        center = datetime.fromisoformat(at)
        if center.tzinfo is None:
            raise ValueError("at must include a timezone")
        end = min(center + window / 2, datetime.now(timezone.utc))
    else:
        end = datetime.now(timezone.utc)
    start = end - window
    span = f"{minutes}m"
    series = {
        "checkout_http_responses": f'sum by(status)(increase(blinkut_http_requests_total{{service="gateway",route="POST /api/checkout"}}[{span}]))',
        "checkout_p95_seconds": f'histogram_quantile(0.95,sum by(le)(rate(blinkut_http_duration_seconds_bucket{{service="gateway",route="POST /api/checkout"}}[{span}])))',
        "domain_outcomes": f'sum by(service,reason)(increase(blinkut_outcomes_total{{service=~"checkout|payment|inventory|relay|gateway"}}[{span}]))',
        "unavailable_scrape_fraction": f'1-avg_over_time(up{{job="blinkut"}}[{span}])',
    }
    current, baseline, errors = {}, {}, {}
    for name, query in series.items():
        try:
            current[name] = prom(query, end)
            baseline[name] = prom(query, start)
        except (OSError, RuntimeError, ValueError, KeyError) as err:
            errors[name] = str(err)
    log_counts, correlation_ids, log_dir, logs_available = read_logs(start, end)
    responses = current.get("checkout_http_responses", [])
    previous = baseline.get("checkout_http_responses", [])
    def counts(rows):
        return sum(row["value"] for row in rows if row["labels"].get("status", "").startswith("5"))
    server_now, server_before = counts(responses), counts(previous)
    shedding = sum(row["value"] for row in responses if row["labels"].get("status") == "429")
    def by_reason(rows):
        totals = Counter()
        for row in rows:
            reason = row["labels"].get("reason")
            if reason and reason not in BENIGN:
                totals[(row["labels"].get("service", "?"), reason)] += row["value"]
        return totals
    now_reasons = by_reason(current.get("domain_outcomes", []))
    before_reasons = by_reason(baseline.get("domain_outcomes", []))
    contributors = []
    for (service, reason), value in now_reasons.items():
        delta = value - before_reasons.get((service, reason), 0)
        log_hits = sum(count for key, count in log_counts.items()
                       if key.startswith(service + ":") and key.endswith(":" + reason))
        if delta <= 0 and not log_hits:
            continue
        hits = [ids for key, ids in correlation_ids.items() if key.endswith(":" + reason)]
        contributors.append({
            "service": service, "reason": reason, "metric_increase": round(value, 1),
            "change_vs_preceding_window": round(delta, 1), "log_entries": log_hits,
            "meaning": EXPLAIN.get(reason, "domain failure counter"),
            "example_correlation_ids": [i for ids in hits for i in ids][:3],
        })
    # Log-only signals (for example the gateway's upstream errors before a scrape lands).
    seen = {(c["service"], c["reason"]) for c in contributors}
    for key, count in log_counts.items():
        service, reason = key.split(":", 1)[0], key.rsplit(":", 1)[-1]
        if (service, reason) not in seen and reason in EXPLAIN:
            contributors.append({"service": service, "reason": reason, "metric_increase": 0,
                                 "change_vs_preceding_window": 0, "log_entries": count,
                                 "meaning": EXPLAIN[reason],
                                 "example_correlation_ids": correlation_ids.get(key, [])[:3]})
            seen.add((service, reason))
    contributors.sort(key=lambda c: (c["change_vs_preceding_window"], c["log_entries"]), reverse=True)
    if responses:
        answer = (f"Checkout 5xx rose from about {server_before:.1f} to {server_now:.1f} requests."
                  if server_now > server_before else
                  f"Checkout 5xx did not rise in this window ({server_before:.1f} before, {server_now:.1f} during).")
        answer += f" The gateway returned about {shedding:.1f} checkout 429 responses."
    else:
        answer = "No checkout response series was available for this window."
    if contributors:
        top = contributors[:3]
        answer += " Most likely causes, largest change first: " + "; ".join(
            f'{c["reason"]} in {c["service"]} (+{c["change_vs_preceding_window"]:.0f}, '
            f'{c["log_entries"]} log lines): {c["meaning"]}' for c in top) + "."
        ids = [i for c in top for i in c["example_correlation_ids"]]
        if ids:
            answer += f" Follow {ids[0]} with trace_correlation_id to see one affected request end to end."
    else:
        answer += " The available logs and metrics do not establish a cause."
    return {"answer": answer, "start": start.isoformat(), "end": end.isoformat(),
            "contributors": contributors, "signals": current, "preceding_window": baseline,
            "log_counts": log_counts, "correlation_ids": correlation_ids, "query_errors": errors,
            "log_directory": log_dir, "logs_available": logs_available}

def trace_logs(correlation_id, limit=100):
    if not isinstance(correlation_id, str) or not 1 <= len(correlation_id) <= 96:
        raise ValueError("correlation_id must be 1 to 96 characters")
    if not isinstance(limit, int) or not 1 <= limit <= 500:
        raise ValueError("limit must be between 1 and 500")
    log_dir = Path(os.getenv("LOG_DIR", "./ops/logs"))
    needle = correlation_id.encode()
    lines = []
    for path in sorted(log_dir.glob("*.jsonl")):
        with path.open("rb") as log:
            size = path.stat().st_size
            log.seek(max(0, size - 16 * 1024 * 1024))
            for line in log:
                if needle not in line:
                    continue
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if entry.get("correlation_id") == correlation_id:
                    lines.append(entry)
    lines.sort(key=lambda e: e.get("time", ""))
    services = sorted({e.get("service", "?") for e in lines})
    return {"correlation_id": correlation_id, "services": services, "entries": lines[:limit],
            "truncated": len(lines) > limit, "log_directory": str(log_dir)}

def respond(message):
    method = message.get("method")
    params = message.get("params", {})
    if "id" not in message:
        return None
    result = {"jsonrpc": "2.0", "id": message["id"]}
    if method == "initialize":
        result["result"] = {
            "protocolVersion": "2025-03-26",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "blinkut-ops", "version": "1.0.0"},
        }
    elif method == "ping":
        result["result"] = {}
    elif method == "tools/list":
        result["result"] = {"tools": [TOOL, TRACE_TOOL]}
    elif method == "tools/call" and params.get("name") == TOOL["name"]:
        try:
            report = investigate(**params.get("arguments", {}))
            result["result"] = {"content": [{"type": "text", "text": json.dumps(report)}]}
        except (ValueError, TypeError, OSError) as err:
            result["result"] = {"isError": True, "content": [{"type": "text", "text": str(err)}]}
    elif method == "tools/call" and params.get("name") == TRACE_TOOL["name"]:
        try:
            report = trace_logs(**params.get("arguments", {}))
            result["result"] = {"content": [{"type": "text", "text": json.dumps(report)}]}
        except (ValueError, TypeError, OSError) as err:
            result["result"] = {"isError": True, "content": [{"type": "text", "text": str(err)}]}
    else:
        result["error"] = {"code": -32601, "message": "Method or tool not found"}
    return result

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("mcp", "why", "trace"), nargs="?", default="mcp")
    parser.add_argument("--at")
    parser.add_argument("--id", help="correlation ID for the trace command")
    parser.add_argument("--minutes", type=int, default=4)
    args = parser.parse_args()
    if args.command == "why":
        print(json.dumps(investigate(args.at, args.minutes), indent=2))
        return
    if args.command == "trace":
        print(json.dumps(trace_logs(args.id or ""), indent=2))
        return
    for line in sys.stdin:
        try:
            result = respond(json.loads(line))
            if result is not None:
                print(json.dumps(result), flush=True)
        except (ValueError, TypeError, AttributeError):
            print(json.dumps({"jsonrpc": "2.0", "id": None,
                              "error": {"code": -32700, "message": "Invalid JSON-RPC"}}), flush=True)

if __name__ == "__main__":
    main()

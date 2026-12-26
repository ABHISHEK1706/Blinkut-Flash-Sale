# Live deployment evidence

Target: https://65-2-228-39.sslip.io on AWS EC2 `m7i-flex.large` (2 vCPU, 8 GB) in Mumbai, through Caddy TLS. k6 ran on a separate machine over the public internet (70 to 210 ms round trip), so every request includes TLS and network latency. Each run seeds 600 units of one product at a fresh store and 600 test users, then sends reserve requests at a constant arrival rate.

| Requested rate | Achieved | p95 | p99 | Unexpected errors | `429` shed | Units held | Oversell | Raw output |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1,000/s for 60 s | 844/s | 45 ms | 121 ms | 0.65% | 571 | 600 of 600 | 0 | [live-hot-1000.json](live-hot-1000.json) |
| 1,500/s for 20 s | 1,207/s | 526 ms | 941 ms | 2.69% | 59 | 600 of 600 | 0 | [live-hot-1500.json](live-hot-1500.json) |
| 3,500/s for 30 s | 670/s | 2,001 ms | 2,001 ms | 25.98% | 20 | 600 of 600 | 0 | [live-hot-3500.json](live-hot-3500.json) |

- **Sustainable rate on this host: about 850 to 1,200 requests/s.** During the 1,500/s run both vCPUs were 84 to 88% busy (`vmstat`), so the limit is the server's CPU (TLS, proxy hops and PostgreSQL on 2 cores), not the network.
- **At 3,500/s the host is overloaded.** Requests queue past k6's 2 s timeout, which counts them as errors; k6 saw 339 successful holds.
- **No oversell at any rate.** A database audit after the runs found exactly 600 reservations per test store, matching the 600 units of capacity, including the overloaded run (holds whose responses timed out still count). All holds later expired and returned their units, leaving `available + held + sold = capacity` for every store.
- The smoke test (contract, idempotency, signed webhook replay, compensation) and the bonus test (nearest store, fallback, restock) both passed against the live URL.

# Local deployment evidence

These tests ran through the live gateway on the same Docker network as the service stack. This measures end-to-end application behavior on the local Docker host. The public host may produce different results.

| Workload | Throughput | p95 | Unexpected HTTP error rate | Oversell |
| --- | ---: | ---: | ---: | ---: |
| One store, one product, 2,500 units | 3,497 reserve requests/s | 79.2 ms | 0% | 0 |
| Checkout with retry traffic across 480 eligible reservations | 3,200 checkout requests/s | 1.9 ms | 0% | 0 |
| Mixed sales with fresh checkouts and delayed webhooks | 500 reserve attempts/s, 633 total HTTP requests/s | 94.8 ms reserve, 6.6 ms checkout | 0% | 0 |

- [Hot-stock raw k6 output](k6-verified-hot-3500.json) shows 42,001 requests, 2,500 successful units, 31,686 sold-out results and 7,815 controlled `429` responses with `Retry-After`. No iterations were dropped. The initial [180 VU run](k6-hot-3500.json) saturated the load generator, and the [720 VU rerun](k6-hot-3500-v2.json) met its request target before the waiting-room deadline was tuned from 250 ms to 75 ms. [An earlier run at 75 ms](k6-final-hot-3500.json) reproduced the throughput with 79.6 ms p95.
- [Checkout retry raw k6 output](k6-final-checkout-3200.json) shows 38,400 requests with 406 controlled `429` responses and no dropped iterations. The DB audit found 480 orders, 480 payment records and 480 in-app notifications. It found 462 confirmed orders and 18 compensated cancellations.
- [Mixed raw k6 output](k6-final-mixed-500.json) shows 1,332 accepted checkouts on 1,300 initially available units. Failed payments make units available again, so historical reservation count can exceed stock. The [authoritative DB audit](stock-audit.json) shows 1,274 confirmed units, 26 available units, zero held units and a conserved inventory balance.
- [Contract and TTL check](smoke.json), [consumer failure/recovery](chaos.json) and [payment timeout and late refund](timeout.json) exercise the recovery paths. The chaos test observed one message still pending after SIGKILL and a drained pending list after restart. [The final broker build also passed a repeat crash test](chaos-final.json).
- Reproduction commands are in the [runbook](../docs/runbook.md). To inspect the stock audit on the local test data, run `docker compose exec -T postgres psql -U blinkut -d blinkut -At -f - < src/scripts/audit.sql`.
- [Nearest-store and restock verification](bonuses.json) confirms fallback to the next store after the nearest sells out, and a ten-unit recommendation after five confirmed sales in one hour.
- [Dead-letter replay](dead-letter.json) records a malformed stream delivery, operator replay and unchanged stock after the idempotent application of a duplicate snapshot.
- [Ops incident report](ops-incident.json) correlates eight gateway 503 log entries with the unavailable checkout upstream. Prometheus independently reports the HTTP error increase. The report includes example correlation IDs and separates observed signals from timing estimates.

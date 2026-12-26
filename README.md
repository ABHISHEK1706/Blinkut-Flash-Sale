# Blinkut Flash Sale

A rebuilt core for a quick-commerce flash sale that does not oversell, stays up during the spike, and keeps the app's stock in step with the shelves.

## The problem

Blinkut runs 500 dark stores. At 8 PM on a festival night it drops 50,000 units of 20 hot products. Last year:

- **It oversold 9%.** Two customers could buy the same last unit, which led to cancelled orders and angry customers.
- **Checkout fell over at 3,000 requests per second.**
- **Stock in the app lagged the shelves by minutes.** Customers saw items that were already gone.

This project rebuilds the core so it survives that spike.

## How it is solved

| Problem | What this system does |
| --- | --- |
| Overselling | Each store/product stock row is changed by a single conditional SQL statement: `available = available - qty WHERE available >= qty`. PostgreSQL rechecks the condition under the row lock, so two buyers can never take the same unit. A database constraint (`available + held + sold = capacity`) rejects any update that would break the count. |
| Abandoned carts holding stock | A reservation is a **hold with a time limit** (90 s by default). Unpaid holds expire and their units return to stock automatically. |
| Payments that fail, arrive late or arrive twice | Checkout is a **saga**: claim the hold → request payment → confirm, or release the stock if payment fails or times out (25 s). A payment that arrives after the order was cancelled triggers a refund instead of reopening it. Every step is idempotent: `Idempotency-Key` on checkout, event IDs on webhooks, and order IDs in consumers. |
| Checkout collapsing under load | **Load shedding instead of collapse**: per-user rate limits, a per-product waiting room (bounded queue and wait time) and capped worker slots. Excess requests get a fast `429` with `Retry-After` and never pile up on the database. |
| App stock lagging the shelves | Every stock change writes an event **in the same database transaction** (outbox pattern, so no dual writes). A relay publishes it to Redis Streams, and the catalog updates its read model within a fraction of a second. The catalog serves from its own table and cache, so it stays up when inventory is slow. |

Measured locally, one gateway on one host handled **about 3,500 reserve requests per second on a single hot product, with a p95 of 79 ms, 0% unexpected errors and 0 units oversold**. On the live 2-vCPU server, tested over the internet, it serves **about 850 requests per second with a p95 of 45 ms, under 1% errors and 0 oversold**, and is CPU bound at about 1,200 per second ([evidence](evidence/README.md)).

## Architecture

```mermaid
flowchart LR
    Client --> Gateway
    Gateway --> Inventory
    Gateway --> Checkout
    Gateway --> Catalog
    Checkout -->|claim, confirm, release| Inventory
    Inventory -->|stock + outbox in one transaction| PG[(PostgreSQL)]
    Checkout -->|saga state + outbox| PG
    Relay -->|unpublished events| PG
    Relay --> Streams[(Redis Streams)]
    Streams --> Catalog
    Streams --> Payment[Mock payment provider]
    Streams --> Notify[Notification worker]
    Payment -->|signed webhook| Checkout
    Catalog -->|read model| PG
```

| Service | Responsibility |
| --- | --- |
| Gateway | Single public entry point: routing, correlation IDs and per-route metrics |
| Inventory | Source of truth for stock per store and product: reservations, expiry, confirm and release |
| Checkout | Orders, idempotency keys, payment webhooks and the saga that drives inventory |
| Catalog | Read model (CQRS) of store stock, kept current from events, with caching |
| Relay | Moves events from the PostgreSQL outbox to Redis Streams |
| Mock payment | Fake provider: sends delayed, signed webhooks and declines about 1 in 20 payments |
| Notification | Records one confirmation or cancellation notice per finished order |

All services are built from one Go binary and started with a different role. Each owns its own database schema and connection pool. The system and saga diagrams, data model, consistency model, hardest race and trade-offs are in [ARCHITECTURE.md](ARCHITECTURE.md).

## Start the project

### Prerequisites

- Docker with Docker Compose v2
- Python 3 for the test scripts
- `curl`, `jq` and `openssl` for the API walkthrough below (optional)

### 1. Start the stack

```sh
git clone https://github.com/ABHISHEK1706/Blinkut-Flash-Sale.git
cd Blinkut-Flash-Sale
cp .env.example .env
docker compose up --build -d
```

The first build takes a few minutes. The `.env` file holds local demo values only. It enables the test endpoint (`EVAL_ENABLED=true`) and sets the competition webhook secret.

### 2. Check it is running

```sh
curl http://localhost:8088/healthz
python3 src/scripts/smoke.py
```

The smoke test seeds stock, sends concurrent reservations, and checks that exactly the stocked units sell. It also covers idempotent checkout, signed webhooks, payment failure with compensation, and catalog updates. It prints a JSON report ending in `"oversell_count": 0`.

### 3. Open the tools

| What | Where |
| --- | --- |
| API (gateway) | http://localhost:8088 |
| Grafana dashboard | http://localhost:3088/d/blinkut-sale (login `admin` / `blinkut-local`) |
| Prometheus | http://localhost:9098 |

### 4. Stop

```sh
docker compose down        # keep data
docker compose down -v     # also delete all data volumes
```

## Try the API

A full purchase, step by step:

```sh
API=http://localhost:8088

# 1. Seed 5 units at a store and get 2 test users with bearer tokens
SEED=$(curl -s -X POST $API/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"diya-lamp","stock":5,"users":2}')
TOKEN=$(echo "$SEED" | jq -r '.users[0].token')

# 2. Read the catalog (public)
curl -s $API/api/stores/store-1/products

# 3. Hold 2 units (409 when sold out, 429 with Retry-After when shedding load)
RES=$(curl -s -X POST $API/api/cart/reserve -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"diya-lamp","qty":2}' | jq -r .reservation_id)

# 4. Check out. Repeating with the same Idempotency-Key returns the same order.
ORDER=$(curl -s -X POST $API/api/checkout -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: order-1" -H 'Content-Type: application/json' \
  -d "{\"reservation_id\":\"$RES\"}" | jq -r .id)

# 5. Pay by sending a signed webhook, as a payment provider would
BODY="{\"event_id\":\"evt-1\",\"order_id\":\"$ORDER\",\"status\":\"SUCCEEDED\"}"
T=$(date +%s)
SIG=$(printf '%s.%s' "$T" "$BODY" | openssl dgst -sha256 -hmac whsec_aiopen_r2_test | sed 's/^.* //')
curl -s -X POST $API/api/payments/webhook -H "X-Signature: t=$T,v1=$SIG" \
  -H 'Content-Type: application/json' -d "$BODY"

# 6. The order becomes CONFIRMED, and the catalog shows 3 units left
curl -s $API/api/orders/$ORDER -H "Authorization: Bearer $TOKEN"
curl -s $API/api/stores/store-1/products
```

If you skip step 5, the mock provider pays the order itself after about 10 seconds. It declines about 1 in 20 payments, and a declined order is cancelled with its units returned to stock.

### Endpoints

| Method and path | Purpose | Auth |
| --- | --- | --- |
| `GET /api/stores/:storeId/products` | Store stock from the read model | Public |
| `POST /api/cart/reserve` | Hold `qty` units: `201` with `reservation_id`, `409` sold out, `429` with `Retry-After` | Bearer |
| `POST /api/checkout` | Create an order from a reservation (`Idempotency-Key` header required) | Bearer |
| `POST /api/payments/webhook` | Payment result, signed with `X-Signature: t=<unix>,v1=<hex HMAC-SHA256>` | Signature |
| `GET /api/orders/:id` | Order `status`: `PENDING`, `CONFIRMED` or `CANCELLED` | Bearer (owner only) |
| `POST /api/eval/setup` | Test hook: seed stock and issue user tokens (only when `EVAL_ENABLED=true`) | None |
| `POST /api/cart/reserve-nearest` | Bonus: hold from the nearest store with stock | Bearer |
| `GET /api/stores/:storeId/restock` | Bonus: restock suggestions from sales velocity | Public |

The full contract is in [docs/openapi.yaml](docs/openapi.yaml), and every event schema is in [docs/events.schema.json](docs/events.schema.json).

## Test logins

There are no fixed customer accounts or passwords. Customers authenticate with bearer tokens, and the test hook issues them:

```sh
curl -s -X POST https://65-2-228-39.sslip.io/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"diya-lamp","stock":5,"users":2}'
# {"users":[{"id":"...","token":"..."},{"id":"...","token":"..."}]}
```

Send `Authorization: Bearer <token>` on reserve, checkout and order requests. The hook seeds (or resets) that store/product and returns up to 100,000 users per call. It exists only while `EVAL_ENABLED=true`, which the live deployment keeps on for judging.

| Credential | Value |
| --- | --- |
| Customer | Bearer token from `POST /api/eval/setup` (above) |
| Payment webhook secret | `whsec_aiopen_r2_test` (competition value), used for `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` |
| Demo catalog | Stores `demo-001` to `demo-500`, products `festival-01` to `festival-20`, 5 units each |
| Grafana (local) | http://localhost:3088, `admin` / `blinkut-local` |
| Grafana (live) | Not public. With SSH access: `ssh -L 3088:127.0.0.1:3088 ubuntu@<host>`, password in the server's `.env` |

## Feature status

| Requirement | Status | Where and how |
| --- | --- | --- |
| M1 Services and contracts | Done | [OpenAPI](docs/openapi.yaml) and [event schemas](docs/events.schema.json). Clients use HMAC-signed bearer tokens, services authenticate to each other with a service token, and webhooks are signed |
| M2 Inventory, zero oversell | Done | Conditional update plus a balance constraint, holds with a time limit, confirm and release. 0 oversell in every load test, local and live. [src/inventory.go](src/inventory.go) |
| M3 Checkout saga | Done | Claim → pay → confirm, release on failure or timeout, refunds for late payments, idempotent everywhere. [src/saga.go](src/saga.go) |
| M4 Event-driven sync | Done | Outbox written in the same transaction, relay to Redis Streams, idempotent consumers, version checks keep per-product ordering, replay from the outbox. [src/outbox.go](src/outbox.go), [src/events.go](src/events.go) |
| M5 Spike protection | Done | Per-user rate limits, a per-product waiting room, `429` with `Retry-After`, cache invalidated by events, stale-cache fallback. [src/admission.go](src/admission.go), [src/catalog.go](src/catalog.go) |
| M6 Load test on the deployment | Done, with a limit | k6 against the live HTTPS URL: about 850 requests/s at 45 ms p95 and under 1% errors; the 2-vCPU host is CPU bound at about 1,200/s, below the 3,000/s spike. Locally (12 cores) about 2,800 to 3,500/s. [evidence/](evidence/README.md) |
| M7 Observability and AI ops | Done | JSON logs with correlation IDs, request rate, error and latency metrics, a Grafana dashboard, and an MCP server that answers "why did checkout errors spike at 20:03?". [src/ops/copilot.py](src/ops/copilot.py) |
| G1 Chaos test | Done | Kills the catalog consumer mid-delivery and shows the pending event is recovered. [src/scripts/chaos.py](src/scripts/chaos.py) |
| G2 Dead-letter queue | Done | Bad events, or events that fail 5 times, go to `bus.dead_letters`, with a replay command. [src/scripts/deadletter.py](src/scripts/deadletter.py) |
| Bonus: nearest store | Done | `POST /api/cart/reserve-nearest`, verified live by [src/scripts/bonus.py](src/scripts/bonus.py) |
| Bonus: restock suggestions | Done | `GET /api/stores/:storeId/restock`, verified live by the same script |
| Bonus: Kubernetes | Partial | [Helm chart](deploy/helm/blinkut) passes `helm lint` and renders 15 resources; it has not been run on a live cluster |
| Hot-product stock sharding | Not done | Designed in [ARCHITECTURE.md](ARCHITECTURE.md#trade-offs) as the next step for higher single-product throughput |

## Run the tests

```sh
go test ./...                     # unit tests
python3 src/scripts/smoke.py      # public contract, zero oversell, compensation
python3 src/scripts/chaos.py      # kill a consumer mid-flow and recover (G1)
python3 src/scripts/deadletter.py # quarantine a bad event and replay it (G2)
python3 src/scripts/timeout.py    # payment timeout releases stock, late payment is refunded
```

`timeout.py` waits for the payment deadline (25 s by default).

### Load test

Using k6 from Docker, on the same network as the gateway:

```sh
docker run --rm --network blinkut_default -v "$PWD/src/load:/load:ro" \
  -e BASE_URL=http://gateway:8080 -e RATE=3500 -e VUS=720 -e STOCK=2500 \
  grafana/k6:1.2.3 run /load/flash-sale.js
```

The summary includes `reserve_requests_per_second`, `reserve_p95_ms`, `unexpected_error_rate` and `oversell_count`. Run the load generator on a separate machine for numbers that reflect the system and not CPU contention with k6.

Against the live deployment, from another machine:

```sh
docker run --rm -v "$PWD/src/load:/load:ro" -e BASE_URL=https://65-2-228-39.sslip.io \
  -e RATE=1000 -e DURATION_SECONDS=60 -e VUS=500 -e STOCK=600 -e USERS=600 \
  grafana/k6:1.2.3 run /load/flash-sale.js
```

### Ask the AI ops copilot

```sh
docker compose run --rm -T ops why --at 2026-12-24T20:03:00+05:30 --minutes 4
```

It compares checkout errors with the preceding window, ranks the likely causes with an explanation of each, and returns example correlation IDs. `docker compose run --rm -T ops trace --id <correlation-id>` follows one request across all services. Run `docker compose run --rm -T ops mcp` to use both as MCP tools from an AI client.

## Bonus features

```sh
docker compose run --rm --no-deps migrate demo-seed   # 500 stores x 20 products x 5 units = 50,000 units
python3 src/scripts/bonus.py                          # nearest-store fallback and restock suggestions
```

- **Nearest store:** `POST /api/cart/reserve-nearest` with `{"product_id":"festival-01","qty":1,"latitude":12.91,"longitude":77.55}` holds stock at the closest store that has it, and falls back to the next store when that one sells out.
- **Restock suggestions:** `GET /api/stores/demo-001/restock` proposes quantities from the last hour's confirmed sales, aiming for two hours of cover.
- **Kubernetes:** a Helm chart for all services in [deploy/helm/blinkut](deploy/helm/blinkut).

## Configuration

Set these in `.env`. The defaults suit a local run.

| Variable | Default | Meaning |
| --- | --- | --- |
| `EVAL_ENABLED` | `true` in `.env.example` | Enables `POST /api/eval/setup` |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | Secret for payment webhook signatures |
| `RESERVATION_TTL_SECONDS` | `90` | How long a hold lasts before it expires |
| `PAYMENT_TIMEOUT_SECONDS` | `25` | How long checkout waits for payment before releasing stock |
| `MOCK_FAIL_EVERY` | `20` | Mock provider declines 1 in N payments (`0` disables declines) |
| `MOCK_PAYMENT_DELAY_MS` | unset | Mock webhook delay: 1.2 s, or 10 s with `EVAL_ENABLED` so external webhooks decide first |
| `TOKEN_SECRET`, `SERVICE_SECRET`, `DB_PASSWORD`, `GRAFANA_PASSWORD` | local demo values | Set random values on any shared or public host |

## Public deployment

**Live:** https://65-2-228-39.sslip.io (AWS EC2 m7i-flex.large, Mumbai, ap-south-1). For example, `curl https://65-2-228-39.sslip.io/api/stores/demo-001/products`.

On any fresh Ubuntu VM with ports 80 and 443 open (for example AWS EC2 or Oracle Cloud):

```sh
git clone https://github.com/ABHISHEK1706/Blinkut-Flash-Sale.git
cd Blinkut-Flash-Sale
bash deploy/vm/setup.sh                                  # serves at https://<ip>.sslip.io
# or: BLINKUT_DOMAIN=sale.example.com bash deploy/vm/setup.sh
```

The script installs Docker, opens the VM firewall, writes `.env` with random secrets (keeping the test hook and competition webhook secret enabled), starts the stack behind Caddy with automatic HTTPS, and on first run loads the demo catalog (500 stores, 20 products, 50,000 units). Re-run it to deploy updates. Then verify from any machine:

```sh
BASE_URL=https://your.domain python3 src/scripts/smoke.py
```

The [runbook](docs/runbook.md) covers the deployment, replay commands, the dead-letter tool and incident handling.

## AI usage log

| Where | AI used | What it did |
| --- | --- | --- |
| Development | Claude Code (Anthropic Claude) as a coding assistant | Reviewed the code against the brief and listed defects; after approval, fixed them: webhook signature parsing (field order, case, rotated secrets), flexible webhook payload shapes, numeric store/product IDs, test-hook limits, mock payment timing, outbox dedupe expiry and a replay epoch for `replay-broker`, dead-lettering after five deliveries, and a gateway dial timeout. Added unit tests for these. |
| Ops copilot | Claude Code | Extended the copilot to rank every service/reason signal against the preceding window, explain each cause, and added the `trace_correlation_id` MCP tool. |
| Docs and deployment | Claude Code | Wrote this README, `ARCHITECTURE.md` (diagrams, data model, trade-offs), the landing page and `deploy/vm/setup.sh`; deployed to AWS EC2; ran the smoke, bonus and k6 tests against the live URL and recorded the results. |
| Runtime | None | No LLM runs in the deployed system. The MCP ops copilot is deterministic: it reads Prometheus and the JSON logs and ranks signals with fixed rules. |

Every AI change was run through `go vet`, `go test` and the scripts in [src/scripts/](src/scripts/) before it was committed.

## Repository layout

```text
src/            Go services (one binary, one role per process) and schema.sql
src/scripts/    Smoke, chaos, dead-letter, timeout, bonus and incident tests
src/load/       k6 load tests
src/ops/        AI ops copilot (CLI and MCP server)
ARCHITECTURE.md Diagrams, data model, consistency model and trade-offs
docs/           OpenAPI contract, event schemas, runbook
deploy/vm/      One-command VM deployment script
evidence/       Load test and recovery results
deploy/helm/    Kubernetes Helm chart
ops/            Prometheus, Grafana and Caddy configuration, landing page
```

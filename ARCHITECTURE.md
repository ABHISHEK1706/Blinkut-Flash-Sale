# Architecture

Blinkut's flash-sale core: inventory that cannot oversell, a checkout saga with compensation, events published through a transactional outbox, and admission control that sheds load instead of collapsing. This document covers the system diagram, the data model, the consistency model and hardest race, the broker choice, spike handling, and the trade-offs made.

## System diagram

```mermaid
flowchart LR
    Client -->|HTTPS| Caddy[Caddy TLS proxy]
    Caddy --> Gateway
    Gateway -->|reserve, setup| Inventory
    Gateway -->|checkout, webhook, orders| Checkout
    Gateway -->|products, restock| Catalog
    Checkout -->|claim, confirm, release| Inventory
    Inventory -->|stock + outbox row, one transaction| PG[(PostgreSQL)]
    Checkout -->|order state + outbox row| PG
    Relay -->|unpublished outbox rows| PG
    Relay -->|XADD with dedupe| Streams[(Redis Streams)]
    Streams -->|InventoryStockChanged| Catalog
    Streams -->|PaymentRequested, refunds| Payment[Mock payment provider]
    Streams -->|OrderFinalized| Notify[Notification worker]
    Payment -->|signed webhook| Checkout
    Catalog -->|read model + 1 s cache| PG
    Streams -. failed 5 times .-> DLQ[(bus.dead_letters)]
```

Every service is the same Go binary started with a different role. Each role owns its schema and connection pool, and only the gateway is reachable from outside (through Caddy on the public host).

### Checkout saga

```mermaid
sequenceDiagram
    participant C as Client
    participant K as Checkout
    participant I as Inventory
    participant B as Outbox and stream
    participant P as Payment provider
    C->>I: POST /api/cart/reserve
    I-->>C: 201 reservation_id (HELD, 90 s TTL)
    C->>K: POST /api/checkout + Idempotency-Key
    K-->>C: 202 order PENDING (phase CLAIM)
    K->>I: claim hold for order (expiry = deadline + 15 s)
    K->>B: PaymentRequested (phase PAY)
    B->>P: deliver event
    P->>K: signed webhook SUCCEEDED or FAILED
    alt paid before the 25 s deadline
        K->>I: confirm (held to sold)
        K->>B: OrderFinalized CONFIRMED
    else declined or deadline passed
        K->>I: release (held to available)
        K->>B: OrderFinalized CANCELLED
        opt payment succeeds after release
            K->>B: PaymentRefundRequested
        end
    end
```

## Service ownership

| Service | Owns | Depends on during requests |
| --- | --- | --- |
| Gateway | HTTP routing, correlation IDs and per-route RED metrics | Only the destination service |
| Inventory | Units, reservations, expiry and geographic store registry | Inventory schema / pool |
| Checkout | Order state, idempotency keys, webhook event IDs and saga deadlines | Checkout schema / pool. A background worker calls inventory |
| Catalog | Product availability, sales projection and store cache | Catalog schema / pool, cache |
| Relay | At-least-once delivery from the SQL outbox to Redis Streams | SQL and Redis |
| Mock payment | One payment record per order, retryable callbacks and mock refunds | SQL, Redis and signed callback API |
| Notification worker | One durable in-app notification per finalized order | SQL and Redis |

The services run as independent processes with separate pools and owned tables. Compose shares one physical PostgreSQL instance. Service traffic stays on the Compose network, and inventory verifies the checkout service credential on every internal mutation. Customer bearer credentials are scoped by user, and paid-webhook credentials are separate. The gateway exposes only the registered API routes.

## Data model

```mermaid
erDiagram
    INVENTORY_STOCK ||--o{ INVENTORY_RESERVATIONS : "holds"
    INVENTORY_STORES ||--o{ INVENTORY_STOCK : "stocks"
    CHECKOUT_ORDERS ||--o| INVENTORY_RESERVATIONS : "claims"
    CHECKOUT_ORDERS ||--o{ CHECKOUT_IDEMPOTENCY : "keyed by"
    CHECKOUT_ORDERS ||--o{ CHECKOUT_WEBHOOKS : "paid by"
    CHECKOUT_ORDERS ||--o| WORKER_PAYMENTS : "charged as"
    CHECKOUT_ORDERS ||--o| WORKER_NOTIFICATIONS : "notified as"
    INVENTORY_STOCK {
        text store_id PK
        text product_id PK
        int capacity
        int available
        int held
        int sold
        bigint version
        bigint generation
    }
    INVENTORY_RESERVATIONS {
        text id PK
        text user_id
        text store_id FK
        text product_id FK
        bigint generation
        int qty
        text state "HELD CONFIRMED RELEASED EXPIRED"
        timestamptz expires_at
        text order_id UK
    }
    INVENTORY_STORES {
        text id PK
        float lat
        float lon
    }
    CHECKOUT_ORDERS {
        text id PK
        text user_id
        text reservation_id
        text phase "CLAIM PAY CONFIRM RELEASE DONE"
        text status "PENDING CONFIRMED CANCELLED"
        timestamptz deadline
        bool paid
        bool refund_requested
    }
    CHECKOUT_IDEMPOTENCY {
        text user_id PK
        text idem_key PK
        text order_id FK
    }
    CHECKOUT_WEBHOOKS {
        text event_id PK
        text order_id FK
        text outcome
    }
    WORKER_PAYMENTS {
        text order_id PK
        text outcome
        timestamptz due_at
        bool refunded
    }
    WORKER_NOTIFICATIONS {
        text order_id PK
        text status
        text reason
    }
```

| Schema | Table | Owner | Purpose and key rules |
| --- | --- | --- | --- |
| `inventory` | `stock` | Inventory | One row per store/product. `CHECK (available + held + sold = capacity)` and non-negative counters make oversell impossible at the database level. `version` orders events; `generation` changes on reseed so stale holds cannot add units back. |
| `inventory` | `reservations` | Inventory | A hold with `expires_at`. One order per reservation (`order_id UNIQUE`); `(user_id, idem_key)` makes reserve retries safe. |
| `inventory` | `stores` | Inventory | Store coordinates for nearest-store fulfilment. |
| `checkout` | `orders` | Checkout | Saga state: `phase` drives the worker, `status` is what clients see, `deadline` bounds payment. `UNIQUE (user_id, reservation_id)` gives one order per hold. |
| `checkout` | `idempotency` | Checkout | Maps an `Idempotency-Key` to its order, so repeated checkouts return the same order. |
| `checkout` | `webhooks` | Checkout | Payment event IDs already applied; a replayed webhook is a no-op. |
| `catalog` | `products` | Catalog | CQRS read model of store stock; an event only applies if its `version` is newer. |
| `catalog` | `sales` | Catalog | Confirmed sales per event ID, for restock suggestions from sales velocity. |
| `worker` | `payments` | Mock payment | One payment per order, its due time, outcome and refund flag. |
| `worker` | `notifications` | Notification | One in-app notification per finalized order. |
| `bus` | `outbox` | Inventory, Checkout | Events written in the same transaction as the state change (a trigger on `inventory.stock`); `published_at` marks relay progress, and the retained rows allow replay. |
| `bus` | `dead_letters` | Consumers | Events that were malformed or failed five deliveries, with the reason and a `replayed_at` mark. |

The full DDL is in [src/schema.sql](src/schema.sql). Compose runs one PostgreSQL instance; services never read another service's tables.

## Consistency model and hardest race

For every store/product row, PostgreSQL enforces `available + held + sold = capacity` and nonnegative counters. A stock row update gated by `available >= qty` takes the write lock and rechecks that predicate when another transaction wins first. The same SQL statement inserts the reservation and the trigger inserts the stock snapshot into the outbox. Holding stock is therefore authoritative even when the catalog is seconds behind. The store/product pair is the inventory aggregate. A seed advances its generation as well as its version. An old release or expiry cannot add units to a newly seeded generation.

Checkout persists an order and idempotency mapping before it attempts to claim the hold, and different checkout keys for the same user/reservation resolve to the same order. A worker locks one due order at a time and uses `SKIP LOCKED` so replicas can work on different orders. Inventory serializes claim, confirm, release and expiry on the reservation row. A successful claim attaches the order and sets an expiry at the payment deadline plus 15 seconds of reconciliation grace.

The hardest race is a successful payment arriving while the deadline worker is trying to release the stock. Both contend on the order row and compare the payment decision with the database clock. Success before the deadline advances to CONFIRM. A decline or elapsed deadline advances to RELEASE. Late success after a release decision records the payment and emits a refund request; it cannot reopen the order. If confirm commits in inventory and checkout crashes before updating its order, retrying confirm returns the already-confirmed result. A refund is emitted once per order, and the provider makes it idempotent. The order becomes CONFIRMED only after inventory confirms. The mock records the refund in its durable ledger.

## Broker and outbox

Redis Streams fits the contest deployment because it provides a persistent broker and separate consumer groups on a single small host. Checkout and inventory insert events in the transaction that changes their state. The relay reads unpublished rows in ID order under a transaction-scoped advisory lock, appends them to Redis with an atomic producer deduplication script, then marks the rows published. Redis has AOF with `appendfsync always`. A crash after publish and before the SQL mark retries the append with the same event ID. Each deduplication key expires after 24 hours and the stream is trimmed to about 250,000 entries, so broker memory stays bounded while the outbox keeps the full history. The keys include a replay epoch: `replay-broker` bumps it, so republishing works on a live broker.

Every consumer acknowledges after durable application. Idle pending entries are reclaimed by the group and handled again. Malformed events go straight to `bus.dead_letters`; an event that still fails after five deliveries goes there too instead of being retried forever. Catalog upserts only newer versions and records confirmed-sales deltas once per event ID. The provider and notification worker use order ID uniqueness. A same-product writer holds the stock row lock up to commit, so successive versions have ordered initial publication; recovery can revisit earlier deliveries. Snapshot version checks keep the effective projection monotonic. The retained outbox can rebuild the catalog and repopulate a replacement broker.

| Event | Producer | Aggregate key | Effect |
| --- | --- | --- | --- |
| `InventoryStockChanged` | Inventory transaction trigger | `store_id/product_id` | Full counts, version, generation, cause and units newly sold |
| `PaymentRequested` | Checkout after claim | Order ID | Schedules one delayed mock payment |
| `PaymentRefundRequested` | Checkout compensation | Order ID | Records an idempotent mock refund |
| `OrderFinalized` | Checkout | Order ID | Stores one in-app confirmation or cancellation notification |

Each event uses the [v1 envelope and payload schemas](docs/events.schema.json). The envelope carries `correlation_id` from the triggering request or saga, and `occurred_at` from PostgreSQL.

## Spike handling and the 10× question

The reserve route limits authenticated users and admits requests through a bounded per-product waiting room and global execution gate. The room gives a slot to at most four concurrent callers per store/product in the default deployment, queues up to 256 waiters globally and waits up to 75 ms. A saturated route sends `429` and `Retry-After: 1`. Checkout has its own admission cap, keys, pool and worker lanes. The catalog coalesces cache misses, invalidates after event application, caps normal cache freshness at one second, and can serve a previously fetched snapshot when its read query fails. A slow inventory HTTP service stays off the catalog request path.

Under 10× traffic on one key, the stock row and WAL flush rate limit accepted reservations first. Queue capacity caps the pressure rather than allowing long checkout cascades. Distributed stores add independent stock rows, but the single database/WAL and relay eventually constrain aggregate throughput. Scale by routing store groups to separate database/relay partitions, and by moving the gateway admission limit to distributed per-key queues when replica counts grow. This build's admission controls are per replica. Its shared database and broker should have independent failover and alerting before a real 500-store rollout.

The nearest-store route ranks authoritative candidates by great-circle distance and uses the same guarded reserve operation. The restock read side uses confirmed sales in a rolling one-hour window and suggests `max(0, 2 × hourly units − available units)`. This is a sales-velocity heuristic and the time window is visible in the response.

## Trade-offs

| Decision | Why | Cost, and what would change at scale |
| --- | --- | --- |
| Conditional `UPDATE … WHERE available >= qty` on one row per store/product, backed by a `CHECK` constraint | Correctness is enforced by the database, not by application code or a cache, so a bug elsewhere cannot oversell | All writes to one hot product serialize on one row lock until commit. Splitting a hot product into several stock shards would multiply throughput; it is not implemented because it complicates the zero-oversell proof and per-store accuracy. |
| Hold with a TTL at reserve time, sale at payment | Units are never promised twice while a payment is in flight | Abandoned carts keep units for up to 90 s before expiry returns them. |
| One PostgreSQL instance, one schema per service | A local transaction covers the state change and its outbox row, and operations stay simple on one host | One failure domain and one WAL limit aggregate write throughput. At scale: a database (and relay) per store group. |
| Redis Streams instead of Kafka | A persistent broker with consumer groups, pending-entry reclaim and AOF on a single small host | Weaker retention and partitioning than Kafka. The outbox keeps full history, so the stream can be trimmed and rebuilt with `replay-broker`. |
| At-least-once delivery with idempotent consumers | Simpler and more robust than exactly-once; duplicates are harmless because of version checks and unique keys | Every consumer must stay idempotent, which the code and tests enforce. |
| Shed load with `429` and `Retry-After` instead of queueing everything | Keeps p95 low and protects the database during the spike | Some customers must retry. Limits are per gateway replica; many replicas would need a distributed limiter. |
| Catalog is eventually consistent (event lag plus a cache of at most 1 s) | The catalog keeps serving when inventory is slow or down | Displayed stock can lag by about a second; reserve is authoritative and returns `409` when stock is gone. |
| One Go binary with roles | Shared contracts and one image to build and scan | Services are released together. |
| Mock payment provider | Deterministic tests of declines, delays and late successes | A real provider still needs integration and its own signature format; the webhook parser already accepts common shapes. |
| Docker Compose on one VM for the live deployment, Helm chart included | Cheap and reproducible with one script | The live 2-vCPU host is CPU bound at about 1,200 requests/s, while one 12-core host reached about 2,800 to 3,500. More capacity means larger hosts or the Helm chart on Kubernetes with more replicas. |

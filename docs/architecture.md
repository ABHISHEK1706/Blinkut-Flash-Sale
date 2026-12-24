# Architecture and walkthrough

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

Each event uses the [v1 envelope and payload schemas](events.schema.json). The envelope carries `correlation_id` from the triggering request or saga, and `occurred_at` from PostgreSQL.

## Spike handling and the 10× question

The reserve route limits authenticated users and admits requests through a bounded per-product waiting room and global execution gate. The room gives a slot to at most four concurrent callers per store/product in the default deployment, queues up to 256 waiters globally and waits up to 75 ms. A saturated route sends `429` and `Retry-After: 1`. Checkout has its own admission cap, keys, pool and worker lanes. The catalog coalesces cache misses, invalidates after event application, caps normal cache freshness at one second, and can serve a previously fetched snapshot when its read query fails. A slow inventory HTTP service stays off the catalog request path.

Under 10× traffic on one key, the stock row and WAL flush rate limit accepted reservations first. Queue capacity caps the pressure rather than allowing long checkout cascades. Distributed stores add independent stock rows, but the single database/WAL and relay eventually constrain aggregate throughput. Scale by routing store groups to separate database/relay partitions, and by moving the gateway admission limit to distributed per-key queues when replica counts grow. This build's admission controls are per replica. Its shared database and broker should have independent failover and alerting before a real 500-store rollout.

The nearest-store route ranks authoritative candidates by great-circle distance and uses the same guarded reserve operation. The restock read side uses confirmed sales in a rolling one-hour window and suggests `max(0, 2 × hourly units − available units)`. This is a sales-velocity heuristic and the time window is visible in the response.

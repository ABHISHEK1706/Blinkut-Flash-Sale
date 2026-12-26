# Deployment and operations

## Public evaluator host

### Quick path: Oracle Cloud Always Free

1. Create an Ampere A1 instance (VM.Standard.A1.Flex, up to 4 OCPUs and 24 GB) with Ubuntu 24.04 in an Indian region and your SSH key.
2. In the subnet's security list, add ingress rules for TCP 80 and TCP 443 from `0.0.0.0/0`.
3. SSH in, clone the repository and run `bash deploy/vm/setup.sh`. It also opens Oracle's default iptables rules for ports 80 and 443, which block web traffic even after step 2.

The rest of this section describes the manual setup.

Use a Linux host with Docker Compose, a DNS name pointing to it, and inbound ports 80 and 443. Copy `.env.example` to `.env`. Set `BLINKUT_DOMAIN`, set separate random URL-safe `DB_PASSWORD`, `TOKEN_SECRET`, `SERVICE_SECRET` and `GRAFANA_PASSWORD`, and keep the competition values `EVAL_ENABLED=true` and `WEBHOOK_SECRET=whsec_aiopen_r2_test` on this evaluator deployment. The stock reset hook is intentionally public for automated testing. Use a dedicated evaluation data set.

```sh
docker compose -f compose.yaml -f compose.public.yaml up --build -d
curl -fsS "https://YOUR_DOMAIN/healthz"
BASE_URL=https://YOUR_DOMAIN python3 src/scripts/smoke.py
```

The API is exposed via HTTPS. PostgreSQL, Redis, Prometheus and Grafana retain their Compose volumes. Access the two loopback-only observability ports through SSH forwarding if you are operating remotely. The Compose service emits bounded Docker logs and retains shared JSONL files for the copilot. Rotate the JSONL files by restarting a service after moving its file on a long-lived host. Health endpoints serve liveness. Prometheus records per-route request rate, response class, duration, domain failures, event application lag and scrape health.

For Helm, pre-create the `blinkut-runtime` Kubernetes Secret with `DATABASE_URL`, `REDIS_URL`, `TOKEN_SECRET`, `SERVICE_SECRET`, and `WEBHOOK_SECRET`. Point it to reachable PostgreSQL 15+ and Redis 7+, publish the built app image to a registry your cluster can read, then run:

```sh
helm upgrade --install blinkut deploy/helm/blinkut --namespace blinkut \
  --set image.repository=YOUR_REGISTRY/blinkut --set image.tag=YOUR_TAG \
  --set evalEnabled=true --wait
kubectl -n blinkut port-forward svc/blinkut-gateway 8088:8080
```

The database credentials need migration access for the Helm pre-install/pre-upgrade job. Set the chart's optional ingress values for external access and configure your cluster Prometheus to scrape pods annotated for metrics.

## Load and recovery

Run the hot key test against the public deployment. The duration must be shorter than the hold TTL when using accepted reservations to measure oversell. Stock exhaustion and controlled shedding are expected outcomes, and both are reported separately.

```sh
BASE_URL=https://YOUR_DOMAIN RATE=3500 VUS=720 STOCK=2500 k6 run src/load/flash-sale.js
BASE_URL=https://YOUR_DOMAIN RATE=3200 VUS=400 k6 run src/load/checkout.js
```

For local load via Docker, on the same network as the gateway:

```sh
docker run --rm --network blinkut_default --user "$(id -u):$(id -g)" \
  -v "$PWD/src/load:/load:ro" -v "$PWD/evidence:/evidence" \
  -e BASE_URL=http://gateway:8080 -e STOCK=2500 -e VUS=720 \
  -e SUMMARY_PATH=/evidence/flash-sale-summary.json grafana/k6:1.2.3 run /load/flash-sale.js
```

The checkout workload uses a finite reservation cohort with retry traffic. The mixed mode of the flash-sale workload adds a distinct checkout for each accepted reservation when `CHECKOUT=true`, and the SQL invariant remains the oversell audit there because legitimate compensation can recycle stock.

To reproduce expiry, a killed catalog consumer and refund-after-timeout against an isolated local stack:

```sh
EVAL_ENABLED=true RESERVATION_TTL_SECONDS=4 PAYMENT_TIMEOUT_SECONDS=6 docker compose up --build -d
python3 src/scripts/smoke.py --ttl 4
python3 src/scripts/chaos.py
PAYMENT_TIMEOUT_SECONDS=6 python3 src/scripts/timeout.py
```

The crash test introduces a test-only acknowledgment delay, verifies that at least one message is pending, sends SIGKILL to the consumer and checks projection recovery plus a drained pending list. The timeout test stops the payment process, waits for compensation, sends a signed result after the deadline and checks the mock refund ledger.

## Replay

```sh
# Rebuild or advance the catalog projection and sales history from retained events.
docker compose run --rm --no-deps migrate replay-catalog

# Republish retained outbox events to the broker: all of them (for a lost Redis volume)
# or from one outbox ID onward. Works on a live broker; consumers ignore duplicates.
docker compose run --rm --no-deps migrate replay-broker
docker compose run --rm --no-deps migrate replay-broker 41000

# Inspect dead letters. Malformed envelopes or payloads are quarantined at once;
# other failures are retried and quarantined after DEAD_LETTER_AFTER (default 5) deliveries.
docker compose exec -T postgres psql -U blinkut -d blinkut \
  -c 'SELECT consumer, stream_id, reason, failed_at, replayed_at FROM bus.dead_letters;'
```

To replay a dead letter, correct its v1 envelope if needed, then run with the corrected file mounted. Keep the original immutable event ID for a corrected, previously unprocessed event. Replay goes to the same stream and all consumer groups apply their normal idempotency rules.

```sh
docker compose run --rm --no-deps \
  -v "$PWD/corrected.json:/tmp/corrected.json:ro" -e REPLAY_EVENT_FILE=/tmp/corrected.json \
  migrate replay-dead-letter catalog STREAM_ID
```

Producer deduplication keys expire after `OUTBOX_DEDUPE_TTL_SECONDS` (default 24 hours) and the stream is trimmed to about `STREAM_MAX_LEN` (default 250,000) entries. A consumer group that falls further behind than that can be caught up with `replay-broker`. The outbox table itself is retained without limit for the competition recording; archive it before long-running use.

## Ask why checkout errors spiked

```sh
docker compose run --rm -T ops why --at 2026-12-22T20:03:00+05:30 --minutes 4
```

That is a time-format example. Use the actual incident time or omit `--at` for a recent window. The incident tool queries Prometheus and scans bounded structured logs. It compares the preceding window, separates HTTP 5xx, admissions and saga cancellations, and returns correlated domain signals and trace IDs.

An MCP client can run `docker compose run --rm -T ops mcp` with the repo as its working directory, then invoke `why_checkout_errors_spiked`. It ranks every failure reason by how much it rose against the preceding window (including load shedding such as `checkout_busy` or `user_rate_limit`), explains each one, and gives example correlation IDs. The second tool, `trace_correlation_id`, returns every log line for one ID across all services; from the CLI use `docker compose run --rm -T ops trace --id ID`. The tool accepts an RFC3339 time with offset and a window in minutes. Prometheus increase values are estimates, and sparse series or missing log coverage are reported in the result.

To reproduce the controlled checkout incident on a local test stack, use `python3 src/scripts/incident.py`. The script stops the checkout process briefly, sends eight requests, restarts it and verifies the copilot report against both sources.

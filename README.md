# Blinkut — Zero-Oversell Flash Sale Platform

A production-minded distributed backend for high-concurrency flash sales that enforces zero inventory oversell using PostgreSQL atomic conditional updates, transactional outbox publishing, persisted saga orchestration, CQRS read projections, Redis spike protection, and full Prometheus/Loki/Grafana observability.

## Architecture Overview

- **`api-gateway` (`8080`, Public)**: Sole public HTTP entry point; HS256 JWT authentication, `X-Correlation-Id` propagation, request-size limits, Redis-backed rate limiting, and product-scoped waiting-room admission.
- **`catalog-service` (`8081`, Internal)**: CQRS product listing read model with Redis caching, PostgreSQL fallback, and race-safe two-phase projection replay.
- **`inventory-service` (`8082`, Internal)**: Authoritative stock, atomic reservations, TTL expiry, transactional outbox, and gated `POST /api/eval/setup`.
- **`checkout-service` (`8083`, Internal)**: Order lifecycle, persisted Saga state machine, `Idempotency-Key` enforcement, mock payment provider, and HMAC-SHA256 webhook verification.
- **`notification-service` (`8084`, Internal)**: Idempotent Kafka/Redpanda event consumer with exponential-backoff retries and poison-event persistence.
- **`ops-service` (`8085`, Internal)**: Bounded Prometheus (PromQL) and Loki (LogQL) incident correlation and AI Ops explanation (deterministic fallback + optional LLM).
- **Shared Modules**: `platform-contracts` (versioned `EventEnvelope` with `aggregate_version`, topic/header constants) and `platform-observability` (JSON logging, correlation ID filters, Micrometer tags).

## Engineering Highlights

- **Atomic PostgreSQL Inventory & Zero-Oversell**: Reservations execute a single conditional `UPDATE ... WHERE available >= :qty` with DB `CHECK (available + reserved + sold = total_stock)` constraints; confirmation and TTL expiry are mutually exclusive.
- **Transactional Outbox & Consumer Inbox**: Domain state and `outbox_events` commit in the same transaction with `UNIQUE (aggregate_id, aggregate_version)` and ordered per-aggregate publishing; consumers deduplicate via `consumer_inbox`.
- **Persisted Checkout Saga & Compensation**: Payment webhooks transition orders to `CONFIRMATION_PENDING` and require authoritative `inventory-service` confirmation before marking `CONFIRMED`; late or failed confirmations trigger idempotent refund compensation.
- **CQRS Catalog Projection & Replay**: `catalog-service` projects `blinkut.inventory.events.v1` into `catalog.product_catalog_view` and rebuilds into a new generation behind a synchronized cutover barrier without mutating live inventory.
- **Redis Rate Limiting & Waiting Room**: Per-route Redis Lua fixed-window rate limits and a product-scoped bounded waiting room (`wr:reserve:{productId}:active` & `wr:reserve:{productId}:queue`) return `429` with `Retry-After` (`WAITING_ROOM_QUEUED` / `WAITING_ROOM_FULL`) and isolate authenticated users.
- **Outage Resilience**: On Redis outage, catalog reads fail open (`200` from PostgreSQL) while mutations fail closed (`503`); on Redpanda outage, outbox events buffer in PostgreSQL and drain automatically on recovery.
- **Observability & AI Ops**: Structured JSON logs with `correlationId` collected by Grafana Alloy into Loki, Micrometer RED/domain metrics scraped by Prometheus, Grafana dashboards, and bounded AI Ops diagnostics.
- **k6 Load Testing & Invariant Verification**: Automated k6 scenarios verify throughput, latency, `429` shedding, and `available + reserved + sold = total_stock` directly in PostgreSQL.

## Prerequisites

- **Java 21** (OpenJDK 21; set `JAVA_HOME` to your JDK 21 installation)
- **Maven** (via included `./mvnw` wrapper)
- **Docker Desktop** (for local Docker Compose deployment and Testcontainers)
- **k6** (for load testing via [`load-tests/flash-sale.js`](load-tests/flash-sale.js))

## Quick Build (Maven Reactor)

On macOS with Homebrew OpenJDK 21 (or set `JAVA_HOME` to your JDK 21 path):

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
./mvnw clean verify
```

## Environment Variables

[`.env.example`](.env.example) contains development-only placeholder values. Copy it to `.env` for local overrides and never commit `.env` or real secrets.

- **`EVAL_SETUP_ENABLED`**: Defaults to `false` so `POST /api/eval/setup` is disabled (`404`) by default. Set `EVAL_SETUP_ENABLED=true` only for local testing or evaluation.
- **`PAYMENT_WEBHOOK_SECRET`**: Defaults to a development-only placeholder (`dev-only-webhook-secret`). When running against an evaluator or external test suite that requires a specific secret, supply it via the `PAYMENT_WEBHOOK_SECRET` environment variable.
- **`JWT_SECRET` / `SERVICE_AUTH_TOKEN`**: Shared signing secret for `api-gateway` JWT validation and internal `X-Service-Auth` headers.

## Full Stack Deployment (Docker Compose)

[`infra/docker-compose.yml`](infra/docker-compose.yml) builds and runs all 6 Spring Boot services alongside PostgreSQL 16, Redis 7, Redpanda, Redpanda Console, Prometheus, Loki, Grafana Alloy, and Grafana on a private bridge network (`blinkut-net`). Only `api-gateway` (`:8080`) is publicly exposed; infrastructure UIs bind to `127.0.0.1`.

| Component | Host Address | Purpose |
| :--- | :--- | :--- |
| API Gateway | `http://127.0.0.1:8080` | Sole public HTTP entry point |
| PostgreSQL 16 | `127.0.0.1:5432` | Isolated schemas (`inventory`, `checkout`, `catalog`, `notification`, `ops`) & per-service roles |
| Redis 7 | `127.0.0.1:6379` | Catalog caching and distributed rate limiting (password-protected) |
| Redpanda | `127.0.0.1:19092` (host) / `redpanda:9092` (Docker) | Kafka-compatible event broker |
| Redpanda Console | `http://127.0.0.1:8090` | Topic & consumer inspection UI |
| Prometheus | `http://127.0.0.1:9090` | Metrics scraping (`/actuator/prometheus` on all 6 services) |
| Loki | `127.0.0.1:3100` | Centralized structured log storage |
| Grafana Alloy | Internal (`12345`) | Collects JSON container logs and forwards to Loki |
| Grafana | `http://127.0.0.1:3000` | Unified metrics + logs dashboards (auto-provisioned) |

### Deployment & Operations Commands

*(Substitute `docker-compose` if your Docker installation uses the standalone binary instead of the `docker compose` plugin.)*

```bash
docker compose -f infra/docker-compose.yml config
```
```bash
docker compose -f infra/docker-compose.yml up -d --build
```
```bash
EVAL_SETUP_ENABLED=true docker compose -f infra/docker-compose.yml up -d
```
```bash
docker compose -f infra/docker-compose.yml ps
```
```bash
docker compose -f infra/docker-compose.yml logs -f
```
```bash
./scripts/verify-local.sh
```
```bash
./scripts/e2e-test.sh
```
```bash
docker compose -f infra/docker-compose.yml down
```

### Troubleshooting

- **PostgreSQL schemas missing on an existing volume**: [`infra/postgres/init-schemas.sql`](infra/postgres/init-schemas.sql) runs automatically only on a fresh `blinkut_pg_data` volume. To re-apply without deleting data, execute it inside `blinkut-postgres` via `psql -U blinkut -d blinkut`.
- **Loki / Alloy logs missing**: Ensure application containers are running with the `blinkut-*` container name prefix so Grafana Alloy discovers and forwards their JSON logs.
- **Memory pressure on 8 GB Docker Desktop**: All containers have explicit `mem_limit` caps configured in [`infra/docker-compose.yml`](infra/docker-compose.yml).

## Public API Gateway Routes (`:8080`)

| Method & Path | Downstream Target | Auth | Rate-Limit Policy (Default) | Redis Outage Policy |
| :--- | :--- | :--- | :--- | :--- |
| `GET /api/stores/{storeId}/products` | `catalog-service` (`8081`) | Public | `100 req / 10s` (`RL_CATALOG_LIMIT`) | Fail-open |
| `POST /api/cart/reserve` | `inventory-service` (`8082`) | Bearer JWT | `10 req / 10s` (`RL_RESERVE_LIMIT`) | Fail-closed (`503`) |
| `POST /api/checkout` | `checkout-service` (`8083`) | Bearer JWT | `10 req / 10s` (`RL_CHECKOUT_LIMIT`) | Fail-closed (`503`) |
| `GET /api/orders/{id}` | `checkout-service` (`8083`) | Bearer JWT | — | — |
| `POST /api/payments/webhook` | `checkout-service` (`8083`) | `X-Signature` HMAC | — | — |
| `POST /api/eval/setup` | `inventory-service` (`8082`) | Flag-gated (`EVAL_SETUP_ENABLED`) | — | — |

## k6 Load Testing

```bash
k6 run -e SCENARIO=contended -e STORE_ID=k6-contended -e PRODUCT_ID=sku-1 -e STOCK=100 -e USERS=50 -e VUS=30 load-tests/flash-sale.js
```
```bash
k6 run -e SCENARIO=mixed -e STORE_ID=k6-mixed -e PRODUCT_ID=sku-1 -e STOCK=200 -e USERS=100 -e VUS=25 -e DURATION=15s load-tests/flash-sale.js
```

## Verification Results

- **Maven Reactor (`./mvnw clean verify`)**: 62 tests passed across all 8 modules (0 failures, 0 errors, 0 skipped).
- **k6 Contended Scenario**: 100 reservations succeeded, 200 returned `409`, 0 overselling (`available=0, reserved=100, sold=0, total_stock=100`).
- **k6 Mixed Workload**: 200 reservations and 200 confirmed orders succeeded, 0 overselling (`available=0, reserved=0, sold=200, total_stock=200`).
- **Resilience Checks**: Redis outage policies (`200` catalog / `503` reserve), Redpanda outbox buffering & recovery (`backlog_during=1` -> `0`), and `checkout-service` restart recovery (`healthy`) all verified.
- **Live End-to-End (`./scripts/e2e-test.sh`)**: Passed full flow from `eval/setup` through catalog projection, reservation, idempotent checkout, signed webhook, `CONFIRMED` order, notifications, and `ops-service` Prometheus/Loki telemetry.

Detailed measurements and hardware configuration are recorded in [`docs/LOAD_TEST_RESULTS.md`](docs/LOAD_TEST_RESULTS.md).

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — Service boundaries, diagram, consistency model, event ordering, and tradeoffs.
- [docs/API.md](docs/API.md) — Public & internal HTTP contracts and OpenAPI links.
- [docs/EVENTS.md](docs/EVENTS.md) — Versioned event envelope and topic schemas.
- [docs/CONSISTENCY.md](docs/CONSISTENCY.md) — Zero-oversell SQL invariants, saga, and outbox guarantees.
- [docs/FAILURE_SCENARIOS.md](docs/FAILURE_SCENARIOS.md) — Failure matrix and recovery behavior.
- [docs/LOAD_TEST_RESULTS.md](docs/LOAD_TEST_RESULTS.md) — Reproducible k6 measurements and hardware configuration.
- [docs/VERCEL_DEPLOYMENT.md](docs/VERCEL_DEPLOYMENT.md) — Vercel Services, Daemons, and managed backing service deployment guide.

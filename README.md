# Blinkut — Zero-Oversell Flash Sale Platform

A production-minded distributed backend for high-concurrency flash sales that enforces zero inventory oversell using PostgreSQL atomic conditional updates, transactional outbox publishing, persisted saga orchestration, CQRS read projections, Redis spike protection, and full Prometheus/Loki/Grafana observability.

## Architecture Overview

- **`api-gateway` (`8080`, Public)**: Sole public HTTP entry point; JWT authentication, `X-Correlation-Id` propagation, Redis-backed rate limiting, and waiting-room admission.
- **`catalog-service` (`8081`, Internal)**: CQRS product listing read model with Redis caching and genuine projection replay.
- **`inventory-service` (`8082`, Internal)**: Authoritative stock, atomic reservations, TTL expiry, transactional outbox, and gated `POST /api/eval/setup`.
- **`checkout-service` (`8083`, Internal)**: Order lifecycle, persisted Saga state machine, `Idempotency-Key` enforcement, mock payment provider, and HMAC-SHA256 webhook verification.
- **`notification-service` (`8084`, Internal)**: Idempotent Kafka/Redpanda event consumer for order notifications.
- **`ops-service` (`8085`, Internal)**: Bounded Prometheus (PromQL) and Loki (LogQL) incident correlation and AI Ops explanation (deterministic fallback + optional LLM).
- **Shared Modules**: `platform-contracts` (versioned `EventEnvelope` with `aggregate_version`, topic/header constants) and `platform-observability` (JSON logging, correlation ID filters, Micrometer tags).

## Prerequisites

- **Java 21** (e.g., OpenJDK 21; set `JAVA_HOME` accordingly)
- **Maven** (via included `./mvnw` wrapper)
- **Docker Desktop** (for local Docker Compose infrastructure and Testcontainers; run from host terminal if an agent sandbox restricts `/var/run/docker.sock`)
- **k6** (for load testing in later phases)

## Quick Build (Maven Reactor)

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
./mvnw clean verify
```

## Local Infrastructure (Docker Compose)

All local infrastructure runs on a private bridge network (`blinkut-net`) with persistent named volumes and host-only (`127.0.0.1`) port bindings:

| Component | Host Address | Purpose |
| :--- | :--- | :--- |
| PostgreSQL 16 | `127.0.0.1:5432` | Isolated schemas (`inventory`, `checkout`, `catalog`, `notification`, `ops`) & per-service roles |
| Redis 7 | `127.0.0.1:6379` | Caching, rate limiting, waiting-room admission (password-protected) |
| Redpanda | `127.0.0.1:19092` (host) / `redpanda:9092` (Docker) | Kafka-compatible event broker |
| Redpanda Console | `http://127.0.0.1:8090` | Topic & consumer inspection UI |
| Prometheus | `http://127.0.0.1:9090` | Metrics scraping (`/actuator/prometheus` on all 6 services) |
| Loki | `http://127.0.0.1:3100` | Centralized structured log storage |
| Grafana Alloy | Internal (`12345`) | Collects JSON container logs and forwards to Loki (indexes `service`, `level`; keeps `correlationId` in structured metadata) |
| Grafana | `http://127.0.0.1:3000` | Unified metrics + logs dashboards (auto-provisioned) |

### Commands

```bash
# Validate Compose file
docker compose -f infra/docker-compose.yml config

# Start infrastructure in background
docker compose -f infra/docker-compose.yml up -d

# Check container status and health
docker compose -f infra/docker-compose.yml ps

# Stream logs
docker compose -f infra/docker-compose.yml logs -f

# Verify all services and schemas
./scripts/verify-local.sh

# Stop infrastructure (preserves named volumes)
docker compose -f infra/docker-compose.yml down
```

*(Note: If your Docker installation uses the standalone `docker-compose` binary instead of the `docker compose` plugin, substitute `docker-compose`.)*

### Troubleshooting

- **PostgreSQL schemas missing on an already-initialized volume**: `init-schemas.sql` runs automatically only on a fresh `blinkut_pg_data` volume. If you need to re-apply schema/role definitions without deleting data, run `psql -U blinkut -d blinkut -f infra/postgres/init-schemas.sql` inside the `blinkut-postgres` container.
- **Loki / Alloy not receiving logs**: Alloy collects logs from containers named `blinkut-*` via `/var/run/docker.sock`. Application containers will emit logs to Loki once containerized in later phases.
- **Memory pressure on 8 GB Docker Desktop**: All infra containers have explicit `mem_limit` caps totaling ~3.2 GB.

## Environment Variables

See [`.env.example`](file:///Users/aadidev/blinkut-flash-sale/.env.example) for all configuration variables. Never commit `.env` or real secrets.

## Public API Gateway Routes (`:8080`)

| Method & Path | Downstream Target | Auth | Rate-Limit Policy (Default) | Redis Outage Policy |
| :--- | :--- | :--- | :--- | :--- |
| `GET /api/stores/{storeId}/products` | `catalog-service` (`8081`) | Public | `100 req / 10s` (`RL_CATALOG_LIMIT`) | Fail-open |
| `POST /api/cart/reserve` | `inventory-service` (`8082`) | Bearer JWT | `10 req / 10s` (`RL_RESERVE_LIMIT`) | Fail-closed (`503`) |
| `POST /api/checkout` | `checkout-service` (`8083`) | Bearer JWT | `10 req / 10s` (`RL_CHECKOUT_LIMIT`) | Fail-closed (`503`) |
| `GET /api/orders/{id}` | `checkout-service` (`8083`) | Bearer JWT | — | — |
| `POST /api/payments/webhook` | `checkout-service` (`8083`) | `X-Signature` HMAC | — | — |
| `POST /api/eval/setup` | `inventory-service` (`8082`) | Flag-gated (`EVAL_SETUP_ENABLED`) | — | — |

## Full Stack Deployment (Docker Compose)

`infra/docker-compose.yml` builds and runs all 6 Spring Boot services alongside PostgreSQL, Redis, Redpanda, Redpanda Console, Prometheus, Loki, Grafana Alloy, and Grafana. Only `api-gateway` (`:8080`) is publicly exposed.

```bash
# Build all service images and start the complete stack
docker compose -f infra/docker-compose.yml up -d --build

# Start with evaluator setup enabled (local/eval only; false by default)
EVAL_SETUP_ENABLED=true docker compose -f infra/docker-compose.yml up -d

# Run live end-to-end verification
./scripts/e2e-test.sh

# Run k6 load tests (requires k6 installed)
k6 run -e SCENARIO=contended -e STOCK=100 -e USERS=50 -e VUS=30 load-tests/flash-sale.js
k6 run -e SCENARIO=mixed -e STOCK=200 -e USERS=100 -e VUS=25 -e DURATION=15s load-tests/flash-sale.js
```

## Documentation

- [ARCHITECTURE.md](file:///Users/aadidev/blinkut-flash-sale/ARCHITECTURE.md) — Service boundaries, consistency model, event ordering, and tradeoffs.
- [docs/API.md](file:///Users/aadidev/blinkut-flash-sale/docs/API.md) — Public & internal HTTP contracts and OpenAPI links.
- [docs/EVENTS.md](file:///Users/aadidev/blinkut-flash-sale/docs/EVENTS.md) — Versioned event envelope and topic schemas.
- [docs/CONSISTENCY.md](file:///Users/aadidev/blinkut-flash-sale/docs/CONSISTENCY.md) — Zero-oversell SQL invariants, saga, and outbox guarantees.
- [docs/FAILURE_SCENARIOS.md](file:///Users/aadidev/blinkut-flash-sale/docs/FAILURE_SCENARIOS.md) — Failure matrix and recovery behavior.
- [docs/LOAD_TEST_RESULTS.md](file:///Users/aadidev/blinkut-flash-sale/docs/LOAD_TEST_RESULTS.md) — Reproducible k6 measurements and hardware configuration.

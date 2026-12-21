# Blinkut Architecture

## 1. Service Boundaries & Ownership

Blinkut is structured as a Maven multi-module monorepo with six independently deployable Spring Boot 3.4.x (Java 21) services and two shared libraries (`platform-contracts`, `platform-observability`).

- **Database Isolation**: A single local PostgreSQL instance hosts five logically isolated schemas (`inventory`, `checkout`, `catalog`, `notification`, `ops`). Services never query another service's schema.
- **Public Entry**: Only `api-gateway` (`8080`) is publicly exposed. Internal services (`8081`–`8085`) communicate over private Docker networking with `X-Service-Auth` and `X-Correlation-Id` propagation.

## 2. Core Consistency & Correctness Guarantees

### Inventory Atomicity (`inventory-service`)
- Authoritative stock lives exclusively in PostgreSQL (`inventory.inventory`), enforced by `CHECK (available >= 0 AND reserved >= 0 AND sold >= 0)` and `CHECK (available + reserved + sold = total_stock)`.
- Reservations use a single conditional atomic SQL `UPDATE ... WHERE available >= :qty`, leveraging PostgreSQL `READ COMMITTED` row-level locking.
- Reservation state transitions (`ACTIVE -> CONFIRMED | RELEASED | EXPIRED`) and inventory quantity updates commit in the **same database transaction** alongside `outbox_events`.
- Confirmation and TTL expiration are mutually exclusive via conditional `WHERE status = 'ACTIVE'` updates.

### Event Ordering & Transactional Outbox
- Every domain event uses `EventEnvelope<T>` containing `event_id`, `event_type`, `event_version`, `occurred_at`, `correlation_id`, `aggregate_id`, and `aggregate_version` (`BIGINT`).
- `outbox_events` enforces a `UNIQUE (aggregate_id, aggregate_version)` constraint.
- Outbox publisher workers publish events **ordered per aggregate** (`ORDER BY aggregate_version ASC`) with per-aggregate locking/sequencing so concurrent publisher workers cannot emit successive versions out of order.
- Inventory events on `blinkut.inventory.events.v1` use partition key `{store_id}:{product_id}` to preserve per-SKU ordering in Redpanda/Kafka.
- Consumers deduplicate using `consumer_inbox (consumer_group, event_id)`.

### Payment & Inventory Confirmation Saga (`checkout-service`)
- A successful payment webhook **never** marks an order `CONFIRMED` directly.
- Upon verified `PaymentSucceeded` webhook (`X-Signature` constant-time HMAC-SHA256 over `timestamp + "." + rawBodyBytes`), `checkout-service` transitions to `CONFIRMATION_PENDING` and requests authoritative confirmation from `inventory-service`.
- Only after `inventory-service` confirms the reservation does the order transition to `CONFIRMED`.
- If the reservation has already expired or confirmation fails, `checkout-service` transitions to `COMPENSATION_PENDING`, executes the mock payment refund policy, and records `FAILED` without double-deducting stock.

### Evaluation Authentication & API Gateway Security
- `POST /api/eval/setup` (enabled only when `EVAL_SETUP_ENABLED=true`) in `inventory-service` deterministically seeds inventory, creates test users, and mints HS256 JWTs (`sub`, `iss=blinkut-inventory`, `iat`, `exp`) signed with `JWT_SECRET`.
- `api-gateway` (`8080`) is the sole public entry point. It strips any client-supplied `X-User-Id` and `X-Service-Auth` headers, validates `Authorization: Bearer <token>` on protected routes (`/api/cart/**`, `/api/checkout`, `/api/orders/**`) using the shared `JWT_SECRET` without cross-service DB access, and forwards the verified `sub` claim as `X-User-Id`.
- `POST /api/payments/webhook` bypasses JWT authentication because it is authenticated via `X-Signature` (constant-time HMAC-SHA256 over `<t>.<rawBody>`), and the gateway preserves raw body bytes without transformation.
- Internal `/internal/**` and downstream `/actuator/**` endpoints have no public gateway routes (`404`).

### Gateway Rate Limiting & Failure Handling
- `RedisRateLimiterFilter` uses an atomic Redis Lua `INCR` + `EXPIRE` fixed-window counter (`rl:{policy}:{identity}:{bucket}`), returning `429 Too Many Requests` with `Retry-After`.
- **Redis Outage Policy**: `catalog` (`GET /api/stores/**`) fails open (`200` served from Postgres/cache); `reserve` (`POST /api/cart/**`) and `checkout` (`POST /api/checkout`) fail closed (`503` + `Retry-After`) to protect inventory/checkout from unthrottled spikes.
- **Timeouts & Retries**: Connect timeout (`2s`) and response timeout (`5s`) map to `503 DOWNSTREAM_UNAVAILABLE` and `504 DOWNSTREAM_TIMEOUT` JSON errors. Non-idempotent `POST` requests are never automatically retried.

### CQRS & Projection Replay (`catalog-service`)
- `catalog-service` maintains `catalog.product_catalog_view` from `blinkut.inventory.events.v1` and caches reads in Redis.
- Projection replay truncates `catalog.product_catalog_view` and consumes from offset `0` under an isolated replay `consumer_group` / `consumer_inbox` namespace, never replaying mutations against live `inventory`.

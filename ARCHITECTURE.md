# Blinkut Architecture

## 1. System Architecture Diagram

```mermaid
flowchart TB
    Client["Client / k6 Load Generator"] -->|HTTP :8080| GW["api-gateway (:8080, Public)"]

    subgraph PrivateNet["Private Docker Network (blinkut-net)"]
        GW -->|"Rate Limit (Lua INCR/EXPIRE)"| Redis[("Redis 7 :6379")]
        GW -->|"/api/stores/{id}/products"| Cat["catalog-service (:8081)"]
        GW -->|"/api/cart/reserve, /api/eval/setup"| Inv["inventory-service (:8082)"]
        GW -->|"/api/checkout, /api/orders/{id}, /api/payments/webhook"| Chk["checkout-service (:8083)"]

        Chk -->|"Confirm / Release / Get Reservation"| Inv
        Cat -->|"Read-Through Cache"| Redis

        Inv -->|"Schema: inventory"| PG[("PostgreSQL 16 :5432")]
        Chk -->|"Schema: checkout"| PG
        Cat -->|"Schema: catalog"| PG
        Notif["notification-service (:8084)"] -->|"Schema: notification"| PG

        Inv -->|"Outbox -> Produce"| RP["Redpanda / Kafka (:9092)"]
        Chk -->|"Outbox -> Produce"| RP
        RP -->|"Consume (CQRS)"| Cat
        RP -->|"Consume"| Notif

        Prom["Prometheus :9090"] -->|"Scrape /actuator/prometheus"| GW & Cat & Inv & Chk & Notif & Ops["ops-service (:8085)"]
        Alloy["Grafana Alloy"] -->|"Collect JSON Container Logs"| Loki["Grafana Loki :3100"]
        Grafana["Grafana :3000"] --> Prom & Loki
        Ops -->|"PromQL HTTP API"| Prom
        Ops -->|"LogQL HTTP API"| Loki
    end
```

## 2. Service Boundaries & Ownership

Blinkut is structured as a Maven multi-module monorepo with six independently deployable Spring Boot 3.4.x (Java 21) services and two shared libraries (`platform-contracts`, `platform-observability`).

- **Database Isolation**: A single local PostgreSQL instance hosts five logically isolated schemas (`inventory`, `checkout`, `catalog`, `notification`, `ops`) with per-service database roles. Services never query another service's schema.
- **Public Entry**: Only `api-gateway` (`8080`) is publicly exposed. Internal services (`8081`–`8085`) communicate over private Docker networking (`blinkut-net`) with `X-Service-Auth` and `X-Correlation-Id` propagation.

## 3. Core Consistency & Correctness Guarantees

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
- If the reservation has already expired or confirmation fails, `checkout-service` transitions to `COMPENSATION_PENDING`, executes the idempotent mock payment refund policy, and records `FAILED` without double-deducting stock.
- `SagaRecoveryWorker` periodically advances incomplete orders across restarts.

### Evaluation Authentication & API Gateway Security
- `POST /api/eval/setup` (enabled only when `EVAL_SETUP_ENABLED=true`) in `inventory-service` deterministically seeds inventory, emits `InventorySeeded`, creates test users, and mints HS256 JWTs (`sub`, `iss=blinkut-inventory`, `iat`, `exp`) signed with `JWT_SECRET`.
- `api-gateway` (`8080`) strips any client-supplied `X-User-Id` and `X-Service-Auth` headers, validates `Authorization: Bearer <token>` on protected routes (`/api/cart/**`, `/api/checkout`, `/api/orders/**`) using the shared `JWT_SECRET` without cross-service DB access, and forwards the verified `sub` claim as `X-User-Id`.
- `POST /api/payments/webhook` bypasses JWT authentication because it is authenticated via `X-Signature` (constant-time HMAC-SHA256 over `<t>.<rawBody>`), and the gateway preserves raw body bytes without transformation.
- Internal `/internal/**` and downstream `/actuator/**` endpoints have no public gateway routes (`404`).

### Gateway Rate Limiting, Waiting Room & Failure Handling
- `RedisRateLimiterFilter` uses an atomic Redis Lua `INCR` + `EXPIRE` fixed-window counter (`rl:{policy}:{identity}:{bucket}`), returning `429 Too Many Requests` with `Retry-After`.
- `WaitingRoomFilter` enforces product-scoped bounded admission control on `POST /api/cart/reserve` using atomic Redis Lua scripts over `wr:reserve:{b64url(product_id)}:active` (unique per-request `admissionId` slots with reactive lease renewal while in-flight so long-running requests cannot violate `active-capacity`) and `wr:reserve:{b64url(product_id)}:queue` (deduplicated by `userId` with a monotonic Redis sequence for deterministic same-millisecond FIFO ordering).
- **Queue Polling, Liveness & Absolute Max Lifetime**: Polling preserves the user's original FIFO `seq` position and refreshes their liveness TTL (`queue-ttl-seconds`), while an absolute `max-queue-lifetime-seconds` ceiling prevents indefinite queueing. Abandoned entries expire safely, and `doFinally` disposes lease renewal and releases only the exact `admissionId` slot acquired by that request (with `slot-ttl-seconds` as crash-recovery protection).
- **Product-Scoped Keys & Metrics**: Keys are Base64URL-encoded per `product_id` (collision-free; missing/blank `product_id` returns `400`) so contention on one flash-sale SKU does not block unrelated SKUs. `blinkut.gateway.waitingroom.depth` and `blinkut.gateway.waitingroom.active` gauges aggregate the latest Redis `ZCARD` counts across tracked products without background Redis `SCAN`/`KEYS` polling.
- **Redis Outage Policy**: `catalog` (`GET /api/stores/**`) fails open (`200` served from PostgreSQL/cache); `reserve` (`POST /api/cart/**`) and `checkout` (`POST /api/checkout`) fail closed (`503` + `Retry-After`) to protect inventory/checkout from unthrottled spikes.
- **Timeouts & Retries**: Connect timeout (`2s`) and response timeout (`5s`) map to `503 DOWNSTREAM_UNAVAILABLE` and `504 DOWNSTREAM_TIMEOUT` JSON errors. Non-idempotent `POST` requests are never automatically retried.

### CQRS & Projection Replay (`catalog-service`)
- `catalog-service` maintains `catalog.product_catalog_view` from `blinkut.inventory.events.v1` and caches reads in Redis with store-epoch invalidation and PostgreSQL fallback.
- `CatalogReplayService` performs a race-safe two-phase rebuild: Phase A consumes from offset `0` into `active_generation + 1` under an isolated replay `consumer_group`, then Phase B acquires `ReplayCutoverCoordinator` to drain delta events up to refreshed broker end offsets before atomically swapping `active_generation` and deleting the retired generation—never replaying mutations against live `inventory-service`.

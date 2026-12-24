# Deploying Blinkut to Vercel (Services & Daemons)

This guide covers deploying Blinkut on Vercel using **Container Runtime**, **Vercel Services**, **Service Bindings**, and **four independent Vercel Daemons** (Option A), while preserving `infra/docker-compose.yml` for local development.

## 1. Architecture on Vercel

- **HTTP Services (`services` in `vercel.json`)**:
  - `gateway` (`api-gateway/Dockerfile`) — sole public HTTP entrypoint (`rewrites` for `/api/(.*)` and `/actuator/health`).
  - `catalog` (`catalog-service/Dockerfile.http`, `SPRING_PROFILES_ACTIVE=http`) — read API only (`kafka-listener-enabled=false`).
  - `inventory` (`inventory-service/Dockerfile.http`, `SPRING_PROFILES_ACTIVE=http`) — HTTP API only (`spring.task.scheduling.enabled=false`).
  - `checkout` (`checkout-service/Dockerfile.http`, `SPRING_PROFILES_ACTIVE=http`) — HTTP API only (`spring.task.scheduling.enabled=false`).
- **Background Daemons (`daemons` in `vercel.json`, non-web `SPRING_PROFILES_ACTIVE=worker`)**:
  - `inventory-worker` (`inventory-service/Dockerfile.worker`) — `OutboxPublisher` + `ReservationExpiryWorker`.
  - `checkout-worker` (`checkout-service/Dockerfile.worker`) — `CheckoutOutboxPublisher` + `SagaRecoveryWorker` (with `INVENTORY_SERVICE_URL` binding).
  - `catalog-worker` (`catalog-service/Dockerfile.worker`) — `InventoryEventConsumer` (`blinkut.inventory.events.v1`).
  - `notification-worker` (`notification-service/Dockerfile.worker`) — `NotificationEventConsumer` + `NotificationRetryWorker`.

## 2. External Managed Backing Services Required

1. **PostgreSQL 16** (e.g., Neon or Supabase): Apply `infra/postgres/init-schemas.sql` once so `inventory`, `checkout`, `catalog`, `notification`, and `ops` schemas and roles exist. Use `?sslmode=require&currentSchema=<schema>` in `POSTGRES_URL`.
2. **Redis 7** (e.g., Upstash Redis): Set `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD`, `REDIS_SSL_ENABLED=true`.
3. **Kafka / Redpanda** (e.g., Redpanda Cloud Serverless, Upstash Kafka, or Confluent Cloud): Set `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL=SASL_SSL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_JAAS_CONFIG`.

## 3. Local Docker Image Build Verification

```bash
docker build -f api-gateway/Dockerfile -t blinkut-api-gateway .
docker build -f catalog-service/Dockerfile.http -t blinkut-catalog-http .
docker build -f catalog-service/Dockerfile.worker -t blinkut-catalog-worker .
docker build -f inventory-service/Dockerfile.http -t blinkut-inventory-http .
docker build -f inventory-service/Dockerfile.worker -t blinkut-inventory-worker .
docker build -f checkout-service/Dockerfile.http -t blinkut-checkout-http .
docker build -f checkout-service/Dockerfile.worker -t blinkut-checkout-worker .
docker build -f notification-service/Dockerfile.worker -t blinkut-notification-worker .
```

## 4. Vercel Deployment & Verification Commands

```bash
# 1. Link project (requires Vercel Pro for continuous 4-daemon uptime)
vercel link

# 2. Configure required environment variables in Vercel Dashboard or CLI
vercel env add JWT_SECRET production
vercel env add SERVICE_AUTH_TOKEN production
vercel env add PAYMENT_WEBHOOK_SECRET production
vercel env add EVAL_SETUP_ENABLED production
vercel env add POSTGRES_URL production
vercel env add REDIS_HOST production
vercel env add REDIS_PORT production
vercel env add REDIS_PASSWORD production
vercel env add REDIS_SSL_ENABLED production
vercel env add KAFKA_BOOTSTRAP_SERVERS production
vercel env add KAFKA_SECURITY_PROTOCOL production
vercel env add KAFKA_SASL_MECHANISM production
vercel env add KAFKA_SASL_JAAS_CONFIG production

# 3. Deploy to production
vercel deploy --prod

# 4. Verify Daemons & Public Health
vercel daemons list
curl -fsS https://<your-project>.vercel.app/actuator/health

# 5. Run E2E against production gateway (when EVAL_SETUP_ENABLED=true)
BASE_URL=https://<your-project>.vercel.app ./scripts/e2e-test.sh
```

## 5. Quota & Cost Notes

- **Vercel Hobby** enforces a hard **420 GB-hour/month** provisioned memory cap for Daemons (~4.4 days with 4 × 1 GiB Daemons), so **Vercel Pro** is required for continuous operation through January 31.
- **Ops Service**: `ops-service` is excluded from `vercel.json` because Prometheus/Loki/Alloy do not run inside Vercel; point `ops-service` at external managed Prometheus/Loki URLs if needed.

# Failure Scenarios & Recovery Matrix

| Failure Scenario | System Behavior | Recovery Mechanism |
| :--- | :--- | :--- |
| **Redis unavailable** | `api-gateway` fails open for catalog reads (`200`), fails closed (`503` + `Retry-After`) for reserve/checkout; `catalog-service` falls back to PostgreSQL. | Automatic once Redis recovers; no data loss. |
| **Redpanda temporarily unavailable** | `inventory-service` and `checkout-service` continue committing business state + `outbox_events` in PostgreSQL. | `OutboxPublisher` retries with exponential backoff (`1s..60s`) preserving per-aggregate order. |
| **Checkout crash mid-saga** | Order remains persisted in `PAYMENT_SUCCEEDED`, `CONFIRMATION_PENDING`, or `COMPENSATION_PENDING`. | `SagaRecoveryWorker` polls recoverable orders and drives them to completion on restart. |
| **Late payment webhook after expiry** | `checkout-service` refuses to confirm expired reservation; enters `COMPENSATION_PENDING` -> idempotent mock refund -> `FAILED`. | Stock remains safely released; customer is refunded. |
| **Duplicate webhook / checkout** | `webhook_receipts(webhook_event_id)` and `idempotency_keys(idempotency_key)` deduplicate safely (`409` on payload mismatch). | No duplicate charges, confirmations, or refunds. |
| **Notification provider failure** | `notification.notifications` stays `PENDING` with `attempt_count` and `next_attempt_at`. | `NotificationRetryWorker` retries up to `max-attempts`, then marks `FAILED`. |
| **Poison Kafka message** | Malformed/unrecoverable payloads are persisted to `poison_events` and offset is acknowledged. | Prevents infinite consumer retry loops; inspectable in DB. |
| **Catalog projection rebuild** | `CatalogReplayService` replays from offset `0` into `active_generation + 1`, catches up under `ReplayCutoverCoordinator` barrier, then swaps atomically. | Zero downtime during rebuild; `inventory-service` is never mutated. |

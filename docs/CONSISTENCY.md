# Consistency, Atomicity, and Concurrency Guarantees

## 1. Zero-Oversell Invariant
`inventory.inventory` enforces at the database level:
- `CHECK (total_stock >= 0 AND available >= 0 AND reserved >= 0 AND sold >= 0)`
- `CHECK (available + reserved + sold = total_stock)`

Reservations execute a single conditional `UPDATE`:
```sql
UPDATE inventory.inventory
SET available = available - ?, reserved = reserved + ?, version = version + 1, updated_at = now()
WHERE store_id = ? AND product_id = ? AND available >= ?
RETURNING ...;
```
Under PostgreSQL `READ COMMITTED`, concurrent transactions serialize on the SKU row lock and re-evaluate `available >= ?` after commit. If `0` rows match, `inventory-service` returns `409 Conflict`.

## 2. Mutually Exclusive Terminal Reservation Transitions
- **Confirm**: `UPDATE inventory.reservations SET status = 'CONFIRMED' WHERE reservation_id = ? AND status = 'ACTIVE' AND expires_at > now()`
- **Expire**: `UPDATE inventory.reservations SET status = 'EXPIRED' WHERE reservation_id = ? AND status = 'ACTIVE' AND expires_at <= now()`
- **Release**: `UPDATE inventory.reservations SET status = 'RELEASED' WHERE reservation_id = ? AND status = 'ACTIVE'`

Only one terminal transition can affect 1 row; inventory quantity updates and `outbox_events` inserts commit in the same `@Transactional` boundary.

## 3. Ordered Outbox & Idempotent Consumers
- `outbox_events` enforces `UNIQUE (aggregate_id, aggregate_version)`.
- `lockNextPublishableBatch` uses `FOR UPDATE OF o SKIP LOCKED` with `NOT EXISTS (... prev.published_at IS NULL AND prev.aggregate_version < o.aggregate_version)` so concurrent publishers cannot publish out of order.
- Consumers (`catalog-service`, `notification-service`) record `(consumer_group, event_id)` in `consumer_inbox` inside the projection/notification transaction.

## 4. Checkout Saga & Late Payment Policy
- Payment webhooks never mark an order `CONFIRMED` directly; `checkout-service` transitions to `CONFIRMATION_PENDING` and calls `POST /internal/reservations/{id}/confirm`.
- If confirmation fails (e.g., reservation expired) or a `SUCCEEDED` webhook arrives after `EXPIRED`, `checkout-service` transitions to `COMPENSATION_PENDING`, executes an idempotent refund via `PaymentProvider.refund(...)`, and records `FAILED` with `refund_status = REFUNDED`.

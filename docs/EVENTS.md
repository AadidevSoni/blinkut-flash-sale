# Blinkut Event Contracts (`EventEnvelope` v1)

All domain events share `EventEnvelope<T>` defined in `platform-contracts`:

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "InventoryReserved",
  "event_version": 1,
  "occurred_at": "2026-12-21T08:00:00Z",
  "correlation_id": "corr-123",
  "aggregate_id": "store-1:sku-1",
  "aggregate_version": 2,
  "payload": {}
}
```

## Topics & Partitioning

| Topic | Partition Key | Events |
| :--- | :--- | :--- |
| `blinkut.inventory.events.v1` | `{store_id}:{product_id}` | `InventorySeeded`, `InventoryReserved`, `InventoryConfirmed`, `InventoryReleased`, `InventoryExpired` |
| `blinkut.orders.events.v1` | `{order_id}` | `OrderCreated`, `OrderConfirmed`, `OrderFailed` |
| `blinkut.payments.events.v1` | `{order_id}` | `PaymentRequested`, `PaymentSucceeded`, `PaymentFailed` |

## Sample Payloads

- **`InventorySeeded` / `InventoryReserved` / `InventoryConfirmed` / `InventoryReleased` / `InventoryExpired`**:
```json
{
  "reservation_id": "res-uuid-optional-for-seeded",
  "store_id": "store-1",
  "product_id": "sku-1",
  "user_id": "eval-user-1",
  "qty": 1,
  "available": 99,
  "reserved": 1,
  "sold": 0,
  "total_stock": 100
}
```

- **`OrderCreated` / `OrderConfirmed` / `OrderFailed`**:
```json
{
  "order_id": "ord-uuid",
  "reservation_id": "res-uuid",
  "store_id": "store-1",
  "product_id": "sku-1",
  "user_id": "eval-user-1",
  "qty": 1,
  "status": "CONFIRMED"
}
```

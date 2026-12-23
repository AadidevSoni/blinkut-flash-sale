# Blinkut HTTP API Contracts

All public traffic enters through `api-gateway` (`:8080`). Every request/response carries `X-Correlation-Id`.

## 1. Public Endpoints

### `GET /api/stores/{storeId}/products`
- **Auth**: Public
- **Rate Limit**: `100 req / 10s` (default, fail-open on Redis outage)
- **Query Params**: `q` (filter by `product_id`), `in_stock` (boolean), `page` (default `0`), `size` (default `50`, max `100`)
- **Response (`200 OK`)**:
```json
{
  "store_id": "store-1",
  "products": [
    {
      "store_id": "store-1",
      "product_id": "sku-1",
      "available_estimate": 95,
      "reserved_estimate": 5,
      "sold_estimate": 0,
      "total_stock": 100,
      "last_event_version": 2,
      "stock_updated_at": "2026-12-21T08:00:00Z"
    }
  ],
  "page": 0,
  "size": 50,
  "total_elements": 1,
  "stock_freshness": "EVENTUAL_CACHE_ASIDE",
  "as_of": "2026-12-21T08:00:01Z"
}
```

### `POST /api/cart/reserve`
- **Auth**: `Authorization: Bearer <jwt>`
- **Rate Limit**: `10 req / 10s` per user (fail-closed `503` on Redis outage)
- **Waiting Room**: Product-scoped bounded admission (`WAITING_ROOM_ACTIVE_CAPACITY`, `WAITING_ROOM_MAX_QUEUE_DEPTH`). When active slots are full, returns `429 Too Many Requests` with `Retry-After`, `X-Waiting-Room-Status: QUEUED | FULL`, `X-Waiting-Room-Position` (when queued), and `error: WAITING_ROOM_QUEUED | WAITING_ROOM_FULL`.
- **Request**: `{"store_id":"store-1","product_id":"sku-1","qty":1}`
- **Responses**: `200 OK` `{"reservation_id":"..."}`, `409 Conflict` (insufficient stock), `429 Too Many Requests` (`Retry-After`).

### `POST /api/checkout`
- **Auth**: `Authorization: Bearer <jwt>`
- **Required Header**: `Idempotency-Key: <unique-key>`
- **Rate Limit**: `10 req / 10s` per user (fail-closed `503` on Redis outage)
- **Request**: `{"reservation_id":"..."}`
- **Responses**: `200 OK` (`OrderResponse` in `PAYMENT_PENDING`), `409 Conflict` (idempotency payload mismatch or inactive reservation).

### `GET /api/orders/{id}`
- **Auth**: `Authorization: Bearer <jwt>`
- **Response (`200 OK`)**: Full order status (`PAYMENT_PENDING`, `CONFIRMATION_PENDING`, `CONFIRMED`, `COMPENSATION_PENDING`, `FAILED`, `EXPIRED`) and refund status.

### `POST /api/payments/webhook`
- **Auth**: `X-Signature: t=<unix_seconds>,v1=<hex_hmac_sha256>` over `<t>.<raw_body_bytes>`
- **Response**: `200 OK` `{"status":"accepted"}`, `401 Unauthorized` on invalid/stale signature.

### `POST /api/eval/setup`
- **Auth**: Gated by `EVAL_SETUP_ENABLED=true` in `inventory-service` (returns `404` when `false`).
- **Request**: `{"store_id":"...","product_id":"...","stock":100,"users":10}`
- **Response (`200 OK`)**: `{"users":[{"id":"eval-user-1","token":"<jwt>"}]}`

## 2. Internal & Operational Endpoints (Private Docker Network Only)
Protected by `X-Service-Auth`:
- `inventory-service:8082`: `POST /internal/reservations/{id}/confirm`, `POST /internal/reservations/{id}/release`, `GET /internal/reservations/{id}`, `GET /internal/inventory/{storeId}/{productId}`
- `catalog-service:8081`: `POST /internal/catalog/replay`
- `ops-service:8085`: `GET /ops/health-summary`, `GET /ops/metrics`, `GET /ops/logs`, `GET /ops/flash-sale-status`, `POST /ops/ask`

OpenAPI specs are exported in [`docs/openapi/`](openapi/).

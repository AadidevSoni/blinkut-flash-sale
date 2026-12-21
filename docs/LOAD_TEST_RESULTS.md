# Blinkut Load Test Results (k6)

All results below were measured locally against the full 14-container Docker Compose stack (`api-gateway` -> downstream services -> PostgreSQL 16.6, Redis 7.4.2, Redpanda v24.3.6). No synthetic or projected numbers are included.

## Test Environment
- **Host OS**: macOS `26.2` (`aarch64`, Apple Silicon)
- **Docker Desktop**: Engine `29.10.2`, ~8 GB Docker memory limit
- **Load Generator**: `k6 v2.4.0` (`darwin/arm64`)
- **Script**: [`load-tests/flash-sale.js`](file:///Users/aadidev/blinkut-flash-sale/load-tests/flash-sale.js)

## Scenario 1: Contended Inventory Reservations (`contended`)
**Command**:
```bash
k6 run -e SCENARIO=contended -e STORE_ID=k6-contended -e PRODUCT_ID=sku-1 -e STOCK=100 -e USERS=50 -e VUS=30 load-tests/flash-sale.js
```
**Measured Results**:
- **Iterations**: `300` across `30 VUs` (`1.7s` total)
- **Throughput**: `174.27 req/s` (`301` HTTP requests)
- **Successful Reservations**: `100`
- **409 Conflicts**: `200`
- **Unexpected Errors (5xx / other)**: `0` (`0.00%`)
- **Latency (`http_req_duration`)**: `avg=166.07ms`, `med=154.48ms`, `p(90)=300.62ms`, `p(95)=356.45ms`, `max=606.46ms`
- **Authoritative PostgreSQL Verification**:
  - `available = 0`, `reserved = 100`, `sold = 0`, `total_stock = 100`
  - `available + reserved + sold = total_stock`: **true**
  - **Oversold**: **0**

## Scenario 2: Mixed Catalogue, Reservation, Checkout & Signed Webhook (`mixed`)
**Command**:
```bash
k6 run -e SCENARIO=mixed -e STORE_ID=k6-mixed -e PRODUCT_ID=sku-1 -e STOCK=200 -e USERS=100 -e VUS=25 -e DURATION=15s load-tests/flash-sale.js
```
**Measured Results**:
- **Duration / VUs**: `15s` at `25 VUs` (`8,217` iterations)
- **Throughput**: `586.29 req/s` (`8,818` HTTP requests)
- **Successful Reservations**: `200`
- **Confirmed Orders (after signed webhook)**: `200`
- **429 Rate-Limited Responses**: `1,433` (`95.28/s`)
- **409 Conflicts**: `5,272`
- **Unexpected Errors (5xx / other)**: `0` (`0.00%`)
- **Latency (`http_req_duration`)**: `avg=42.43ms`, `med=10.66ms`, `p(90)=89.68ms`, `p(95)=106.71ms` (`p(95)=283.57ms` for 2xx responses)
- **Checkout Latency (`blinkut_k6_checkout_latency_ms`)**: `avg=295.07ms`, `med=186.13ms`, `p(95)=1056.88ms`
- **Authoritative PostgreSQL Verification**:
  - `available = 0`, `reserved = 0`, `sold = 200`, `total_stock = 200`
  - `available + reserved + sold = total_stock`: **true**
  - **Oversold**: **0**

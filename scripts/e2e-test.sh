#!/usr/bin/env bash
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://127.0.0.1:8080}"
SERVICE_AUTH="${SERVICE_AUTH_TOKEN:-dev-only-internal-service-token}"
WEBHOOK_SECRET="${PAYMENT_WEBHOOK_SECRET:-dev-only-webhook-secret}"
STORE_ID="e2e-store"
PRODUCT_ID="e2e-sku-1"

echo "==> 1. Eval setup seeds stock=5 and 2 users"
SETUP_JSON=$(curl -fsS -X POST "$GATEWAY_URL/api/eval/setup" \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"$STORE_ID\",\"product_id\":\"$PRODUCT_ID\",\"stock\":5,\"users\":2}")
TOKEN1=$(echo "$SETUP_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['users'][0]['token'])")
echo "Seeded eval users; token1 acquired."

echo "==> 2. Wait for Catalog projection to reflect InventorySeeded"
for i in $(seq 1 20); do
  CAT_JSON=$(curl -fsS "$GATEWAY_URL/api/stores/$STORE_ID/products")
  AVAIL=$(echo "$CAT_JSON" | python3 -c "import sys,json; p=json.load(sys.stdin)['products']; print(p[0]['available_estimate'] if p else -1)")
  if [ "$AVAIL" = "5" ]; then
    echo "Catalog shows available_estimate=5"
    break
  fi
  sleep 0.5
done
[ "$AVAIL" = "5" ] || { echo "Catalog did not project seeded stock in time"; exit 1; }

echo "==> 3. Reserve inventory (qty=2)"
CORR_ID="e2e-corr-$(date +%s)"
RES_JSON=$(curl -fsS -X POST "$GATEWAY_URL/api/cart/reserve" \
  -H "Authorization: Bearer $TOKEN1" \
  -H "X-Correlation-Id: $CORR_ID" \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"$STORE_ID\",\"product_id\":\"$PRODUCT_ID\",\"qty\":2}")
RES_ID=$(echo "$RES_JSON" | python3 -c "import sys,json; print(json.load(sys.stdin)['reservation_id'])")
echo "Reserved reservation_id=$RES_ID"

echo "==> 4. Initiate checkout with Idempotency-Key (and verify duplicate idempotency)"
IDEMP_KEY="e2e-idem-$(date +%s)"
CHK1=$(curl -fsS -X POST "$GATEWAY_URL/api/checkout" \
  -H "Authorization: Bearer $TOKEN1" \
  -H "Idempotency-Key: $IDEMP_KEY" \
  -H "X-Correlation-Id: $CORR_ID" \
  -H "Content-Type: application/json" \
  -d "{\"reservation_id\":\"$RES_ID\"}")
CHK2=$(curl -fsS -X POST "$GATEWAY_URL/api/checkout" \
  -H "Authorization: Bearer $TOKEN1" \
  -H "Idempotency-Key: $IDEMP_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"reservation_id\":\"$RES_ID\"}")
ORD_ID=$(echo "$CHK1" | python3 -c "import sys,json; print(json.load(sys.stdin)['order_id'])")
ORD_ID2=$(echo "$CHK2" | python3 -c "import sys,json; print(json.load(sys.stdin)['order_id'])")
PAY_REF=$(echo "$CHK1" | python3 -c "import sys,json; print(json.load(sys.stdin)['payment_ref'])")
[ "$ORD_ID" = "$ORD_ID2" ] || { echo "Idempotency mismatch"; exit 1; }
echo "Checkout order_id=$ORD_ID (idempotent replay verified)"

echo "==> 5. Deliver signed payment webhook (and duplicate delivery)"
WH_BODY="{\"event_id\":\"e2e-wh-$ORD_ID\",\"event_type\":\"PAYMENT_WEBHOOK\",\"order_id\":\"$ORD_ID\",\"provider_ref\":\"$PAY_REF\",\"status\":\"SUCCEEDED\"}"
TS=$(date +%s)
SIG_HEX=$(python3 -c "import hmac,hashlib,sys; print(hmac.new(b'$WEBHOOK_SECRET', f'$TS.'.encode()+sys.stdin.buffer.read(), hashlib.sha256).hexdigest())" <<< "$WH_BODY" | tr -d '\n')
# Use exact body bytes without trailing newline
SIG_HEX=$(python3 -c "import hmac,hashlib; body=b'''$WH_BODY'''; print(hmac.new(b'$WEBHOOK_SECRET', b'$TS.'+body, hashlib.sha256).hexdigest())")
curl -fsS -X POST "$GATEWAY_URL/api/payments/webhook" \
  -H "X-Signature: t=$TS,v1=$SIG_HEX" \
  -H "X-Correlation-Id: $CORR_ID" \
  -H "Content-Type: application/json" \
  --data-binary "$WH_BODY" >/dev/null
curl -fsS -X POST "$GATEWAY_URL/api/payments/webhook" \
  -H "X-Signature: t=$TS,v1=$SIG_HEX" \
  -H "Content-Type: application/json" \
  --data-binary "$WH_BODY" >/dev/null

echo "==> 6. Verify Order becomes CONFIRMED"
ORD_STATUS=$(curl -fsS "$GATEWAY_URL/api/orders/$ORD_ID" -H "Authorization: Bearer $TOKEN1" | python3 -c "import sys,json; print(json.load(sys.stdin)['status'])")
echo "Order status: $ORD_STATUS"
[ "$ORD_STATUS" = "CONFIRMED" ] || { echo "Expected CONFIRMED, got $ORD_STATUS"; exit 1; }

echo "==> 7. Verify insufficient inventory returns 409"
HTTP_409=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$GATEWAY_URL/api/cart/reserve" \
  -H "Authorization: Bearer $TOKEN1" \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"$STORE_ID\",\"product_id\":\"$PRODUCT_ID\",\"qty\":99}")
echo "Insufficient stock HTTP status: $HTTP_409"
[ "$HTTP_409" = "409" ] || { echo "Expected 409, got $HTTP_409"; exit 1; }

echo "==> 8. Verify authoritative inventory invariant in PostgreSQL"
docker exec blinkut-postgres psql -U blinkut -d blinkut -tAc \
  "SELECT available, reserved, sold, total_stock, (available + reserved + sold = total_stock) AS invariant_ok FROM inventory.inventory WHERE store_id='$STORE_ID' AND product_id='$PRODUCT_ID';"

echo "==> 9. Verify notification persisted in notification.notifications"
sleep 1
docker exec blinkut-postgres psql -U blinkut -d blinkut -tAc \
  "SELECT notification_type, status FROM notification.notifications WHERE correlation_id='$CORR_ID' ORDER BY created_at;"

echo "==> 10. Verify Ops Service health, metrics, and AI Ops /ops/ask"
docker exec blinkut-ops-service wget -q -O - --header="X-Service-Auth: $SERVICE_AUTH" http://127.0.0.1:8085/ops/health-summary
echo ""
docker exec blinkut-ops-service wget -q -O - --header="X-Service-Auth: $SERVICE_AUTH" --header="Content-Type: application/json" \
  --post-data='{"question":"Why did checkout errors or traffic happen?","minutes":10}' \
  http://127.0.0.1:8085/ops/ask | head -c 500
echo ""
echo "==> E2E verification complete."

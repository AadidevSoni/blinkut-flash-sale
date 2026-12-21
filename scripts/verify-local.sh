#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="infra/docker-compose.yml"
COMPOSE_CMD="docker compose"
if ! docker compose version >/dev/null 2>&1; then
  COMPOSE_CMD="docker-compose"
fi

echo "==> Checking container status..."
$COMPOSE_CMD -f "$COMPOSE_FILE" ps

echo "==> Verifying PostgreSQL connectivity and schemas..."
docker exec blinkut-postgres pg_isready -U "${POSTGRES_USER:-blinkut}" -d "${POSTGRES_DB:-blinkut}"
docker exec blinkut-postgres psql -U "${POSTGRES_USER:-blinkut}" -d "${POSTGRES_DB:-blinkut}" -tAc \
  "SELECT schema_name FROM information_schema.schemata WHERE schema_name IN ('inventory','checkout','catalog','notification','ops') ORDER BY schema_name;"

echo "==> Verifying Redis PING..."
docker exec blinkut-redis redis-cli -a "${REDIS_PASSWORD:-blinkut_redis_dev}" ping

echo "==> Verifying Redpanda cluster health & host Kafka API (127.0.0.1:19092)..."
docker exec blinkut-redpanda rpk cluster health
docker exec blinkut-redpanda rpk topic list --brokers 127.0.0.1:19092 || true
docker exec blinkut-redpanda rpk topic list --brokers redpanda:9092 || true

echo "==> Verifying Redpanda Console (127.0.0.1:8090)..."
curl -fsS -o /dev/null -w "Redpanda Console HTTP %{http_code}\n" http://127.0.0.1:8090/

echo "==> Verifying Prometheus readiness & targets (127.0.0.1:9090)..."
curl -fsS http://127.0.0.1:9090/-/ready && echo ""
curl -fsS http://127.0.0.1:9090/api/v1/targets | grep -o '"job":"[^"]*"' | sort -u

echo "==> Verifying Loki readiness (127.0.0.1:3100)..."
curl -fsS http://127.0.0.1:3100/ready && echo ""

echo "==> Verifying Grafana health & provisioned datasources (127.0.0.1:3000)..."
curl -fsS http://127.0.0.1:3000/api/health && echo ""
curl -fsS -u "${GRAFANA_ADMIN_USER:-admin}:${GRAFANA_ADMIN_PASSWORD:-blinkut_grafana_dev}" \
  http://127.0.0.1:3000/api/datasources | grep -o '"name":"[^"]*"'

echo "==> Local infrastructure verification complete."

# Blinkut — Zero-Oversell Flash Sale Platform

A production-minded distributed backend for high-concurrency flash sales that enforces zero inventory oversell using PostgreSQL atomic conditional updates, transactional outbox publishing, persisted saga orchestration, CQRS read projections, Redis spike protection, and full Prometheus/Loki/Grafana observability.

## Architecture Overview

- **`api-gateway` (`8080`, Public)**: Sole public HTTP entry point; JWT authentication, `X-Correlation-Id` propagation, Redis-backed rate limiting, and waiting-room admission.
- **`catalog-service` (`8081`, Internal)**: CQRS product listing read model with Redis caching and genuine projection replay.
- **`inventory-service` (`8082`, Internal)**: Authoritative stock, atomic reservations, TTL expiry, transactional outbox, and gated `POST /api/eval/setup`.
- **`checkout-service` (`8083`, Internal)**: Order lifecycle, persisted Saga state machine, `Idempotency-Key` enforcement, mock payment provider, and HMAC-SHA256 webhook verification.
- **`notification-service` (`8084`, Internal)**: Idempotent Kafka/Redpanda event consumer for order notifications.
- **`ops-service` (`8085`, Internal)**: Bounded Prometheus (PromQL) and Loki (LogQL) incident correlation and AI Ops explanation (deterministic fallback + optional LLM).
- **Shared Modules**: `platform-contracts` (versioned `EventEnvelope` with `aggregate_version`, topic/header constants) and `platform-observability` (JSON logging, correlation ID filters, Micrometer tags).

## Prerequisites

- **Java 21** (e.g., OpenJDK 21; set `JAVA_HOME` accordingly)
- **Maven** (via included `./mvnw` wrapper)
- **Docker Desktop** (for local Docker Compose infrastructure and Testcontainers; run from host terminal if an agent sandbox restricts `/var/run/docker.sock`)
- **k6** (for load testing in later phases)

## Quick Build (Phase 0)

```bash
export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
./mvnw clean verify
```

## Environment Variables

See [`.env.example`](file:///Users/aadidev/blinkut-flash-sale/.env.example) for all configuration variables. Never commit `.env` or real secrets.

## Documentation

- [ARCHITECTURE.md](file:///Users/aadidev/blinkut-flash-sale/ARCHITECTURE.md) — Service boundaries, consistency model, event ordering, and tradeoffs.

-- Checkout Service Schema (owned exclusively by checkout-service via Flyway)

CREATE TABLE IF NOT EXISTS checkout.orders (
    order_id          UUID PRIMARY KEY,
    reservation_id    UUID NOT NULL UNIQUE,
    store_id          VARCHAR(64) NOT NULL,
    product_id        VARCHAR(64) NOT NULL,
    user_id           VARCHAR(128) NOT NULL,
    qty               INT NOT NULL CHECK (qty > 0),
    amount_cents      BIGINT NOT NULL DEFAULT 1000 CHECK (amount_cents >= 0),
    status            VARCHAR(32) NOT NULL CHECK (status IN (
        'RESERVATION_PENDING',
        'PAYMENT_PENDING',
        'PAYMENT_SUCCEEDED',
        'CONFIRMATION_PENDING',
        'CONFIRMED',
        'COMPENSATION_PENDING',
        'FAILED',
        'EXPIRED'
    )),
    aggregate_version BIGINT NOT NULL DEFAULT 1,
    payment_ref       VARCHAR(128),
    refund_status     VARCHAR(32) CHECK (refund_status IS NULL OR refund_status IN ('PENDING', 'REFUNDED', 'FAILED')),
    refund_ref        VARCHAR(128),
    failure_reason    TEXT,
    expires_at        TIMESTAMPTZ NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_orders_recoverable
    ON checkout.orders (status, updated_at)
    WHERE status IN ('PAYMENT_PENDING', 'PAYMENT_SUCCEEDED', 'CONFIRMATION_PENDING', 'COMPENSATION_PENDING');

CREATE TABLE IF NOT EXISTS checkout.order_state_transitions (
    id              BIGSERIAL PRIMARY KEY,
    order_id        UUID NOT NULL REFERENCES checkout.orders (order_id),
    from_status     VARCHAR(32),
    to_status       VARCHAR(32) NOT NULL,
    reason          TEXT,
    correlation_id  VARCHAR(128),
    transitioned_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_order_transitions_order_id
    ON checkout.order_state_transitions (order_id, transitioned_at);

CREATE TABLE IF NOT EXISTS checkout.idempotency_keys (
    idempotency_key VARCHAR(128) PRIMARY KEY,
    user_id         VARCHAR(128) NOT NULL,
    request_hash    VARCHAR(128) NOT NULL,
    order_id        UUID NOT NULL REFERENCES checkout.orders (order_id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS checkout.payment_attempts (
    attempt_id   UUID PRIMARY KEY,
    order_id     UUID NOT NULL REFERENCES checkout.orders (order_id),
    provider_ref VARCHAR(128) NOT NULL UNIQUE,
    amount_cents BIGINT NOT NULL CHECK (amount_cents >= 0),
    status       VARCHAR(32) NOT NULL CHECK (status IN ('INITIATED', 'SUCCEEDED', 'FAILED', 'REFUND_PENDING', 'REFUNDED')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS checkout.webhook_receipts (
    webhook_event_id VARCHAR(128) PRIMARY KEY,
    provider_ref     VARCHAR(128) NOT NULL,
    event_type       VARCHAR(64) NOT NULL,
    signature_ts     BIGINT NOT NULL,
    payload_hash     VARCHAR(128) NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS checkout.outbox_events (
    event_id          UUID PRIMARY KEY,
    topic             VARCHAR(128) NOT NULL,
    aggregate_type    VARCHAR(64) NOT NULL,
    aggregate_id      VARCHAR(128) NOT NULL,
    aggregate_version BIGINT NOT NULL,
    partition_key     VARCHAR(128) NOT NULL,
    event_type        VARCHAR(64) NOT NULL,
    event_version     INT NOT NULL,
    payload           JSONB NOT NULL,
    correlation_id    VARCHAR(128),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at      TIMESTAMPTZ,
    retry_count       INT NOT NULL DEFAULT 0,
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error        TEXT,
    CONSTRAINT uq_checkout_outbox_aggregate_version UNIQUE (aggregate_id, aggregate_version)
);

CREATE INDEX IF NOT EXISTS idx_checkout_outbox_unpublished
    ON checkout.outbox_events (aggregate_id, aggregate_version)
    WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS checkout.consumer_inbox (
    consumer_group VARCHAR(128) NOT NULL,
    event_id       UUID NOT NULL,
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

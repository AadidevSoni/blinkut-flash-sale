-- Inventory Service Schema (owned exclusively by inventory-service via Flyway)

CREATE TABLE IF NOT EXISTS inventory.inventory (
    store_id    VARCHAR(64) NOT NULL,
    product_id  VARCHAR(64) NOT NULL,
    total_stock INT NOT NULL,
    available   INT NOT NULL,
    reserved    INT NOT NULL,
    sold        INT NOT NULL,
    version     BIGINT NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id),
    CONSTRAINT chk_inventory_nonnegative CHECK (
        total_stock >= 0 AND available >= 0 AND reserved >= 0 AND sold >= 0
    ),
    CONSTRAINT chk_inventory_conservation CHECK (
        available + reserved + sold = total_stock
    )
);

CREATE TABLE IF NOT EXISTS inventory.reservations (
    reservation_id UUID PRIMARY KEY,
    store_id       VARCHAR(64) NOT NULL,
    product_id     VARCHAR(64) NOT NULL,
    user_id        VARCHAR(128) NOT NULL,
    qty            INT NOT NULL CHECK (qty > 0),
    status         VARCHAR(16) NOT NULL CHECK (status IN ('ACTIVE', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
    expires_at     TIMESTAMPTZ NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT fk_reservations_inventory
        FOREIGN KEY (store_id, product_id) REFERENCES inventory.inventory (store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_reservations_active_expires
    ON inventory.reservations (expires_at)
    WHERE status = 'ACTIVE';

CREATE TABLE IF NOT EXISTS inventory.eval_test_users (
    user_id    VARCHAR(128) PRIMARY KEY,
    token_hash VARCHAR(128) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS inventory.outbox_events (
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
    CONSTRAINT uq_outbox_aggregate_version UNIQUE (aggregate_id, aggregate_version)
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON inventory.outbox_events (aggregate_id, aggregate_version)
    WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS inventory.consumer_inbox (
    consumer_group VARCHAR(128) NOT NULL,
    event_id       UUID NOT NULL,
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

-- Catalog Service Schema (owned exclusively by catalog-service via Flyway)

CREATE TABLE IF NOT EXISTS catalog.projection_state (
    id                INT PRIMARY KEY CHECK (id = 1),
    active_generation BIGINT NOT NULL DEFAULT 1,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO catalog.projection_state (id, active_generation)
VALUES (1, 1)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS catalog.product_catalog_view (
    generation         BIGINT NOT NULL DEFAULT 1,
    store_id           VARCHAR(64) NOT NULL,
    product_id         VARCHAR(64) NOT NULL,
    available_estimate INT NOT NULL CHECK (available_estimate >= 0),
    reserved_estimate  INT NOT NULL DEFAULT 0 CHECK (reserved_estimate >= 0),
    sold_estimate      INT NOT NULL DEFAULT 0 CHECK (sold_estimate >= 0),
    total_stock        INT NOT NULL CHECK (total_stock >= 0),
    last_event_version BIGINT NOT NULL DEFAULT 0,
    last_event_type    VARCHAR(64),
    stock_updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (generation, store_id, product_id)
);

CREATE INDEX IF NOT EXISTS idx_catalog_view_gen_store
    ON catalog.product_catalog_view (generation, store_id, product_id);

CREATE TABLE IF NOT EXISTS catalog.consumer_inbox (
    consumer_group VARCHAR(128) NOT NULL,
    event_id       UUID NOT NULL,
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE IF NOT EXISTS catalog.poison_events (
    id             BIGSERIAL PRIMARY KEY,
    topic          VARCHAR(128) NOT NULL,
    partition_key  VARCHAR(128),
    raw_payload    TEXT NOT NULL,
    error_message  TEXT NOT NULL,
    correlation_id VARCHAR(128),
    failed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

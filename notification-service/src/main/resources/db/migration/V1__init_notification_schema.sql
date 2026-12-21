-- Notification Service Schema (owned exclusively by notification-service via Flyway)

CREATE TABLE IF NOT EXISTS notification.notifications (
    notification_id   UUID PRIMARY KEY,
    event_id          UUID NOT NULL UNIQUE,
    aggregate_id      VARCHAR(128) NOT NULL,
    user_id           VARCHAR(128) NOT NULL,
    notification_type VARCHAR(64) NOT NULL,
    channel           VARCHAR(32) NOT NULL DEFAULT 'MOCK_IN_APP',
    status            VARCHAR(24) NOT NULL CHECK (status IN ('PENDING', 'SENT', 'FAILED')),
    attempt_count     INT NOT NULL DEFAULT 0,
    next_attempt_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error        TEXT,
    payload           JSONB NOT NULL,
    correlation_id    VARCHAR(128),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_notifications_pending_retry
    ON notification.notifications (next_attempt_at)
    WHERE status = 'PENDING';

CREATE TABLE IF NOT EXISTS notification.consumer_inbox (
    consumer_group VARCHAR(128) NOT NULL,
    event_id       UUID NOT NULL,
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE IF NOT EXISTS notification.poison_events (
    id             BIGSERIAL PRIMARY KEY,
    topic          VARCHAR(128) NOT NULL,
    partition_key  VARCHAR(128),
    raw_payload    TEXT NOT NULL,
    error_message  TEXT NOT NULL,
    correlation_id VARCHAR(128),
    failed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

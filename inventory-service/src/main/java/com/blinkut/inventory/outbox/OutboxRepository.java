package com.blinkut.inventory.outbox;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public class OutboxRepository {

    public record OutboxRecord(
            UUID eventId,
            String topic,
            String aggregateId,
            long aggregateVersion,
            String partitionKey,
            String payloadJson,
            String correlationId,
            int retryCount
    ) {
    }

    private final JdbcTemplate jdbc;

    public OutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(
            UUID eventId,
            String topic,
            String aggregateType,
            String aggregateId,
            long aggregateVersion,
            String partitionKey,
            String eventType,
            int eventVersion,
            String payloadJson,
            String correlationId
    ) {
        jdbc.update(
                """
                INSERT INTO inventory.outbox_events
                    (event_id, topic, aggregate_type, aggregate_id, aggregate_version,
                     partition_key, event_type, event_version, payload, correlation_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?)
                """,
                eventId, topic, aggregateType, aggregateId, aggregateVersion,
                partitionKey, eventType, eventVersion, payloadJson, correlationId
        );
    }

    /**
     * Fetches unpublished events in strict per-aggregate version order.
     * An event for aggregate A at version V is eligible only when no earlier
     * unpublished version (< V) exists for aggregate A.
     */
    public List<OutboxRecord> lockNextPublishableBatch(int batchSize) {
        return jdbc.query(
                """
                SELECT o.event_id, o.topic, o.aggregate_id, o.aggregate_version,
                       o.partition_key, o.payload::text AS payload_json,
                       o.correlation_id, o.retry_count
                FROM inventory.outbox_events o
                WHERE o.published_at IS NULL
                  AND o.next_attempt_at <= now()
                  AND NOT EXISTS (
                      SELECT 1
                      FROM inventory.outbox_events prev
                      WHERE prev.aggregate_id = o.aggregate_id
                        AND prev.published_at IS NULL
                        AND prev.aggregate_version < o.aggregate_version
                  )
                ORDER BY o.aggregate_id, o.aggregate_version ASC
                LIMIT ?
                FOR UPDATE OF o SKIP LOCKED
                """,
                (rs, rowNum) -> new OutboxRecord(
                        UUID.fromString(rs.getString("event_id")),
                        rs.getString("topic"),
                        rs.getString("aggregate_id"),
                        rs.getLong("aggregate_version"),
                        rs.getString("partition_key"),
                        rs.getString("payload_json"),
                        rs.getString("correlation_id"),
                        rs.getInt("retry_count")
                ),
                batchSize
        );
    }

    public void markPublished(UUID eventId) {
        jdbc.update(
                "UPDATE inventory.outbox_events SET published_at = now(), last_error = NULL WHERE event_id = ?",
                eventId
        );
    }

    public void markRetry(UUID eventId, int nextRetryCount, Instant nextAttemptAt, String error) {
        jdbc.update(
                """
                UPDATE inventory.outbox_events
                SET retry_count = ?,
                    next_attempt_at = ?,
                    last_error = ?
                WHERE event_id = ?
                """,
                nextRetryCount, Timestamp.from(nextAttemptAt), error, eventId
        );
    }

    public long countUnpublished() {
        Long count = jdbc.queryForObject(
                "SELECT count(*) FROM inventory.outbox_events WHERE published_at IS NULL",
                Long.class
        );
        return count == null ? 0L : count;
    }
}

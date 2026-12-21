package com.blinkut.notification.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class NotificationRepository {

    public record NotificationRow(
            UUID notificationId,
            UUID eventId,
            String aggregateId,
            String userId,
            String notificationType,
            String status,
            int attemptCount,
            String payloadJson,
            String correlationId
    ) {
    }

    private static final RowMapper<NotificationRow> ROW_MAPPER = (rs, rowNum) -> new NotificationRow(
            UUID.fromString(rs.getString("notification_id")),
            UUID.fromString(rs.getString("event_id")),
            rs.getString("aggregate_id"),
            rs.getString("user_id"),
            rs.getString("notification_type"),
            rs.getString("status"),
            rs.getInt("attempt_count"),
            rs.getString("payload_json"),
            rs.getString("correlation_id")
    );

    private final JdbcTemplate jdbc;

    public NotificationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public boolean tryRecordInbox(String consumerGroup, UUID eventId) {
        int inserted = jdbc.update(
                """
                INSERT INTO notification.consumer_inbox (consumer_group, event_id)
                VALUES (?, ?)
                ON CONFLICT (consumer_group, event_id) DO NOTHING
                """,
                consumerGroup, eventId
        );
        return inserted == 1;
    }

    public void insertPendingNotification(
            UUID notificationId,
            UUID eventId,
            String aggregateId,
            String userId,
            String notificationType,
            String payloadJson,
            String correlationId
    ) {
        jdbc.update(
                """
                INSERT INTO notification.notifications
                    (notification_id, event_id, aggregate_id, user_id, notification_type,
                     channel, status, attempt_count, payload, correlation_id)
                VALUES (?, ?, ?, ?, ?, 'MOCK_IN_APP', 'PENDING', 0, ?::jsonb, ?)
                ON CONFLICT (event_id) DO NOTHING
                """,
                notificationId, eventId, aggregateId, userId, notificationType, payloadJson, correlationId
        );
    }

    public void markSent(UUID notificationId, int attemptCount) {
        jdbc.update(
                """
                UPDATE notification.notifications
                SET status = 'SENT',
                    attempt_count = ?,
                    last_error = NULL,
                    updated_at = now()
                WHERE notification_id = ?
                """,
                attemptCount, notificationId
        );
    }

    public void markRetryOrFailed(
            UUID notificationId,
            int attemptCount,
            boolean exhausted,
            Instant nextAttemptAt,
            String error
    ) {
        jdbc.update(
                """
                UPDATE notification.notifications
                SET status = ?,
                    attempt_count = ?,
                    next_attempt_at = ?,
                    last_error = ?,
                    updated_at = now()
                WHERE notification_id = ?
                """,
                exhausted ? "FAILED" : "PENDING",
                attemptCount,
                Timestamp.from(nextAttemptAt),
                error,
                notificationId
        );
    }

    public List<NotificationRow> findDuePending(int limit) {
        return jdbc.query(
                """
                SELECT notification_id, event_id, aggregate_id, user_id, notification_type,
                       status, attempt_count, payload::text AS payload_json, correlation_id
                FROM notification.notifications
                WHERE status = 'PENDING'
                  AND next_attempt_at <= now()
                ORDER BY next_attempt_at ASC
                LIMIT ?
                """,
                ROW_MAPPER,
                limit
        );
    }

    public Optional<NotificationRow> findByEventId(UUID eventId) {
        List<NotificationRow> rows = jdbc.query(
                """
                SELECT notification_id, event_id, aggregate_id, user_id, notification_type,
                       status, attempt_count, payload::text AS payload_json, correlation_id
                FROM notification.notifications
                WHERE event_id = ?
                """,
                ROW_MAPPER,
                eventId
        );
        return rows.stream().findFirst();
    }

    public void recordPoisonEvent(
            String topic,
            String partitionKey,
            String rawPayload,
            String errorMessage,
            String correlationId
    ) {
        jdbc.update(
                """
                INSERT INTO notification.poison_events (topic, partition_key, raw_payload, error_message, correlation_id)
                VALUES (?, ?, ?, ?, ?)
                """,
                topic, partitionKey, rawPayload, errorMessage, correlationId
        );
    }
}

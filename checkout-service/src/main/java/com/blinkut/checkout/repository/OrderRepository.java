package com.blinkut.checkout.repository;

import com.blinkut.checkout.api.OrderResponse;
import com.blinkut.checkout.domain.OrderStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class OrderRepository {

    public record IdempotencyRecord(String idempotencyKey, String requestHash, UUID orderId) {
    }

    public record OrderRow(
            UUID orderId,
            UUID reservationId,
            String storeId,
            String productId,
            String userId,
            int qty,
            long amountCents,
            OrderStatus status,
            long aggregateVersion,
            String paymentRef,
            String refundStatus,
            String refundRef,
            String failureReason,
            Instant expiresAt,
            Instant createdAt,
            Instant updatedAt
    ) {
        public OrderResponse toResponse() {
            return new OrderResponse(
                    orderId,
                    reservationId,
                    storeId,
                    productId,
                    qty,
                    status.name(),
                    paymentRef,
                    refundStatus,
                    refundRef,
                    failureReason,
                    createdAt,
                    updatedAt
            );
        }
    }

    private static final RowMapper<OrderRow> ORDER_ROW_MAPPER = (rs, rowNum) -> new OrderRow(
            UUID.fromString(rs.getString("order_id")),
            UUID.fromString(rs.getString("reservation_id")),
            rs.getString("store_id"),
            rs.getString("product_id"),
            rs.getString("user_id"),
            rs.getInt("qty"),
            rs.getLong("amount_cents"),
            OrderStatus.valueOf(rs.getString("status")),
            rs.getLong("aggregate_version"),
            rs.getString("payment_ref"),
            rs.getString("refund_status"),
            rs.getString("refund_ref"),
            rs.getString("failure_reason"),
            rs.getTimestamp("expires_at").toInstant(),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<IdempotencyRecord> findIdempotency(String idempotencyKey) {
        List<IdempotencyRecord> rows = jdbc.query(
                "SELECT idempotency_key, request_hash, order_id FROM checkout.idempotency_keys WHERE idempotency_key = ?",
                (rs, rowNum) -> new IdempotencyRecord(
                        rs.getString("idempotency_key"),
                        rs.getString("request_hash"),
                        UUID.fromString(rs.getString("order_id"))
                ),
                idempotencyKey
        );
        return rows.stream().findFirst();
    }

    public void insertOrder(
            UUID orderId,
            UUID reservationId,
            String storeId,
            String productId,
            String userId,
            int qty,
            long amountCents,
            OrderStatus status,
            String paymentRef,
            Instant expiresAt
    ) {
        jdbc.update(
                """
                INSERT INTO checkout.orders
                    (order_id, reservation_id, store_id, product_id, user_id, qty,
                     amount_cents, status, aggregate_version, payment_ref, expires_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                """,
                orderId, reservationId, storeId, productId, userId, qty,
                amountCents, status.name(), paymentRef, Timestamp.from(expiresAt)
        );
    }

    public void insertIdempotency(String idempotencyKey, String userId, String requestHash, UUID orderId) {
        jdbc.update(
                """
                INSERT INTO checkout.idempotency_keys (idempotency_key, user_id, request_hash, order_id)
                VALUES (?, ?, ?, ?)
                """,
                idempotencyKey, userId, requestHash, orderId
        );
    }

    public void insertTransition(
            UUID orderId,
            OrderStatus fromStatus,
            OrderStatus toStatus,
            String reason,
            String correlationId
    ) {
        jdbc.update(
                """
                INSERT INTO checkout.order_state_transitions
                    (order_id, from_status, to_status, reason, correlation_id)
                VALUES (?, ?, ?, ?, ?)
                """,
                orderId, fromStatus == null ? null : fromStatus.name(), toStatus.name(), reason, correlationId
        );
    }

    public void insertPaymentAttempt(UUID attemptId, UUID orderId, String providerRef, long amountCents) {
        jdbc.update(
                """
                INSERT INTO checkout.payment_attempts (attempt_id, order_id, provider_ref, amount_cents, status)
                VALUES (?, ?, ?, ?, 'INITIATED')
                """,
                attemptId, orderId, providerRef, amountCents
        );
    }

    public void updatePaymentAttemptStatus(UUID orderId, String status) {
        jdbc.update(
                "UPDATE checkout.payment_attempts SET status = ?, updated_at = now() WHERE order_id = ?",
                status, orderId
        );
    }

    public Optional<String> findPaymentAttemptStatus(UUID orderId) {
        List<String> rows = jdbc.query(
                "SELECT status FROM checkout.payment_attempts WHERE order_id = ? ORDER BY created_at DESC LIMIT 1",
                (rs, rowNum) -> rs.getString("status"),
                orderId
        );
        return rows.stream().findFirst();
    }

    public Optional<OrderRow> findOrder(UUID orderId) {
        List<OrderRow> rows = jdbc.query(
                "SELECT * FROM checkout.orders WHERE order_id = ?",
                ORDER_ROW_MAPPER,
                orderId
        );
        return rows.stream().findFirst();
    }

    public Optional<OrderRow> findOrderByReservationId(UUID reservationId) {
        List<OrderRow> rows = jdbc.query(
                "SELECT * FROM checkout.orders WHERE reservation_id = ?",
                ORDER_ROW_MAPPER,
                reservationId
        );
        return rows.stream().findFirst();
    }

    /**
     * Conditional atomic state transition. Increments aggregate_version on success.
     */
    public Optional<OrderRow> tryTransition(
            UUID orderId,
            OrderStatus expectedFrom,
            OrderStatus targetStatus,
            String refundStatus,
            String refundRef,
            String failureReason
    ) {
        List<OrderRow> rows = jdbc.query(
                """
                UPDATE checkout.orders
                SET status            = ?,
                    aggregate_version = aggregate_version + 1,
                    refund_status     = COALESCE(?, refund_status),
                    refund_ref        = COALESCE(?, refund_ref),
                    failure_reason    = COALESCE(?, failure_reason),
                    updated_at        = now()
                WHERE order_id = ?
                  AND status = ?
                RETURNING *
                """,
                ORDER_ROW_MAPPER,
                targetStatus.name(),
                refundStatus,
                refundRef,
                failureReason,
                orderId,
                expectedFrom.name()
        );
        return rows.stream().findFirst();
    }

    /**
     * Deduplicates webhook deliveries by webhook_event_id.
     * Returns true if this is the first time this webhook_event_id was seen.
     */
    public boolean tryRecordWebhookReceipt(
            String webhookEventId,
            String providerRef,
            String eventType,
            long signatureTs,
            String payloadHash
    ) {
        int inserted = jdbc.update(
                """
                INSERT INTO checkout.webhook_receipts
                    (webhook_event_id, provider_ref, event_type, signature_ts, payload_hash)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (webhook_event_id) DO NOTHING
                """,
                webhookEventId, providerRef, eventType, signatureTs, payloadHash
        );
        return inserted == 1;
    }

    public List<UUID> findRecoverableOrderIds(int limit) {
        return jdbc.query(
                """
                SELECT order_id
                FROM checkout.orders
                WHERE status IN ('PAYMENT_SUCCEEDED', 'CONFIRMATION_PENDING', 'COMPENSATION_PENDING')
                   OR (status = 'PAYMENT_PENDING' AND expires_at <= now())
                ORDER BY updated_at ASC
                LIMIT ?
                """,
                (rs, rowNum) -> UUID.fromString(rs.getString("order_id")),
                limit
        );
    }
}

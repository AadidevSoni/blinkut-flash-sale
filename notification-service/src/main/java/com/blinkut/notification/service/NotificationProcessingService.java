package com.blinkut.notification.service;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventEnvelope;
import com.blinkut.contracts.events.EventTypes;
import com.blinkut.notification.provider.NotificationProvider;
import com.blinkut.notification.repository.NotificationRepository;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Service
public class NotificationProcessingService {

    private static final Logger log = LoggerFactory.getLogger(NotificationProcessingService.class);

    private static final Map<String, String> EVENT_TO_NOTIFICATION_TYPE = Map.of(
            EventTypes.INVENTORY_RESERVED, "RESERVATION_CREATED",
            EventTypes.INVENTORY_CONFIRMED, "RESERVATION_CONFIRMED",
            EventTypes.INVENTORY_RELEASED, "RESERVATION_RELEASED",
            EventTypes.INVENTORY_EXPIRED, "RESERVATION_EXPIRED",
            EventTypes.ORDER_CONFIRMED, "ORDER_CONFIRMED",
            EventTypes.ORDER_FAILED, "ORDER_FAILED"
    );

    private final NotificationRepository repository;
    private final NotificationProvider provider;
    private final TransactionTemplate txTemplate;
    private final ObjectMapper objectMapper;
    private final int maxAttempts;

    private final Counter sentCounter;
    private final Counter failedCounter;
    private final Counter deduplicatedCounter;

    public NotificationProcessingService(
            NotificationRepository repository,
            NotificationProvider provider,
            TransactionTemplate txTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            @Value("${blinkut.notification.max-attempts:5}") int maxAttempts
    ) {
        this.repository = repository;
        this.provider = provider;
        this.txTemplate = txTemplate;
        this.objectMapper = objectMapper;
        this.maxAttempts = maxAttempts;
        this.sentCounter = meterRegistry.counter("blinkut.notification.sent");
        this.failedCounter = meterRegistry.counter("blinkut.notification.failed");
        this.deduplicatedCounter = meterRegistry.counter("blinkut.notification.deduplicated");
    }

    public void processEvent(String consumerGroup, String rawJson) {
        EventEnvelope<Map<String, Object>> envelope;
        try {
            envelope = objectMapper.readValue(rawJson, new TypeReference<>() {});
        } catch (Exception ex) {
            throw new PoisonNotificationException("Malformed event JSON", ex);
        }

        if (envelope.eventId() == null || envelope.eventType() == null || envelope.payload() == null) {
            throw new PoisonNotificationException("Missing required envelope fields", null);
        }

        String correlationId = envelope.correlationId() != null ? envelope.correlationId() : "system";
        MDC.put(CorrelationConstants.CORRELATION_ID_MDC_KEY, correlationId);
        try {
            String notificationType = resolveNotificationType(envelope);
            if (notificationType == null) {
                return;
            }

            UUID notificationId = UUID.randomUUID();
            String userId = String.valueOf(envelope.payload().getOrDefault("user_id", "system"));
            String aggregateId = envelope.aggregateId() != null ? envelope.aggregateId() : envelope.eventId().toString();
            String payloadJson = objectMapper.writeValueAsString(envelope.payload());

            NotificationRepository.NotificationRow persisted = txTemplate.execute(status -> {
                if (!repository.tryRecordInbox(consumerGroup, envelope.eventId())) {
                    deduplicatedCounter.increment();
                    log.debug("Duplicate notification event ignored eventId={}", envelope.eventId());
                    return null;
                }
                repository.insertPendingNotification(
                        notificationId,
                        envelope.eventId(),
                        aggregateId,
                        userId,
                        notificationType,
                        payloadJson,
                        correlationId
                );
                return repository.findByEventId(envelope.eventId()).orElse(null);
            });

            if (persisted != null && "PENDING".equals(persisted.status())) {
                attemptDelivery(persisted, envelope.payload());
            }
        } catch (PoisonNotificationException pne) {
            throw pne;
        } catch (Exception ex) {
            throw new IllegalStateException("Failed processing notification event", ex);
        } finally {
            MDC.remove(CorrelationConstants.CORRELATION_ID_MDC_KEY);
        }
    }

    public void attemptDelivery(NotificationRepository.NotificationRow row, Map<String, Object> parsedPayload) {
        int nextAttempt = row.attemptCount() + 1;
        try {
            Map<String, Object> payload = parsedPayload != null
                    ? parsedPayload
                    : objectMapper.readValue(row.payloadJson(), new TypeReference<>() {});
            provider.send(row.notificationId(), row.userId(), row.notificationType(), payload);
            repository.markSent(row.notificationId(), nextAttempt);
            sentCounter.increment();
        } catch (Exception ex) {
            boolean exhausted = nextAttempt >= maxAttempts;
            long backoffSeconds = Math.min(60L, 1L << Math.min(6, row.attemptCount()));
            Instant nextAttemptAt = Instant.now().plusSeconds(backoffSeconds);
            repository.markRetryOrFailed(
                    row.notificationId(),
                    nextAttempt,
                    exhausted,
                    nextAttemptAt,
                    truncate(ex.getMessage(), 500)
            );
            if (exhausted) {
                failedCounter.increment();
            }
            log.warn("Notification delivery failed id={} attempt={}/{} exhausted={}: {}",
                    row.notificationId(), nextAttempt, maxAttempts, exhausted, ex.getMessage());
        }
    }

    private String resolveNotificationType(EventEnvelope<Map<String, Object>> envelope) {
        if (EventTypes.ORDER_FAILED.equals(envelope.eventType())) {
            Object reason = envelope.payload().get("reason");
            Object refundStatus = envelope.payload().get("refund_status");
            if ("REFUNDED".equals(refundStatus) || "REFUNDED".equals(reason)) {
                return "REFUND_COMPLETED";
            }
            return "ORDER_FAILED";
        }
        return EVENT_TO_NOTIFICATION_TYPE.get(envelope.eventType());
    }

    private static String truncate(String msg, int max) {
        if (msg == null) {
            return "unknown error";
        }
        return msg.length() <= max ? msg : msg.substring(0, max);
    }

    public static class PoisonNotificationException extends RuntimeException {
        public PoisonNotificationException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}

package com.blinkut.notification;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventEnvelope;
import com.blinkut.contracts.events.EventTopics;
import com.blinkut.contracts.events.EventTypes;
import com.blinkut.notification.consumer.NotificationEventConsumer;
import com.blinkut.notification.provider.NotificationProvider;
import com.blinkut.notification.repository.NotificationRepository;
import com.blinkut.notification.service.NotificationProcessingService;
import com.blinkut.notification.service.NotificationRetryWorker;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@SpringBootTest(properties = {
        "blinkut.notification.kafka-listener-enabled=false",
        "blinkut.notification.retry-poll-ms=600000",
        "blinkut.notification.max-attempts=3"
})
class NotificationIntegrationTest extends AbstractNotificationPostgresTest {

    @Autowired
    private NotificationProcessingService processingService;

    @Autowired
    private NotificationRetryWorker retryWorker;

    @Autowired
    private NotificationEventConsumer eventConsumer;

    @Autowired
    private NotificationRepository repository;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @MockitoSpyBean
    private NotificationProvider notificationProvider;

    @BeforeEach
    void cleanDb() {
        jdbcTemplate.execute("TRUNCATE TABLE notification.notifications, notification.consumer_inbox, notification.poison_events");
    }

    @Test
    void processesOrderAndInventoryWorkflowsAndDeduplicatesDuplicates() throws Exception {
        UUID evt1 = UUID.randomUUID();
        String json = eventJson(evt1, EventTypes.ORDER_CONFIRMED, "ord-1", Map.of("user_id", "u-1", "order_id", "ord-1"));

        processingService.processEvent("notification-service-v1", json);
        processingService.processEvent("notification-service-v1", json);

        NotificationRepository.NotificationRow row = repository.findByEventId(evt1).orElseThrow();
        assertEquals("SENT", row.status());
        assertEquals("ORDER_CONFIRMED", row.notificationType());
        assertEquals(1, row.attemptCount());
        verify(notificationProvider, times(1)).send(any(), anyString(), anyString(), any());

        UUID evtRefund = UUID.randomUUID();
        String refundJson = eventJson(evtRefund, EventTypes.ORDER_FAILED, "ord-2",
                Map.of("user_id", "u-2", "order_id", "ord-2", "refund_status", "REFUNDED"));
        processingService.processEvent("notification-service-v1", refundJson);
        assertEquals("REFUND_COMPLETED", repository.findByEventId(evtRefund).orElseThrow().notificationType());
    }

    @Test
    void providerFailureRetriesWithBackoffAndRecovers() throws Exception {
        UUID evtId = UUID.randomUUID();
        String json = eventJson(evtId, EventTypes.INVENTORY_EXPIRED, "store-1:sku-1",
                Map.of("user_id", "u-3", "reservation_id", "res-3"));

        doThrow(new RuntimeException("Provider timeout"))
                .doNothing()
                .when(notificationProvider).send(any(), anyString(), anyString(), any());

        processingService.processEvent("notification-service-v1", json);
        NotificationRepository.NotificationRow pending = repository.findByEventId(evtId).orElseThrow();
        assertEquals("PENDING", pending.status());
        assertEquals(1, pending.attemptCount());

        // Clear backoff timer and run retry worker (simulating recovery/restart)
        jdbcTemplate.update("UPDATE notification.notifications SET next_attempt_at = now() - interval '1 second'");
        retryWorker.retryPendingNotifications();

        NotificationRepository.NotificationRow sent = repository.findByEventId(evtId).orElseThrow();
        assertEquals("SENT", sent.status());
        assertEquals(2, sent.attemptCount());
    }

    @Test
    void exhaustedRetriesMarkNotificationFailed() throws Exception {
        UUID evtId = UUID.randomUUID();
        String json = eventJson(evtId, EventTypes.INVENTORY_RESERVED, "store-1:sku-1",
                Map.of("user_id", "u-4", "reservation_id", "res-4"));

        doThrow(new RuntimeException("Permanent failure"))
                .when(notificationProvider).send(any(), anyString(), anyString(), any());

        processingService.processEvent("notification-service-v1", json);
        for (int i = 0; i < 2; i++) {
            jdbcTemplate.update("UPDATE notification.notifications SET next_attempt_at = now() - interval '1 second'");
            retryWorker.retryPendingNotifications();
        }

        NotificationRepository.NotificationRow failed = repository.findByEventId(evtId).orElseThrow();
        assertEquals("FAILED", failed.status());
        assertEquals(3, failed.attemptCount());
    }

    @Test
    void poisonEventIsPersistedAndAcknowledged() {
        ConsumerRecord<String, String> bad = new ConsumerRecord<>(
                EventTopics.ORDER_EVENTS_V1, 0, 0L, "ord-bad", "{not-json");
        bad.headers().add(CorrelationConstants.CORRELATION_ID_HEADER, "corr-bad".getBytes());
        Acknowledgment ack = mock(Acknowledgment.class);

        eventConsumer.onEvent(bad, ack);

        verify(ack, times(1)).acknowledge();
        Integer poisonCount = jdbcTemplate.queryForObject("SELECT count(*) FROM notification.poison_events", Integer.class);
        assertEquals(1, poisonCount);
    }

    private String eventJson(UUID eventId, String type, String aggregateId, Map<String, Object> payload) throws Exception {
        EventEnvelope<Map<String, Object>> envelope = new EventEnvelope<>(
                eventId, type, 1, Instant.now(), "corr-notif", aggregateId, 1L, payload);
        return objectMapper.writeValueAsString(envelope);
    }
}

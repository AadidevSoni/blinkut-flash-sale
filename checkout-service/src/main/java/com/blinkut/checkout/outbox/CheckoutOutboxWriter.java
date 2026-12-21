package com.blinkut.checkout.outbox;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventEnvelope;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;

@Component
public class CheckoutOutboxWriter {

    private final CheckoutOutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public CheckoutOutboxWriter(CheckoutOutboxRepository outboxRepository, ObjectMapper objectMapper) {
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    public void recordOrderEvent(
            String topic,
            String eventType,
            UUID orderId,
            long aggregateVersion,
            Map<String, Object> payload
    ) {
        String aggregateId = orderId.toString();
        String correlationId = MDC.get(CorrelationConstants.CORRELATION_ID_MDC_KEY);
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = "system";
        }

        EventEnvelope<Map<String, Object>> envelope = EventEnvelope.of(
                eventType,
                1,
                correlationId,
                aggregateId,
                aggregateVersion,
                payload
        );

        String json;
        try {
            json = objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize checkout outbox event", e);
        }

        outboxRepository.insert(
                envelope.eventId(),
                topic,
                "order",
                aggregateId,
                aggregateVersion,
                aggregateId,
                eventType,
                1,
                json,
                correlationId
        );
    }
}

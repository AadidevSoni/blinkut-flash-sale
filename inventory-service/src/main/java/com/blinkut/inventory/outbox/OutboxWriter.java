package com.blinkut.inventory.outbox;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventEnvelope;
import com.blinkut.contracts.events.EventTopics;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class OutboxWriter {

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public OutboxWriter(OutboxRepository outboxRepository, ObjectMapper objectMapper) {
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    public void recordInventoryEvent(
            String eventType,
            String storeId,
            String productId,
            long aggregateVersion,
            Map<String, Object> payload
    ) {
        String partitionKey = EventTopics.inventoryPartitionKey(storeId, productId);
        String correlationId = MDC.get(CorrelationConstants.CORRELATION_ID_MDC_KEY);
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = "system";
        }

        EventEnvelope<Map<String, Object>> envelope = EventEnvelope.of(
                eventType,
                1,
                correlationId,
                partitionKey,
                aggregateVersion,
                payload
        );

        String json;
        try {
            json = objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize outbox event envelope", e);
        }

        outboxRepository.insert(
                envelope.eventId(),
                EventTopics.INVENTORY_EVENTS_V1,
                "inventory",
                partitionKey,
                aggregateVersion,
                partitionKey,
                eventType,
                1,
                json,
                correlationId
        );
    }
}

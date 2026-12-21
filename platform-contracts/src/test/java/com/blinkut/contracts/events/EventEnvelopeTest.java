package com.blinkut.contracts.events;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class EventEnvelopeTest {

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());

    @Test
    void serializesAndDeserializesWithAggregateVersionAndSnakeCaseFields() throws Exception {
        EventEnvelope<Map<String, Object>> envelope = EventEnvelope.of(
                EventTypes.INVENTORY_RESERVED,
                1,
                "corr-123",
                "store-1:prod-1",
                42L,
                Map.of("qty", 2)
        );

        String json = mapper.writeValueAsString(envelope);
        Map<String, Object> raw = mapper.readValue(json, new TypeReference<>() {});

        assertNotNull(raw.get("event_id"));
        assertEquals("InventoryReserved", raw.get("event_type"));
        assertEquals(1, raw.get("event_version"));
        assertEquals("corr-123", raw.get("correlation_id"));
        assertEquals("store-1:prod-1", raw.get("aggregate_id"));
        assertEquals(42, ((Number) raw.get("aggregate_version")).longValue());
        assertEquals("store-1:prod-1", EventTopics.inventoryPartitionKey("store-1", "prod-1"));
    }
}

package com.blinkut.contracts.events;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

/**
 * Canonical versioned event envelope for all Blinkut domain and integration events.
 * Includes aggregate_version to guarantee per-aggregate ordering in outbox publication
 * and consumer projection processing.
 */
public record EventEnvelope<T>(
        @JsonProperty("event_id") UUID eventId,
        @JsonProperty("event_type") String eventType,
        @JsonProperty("event_version") int eventVersion,
        @JsonProperty("occurred_at") Instant occurredAt,
        @JsonProperty("correlation_id") String correlationId,
        @JsonProperty("aggregate_id") String aggregateId,
        @JsonProperty("aggregate_version") long aggregateVersion,
        @JsonProperty("payload") T payload
) {
    public static <T> EventEnvelope<T> of(
            String eventType,
            int eventVersion,
            String correlationId,
            String aggregateId,
            long aggregateVersion,
            T payload
    ) {
        return new EventEnvelope<>(
                UUID.randomUUID(),
                eventType,
                eventVersion,
                Instant.now(),
                correlationId,
                aggregateId,
                aggregateVersion,
                payload
        );
    }
}

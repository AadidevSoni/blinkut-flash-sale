package com.blinkut.checkout.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.UUID;

public record PaymentWebhookPayload(
        @JsonProperty("event_id") String eventId,
        @JsonProperty("event_type") String eventType,
        @JsonProperty("order_id") UUID orderId,
        @JsonProperty("provider_ref") String providerRef,
        @JsonProperty("status") String status
) {
}

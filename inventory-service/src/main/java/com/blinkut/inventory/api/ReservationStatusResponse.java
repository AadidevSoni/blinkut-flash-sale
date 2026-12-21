package com.blinkut.inventory.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

public record ReservationStatusResponse(
        @JsonProperty("reservation_id") UUID reservationId,
        @JsonProperty("store_id") String storeId,
        @JsonProperty("product_id") String productId,
        @JsonProperty("qty") int qty,
        @JsonProperty("status") String status,
        @JsonProperty("expires_at") Instant expiresAt
) {
}

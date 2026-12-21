package com.blinkut.checkout.client;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

public interface InventoryClient {

    record ReservationDetails(
            @JsonProperty("reservation_id") UUID reservationId,
            @JsonProperty("store_id") String storeId,
            @JsonProperty("product_id") String productId,
            @JsonProperty("qty") int qty,
            @JsonProperty("status") String status,
            @JsonProperty("expires_at") Instant expiresAt
    ) {
    }

    enum ConfirmResult {
        CONFIRMED,
        EXPIRED_OR_CONFLICT
    }

    ReservationDetails getReservation(UUID reservationId);

    ConfirmResult confirmReservation(UUID reservationId);

    void releaseReservation(UUID reservationId);
}

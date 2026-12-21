package com.blinkut.inventory.api;

import com.fasterxml.jackson.annotation.JsonProperty;

public record ReserveResponse(
        @JsonProperty("reservation_id") String reservationId
) {
}

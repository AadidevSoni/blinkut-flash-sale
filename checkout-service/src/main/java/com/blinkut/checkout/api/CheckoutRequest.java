package com.blinkut.checkout.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public record CheckoutRequest(
        @NotNull @JsonProperty("reservation_id") UUID reservationId
) {
}

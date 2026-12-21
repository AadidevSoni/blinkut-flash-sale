package com.blinkut.inventory.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record EvalSetupRequest(
        @NotBlank @JsonProperty("store_id") String storeId,
        @NotBlank @JsonProperty("product_id") String productId,
        @Min(0) @JsonProperty("stock") int stock,
        @Min(1) @JsonProperty("users") int users
) {
}

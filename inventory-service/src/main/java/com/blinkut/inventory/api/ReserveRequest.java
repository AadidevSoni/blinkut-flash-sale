package com.blinkut.inventory.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record ReserveRequest(
        @NotBlank @JsonProperty("store_id") String storeId,
        @NotBlank @JsonProperty("product_id") String productId,
        @Min(1) @JsonProperty("qty") int qty
) {
}

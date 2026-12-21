package com.blinkut.inventory.api;

import com.fasterxml.jackson.annotation.JsonProperty;

public record InventorySnapshot(
        @JsonProperty("store_id") String storeId,
        @JsonProperty("product_id") String productId,
        @JsonProperty("total_stock") int totalStock,
        @JsonProperty("available") int available,
        @JsonProperty("reserved") int reserved,
        @JsonProperty("sold") int sold,
        @JsonProperty("version") long version
) {
}

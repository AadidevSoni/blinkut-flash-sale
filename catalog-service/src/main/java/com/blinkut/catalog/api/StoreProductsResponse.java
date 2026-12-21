package com.blinkut.catalog.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.List;

public record StoreProductsResponse(
        @JsonProperty("store_id") String storeId,
        @JsonProperty("products") List<ProductView> products,
        @JsonProperty("page") int page,
        @JsonProperty("size") int size,
        @JsonProperty("total_elements") long totalElements,
        @JsonProperty("stock_freshness") String stockFreshness,
        @JsonProperty("as_of") Instant asOf
) {
    public record ProductView(
            @JsonProperty("store_id") String storeId,
            @JsonProperty("product_id") String productId,
            @JsonProperty("available_estimate") int availableEstimate,
            @JsonProperty("reserved_estimate") int reservedEstimate,
            @JsonProperty("sold_estimate") int soldEstimate,
            @JsonProperty("total_stock") int totalStock,
            @JsonProperty("last_event_version") long lastEventVersion,
            @JsonProperty("stock_updated_at") Instant stockUpdatedAt
    ) {
    }
}

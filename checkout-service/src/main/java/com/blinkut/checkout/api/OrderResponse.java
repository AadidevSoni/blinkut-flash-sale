package com.blinkut.checkout.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.UUID;

public record OrderResponse(
        @JsonProperty("order_id") UUID orderId,
        @JsonProperty("reservation_id") UUID reservationId,
        @JsonProperty("store_id") String storeId,
        @JsonProperty("product_id") String productId,
        @JsonProperty("qty") int qty,
        @JsonProperty("status") String status,
        @JsonProperty("payment_ref") String paymentRef,
        @JsonProperty("refund_status") String refundStatus,
        @JsonProperty("refund_ref") String refundRef,
        @JsonProperty("failure_reason") String failureReason,
        @JsonProperty("created_at") Instant createdAt,
        @JsonProperty("updated_at") Instant updatedAt
) {
}

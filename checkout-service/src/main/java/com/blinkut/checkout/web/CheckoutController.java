package com.blinkut.checkout.web;

import com.blinkut.checkout.api.CheckoutRequest;
import com.blinkut.checkout.api.OrderResponse;
import com.blinkut.checkout.service.CheckoutService;
import com.blinkut.contracts.correlation.CorrelationConstants;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
public class CheckoutController {

    private final CheckoutService checkoutService;

    public CheckoutController(CheckoutService checkoutService) {
        this.checkoutService = checkoutService;
    }

    @PostMapping("/api/checkout")
    public ResponseEntity<OrderResponse> checkout(
            @RequestHeader(value = CorrelationConstants.IDEMPOTENCY_KEY_HEADER, required = false) String idempotencyKey,
            @RequestHeader(value = "X-User-Id", required = false, defaultValue = "anonymous") String userId,
            @Valid @RequestBody CheckoutRequest request
    ) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        return ResponseEntity.ok(checkoutService.initiateCheckout(
                idempotencyKey.trim(),
                userId,
                request.reservationId()
        ));
    }

    @GetMapping("/api/orders/{id}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable UUID id) {
        return ResponseEntity.ok(checkoutService.getOrder(id));
    }
}

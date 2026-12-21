package com.blinkut.checkout.web;

import com.blinkut.checkout.api.PaymentWebhookPayload;
import com.blinkut.checkout.service.CheckoutService;
import com.blinkut.checkout.webhook.WebhookSignatureVerifier;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpEntity;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class PaymentWebhookController {

    private final WebhookSignatureVerifier signatureVerifier;
    private final CheckoutService checkoutService;
    private final ObjectMapper objectMapper;

    public PaymentWebhookController(
            WebhookSignatureVerifier signatureVerifier,
            CheckoutService checkoutService,
            ObjectMapper objectMapper
    ) {
        this.signatureVerifier = signatureVerifier;
        this.checkoutService = checkoutService;
        this.objectMapper = objectMapper;
    }

    @PostMapping("/api/payments/webhook")
    public ResponseEntity<Map<String, String>> handleWebhook(
            @RequestHeader(value = "X-Signature", required = false) String signatureHeader,
            HttpEntity<byte[]> requestEntity
    ) throws Exception {
        byte[] rawBody = requestEntity.getBody() == null ? new byte[0] : requestEntity.getBody();
        // Verify signature over exact raw HTTP body bytes before parsing or mutating state
        long signatureTs = signatureVerifier.verifyAndExtractTimestamp(signatureHeader, rawBody);

        PaymentWebhookPayload payload = objectMapper.readValue(rawBody, PaymentWebhookPayload.class);
        if (payload.eventId() == null || payload.eventId().isBlank() || payload.orderId() == null) {
            return ResponseEntity.badRequest().body(Map.of("status", "invalid_payload"));
        }

        checkoutService.handlePaymentWebhook(payload, signatureTs, rawBody);
        return ResponseEntity.ok(Map.of("status", "accepted"));
    }
}

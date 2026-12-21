package com.blinkut.checkout.payment;

import java.util.UUID;

/**
 * Isolated payment provider boundary.
 * Blinkut does not integrate with an external PSP in this assessment;
 * implementations must be idempotent by orderId / providerRef.
 */
public interface PaymentProvider {

    record InitiationResult(String providerRef, boolean accepted) {
    }

    record RefundResult(String refundRef, boolean refunded) {
    }

    InitiationResult initiatePayment(UUID orderId, long amountCents, String providerRef);

    RefundResult refund(UUID orderId, String providerRef, long amountCents);
}

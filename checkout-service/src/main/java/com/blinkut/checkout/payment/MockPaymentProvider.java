package com.blinkut.checkout.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Deterministic in-process mock payment provider for local/test execution.
 * Refund calls are idempotent per providerRef.
 */
@Component
public class MockPaymentProvider implements PaymentProvider {

    private static final Logger log = LoggerFactory.getLogger(MockPaymentProvider.class);

    private final Map<String, RefundResult> refundsByProviderRef = new ConcurrentHashMap<>();

    @Override
    public InitiationResult initiatePayment(UUID orderId, long amountCents, String providerRef) {
        log.info("MockPaymentProvider initiated payment orderId={} amountCents={} providerRef={}",
                orderId, amountCents, providerRef);
        return new InitiationResult(providerRef, true);
    }

    @Override
    public RefundResult refund(UUID orderId, String providerRef, long amountCents) {
        return refundsByProviderRef.computeIfAbsent(providerRef, ref -> {
            String refundRef = "refund-" + orderId;
            log.info("MockPaymentProvider executed idempotent refund orderId={} providerRef={} refundRef={} amountCents={}",
                    orderId, ref, refundRef, amountCents);
            return new RefundResult(refundRef, true);
        });
    }
}

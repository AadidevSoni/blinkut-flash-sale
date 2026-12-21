package com.blinkut.checkout.service;

import com.blinkut.checkout.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

/**
 * Restart-safe saga recovery worker. Periodically advances orders left in
 * non-terminal states (PAYMENT_SUCCEEDED, CONFIRMATION_PENDING, COMPENSATION_PENDING,
 * or expired PAYMENT_PENDING) after crashes, restarts, or transient downstream errors.
 */
@Component
public class SagaRecoveryWorker {

    private static final Logger log = LoggerFactory.getLogger(SagaRecoveryWorker.class);

    private final OrderRepository orderRepository;
    private final CheckoutService checkoutService;

    public SagaRecoveryWorker(OrderRepository orderRepository, CheckoutService checkoutService) {
        this.orderRepository = orderRepository;
        this.checkoutService = checkoutService;
    }

    @Scheduled(fixedDelayString = "${blinkut.checkout.recovery-poll-ms:2000}")
    public void recoverIncompleteSagas() {
        List<UUID> ids = orderRepository.findRecoverableOrderIds(50);
        for (UUID orderId : ids) {
            try {
                checkoutService.advanceOrder(orderId);
            } catch (Exception ex) {
                log.warn("Saga recovery failed for orderId={}: {}", orderId, ex.getMessage());
            }
        }
    }
}

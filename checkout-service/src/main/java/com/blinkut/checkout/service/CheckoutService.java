package com.blinkut.checkout.service;

import com.blinkut.checkout.api.OrderResponse;
import com.blinkut.checkout.api.PaymentWebhookPayload;
import com.blinkut.checkout.client.InventoryClient;
import com.blinkut.checkout.domain.CheckoutConflictException;
import com.blinkut.checkout.domain.IdempotencyConflictException;
import com.blinkut.checkout.domain.OrderStatus;
import com.blinkut.checkout.domain.ResourceNotFoundException;
import com.blinkut.checkout.domain.TransientDownstreamException;
import com.blinkut.checkout.outbox.CheckoutOutboxWriter;
import com.blinkut.checkout.payment.PaymentProvider;
import com.blinkut.checkout.repository.OrderRepository;
import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventTopics;
import com.blinkut.contracts.events.EventTypes;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Coordinates the persisted Checkout Saga without holding database transactions open
 * across external HTTP calls to inventory-service or the payment provider.
 */
@Service
public class CheckoutService {

    private static final Logger log = LoggerFactory.getLogger(CheckoutService.class);
    private static final long DEFAULT_UNIT_PRICE_CENTS = 1000L;

    private final OrderRepository orderRepository;
    private final CheckoutOutboxWriter outboxWriter;
    private final InventoryClient inventoryClient;
    private final PaymentProvider paymentProvider;
    private final TransactionTemplate txTemplate;

    private final Counter checkoutSuccessCounter;
    private final Counter checkoutFailureCounter;
    private final Counter paymentSuccessCounter;
    private final Counter paymentFailureCounter;
    private final Counter compensationCounter;
    private final Timer sagaDurationTimer;

    public CheckoutService(
            OrderRepository orderRepository,
            CheckoutOutboxWriter outboxWriter,
            InventoryClient inventoryClient,
            PaymentProvider paymentProvider,
            TransactionTemplate txTemplate,
            MeterRegistry meterRegistry
    ) {
        this.orderRepository = orderRepository;
        this.outboxWriter = outboxWriter;
        this.inventoryClient = inventoryClient;
        this.paymentProvider = paymentProvider;
        this.txTemplate = txTemplate;
        this.checkoutSuccessCounter = meterRegistry.counter("blinkut.checkout.orders.confirmed");
        this.checkoutFailureCounter = meterRegistry.counter("blinkut.checkout.orders.failed");
        this.paymentSuccessCounter = meterRegistry.counter("blinkut.checkout.payment.succeeded");
        this.paymentFailureCounter = meterRegistry.counter("blinkut.checkout.payment.failed");
        this.compensationCounter = meterRegistry.counter("blinkut.checkout.compensation.triggered");
        this.sagaDurationTimer = meterRegistry.timer("blinkut.checkout.saga.duration");
    }

    public OrderResponse initiateCheckout(String idempotencyKey, String userId, UUID reservationId) {
        String requestHash = sha256Hex(reservationId.toString());

        Optional<OrderRepository.IdempotencyRecord> existing = orderRepository.findIdempotency(idempotencyKey);
        if (existing.isPresent()) {
            return resolveExistingIdempotentOrder(existing.get(), requestHash);
        }

        // Fetch reservation details outside DB transaction
        InventoryClient.ReservationDetails reservation = inventoryClient.getReservation(reservationId);
        if (!"ACTIVE".equals(reservation.status()) || !reservation.expiresAt().isAfter(Instant.now())) {
            throw new CheckoutConflictException("Reservation " + reservationId + " is not active");
        }

        UUID orderId = UUID.randomUUID();
        String paymentRef = "pay-" + orderId;
        long amountCents = reservation.qty() * DEFAULT_UNIT_PRICE_CENTS;

        OrderRepository.OrderRow createdOrder;
        try {
            createdOrder = txTemplate.execute(status -> {
                orderRepository.insertOrder(
                        orderId,
                        reservationId,
                        reservation.storeId(),
                        reservation.productId(),
                        userId,
                        reservation.qty(),
                        amountCents,
                        OrderStatus.RESERVATION_PENDING,
                        paymentRef,
                        reservation.expiresAt()
                );
                orderRepository.insertTransition(
                        orderId, null, OrderStatus.RESERVATION_PENDING, "Checkout initiated", correlationId());
                orderRepository.insertIdempotency(idempotencyKey, userId, requestHash, orderId);
                outboxWriter.recordOrderEvent(
                        EventTopics.ORDER_EVENTS_V1,
                        EventTypes.ORDER_CREATED,
                        orderId,
                        1L,
                        orderPayload(orderId, reservationId, reservation.storeId(), reservation.productId(),
                                userId, reservation.qty(), OrderStatus.RESERVATION_PENDING.name())
                );

                OrderRepository.OrderRow paymentPending = orderRepository.tryTransition(
                                orderId, OrderStatus.RESERVATION_PENDING, OrderStatus.PAYMENT_PENDING, null, null, null)
                        .orElseThrow();
                orderRepository.insertTransition(
                        orderId, OrderStatus.RESERVATION_PENDING, OrderStatus.PAYMENT_PENDING,
                        "Payment requested", correlationId());
                orderRepository.insertPaymentAttempt(UUID.randomUUID(), orderId, paymentRef, amountCents);
                outboxWriter.recordOrderEvent(
                        EventTopics.PAYMENT_EVENTS_V1,
                        EventTypes.PAYMENT_REQUESTED,
                        orderId,
                        paymentPending.aggregateVersion(),
                        Map.of(
                                "order_id", orderId.toString(),
                                "provider_ref", paymentRef,
                                "amount_cents", amountCents
                        )
                );
                return paymentPending;
            });
        } catch (DuplicateKeyException dup) {
            Optional<OrderRepository.IdempotencyRecord> raced = orderRepository.findIdempotency(idempotencyKey);
            if (raced.isPresent()) {
                return resolveExistingIdempotentOrder(raced.get(), requestHash);
            }
            throw new CheckoutConflictException("Reservation already has an associated order: " + reservationId);
        }

        // Initiate payment outside DB transaction
        paymentProvider.initiatePayment(orderId, amountCents, paymentRef);
        log.info("Checkout initiated orderId={} reservationId={} status={}",
                createdOrder.orderId(), reservationId, createdOrder.status());
        return createdOrder.toResponse();
    }

    public OrderResponse getOrder(UUID orderId) {
        return orderRepository.findOrder(orderId)
                .map(OrderRepository.OrderRow::toResponse)
                .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + orderId));
    }

    public void handlePaymentWebhook(PaymentWebhookPayload payload, long signatureTs, byte[] rawBody) {
        String payloadHash = sha256Hex(new String(rawBody, StandardCharsets.UTF_8));
        OrderRepository.OrderRow orderAfterWebhook = txTemplate.execute(txStatus -> {
            boolean firstDelivery = orderRepository.tryRecordWebhookReceipt(
                    payload.eventId(),
                    payload.providerRef() == null ? "unknown" : payload.providerRef(),
                    payload.eventType() == null ? "PAYMENT_WEBHOOK" : payload.eventType(),
                    signatureTs,
                    payloadHash
            );
            if (!firstDelivery) {
                log.info("Duplicate webhook ignored eventId={} orderId={}", payload.eventId(), payload.orderId());
                return null;
            }

            OrderRepository.OrderRow current = orderRepository.findOrder(payload.orderId())
                    .orElseThrow(() -> new ResourceNotFoundException("Order not found: " + payload.orderId()));

            if ("SUCCEEDED".equalsIgnoreCase(payload.status())) {
                paymentSuccessCounter.increment();
                orderRepository.updatePaymentAttemptStatus(current.orderId(), "SUCCEEDED");

                if (current.status() == OrderStatus.PAYMENT_PENDING || current.status() == OrderStatus.RESERVATION_PENDING) {
                    OrderRepository.OrderRow paySucceeded = orderRepository.tryTransition(
                                    current.orderId(), current.status(), OrderStatus.PAYMENT_SUCCEEDED, null, null, null)
                            .orElseThrow();
                    orderRepository.insertTransition(
                            current.orderId(), current.status(), OrderStatus.PAYMENT_SUCCEEDED,
                            "Payment webhook succeeded", correlationId());
                    outboxWriter.recordOrderEvent(
                            EventTopics.PAYMENT_EVENTS_V1,
                            EventTypes.PAYMENT_SUCCEEDED,
                            current.orderId(),
                            paySucceeded.aggregateVersion(),
                            Map.of("order_id", current.orderId().toString(), "provider_ref", current.paymentRef())
                    );

                    OrderRepository.OrderRow confirmPending = orderRepository.tryTransition(
                                    current.orderId(), OrderStatus.PAYMENT_SUCCEEDED, OrderStatus.CONFIRMATION_PENDING,
                                    null, null, null)
                            .orElseThrow();
                    orderRepository.insertTransition(
                            current.orderId(), OrderStatus.PAYMENT_SUCCEEDED, OrderStatus.CONFIRMATION_PENDING,
                            "Awaiting authoritative inventory confirmation", correlationId());
                    return confirmPending;
                }

                if (current.status() == OrderStatus.EXPIRED || current.status() == OrderStatus.FAILED) {
                    // Late payment success after reservation expiry: must compensate/refund, never confirm.
                    compensationCounter.increment();
                    OrderRepository.OrderRow compPending = orderRepository.tryTransition(
                                    current.orderId(), current.status(), OrderStatus.COMPENSATION_PENDING,
                                    "PENDING", null, "Late payment success after order " + current.status())
                            .orElse(null);
                    if (compPending != null) {
                        orderRepository.insertTransition(
                                current.orderId(), current.status(), OrderStatus.COMPENSATION_PENDING,
                                "Late payment webhook requires refund", correlationId());
                        outboxWriter.recordOrderEvent(
                                EventTopics.PAYMENT_EVENTS_V1,
                                EventTypes.PAYMENT_SUCCEEDED,
                                current.orderId(),
                                compPending.aggregateVersion(),
                                Map.of("order_id", current.orderId().toString(), "late", true)
                        );
                    }
                    return compPending;
                }
                return current;
            } else {
                paymentFailureCounter.increment();
                orderRepository.updatePaymentAttemptStatus(current.orderId(), "FAILED");
                if (current.status() == OrderStatus.PAYMENT_PENDING || current.status() == OrderStatus.RESERVATION_PENDING) {
                    OrderRepository.OrderRow compPending = orderRepository.tryTransition(
                                    current.orderId(), current.status(), OrderStatus.COMPENSATION_PENDING,
                                    null, null, "Payment failed")
                            .orElse(null);
                    if (compPending != null) {
                        orderRepository.insertTransition(
                                current.orderId(), current.status(), OrderStatus.COMPENSATION_PENDING,
                                "Payment failed; releasing reservation", correlationId());
                        outboxWriter.recordOrderEvent(
                                EventTopics.PAYMENT_EVENTS_V1,
                                EventTypes.PAYMENT_FAILED,
                                current.orderId(),
                                compPending.aggregateVersion(),
                                Map.of("order_id", current.orderId().toString())
                        );
                    }
                    return compPending;
                }
                return current;
            }
        });

        if (orderAfterWebhook != null) {
            advanceOrder(orderAfterWebhook.orderId());
        }
    }

    /**
     * Drives non-terminal saga states forward outside of any open DB transaction.
     * Safe to invoke from webhook handlers or the restart-safe SagaRecoveryWorker.
     */
    public void advanceOrder(UUID orderId) {
        OrderRepository.OrderRow order = orderRepository.findOrder(orderId).orElse(null);
        if (order == null) {
            return;
        }

        if (order.status() == OrderStatus.PAYMENT_SUCCEEDED) {
            txTemplate.executeWithoutResult(s -> {
                orderRepository.tryTransition(
                                orderId, OrderStatus.PAYMENT_SUCCEEDED, OrderStatus.CONFIRMATION_PENDING,
                                null, null, null)
                        .ifPresent(updated -> orderRepository.insertTransition(
                                orderId, OrderStatus.PAYMENT_SUCCEEDED, OrderStatus.CONFIRMATION_PENDING,
                                "Recovered to confirmation pending", correlationId()));
            });
            order = orderRepository.findOrder(orderId).orElse(order);
        }

        if (order.status() == OrderStatus.CONFIRMATION_PENDING) {
            try {
                InventoryClient.ConfirmResult result = inventoryClient.confirmReservation(order.reservationId());
                if (result == InventoryClient.ConfirmResult.CONFIRMED) {
                    OrderRepository.OrderRow finalOrder = order;
                    txTemplate.executeWithoutResult(s -> {
                        orderRepository.tryTransition(
                                        orderId, OrderStatus.CONFIRMATION_PENDING, OrderStatus.CONFIRMED,
                                        null, null, null)
                                .ifPresent(confirmed -> {
                                    orderRepository.insertTransition(
                                            orderId, OrderStatus.CONFIRMATION_PENDING, OrderStatus.CONFIRMED,
                                            "Inventory confirmed", correlationId());
                                    outboxWriter.recordOrderEvent(
                                            EventTopics.ORDER_EVENTS_V1,
                                            EventTypes.ORDER_CONFIRMED,
                                            orderId,
                                            confirmed.aggregateVersion(),
                                            orderPayload(orderId, finalOrder.reservationId(), finalOrder.storeId(),
                                                    finalOrder.productId(), finalOrder.userId(), finalOrder.qty(),
                                                    OrderStatus.CONFIRMED.name())
                                    );
                                    checkoutSuccessCounter.increment();
                                    sagaDurationTimer.record(
                                            java.time.Duration.between(finalOrder.createdAt(), Instant.now()));
                                });
                    });
                    return;
                } else {
                    // Inventory confirmation rejected (expired/released) -> trigger refund compensation
                    compensationCounter.increment();
                    txTemplate.executeWithoutResult(s -> {
                        orderRepository.tryTransition(
                                        orderId, OrderStatus.CONFIRMATION_PENDING, OrderStatus.COMPENSATION_PENDING,
                                        "PENDING", null, "Inventory confirmation failed or reservation expired")
                                .ifPresent(comp -> orderRepository.insertTransition(
                                        orderId, OrderStatus.CONFIRMATION_PENDING, OrderStatus.COMPENSATION_PENDING,
                                        "Inventory confirm failed; refund required", correlationId()));
                    });
                    order = orderRepository.findOrder(orderId).orElse(order);
                }
            } catch (TransientDownstreamException ex) {
                log.warn("Transient inventory error confirming orderId={}, will retry via recovery worker: {}",
                        orderId, ex.getMessage());
                return;
            }
        }

        if (order.status() == OrderStatus.COMPENSATION_PENDING) {
            executeCompensation(order);
        }

        if (order.status() == OrderStatus.PAYMENT_PENDING && !order.expiresAt().isAfter(Instant.now())) {
            try {
                inventoryClient.releaseReservation(order.reservationId());
            } catch (TransientDownstreamException ex) {
                log.warn("Transient error releasing expired order reservation orderId={}: {}", orderId, ex.getMessage());
                return;
            }
            txTemplate.executeWithoutResult(s -> {
                orderRepository.tryTransition(
                                orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.EXPIRED,
                                null, null, "Reservation expired before payment")
                        .ifPresent(expired -> {
                            orderRepository.insertTransition(
                                    orderId, OrderStatus.PAYMENT_PENDING, OrderStatus.EXPIRED,
                                    "Reservation expired before payment", correlationId());
                            outboxWriter.recordOrderEvent(
                                    EventTopics.ORDER_EVENTS_V1,
                                    EventTypes.ORDER_FAILED,
                                    orderId,
                                    expired.aggregateVersion(),
                                    Map.of("order_id", orderId.toString(), "reason", "EXPIRED")
                            );
                        });
            });
        }
    }

    private void executeCompensation(OrderRepository.OrderRow order) {
        String payStatus = orderRepository.findPaymentAttemptStatus(order.orderId()).orElse("INITIATED");
        boolean needsRefund = "SUCCEEDED".equals(payStatus) || "PENDING".equals(order.refundStatus())
                || "REFUND_PENDING".equals(payStatus);

        String refundRef = order.refundRef();
        String refundStatus = order.refundStatus();
        if (needsRefund) {
            PaymentProvider.RefundResult refundResult = paymentProvider.refund(
                    order.orderId(), order.paymentRef(), order.amountCents());
            refundRef = refundResult.refundRef();
            refundStatus = refundResult.refunded() ? "REFUNDED" : "FAILED";
        } else {
            // Payment failed without capture; ensure reservation is released idempotently.
            inventoryClient.releaseReservation(order.reservationId());
        }

        final String finalRefundRef = refundRef;
        final String finalRefundStatus = refundStatus;
        txTemplate.executeWithoutResult(s -> {
            if (needsRefund && "REFUNDED".equals(finalRefundStatus)) {
                orderRepository.updatePaymentAttemptStatus(order.orderId(), "REFUNDED");
            }
            orderRepository.tryTransition(
                            order.orderId(), OrderStatus.COMPENSATION_PENDING, OrderStatus.FAILED,
                            finalRefundStatus, finalRefundRef, null)
                    .ifPresent(failed -> {
                        orderRepository.insertTransition(
                                order.orderId(), OrderStatus.COMPENSATION_PENDING, OrderStatus.FAILED,
                                needsRefund ? "Compensation refund completed" : "Compensation release completed",
                                correlationId());
                        outboxWriter.recordOrderEvent(
                                EventTopics.ORDER_EVENTS_V1,
                                EventTypes.ORDER_FAILED,
                                order.orderId(),
                                failed.aggregateVersion(),
                                orderPayload(order.orderId(), order.reservationId(), order.storeId(),
                                        order.productId(), order.userId(), order.qty(), OrderStatus.FAILED.name())
                        );
                        checkoutFailureCounter.increment();
                    });
        });
    }

    private OrderResponse resolveExistingIdempotentOrder(
            OrderRepository.IdempotencyRecord record,
            String requestHash
    ) {
        if (!record.requestHash().equals(requestHash)) {
            throw new IdempotencyConflictException(
                    "Idempotency-Key reused with different request payload");
        }
        return getOrder(record.orderId());
    }

    private Map<String, Object> orderPayload(
            UUID orderId,
            UUID reservationId,
            String storeId,
            String productId,
            String userId,
            int qty,
            String status
    ) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("order_id", orderId.toString());
        map.put("reservation_id", reservationId.toString());
        map.put("store_id", storeId);
        map.put("product_id", productId);
        map.put("user_id", userId);
        map.put("qty", qty);
        map.put("status", status);
        return map;
    }

    private String correlationId() {
        String cid = MDC.get(CorrelationConstants.CORRELATION_ID_MDC_KEY);
        return (cid == null || cid.isBlank()) ? "system" : cid;
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}

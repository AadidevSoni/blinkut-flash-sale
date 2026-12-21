package com.blinkut.checkout;

import com.blinkut.checkout.api.OrderResponse;
import com.blinkut.checkout.client.InventoryClient;
import com.blinkut.checkout.domain.OrderStatus;
import com.blinkut.checkout.outbox.CheckoutOutboxPublisher;
import com.blinkut.checkout.outbox.CheckoutOutboxRepository;
import com.blinkut.checkout.payment.PaymentProvider;
import com.blinkut.checkout.repository.OrderRepository;
import com.blinkut.checkout.service.SagaRecoveryWorker;
import com.blinkut.checkout.webhook.WebhookSignatureVerifier;
import com.blinkut.contracts.correlation.CorrelationConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "blinkut.payment.webhook-secret=whsec_aiopen_r2_test",
        "blinkut.payment.webhook-tolerance-seconds=300",
        "blinkut.checkout.outbox-poll-ms=600000",
        "blinkut.checkout.recovery-poll-ms=600000"
})
@AutoConfigureMockMvc
class CheckoutSagaIntegrationTest extends AbstractCheckoutPostgresTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private WebhookSignatureVerifier signatureVerifier;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private SagaRecoveryWorker sagaRecoveryWorker;

    @Autowired
    private CheckoutOutboxPublisher outboxPublisher;

    @Autowired
    private CheckoutOutboxRepository outboxRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @MockitoBean
    private InventoryClient inventoryClient;

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockitoSpyBean
    private PaymentProvider paymentProvider;

    @BeforeEach
    void cleanDatabase() {
        jdbcTemplate.execute("""
                TRUNCATE TABLE
                    checkout.outbox_events,
                    checkout.webhook_receipts,
                    checkout.payment_attempts,
                    checkout.idempotency_keys,
                    checkout.order_state_transitions,
                    checkout.orders
                CASCADE
                """);
    }

    @Test
    void successfulCheckoutAndInventoryConfirmation() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);
        when(inventoryClient.confirmReservation(resId)).thenReturn(InventoryClient.ConfirmResult.CONFIRMED);

        OrderResponse created = performCheckout("idem-1", resId);
        assertEquals("PAYMENT_PENDING", created.status());

        sendSignedWebhook("evt-ok-1", created.orderId(), created.paymentRef(), "SUCCEEDED", Instant.now().getEpochSecond());

        mockMvc.perform(get("/api/orders/{id}", created.orderId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CONFIRMED"));

        verify(inventoryClient, times(1)).confirmReservation(resId);
    }

    @Test
    void duplicateCheckoutWithSameIdempotencyKeyReturnsOriginalOrder() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);

        OrderResponse first = performCheckout("idem-dup", resId);
        OrderResponse second = performCheckout("idem-dup", resId);

        assertEquals(first.orderId(), second.orderId());
        assertEquals(first.status(), second.status());
    }

    @Test
    void sameIdempotencyKeyWithDifferentPayloadReturns409() throws Exception {
        UUID res1 = UUID.randomUUID();
        UUID res2 = UUID.randomUUID();
        stubActiveReservation(res1);
        stubActiveReservation(res2);

        performCheckout("idem-mismatch", res1);

        mockMvc.perform(post("/api/checkout")
                        .header(CorrelationConstants.IDEMPOTENCY_KEY_HEADER, "idem-mismatch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reservation_id\":\"" + res2 + "\"}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.error").value("IDEMPOTENCY_KEY_CONFLICT"));
    }

    @Test
    void invalidWebhookSignatureReturns401() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);
        OrderResponse created = performCheckout("idem-bad-sig", resId);

        String body = webhookJson("evt-bad-1", created.orderId(), created.paymentRef(), "SUCCEEDED");
        long ts = Instant.now().getEpochSecond();

        mockMvc.perform(post("/api/payments/webhook")
                        .header("X-Signature", "t=" + ts + ",v1=deadbeef")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error").value("INVALID_WEBHOOK_SIGNATURE"));

        assertEquals(OrderStatus.PAYMENT_PENDING, orderRepository.findOrder(created.orderId()).orElseThrow().status());
    }

    @Test
    void staleWebhookTimestampReturns401() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);
        OrderResponse created = performCheckout("idem-stale", resId);

        String body = webhookJson("evt-stale-1", created.orderId(), created.paymentRef(), "SUCCEEDED");
        long staleTs = Instant.now().minusSeconds(600).getEpochSecond();
        String sig = sign(staleTs, body);

        mockMvc.perform(post("/api/payments/webhook")
                        .header("X-Signature", sig)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error").value("INVALID_WEBHOOK_SIGNATURE"));
    }

    @Test
    void duplicateWebhookDeliveryIsDeduplicated() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);
        when(inventoryClient.confirmReservation(resId)).thenReturn(InventoryClient.ConfirmResult.CONFIRMED);

        OrderResponse created = performCheckout("idem-dup-wh", resId);
        long ts = Instant.now().getEpochSecond();

        sendSignedWebhook("evt-dup-1", created.orderId(), created.paymentRef(), "SUCCEEDED", ts);
        sendSignedWebhook("evt-dup-1", created.orderId(), created.paymentRef(), "SUCCEEDED", ts);

        verify(inventoryClient, times(1)).confirmReservation(resId);
        Integer receiptCount = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM checkout.webhook_receipts WHERE webhook_event_id = 'evt-dup-1'", Integer.class);
        assertEquals(1, receiptCount);
    }

    @Test
    void paymentFailureReleasesReservationAndMarksOrderFailed() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);

        OrderResponse created = performCheckout("idem-pay-fail", resId);
        sendSignedWebhook("evt-fail-1", created.orderId(), created.paymentRef(), "FAILED", Instant.now().getEpochSecond());

        OrderResponse after = objectMapper.readValue(
                mockMvc.perform(get("/api/orders/{id}", created.orderId()))
                        .andExpect(status().isOk())
                        .andReturn().getResponse().getContentAsString(),
                OrderResponse.class
        );

        assertEquals("FAILED", after.status());
        verify(inventoryClient, times(1)).releaseReservation(resId);
    }

    @Test
    void inventoryConfirmationFailureAfterPaymentSuccessTriggersRefundCompensation() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);
        when(inventoryClient.confirmReservation(resId)).thenReturn(InventoryClient.ConfirmResult.EXPIRED_OR_CONFLICT);

        OrderResponse created = performCheckout("idem-inv-fail", resId);
        sendSignedWebhook("evt-inv-fail-1", created.orderId(), created.paymentRef(), "SUCCEEDED", Instant.now().getEpochSecond());

        OrderResponse after = objectMapper.readValue(
                mockMvc.perform(get("/api/orders/{id}", created.orderId()))
                        .andExpect(status().isOk())
                        .andReturn().getResponse().getContentAsString(),
                OrderResponse.class
        );

        assertEquals("FAILED", after.status());
        assertEquals("REFUNDED", after.refundStatus());
        assertNotNull(after.refundRef());
        verify(paymentProvider, times(1)).refund(created.orderId(), created.paymentRef(), 2000L);
    }

    @Test
    void latePaymentSuccessAfterExpiryTriggersCompensationAndNeverConfirms() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);

        OrderResponse created = performCheckout("idem-late", resId);
        // Simulate reservation/order expiring before webhook arrives
        jdbcTemplate.update(
                "UPDATE checkout.orders SET expires_at = now() - interval '10 seconds' WHERE order_id = ?",
                created.orderId()
        );
        sagaRecoveryWorker.recoverIncompleteSagas();
        assertEquals(OrderStatus.EXPIRED, orderRepository.findOrder(created.orderId()).orElseThrow().status());

        // Late PaymentSucceeded webhook arrives
        sendSignedWebhook("evt-late-1", created.orderId(), created.paymentRef(), "SUCCEEDED", Instant.now().getEpochSecond());

        OrderRepository.OrderRow finalOrder = orderRepository.findOrder(created.orderId()).orElseThrow();
        assertEquals(OrderStatus.FAILED, finalOrder.status());
        assertEquals("REFUNDED", finalOrder.refundStatus());
        verify(inventoryClient, times(0)).confirmReservation(resId);
        verify(paymentProvider, times(1)).refund(created.orderId(), created.paymentRef(), 2000L);
    }

    @Test
    void refundIsIdempotentAcrossRepeatedCalls() {
        UUID orderId = UUID.randomUUID();
        String providerRef = "pay-" + orderId;
        PaymentProvider.RefundResult r1 = paymentProvider.refund(orderId, providerRef, 1000L);
        PaymentProvider.RefundResult r2 = paymentProvider.refund(orderId, providerRef, 1000L);

        assertEquals(r1.refundRef(), r2.refundRef());
        assertEquals(true, r1.refunded());
    }

    @Test
    void crashRecoveryAdvancesConfirmationPendingOrderToConfirmed() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);
        when(inventoryClient.confirmReservation(resId)).thenReturn(InventoryClient.ConfirmResult.CONFIRMED);

        OrderResponse created = performCheckout("idem-recover", resId);
        // Simulate crash after webhook persisted CONFIRMATION_PENDING before inventory confirm ran
        jdbcTemplate.update(
                "UPDATE checkout.orders SET status = 'CONFIRMATION_PENDING', aggregate_version = aggregate_version + 1 WHERE order_id = ?",
                created.orderId()
        );

        sagaRecoveryWorker.recoverIncompleteSagas();

        OrderRepository.OrderRow recovered = orderRepository.findOrder(created.orderId()).orElseThrow();
        assertEquals(OrderStatus.CONFIRMED, recovered.status());
        verify(inventoryClient, times(1)).confirmReservation(resId);
    }

    @Test
    void outboxPreservesAggregateOrderingAndRetriesOnBrokerFailure() throws Exception {
        UUID resId = UUID.randomUUID();
        stubActiveReservation(resId);
        when(inventoryClient.confirmReservation(resId)).thenReturn(InventoryClient.ConfirmResult.CONFIRMED);

        OrderResponse created = performCheckout("idem-outbox", resId);
        // Checkout created 2 outbox events: v1 (OrderCreated), v2 (PaymentRequested)
        assertEquals(2L, outboxRepository.countUnpublished());

        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker down")));
        outboxPublisher.publishPendingBatch();

        assertEquals(2L, outboxRepository.countUnpublished());
        Integer v1Retries = jdbcTemplate.queryForObject(
                "SELECT retry_count FROM checkout.outbox_events WHERE aggregate_version = 1", Integer.class);
        Integer v2Retries = jdbcTemplate.queryForObject(
                "SELECT retry_count FROM checkout.outbox_events WHERE aggregate_version = 2", Integer.class);
        assertEquals(1, v1Retries);
        assertEquals(0, v2Retries, "v2 must not be attempted while v1 failed");

        // Recover broker and clear backoff
        jdbcTemplate.update("UPDATE checkout.outbox_events SET next_attempt_at = now() - interval '1 second'");
        @SuppressWarnings("unchecked")
        SendResult<String, String> okResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(okResult));

        outboxPublisher.publishPendingBatch();
        assertEquals(1L, outboxRepository.countUnpublished());
        outboxPublisher.publishPendingBatch();
        assertEquals(0L, outboxRepository.countUnpublished());
    }

    private void stubActiveReservation(UUID resId) {
        when(inventoryClient.getReservation(resId)).thenReturn(
                new InventoryClient.ReservationDetails(
                        resId,
                        "store-1",
                        "prod-1",
                        2,
                        "ACTIVE",
                        Instant.now().plusSeconds(300)
                )
        );
    }

    private OrderResponse performCheckout(String idempotencyKey, UUID reservationId) throws Exception {
        String responseJson = mockMvc.perform(post("/api/checkout")
                        .header(CorrelationConstants.IDEMPOTENCY_KEY_HEADER, idempotencyKey)
                        .header("X-User-Id", "user-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reservation_id\":\"" + reservationId + "\"}"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readValue(responseJson, OrderResponse.class);
    }

    private void sendSignedWebhook(String eventId, UUID orderId, String providerRef, String status, long ts)
            throws Exception {
        String body = webhookJson(eventId, orderId, providerRef, status);
        mockMvc.perform(post("/api/payments/webhook")
                        .header("X-Signature", sign(ts, body))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk());
    }

    private String webhookJson(String eventId, UUID orderId, String providerRef, String status) {
        return """
                {"event_id":"%s","event_type":"PAYMENT_WEBHOOK","order_id":"%s","provider_ref":"%s","status":"%s"}
                """.formatted(eventId, orderId, providerRef, status).trim();
    }

    private String sign(long ts, String body) {
        byte[] hmac = signatureVerifier.computeHmac(ts, body.getBytes(StandardCharsets.UTF_8));
        return "t=" + ts + ",v1=" + HexFormat.of().formatHex(hmac);
    }
}

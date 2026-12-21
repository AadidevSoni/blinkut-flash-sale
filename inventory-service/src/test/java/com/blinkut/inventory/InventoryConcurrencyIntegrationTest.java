package com.blinkut.inventory;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.inventory.api.InventorySnapshot;
import com.blinkut.inventory.api.ReservationStatusResponse;
import com.blinkut.inventory.api.ReserveResponse;
import com.blinkut.inventory.domain.InsufficientStockException;
import com.blinkut.inventory.domain.ReservationConflictException;
import com.blinkut.inventory.outbox.OutboxPublisher;
import com.blinkut.inventory.outbox.OutboxRepository;
import com.blinkut.inventory.outbox.OutboxWriter;
import com.blinkut.inventory.repository.InventoryRepository;
import com.blinkut.inventory.service.InventoryService;
import com.blinkut.inventory.service.ReservationExpiryWorker;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = {
        "blinkut.inventory.expiry-poll-ms=600000",
        "blinkut.inventory.outbox-poll-ms=600000"
})
class InventoryConcurrencyIntegrationTest extends AbstractPostgresIntegrationTest {

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private InventoryRepository inventoryRepository;

    @Autowired
    private ReservationExpiryWorker expiryWorker;

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Autowired
    private OutboxRepository outboxRepository;

    @Autowired
    private OutboxWriter outboxWriter;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @BeforeEach
    void cleanTables() {
        jdbcTemplate.execute("TRUNCATE TABLE inventory.outbox_events, inventory.reservations, inventory.inventory CASCADE");
    }

    @Test
    void concurrentReservationsNeverOversellAndPreserveInvariant() throws Exception {
        int seededStock = 20;
        int totalThreads = 80;
        inventoryRepository.resetAndSeedInventory("store-1", "prod-1", seededStock);

        // Pool size must be >= totalThreads so all tasks can reach the start latch simultaneously.
        ExecutorService pool = Executors.newFixedThreadPool(totalThreads);
        CountDownLatch ready = new CountDownLatch(totalThreads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger successes = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();

        for (int i = 0; i < totalThreads; i++) {
            final String userId = "user-" + i;
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                try {
                    ReserveResponse resp = inventoryService.reserve("store-1", "prod-1", userId, 1);
                    assertNotNull(resp.reservationId());
                    successes.incrementAndGet();
                } catch (InsufficientStockException e) {
                    conflicts.incrementAndGet();
                }
                return null;
            }));
        }

        ready.await();
        start.countDown();
        for (Future<?> f : futures) {
            f.get();
        }
        pool.shutdown();

        InventorySnapshot snapshot = inventoryService.getSnapshot("store-1", "prod-1");
        assertEquals(seededStock, successes.get());
        assertEquals(totalThreads - seededStock, conflicts.get());
        assertEquals(0, snapshot.available());
        assertEquals(seededStock, snapshot.reserved());
        assertEquals(0, snapshot.sold());
        assertEquals(seededStock, snapshot.available() + snapshot.reserved() + snapshot.sold());
    }

    @Test
    void reservationExpiryRestoresAvailableStock() {
        inventoryRepository.resetAndSeedInventory("store-1", "prod-exp", 10);
        ReserveResponse res = inventoryService.reserve("store-1", "prod-exp", "user-1", 3);
        UUID resId = UUID.fromString(res.reservationId());

        jdbcTemplate.update(
                "UPDATE inventory.reservations SET expires_at = now() - interval '5 seconds' WHERE reservation_id = ?",
                resId
        );

        expiryWorker.sweepExpiredReservations();

        ReservationStatusResponse status = inventoryService.getReservation(resId);
        InventorySnapshot snapshot = inventoryService.getSnapshot("store-1", "prod-exp");
        assertEquals("EXPIRED", status.status());
        assertEquals(10, snapshot.available());
        assertEquals(0, snapshot.reserved());
        assertEquals(10, snapshot.available() + snapshot.reserved() + snapshot.sold());
    }

    @Test
    void confirmationVersusExpiryRaceAllowsExactlyOneWinner() throws Exception {
        inventoryRepository.resetAndSeedInventory("store-1", "prod-race", 5);
        ReserveResponse res = inventoryService.reserve("store-1", "prod-race", "user-race", 2);
        UUID resId = UUID.fromString(res.reservationId());

        // Set expires_at to right now so expiry is eligible; confirm requires expires_at > now()
        jdbcTemplate.update(
                "UPDATE inventory.reservations SET expires_at = now() + interval '50 milliseconds' WHERE reservation_id = ?",
                resId
        );

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger confirmWins = new AtomicInteger();
        AtomicInteger expireWins = new AtomicInteger();

        Future<?> fConfirm = pool.submit(() -> {
            start.await();
            try {
                inventoryService.confirm(resId);
                confirmWins.incrementAndGet();
            } catch (ReservationConflictException ignored) {
            }
            return null;
        });

        Future<?> fExpire = pool.submit(() -> {
            start.await();
            Thread.sleep(60);
            if (inventoryService.expireSingle(resId)) {
                expireWins.incrementAndGet();
            }
            return null;
        });

        start.countDown();
        fConfirm.get();
        fExpire.get();
        pool.shutdown();

        assertEquals(1, confirmWins.get() + expireWins.get(), "Exactly one terminal transition must win");
        InventorySnapshot snapshot = inventoryService.getSnapshot("store-1", "prod-race");
        assertEquals(5, snapshot.available() + snapshot.reserved() + snapshot.sold());
    }

    @Test
    void duplicateReleaseIsIdempotentAndRestoresStockOnce() {
        inventoryRepository.resetAndSeedInventory("store-1", "prod-rel", 10);
        ReserveResponse res = inventoryService.reserve("store-1", "prod-rel", "user-1", 4);
        UUID resId = UUID.fromString(res.reservationId());

        ReservationStatusResponse first = inventoryService.release(resId);
        ReservationStatusResponse second = inventoryService.release(resId);

        assertEquals("RELEASED", first.status());
        assertEquals("RELEASED", second.status());

        InventorySnapshot snapshot = inventoryService.getSnapshot("store-1", "prod-rel");
        assertEquals(10, snapshot.available());
        assertEquals(0, snapshot.reserved());
        assertEquals(0, snapshot.sold());
    }

    @Test
    void outboxDuplicateAggregateVersionRollsBackEntireReservationTransaction() {
        inventoryRepository.resetAndSeedInventory("store-1", "prod-rb", 10);
        // Pre-insert an outbox event with version=2 (which is the next version reserve() will generate)
        outboxWriter.recordInventoryEvent("InventoryReserved", "store-1", "prod-rb", 2L, Map.of("test", true));

        assertThrows(Exception.class, () ->
                inventoryService.reserve("store-1", "prod-rb", "user-rb", 3));

        InventorySnapshot snapshot = inventoryService.getSnapshot("store-1", "prod-rb");
        assertEquals(10, snapshot.available(), "Inventory decrement must roll back on outbox failure");
        assertEquals(0, snapshot.reserved());
        Integer resCount = jdbcTemplate.queryForObject("SELECT count(*) FROM inventory.reservations", Integer.class);
        assertEquals(0, resCount);
    }

    @Test
    void outboxPublishesInOrderAndRetriesWithBackoffOnBrokerFailure() {
        inventoryRepository.resetAndSeedInventory("store-1", "prod-outbox", 10);
        ReserveResponse r1 = inventoryService.reserve("store-1", "prod-outbox", "u1", 1);
        inventoryService.confirm(UUID.fromString(r1.reservationId()));

        // Simulate Kafka failure on first publish attempt
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Broker unavailable")));

        outboxPublisher.publishPendingBatch();

        assertEquals(2L, outboxRepository.countUnpublished(), "Both events must remain unpublished; v2 held back behind v1");
        Integer retryCountV2 = jdbcTemplate.queryForObject(
                "SELECT retry_count FROM inventory.outbox_events WHERE aggregate_version = 2", Integer.class);
        Integer retryCountV3 = jdbcTemplate.queryForObject(
                "SELECT retry_count FROM inventory.outbox_events WHERE aggregate_version = 3", Integer.class);
        assertEquals(1, retryCountV2);
        assertEquals(0, retryCountV3, "Higher version must not even be attempted while earlier version failed");

        // Clear backoff timer and recover Kafka
        jdbcTemplate.update("UPDATE inventory.outbox_events SET next_attempt_at = now() - interval '1 second'");
        @SuppressWarnings("unchecked")
        SendResult<String, String> okResult = mock(SendResult.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(okResult));

        outboxPublisher.publishPendingBatch();
        assertEquals(1L, outboxRepository.countUnpublished(), "v2 published; v3 now eligible on next poll");

        outboxPublisher.publishPendingBatch();
        assertEquals(0L, outboxRepository.countUnpublished());
    }
}

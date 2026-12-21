package com.blinkut.inventory.service;

import com.blinkut.contracts.events.EventTypes;
import com.blinkut.inventory.api.InventorySnapshot;
import com.blinkut.inventory.api.ReservationStatusResponse;
import com.blinkut.inventory.api.ReserveResponse;
import com.blinkut.inventory.domain.InsufficientStockException;
import com.blinkut.inventory.domain.ReservationConflictException;
import com.blinkut.inventory.domain.ReservationStatus;
import com.blinkut.inventory.domain.ResourceNotFoundException;
import com.blinkut.inventory.outbox.OutboxWriter;
import com.blinkut.inventory.repository.InventoryRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final InventoryRepository repository;
    private final OutboxWriter outboxWriter;
    private final long reservationTtlSeconds;

    private final Counter reserveSuccessCounter;
    private final Counter reserveConflictCounter;
    private final Counter confirmCounter;
    private final Counter releaseCounter;
    private final Counter expireCounter;

    public InventoryService(
            InventoryRepository repository,
            OutboxWriter outboxWriter,
            MeterRegistry meterRegistry,
            @Value("${blinkut.inventory.reservation-ttl-seconds:300}") long reservationTtlSeconds
    ) {
        this.repository = repository;
        this.outboxWriter = outboxWriter;
        this.reservationTtlSeconds = reservationTtlSeconds;
        this.reserveSuccessCounter = meterRegistry.counter("blinkut.inventory.reservation.success");
        this.reserveConflictCounter = meterRegistry.counter("blinkut.inventory.reservation.conflict");
        this.confirmCounter = meterRegistry.counter("blinkut.inventory.reservation.confirmed");
        this.releaseCounter = meterRegistry.counter("blinkut.inventory.reservation.released");
        this.expireCounter = meterRegistry.counter("blinkut.inventory.reservation.expired");
    }

    @Transactional
    public ReserveResponse reserve(String storeId, String productId, String userId, int qty) {
        Optional<InventorySnapshot> updated = repository.tryReserveStock(storeId, productId, qty);
        if (updated.isEmpty()) {
            reserveConflictCounter.increment();
            if (repository.findInventory(storeId, productId).isEmpty()) {
                throw new ResourceNotFoundException("SKU not found: " + storeId + ":" + productId);
            }
            throw new InsufficientStockException("Insufficient available stock for " + storeId + ":" + productId);
        }

        InventorySnapshot snapshot = updated.get();
        UUID reservationId = UUID.randomUUID();
        Instant expiresAt = Instant.now().plusSeconds(reservationTtlSeconds);
        repository.insertReservation(reservationId, storeId, productId, userId, qty, expiresAt);

        outboxWriter.recordInventoryEvent(
                EventTypes.INVENTORY_RESERVED,
                storeId,
                productId,
                snapshot.version(),
                eventPayload(reservationId, storeId, productId, userId, qty, snapshot)
        );

        reserveSuccessCounter.increment();
        log.info("Reserved qty={} for store={} product={} reservationId={} available={}",
                qty, storeId, productId, reservationId, snapshot.available());
        return new ReserveResponse(reservationId.toString());
    }

    @Transactional
    public ReservationStatusResponse confirm(UUID reservationId) {
        Optional<ReservationStatusResponse> transitioned = repository.tryTransitionToConfirmed(reservationId);
        if (transitioned.isEmpty()) {
            ReservationStatusResponse current = repository.findReservation(reservationId)
                    .orElseThrow(() -> new ResourceNotFoundException("Reservation not found: " + reservationId));
            if (ReservationStatus.CONFIRMED.name().equals(current.status())) {
                return current;
            }
            throw new ReservationConflictException(
                    "Cannot confirm reservation " + reservationId + " in status " + current.status());
        }

        ReservationStatusResponse confirmed = transitioned.get();
        InventorySnapshot snapshot = repository.confirmStock(confirmed.storeId(), confirmed.productId(), confirmed.qty());
        outboxWriter.recordInventoryEvent(
                EventTypes.INVENTORY_CONFIRMED,
                confirmed.storeId(),
                confirmed.productId(),
                snapshot.version(),
                eventPayload(reservationId, confirmed.storeId(), confirmed.productId(), null, confirmed.qty(), snapshot)
        );

        confirmCounter.increment();
        log.info("Confirmed reservationId={} store={} product={} sold={}",
                reservationId, confirmed.storeId(), confirmed.productId(), snapshot.sold());
        return confirmed;
    }

    @Transactional
    public ReservationStatusResponse release(UUID reservationId) {
        Optional<ReservationStatusResponse> transitioned = repository.tryTransitionToReleased(reservationId);
        if (transitioned.isEmpty()) {
            ReservationStatusResponse current = repository.findReservation(reservationId)
                    .orElseThrow(() -> new ResourceNotFoundException("Reservation not found: " + reservationId));
            if (ReservationStatus.RELEASED.name().equals(current.status())) {
                // Idempotent duplicate release: never restore stock twice.
                return current;
            }
            throw new ReservationConflictException(
                    "Cannot release reservation " + reservationId + " in status " + current.status());
        }

        ReservationStatusResponse released = transitioned.get();
        InventorySnapshot snapshot = repository.releaseStock(released.storeId(), released.productId(), released.qty());
        outboxWriter.recordInventoryEvent(
                EventTypes.INVENTORY_RELEASED,
                released.storeId(),
                released.productId(),
                snapshot.version(),
                eventPayload(reservationId, released.storeId(), released.productId(), null, released.qty(), snapshot)
        );

        releaseCounter.increment();
        log.info("Released reservationId={} store={} product={} available={}",
                reservationId, released.storeId(), released.productId(), snapshot.available());
        return released;
    }

    @Transactional
    public boolean expireSingle(UUID reservationId) {
        Optional<ReservationStatusResponse> transitioned = repository.tryTransitionToExpired(reservationId);
        if (transitioned.isEmpty()) {
            return false;
        }
        ReservationStatusResponse expired = transitioned.get();
        InventorySnapshot snapshot = repository.releaseStock(expired.storeId(), expired.productId(), expired.qty());
        outboxWriter.recordInventoryEvent(
                EventTypes.INVENTORY_EXPIRED,
                expired.storeId(),
                expired.productId(),
                snapshot.version(),
                eventPayload(reservationId, expired.storeId(), expired.productId(), null, expired.qty(), snapshot)
        );

        expireCounter.increment();
        log.info("Expired reservationId={} store={} product={} available={}",
                reservationId, expired.storeId(), expired.productId(), snapshot.available());
        return true;
    }

    @Transactional(readOnly = true)
    public InventorySnapshot getSnapshot(String storeId, String productId) {
        return repository.findInventory(storeId, productId)
                .orElseThrow(() -> new ResourceNotFoundException("SKU not found: " + storeId + ":" + productId));
    }

    @Transactional(readOnly = true)
    public ReservationStatusResponse getReservation(UUID reservationId) {
        return repository.findReservation(reservationId)
                .orElseThrow(() -> new ResourceNotFoundException("Reservation not found: " + reservationId));
    }

    private Map<String, Object> eventPayload(
            UUID reservationId,
            String storeId,
            String productId,
            String userId,
            int qty,
            InventorySnapshot snapshot
    ) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("reservation_id", reservationId.toString());
        map.put("store_id", storeId);
        map.put("product_id", productId);
        if (userId != null) {
            map.put("user_id", userId);
        }
        map.put("qty", qty);
        map.put("available", snapshot.available());
        map.put("reserved", snapshot.reserved());
        map.put("sold", snapshot.sold());
        map.put("total_stock", snapshot.totalStock());
        return map;
    }
}

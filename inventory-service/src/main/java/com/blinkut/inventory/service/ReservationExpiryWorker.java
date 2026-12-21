package com.blinkut.inventory.service;

import com.blinkut.inventory.repository.InventoryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

/**
 * Restart-safe TTL expiry sweeper. Queries due ACTIVE reservations from PostgreSQL
 * and expires each in its own transaction, mutually excluded with confirmation.
 */
@Component
public class ReservationExpiryWorker {

    private static final Logger log = LoggerFactory.getLogger(ReservationExpiryWorker.class);

    private final InventoryRepository repository;
    private final InventoryService inventoryService;

    public ReservationExpiryWorker(InventoryRepository repository, InventoryService inventoryService) {
        this.repository = repository;
        this.inventoryService = inventoryService;
    }

    @Scheduled(fixedDelayString = "${blinkut.inventory.expiry-poll-ms:1000}")
    public void sweepExpiredReservations() {
        List<UUID> dueIds = repository.findDueReservationIds(100);
        int expiredCount = 0;
        for (UUID id : dueIds) {
            if (inventoryService.expireSingle(id)) {
                expiredCount++;
            }
        }
        if (expiredCount > 0) {
            log.info("Expired {} due reservations", expiredCount);
        }
    }
}

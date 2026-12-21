package com.blinkut.inventory.web;

import com.blinkut.inventory.api.InventorySnapshot;
import com.blinkut.inventory.api.ReservationStatusResponse;
import com.blinkut.inventory.service.InventoryService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/internal")
public class InternalInventoryController {

    private final InventoryService inventoryService;

    public InternalInventoryController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @PostMapping("/reservations/{reservationId}/confirm")
    public ResponseEntity<ReservationStatusResponse> confirm(@PathVariable UUID reservationId) {
        return ResponseEntity.ok(inventoryService.confirm(reservationId));
    }

    @PostMapping("/reservations/{reservationId}/release")
    public ResponseEntity<ReservationStatusResponse> release(@PathVariable UUID reservationId) {
        return ResponseEntity.ok(inventoryService.release(reservationId));
    }

    @GetMapping("/reservations/{reservationId}")
    public ResponseEntity<ReservationStatusResponse> getReservation(@PathVariable UUID reservationId) {
        return ResponseEntity.ok(inventoryService.getReservation(reservationId));
    }

    @GetMapping("/inventory/{storeId}/{productId}")
    public ResponseEntity<InventorySnapshot> getInventory(
            @PathVariable String storeId,
            @PathVariable String productId
    ) {
        return ResponseEntity.ok(inventoryService.getSnapshot(storeId, productId));
    }
}

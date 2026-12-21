package com.blinkut.inventory.web;

import com.blinkut.inventory.api.ReserveRequest;
import com.blinkut.inventory.api.ReserveResponse;
import com.blinkut.inventory.service.InventoryService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class InventoryController {

    private final InventoryService inventoryService;

    public InventoryController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @PostMapping("/api/cart/reserve")
    public ResponseEntity<ReserveResponse> reserve(
            @RequestHeader(value = "X-User-Id", required = false, defaultValue = "anonymous") String userId,
            @Valid @RequestBody ReserveRequest request
    ) {
        return ResponseEntity.ok(inventoryService.reserve(
                request.storeId(),
                request.productId(),
                userId,
                request.qty()
        ));
    }
}

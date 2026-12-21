package com.blinkut.catalog.web;

import com.blinkut.catalog.api.StoreProductsResponse;
import com.blinkut.catalog.service.CatalogQueryService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class CatalogController {

    private final CatalogQueryService queryService;

    public CatalogController(CatalogQueryService queryService) {
        this.queryService = queryService;
    }

    @GetMapping("/api/stores/{storeId}/products")
    public ResponseEntity<StoreProductsResponse> listProducts(
            @PathVariable String storeId,
            @RequestParam(value = "q", required = false) String productIdFilter,
            @RequestParam(value = "in_stock", required = false, defaultValue = "false") boolean inStockOnly,
            @RequestParam(value = "page", required = false, defaultValue = "0") int page,
            @RequestParam(value = "size", required = false, defaultValue = "50") int size
    ) {
        return ResponseEntity.ok(queryService.listStoreProducts(
                storeId, productIdFilter, inStockOnly, page, size));
    }
}

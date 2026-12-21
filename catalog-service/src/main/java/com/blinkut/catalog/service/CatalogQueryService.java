package com.blinkut.catalog.service;

import com.blinkut.catalog.api.StoreProductsResponse;
import com.blinkut.catalog.cache.CatalogCacheService;
import com.blinkut.catalog.repository.CatalogProjectionRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;

@Service
public class CatalogQueryService {

    private final CatalogProjectionRepository repository;
    private final CatalogCacheService cacheService;
    private final Counter queryCounter;

    public CatalogQueryService(
            CatalogProjectionRepository repository,
            CatalogCacheService cacheService,
            MeterRegistry meterRegistry
    ) {
        this.repository = repository;
        this.cacheService = cacheService;
        this.queryCounter = meterRegistry.counter("blinkut.catalog.queries");
    }

    public StoreProductsResponse listStoreProducts(
            String storeId,
            String productIdFilter,
            boolean inStockOnly,
            int page,
            int size
    ) {
        queryCounter.increment();
        int boundedSize = Math.max(1, Math.min(size, 100));
        int boundedPage = Math.max(0, page);

        return cacheService.getOrLoad(storeId, productIdFilter, inStockOnly, boundedPage, boundedSize, () -> {
            List<StoreProductsResponse.ProductView> items = repository.findStoreProducts(
                    storeId, productIdFilter, inStockOnly, boundedPage, boundedSize);
            long total = repository.countStoreProducts(storeId, productIdFilter, inStockOnly);
            return new StoreProductsResponse(
                    storeId,
                    items,
                    boundedPage,
                    boundedSize,
                    total,
                    "EVENTUAL_CACHE_ASIDE",
                    Instant.now()
            );
        });
    }
}

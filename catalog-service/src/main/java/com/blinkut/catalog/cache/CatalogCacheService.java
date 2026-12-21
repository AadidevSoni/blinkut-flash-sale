package com.blinkut.catalog.cache;

import com.blinkut.catalog.api.StoreProductsResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Bounded Redis cache for store product listings.
 * Uses a per-store epoch counter key so projection updates invalidate all
 * paginated/filtered cache keys for that store in O(1), and falls back to
 * PostgreSQL transparently if Redis is unavailable.
 */
@Service
public class CatalogCacheService {

    private static final Logger log = LoggerFactory.getLogger(CatalogCacheService.class);

    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;
    private final Duration cacheTtl;

    private final Counter cacheHitCounter;
    private final Counter cacheMissCounter;
    private final Counter cacheFallbackCounter;
    private final ConcurrentHashMap<String, ReentrantLock> stampedeLocks = new ConcurrentHashMap<>();

    public CatalogCacheService(
            StringRedisTemplate redis,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            @Value("${blinkut.catalog.cache-ttl-seconds:30}") long cacheTtlSeconds
    ) {
        this.redis = redis;
        this.objectMapper = objectMapper;
        this.cacheTtl = Duration.ofSeconds(cacheTtlSeconds);
        this.cacheHitCounter = meterRegistry.counter("blinkut.catalog.cache.hits");
        this.cacheMissCounter = meterRegistry.counter("blinkut.catalog.cache.misses");
        this.cacheFallbackCounter = meterRegistry.counter("blinkut.catalog.cache.redis_fallback");
    }

    public StoreProductsResponse getOrLoad(
            String storeId,
            String filter,
            boolean inStockOnly,
            int page,
            int size,
            Supplier<StoreProductsResponse> dbLoader
    ) {
        String key = buildKey(storeId, filter, inStockOnly, page, size);
        Optional<StoreProductsResponse> cached = tryGet(key);
        if (cached.isPresent()) {
            cacheHitCounter.increment();
            return cached.get();
        }

        // Single-flight lock per cache key to prevent cache stampede on hot store listings
        ReentrantLock lock = stampedeLocks.computeIfAbsent(key, k -> new ReentrantLock());
        lock.lock();
        try {
            Optional<StoreProductsResponse> doubleCheck = tryGet(key);
            if (doubleCheck.isPresent()) {
                cacheHitCounter.increment();
                return doubleCheck.get();
            }

            cacheMissCounter.increment();
            StoreProductsResponse loaded = dbLoader.get();
            tryPut(key, loaded);
            return loaded;
        } finally {
            lock.unlock();
        }
    }

    public void evictStore(String storeId) {
        try {
            redis.opsForValue().increment(epochKey(storeId));
        } catch (Exception ex) {
            log.warn("Redis unavailable during cache invalidation for store={}: {}", storeId, ex.getMessage());
        }
    }

    private Optional<StoreProductsResponse> tryGet(String key) {
        try {
            String raw = redis.opsForValue().get(key);
            if (raw == null) {
                return Optional.empty();
            }
            return Optional.of(objectMapper.readValue(raw, StoreProductsResponse.class));
        } catch (Exception ex) {
            cacheFallbackCounter.increment();
            log.warn("Redis read failed for key={}, falling back to PostgreSQL: {}", key, ex.getMessage());
            return Optional.empty();
        }
    }

    private void tryPut(String key, StoreProductsResponse value) {
        try {
            String json = objectMapper.writeValueAsString(value);
            redis.opsForValue().set(key, json, cacheTtl);
        } catch (Exception ex) {
            log.warn("Redis write failed for key={}: {}", key, ex.getMessage());
        }
    }

    private String buildKey(String storeId, String filter, boolean inStockOnly, int page, int size) {
        String epoch = "0";
        try {
            String val = redis.opsForValue().get(epochKey(storeId));
            if (val != null) {
                epoch = val;
            }
        } catch (Exception ignored) {
            // Fallback epoch if Redis is down; tryGet/tryPut will handle fallback cleanly
        }
        String safeFilter = filter == null ? "" : filter.trim().toLowerCase();
        return "catalog:store:" + storeId + ":v" + epoch
                + ":f=" + safeFilter + ":s=" + inStockOnly + ":p=" + page + ":n=" + size;
    }

    private static String epochKey(String storeId) {
        return "catalog:store:" + storeId + ":epoch";
    }
}

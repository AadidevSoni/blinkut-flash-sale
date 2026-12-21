package com.blinkut.catalog.projection;

import com.blinkut.catalog.cache.CatalogCacheService;
import com.blinkut.catalog.repository.CatalogProjectionRepository;
import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventEnvelope;
import com.blinkut.contracts.events.EventTypes;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;

/**
 * Transactional event projector for catalog.product_catalog_view.
 * Enforces durable inbox deduplication and monotonic aggregate_version ordering.
 */
@Service
public class CatalogProjectionService {

    private static final Logger log = LoggerFactory.getLogger(CatalogProjectionService.class);

    private static final Set<String> SUPPORTED_INVENTORY_EVENTS = Set.of(
            EventTypes.INVENTORY_SEEDED,
            EventTypes.INVENTORY_RESERVED,
            EventTypes.INVENTORY_CONFIRMED,
            EventTypes.INVENTORY_RELEASED,
            EventTypes.INVENTORY_EXPIRED
    );

    private final CatalogProjectionRepository repository;
    private final CatalogCacheService cacheService;
    private final ObjectMapper objectMapper;

    private final Counter eventsProcessedCounter;
    private final Counter eventsDeduplicatedCounter;
    private final Counter eventsStaleIgnoredCounter;
    private final Timer projectionLagTimer;

    public CatalogProjectionService(
            CatalogProjectionRepository repository,
            CatalogCacheService cacheService,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry
    ) {
        this.repository = repository;
        this.cacheService = cacheService;
        this.objectMapper = objectMapper;
        this.eventsProcessedCounter = meterRegistry.counter("blinkut.catalog.events.processed");
        this.eventsDeduplicatedCounter = meterRegistry.counter("blinkut.catalog.events.deduplicated");
        this.eventsStaleIgnoredCounter = meterRegistry.counter("blinkut.catalog.events.stale_ignored");
        this.projectionLagTimer = meterRegistry.timer("blinkut.catalog.projection.lag");
    }

    @Transactional
    public boolean projectInventoryEvent(String consumerGroup, long targetGeneration, String rawJson) {
        EventEnvelope<Map<String, Object>> envelope;
        try {
            envelope = objectMapper.readValue(rawJson, new TypeReference<>() {});
        } catch (Exception ex) {
            throw new PoisonEventException("Malformed event JSON", ex);
        }

        if (envelope.eventId() == null || envelope.eventType() == null || envelope.payload() == null) {
            throw new PoisonEventException("Missing required envelope fields", null);
        }

        String correlationId = envelope.correlationId();
        if (correlationId != null && !correlationId.isBlank()) {
            MDC.put(CorrelationConstants.CORRELATION_ID_MDC_KEY, correlationId);
        }

        try {
            boolean firstSeen = repository.tryRecordInbox(consumerGroup, envelope.eventId());
            if (!firstSeen) {
                eventsDeduplicatedCounter.increment();
                log.debug("Duplicate inventory event ignored eventId={} group={}", envelope.eventId(), consumerGroup);
                return false;
            }

            if (!SUPPORTED_INVENTORY_EVENTS.contains(envelope.eventType())) {
                return false;
            }

            Map<String, Object> payload = envelope.payload();
            String storeId = requiredString(payload, "store_id");
            String productId = requiredString(payload, "product_id");
            int available = requiredInt(payload, "available");
            int reserved = requiredInt(payload, "reserved");
            int sold = requiredInt(payload, "sold");
            int totalStock = requiredInt(payload, "total_stock");
            Instant occurredAt = envelope.occurredAt() != null ? envelope.occurredAt() : Instant.now();

            boolean applied = repository.upsertIfNewer(
                    targetGeneration,
                    storeId,
                    productId,
                    available,
                    reserved,
                    sold,
                    totalStock,
                    envelope.aggregateVersion(),
                    envelope.eventType(),
                    occurredAt
            );

            if (applied) {
                eventsProcessedCounter.increment();
                projectionLagTimer.record(Duration.between(occurredAt, Instant.now()).abs());
                if (targetGeneration == repository.getActiveGeneration()) {
                    cacheService.evictStore(storeId);
                }
                log.info("Projected {} for store={} product={} version={} available={}",
                        envelope.eventType(), storeId, productId, envelope.aggregateVersion(), available);
            } else {
                eventsStaleIgnoredCounter.increment();
                log.info("Ignored stale/out-of-order {} for store={} product={} version={}",
                        envelope.eventType(), storeId, productId, envelope.aggregateVersion());
            }
            return applied;
        } finally {
            MDC.remove(CorrelationConstants.CORRELATION_ID_MDC_KEY);
        }
    }

    private String requiredString(Map<String, Object> payload, String key) {
        Object val = payload.get(key);
        if (val == null || val.toString().isBlank()) {
            throw new PoisonEventException("Missing payload field: " + key, null);
        }
        return val.toString();
    }

    private int requiredInt(Map<String, Object> payload, String key) {
        Object val = payload.get(key);
        if (!(val instanceof Number num)) {
            throw new PoisonEventException("Missing or non-numeric payload field: " + key, null);
        }
        return num.intValue();
    }
}

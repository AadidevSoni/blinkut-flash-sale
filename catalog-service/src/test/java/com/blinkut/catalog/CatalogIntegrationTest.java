package com.blinkut.catalog;

import com.blinkut.catalog.api.ReplayResultResponse;
import com.blinkut.catalog.api.StoreProductsResponse;
import com.blinkut.catalog.cache.CatalogCacheService;
import com.blinkut.catalog.projection.CatalogProjectionService;
import com.blinkut.catalog.projection.CatalogReplayService;
import com.blinkut.catalog.projection.InventoryEventConsumer;
import com.blinkut.catalog.repository.CatalogProjectionRepository;
import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventEnvelope;
import com.blinkut.contracts.events.EventTopics;
import com.blinkut.contracts.events.EventTypes;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "blinkut.catalog.kafka-listener-enabled=false",
        "blinkut.catalog.cache-ttl-seconds=60"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = {EventTopics.INVENTORY_EVENTS_V1})
class CatalogIntegrationTest extends AbstractCatalogIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private CatalogProjectionService projectionService;

    @Autowired
    private CatalogProjectionRepository repository;

    @Autowired
    private InventoryEventConsumer eventConsumer;

    @Autowired
    private CatalogReplayService replayService;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
    }

    @BeforeEach
    void cleanState() {
        jdbcTemplate.execute("TRUNCATE TABLE catalog.product_catalog_view, catalog.consumer_inbox, catalog.poison_events");
        jdbcTemplate.update("UPDATE catalog.projection_state SET active_generation = 1");
        try {
            var keys = redisTemplate.keys("catalog:*");
            if (keys != null && !keys.isEmpty()) {
                redisTemplate.delete(keys);
            }
        } catch (Exception ignored) {
        }
    }

    @Test
    void emptyCatalogueAndUnknownStoreReturnEmptyProductList() throws Exception {
        mockMvc.perform(get("/api/stores/unknown-store/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.store_id").value("unknown-store"))
                .andExpect(jsonPath("$.products.length()").value(0))
                .andExpect(jsonPath("$.total_elements").value(0))
                .andExpect(jsonPath("$.stock_freshness").value("EVENTUAL_CACHE_ASIDE"));
    }

    @Test
    void projectionUpdatesFromInventoryEventsAndListsStoreProducts() throws Exception {
        String eventJson = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-1", "sku-1", 1L, 90, 10, 0, 100);
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L, eventJson);

        mockMvc.perform(get("/api/stores/store-1/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.store_id").value("store-1"))
                .andExpect(jsonPath("$.products.length()").value(1))
                .andExpect(jsonPath("$.products[0].product_id").value("sku-1"))
                .andExpect(jsonPath("$.products[0].available_estimate").value(90))
                .andExpect(jsonPath("$.products[0].reserved_estimate").value(10))
                .andExpect(jsonPath("$.products[0].total_stock").value(100))
                .andExpect(jsonPath("$.products[0].last_event_version").value(1));
    }

    @Test
    void duplicateEventDeliveryIsDeduplicatedByInbox() throws Exception {
        UUID eventId = UUID.randomUUID();
        String eventJson = inventoryEventJson(
                eventId, EventTypes.INVENTORY_RESERVED, "store-dup", "sku-1", 1L, 80, 20, 0, 100);

        boolean first = projectionService.projectInventoryEvent("catalog-projection-v1", 1L, eventJson);
        boolean second = projectionService.projectInventoryEvent("catalog-projection-v1", 1L, eventJson);

        assertTrue(first);
        assertFalse(second);
    }

    @Test
    void staleAndOutOfOrderEventsAreIgnored() throws Exception {
        String v5 = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_CONFIRMED, "store-order", "sku-1", 5L, 50, 0, 50, 100);
        String v3Stale = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-order", "sku-1", 3L, 70, 30, 0, 100);

        assertTrue(projectionService.projectInventoryEvent("catalog-projection-v1", 1L, v5));
        assertFalse(projectionService.projectInventoryEvent("catalog-projection-v1", 1L, v3Stale));

        mockMvc.perform(get("/api/stores/store-order/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.products[0].available_estimate").value(50))
                .andExpect(jsonPath("$.products[0].last_event_version").value(5));
    }

    @Test
    void cacheHitMissAndInvalidationAfterProjectionUpdate() throws Exception {
        String v1 = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-cache", "sku-1", 1L, 95, 5, 0, 100);
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L, v1);

        double missesBefore = meterRegistry.counter("blinkut.catalog.cache.misses").count();
        double hitsBefore = meterRegistry.counter("blinkut.catalog.cache.hits").count();

        // First read -> cache miss, populates Redis
        mockMvc.perform(get("/api/stores/store-cache/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.products[0].available_estimate").value(95));

        // Second read -> cache hit
        mockMvc.perform(get("/api/stores/store-cache/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.products[0].available_estimate").value(95));

        assertEquals(missesBefore + 1.0, meterRegistry.counter("blinkut.catalog.cache.misses").count());
        assertEquals(hitsBefore + 1.0, meterRegistry.counter("blinkut.catalog.cache.hits").count());

        // Projection update bumps store epoch -> invalidates cached entry
        String v2 = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_CONFIRMED, "store-cache", "sku-1", 2L, 95, 0, 5, 100);
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L, v2);

        mockMvc.perform(get("/api/stores/store-cache/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.products[0].sold_estimate").value(5));
    }

    @Test
    void postgresFallbackWorksWhenRedisIsUnavailable() {
        String v1 = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-fb", "sku-1", 1L, 40, 10, 0, 50);
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L, v1);

        // Construct a cache service pointing to an unreachable Redis port
        StringRedisTemplate brokenRedis = new StringRedisTemplate();
        RedisConnectionFactory brokenFactory = mock(RedisConnectionFactory.class);
        brokenRedis.setConnectionFactory(brokenFactory);
        brokenRedis.afterPropertiesSet();

        CatalogCacheService fallbackCache = new CatalogCacheService(
                brokenRedis, objectMapper, meterRegistry, 30);

        StoreProductsResponse resp = fallbackCache.getOrLoad("store-fb", null, false, 0, 50, () ->
                new StoreProductsResponse(
                        "store-fb",
                        repository.findStoreProducts("store-fb", null, false, 0, 50),
                        0, 50, 1, "EVENTUAL_CACHE_ASIDE", Instant.now()
                )
        );
        assertEquals(1, resp.products().size());
        assertEquals(40, resp.products().getFirst().availableEstimate());
    }

    @Test
    void poisonEventIsPersistedAndAcknowledgedWithoutInfiniteLoop() {
        ConsumerRecord<String, String> badRecord = new ConsumerRecord<>(
                EventTopics.INVENTORY_EVENTS_V1, 0, 0L, "store-1:sku-1", "{invalid-json");
        badRecord.headers().add(CorrelationConstants.CORRELATION_ID_HEADER, "corr-poison".getBytes());
        Acknowledgment ack = mock(Acknowledgment.class);

        eventConsumer.onInventoryEvent(badRecord, ack);

        verify(ack, times(1)).acknowledge();
        Integer poisonCount = jdbcTemplate.queryForObject("SELECT count(*) FROM catalog.poison_events", Integer.class);
        assertEquals(1, poisonCount);
    }

    @Test
    void paginationAndFilteringWorkAccurately() throws Exception {
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L,
                inventoryEventJson(UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-pf", "apple-1", 1L, 10, 0, 0, 10));
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L,
                inventoryEventJson(UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-pf", "apple-2", 1L, 0, 5, 0, 5));
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L,
                inventoryEventJson(UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-pf", "banana-1", 1L, 20, 0, 0, 20));

        // Filter q=apple & in_stock=true -> only apple-1
        mockMvc.perform(get("/api/stores/store-pf/products")
                        .param("q", "apple")
                        .param("in_stock", "true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total_elements").value(1))
                .andExpect(jsonPath("$.products[0].product_id").value("apple-1"));

        // Pagination page=1, size=2 -> banana-1
        mockMvc.perform(get("/api/stores/store-pf/products")
                        .param("page", "1")
                        .param("size", "2"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total_elements").value(3))
                .andExpect(jsonPath("$.products.length()").value(1))
                .andExpect(jsonPath("$.products[0].product_id").value("banana-1"));
    }

    @Test
    void projectionReplayRebuildsFromKafkaIntoNewGenerationWithoutTouchingInventory() throws Exception {
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(embeddedKafka);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        KafkaTemplate<String, String> producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));

        String evt1 = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-replay", "sku-r1", 1L, 90, 10, 0, 100);
        String evt2 = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_CONFIRMED, "store-replay", "sku-r1", 2L, 90, 0, 10, 100);

        producer.send(EventTopics.INVENTORY_EVENTS_V1, "store-replay:sku-r1", evt1).get();
        producer.send(EventTopics.INVENTORY_EVENTS_V1, "store-replay:sku-r1", evt2).get();

        // Seed stale/corrupted data in generation 1 to prove replay replaces it cleanly
        repository.upsertIfNewer(1L, "store-replay", "sku-r1", 999, 0, 0, 999, 1L, "STALE", Instant.now());

        ReplayResultResponse result = replayService.replayFromBroker();

        assertEquals(1L, result.previousGeneration());
        assertEquals(2L, result.newGeneration());
        assertTrue(result.eventsProcessed() >= 2L);
        assertEquals(2L, repository.getActiveGeneration());

        mockMvc.perform(get("/api/stores/store-replay/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.products[0].available_estimate").value(90))
                .andExpect(jsonPath("$.products[0].sold_estimate").value(10))
                .andExpect(jsonPath("$.products[0].last_event_version").value(2));
    }

    @Test
    void inventorySeededEventPopulatesCatalogWithoutReservationAndOrdersSubsequentEvents() throws Exception {
        String seededJson = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_SEEDED, "store-seeded", "sku-seed", 1L, 100, 0, 0, 100);
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L, seededJson);

        mockMvc.perform(get("/api/stores/store-seeded/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.products.length()").value(1))
                .andExpect(jsonPath("$.products[0].product_id").value("sku-seed"))
                .andExpect(jsonPath("$.products[0].available_estimate").value(100))
                .andExpect(jsonPath("$.products[0].total_stock").value(100))
                .andExpect(jsonPath("$.products[0].last_event_version").value(1));

        // Subsequent reservation with higher aggregate_version updates in order
        String reservedJson = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_RESERVED, "store-seeded", "sku-seed", 2L, 95, 5, 0, 100);
        projectionService.projectInventoryEvent("catalog-projection-v1", 1L, reservedJson);

        mockMvc.perform(get("/api/stores/store-seeded/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.products[0].available_estimate").value(95))
                .andExpect(jsonPath("$.products[0].reserved_estimate").value(5))
                .andExpect(jsonPath("$.products[0].last_event_version").value(2));
    }

    @Test
    void concurrentEventsPublishedDuringReplayAreCapturedInNewActiveGeneration() throws Exception {
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(embeddedKafka);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        KafkaTemplate<String, String> producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));

        String initialSeed = inventoryEventJson(
                UUID.randomUUID(), EventTypes.INVENTORY_SEEDED, "store-race-replay", "sku-race", 1L, 50, 0, 0, 50);
        producer.send(EventTopics.INVENTORY_EVENTS_V1, "store-race-replay:sku-race", initialSeed).get();

        // Inject a new event into Kafka *after* Phase A historical catch-up but *before* Phase B cutover
        ReplayResultResponse result = replayService.replayFromBroker(() -> {
            try {
                String concurrentReserve = inventoryEventJson(
                        UUID.randomUUID(), EventTypes.INVENTORY_RESERVED,
                        "store-race-replay", "sku-race", 2L, 45, 5, 0, 50);
                producer.send(EventTopics.INVENTORY_EVENTS_V1, "store-race-replay:sku-race", concurrentReserve).get();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        assertEquals(2L, result.newGeneration());
        assertEquals(2L, repository.getActiveGeneration());

        mockMvc.perform(get("/api/stores/store-race-replay/products"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.products[0].available_estimate").value(45))
                .andExpect(jsonPath("$.products[0].reserved_estimate").value(5))
                .andExpect(jsonPath("$.products[0].last_event_version").value(2));
    }

    private String inventoryEventJson(
            UUID eventId,
            String eventType,
            String storeId,
            String productId,
            long aggregateVersion,
            int available,
            int reserved,
            int sold,
            int totalStock
    ) {
        try {
            EventEnvelope<Map<String, Object>> envelope = new EventEnvelope<>(
                    eventId,
                    eventType,
                    1,
                    Instant.now(),
                    "corr-test",
                    storeId + ":" + productId,
                    aggregateVersion,
                    Map.of(
                            "store_id", storeId,
                            "product_id", productId,
                            "qty", 1,
                            "available", available,
                            "reserved", reserved,
                            "sold", sold,
                            "total_stock", totalStock
                    )
            );
            return objectMapper.writeValueAsString(envelope);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}

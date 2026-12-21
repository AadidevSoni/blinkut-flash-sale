package com.blinkut.catalog.projection;

import com.blinkut.catalog.repository.CatalogProjectionRepository;
import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventTopics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumes inventory events from Redpanda/Kafka with manual acknowledgment,
 * bounded retries for transient DB failures, and poison-event persistence to avoid
 * infinite retry loops.
 */
@Component
public class InventoryEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventConsumer.class);
    private static final int MAX_TRANSIENT_ATTEMPTS = 3;

    private final CatalogProjectionService projectionService;
    private final CatalogProjectionRepository repository;
    private final ReplayCutoverCoordinator cutoverCoordinator;
    private final String consumerGroup;
    private final Counter eventFailureCounter;
    private final Counter poisonEventCounter;

    public InventoryEventConsumer(
            CatalogProjectionService projectionService,
            CatalogProjectionRepository repository,
            ReplayCutoverCoordinator cutoverCoordinator,
            MeterRegistry meterRegistry,
            @Value("${blinkut.catalog.consumer-group:catalog-projection-v1}") String consumerGroup
    ) {
        this.projectionService = projectionService;
        this.repository = repository;
        this.cutoverCoordinator = cutoverCoordinator;
        this.consumerGroup = consumerGroup;
        this.eventFailureCounter = meterRegistry.counter("blinkut.catalog.events.failures");
        this.poisonEventCounter = meterRegistry.counter("blinkut.catalog.events.poison");
    }

    @KafkaListener(
            topics = EventTopics.INVENTORY_EVENTS_V1,
            groupId = "${blinkut.catalog.consumer-group:catalog-projection-v1}",
            autoStartup = "${blinkut.catalog.kafka-listener-enabled:true}"
    )
    public void onInventoryEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String correlationId = extractCorrelationId(record);
        for (int attempt = 1; attempt <= MAX_TRANSIENT_ATTEMPTS; attempt++) {
            try {
                cutoverCoordinator.runUnderLiveGuard(() -> {
                    long activeGen = repository.getActiveGeneration();
                    projectionService.projectInventoryEvent(consumerGroup, activeGen, record.value());
                });
                ack.acknowledge();
                return;
            } catch (PoisonEventException poison) {
                poisonEventCounter.increment();
                log.error("Poison event routed to catalog.poison_events topic={} key={}: {}",
                        record.topic(), record.key(), poison.getMessage());
                repository.recordPoisonEvent(
                        record.topic(),
                        record.key(),
                        record.value(),
                        poison.getMessage(),
                        correlationId
                );
                ack.acknowledge();
                return;
            } catch (Exception transientEx) {
                eventFailureCounter.increment();
                log.warn("Transient projection failure attempt {}/{} topic={} key={}: {}",
                        attempt, MAX_TRANSIENT_ATTEMPTS, record.topic(), record.key(), transientEx.getMessage());
                if (attempt == MAX_TRANSIENT_ATTEMPTS) {
                    poisonEventCounter.increment();
                    repository.recordPoisonEvent(
                            record.topic(),
                            record.key(),
                            record.value(),
                            "Exhausted retries: " + transientEx.getMessage(),
                            correlationId
                    );
                    ack.acknowledge();
                    return;
                }
                try {
                    Thread.sleep(100L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private String extractCorrelationId(ConsumerRecord<String, String> record) {
        var header = record.headers().lastHeader(CorrelationConstants.CORRELATION_ID_HEADER);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}

package com.blinkut.catalog.projection;

import com.blinkut.catalog.api.ReplayResultResponse;
import com.blinkut.catalog.cache.CatalogCacheService;
import com.blinkut.catalog.repository.CatalogProjectionRepository;
import com.blinkut.contracts.events.EventTopics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * Race-safe two-phase projection replay service:
 * 1. Phase A (Historical Catch-up): Consumes from offset 0 into targetGen = previousGen + 1
 *    using an isolated replay consumer group while live traffic continues on previousGen.
 * 2. Phase B (Synchronized Cutover Barrier): Acquires ReplayCutoverCoordinator lock (fencing
 *    live consumer commits to previousGen), refreshes broker endOffsets, drains any delta
 *    events that arrived during Phase A into targetGen, atomically swaps active_generation
 *    to targetGen, and invalidates affected store caches before releasing the lock.
 * 3. Phase C (Cleanup): Removes the retired previousGen rows.
 */
@Service
public class CatalogReplayService {

    private static final Logger log = LoggerFactory.getLogger(CatalogReplayService.class);

    private final CatalogProjectionRepository repository;
    private final CatalogProjectionService projectionService;
    private final CatalogCacheService cacheService;
    private final ReplayCutoverCoordinator cutoverCoordinator;
    private final String bootstrapServers;

    public CatalogReplayService(
            CatalogProjectionRepository repository,
            CatalogProjectionService projectionService,
            CatalogCacheService cacheService,
            ReplayCutoverCoordinator cutoverCoordinator,
            @Value("${spring.kafka.bootstrap-servers:localhost:19092}") String bootstrapServers
    ) {
        this.repository = repository;
        this.projectionService = projectionService;
        this.cacheService = cacheService;
        this.cutoverCoordinator = cutoverCoordinator;
        this.bootstrapServers = bootstrapServers;
    }

    public ReplayResultResponse replayFromBroker() {
        return replayFromBroker(() -> {});
    }

    /**
     * Package-private overload allowing tests to inject concurrent events between
     * Phase A (historical catch-up) and Phase B (synchronized cutover barrier).
     */
    public ReplayResultResponse replayFromBroker(Runnable betweenPhaseAAndCutover) {
        long previousGen = repository.getActiveGeneration();
        long targetGen = previousGen + 1;
        String replayGroup = "catalog-projection-replay-gen-" + targetGen;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, replayGroup);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        long processed = 0;
        Set<String> touchedStores = new HashSet<>();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<PartitionInfo> partitionInfos = consumer.partitionsFor(EventTopics.INVENTORY_EVENTS_V1);
            List<TopicPartition> partitions = new ArrayList<>();
            if (partitionInfos != null) {
                for (PartitionInfo info : partitionInfos) {
                    partitions.add(new TopicPartition(info.topic(), info.partition()));
                }
            }
            if (!partitions.isEmpty()) {
                consumer.assign(partitions);
                consumer.seekToBeginning(partitions);

                // Phase A: Historical catch-up without blocking live consumer
                Map<TopicPartition, Long> phaseAEnds = consumer.endOffsets(partitions);
                processed += drainUntilOffsets(consumer, phaseAEnds, replayGroup, targetGen, touchedStores);

                betweenPhaseAAndCutover.run();

                // Phase B: Synchronized cutover barrier
                cutoverCoordinator.lockForCutover();
                try {
                    Map<TopicPartition, Long> barrierEnds = consumer.endOffsets(partitions);
                    processed += drainUntilOffsets(consumer, barrierEnds, replayGroup, targetGen, touchedStores);

                    repository.setActiveGeneration(targetGen);
                    for (String storeId : touchedStores) {
                        cacheService.evictStore(storeId);
                    }
                } finally {
                    cutoverCoordinator.unlockAfterCutover();
                }
            } else {
                cutoverCoordinator.lockForCutover();
                try {
                    repository.setActiveGeneration(targetGen);
                } finally {
                    cutoverCoordinator.unlockAfterCutover();
                }
            }
        }

        // Phase C: Clean up retired generation
        repository.deleteGeneration(previousGen);
        log.info("Catalog projection replay complete: prevGen={} newGen={} group={} eventsProcessed={}",
                previousGen, targetGen, replayGroup, processed);
        return new ReplayResultResponse(previousGen, targetGen, replayGroup, processed);
    }

    private long drainUntilOffsets(
            KafkaConsumer<String, String> consumer,
            Map<TopicPartition, Long> targetOffsets,
            String replayGroup,
            long targetGen,
            Set<String> touchedStores
    ) {
        long count = 0;
        while (!caughtUp(consumer, targetOffsets)) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            if (records.isEmpty()) {
                continue;
            }
            for (ConsumerRecord<String, String> record : records) {
                projectionService.projectInventoryEvent(replayGroup, targetGen, record.value());
                if (record.key() != null && record.key().contains(":")) {
                    touchedStores.add(record.key().substring(0, record.key().indexOf(':')));
                }
                count++;
            }
        }
        return count;
    }

    private boolean caughtUp(KafkaConsumer<String, String> consumer, Map<TopicPartition, Long> endOffsets) {
        for (Map.Entry<TopicPartition, Long> entry : endOffsets.entrySet()) {
            if (consumer.position(entry.getKey()) < entry.getValue()) {
                return false;
            }
        }
        return true;
    }
}

package com.blinkut.inventory.outbox;

import com.blinkut.contracts.correlation.CorrelationConstants;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Publishes outbox events asynchronously in strict per-aggregate version order.
 * If an aggregate's event at version V fails to publish, higher versions for that
 * same aggregate are held back in that batch and on subsequent polls until V succeeds.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final int batchSize;
    private final Counter publishFailureCounter;

    public OutboxPublisher(
            OutboxRepository outboxRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            MeterRegistry meterRegistry,
            @Value("${blinkut.inventory.outbox-batch-size:50}") int batchSize
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.batchSize = batchSize;
        this.publishFailureCounter = meterRegistry.counter("blinkut.inventory.outbox.publish.failures");
        Gauge.builder("blinkut.inventory.outbox.backlog", outboxRepository, OutboxRepository::countUnpublished)
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${blinkut.inventory.outbox-poll-ms:500}")
    @Transactional
    public void publishPendingBatch() {
        List<OutboxRepository.OutboxRecord> batch = outboxRepository.lockNextPublishableBatch(batchSize);
        if (batch.isEmpty()) {
            return;
        }

        Set<String> blockedAggregates = new HashSet<>();
        for (OutboxRepository.OutboxRecord record : batch) {
            if (blockedAggregates.contains(record.aggregateId())) {
                continue;
            }
            if (record.correlationId() != null) {
                MDC.put(CorrelationConstants.CORRELATION_ID_MDC_KEY, record.correlationId());
            }
            try {
                ProducerRecord<String, String> kafkaRecord = new ProducerRecord<>(
                        record.topic(),
                        record.partitionKey(),
                        record.payloadJson()
                );
                if (record.correlationId() != null) {
                    kafkaRecord.headers().add(
                            CorrelationConstants.CORRELATION_ID_HEADER,
                            record.correlationId().getBytes(StandardCharsets.UTF_8)
                    );
                }
                kafkaTemplate.send(kafkaRecord).get(5, TimeUnit.SECONDS);
                outboxRepository.markPublished(record.eventId());
            } catch (Exception ex) {
                blockedAggregates.add(record.aggregateId());
                publishFailureCounter.increment();
                int nextRetry = record.retryCount() + 1;
                long backoffSeconds = Math.min(60L, 1L << Math.min(6, record.retryCount()));
                Instant nextAttempt = Instant.now().plusSeconds(backoffSeconds);
                outboxRepository.markRetry(record.eventId(), nextRetry, nextAttempt, truncate(ex.getMessage(), 500));
                log.warn("Outbox publish failed for eventId={} aggregateId={} version={} retry={}: {}",
                        record.eventId(), record.aggregateId(), record.aggregateVersion(), nextRetry, ex.getMessage());
            } finally {
                MDC.remove(CorrelationConstants.CORRELATION_ID_MDC_KEY);
            }
        }
    }

    private String truncate(String msg, int max) {
        if (msg == null) {
            return "unknown error";
        }
        return msg.length() <= max ? msg : msg.substring(0, max);
    }
}

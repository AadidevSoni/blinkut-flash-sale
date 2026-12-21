package com.blinkut.checkout.outbox;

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

@Component
public class CheckoutOutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(CheckoutOutboxPublisher.class);

    private final CheckoutOutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final int batchSize;
    private final Counter publishFailureCounter;

    public CheckoutOutboxPublisher(
            CheckoutOutboxRepository outboxRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            MeterRegistry meterRegistry,
            @Value("${blinkut.checkout.outbox-batch-size:50}") int batchSize
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.batchSize = batchSize;
        this.publishFailureCounter = meterRegistry.counter("blinkut.checkout.outbox.publish.failures");
        Gauge.builder("blinkut.checkout.outbox.backlog", outboxRepository, CheckoutOutboxRepository::countUnpublished)
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${blinkut.checkout.outbox-poll-ms:500}")
    @Transactional
    public void publishPendingBatch() {
        List<CheckoutOutboxRepository.OutboxRecord> batch = outboxRepository.lockNextPublishableBatch(batchSize);
        if (batch.isEmpty()) {
            return;
        }

        Set<String> blockedAggregates = new HashSet<>();
        for (CheckoutOutboxRepository.OutboxRecord record : batch) {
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
                outboxRepository.markRetry(
                        record.eventId(),
                        nextRetry,
                        Instant.now().plusSeconds(backoffSeconds),
                        truncate(ex.getMessage(), 500)
                );
                log.warn("Checkout outbox publish failed eventId={} aggregateId={} version={} retry={}: {}",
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

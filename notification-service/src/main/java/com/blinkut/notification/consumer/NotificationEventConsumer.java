package com.blinkut.notification.consumer;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.events.EventTopics;
import com.blinkut.notification.repository.NotificationRepository;
import com.blinkut.notification.service.NotificationProcessingService;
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

@Component
public class NotificationEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationEventConsumer.class);

    private final NotificationProcessingService processingService;
    private final NotificationRepository repository;
    private final String consumerGroup;
    private final Counter poisonCounter;

    public NotificationEventConsumer(
            NotificationProcessingService processingService,
            NotificationRepository repository,
            MeterRegistry meterRegistry,
            @Value("${blinkut.notification.consumer-group:notification-service-v1}") String consumerGroup
    ) {
        this.processingService = processingService;
        this.repository = repository;
        this.consumerGroup = consumerGroup;
        this.poisonCounter = meterRegistry.counter("blinkut.notification.poison");
    }

    @KafkaListener(
            topics = {EventTopics.INVENTORY_EVENTS_V1, EventTopics.ORDER_EVENTS_V1},
            groupId = "${blinkut.notification.consumer-group:notification-service-v1}",
            autoStartup = "${blinkut.notification.kafka-listener-enabled:true}"
    )
    public void onEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String correlationId = extractCorrelationId(record);
        try {
            processingService.processEvent(consumerGroup, record.value());
            ack.acknowledge();
        } catch (NotificationProcessingService.PoisonNotificationException poison) {
            poisonCounter.increment();
            log.error("Poison notification event routed to poison_events topic={} key={}: {}",
                    record.topic(), record.key(), poison.getMessage());
            repository.recordPoisonEvent(
                    record.topic(), record.key(), record.value(), poison.getMessage(), correlationId);
            ack.acknowledge();
        }
    }

    private String extractCorrelationId(ConsumerRecord<String, String> record) {
        var header = record.headers().lastHeader(CorrelationConstants.CORRELATION_ID_HEADER);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}

package com.blinkut.contracts.events;

/**
 * Canonical Kafka/Redpanda topic names and domain event type constants.
 */
public final class EventTopics {

    private EventTopics() {
    }

    public static final String INVENTORY_EVENTS_V1 = "blinkut.inventory.events.v1";
    public static final String ORDER_EVENTS_V1 = "blinkut.orders.events.v1";
    public static final String PAYMENT_EVENTS_V1 = "blinkut.payments.events.v1";
    public static final String NOTIFICATION_EVENTS_V1 = "blinkut.notifications.events.v1";

    public static String inventoryPartitionKey(String storeId, String productId) {
        return storeId + ":" + productId;
    }
}

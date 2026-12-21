package com.blinkut.contracts.events;

/**
 * Canonical event type names across the Blinkut platform.
 */
public final class EventTypes {

    private EventTypes() {
    }

    public static final String INVENTORY_SEEDED = "InventorySeeded";
    public static final String INVENTORY_RESERVED = "InventoryReserved";
    public static final String INVENTORY_CONFIRMED = "InventoryConfirmed";
    public static final String INVENTORY_RELEASED = "InventoryReleased";
    public static final String INVENTORY_EXPIRED = "InventoryExpired";

    public static final String ORDER_CREATED = "OrderCreated";
    public static final String ORDER_CONFIRMED = "OrderConfirmed";
    public static final String ORDER_FAILED = "OrderFailed";

    public static final String PAYMENT_REQUESTED = "PaymentRequested";
    public static final String PAYMENT_SUCCEEDED = "PaymentSucceeded";
    public static final String PAYMENT_FAILED = "PaymentFailed";

    public static final String NOTIFICATION_REQUESTED = "NotificationRequested";
}

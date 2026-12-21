package com.blinkut.notification.provider;

import java.util.Map;
import java.util.UUID;

/**
 * Provider abstraction for notification delivery.
 * Local assessment uses a deterministic mock implementation (no real email/SMS).
 */
public interface NotificationProvider {

    void send(UUID notificationId, String userId, String notificationType, Map<String, Object> payload);
}

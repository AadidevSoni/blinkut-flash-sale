package com.blinkut.notification.provider;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;

/**
 * Deterministic in-process mock notification provider for local/test execution.
 */
@Component
public class MockNotificationProvider implements NotificationProvider {

    private static final Logger log = LoggerFactory.getLogger(MockNotificationProvider.class);

    @Override
    public void send(UUID notificationId, String userId, String notificationType, Map<String, Object> payload) {
        log.info("MockNotificationProvider delivered notificationId={} userId={} type={}",
                notificationId, userId, notificationType);
    }
}

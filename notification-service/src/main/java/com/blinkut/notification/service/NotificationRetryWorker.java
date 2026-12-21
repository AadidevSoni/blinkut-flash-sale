package com.blinkut.notification.service;

import com.blinkut.notification.repository.NotificationRepository;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Restart-safe retry worker for PENDING notifications whose provider delivery
 * previously failed or was interrupted by a process restart.
 */
@Component
public class NotificationRetryWorker {

    private final NotificationRepository repository;
    private final NotificationProcessingService processingService;

    public NotificationRetryWorker(
            NotificationRepository repository,
            NotificationProcessingService processingService
    ) {
        this.repository = repository;
        this.processingService = processingService;
    }

    @Scheduled(fixedDelayString = "${blinkut.notification.retry-poll-ms:2000}")
    public void retryPendingNotifications() {
        List<NotificationRepository.NotificationRow> due = repository.findDuePending(50);
        for (NotificationRepository.NotificationRow row : due) {
            processingService.attemptDelivery(row, null);
        }
    }
}

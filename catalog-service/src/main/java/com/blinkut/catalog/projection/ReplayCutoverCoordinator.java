package com.blinkut.catalog.projection;

import org.springframework.stereotype.Component;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Coordinates the final cutover barrier between the live InventoryEventConsumer
 * and CatalogReplayService so no event arriving during replay is omitted or
 * applied to the retired generation.
 */
@Component
public class ReplayCutoverCoordinator {

    private final ReentrantLock cutoverLock = new ReentrantLock();

    public void lockForCutover() {
        cutoverLock.lock();
    }

    public void unlockAfterCutover() {
        cutoverLock.unlock();
    }

    public void runUnderLiveGuard(Runnable action) {
        cutoverLock.lock();
        try {
            action.run();
        } finally {
            cutoverLock.unlock();
        }
    }
}

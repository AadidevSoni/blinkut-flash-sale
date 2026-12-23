package com.blinkut.gateway.waitingroom;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Component
@ConfigurationProperties(prefix = "blinkut.gateway.waiting-room")
public class WaitingRoomProperties {

    private boolean enabled = true;
    private int activeCapacity = 50;
    private int maxQueueDepth = 500;
    private int slotTtlSeconds = 15;
    private int queueTtlSeconds = 30;
    private int maxQueueLifetimeSeconds = 120;
    private int retryAfterSeconds = 2;
    private boolean failOpen = false;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getActiveCapacity() {
        return activeCapacity;
    }

    public void setActiveCapacity(int activeCapacity) {
        this.activeCapacity = activeCapacity;
    }

    public int getMaxQueueDepth() {
        return maxQueueDepth;
    }

    public void setMaxQueueDepth(int maxQueueDepth) {
        this.maxQueueDepth = maxQueueDepth;
    }

    public int getSlotTtlSeconds() {
        return slotTtlSeconds;
    }

    public void setSlotTtlSeconds(int slotTtlSeconds) {
        this.slotTtlSeconds = slotTtlSeconds;
    }

    public int getQueueTtlSeconds() {
        return queueTtlSeconds;
    }

    public void setQueueTtlSeconds(int queueTtlSeconds) {
        this.queueTtlSeconds = queueTtlSeconds;
    }

    public int getMaxQueueLifetimeSeconds() {
        return maxQueueLifetimeSeconds;
    }

    public void setMaxQueueLifetimeSeconds(int maxQueueLifetimeSeconds) {
        this.maxQueueLifetimeSeconds = maxQueueLifetimeSeconds;
    }

    public int getRetryAfterSeconds() {
        return retryAfterSeconds;
    }

    public void setRetryAfterSeconds(int retryAfterSeconds) {
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public boolean isFailOpen() {
        return failOpen;
    }

    public void setFailOpen(boolean failOpen) {
        this.failOpen = failOpen;
    }
}

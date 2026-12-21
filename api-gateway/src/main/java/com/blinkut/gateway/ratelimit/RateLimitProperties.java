package com.blinkut.gateway.ratelimit;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Component
@ConfigurationProperties(prefix = "blinkut.gateway.rate-limit")
public class RateLimitProperties {

    public static class Policy {
        private int limit = 100;
        private int windowSeconds = 10;
        private boolean failOpen = true;

        public int getLimit() {
            return limit;
        }

        public void setLimit(int limit) {
            this.limit = limit;
        }

        public int getWindowSeconds() {
            return windowSeconds;
        }

        public void setWindowSeconds(int windowSeconds) {
            this.windowSeconds = windowSeconds;
        }

        public boolean isFailOpen() {
            return failOpen;
        }

        public void setFailOpen(boolean failOpen) {
            this.failOpen = failOpen;
        }
    }

    private Policy catalog = new Policy();
    private Policy reserve = new Policy();
    private Policy checkout = new Policy();

    public Policy getCatalog() {
        return catalog;
    }

    public void setCatalog(Policy catalog) {
        this.catalog = catalog;
    }

    public Policy getReserve() {
        return reserve;
    }

    public void setReserve(Policy reserve) {
        this.reserve = reserve;
    }

    public Policy getCheckout() {
        return checkout;
    }

    public void setCheckout(Policy checkout) {
        this.checkout = checkout;
    }
}

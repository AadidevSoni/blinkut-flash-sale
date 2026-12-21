package com.blinkut.contracts.correlation;

/**
 * Shared correlation and internal authentication header/MDC constants
 * propagated across gateway, HTTP calls, Kafka events, and structured logs.
 */
public final class CorrelationConstants {

    private CorrelationConstants() {
    }

    public static final String CORRELATION_ID_HEADER = "X-Correlation-Id";
    public static final String CORRELATION_ID_MDC_KEY = "correlationId";
    public static final String SERVICE_AUTH_HEADER = "X-Service-Auth";
    public static final String IDEMPOTENCY_KEY_HEADER = "Idempotency-Key";
}

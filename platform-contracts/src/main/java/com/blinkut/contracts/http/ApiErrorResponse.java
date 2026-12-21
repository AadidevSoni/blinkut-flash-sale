package com.blinkut.contracts.http;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

/**
 * Standard error response returned across all Blinkut HTTP endpoints.
 */
public record ApiErrorResponse(
        @JsonProperty("error") String error,
        @JsonProperty("message") String message,
        @JsonProperty("correlation_id") String correlationId,
        @JsonProperty("timestamp") Instant timestamp
) {
    public static ApiErrorResponse of(String error, String message, String correlationId) {
        return new ApiErrorResponse(error, message, correlationId, Instant.now());
    }
}

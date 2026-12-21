package com.blinkut.ops.api;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import java.time.Instant;
import java.util.List;
import java.util.Map;

public final class OpsDtos {

    private OpsDtos() {
    }

    public record MetricSample(
            @JsonProperty("name") String name,
            @JsonProperty("available") boolean available,
            @JsonProperty("values") Map<String, Double> values,
            @JsonProperty("error") String error
    ) {
    }

    public record LogEntry(
            @JsonProperty("timestamp") Instant timestamp,
            @JsonProperty("service") String service,
            @JsonProperty("level") String level,
            @JsonProperty("correlation_id") String correlationId,
            @JsonProperty("message") String message
    ) {
    }

    public record LogsResponse(
            @JsonProperty("available") boolean available,
            @JsonProperty("window_minutes") int windowMinutes,
            @JsonProperty("entries") List<LogEntry> entries,
            @JsonProperty("error") String error
    ) {
    }

    public record HealthSummaryResponse(
            @JsonProperty("prometheus_available") boolean prometheusAvailable,
            @JsonProperty("loki_available") boolean lokiAvailable,
            @JsonProperty("targets_up") Map<String, Double> targetsUp,
            @JsonProperty("checked_at") Instant checkedAt
    ) {
    }

    public record MetricsSnapshotResponse(
            @JsonProperty("captured_at") Instant capturedAt,
            @JsonProperty("metrics") List<MetricSample> metrics
    ) {
    }

    public record AskRequest(
            @NotBlank @JsonProperty("question") String question,
            @JsonProperty("minutes") Integer minutes
    ) {
    }

    public record AskResponse(
            @JsonProperty("question") String question,
            @JsonProperty("mode") String mode,
            @JsonProperty("window_start") Instant windowStart,
            @JsonProperty("window_end") Instant windowEnd,
            @JsonProperty("observations") List<String> observations,
            @JsonProperty("hypotheses") List<String> hypotheses,
            @JsonProperty("correlation_ids") List<String> correlationIds,
            @JsonProperty("answer") String answer
    ) {
    }
}

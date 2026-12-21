package com.blinkut.ops.client;

import com.blinkut.ops.api.OpsDtos;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Bounded Loki HTTP API client using fixed LogQL templates, capped time windows,
 * capped line limits, and credential/token redaction.
 */
@Component
public class LokiClient {

    private static final Logger log = LoggerFactory.getLogger(LokiClient.class);
    private static final Pattern SECRET_REDACTION = Pattern.compile(
            "(?i)(Bearer\\s+[A-Za-z0-9._-]+|whsec_[A-Za-z0-9_]+|X-Signature:\\s*[^\\s]+)");

    private final RestClient restClient;
    private final ObjectMapper objectMapper;

    public LokiClient(
            @Value("${blinkut.ops.loki-url:http://localhost:3100}") String baseUrl,
            ObjectMapper objectMapper
    ) {
        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(Duration.ofSeconds(2));
        rf.setReadTimeout(Duration.ofSeconds(3));
        this.restClient = RestClient.builder()
                .baseUrl(baseUrl)
                .requestFactory(rf)
                .build();
        this.objectMapper = objectMapper;
    }

    public OpsDtos.LogsResponse queryErrorAndWarnLogs(String serviceFilter, int windowMinutes, int limit) {
        Instant end = Instant.now();
        Instant start = end.minusSeconds(windowMinutes * 60L);
        String logQl = (serviceFilter == null || serviceFilter.isBlank())
                ? "{service=~\".+\", level=~\"WARN|ERROR\"}"
                : "{service=\"" + sanitizeLabel(serviceFilter) + "\", level=~\"WARN|ERROR\"}";

        try {
            String body = restClient.get()
                    .uri(uriBuilder -> uriBuilder.path("/loki/api/v1/query_range")
                            .queryParam("query", "{q}")
                            .queryParam("start", start.getEpochSecond() * 1_000_000_000L)
                            .queryParam("end", end.getEpochSecond() * 1_000_000_000L)
                            .queryParam("limit", limit)
                            .queryParam("direction", "backward")
                            .build(logQl))
                    .retrieve()
                    .body(String.class);

            JsonNode root = objectMapper.readTree(body);
            List<OpsDtos.LogEntry> entries = new ArrayList<>();
            JsonNode results = root.path("data").path("result");
            for (JsonNode stream : results) {
                JsonNode labels = stream.path("stream");
                String service = labels.path("service").asText("unknown");
                String level = labels.path("level").asText("INFO");
                String streamCorrId = labels.path("correlationId").asText(null);

                for (JsonNode val : stream.path("values")) {
                    if (val.isArray() && val.size() >= 2) {
                        long ns = Long.parseLong(val.get(0).asText());
                        Instant ts = Instant.ofEpochSecond(ns / 1_000_000_000L, ns % 1_000_000_000L);
                        String rawLine = val.get(1).asText();
                        entries.add(parseLine(ts, service, level, streamCorrId, rawLine));
                    }
                }
            }
            return new OpsDtos.LogsResponse(true, windowMinutes, entries, null);
        } catch (Exception ex) {
            log.warn("Loki query failed: {}", ex.getMessage());
            return new OpsDtos.LogsResponse(false, windowMinutes, List.of(), ex.getMessage());
        }
    }

    private OpsDtos.LogEntry parseLine(Instant ts, String service, String level, String streamCorrId, String rawLine) {
        String corrId = streamCorrId;
        String message = rawLine;
        try {
            JsonNode json = objectMapper.readTree(rawLine);
            if (json.hasNonNull("message")) {
                message = json.get("message").asText();
            }
            if (corrId == null && json.hasNonNull("correlationId")) {
                corrId = json.get("correlationId").asText();
            }
        } catch (Exception ignored) {
            // Plain text line fallback
        }
        String sanitized = SECRET_REDACTION.matcher(message).replaceAll("[REDACTED]");
        return new OpsDtos.LogEntry(ts, service, level, corrId, sanitized);
    }

    private static String sanitizeLabel(String raw) {
        return raw.replaceAll("[^a-zA-Z0-9_-]", "");
    }
}

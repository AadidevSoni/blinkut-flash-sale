package com.blinkut.ops.service;

import com.blinkut.ops.api.OpsDtos;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * AI Ops Copilot grounded strictly in Prometheus metrics and Loki logs.
 * Uses an external LLM when LLM_API_KEY is configured; otherwise falls back
 * to a deterministic, evidence-backed analyzer.
 */
@Service
public class AiOpsService {

    private static final Logger log = LoggerFactory.getLogger(AiOpsService.class);

    private final OpsQueryService opsQueryService;
    private final ObjectMapper objectMapper;
    private final String llmApiKey;
    private final String llmApiUrl;
    private final String llmModel;
    private final RestClient llmClient;
    private final Counter askCounter;
    private final Counter fallbackCounter;

    public AiOpsService(
            OpsQueryService opsQueryService,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            @Value("${blinkut.ops.llm-api-key:}") String llmApiKey,
            @Value("${blinkut.ops.llm-api-url:https://api.openai.com/v1/chat/completions}") String llmApiUrl,
            @Value("${blinkut.ops.llm-model:gpt-4o-mini}") String llmModel
    ) {
        this.opsQueryService = opsQueryService;
        this.objectMapper = objectMapper;
        this.llmApiKey = llmApiKey == null ? "" : llmApiKey.trim();
        this.llmApiUrl = llmApiUrl;
        this.llmModel = llmModel;
        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(Duration.ofSeconds(3));
        rf.setReadTimeout(Duration.ofSeconds(10));
        this.llmClient = RestClient.builder().requestFactory(rf).build();
        this.askCounter = meterRegistry.counter("blinkut.ops.ai.requests");
        this.fallbackCounter = meterRegistry.counter("blinkut.ops.ai.deterministic_fallback");
    }

    public OpsDtos.AskResponse ask(String question, Integer requestedMinutes) {
        askCounter.increment();
        int windowMinutes = opsQueryService.clampMinutes(requestedMinutes == null ? 15 : requestedMinutes);
        Instant windowEnd = Instant.now();
        Instant windowStart = windowEnd.minusSeconds(windowMinutes * 60L);

        OpsDtos.MetricsSnapshotResponse metrics = opsQueryService.metricsSnapshot(windowMinutes);
        OpsDtos.LogsResponse logs = opsQueryService.logsSummary(null, windowMinutes, 50);

        List<String> observations = new ArrayList<>();
        List<String> hypotheses = new ArrayList<>();
        Set<String> correlationIds = new LinkedHashSet<>();

        extractMetricObservations(metrics, observations, hypotheses);
        extractLogObservations(logs, observations, hypotheses, correlationIds);

        if (observations.isEmpty()) {
            observations.add("No Prometheus metric samples or Loki WARN/ERROR logs were returned in the last "
                    + windowMinutes + " minutes.");
            hypotheses.add("Insufficient telemetry data to diagnose an incident; verify Prometheus/Loki connectivity and traffic.");
        }

        String mode = "DETERMINISTIC_FALLBACK";
        String answer = buildDeterministicAnswer(question, observations, hypotheses, correlationIds);

        if (!llmApiKey.isBlank()) {
            try {
                String llmAnswer = summarizeWithLlm(question, observations, hypotheses, correlationIds);
                if (llmAnswer != null && !llmAnswer.isBlank()) {
                    mode = "LLM_ASSISTED";
                    answer = llmAnswer;
                }
            } catch (Exception ex) {
                log.warn("LLM summarization failed, using deterministic fallback: {}", ex.getMessage());
                fallbackCounter.increment();
            }
        } else {
            fallbackCounter.increment();
        }

        return new OpsDtos.AskResponse(
                question,
                mode,
                windowStart,
                windowEnd,
                observations,
                hypotheses,
                List.copyOf(correlationIds),
                answer
        );
    }

    private void extractMetricObservations(
            OpsDtos.MetricsSnapshotResponse snapshot,
            List<String> observations,
            List<String> hypotheses
    ) {
        for (OpsDtos.MetricSample sample : snapshot.metrics()) {
            if (!sample.available()) {
                observations.add("Metric '" + sample.name() + "' unavailable: " + sample.error());
                continue;
            }
            if (sample.values().isEmpty()) {
                continue;
            }
            sample.values().forEach((labels, val) -> {
                if (val > 0.0) {
                    observations.add(String.format("Metric %s{%s} = %.4f (at %s)",
                            sample.name(), labels, val, snapshot.capturedAt()));
                }
            });

            if ("http_5xx_rps".equals(sample.name()) && hasPositiveValue(sample)) {
                hypotheses.add("Elevated HTTP 5xx error rate observed in Prometheus; inspect matching service ERROR logs.");
            }
            if ("rate_limit_rejections".equals(sample.name()) && hasPositiveValue(sample)) {
                hypotheses.add("Gateway rate limiting is actively shedding requests (HTTP 429).");
            }
            if ("inventory_reservation_conflicts".equals(sample.name()) && hasPositiveValue(sample)) {
                hypotheses.add("High inventory contention or stock exhaustion (HTTP 409 conflicts) is occurring.");
            }
            if ("checkout_failed".equals(sample.name()) && hasPositiveValue(sample)) {
                hypotheses.add("Checkout orders are failing; check payment webhook failures, expired reservations, or compensation.");
            }
            if ("outbox_backlog".equals(sample.name()) && hasPositiveValue(sample)) {
                hypotheses.add("Unpublished outbox backlog > 0; Redpanda/Kafka publishing may be delayed or retrying.");
            }
            if ("notification_failures".equals(sample.name()) && hasPositiveValue(sample)) {
                hypotheses.add("Notification provider deliveries are failing after retries.");
            }
        }
    }

    private void extractLogObservations(
            OpsDtos.LogsResponse logs,
            List<String> observations,
            List<String> hypotheses,
            Set<String> correlationIds
    ) {
        if (!logs.available()) {
            observations.add("Loki logs unavailable: " + logs.error());
            return;
        }
        int shown = 0;
        for (OpsDtos.LogEntry entry : logs.entries()) {
            if (entry.correlationId() != null && !entry.correlationId().isBlank()) {
                correlationIds.add(entry.correlationId());
            }
            if (shown < 10) {
                observations.add(String.format("[%s] %s %s (correlationId=%s): %s",
                        entry.timestamp(), entry.service(), entry.level(), entry.correlationId(), entry.message()));
                shown++;
            }
        }
        if (logs.entries().size() > 10) {
            observations.add("...and " + (logs.entries().size() - 10) + " additional WARN/ERROR log entries in window.");
        }
        if (!logs.entries().isEmpty() && hypotheses.isEmpty()) {
            hypotheses.add("WARN/ERROR logs detected; correlate listed correlation_ids across services for root cause.");
        }
    }

    private String buildDeterministicAnswer(
            String question,
            List<String> observations,
            List<String> hypotheses,
            Set<String> correlationIds
    ) {
        StringBuilder sb = new StringBuilder();
        sb.append("Question: ").append(question).append("\n\n");
        sb.append("Observations (verified Prometheus & Loki evidence):\n");
        for (String obs : observations) {
            sb.append("- ").append(obs).append("\n");
        }
        sb.append("\nHypotheses:\n");
        if (hypotheses.isEmpty()) {
            sb.append("- No anomalous metrics or error patterns detected in the queried window.\n");
        } else {
            for (String h : hypotheses) {
                sb.append("- ").append(h).append("\n");
            }
        }
        if (!correlationIds.isEmpty()) {
            sb.append("\nRelevant Correlation IDs: ").append(String.join(", ", correlationIds));
        }
        return sb.toString().trim();
    }

    private String summarizeWithLlm(
            String question,
            List<String> observations,
            List<String> hypotheses,
            Set<String> correlationIds
    ) throws Exception {
        String prompt = """
                You are an SRE assistant. Answer the question strictly using the provided Observations and Hypotheses.
                Never invent metrics, timestamps, or correlation IDs. Distinguish Observations from Hypotheses.
                Question: %s
                Observations: %s
                Hypotheses: %s
                Correlation IDs: %s
                """.formatted(question, observations, hypotheses, correlationIds);

        Map<String, Object> body = Map.of(
                "model", llmModel,
                "temperature", 0.1,
                "messages", List.of(
                        Map.of("role", "user", "content", prompt)
                )
        );

        String response = llmClient.post()
                .uri(llmApiUrl)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + llmApiKey)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .retrieve()
                .body(String.class);

        JsonNode root = objectMapper.readTree(response);
        return root.path("choices").path(0).path("message").path("content").asText(null);
    }

    private boolean hasPositiveValue(OpsDtos.MetricSample sample) {
        return sample.values().values().stream().anyMatch(v -> v > 0.0);
    }
}

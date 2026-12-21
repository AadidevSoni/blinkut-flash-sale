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
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Bounded Prometheus HTTP API client executing fixed, parameterized PromQL templates.
 * Never fabricates metric values when Prometheus is unreachable or returns no data.
 */
@Component
public class PrometheusClient {

    private static final Logger log = LoggerFactory.getLogger(PrometheusClient.class);

    private final RestClient restClient;
    private final ObjectMapper objectMapper;

    public PrometheusClient(
            @Value("${blinkut.ops.prometheus-url:http://localhost:9090}") String baseUrl,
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

    public OpsDtos.MetricSample queryInstant(String metricName, String promQl) {
        try {
            String body = restClient.get()
                    .uri(uriBuilder -> uriBuilder.path("/api/v1/query")
                            .queryParam("query", "{q}")
                            .build(promQl))
                    .retrieve()
                    .body(String.class);

            JsonNode root = objectMapper.readTree(body);
            if (!"success".equals(root.path("status").asText())) {
                return new OpsDtos.MetricSample(metricName, false, Map.of(), "Prometheus status: " + root.path("status").asText());
            }

            Map<String, Double> values = new LinkedHashMap<>();
            JsonNode results = root.path("data").path("result");
            for (JsonNode item : results) {
                String labelKey = buildLabelKey(item.path("metric"));
                JsonNode valNode = item.path("value");
                if (valNode.isArray() && valNode.size() >= 2) {
                    String rawVal = valNode.get(1).asText();
                    if (!"NaN".equalsIgnoreCase(rawVal) && !"Inf".equalsIgnoreCase(rawVal)) {
                        values.put(labelKey, Double.parseDouble(rawVal));
                    }
                }
            }
            return new OpsDtos.MetricSample(metricName, true, values, null);
        } catch (Exception ex) {
            log.warn("Prometheus query failed metric={}: {}", metricName, ex.getMessage());
            return new OpsDtos.MetricSample(metricName, false, Map.of(), ex.getMessage());
        }
    }

    private String buildLabelKey(JsonNode metricNode) {
        if (metricNode == null || !metricNode.isObject() || metricNode.isEmpty()) {
            return "total";
        }
        StringBuilder sb = new StringBuilder();
        metricNode.fields().forEachRemaining(entry -> {
            if (!sb.isEmpty()) {
                sb.append(",");
            }
            sb.append(entry.getKey()).append("=").append(entry.getValue().asText());
        });
        return sb.toString();
    }
}

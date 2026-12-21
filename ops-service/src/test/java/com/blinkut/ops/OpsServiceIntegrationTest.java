package com.blinkut.ops;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "blinkut.auth.service-token=ops-test-secret",
        "blinkut.ops.llm-api-key="
})
@AutoConfigureMockMvc
class OpsServiceIntegrationTest {

    static HttpServer promMock;
    static HttpServer lokiMock;
    static volatile boolean simulateMonitorFailure = false;

    @BeforeAll
    static void startMockMonitors() throws Exception {
        promMock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        promMock.createContext("/api/v1/query", exchange -> {
            if (simulateMonitorFailure) {
                respond(exchange, 500, "{\"status\":\"error\"}");
                return;
            }
            String query = exchange.getRequestURI().getRawQuery();
            String json;
            if (query != null && query.contains("checkout_orders_failed")) {
                json = """
                        {"status":"success","data":{"resultType":"vector","result":[
                          {"metric":{"service":"checkout-service"},"value":[1700000000,"14.0"]}
                        ]}}
                        """;
            } else if (query != null && query.contains("query=up")) {
                json = """
                        {"status":"success","data":{"resultType":"vector","result":[
                          {"metric":{"job":"checkout-service"},"value":[1700000000,"1"]}
                        ]}}
                        """;
            } else {
                json = """
                        {"status":"success","data":{"resultType":"vector","result":[]}}
                        """;
            }
            respond(exchange, 200, json);
        });
        promMock.start();

        lokiMock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        lokiMock.createContext("/loki/api/v1/query_range", exchange -> {
            if (simulateMonitorFailure) {
                respond(exchange, 503, "{\"error\":\"loki down\"}");
                return;
            }
            String json = """
                    {
                      "status": "success",
                      "data": {
                        "resultType": "streams",
                        "result": [
                          {
                            "stream": {"service": "checkout-service", "level": "ERROR"},
                            "values": [
                              ["1700000000000000000", "{\\"message\\":\\"Payment confirmation failed Bearer secret_abc123\\",\\"correlationId\\":\\"corr-spike-99\\"}"]
                            ]
                          }
                        ]
                      }
                    }
                    """;
            respond(exchange, 200, json);
        });
        lokiMock.start();
    }

    @AfterAll
    static void stopMockMonitors() {
        if (promMock != null) promMock.stop(0);
        if (lokiMock != null) lokiMock.stop(0);
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("blinkut.ops.prometheus-url", () -> "http://127.0.0.1:" + promMock.getAddress().getPort());
        registry.add("blinkut.ops.loki-url", () -> "http://127.0.0.1:" + lokiMock.getAddress().getPort());
    }

    @Autowired
    private MockMvc mockMvc;

    @BeforeEach
    void resetFlag() {
        simulateMonitorFailure = false;
    }

    @Test
    void opsEndpointsRequireServiceAuth() throws Exception {
        mockMvc.perform(get("/ops/health-summary")).andExpect(status().isUnauthorized());
        mockMvc.perform(post("/ops/ask")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"question\":\"Why did checkout fail?\"}"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void healthSummaryAndMetricsReturnGroundedTelemetry() throws Exception {
        mockMvc.perform(get("/ops/health-summary")
                        .header(CorrelationConstants.SERVICE_AUTH_HEADER, "ops-test-secret"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.prometheus_available").value(true))
                .andExpect(jsonPath("$.loki_available").value(true))
                .andExpect(jsonPath("$.targets_up['job=checkout-service']").value(1.0));

        mockMvc.perform(get("/ops/metrics?minutes=5")
                        .header(CorrelationConstants.SERVICE_AUTH_HEADER, "ops-test-secret"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.metrics[?(@.name=='checkout_failed')].values['service=checkout-service']").value(hasItem(14.0)));
    }

    @Test
    void logsRedactsSensitiveTokensAndExtractsCorrelationIds() throws Exception {
        mockMvc.perform(get("/ops/logs?minutes=15&limit=10")
                        .header(CorrelationConstants.SERVICE_AUTH_HEADER, "ops-test-secret"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.available").value(true))
                .andExpect(jsonPath("$.entries[0].correlation_id").value("corr-spike-99"))
                .andExpect(jsonPath("$.entries[0].message").value(containsString("[REDACTED]")))
                .andExpect(jsonPath("$.entries[0].message").value(not(containsString("secret_abc123"))));
    }

    @Test
    void aiOpsUsesDeterministicFallbackWithEvidenceAndCorrelationIds() throws Exception {
        mockMvc.perform(post("/ops/ask")
                        .header(CorrelationConstants.SERVICE_AUTH_HEADER, "ops-test-secret")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"question\":\"Why are checkout failures increasing?\",\"minutes\":15}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mode").value("DETERMINISTIC_FALLBACK"))
                .andExpect(jsonPath("$.correlation_ids[0]").value("corr-spike-99"))
                .andExpect(jsonPath("$.observations").isNotEmpty())
                .andExpect(jsonPath("$.hypotheses").isNotEmpty())
                .andExpect(jsonPath("$.answer").value(containsString("Observations")));
    }

    @Test
    void handlesMonitoringOutagesGracefullyWithoutFabricatingValues() throws Exception {
        simulateMonitorFailure = true;

        mockMvc.perform(get("/ops/health-summary")
                        .header(CorrelationConstants.SERVICE_AUTH_HEADER, "ops-test-secret"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.prometheus_available").value(false))
                .andExpect(jsonPath("$.loki_available").value(false));

        mockMvc.perform(post("/ops/ask")
                        .header(CorrelationConstants.SERVICE_AUTH_HEADER, "ops-test-secret")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"question\":\"Status?\",\"minutes\":10}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mode").value("DETERMINISTIC_FALLBACK"))
                .andExpect(jsonPath("$.answer").value(containsString("unavailable")));
    }

    private static void respond(com.sun.net.httpserver.HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}

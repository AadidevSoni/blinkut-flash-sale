package com.blinkut.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;

import java.net.ServerSocket;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "blinkut.gateway.rate-limit.catalog.fail-open=true",
                "spring.cloud.gateway.httpclient.connect-timeout=500"
        }
)
class GatewayDownstreamFailureTest {

    @SuppressWarnings("resource")
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.2-alpine")
            .withExposedPorts(6379);

    static final int DEAD_PORT;

    static {
        REDIS.start();
        try (ServerSocket s = new ServerSocket(0)) {
            DEAD_PORT = s.getLocalPort();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.password", () -> "");
        registry.add("CATALOG_SERVICE_URL", () -> "http://127.0.0.1:" + DEAD_PORT);
    }

    @Autowired
    private WebTestClient webTestClient;

    @Test
    void downstreamConnectionRefusedReturns503JsonError() {
        webTestClient.get()
                .uri("/api/stores/s1/products")
                .exchange()
                .expectStatus().isEqualTo(503)
                .expectBody()
                .jsonPath("$.error").isEqualTo("DOWNSTREAM_UNAVAILABLE");
    }
}

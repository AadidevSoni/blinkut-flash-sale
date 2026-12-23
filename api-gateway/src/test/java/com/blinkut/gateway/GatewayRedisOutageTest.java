package com.blinkut.gateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "blinkut.auth.jwt-secret=test-jwt-signing-secret-at-least-32-chars",
                "blinkut.auth.expected-issuer=blinkut-inventory",
                "blinkut.gateway.rate-limit.catalog.fail-open=true",
                "blinkut.gateway.rate-limit.reserve.fail-open=false",
                "spring.data.redis.timeout=200ms"
        }
)
class GatewayRedisOutageTest {

    private static final String JWT_SECRET = "test-jwt-signing-secret-at-least-32-chars";
    static HttpServer catalogMock;
    static int deadRedisPort;

    @BeforeAll
    static void setup() throws Exception {
        catalogMock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        catalogMock.createContext("/", exchange -> {
            byte[] bytes = "{\"store_id\":\"s1\",\"products\":[]}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        catalogMock.start();

        try (ServerSocket s = new ServerSocket(0)) {
            deadRedisPort = s.getLocalPort();
        }
    }

    @AfterAll
    static void teardown() {
        if (catalogMock != null) catalogMock.stop(0);
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", () -> "127.0.0.1");
        registry.add("spring.data.redis.port", () -> deadRedisPort);
        registry.add("spring.data.redis.password", () -> "");
        registry.add("CATALOG_SERVICE_URL", () -> "http://127.0.0.1:" + catalogMock.getAddress().getPort());
    }

    @Autowired
    private WebTestClient webTestClient;

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void redisOutageFailsOpenForCatalogAndFailsClosedForReserve() throws Exception {
        webTestClient.get()
                .uri("/api/stores/s1/products")
                .exchange()
                .expectStatus().isOk();

        String token = mintJwt("user-redis-down", "blinkut-inventory", Instant.now().plusSeconds(600).getEpochSecond());
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(503)
                .expectHeader().exists(HttpHeaders.RETRY_AFTER)
                .expectBody()
                .jsonPath("$.error").isEqualTo("RATE_LIMITER_UNAVAILABLE");
    }

    @Test
    void waitingRoomFailsClosedWhenRedisIsUnavailable() throws Exception {
        String token = mintJwt("user-wr-redis-down", "blinkut-inventory", Instant.now().plusSeconds(600).getEpochSecond());
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(503)
                .expectHeader().exists(HttpHeaders.RETRY_AFTER);
    }

    private String mintJwt(String sub, String iss, long exp) throws Exception {
        Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
        String header = enc.encodeToString(mapper.writeValueAsBytes(Map.of("alg", "HS256", "typ", "JWT")));
        String payload = enc.encodeToString(mapper.writeValueAsBytes(Map.of(
                "sub", sub, "iss", iss, "iat", Instant.now().getEpochSecond(), "exp", exp)));
        String signingInput = header + "." + payload;
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(JWT_SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        String sig = enc.encodeToString(mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8)));
        return signingInput + "." + sig;
    }
}

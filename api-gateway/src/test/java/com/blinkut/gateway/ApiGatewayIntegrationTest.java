package com.blinkut.gateway;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.containers.GenericContainer;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "blinkut.auth.jwt-secret=test-jwt-signing-secret-at-least-32-chars",
                "blinkut.auth.expected-issuer=blinkut-inventory",
                "blinkut.gateway.max-request-bytes=512",
                "blinkut.gateway.rate-limit.catalog.limit=50",
                "blinkut.gateway.rate-limit.catalog.window-seconds=10",
                "blinkut.gateway.rate-limit.catalog.fail-open=true",
                "blinkut.gateway.rate-limit.reserve.limit=2",
                "blinkut.gateway.rate-limit.reserve.window-seconds=10",
                "blinkut.gateway.rate-limit.reserve.fail-open=false",
                "blinkut.gateway.rate-limit.checkout.limit=5",
                "blinkut.gateway.rate-limit.checkout.window-seconds=10",
                "blinkut.gateway.rate-limit.checkout.fail-open=false",
                "spring.cloud.gateway.httpclient.connect-timeout=500",
                "spring.cloud.gateway.httpclient.response-timeout=500ms"
        }
)
class ApiGatewayIntegrationTest {

    private static final String JWT_SECRET = "test-jwt-signing-secret-at-least-32-chars";

    @SuppressWarnings("resource")
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.2-alpine")
            .withExposedPorts(6379);

    static HttpServer catalogMock;
    static HttpServer inventoryMock;
    static HttpServer checkoutMock;
    static int deadPort;

    static final AtomicReference<String> lastPathAndQuery = new AtomicReference<>();
    static final AtomicReference<String> lastBody = new AtomicReference<>();
    static final AtomicReference<String> lastUserIdHeader = new AtomicReference<>();
    static final AtomicReference<String> lastServiceAuthHeader = new AtomicReference<>();
    static final AtomicReference<String> lastCorrelationHeader = new AtomicReference<>();
    static final AtomicInteger postCallCount = new AtomicInteger();
    static volatile boolean simulateSlowDownstream = false;

    @BeforeAll
    static void startInfraAndMocks() throws Exception {
        REDIS.start();

        catalogMock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        catalogMock.createContext("/", exchange -> {
            recordRequest(exchange);
            respond(exchange, 200, "{\"store_id\":\"s1\",\"products\":[]}");
        });
        catalogMock.start();

        inventoryMock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        inventoryMock.createContext("/", exchange -> {
            recordRequest(exchange);
            postCallCount.incrementAndGet();
            if (simulateSlowDownstream) {
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ignored) {
                }
            }
            respond(exchange, 200, "{\"reservation_id\":\"res-123\"}");
        });
        inventoryMock.start();

        checkoutMock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        checkoutMock.createContext("/", exchange -> {
            recordRequest(exchange);
            postCallCount.incrementAndGet();
            respond(exchange, 200, "{\"order_id\":\"ord-123\",\"status\":\"PAYMENT_PENDING\"}");
        });
        checkoutMock.start();

        try (ServerSocket socket = new ServerSocket(0)) {
            deadPort = socket.getLocalPort();
        }
    }

    @AfterAll
    static void stopMocks() {
        if (catalogMock != null) catalogMock.stop(0);
        if (inventoryMock != null) inventoryMock.stop(0);
        if (checkoutMock != null) checkoutMock.stop(0);
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.password", () -> "");
        registry.add("CATALOG_SERVICE_URL", () -> "http://127.0.0.1:" + catalogMock.getAddress().getPort());
        registry.add("INVENTORY_SERVICE_URL", () -> "http://127.0.0.1:" + inventoryMock.getAddress().getPort());
        registry.add("CHECKOUT_SERVICE_URL", () -> "http://127.0.0.1:" + checkoutMock.getAddress().getPort());
    }

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private ReactiveStringRedisTemplate redisTemplate;

    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void resetState() {
        simulateSlowDownstream = false;
        postCallCount.set(0);
        lastPathAndQuery.set(null);
        lastBody.set(null);
        lastUserIdHeader.set(null);
        lastServiceAuthHeader.set(null);
        lastCorrelationHeader.set(null);
        redisTemplate.keys("rl:*").flatMap(redisTemplate::delete).blockLast();
    }

    @Test
    void routesCatalogWithQueryParamsAndGeneratesCorrelationId() {
        webTestClient.get()
                .uri("/api/stores/store-1/products?q=shoe&in_stock=true&page=1&size=10")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().exists(CorrelationConstants.CORRELATION_ID_HEADER);

        assertEquals("/api/stores/store-1/products?q=shoe&in_stock=true&page=1&size=10", lastPathAndQuery.get());
        assertNotNull(lastCorrelationHeader.get());
    }

    @Test
    void acceptsValidEvaluatorJwtStripsSpoofedHeadersAndPropagatesVerifiedSubject() {
        String token = mintJwt("eval-user-7", "blinkut-inventory", Instant.now().plusSeconds(600).getEpochSecond());

        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header("X-User-Id", "spoofed-admin")
                .header(CorrelationConstants.SERVICE_AUTH_HEADER, "spoofed-secret")
                .header(CorrelationConstants.CORRELATION_ID_HEADER, "corr-eval-1")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"qty\":1}")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(CorrelationConstants.CORRELATION_ID_HEADER, "corr-eval-1")
                .expectBody()
                .jsonPath("$.reservation_id").isEqualTo("res-123");

        assertEquals("eval-user-7", lastUserIdHeader.get());
        assertNull(lastServiceAuthHeader.get(), "Client-supplied X-Service-Auth must be stripped");
        assertEquals("corr-eval-1", lastCorrelationHeader.get());
    }

    @Test
    void rejectsMissingInvalidAndExpiredJwtOnProtectedRoutes() {
        // Missing JWT
        webTestClient.post()
                .uri("/api/cart/reserve")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"qty\":1}")
                .exchange()
                .expectStatus().isUnauthorized();

        // Invalid signature
        String badToken = mintJwt("u1", "blinkut-inventory", Instant.now().plusSeconds(600).getEpochSecond()) + "tamper";
        webTestClient.post()
                .uri("/api/checkout")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + badToken)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"reservation_id\":\"r1\"}")
                .exchange()
                .expectStatus().isUnauthorized();

        // Expired JWT
        String expiredToken = mintJwt("u1", "blinkut-inventory", Instant.now().minusSeconds(30).getEpochSecond());
        webTestClient.get()
                .uri("/api/orders/ord-1")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + expiredToken)
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void routesPaymentWebhookWithoutJwtAndPreservesExactRawBody() {
        String exactRawBody = "{\"event_id\":\"evt-1\",\"order_id\":\"ord-1\",  \"status\":\"SUCCEEDED\"}";

        webTestClient.post()
                .uri("/api/payments/webhook")
                .header("X-Signature", "t=1700000000,v1=abc")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(exactRawBody)
                .exchange()
                .expectStatus().isOk();

        assertEquals("/api/payments/webhook", lastPathAndQuery.get());
        assertEquals(exactRawBody, lastBody.get());
    }

    @Test
    void routesEvalSetupToInventory() {
        webTestClient.post()
                .uri("/api/eval/setup")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"stock\":10,\"users\":2}")
                .exchange()
                .expectStatus().isOk();

        assertEquals("/api/eval/setup", lastPathAndQuery.get());
    }

    @Test
    void internalAndDownstreamActuatorRoutesAreNotPubliclyExposed() {
        webTestClient.get().uri("/internal/inventory/s1/p1").exchange().expectStatus().isNotFound();
        webTestClient.post().uri("/internal/catalog/replay").exchange().expectStatus().isNotFound();
        webTestClient.get().uri("/api/stores/s1/actuator/health").exchange().expectStatus().isNotFound();
    }

    @Test
    void rateLimitingReturns429WithRetryAfterAndIsolatesUsers() {
        String userA = mintJwt("user-a", "blinkut-inventory", Instant.now().plusSeconds(600).getEpochSecond());
        String userB = mintJwt("user-b", "blinkut-inventory", Instant.now().plusSeconds(600).getEpochSecond());

        // Reserve limit is 2 per 10s
        for (int i = 0; i < 2; i++) {
            webTestClient.post()
                    .uri("/api/cart/reserve")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + userA)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"qty\":1}")
                    .exchange()
                    .expectStatus().isOk();
        }

        // 3rd request for userA -> 429 with Retry-After
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + userA)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().exists(HttpHeaders.RETRY_AFTER)
                .expectBody()
                .jsonPath("$.error").isEqualTo("RATE_LIMIT_EXCEEDED");

        // userB has independent quota -> 200 OK
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + userB)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"qty\":1}")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void rejectsOversizedRequestBodyWith413() {
        String token = mintJwt("user-size", "blinkut-inventory", Instant.now().plusSeconds(600).getEpochSecond());
        String hugePayload = "{\"data\":\"" + "x".repeat(600) + "\"}";

        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(hugePayload)
                .exchange()
                .expectStatus().isEqualTo(413)
                .expectBody()
                .jsonPath("$.error").isEqualTo("PAYLOAD_TOO_LARGE");
    }

    @Test
    void downstreamTimeoutReturns504WithoutRetryingNonIdempotentPost() {
        simulateSlowDownstream = true;
        String token = mintJwt("user-timeout", "blinkut-inventory", Instant.now().plusSeconds(600).getEpochSecond());

        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"p1\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(504)
                .expectBody()
                .jsonPath("$.error").isEqualTo("DOWNSTREAM_TIMEOUT");

        assertEquals(1, postCallCount.get(), "Non-idempotent POST must never be retried automatically");
    }

    private String mintJwt(String sub, String iss, long exp) {
        try {
            Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
            String header = enc.encodeToString(
                    mapper.writeValueAsBytes(Map.of("alg", "HS256", "typ", "JWT")));
            String payload = enc.encodeToString(
                    mapper.writeValueAsBytes(Map.of(
                            "sub", sub,
                            "iss", iss,
                            "iat", Instant.now().getEpochSecond(),
                            "exp", exp
                    )));
            String signingInput = header + "." + payload;
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(JWT_SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            String sig = enc.encodeToString(mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8)));
            return signingInput + "." + sig;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void recordRequest(com.sun.net.httpserver.HttpExchange exchange) throws IOException {
        String uri = exchange.getRequestURI().getRawPath();
        String query = exchange.getRequestURI().getRawQuery();
        lastPathAndQuery.set(query == null ? uri : uri + "?" + query);
        lastBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
        lastUserIdHeader.set(exchange.getRequestHeaders().getFirst("X-User-Id"));
        lastServiceAuthHeader.set(exchange.getRequestHeaders().getFirst(CorrelationConstants.SERVICE_AUTH_HEADER));
        lastCorrelationHeader.set(exchange.getRequestHeaders().getFirst(CorrelationConstants.CORRELATION_ID_HEADER));
    }

    private static void respond(com.sun.net.httpserver.HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}

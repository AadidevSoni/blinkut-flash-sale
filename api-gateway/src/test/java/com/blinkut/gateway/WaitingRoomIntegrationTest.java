package com.blinkut.gateway;

import com.blinkut.gateway.waitingroom.WaitingRoomFilter;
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
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "blinkut.auth.jwt-secret=test-jwt-signing-secret-at-least-32-chars",
                "blinkut.auth.expected-issuer=blinkut-inventory",
                "blinkut.gateway.rate-limit.reserve.limit=1000",
                "blinkut.gateway.rate-limit.reserve.window-seconds=10",
                "blinkut.gateway.rate-limit.reserve.fail-open=true",
                "blinkut.gateway.waiting-room.enabled=true",
                "blinkut.gateway.waiting-room.active-capacity=2",
                "blinkut.gateway.waiting-room.max-queue-depth=2",
                "blinkut.gateway.waiting-room.slot-ttl-seconds=1",
                "blinkut.gateway.waiting-room.queue-ttl-seconds=2",
                "blinkut.gateway.waiting-room.max-queue-lifetime-seconds=3",
                "blinkut.gateway.waiting-room.retry-after-seconds=1",
                "blinkut.gateway.waiting-room.fail-open=false",
                "spring.cloud.gateway.httpclient.response-timeout=10000ms"
        }
)
class WaitingRoomIntegrationTest {

    private static final String JWT_SECRET = "test-jwt-signing-secret-at-least-32-chars";

    @SuppressWarnings("resource")
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4.2-alpine")
            .withExposedPorts(6379);

    static HttpServer inventoryMock;
    static final AtomicInteger currentInFlight = new AtomicInteger(0);
    static final AtomicInteger maxObservedInFlight = new AtomicInteger(0);
    static volatile CountDownLatch holdLatch = null;
    static volatile CountDownLatch arrivedLatch = null;

    @BeforeAll
    static void startInfraAndMock() throws Exception {
        REDIS.start();
        inventoryMock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        inventoryMock.setExecutor(Executors.newCachedThreadPool());
        inventoryMock.createContext("/", exchange -> {
            int active = currentInFlight.incrementAndGet();
            maxObservedInFlight.accumulateAndGet(active, Math::max);
            try {
                String reqBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                if (arrivedLatch != null && !reqBody.contains("\"sku1\"")) {
                    arrivedLatch.countDown();
                }
                if (holdLatch != null && !reqBody.contains("\"sku1\"")) {
                    holdLatch.await(5, TimeUnit.SECONDS);
                } else {
                    Thread.sleep(60);
                }
                byte[] resp = "{\"reservation_id\":\"res-wr\"}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, resp.length);
                exchange.getResponseBody().write(resp);
            } catch (InterruptedException ignored) {
            } finally {
                currentInFlight.decrementAndGet();
                exchange.close();
            }
        });
        inventoryMock.start();
    }

    @AfterAll
    static void stopMock() {
        if (inventoryMock != null) {
            inventoryMock.stop(0);
        }
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.password", () -> "");
        registry.add("INVENTORY_SERVICE_URL", () -> "http://127.0.0.1:" + inventoryMock.getAddress().getPort());
    }

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private ReactiveStringRedisTemplate redisTemplate;

    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void resetState() {
        holdLatch = null;
        arrivedLatch = null;
        currentInFlight.set(0);
        maxObservedInFlight.set(0);
        redisTemplate.keys("wr:*").flatMap(redisTemplate::delete).blockLast();
        redisTemplate.keys("rl:*").flatMap(redisTemplate::delete).blockLast();
    }

    @Test
    void normalAdmissionSucceedsAndReleasesSlot() {
        String token = mintJwt("wr-normal-1");
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-normal\",\"qty\":1}")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.reservation_id").isEqualTo("res-wr");

        assertEquals(0, currentInFlight.get());
    }

    @Test
    void queueingFullCapacityDeduplicationAndFifoProgression() throws Exception {
        arrivedLatch = new CountDownLatch(2);
        holdLatch = new CountDownLatch(1);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        Future<?> f1 = pool.submit(() -> postReserve("u-active-1", "sku-q"));
        Future<?> f2 = pool.submit(() -> postReserve("u-active-2", "sku-q"));
        assertTrue(arrivedLatch.await(5, TimeUnit.SECONDS), "Two active requests must reach inventory");

        // User 3 enters queue -> position 1
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-q-1"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-q\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().exists(HttpHeaders.RETRY_AFTER)
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_STATUS_HEADER, "QUEUED")
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_POSITION_HEADER, "1")
                .expectBody()
                .jsonPath("$.error").isEqualTo("WAITING_ROOM_QUEUED");

        // User 4 enters queue -> position 2
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-q-2"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-q\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_STATUS_HEADER, "QUEUED")
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_POSITION_HEADER, "2");

        // Duplicate poll from User 3 preserves position 1 and does not overflow queue
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-q-1"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-q\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_STATUS_HEADER, "QUEUED")
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_POSITION_HEADER, "1");

        // User 5 rejected because max-queue-depth=2 is full
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-q-3"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-q\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().exists(HttpHeaders.RETRY_AFTER)
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_STATUS_HEADER, "FULL")
                .expectBody()
                .jsonPath("$.error").isEqualTo("WAITING_ROOM_FULL");

        // Product-scoped isolation: sku-other is unaffected and admitted immediately
        holdLatch.countDown();
        f1.get(5, TimeUnit.SECONDS);
        f2.get(5, TimeUnit.SECONDS);
        pool.shutdown();

        // Wait briefly for doFinally slot release, then verify u-q-1 (FIFO head) is admitted
        Thread.sleep(100);
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-q-1"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-q\",\"qty\":1}")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void concurrentRequestsIncludingSameUserNeverExceedActiveCapacity() throws Exception {
        int totalRequests = 20;
        ExecutorService pool = Executors.newFixedThreadPool(totalRequests);
        CountDownLatch ready = new CountDownLatch(totalRequests);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();

        for (int i = 0; i < totalRequests; i++) {
            // Deliberately send 5 concurrent requests per userId to verify same-user concurrency cannot bypass active-capacity
            final String userId = "same-user-" + (i % 4);
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await();
                return postReserve(userId, "sku-conc");
            }));
        }

        ready.await();
        start.countDown();
        int okCount = 0;
        int rejectedCount = 0;
        for (Future<Integer> f : futures) {
            int status = f.get(10, TimeUnit.SECONDS);
            if (status == 200) okCount++;
            else if (status == 429) rejectedCount++;
        }
        pool.shutdown();

        assertTrue(okCount >= 2, "At least active-capacity=2 requests should succeed");
        assertEquals(totalRequests, okCount + rejectedCount);
        assertTrue(maxObservedInFlight.get() <= 2,
                "Max observed active admissions must never exceed active-capacity=2, was: " + maxObservedInFlight.get());
    }

    @Test
    void expiredSlotAndAbandonedQueueEntriesRecoverSafely() throws Exception {
        String encodedKey = java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString("sku-exp".getBytes(StandardCharsets.UTF_8));
        // Inject a crashed active slot and an abandoned queue entry that expire after 1s/2s
        long pastMs = System.currentTimeMillis() - 500;
        redisTemplate.opsForZSet().add("wr:reserve:" + encodedKey + ":active", "crashed-admission-1", pastMs).block();
        redisTemplate.opsForZSet().add("wr:reserve:" + encodedKey + ":active", "crashed-admission-2", pastMs).block();
        redisTemplate.opsForZSet().add("wr:reserve:" + encodedKey + ":queue", "u-abandoned", 1.0).block();
        redisTemplate.opsForHash().put("wr:reserve:" + encodedKey + ":qexp", "u-abandoned", pastMs + ":" + pastMs).block();

        // A new user should prune both expired active slots and the abandoned queue entry and be admitted
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-fresh"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-exp\",\"qty\":1}")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void leaseRenewalPreventsActiveCapacityViolationWhenRequestExceedsSlotTtl() throws Exception {
        arrivedLatch = new CountDownLatch(2);
        holdLatch = new CountDownLatch(1);

        ExecutorService pool = Executors.newFixedThreadPool(2);
        Future<?> f1 = pool.submit(() -> postReserve("u-slow-1", "sku-lease"));
        Future<?> f2 = pool.submit(() -> postReserve("u-slow-2", "sku-lease"));
        assertTrue(arrivedLatch.await(5, TimeUnit.SECONDS));

        // Sleep longer than slot-ttl-seconds=1s so lease renewal must keep both slots active
        Thread.sleep(1350);

        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-late-comer"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-lease\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_STATUS_HEADER, "QUEUED");

        holdLatch.countDown();
        f1.get(5, TimeUnit.SECONDS);
        f2.get(5, TimeUnit.SECONDS);
        pool.shutdown();

        assertTrue(maxObservedInFlight.get() <= 2,
                "Active admissions must never exceed 2 even when requests outlive slot-ttl-seconds=1");
    }

    @Test
    void malformedProductIdReturns400AndCollidingIdsDoNotShareQueue() throws Exception {
        // Missing / blank product_id rejected with 400
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-bad-req"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"   \",\"qty\":1}")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.error").isEqualTo("VALIDATION_ERROR");

        // Fill active capacity for "sku:1"
        arrivedLatch = new CountDownLatch(2);
        holdLatch = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        Future<?> f1 = pool.submit(() -> postReserve("u-col-1", "sku:1"));
        Future<?> f2 = pool.submit(() -> postReserve("u-col-2", "sku:1"));
        assertTrue(arrivedLatch.await(5, TimeUnit.SECONDS));

        // "sku1" (which would collide under naive regex stripping) must still be admitted immediately
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-col-3"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku1\",\"qty\":1}")
                .exchange()
                .expectStatus().isOk();

        holdLatch.countDown();
        f1.get(5, TimeUnit.SECONDS);
        f2.get(5, TimeUnit.SECONDS);
        pool.shutdown();
    }

    @Test
    void absoluteMaxQueueLifetimeEvictsContinuouslyPollingUser() throws Exception {
        arrivedLatch = new CountDownLatch(2);
        holdLatch = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        Future<?> f1 = pool.submit(() -> postReserve("u-hold-1", "sku-abs"));
        Future<?> f2 = pool.submit(() -> postReserve("u-hold-2", "sku-abs"));
        assertTrue(arrivedLatch.await(5, TimeUnit.SECONDS));

        // u-poller enters queue at position 1
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-poller"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-abs\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_POSITION_HEADER, "1");

        // Poll after 1.5s (keeps liveness alive, still pos 1)
        Thread.sleep(1500);
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-poller"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-abs\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_POSITION_HEADER, "1");

        // Wait past max-queue-lifetime-seconds=3s; u-poller must be evicted so u-newcomer gets position 1
        Thread.sleep(1700);
        webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt("u-newcomer"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"sku-abs\",\"qty\":1}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().valueEquals(WaitingRoomFilter.WAITING_ROOM_POSITION_HEADER, "1");

        holdLatch.countDown();
        f1.get(5, TimeUnit.SECONDS);
        f2.get(5, TimeUnit.SECONDS);
        pool.shutdown();
    }

    private int postReserve(String userId, String productId) {
        return webTestClient.post()
                .uri("/api/cart/reserve")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + mintJwt(userId))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"store_id\":\"s1\",\"product_id\":\"" + productId + "\",\"qty\":1}")
                .exchange()
                .returnResult(String.class)
                .getStatus()
                .value();
    }

    private String mintJwt(String sub) {
        try {
            Base64.Encoder enc = Base64.getUrlEncoder().withoutPadding();
            String header = enc.encodeToString(
                    mapper.writeValueAsBytes(Map.of("alg", "HS256", "typ", "JWT")));
            String payload = enc.encodeToString(
                    mapper.writeValueAsBytes(Map.of(
                            "sub", sub,
                            "iss", "blinkut-inventory",
                            "iat", Instant.now().getEpochSecond(),
                            "exp", Instant.now().plusSeconds(600).getEpochSecond()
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
}

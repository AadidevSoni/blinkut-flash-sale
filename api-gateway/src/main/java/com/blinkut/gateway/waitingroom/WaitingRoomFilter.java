package com.blinkut.gateway.waitingroom;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.http.ApiErrorResponse;
import com.blinkut.gateway.security.JwtAuthenticationFilter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Product-scoped, Redis-backed waiting-room and admission-control filter for
 * POST /api/cart/reserve.
 *
 * - Active slots use unique per-request admission IDs with reactive lease renewal
 *   while in-flight, and exact admissionId release on completion.
 * - Product keys use collision-free Base64URL encoding after strict JSON validation.
 * - Queue entries deduplicate by user identity, use a monotonic Redis sequence for
 *   deterministic FIFO ordering, and enforce both liveness TTL and absolute max lifetime.
 */
@Component
public class WaitingRoomFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(WaitingRoomFilter.class);
    private static final Base64.Encoder B64_URL = Base64.getUrlEncoder().withoutPadding();
    private static final int MAX_TRACKED_PRODUCTS = 1000;

    public static final String WAITING_ROOM_STATUS_HEADER = "X-Waiting-Room-Status";
    public static final String WAITING_ROOM_POSITION_HEADER = "X-Waiting-Room-Position";

    // Returns [decisionCode (1=ADMIT, 2=QUEUED, 3=FULL), position1Based, activeCount, queueDepth]
    @SuppressWarnings("rawtypes")
    private static final DefaultRedisScript<List> ADMIT_OR_QUEUE_SCRIPT = new DefaultRedisScript<>(
            """
            local activeKey = KEYS[1]
            local queueKey  = KEYS[2]
            local qExpKey   = KEYS[3]
            local seqKey    = KEYS[4]

            local nowMs         = tonumber(ARGV[1])
            local activeExpMs   = tonumber(ARGV[2])
            local livenessExpMs = tonumber(ARGV[3])
            local absExpMs      = tonumber(ARGV[4])
            local activeCap     = tonumber(ARGV[5])
            local maxQueueDepth = tonumber(ARGV[6])
            local userId        = ARGV[7]
            local admissionId   = ARGV[8]
            local keyTtlSec     = tonumber(ARGV[9])

            -- 1. Prune expired active slots
            redis.call('ZREMRANGEBYSCORE', activeKey, '-inf', nowMs)

            -- 2. Prune expired/abandoned or max-lifetime-exceeded queue entries
            local queuedUsers = redis.call('ZRANGE', queueKey, 0, -1)
            for _, u in ipairs(queuedUsers) do
              local rawExp = redis.call('HGET', qExpKey, u)
              local expired = true
              if rawExp then
                local sep = string.find(rawExp, ':', 1, true)
                if sep then
                  local uAbs = tonumber(string.sub(rawExp, 1, sep - 1))
                  local uLiv = tonumber(string.sub(rawExp, sep + 1))
                  if uAbs and uLiv and uAbs > nowMs and uLiv > nowMs then
                    expired = false
                  end
                end
              end
              if expired then
                redis.call('ZREM', queueKey, u)
                redis.call('HDEL', qExpKey, u)
              end
            end

            local activeCount = redis.call('ZCARD', activeKey)
            local queueDepth  = redis.call('ZCARD', queueKey)
            local rank        = redis.call('ZRANK', queueKey, userId)
            local availSlots  = activeCap - activeCount

            local function touchTtls()
              redis.call('EXPIRE', activeKey, keyTtlSec)
              redis.call('EXPIRE', queueKey, keyTtlSec)
              redis.call('EXPIRE', qExpKey, keyTtlSec)
              redis.call('EXPIRE', seqKey, keyTtlSec)
            end

            local function refreshLiveness(u)
              local rawExp = redis.call('HGET', qExpKey, u)
              local preservedAbs = absExpMs
              if rawExp then
                local sep = string.find(rawExp, ':', 1, true)
                if sep then
                  local parsed = tonumber(string.sub(rawExp, 1, sep - 1))
                  if parsed then
                    preservedAbs = parsed
                  end
                end
              end
              redis.call('HSET', qExpKey, u, tostring(preservedAbs) .. ':' .. tostring(livenessExpMs))
            end

            if availSlots > 0 then
              if rank ~= false then
                if rank < availSlots then
                  redis.call('ZREM', queueKey, userId)
                  redis.call('HDEL', qExpKey, userId)
                  redis.call('ZADD', activeKey, activeExpMs, admissionId)
                  touchTtls()
                  return {1, 0, activeCount + 1, queueDepth - 1}
                else
                  refreshLiveness(userId)
                  touchTtls()
                  return {2, rank + 1, activeCount, queueDepth}
                end
              else
                if queueDepth == 0 then
                  redis.call('ZADD', activeKey, activeExpMs, admissionId)
                  touchTtls()
                  return {1, 0, activeCount + 1, 0}
                elseif queueDepth < maxQueueDepth then
                  local seq = redis.call('INCR', seqKey)
                  redis.call('ZADD', queueKey, seq, userId)
                  redis.call('HSET', qExpKey, userId, tostring(absExpMs) .. ':' .. tostring(livenessExpMs))
                  touchTtls()
                  return {2, queueDepth + 1, activeCount, queueDepth + 1}
                else
                  touchTtls()
                  return {3, queueDepth, activeCount, queueDepth}
                end
              end
            else
              if rank ~= false then
                refreshLiveness(userId)
                touchTtls()
                return {2, rank + 1, activeCount, queueDepth}
              elseif queueDepth < maxQueueDepth then
                local seq = redis.call('INCR', seqKey)
                redis.call('ZADD', queueKey, seq, userId)
                redis.call('HSET', qExpKey, userId, tostring(absExpMs) .. ':' .. tostring(livenessExpMs))
                touchTtls()
                return {2, queueDepth + 1, activeCount, queueDepth + 1}
              else
                touchTtls()
                return {3, queueDepth, activeCount, queueDepth}
              end
            end
            """,
            List.class
    );

    private static final DefaultRedisScript<Long> RENEW_SLOT_SCRIPT = new DefaultRedisScript<>(
            """
            return redis.call('ZADD', KEYS[1], 'XX', tonumber(ARGV[1]), ARGV[2])
            """,
            Long.class
    );

    private static final DefaultRedisScript<Long> RELEASE_SLOT_SCRIPT = new DefaultRedisScript<>(
            """
            return redis.call('ZREM', KEYS[1], ARGV[1])
            """,
            Long.class
    );

    private static final class ProductCounts {
        final AtomicLong active = new AtomicLong(0);
        final AtomicLong depth = new AtomicLong(0);
    }

    private final ReactiveStringRedisTemplate redis;
    private final WaitingRoomProperties properties;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final ConcurrentHashMap<String, ProductCounts> productCounts = new ConcurrentHashMap<>();

    public WaitingRoomFilter(
            ReactiveStringRedisTemplate redis,
            WaitingRoomProperties properties,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry
    ) {
        this.redis = redis;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;

        Gauge.builder("blinkut.gateway.waitingroom.depth", this, WaitingRoomFilter::totalObservedDepth)
                .register(meterRegistry);
        Gauge.builder("blinkut.gateway.waitingroom.active", this, WaitingRoomFilter::totalObservedActive)
                .register(meterRegistry);
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 25;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (!properties.isEnabled()) {
            return chain.filter(exchange);
        }
        String path = exchange.getRequest().getURI().getPath();
        if (!"/api/cart/reserve".equals(path) || exchange.getRequest().getMethod() != HttpMethod.POST) {
            return chain.filter(exchange);
        }

        return DataBufferUtils.join(exchange.getRequest().getBody())
                .map(dataBuffer -> {
                    byte[] bytes = new byte[dataBuffer.readableByteCount()];
                    dataBuffer.read(bytes);
                    DataBufferUtils.release(dataBuffer);
                    return bytes;
                })
                .defaultIfEmpty(new byte[0])
                .flatMap(bodyBytes -> {
                    String productKey = validateAndEncodeProductId(bodyBytes);
                    if (productKey == null) {
                        return writeError(
                                exchange,
                                HttpStatus.BAD_REQUEST,
                                "VALIDATION_ERROR",
                                "Request body must be valid JSON with a non-blank string product_id"
                        );
                    }

                    String userId = resolveUserIdentity(exchange);
                    String admissionId = UUID.randomUUID().toString();

                    ServerHttpRequest decoratedRequest = new ServerHttpRequestDecorator(exchange.getRequest()) {
                        @Override
                        public HttpHeaders getHeaders() {
                            HttpHeaders headers = new HttpHeaders();
                            headers.putAll(super.getHeaders());
                            headers.remove(HttpHeaders.TRANSFER_ENCODING);
                            headers.setContentLength(bodyBytes.length);
                            return headers;
                        }

                        @Override
                        public Flux<DataBuffer> getBody() {
                            return Flux.defer(() -> Flux.just(exchange.getResponse().bufferFactory().wrap(bodyBytes)));
                        }
                    };
                    ServerWebExchange mutatedExchange = exchange.mutate().request(decoratedRequest).build();

                    return evaluateAdmission(mutatedExchange, chain, productKey, userId, admissionId);
                });
    }

    private Mono<Void> evaluateAdmission(
            ServerWebExchange exchange,
            GatewayFilterChain chain,
            String productKey,
            String userId,
            String admissionId
    ) {
        long nowMs = System.currentTimeMillis();
        long slotTtlMs = Math.max(1000L, properties.getSlotTtlSeconds() * 1000L);
        long activeExpMs = nowMs + slotTtlMs;
        long livenessExpMs = nowMs + Math.max(1000L, properties.getQueueTtlSeconds() * 1000L);
        long absExpMs = nowMs + Math.max(1000L, properties.getMaxQueueLifetimeSeconds() * 1000L);
        long keyTtlSec = Math.max(properties.getSlotTtlSeconds(), properties.getMaxQueueLifetimeSeconds()) * 2L;

        String activeKey = "wr:reserve:" + productKey + ":active";
        String queueKey = "wr:reserve:" + productKey + ":queue";
        String qExpKey = "wr:reserve:" + productKey + ":qexp";
        String seqKey = "wr:reserve:" + productKey + ":seq";

        List<String> keys = List.of(activeKey, queueKey, qExpKey, seqKey);
        List<String> args = List.of(
                String.valueOf(nowMs),
                String.valueOf(activeExpMs),
                String.valueOf(livenessExpMs),
                String.valueOf(absExpMs),
                String.valueOf(properties.getActiveCapacity()),
                String.valueOf(properties.getMaxQueueDepth()),
                userId,
                admissionId,
                String.valueOf(keyTtlSec)
        );

        return redis.execute(ADMIT_OR_QUEUE_SCRIPT, keys, args)
                .next()
                .map(result -> {
                    long code = ((Number) result.get(0)).longValue();
                    long position = ((Number) result.get(1)).longValue();
                    long activeCount = ((Number) result.get(2)).longValue();
                    long queueDepth = ((Number) result.get(3)).longValue();
                    recordCounts(productKey, activeCount, queueDepth);
                    return new AdmissionResult(code, position);
                })
                .onErrorResume(ex -> {
                    meterRegistry.counter("blinkut.gateway.waitingroom.rejected", "reason", "redis_error").increment();
                    log.warn("Redis waiting-room error failOpen={}: {}", properties.isFailOpen(), ex.getMessage());
                    return Mono.just(new AdmissionResult(properties.isFailOpen() ? 1L : 4L, 0L));
                })
                .flatMap(decision -> {
                    if (decision.code() == 1L) {
                        meterRegistry.counter("blinkut.gateway.waitingroom.admitted", "product", productKey).increment();
                        Disposable leaseRenewer = startLeaseRenewer(activeKey, admissionId, slotTtlMs);
                        return chain.filter(exchange)
                                .doFinally(signal -> {
                                    leaseRenewer.dispose();
                                    releaseSlot(activeKey, admissionId, productKey);
                                });
                    } else if (decision.code() == 2L) {
                        meterRegistry.counter("blinkut.gateway.waitingroom.rejected", "reason", "queued").increment();
                        return writeWaitingRoomResponse(
                                exchange,
                                HttpStatus.TOO_MANY_REQUESTS,
                                "WAITING_ROOM_QUEUED",
                                "Request queued in flash-sale waiting room at position " + decision.position(),
                                "QUEUED",
                                decision.position()
                        );
                    } else if (decision.code() == 3L) {
                        meterRegistry.counter("blinkut.gateway.waitingroom.rejected", "reason", "full").increment();
                        return writeWaitingRoomResponse(
                                exchange,
                                HttpStatus.TOO_MANY_REQUESTS,
                                "WAITING_ROOM_FULL",
                                "Flash-sale waiting room is at maximum capacity",
                                "FULL",
                                null
                        );
                    } else {
                        return writeWaitingRoomResponse(
                                exchange,
                                HttpStatus.SERVICE_UNAVAILABLE,
                                "WAITING_ROOM_UNAVAILABLE",
                                "Waiting room unavailable; reservation traffic temporarily shed",
                                "UNAVAILABLE",
                                null
                        );
                    }
                });
    }

    private Disposable startLeaseRenewer(String activeKey, String admissionId, long slotTtlMs) {
        long renewEveryMs = Math.max(200L, slotTtlMs / 2L);
        return Flux.interval(Duration.ofMillis(renewEveryMs))
                .flatMap(tick -> {
                    long newExpMs = System.currentTimeMillis() + slotTtlMs;
                    return redis.execute(
                            RENEW_SLOT_SCRIPT,
                            List.of(activeKey),
                            List.of(String.valueOf(newExpMs), admissionId)
                    ).onErrorResume(err -> Mono.empty());
                })
                .subscribe();
    }

    private void releaseSlot(String activeKey, String admissionId, String productKey) {
        redis.execute(RELEASE_SLOT_SCRIPT, List.of(activeKey), List.of(admissionId))
                .subscribe(
                        removed -> {
                            if (removed != null && removed > 0) {
                                ProductCounts counts = productCounts.get(productKey);
                                if (counts != null) {
                                    counts.active.updateAndGet(v -> Math.max(0, v - 1));
                                }
                            }
                        },
                        err -> log.debug("Waiting-room slot release failed for {}: {}", admissionId, err.getMessage())
                );
    }

    private void recordCounts(String productKey, long activeCount, long queueDepth) {
        if (productCounts.size() < MAX_TRACKED_PRODUCTS || productCounts.containsKey(productKey)) {
            ProductCounts counts = productCounts.computeIfAbsent(productKey, k -> new ProductCounts());
            counts.active.set(activeCount);
            counts.depth.set(queueDepth);
        }
    }

    private double totalObservedDepth() {
        return productCounts.values().stream().mapToLong(c -> c.depth.get()).sum();
    }

    private double totalObservedActive() {
        return productCounts.values().stream().mapToLong(c -> c.active.get()).sum();
    }

    private String validateAndEncodeProductId(byte[] bodyBytes) {
        if (bodyBytes == null || bodyBytes.length == 0) {
            return null;
        }
        try {
            JsonNode node = objectMapper.readTree(new String(bodyBytes, StandardCharsets.UTF_8));
            JsonNode productNode = node.get("product_id");
            if (productNode == null || !productNode.isTextual() || productNode.asText().isBlank()) {
                return null;
            }
            return B64_URL.encodeToString(productNode.asText().getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            return null;
        }
    }

    private String resolveUserIdentity(ServerWebExchange exchange) {
        Object verifiedUser = exchange.getAttribute(JwtAuthenticationFilter.VERIFIED_USER_ATTR);
        if (verifiedUser instanceof String userId && !userId.isBlank()) {
            return "u-" + userId;
        }
        InetSocketAddress remote = exchange.getRequest().getRemoteAddress();
        if (remote != null && remote.getAddress() != null) {
            return "ip-" + remote.getAddress().getHostAddress();
        }
        return "ip-unknown";
    }

    private Mono<Void> writeWaitingRoomResponse(
            ServerWebExchange exchange,
            HttpStatus status,
            String errorCode,
            String message,
            String wrStatus,
            Long position
    ) {
        String correlationId = exchange.getRequest().getHeaders().getFirst(CorrelationConstants.CORRELATION_ID_HEADER);
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().set(HttpHeaders.RETRY_AFTER, String.valueOf(properties.getRetryAfterSeconds()));
        exchange.getResponse().getHeaders().set(WAITING_ROOM_STATUS_HEADER, wrStatus);
        if (position != null) {
            exchange.getResponse().getHeaders().set(WAITING_ROOM_POSITION_HEADER, String.valueOf(position));
        }
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(
                    ApiErrorResponse.of(errorCode, message, correlationId));
            DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
            return exchange.getResponse().writeWith(Mono.just(buffer));
        } catch (Exception e) {
            return exchange.getResponse().setComplete();
        }
    }

    private Mono<Void> writeError(
            ServerWebExchange exchange,
            HttpStatus status,
            String errorCode,
            String message
    ) {
        String correlationId = exchange.getRequest().getHeaders().getFirst(CorrelationConstants.CORRELATION_ID_HEADER);
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(
                    ApiErrorResponse.of(errorCode, message, correlationId));
            DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
            return exchange.getResponse().writeWith(Mono.just(buffer));
        } catch (Exception e) {
            return exchange.getResponse().setComplete();
        }
    }

    private record AdmissionResult(long code, long position) {
    }
}

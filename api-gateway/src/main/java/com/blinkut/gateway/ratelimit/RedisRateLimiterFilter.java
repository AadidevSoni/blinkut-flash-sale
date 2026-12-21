package com.blinkut.gateway.ratelimit;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.http.ApiErrorResponse;
import com.blinkut.gateway.security.JwtAuthenticationFilter;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.List;

/**
 * Distributed Redis fixed-window rate limiter with per-route policies,
 * bounded expiring keys, and explicit fail-open/fail-closed Redis outage handling.
 */
@Component
public class RedisRateLimiterFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(RedisRateLimiterFilter.class);

    private static final DefaultRedisScript<Long> INCR_WITH_EXPIRE = new DefaultRedisScript<>(
            """
            local current = redis.call('INCR', KEYS[1])
            if current == 1 then
              redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))
            end
            return current
            """,
            Long.class
    );

    private final ReactiveStringRedisTemplate redis;
    private final RateLimitProperties properties;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    public RedisRateLimiterFilter(
            ReactiveStringRedisTemplate redis,
            RateLimitProperties properties,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry
    ) {
        this.redis = redis;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 20;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();
        String policyName = resolvePolicyName(path);
        if (policyName == null) {
            return chain.filter(exchange);
        }

        RateLimitProperties.Policy policy = resolvePolicy(policyName);
        String identity = resolveIdentity(exchange);
        long windowSeconds = Math.max(1, policy.getWindowSeconds());
        long bucket = Instant.now().getEpochSecond() / windowSeconds;
        String key = "rl:" + policyName + ":" + identity + ":" + bucket;

        return redis.execute(INCR_WITH_EXPIRE, List.of(key), List.of(String.valueOf(windowSeconds)))
                .next()
                .map(count -> count <= policy.getLimit() ? Decision.ALLOW : Decision.REJECT)
                .onErrorResume(ex -> {
                    meterRegistry.counter("blinkut.gateway.ratelimit.redis_errors", "policy", policyName).increment();
                    log.warn("Redis rate limiter error for policy={} failOpen={}: {}",
                            policyName, policy.isFailOpen(), ex.getMessage());
                    return Mono.just(policy.isFailOpen() ? Decision.ALLOW : Decision.REDIS_UNAVAILABLE);
                })
                .flatMap(decision -> switch (decision) {
                    case ALLOW -> {
                        meterRegistry.counter("blinkut.gateway.ratelimit.allowed", "policy", policyName).increment();
                        yield chain.filter(exchange);
                    }
                    case REJECT -> {
                        meterRegistry.counter("blinkut.gateway.ratelimit.rejected", "policy", policyName).increment();
                        yield writeError(
                                exchange,
                                HttpStatus.TOO_MANY_REQUESTS,
                                "RATE_LIMIT_EXCEEDED",
                                "Rate limit exceeded for " + policyName,
                                windowSeconds
                        );
                    }
                    case REDIS_UNAVAILABLE -> writeError(
                            exchange,
                            HttpStatus.SERVICE_UNAVAILABLE,
                            "RATE_LIMITER_UNAVAILABLE",
                            "Rate limiter unavailable; mutation temporarily shed",
                            windowSeconds
                    );
                });
    }

    private enum Decision {
        ALLOW,
        REJECT,
        REDIS_UNAVAILABLE
    }

    private String resolvePolicyName(String path) {
        if (path == null) {
            return null;
        }
        if (path.startsWith("/api/stores/")) {
            return "catalog";
        }
        if (path.startsWith("/api/cart/")) {
            return "reserve";
        }
        if (path.equals("/api/checkout")) {
            return "checkout";
        }
        return null;
    }

    private RateLimitProperties.Policy resolvePolicy(String policyName) {
        return switch (policyName) {
            case "catalog" -> properties.getCatalog();
            case "reserve" -> properties.getReserve();
            case "checkout" -> properties.getCheckout();
            default -> properties.getCatalog();
        };
    }

    private String resolveIdentity(ServerWebExchange exchange) {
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

    private Mono<Void> writeError(
            ServerWebExchange exchange,
            HttpStatus status,
            String errorCode,
            String message,
            long retryAfterSeconds
    ) {
        String correlationId = exchange.getRequest().getHeaders().getFirst(CorrelationConstants.CORRELATION_ID_HEADER);
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().set(HttpHeaders.RETRY_AFTER, String.valueOf(retryAfterSeconds));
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
}

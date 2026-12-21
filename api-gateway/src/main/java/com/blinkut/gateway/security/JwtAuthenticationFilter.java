package com.blinkut.gateway.security;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.http.ApiErrorResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Strips untrusted client identity/service headers, enforces JWT bearer auth on
 * protected routes, and sets X-User-Id from the verified JWT subject claim.
 */
@Component
public class JwtAuthenticationFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(JwtAuthenticationFilter.class);
    public static final String VERIFIED_USER_ATTR = "blinkut.verifiedUserId";

    private final JwtVerifier jwtVerifier;
    private final ObjectMapper objectMapper;

    public JwtAuthenticationFilter(JwtVerifier jwtVerifier, ObjectMapper objectMapper) {
        this.jwtVerifier = jwtVerifier;
        this.objectMapper = objectMapper;
    }

    @Override
    public int getOrder() {
        // Run after ReactiveCorrelationIdFilter (HIGHEST_PRECEDENCE) and before rate limiting
        return Ordered.HIGHEST_PRECEDENCE + 10;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();

        // Always strip client-supplied X-User-Id and X-Service-Auth to prevent spoofing
        ServerHttpRequest.Builder reqBuilder = exchange.getRequest().mutate()
                .headers(headers -> {
                    headers.remove("X-User-Id");
                    headers.remove(CorrelationConstants.SERVICE_AUTH_HEADER);
                });

        if (!requiresJwt(path)) {
            return chain.filter(exchange.mutate().request(reqBuilder.build()).build());
        }

        String authHeader = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || !authHeader.startsWith("Bearer ")) {
            return unauthorized(exchange, "Missing or malformed Authorization header");
        }

        String token = authHeader.substring(7).trim();
        try {
            JwtVerifier.VerifiedPrincipal principal = jwtVerifier.verify(token);
            exchange.getAttributes().put(VERIFIED_USER_ATTR, principal.subject());
            ServerHttpRequest mutated = reqBuilder
                    .header("X-User-Id", principal.subject())
                    .build();
            return chain.filter(exchange.mutate().request(mutated).build());
        } catch (JwtVerifier.JwtValidationException ex) {
            log.warn("JWT validation failed for path={}: {}", path, ex.getMessage());
            return unauthorized(exchange, ex.getMessage());
        }
    }

    private boolean requiresJwt(String path) {
        if (path == null) {
            return true;
        }
        return path.startsWith("/api/cart")
                || path.equals("/api/checkout")
                || path.startsWith("/api/orders");
    }

    private Mono<Void> unauthorized(ServerWebExchange exchange, String message) {
        String correlationId = exchange.getRequest().getHeaders().getFirst(CorrelationConstants.CORRELATION_ID_HEADER);
        exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(
                    ApiErrorResponse.of("UNAUTHORIZED", message, correlationId));
            DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
            return exchange.getResponse().writeWith(Mono.just(buffer));
        } catch (Exception e) {
            return exchange.getResponse().setComplete();
        }
    }
}

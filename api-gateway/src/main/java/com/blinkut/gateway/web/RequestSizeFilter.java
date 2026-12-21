package com.blinkut.gateway.web;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.http.ApiErrorResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * Rejects oversized request bodies early with HTTP 413 Payload Too Large.
 */
@Component
public class RequestSizeFilter implements GlobalFilter, Ordered {

    private final long maxRequestBytes;
    private final ObjectMapper objectMapper;

    public RequestSizeFilter(
            @Value("${blinkut.gateway.max-request-bytes:65536}") long maxRequestBytes,
            ObjectMapper objectMapper
    ) {
        this.maxRequestBytes = maxRequestBytes;
        this.objectMapper = objectMapper;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 5;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        long contentLength = exchange.getRequest().getHeaders().getContentLength();
        if (contentLength > maxRequestBytes) {
            String correlationId = exchange.getRequest().getHeaders().getFirst(CorrelationConstants.CORRELATION_ID_HEADER);
            exchange.getResponse().setStatusCode(HttpStatus.PAYLOAD_TOO_LARGE);
            exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            try {
                byte[] bytes = objectMapper.writeValueAsBytes(
                        ApiErrorResponse.of("PAYLOAD_TOO_LARGE", "Request body exceeds maximum size", correlationId));
                DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
                return exchange.getResponse().writeWith(Mono.just(buffer));
            } catch (Exception e) {
                return exchange.getResponse().setComplete();
            }
        }
        return chain.filter(exchange);
    }
}

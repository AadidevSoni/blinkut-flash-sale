package com.blinkut.gateway.web;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.http.ApiErrorResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.reactive.error.ErrorWebExceptionHandler;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.ConnectException;
import java.util.concurrent.TimeoutException;

/**
 * Returns consistent JSON ApiErrorResponse for downstream connection failures,
 * timeouts, and unmatched routes.
 */
@Component
@Order(-2)
public class GatewayErrorWebExceptionHandler implements ErrorWebExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GatewayErrorWebExceptionHandler.class);

    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    public GatewayErrorWebExceptionHandler(ObjectMapper objectMapper, MeterRegistry meterRegistry) {
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
    }

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
        if (exchange.getResponse().isCommitted()) {
            return Mono.error(ex);
        }

        HttpStatus status = HttpStatus.BAD_GATEWAY;
        String code = "DOWNSTREAM_ERROR";
        String message = "Downstream service error";

        if (ex instanceof ResponseStatusException rse) {
            status = HttpStatus.valueOf(rse.getStatusCode().value());
            if (status == HttpStatus.GATEWAY_TIMEOUT) {
                code = "DOWNSTREAM_TIMEOUT";
                meterRegistry.counter("blinkut.gateway.downstream.timeouts").increment();
            } else {
                code = status == HttpStatus.NOT_FOUND ? "NOT_FOUND" : "GATEWAY_ERROR";
            }
            message = rse.getReason() != null ? rse.getReason() : status.getReasonPhrase();
        } else if (hasCause(ex, TimeoutException.class) || hasCause(ex, io.netty.handler.timeout.ReadTimeoutException.class)) {
            status = HttpStatus.GATEWAY_TIMEOUT;
            code = "DOWNSTREAM_TIMEOUT";
            message = "Downstream service timed out";
            meterRegistry.counter("blinkut.gateway.downstream.timeouts").increment();
        } else if (hasCause(ex, ConnectException.class)) {
            status = HttpStatus.SERVICE_UNAVAILABLE;
            code = "DOWNSTREAM_UNAVAILABLE";
            message = "Downstream service unavailable";
            meterRegistry.counter("blinkut.gateway.downstream.errors").increment();
        } else {
            meterRegistry.counter("blinkut.gateway.downstream.errors").increment();
        }

        log.warn("Gateway error status={} code={} path={}: {}",
                status.value(), code, exchange.getRequest().getURI().getPath(), ex.getMessage());

        String correlationId = exchange.getRequest().getHeaders().getFirst(CorrelationConstants.CORRELATION_ID_HEADER);
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        try {
            byte[] bytes = objectMapper.writeValueAsBytes(ApiErrorResponse.of(code, message, correlationId));
            DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
            return exchange.getResponse().writeWith(Mono.just(buffer));
        } catch (Exception e) {
            return exchange.getResponse().setComplete();
        }
    }

    private boolean hasCause(Throwable ex, Class<? extends Throwable> type) {
        Throwable cur = ex;
        while (cur != null) {
            if (type.isInstance(cur)) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }
}

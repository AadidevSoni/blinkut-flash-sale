package com.blinkut.ops.web;

import com.blinkut.contracts.correlation.CorrelationConstants;
import com.blinkut.contracts.http.ApiErrorResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Protects all /ops/** and /internal/** operational endpoints using X-Service-Auth.
 */
@Component
public class ServiceAuthFilter extends OncePerRequestFilter {

    private final byte[] expectedTokenBytes;
    private final ObjectMapper objectMapper;

    public ServiceAuthFilter(
            @Value("${blinkut.auth.service-token}") String expectedToken,
            ObjectMapper objectMapper
    ) {
        this.expectedTokenBytes = expectedToken.getBytes(StandardCharsets.UTF_8);
        this.objectMapper = objectMapper;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return path == null || (!path.startsWith("/ops/") && !path.startsWith("/internal/"));
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String provided = request.getHeader(CorrelationConstants.SERVICE_AUTH_HEADER);
        byte[] providedBytes = provided == null ? new byte[0] : provided.getBytes(StandardCharsets.UTF_8);

        if (providedBytes.length == 0 || !MessageDigest.isEqual(expectedTokenBytes, providedBytes)) {
            response.setStatus(HttpStatus.UNAUTHORIZED.value());
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            objectMapper.writeValue(
                    response.getWriter(),
                    ApiErrorResponse.of(
                            "UNAUTHORIZED",
                            "Missing or invalid operational service credentials",
                            MDC.get(CorrelationConstants.CORRELATION_ID_MDC_KEY)
                    )
            );
            return;
        }
        filterChain.doFilter(request, response);
    }
}

package com.blinkut.gateway.security;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;

/**
 * Verifies HS256 JWTs issued by inventory-service's JwtTokenIssuer
 * using the shared JWT_SECRET, checking signature, expiration, issuer, and subject.
 */
@Component
public class JwtVerifier {

    private static final Base64.Decoder B64_URL = Base64.getUrlDecoder();

    private final byte[] signingKey;
    private final String expectedIssuer;
    private final ObjectMapper objectMapper;

    public JwtVerifier(
            @Value("${blinkut.auth.jwt-secret}") String jwtSecret,
            @Value("${blinkut.auth.expected-issuer:blinkut-inventory}") String expectedIssuer,
            ObjectMapper objectMapper
    ) {
        this.signingKey = jwtSecret.getBytes(StandardCharsets.UTF_8);
        this.expectedIssuer = expectedIssuer;
        this.objectMapper = objectMapper;
    }

    public record VerifiedPrincipal(String subject, String issuer, long expiresAtEpochSeconds) {
    }

    public VerifiedPrincipal verify(String token) {
        if (token == null || token.isBlank()) {
            throw new JwtValidationException("Missing bearer token");
        }
        String[] parts = token.split("\\.");
        if (parts.length != 3) {
            throw new JwtValidationException("Malformed JWT structure");
        }

        try {
            Map<String, Object> header = objectMapper.readValue(
                    B64_URL.decode(parts[0]), new TypeReference<>() {});
            if (!"HS256".equals(header.get("alg"))) {
                throw new JwtValidationException("Unsupported JWT algorithm");
            }

            String signingInput = parts[0] + "." + parts[1];
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(signingKey, "HmacSHA256"));
            byte[] expectedSig = mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
            byte[] providedSig = B64_URL.decode(parts[2]);

            if (!MessageDigest.isEqual(expectedSig, providedSig)) {
                throw new JwtValidationException("Invalid JWT signature");
            }

            Map<String, Object> claims = objectMapper.readValue(
                    B64_URL.decode(parts[1]), new TypeReference<>() {});
            Object subObj = claims.get("sub");
            Object issObj = claims.get("iss");
            Object expObj = claims.get("exp");

            if (!(subObj instanceof String sub) || sub.isBlank()) {
                throw new JwtValidationException("Missing subject claim");
            }
            if (expectedIssuer != null && !expectedIssuer.isBlank() && !expectedIssuer.equals(issObj)) {
                throw new JwtValidationException("Invalid JWT issuer");
            }
            if (!(expObj instanceof Number expNum)) {
                throw new JwtValidationException("Missing expiration claim");
            }
            long exp = expNum.longValue();
            if (Instant.now().getEpochSecond() >= exp) {
                throw new JwtValidationException("JWT token expired");
            }

            return new VerifiedPrincipal(sub, issObj == null ? "" : issObj.toString(), exp);
        } catch (JwtValidationException e) {
            throw e;
        } catch (Exception e) {
            throw new JwtValidationException("Invalid JWT token");
        }
    }

    public static class JwtValidationException extends RuntimeException {
        public JwtValidationException(String message) {
            super(message);
        }
    }
}

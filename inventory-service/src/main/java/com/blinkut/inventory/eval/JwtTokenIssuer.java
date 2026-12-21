package com.blinkut.inventory.eval;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;

/**
 * Mints HS256 JWTs signed with the shared JWT_SECRET so api-gateway can validate
 * evaluation bearer tokens without cross-service database access.
 */
@Component
public class JwtTokenIssuer {

    private static final Base64.Encoder B64_URL = Base64.getUrlEncoder().withoutPadding();

    private final byte[] signingKey;
    private final long expirationSeconds;
    private final ObjectMapper objectMapper;

    public JwtTokenIssuer(
            @Value("${blinkut.auth.jwt-secret}") String jwtSecret,
            @Value("${blinkut.auth.jwt-expiration-seconds:3600}") long expirationSeconds,
            ObjectMapper objectMapper
    ) {
        this.signingKey = jwtSecret.getBytes(StandardCharsets.UTF_8);
        this.expirationSeconds = expirationSeconds;
        this.objectMapper = objectMapper;
    }

    public String issueToken(String userId) {
        try {
            long now = Instant.now().getEpochSecond();
            String headerJson = objectMapper.writeValueAsString(Map.of(
                    "alg", "HS256",
                    "typ", "JWT"
            ));
            String payloadJson = objectMapper.writeValueAsString(Map.of(
                    "sub", userId,
                    "iss", "blinkut-inventory",
                    "iat", now,
                    "exp", now + expirationSeconds
            ));

            String headerB64 = B64_URL.encodeToString(headerJson.getBytes(StandardCharsets.UTF_8));
            String payloadB64 = B64_URL.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
            String signingInput = headerB64 + "." + payloadB64;

            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(signingKey, "HmacSHA256"));
            String sigB64 = B64_URL.encodeToString(mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8)));

            return signingInput + "." + sigB64;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to sign JWT", e);
        }
    }

    public static String sha256Hex(String value) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to hash token", e);
        }
    }
}

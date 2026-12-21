package com.blinkut.checkout.webhook;

import com.blinkut.checkout.domain.InvalidWebhookSignatureException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.HexFormat;

/**
 * Verifies X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256>
 * over <timestamp>.<rawBodyBytes> using constant-time comparison.
 */
@Component
public class WebhookSignatureVerifier {

    private final byte[] secretBytes;
    private final long toleranceSeconds;
    private final Clock clock;

    public WebhookSignatureVerifier(
            @Value("${blinkut.payment.webhook-secret}") String secret,
            @Value("${blinkut.payment.webhook-tolerance-seconds:300}") long toleranceSeconds
    ) {
        this.secretBytes = secret.getBytes(StandardCharsets.UTF_8);
        this.toleranceSeconds = toleranceSeconds;
        this.clock = Clock.systemUTC();
    }

    public long verifyAndExtractTimestamp(String signatureHeader, byte[] rawBody) {
        if (signatureHeader == null || signatureHeader.isBlank()) {
            throw new InvalidWebhookSignatureException("Missing X-Signature header");
        }

        Long timestamp = null;
        String v1Hex = null;
        for (String part : signatureHeader.split(",")) {
            String trimmed = part.trim();
            if (trimmed.startsWith("t=")) {
                try {
                    timestamp = Long.parseLong(trimmed.substring(2));
                } catch (NumberFormatException e) {
                    throw new InvalidWebhookSignatureException("Malformed timestamp in X-Signature");
                }
            } else if (trimmed.startsWith("v1=")) {
                v1Hex = trimmed.substring(3);
            }
        }

        if (timestamp == null || v1Hex == null || v1Hex.isBlank()) {
            throw new InvalidWebhookSignatureException("Malformed X-Signature header");
        }

        long now = clock.instant().getEpochSecond();
        if (Math.abs(now - timestamp) > toleranceSeconds) {
            throw new InvalidWebhookSignatureException("Webhook timestamp outside tolerance window");
        }

        byte[] providedSig;
        try {
            providedSig = HexFormat.of().parseHex(v1Hex);
        } catch (IllegalArgumentException e) {
            throw new InvalidWebhookSignatureException("Malformed hex signature in X-Signature");
        }

        byte[] expectedSig = computeHmac(timestamp, rawBody);
        if (!MessageDigest.isEqual(expectedSig, providedSig)) {
            throw new InvalidWebhookSignatureException("Invalid webhook signature");
        }
        return timestamp;
    }

    public byte[] computeHmac(long timestamp, byte[] rawBody) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secretBytes, "HmacSHA256"));
            byte[] prefix = (timestamp + ".").getBytes(StandardCharsets.UTF_8);
            mac.update(prefix);
            mac.update(rawBody);
            return mac.doFinal();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to compute webhook HMAC", e);
        }
    }
}

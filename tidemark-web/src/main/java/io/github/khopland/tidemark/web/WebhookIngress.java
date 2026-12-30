package io.github.khopland.tidemark.web;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.tidemark.publish.PublishedFeed;

import org.jspecify.annotations.Nullable;

/**
 * Durable inbound webhook receiver that verifies Standard Webhooks HMAC-SHA256 signatures
 * (constant-time comparison + replay tolerance window), appends the verified payload to a
 * {@link PublishedFeed} in Postgres, and returns an HTTP status ({@code 202 Accepted} on success,
 * {@code 401 Unauthorized} on bad/expired signature).
 */
public final class WebhookIngress {

    public record Result(int status, String message) {
        public boolean accepted() {
            return status == 202;
        }
    }

    private final PublishedFeed<byte[]> target;
    private final byte[] hmacSecret;
    private final Duration tolerance;

    private WebhookIngress(PublishedFeed<byte[]> target, byte[] hmacSecret, Duration tolerance) {
        this.target = Objects.requireNonNull(target, "target");
        this.hmacSecret = Objects.requireNonNull(hmacSecret, "hmacSecret");
        this.tolerance = Objects.requireNonNull(tolerance, "tolerance");
    }

    /** Creates an ingress verifier writing verified deliveries into {@code target}. */
    public static WebhookIngress of(PublishedFeed<byte[]> target, String hmacSecret) {
        return new WebhookIngress(target, Objects.requireNonNull(hmacSecret, "hmacSecret").getBytes(StandardCharsets.UTF_8),
            Duration.ofMinutes(5));
    }

    /** Maximum allowed clock skew / replay window for {@code webhook-timestamp} (default 5 minutes). */
    public WebhookIngress tolerance(Duration tolerance) {
        if (!tolerance.isPositive()) {
            throw new IllegalArgumentException("tolerance must be > 0, not " + tolerance);
        }
        return new WebhookIngress(target, hmacSecret, tolerance);
    }

    /**
     * Verifies headers and signature, appends {@code body} durably to Postgres, and returns a
     * {@link Result} ({@code 202} or {@code 401}).
     */
    public Result accept(Map<String, String> headers, byte[] body) {
        String id = headerIgnoreCase(headers, WebhookSink.HEADER_ID);
        String ts = headerIgnoreCase(headers, WebhookSink.HEADER_TIMESTAMP);
        String sig = headerIgnoreCase(headers, WebhookSink.HEADER_SIGNATURE);
        if (id == null || ts == null || sig == null) {
            return new Result(401, "Missing webhook signature headers");
        }
        long epochSec;
        try {
            epochSec = Long.parseLong(ts.trim());
        } catch (NumberFormatException e) {
            return new Result(401, "Invalid webhook-timestamp");
        }
        Duration age = Duration.between(Instant.ofEpochSecond(epochSec), Instant.now()).abs();
        if (age.compareTo(tolerance) > 0) {
            return new Result(401, "Webhook timestamp outside tolerance window");
        }
        String expected = WebhookSink.sign(hmacSecret, id, ts.trim(), body);
        if (!matchesAny(sig, expected)) {
            return new Result(401, "Invalid webhook signature");
        }
        target.withHeaders(Map.of("webhook-id", id, "webhook-timestamp", ts.trim())).append(id, body);
        return new Result(202, "Accepted");
    }

    private static boolean matchesAny(String header, String expectedBase64) {
        byte[] expected = expectedBase64.getBytes(StandardCharsets.UTF_8);
        for (String token : header.split("\\s+", -1)) {
            if (token.startsWith("v1,")) {
                byte[] candidate = token.substring(3).getBytes(StandardCharsets.UTF_8);
                if (MessageDigest.isEqual(expected, candidate)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static @Nullable String headerIgnoreCase(Map<String, String> headers, String name) {
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(name)) {
                return entry.getValue();
            }
        }
        return null;
    }
}

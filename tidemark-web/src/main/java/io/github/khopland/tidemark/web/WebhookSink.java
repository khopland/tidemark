package io.github.khopland.tidemark.web;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedException;
import io.github.khopland.tidemark.FeedSink;

import org.jspecify.annotations.Nullable;

/**
 * Outbound HTTP webhook {@link FeedSink} with HMAC-SHA256 signing (Standard Webhooks headers
 * {@code webhook-id}, {@code webhook-timestamp}, {@code webhook-signature}) and a built-in
 * per-endpoint circuit breaker.
 *
 * @param <E> published event type
 */
public final class WebhookSink<E> implements FeedSink<E> {

    public static final String HEADER_ID = "webhook-id";
    public static final String HEADER_TIMESTAMP = "webhook-timestamp";
    public static final String HEADER_SIGNATURE = "webhook-signature";

    private final URI endpoint;
    private final byte @Nullable [] hmacSecret;
    private final Duration timeout;
    private final int circuitBreakerThreshold;
    private final Duration circuitBreakerCooldown;
    private final HttpClient client;

    private final AtomicInteger consecutiveFailures = new AtomicInteger();
    private final AtomicLong openUntilNanos = new AtomicLong();

    private WebhookSink(
        URI endpoint,
        byte @Nullable [] hmacSecret,
        Duration timeout,
        int circuitBreakerThreshold,
        Duration circuitBreakerCooldown,
        HttpClient client
    ) {
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.hmacSecret = hmacSecret;
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        this.circuitBreakerThreshold = circuitBreakerThreshold;
        this.circuitBreakerCooldown = Objects.requireNonNull(circuitBreakerCooldown, "circuitBreakerCooldown");
        this.client = Objects.requireNonNull(client, "client");
    }

    /** Creates an outbound webhook sink targeting {@code endpoint}. */
    public static <E> WebhookSink<E> of(String endpoint) {
        return of(URI.create(Objects.requireNonNull(endpoint, "endpoint")));
    }

    public static <E> WebhookSink<E> of(URI endpoint) {
        HttpClient client = HttpClient.newBuilder()
            .followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(Duration.ofSeconds(10))
            .build();
        return new WebhookSink<>(endpoint, null, Duration.ofSeconds(15), 5, Duration.ofSeconds(30), client);
    }

    /** Signs each delivery with HMAC-SHA256 using {@code secret} (UTF-8 bytes). */
    public WebhookSink<E> hmacSha256(String secret) {
        Objects.requireNonNull(secret, "secret");
        return new WebhookSink<>(endpoint, secret.getBytes(StandardCharsets.UTF_8), timeout,
            circuitBreakerThreshold, circuitBreakerCooldown, client);
    }

    public WebhookSink<E> timeout(Duration timeout) {
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be > 0, not " + timeout);
        }
        return new WebhookSink<>(endpoint, hmacSecret, timeout, circuitBreakerThreshold, circuitBreakerCooldown, client);
    }

    public WebhookSink<E> circuitBreaker(int failureThreshold, Duration cooldown) {
        if (failureThreshold < 1) {
            throw new IllegalArgumentException("failureThreshold must be >= 1, not " + failureThreshold);
        }
        if (!cooldown.isPositive()) {
            throw new IllegalArgumentException("cooldown must be > 0, not " + cooldown);
        }
        return new WebhookSink<>(endpoint, hmacSecret, timeout, failureThreshold, cooldown, client);
    }

    public WebhookSink<E> client(HttpClient client) {
        return new WebhookSink<>(endpoint, hmacSecret, timeout, circuitBreakerThreshold, circuitBreakerCooldown, client);
    }

    @Override
    public void send(List<FeedEvent<E>> events) throws Exception {
        long now = System.nanoTime();
        long until = openUntilNanos.get();
        if (until > now) {
            throw new FeedException("Webhook circuit breaker open for " + endpoint + " ("
                + Duration.ofNanos(until - now).toSeconds() + "s remaining)");
        }
        for (FeedEvent<E> event : events) {
            deliver(event);
        }
    }

    private void deliver(FeedEvent<E> event) throws Exception {
        String id = event.id().toString();
        String timestamp = Long.toString(Instant.now().getEpochSecond());
        byte[] body = event.encoded();
        HttpRequest.Builder req = HttpRequest.newBuilder(endpoint)
            .timeout(timeout)
            .header("Content-Type", event.contentType())
            .header(HEADER_ID, id)
            .header(HEADER_TIMESTAMP, timestamp)
            .POST(HttpRequest.BodyPublishers.ofByteArray(body));
        event.headers().forEach((k, v) -> {
            if (!k.equalsIgnoreCase("content-type") && !k.equalsIgnoreCase("host")) {
                req.header(k, v);
            }
        });
        if (hmacSecret != null) {
            req.header(HEADER_SIGNATURE, "v1," + sign(hmacSecret, id, timestamp, body));
        }
        try {
            HttpResponse<Void> resp = client.send(req.build(), HttpResponse.BodyHandlers.discarding());
            int status = resp.statusCode();
            if (status >= 200 && status < 300) {
                consecutiveFailures.set(0);
                openUntilNanos.set(0);
                return;
            }
            recordFailure();
            throw new FeedException("Webhook " + endpoint + " returned HTTP " + status + " for event " + id);
        } catch (FeedException e) {
            throw e;
        } catch (Exception e) {
            recordFailure();
            throw e;
        }
    }

    private void recordFailure() {
        if (consecutiveFailures.incrementAndGet() >= circuitBreakerThreshold) {
            openUntilNanos.set(System.nanoTime() + circuitBreakerCooldown.toNanos());
        }
    }

    /** Computes Standard Webhooks HMAC-SHA256 signature over {@code id.timestamp.body}. */
    static String sign(byte[] secret, String id, String timestamp, byte[] body) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            mac.update(id.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) '.');
            mac.update(timestamp.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) '.');
            mac.update(body);
            return Base64.getEncoder().encodeToString(mac.doFinal());
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }
}

package io.github.khopland.tidemark.web;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.function.IntFunction;

import org.jspecify.annotations.Nullable;

/**
 * Public HTTP client helper for custom {@link io.github.khopland.tidemark.source.CursorSource}
 * implementations built outside {@code tidemark-web}. Reuses {@link HttpOption} (custom
 * {@link HttpTransport} such as Spring's {@code RestClientTransport}, dynamic auth headers,
 * origin-scoped redirect guards, timeouts, response size limits, and adaptive page-size halving).
 */
public final class FeedHttp implements AutoCloseable {

    /** A completed HTTP answer (after following up to 5 redirects). */
    public static final class Answer {
        private final Http.Answer delegate;

        private Answer(Http.Answer delegate) {
            this.delegate = delegate;
        }

        public URI uri() {
            return delegate.uri();
        }

        public int status() {
            return delegate.status();
        }

        public @Nullable String header(String name) {
            return delegate.header(name);
        }

        public InputStream body() {
            return delegate.body();
        }
    }

    /** Parses an HTTP {@link Answer} returned by {@link #page}. */
    @FunctionalInterface
    public interface PageReader<T> {
        T read(Answer answer) throws Exception;
    }

    private final Http http;

    private FeedHttp(Http http) {
        this.http = http;
    }

    /** Creates a {@link FeedHttp} configured with the given {@link HttpOption}s. */
    public static FeedHttp of(HttpOption... options) {
        return new FeedHttp(new Http(Objects.requireNonNull(options, "options")));
    }

    /** Sends a GET to {@code address} with {@code headers}, following redirects safely. */
    public Answer get(URI address, Map<String, String> headers) throws IOException, InterruptedException {
        return new Answer(http.get(Objects.requireNonNull(address, "address"), Objects.requireNonNull(headers, "headers")));
    }

    /** Sends a GET to {@code address} scoped to the origin of {@code source}. */
    public Answer get(URI source, URI address, Map<String, String> headers) throws IOException, InterruptedException {
        return new Answer(http.get(Objects.requireNonNull(source, "source"), Objects.requireNonNull(address, "address"),
            Objects.requireNonNull(headers, "headers"), true));
    }

    /** Reads the response body up to {@link #maxSize()}, failing if the status isn't in {@code statuses}. */
    public byte[] body(Answer answer, int... statuses) throws IOException {
        return http.body(Objects.requireNonNull(answer, "answer").delegate, http.maxSize, statuses);
    }

    /** Convenience overload returning the response body decoded as UTF-8. */
    public String bodyText(Answer answer, int... statuses) throws IOException {
        return new String(body(answer, statuses), StandardCharsets.UTF_8);
    }

    /**
     * Fetches a page of up to {@code max} entries, halving the requested size automatically if the
     * server's response exceeds {@link #maxSize()}.
     */
    public <T> T page(IntFunction<URI> addresses, int max, String accept, PageReader<T> reader) throws Exception {
        Objects.requireNonNull(addresses, "addresses");
        Objects.requireNonNull(accept, "accept");
        Objects.requireNonNull(reader, "reader");
        return http.page(addresses, max, accept, answer -> reader.read(new Answer(answer)));
    }

    /** Validates and returns {@code link} if it is safe to follow from {@code source}/{@code document}, or {@code null}. */
    public @Nullable URI resolveLink(URI source, URI document, @Nullable URI link) {
        return http.link(Objects.requireNonNull(source, "source"), Objects.requireNonNull(document, "document"), link);
    }

    /** Strips userinfo, query, and fragment for safe logging/descriptions. */
    public static String safeUri(URI uri) {
        return Http.safe(Objects.requireNonNull(uri, "uri"));
    }

    public int maxSize() {
        return http.maxSize;
    }

    @Override
    public void close() {
        http.close();
    }
}

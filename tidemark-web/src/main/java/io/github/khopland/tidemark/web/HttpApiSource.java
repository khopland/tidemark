package io.github.khopland.tidemark.web;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.CursorSource;
import io.github.khopland.tidemark.source.Lag;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;
import io.github.khopland.tidemark.source.SeeksToLatest;

import org.jspecify.annotations.Nullable;

/**
 * An HTTP API that gives entries after a cursor, such as {@code GET /events?after=<cursor>&limit=<max>}.
 *
 * <pre>{@code
 * HttpApiSource.of(
 *         (after, max) -> URI.create("https://api.example.com/events?after=" + after + "&limit=" + max),
 *         CursorCodec.number(),
 *         0L,
 *         (body, cursor) -> parseEventPage(body, cursor),
 *         HttpOption.header("Authorization", () -> "Bearer " + tokens.get()));
 * }</pre>
 *
 * <p>Use {@link #builder} when the API also supports backward reading ({@link ReverseCursorSource}),
 * seeking to latest ({@link SeeksToLatest}), bounded replays ({@link Bounded}), lag reporting ({@link Lag}),
 * custom {@code Accept} headers, or HTTP {@code 404} on empty feeds.
 */
public final class HttpApiSource<E, C> implements ReverseCursorSource<E, C>, Bounded<E, C>, Lag<C> {

    @FunctionalInterface
    public interface UriFactory<C> {
        URI uri(C cursor, int max);
    }

    @FunctionalInterface
    public interface PageParser<E, C> {
        Page<E, C> parse(String body, C cursor) throws Exception;
    }

    @FunctionalInterface
    public interface LatestResolver<C> {
        C latest(FeedHttp http) throws Exception;
    }

    @FunctionalInterface
    public interface BackwardReader<E, C> {
        Page<E, C> readBackward(FeedHttp http, C cursor, @Nullable C stopAfter, int max) throws Exception;
    }

    @FunctionalInterface
    public interface EntryCursor<E, C> {
        C after(E entry);
    }

    @FunctionalInterface
    public interface LagResolver<C> {
        long behind(FeedHttp http, C cursor) throws Exception;
    }

    private final UriFactory<C> addresses;
    private final CursorCodec<C> cursors;
    private final C beginning;
    private final PageParser<E, C> parser;
    private final Http http;
    private final FeedHttp publicHttp;
    private final String accept;
    private final boolean notFoundAsEmpty;
    private final @Nullable LatestResolver<C> latestResolver;
    private final @Nullable BackwardReader<E, C> backwardReader;
    private final @Nullable EntryCursor<E, C> entryCursor;
    private final @Nullable LagResolver<C> lagResolver;

    private HttpApiSource(
        UriFactory<C> addresses,
        CursorCodec<C> cursors,
        C beginning,
        PageParser<E, C> parser,
        HttpOption[] options,
        String accept,
        boolean notFoundAsEmpty,
        @Nullable LatestResolver<C> latestResolver,
        @Nullable BackwardReader<E, C> backwardReader,
        @Nullable EntryCursor<E, C> entryCursor,
        @Nullable LagResolver<C> lagResolver
    ) {
        this.addresses = Objects.requireNonNull(addresses, "addresses");
        this.cursors = Objects.requireNonNull(cursors, "cursors");
        this.beginning = Objects.requireNonNull(beginning, "beginning");
        this.parser = Objects.requireNonNull(parser, "parser");
        this.http = new Http(options);
        this.publicHttp = FeedHttp.of(options);
        this.accept = Objects.requireNonNull(accept, "accept");
        this.notFoundAsEmpty = notFoundAsEmpty;
        this.latestResolver = latestResolver;
        this.backwardReader = backwardReader;
        this.entryCursor = entryCursor;
        this.lagResolver = lagResolver;
    }

    public static <E, C> HttpApiSource<E, C> of(
        UriFactory<C> addresses, CursorCodec<C> cursors, C beginning, PageParser<E, C> parser, HttpOption... http
    ) {
        return new HttpApiSource<>(addresses, cursors, beginning, parser, http, "application/json", false,
            null, null, null, null);
    }

    /** Starts a builder supporting optional {@link ReverseCursorSource}, {@link SeeksToLatest}, {@link Bounded}, and {@link Lag}. */
    public static <E, C> Builder<E, C> builder(
        UriFactory<C> addresses, CursorCodec<C> cursors, C beginning, PageParser<E, C> parser
    ) {
        return new Builder<>(addresses, cursors, beginning, parser);
    }

    @Override
    public boolean supports(Class<?> capability) {
        if (capability == ReverseCursorSource.class) {
            return backwardReader != null && latestResolver != null;
        }
        if (capability == SeeksToLatest.class) {
            return latestResolver != null;
        }
        if (capability == Bounded.class) {
            return entryCursor != null;
        }
        if (capability == Lag.class) {
            return lagResolver != null;
        }
        return capability == CursorSource.class || capability.isInstance(this);
    }

    @Override
    public String description() {
        return "HTTP API " + Http.safe(addresses.uri(beginning, 1));
    }

    @Override
    public void close() {
        http.close();
        publicHttp.close();
    }

    @Override
    public CursorCodec<C> cursors() {
        return cursors;
    }

    @Override
    public C beginning(String partition) {
        return beginning;
    }

    @Override
    public Page<E, C> read(String partition, C cursor, int max) throws Exception {
        int[] statuses = notFoundAsEmpty ? new int[] {200, 204, 304, 404} : new int[] {200, 204, 304};
        return http.page(size -> addresses.uri(cursor, size), max, accept, response -> {
            byte[] body = http.body(response, http.maxSize, statuses);
            return response.status() != 200 ? Page.empty(cursor)
                : parser.parse(new String(body, StandardCharsets.UTF_8), cursor);
        });
    }

    @Override
    public C latest(String partition) throws Exception {
        if (latestResolver == null) {
            throw new UnsupportedOperationException(description() + " does not configure latest(...)");
        }
        return latestResolver.latest(publicHttp);
    }

    @Override
    public Page<E, C> readBackward(String partition, C cursor, @Nullable C stopAfter, int max) throws Exception {
        if (backwardReader == null) {
            throw new UnsupportedOperationException(description() + " does not configure readBackward(...)");
        }
        return backwardReader.readBackward(publicHttp, cursor, stopAfter, max);
    }

    @Override
    public C after(String partition, E entry) {
        if (entryCursor == null) {
            throw new UnsupportedOperationException(description() + " does not configure after(...)");
        }
        return entryCursor.after(entry);
    }

    @Override
    public long behind(String partition, C cursor) throws Exception {
        if (lagResolver == null) {
            throw new UnsupportedOperationException(description() + " does not configure behind(...)");
        }
        return lagResolver.behind(publicHttp, cursor);
    }

    public static final class Builder<E, C> {
        private final UriFactory<C> addresses;
        private final CursorCodec<C> cursors;
        private final C beginning;
        private final PageParser<E, C> parser;
        private HttpOption[] options = new HttpOption[0];
        private String accept = "application/json";
        private boolean notFoundAsEmpty;
        private @Nullable LatestResolver<C> latestResolver;
        private @Nullable BackwardReader<E, C> backwardReader;
        private @Nullable EntryCursor<E, C> entryCursor;
        private @Nullable LagResolver<C> lagResolver;

        private Builder(UriFactory<C> addresses, CursorCodec<C> cursors, C beginning, PageParser<E, C> parser) {
            this.addresses = Objects.requireNonNull(addresses, "addresses");
            this.cursors = Objects.requireNonNull(cursors, "cursors");
            this.beginning = Objects.requireNonNull(beginning, "beginning");
            this.parser = Objects.requireNonNull(parser, "parser");
        }

        public Builder<E, C> http(HttpOption... options) {
            this.options = Objects.requireNonNull(options, "options").clone();
            return this;
        }

        public Builder<E, C> accept(String accept) {
            this.accept = Objects.requireNonNull(accept, "accept");
            return this;
        }

        /** Treats HTTP {@code 404} as an empty page rather than failing. */
        public Builder<E, C> notFoundAsEmpty() {
            this.notFoundAsEmpty = true;
            return this;
        }

        /** Enables {@link SeeksToLatest} (and is required alongside {@link #readBackward} for {@link ReverseCursorSource}). */
        public Builder<E, C> latest(LatestResolver<C> resolver) {
            this.latestResolver = Objects.requireNonNull(resolver, "resolver");
            return this;
        }

        /** Enables {@link ReverseCursorSource} when paired with {@link #latest}. */
        public Builder<E, C> readBackward(BackwardReader<E, C> reader) {
            this.backwardReader = Objects.requireNonNull(reader, "reader");
            return this;
        }

        /** Enables {@link Bounded} replays, dead-letter retries, and per-key parking. */
        public Builder<E, C> after(EntryCursor<E, C> cursorOf) {
            this.entryCursor = Objects.requireNonNull(cursorOf, "cursorOf");
            return this;
        }

        /** Enables {@link Lag} metrics. */
        public Builder<E, C> behind(LagResolver<C> resolver) {
            this.lagResolver = Objects.requireNonNull(resolver, "resolver");
            return this;
        }

        public HttpApiSource<E, C> build() {
            return new HttpApiSource<>(addresses, cursors, beginning, parser, options, accept, notFoundAsEmpty,
                latestResolver, backwardReader, entryCursor, lagResolver);
        }
    }
}

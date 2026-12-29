package io.github.khopland.tidemark;

import java.time.Instant;
import java.util.Objects;

import io.github.khopland.tidemark.source.Bounded;
import io.github.khopland.tidemark.source.CursorCodec;
import io.github.khopland.tidemark.source.Lag;
import io.github.khopland.tidemark.source.Page;
import io.github.khopland.tidemark.source.ReverseCursorSource;
import io.github.khopland.tidemark.source.Splittable;
import io.github.khopland.tidemark.source.TimeSeekable;

import org.jspecify.annotations.Nullable;

/**
 * Local multi-consumer source backed directly by a {@link PublishedFeed}'s {@code tidemark.feed_event}
 * table in the same Postgres database. Binds lazily to {@link FeedLogs} when {@link Feeds#start()}
 * runs so registration order between publisher and consumer does not matter.
 */
final class PublishedTopicSource<E>
    implements ReverseCursorSource<FeedEvent<E>, Long>, Bounded<FeedEvent<E>, Long>, TimeSeekable<Long>, Lag<Long>, Splittable<Long> {

    private final Class<? extends PublishedFeed<E>> publishedFeed;
    private final String publishedName;
    private final StartAt startAt;
    private volatile @Nullable FeedLogSource<E> delegate;

    PublishedTopicSource(Class<? extends PublishedFeed<E>> publishedFeed, StartAt startAt) {
        this.publishedFeed = Objects.requireNonNull(publishedFeed, "publishedFeed");
        this.publishedName = FeedPublication.resolveName(publishedFeed);
        this.startAt = Objects.requireNonNull(startAt, "startAt");
    }

    Class<? extends PublishedFeed<E>> publishedFeed() {
        return publishedFeed;
    }

    String publishedName() {
        return publishedName;
    }

    StartAt startAt() {
        return startAt;
    }

    @SuppressWarnings("unchecked")
    void bind(FeedLogs logs, String consumerFeedName) {
        FeedLogs.Log<E> log = (FeedLogs.Log<E>) logs.requireLog(publishedFeed, consumerFeedName);
        log.addConsumer(consumerFeedName);
        this.delegate = new FeedLogSource<>(log, null);
    }

    private FeedLogSource<E> bound() {
        FeedLogSource<E> d = delegate;
        if (d == null) {
            throw new IllegalStateException("PublishedTopicSource for '" + publishedName + "' has not been bound; call Feeds.start() first");
        }
        return d;
    }

    @Override
    public String description() {
        return "Local published topic '" + publishedName + "'";
    }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) {
        return bound().beginning(partition);
    }

    @Override
    public Long latest(String partition) {
        return bound().latest(partition);
    }

    @Override
    public Long at(String partition, Instant time) {
        return bound().at(partition, time);
    }

    @Override
    public Page<FeedEvent<E>, Long> read(String partition, Long cursor, int max) {
        return bound().read(partition, cursor, max);
    }

    @Override
    public Page<FeedEvent<E>, Long> readBackward(String partition, Long cursor, @Nullable Long stopAfter, int max) {
        return bound().readBackward(partition, cursor, stopAfter, max);
    }

    @Override
    public Long after(String partition, FeedEvent<E> entry) {
        return entry.position();
    }

    @Override
    public java.util.List<Range<Long>> split(String partition, Long from, Long to, int chunks) {
        return Splittable.splitLong(from, to, chunks);
    }

    @Override
    public long behind(String partition, Long cursor) {
        return bound().behind(partition, cursor);
    }
}

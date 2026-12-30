package io.github.khopland.tidemark.spring;

import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;

import io.github.khopland.tidemark.DedupScope;
import io.github.khopland.tidemark.FeedHealthAction;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.WakeMode;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The properties under {@code tidemark}.
 *
 * @param enabled          whether there are feeds at all
 * @param autoStart        whether the feeds start and stop with the application. If not, call {@code Feeds.start()} yourself
 * @param readInBackground whether the feeds are read all the time, or only by {@code Feeds.readDue()}, as in a test
 * @param dataSource       the name of the DataSource bean to use, if the application has several and it isn't the primary one
 * @param schema           the schema for the tables
 * @param migrateSchema    whether the tables are created and updated at the start, or only checked
 * @param lease            how long a partition stays with a node that has died before another reads it
 * @param shutdownTimeout  how long pages may take to finish when the application stops
 * @param keeperInterval   how often new partitions are looked for and what is old is deleted
 * @param maxIdleWait      how long a node sleeps at most when nothing is due, and so may take to notice what others changed
 * @param wakeMode         whether nodes tell each other of changes, on one more connection each, or find them by polling
 * @param defaults         options of every feed, which its handler can change
 * @param feeds            options by the name of the feed, over those of its handler
 * @param metrics          the gauges of tidemark-micrometer
 */
@ConfigurationProperties("tidemark")
public record TidemarkProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("true") boolean autoStart,
    @DefaultValue("true") boolean readInBackground,
    @Nullable String dataSource,
    @DefaultValue("tidemark") String schema,
    @DefaultValue("true") boolean migrateSchema,
    @DefaultValue("30s") Duration lease,
    @DefaultValue("30s") Duration shutdownTimeout,
    @DefaultValue("1m") Duration keeperInterval,
    @DefaultValue("1s") Duration maxIdleWait,
    @DefaultValue("POLL_ONLY") WakeMode wakeMode,
    @DefaultValue Options defaults,
    @DefaultValue Map<String, Options> feeds,
    @DefaultValue Metrics metrics,
    @DefaultValue Dev dev
) {

    /**
     * @param enabled     whether there are gauges for lag, failures and dead letters
     * @param interval    how long to wait before the feeds are asked again
     * @param lagInterval how long to wait before the sources are asked for their lag again, or as long as {@code interval} if
     *                    it isn't set. Zero for never
     */
    public record Metrics(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("15s") Duration interval,
        @Nullable Duration lagInterval
    ) {}

    /**
     * Local development settings (only active when Spring Boot DevTools is on the classpath or {@code tidemark.dev.enabled=true}).
     *
     * @param enabled                   explicitly enable dev features when DevTools is not on the classpath
     * @param fastTimings               auto-tune lease (5s), shutdown (2s), and poll interval (1s) for fast hot-restarts
     * @param retryDeadLettersOnRestart automatically retry dead letters after a local hot-restart
     * @param studioEnabled             auto-mount local-only Tidemark Studio UI at {@code studioPath}
     * @param studioPath                mount path for the local Studio UI (default {@code /tidemark/studio})
     */
    public record Dev(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("true") boolean fastTimings,
        @DefaultValue("false") boolean retryDeadLettersOnRestart,
        @DefaultValue("true") boolean studioEnabled,
        @DefaultValue("/tidemark/studio") String studioPath
    ) {}

    /**
     * Options of a feed. Those that are not set stay as they are. See {@link FeedOptions}.
     *
     * @param pageSize               how many entries are handled in one transaction
     * @param pollInterval           how long a partition with nothing new waits before it is read again
     * @param maxPollInterval        the longest that becomes for a partition that has had nothing new for long
     * @param concurrency            how many partitions each node reads at a time
     * @param poisonPolicy           what happens to an entry whose handler fails
     * @param startPaused            whether the feed is paused when it is new
     * @param dedupRetention         how long deduplication keys are kept after they were last seen
     * @param dedupScope             how long deduplication keys count
     * @param retryBackoff           how long a partition waits after a failure, and twice as long after each one more
     * @param maxRetryBackoff        the longest it waits
     * @param maxConsecutiveFailures pauses a partition after this many failures in a row, or never if it is 0
     * @param healthOnError          what a failing partition does to the health
     * @param healthGracePeriod      how long a partition may fail before that
     * @param healthOnPause          what a pause does to the health
     * @param pauseGracePeriod       how long a pause may last before that
     */
    public record Options(
        @Nullable Integer pageSize,
        @Nullable Duration pollInterval,
        @Nullable Duration maxPollInterval,
        @Nullable Integer concurrency,
        @Nullable PoisonPolicy poisonPolicy,
        @Nullable Boolean startPaused,
        @Nullable Duration dedupRetention,
        @Nullable DedupScope dedupScope,
        @Nullable Duration retryBackoff,
        @Nullable Duration maxRetryBackoff,
        @Nullable Integer maxConsecutiveFailures,
        @Nullable FeedHealthAction healthOnError,
        @Nullable Duration healthGracePeriod,
        @Nullable FeedHealthAction healthOnPause,
        @Nullable Duration pauseGracePeriod
    ) {

        void applyTo(FeedOptions.Builder options) {
            set(pageSize, options::pageSize);
            set(pollInterval, options::pollInterval);
            set(maxPollInterval, options::maxPollInterval);
            set(concurrency, options::concurrency);
            set(poisonPolicy, options::poisonPolicy);
            set(startPaused, options::startPaused);
            set(dedupRetention, options::dedupRetention);
            set(dedupScope, options::dedupScope);
            set(maxConsecutiveFailures, options::maxConsecutiveFailures);
            set(healthOnError, options::healthOnError);
            set(healthGracePeriod, options::healthGracePeriod);
            set(healthOnPause, options::healthOnPause);
            set(pauseGracePeriod, options::pauseGracePeriod);
            if (retryBackoff != null || maxRetryBackoff != null) {
                FeedOptions now = options.build();
                options.retryBackoff(retryBackoff != null ? retryBackoff : now.retryBackoff(),
                    maxRetryBackoff != null ? maxRetryBackoff : now.maxRetryBackoff());
            }
        }

        private static <T> void set(@Nullable T value, Consumer<? super T> option) {
            if (value != null) {
                option.accept(value);
            }
        }
    }
}

package io.github.khopland.tidemark;

import java.lang.reflect.Type;
import java.time.Duration;
import java.util.Collection;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.sql.DataSource;

/**
 * Extension point allowing optional modules (such as {@code tidemark-publish}) to plug into
 * {@link Feeds}'s lifecycle, keeper schedule, wakeups, and test resets without adding tables or
 * dependencies to {@code tidemark-core}.
 */
public interface FeedExtension {

    /** Services exposed by {@link Feeds} to an attached {@link FeedExtension}. */
    interface Host {

        /** The configured Postgres schema name. */
        String schema();

        /** Whether {@link Feeds} is configured to migrate its schema automatically on start. */
        boolean migrateSchema();

        /** The primary {@link DataSource} used by {@link Feeds}. */
        DataSource dataSource();

        /** The test clock offset supplier configured on {@link Feeds}. */
        Supplier<Duration> clockOffset();

        /** Registers a regular feed spec before {@link Feeds#start()}. */
        <E> void register(FeedSpec<E> spec);

        /**
         * Registers a sink-relay feed spec before {@link Feeds#start()}. Relays disallow
         * {@link PoisonPolicy#DEAD_LETTER}, {@link FeedClient#skipFailing()}, and {@link FeedClient#inject}.
         */
        <E> void registerRelay(FeedSpec<E> spec);

        /** Registers a {@link FeedContext} object factory before {@link Feeds#start()}. */
        <T> void context(Class<T> type, Function<FeedContext, ? extends T> maker);

        /** Wakes the named feeds immediately (including cross-node LISTEN/NOTIFY when enabled). */
        void wake(Collection<String> feedNames);

        /** Returns the {@link FeedAdmin} of the running {@link Feeds} instance. */
        FeedAdmin admin();

        /** Returns the {@link Feeds} instance once started. */
        Feeds feeds();
    }

    /** Called while {@link Feeds} is being built, before {@link Feeds#start()}. */
    default void onBuild(Host host) {}

    /** Called during {@link Feeds#start()}, after core schema migration and before opening sources. */
    default void onStart(Host host) {}

    /** Called periodically by the background keeper thread. */
    default void onKeep(Host host) {}

    /** Called during {@link Feeds#resetForTests()} to wipe extension tables and re-seed rows. */
    default void onResetForTests(Host host) {}

    /** Called during {@link Feeds#close()}. */
    default void onClose() {}

    // -------------------------------------------------------------------------
    // Shared helpers for extensions so naming/schema rules stay consistent
    // -------------------------------------------------------------------------

    /** True when the calling thread is currently executing inside a Tidemark feed handler. */
    static boolean isHandling() {
        return Feed.HANDLING.isBound();
    }

    /** Validates a feed or publication name against Tidemark's naming pattern. */
    static String checkName(String name, Object from) {
        return Feed.checkName(name, from);
    }

    /** Validates a Postgres schema name against Tidemark's schema naming pattern. */
    static String checkSchema(String schema) {
        return FeedSchema.checkName(schema);
    }

    /** Resolves the persisted kebab-case or {@link FeedName} name of {@code type}. */
    static String resolveName(Class<?> type, Class<?> root) {
        return Names.of(type, root);
    }

    /** Resolves the single type argument of {@code target} implemented by {@code type}. */
    static Type typeArgument(Class<?> type, Class<?> target) {
        return Names.argument(type, target);
    }
}

package io.github.khopland.tidemark;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single multiplexed Postgres {@code LISTEN} thread per JVM for sub-10ms cross-node wakeups.
 *
 * <p>Automatically degrades to polling if the underlying JDBC connection does not unwrap to
 * Postgres's {@code PGConnection} (or is behind a transaction pooler that breaks {@code LISTEN}).
 */
final class WakeListener implements AutoCloseable {

    static final String CHANNEL = "tidemark_wake";
    private static final int NOTIFICATION_WAIT_MILLIS = 5_000;
    private static final int MAX_CONSECUTIVE_FAILURES = 3;
    private static final Duration RECONNECT_DELAY = Duration.ofSeconds(2);
    private static final Logger log = LoggerFactory.getLogger(WakeListener.class);

    private final DataSource dataSource;
    private final String channel;
    private final Runnable onWake;
    private final AtomicBoolean active = new AtomicBoolean();
    private volatile boolean open = true;
    private final Thread thread;

    WakeListener(DataSource dataSource, String schema, Runnable onWake) {
        this.dataSource = dataSource;
        this.channel = CHANNEL + "_" + schema;
        this.onWake = onWake;
        this.thread = Thread.ofVirtual().name("tidemark-listen").unstarted(this::listenLoop);
    }

    String channel() {
        return channel;
    }

    void start() {
        thread.start();
    }

    /** True when the listener is currently connected and receiving Postgres notifications. */
    boolean isListening() {
        return active.get();
    }

    private void listenLoop() {
        Class<?> pgConnectionClass;
        Method getNotifications;
        try {
            pgConnectionClass = Class.forName("org.postgresql.PGConnection");
            getNotifications = pgConnectionClass.getMethod("getNotifications", int.class);
        } catch (ReflectiveOperationException e) {
            log.info("PostgreSQL PGConnection not available ({}); falling back to POLL_ONLY wakeups", e.getMessage());
            return;
        }
        int consecutiveFailures = 0;
        while (open) {
            try (Connection conn = dataSource.getConnection()) {
                if (!conn.isWrapperFor(pgConnectionClass)) {
                    log.info("DataSource does not unwrap to PGConnection; falling back to POLL_ONLY wakeups");
                    return;
                }
                Object pg = conn.unwrap(pgConnectionClass);
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("LISTEN " + channel);
                }
                consecutiveFailures = 0;
                active.set(true);
                log.debug("Listening for cross-node wakeups on Postgres channel {}", channel);
                while (open && !conn.isClosed()) {
                    Object[] notifications = (Object[]) getNotifications.invoke(pg, NOTIFICATION_WAIT_MILLIS);
                    if (notifications != null && notifications.length > 0) {
                        onWake.run();
                    }
                }
            } catch (Throwable t) {
                active.set(false);
                if (!open) {
                    return;
                }
                consecutiveFailures++;
                if (consecutiveFailures >= MAX_CONSECUTIVE_FAILURES) {
                    log.info("Postgres LISTEN on {} failed {} times ({}); degrading to POLL_ONLY wakeups",
                        channel, consecutiveFailures, t.getMessage());
                    return;
                }
                log.debug("Postgres LISTEN on {} interrupted; reconnecting", channel, t);
                try {
                    Thread.sleep(RECONNECT_DELAY);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            } finally {
                active.set(false);
            }
        }
    }

    @Override
    public void close() {
        open = false;
        active.set(false);
        thread.interrupt();
    }
}

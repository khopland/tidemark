package io.github.khopland.tidemark;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** What handling a page writes, committed with the position. It has no connection until something needs one. */
final class FeedTx implements AutoCloseable {

    /** A point to go back to. */
    record Mark(Savepoint savepoint, int afterCommit, int afterCompletion) {}

    private static final Logger log = LoggerFactory.getLogger(FeedTx.class);

    private final DataSource dataSource;
    private boolean durable;
    private final List<FeedContext.SqlWork> beforeCommit = new ArrayList<>();
    private final List<Runnable> afterCommit = new ArrayList<>();
    private final List<Consumer<Boolean>> afterCompletion = new ArrayList<>();
    private @Nullable Connection conn;
    private boolean autoCommit;
    private boolean didCommit;

    /** @param durable whether the page cannot be read again. One that can may be lost in a crash, with the position after it */
    FeedTx(DataSource dataSource, boolean durable) {
        this.dataSource = dataSource;
        this.durable = durable;
    }

    boolean durable() {
        return durable;
    }

    /** The connection, for SQL of the handler, which commits as the application expects. */
    Connection forHandler() throws SQLException {
        durable = true;
        return connection();
    }

    void beforeCommit(FeedContext.SqlWork work) {
        beforeCommit.add(work);
    }

    void afterCommit(Runnable action) {
        afterCommit.add(action);
    }

    void afterCompletion(Consumer<Boolean> action) {
        afterCompletion.add(action);
    }

    /** Whether something is to run once this has committed. */
    boolean hasCallbacks() {
        return !afterCommit.isEmpty() || !afterCompletion.isEmpty();
    }

    /** The connection, or null while nothing has needed one. */
    @Nullable Connection opened() {
        return conn;
    }

    Connection connection() throws SQLException {
        Connection c = conn;
        if (c == null) {
            conn = c = dataSource.getConnection();
            autoCommit = c.getAutoCommit();
            c.setAutoCommit(false);
        }
        return c;
    }

    /** Does the work that the handler left for later, where it still can be undone with the entries that it is for. */
    void flush() throws Exception {
        while (!beforeCommit.isEmpty()) {
            beforeCommit.removeFirst().run(connection());
        }
    }

    Mark mark() throws SQLException {
        return new Mark(connection().setSavepoint(), afterCommit.size(), afterCompletion.size());
    }

    void undo(Mark mark) throws SQLException {
        connection().rollback(mark.savepoint());
        beforeCommit.clear();
        afterCommit.subList(mark.afterCommit(), afterCommit.size()).clear();
        List<Consumer<Boolean>> undone = List.copyOf(afterCompletion.subList(mark.afterCompletion(), afterCompletion.size()));
        afterCompletion.subList(mark.afterCompletion(), afterCompletion.size()).clear();
        fireCompletion(undone, false);
    }

    void commit() throws SQLException {
        if (conn != null) {
            conn.commit();
        }
        didCommit = true;
    }

    /** To be called once this is closed, so that nothing holds the connection meanwhile. */
    void committed() {
        for (Runnable action : afterCommit) {
            try {
                action.run();
            } catch (Throwable t) {
                Failures.rethrowFatal(t);
                log.warn("Failed after the commit of a page of a feed, which stays committed", t);
            }
        }
        fireCompletion(afterCompletion, true);
        afterCompletion.clear();
    }

    /** Rolls back what was not committed. */
    @Override
    public void close() throws SQLException {
        try {
            try (Connection c = conn) {
                if (c != null && !c.isClosed()) {
                    try {
                        c.rollback();
                    } finally {
                        Db.restoreAutoCommit(c, autoCommit);
                    }
                }
            }
        } finally {
            if (!didCommit && !afterCompletion.isEmpty()) {
                List<Consumer<Boolean>> callbacks = List.copyOf(afterCompletion);
                afterCompletion.clear();
                fireCompletion(callbacks, false);
            }
        }
    }

    private static void fireCompletion(List<Consumer<Boolean>> callbacks, boolean committed) {
        for (Consumer<Boolean> action : callbacks) {
            try {
                action.accept(committed);
            } catch (Throwable t) {
                Failures.rethrowFatal(t);
                log.warn("Failed in afterCompletion(committed={}) of a page of a feed", committed, t);
            }
        }
    }
}

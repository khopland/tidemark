package io.github.khopland.feedmark;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** What handling a page writes, committed with the position. It has no connection until something needs one. */
final class FeedTx implements AutoCloseable {

    /** A point to go back to. */
    record Mark(Savepoint savepoint, int afterCommit) {}

    private static final Logger log = LoggerFactory.getLogger(FeedTx.class);

    private final DataSource dataSource;
    private boolean durable;
    private final List<FeedContext.SqlWork> beforeCommit = new ArrayList<>();
    private final List<Runnable> afterCommit = new ArrayList<>();
    private @Nullable Connection conn;
    private boolean autoCommit;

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
        return new Mark(connection().setSavepoint(), afterCommit.size());
    }

    void undo(Mark mark) throws SQLException {
        connection().rollback(mark.savepoint());
        beforeCommit.clear();
        afterCommit.subList(mark.afterCommit(), afterCommit.size()).clear();
    }

    void commit() throws SQLException {
        if (conn != null) {
            conn.commit();
        }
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
    }

    /** Rolls back what was not committed. */
    @Override
    public void close() throws SQLException {
        try (Connection c = conn) {
            if (c != null && !c.isClosed()) {
                try {
                    c.rollback();
                } finally {
                    Db.restoreAutoCommit(c, autoCommit);
                }
            }
        }
    }
}

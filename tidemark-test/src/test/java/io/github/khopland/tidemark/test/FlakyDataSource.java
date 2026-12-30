package io.github.khopland.tidemark.test;

import java.io.PrintWriter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import javax.sql.DataSource;

/** Connections that can be cut, as when a node loses the network, or that lose the answer to a commit or wait for it. */
final class FlakyDataSource implements DataSource {

    private final DataSource dataSource;
    private final Set<Connection> open = ConcurrentHashMap.newKeySet();
    private volatile boolean cut;
    private volatile boolean loseCommitAnswer;
    private volatile boolean delayCommitAnswer;
    private volatile boolean interruptedCommit;
    private final AtomicInteger opened = new AtomicInteger();

    FlakyDataSource(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /** Breaks all connections, and lets none be opened until {@link #restore}. */
    void cut() {
        cut = true;
        open.forEach(conn -> {
            try {
                conn.abort(Runnable::run);
            } catch (SQLException ignored) {
                // broken already
            }
        });
    }

    void restore() {
        cut = false;
    }

    /** The next transaction commits, but whoever committed it gets an error. */
    void loseNextCommitAnswer() {
        loseCommitAnswer = true;
    }

    /** The next transaction commits, but the answer comes only when other threads have opened two connections since. */
    void delayNextCommitAnswer() {
        delayCommitAnswer = true;
    }

    /** Whether who waited for an answer that was delayed was interrupted, which breaks the connection of a virtual thread. */
    boolean interruptedCommit() {
        return interruptedCommit;
    }

    private void delay() throws SQLException {
        int two = opened.get() + 2;
        try {
            FailoverTest.await(() -> opened.get() >= two);
        } catch (InterruptedException e) {
            interruptedCommit = true;
            throw new SQLException("Interrupted while committing", "08006", e);
        }
    }

    @Override
    public Connection getConnection() throws SQLException {
        opened.incrementAndGet();
        if (cut) {
            throw new SQLException("The network is down", "08001");
        }
        Connection conn = dataSource.getConnection();
        open.add(conn);
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class}, (_, method, args) -> {
            if (method.getName().equals("close")) {
                open.remove(conn);
            }
            Object result;
            try {
                result = method.invoke(conn, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            if (method.getName().equals("commit") && loseCommitAnswer) {
                loseCommitAnswer = false;
                conn.abort(Runnable::run);
                throw new SQLException("Lost the connection while committing", "08006");
            }
            if (method.getName().equals("commit") && delayCommitAnswer) {
                delayCommitAnswer = false;
                delay();
            }
            return result;
        });
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return getConnection();
    }

    @Override
    public PrintWriter getLogWriter() throws SQLException {
        return dataSource.getLogWriter();
    }

    @Override
    public void setLogWriter(PrintWriter out) throws SQLException {
        dataSource.setLogWriter(out);
    }

    @Override
    public void setLoginTimeout(int seconds) throws SQLException {
        dataSource.setLoginTimeout(seconds);
    }

    @Override
    public int getLoginTimeout() throws SQLException {
        return dataSource.getLoginTimeout();
    }

    @Override
    public Logger getParentLogger() {
        return Logger.getGlobal();
    }

    @Override
    public <T> T unwrap(Class<T> type) throws SQLException {
        return dataSource.unwrap(type);
    }

    @Override
    public boolean isWrapperFor(Class<?> type) throws SQLException {
        return dataSource.isWrapperFor(type);
    }
}

package io.github.khopland.tidemark.spring;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

import javax.sql.DataSource;

import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.TransactionBinding;

import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Appends events in the {@code @Transactional} method that is running. If its transaction is not on the database of the feeds,
 * an append throws, as the event would be there even if the method fails; use {@link PublishedFeed#in} with {@link
 * TransactionBinding#NONE} if that is fine.
 *
 * <p>In a callback that runs after the commit, as a {@code @TransactionalEventListener} does, the event is appended at once.
 * For that the binding has to {@link #watch} the transaction manager, as is done for those that are beans.
 */
public final class SpringTransactionBinding implements TransactionBinding {

    private final DataSource dataSource;

    /** @param dataSource the one of the feeds, or one around it */
    public SpringTransactionBinding(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /**
     * Lets appends tell whether a transaction of this manager has committed already. Without it, an append in a callback
     * after the commit is lost, unless there was another before it.
     */
    public static void watch(ConfigurableTransactionManager transactionManager) {
        transactionManager.addListener(new TransactionExecutionListener() {
            @Override
            public void afterBegin(TransactionExecution transaction, @Nullable Throwable failure) {
                if (failure == null && TransactionSynchronizationManager.isSynchronizationActive()) {
                    CommitMark.current();
                }
            }
        });
    }

    @Override
    public boolean join(Work work) throws SQLException {
        if (!TransactionSynchronizationManager.isSynchronizationActive() || !TransactionSynchronizationManager.isActualTransactionActive()
            || !CommitMark.current().join()) {
            return false;
        }
        DataSource bound = bound();
        if (bound == null) {
            throw new IllegalStateException("The transaction " + TransactionSynchronizationManager.getCurrentTransactionName()
                + " is not on the database of the feeds, so an event can't be appended in it. Use the transaction manager of that database, or"
                + " append with in(TransactionBinding.NONE), which commits at once");
        }
        Connection connection = DataSourceUtils.getConnection(bound);
        try {
            work.run(connection);
        } finally {
            DataSourceUtils.releaseConnection(connection, bound);
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                work.wakeReaders(true);
            }
        });
        return true;
    }

    /** The DataSource that the transaction has a connection of, if it leads to the database of the feeds. */
    private @Nullable DataSource bound() {
        DataSource own = target(dataSource);
        return TransactionSynchronizationManager.getResourceMap().entrySet().stream()
            .filter(entry -> entry.getValue() instanceof ConnectionHolder)
            .map(entry -> entry.getKey() instanceof DataSource source ? source : null)
            .filter(source -> source != null && same(target(source), own))
            .findFirst().orElse(null);
    }

    /** What Spring's own proxies are around. */
    private static DataSource target(DataSource source) {
        DataSource target = source;
        while (target instanceof DelegatingDataSource proxy && proxy.getTargetDataSource() != null) {
            target = proxy.getTargetDataSource();
        }
        return target;
    }

    private static boolean same(DataSource a, DataSource b) {
        return a.equals(b) || wraps(a, b) || wraps(b, a);
    }

    /** Whether a proxy that isn't Spring's, such as one that logs statements, says that it is around the target. */
    private static boolean wraps(DataSource proxy, DataSource target) {
        try {
            return proxy.isWrapperFor(target.getClass()) && target.equals(proxy.unwrap(target.getClass()));
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }
}

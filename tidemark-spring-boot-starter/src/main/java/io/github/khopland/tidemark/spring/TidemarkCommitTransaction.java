package io.github.khopland.tidemark.spring;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedContext;

import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.SimpleConnectionHandle;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionSynchronizationUtils;

/**
 * Bridges a Tidemark page's {@link FeedContext#connection()} into Spring's
 * {@link TransactionSynchronizationManager} so injected Spring {@code JdbcClient},
 * {@code JdbcTemplate}, and Spring Data JDBC repositories execute on the page's transaction
 * without acquiring a second pool connection — committing or rolling back atomically with the
 * feed cursor.
 *
 * <p>JPA/Hibernate repositories cannot join this JDBC-only connection because they operate through
 * an {@code EntityManagerHolder} and would commit or roll back in a separate transaction. If a JPA
 * {@code EntityManagerHolder} is bound during {@link #run(FeedContext, Runnable)}, this class fails
 * fast with an {@link IllegalStateException}.
 */
public final class TidemarkCommitTransaction {

    private static final String JPA_ENTITY_MANAGER_HOLDER = "org.springframework.orm.jpa.EntityManagerHolder";

    private final DataSource dataSource;

    public TidemarkCommitTransaction(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /**
     * Runs {@code action} with {@code ctx.connection()} bound to Spring's transaction synchronization
     * context so Spring JDBC and Spring Data JDBC repositories share the feed page's transaction.
     */
    public void run(FeedContext ctx, Runnable action) {
        Objects.requireNonNull(ctx, "ctx");
        Objects.requireNonNull(action, "action");
        call(ctx, () -> {
            action.run();
            return null;
        });
    }

    /**
     * Runs {@code action} with {@code ctx.connection()} bound to Spring's transaction synchronization
     * context, returning its result.
     */
    public <T extends @Nullable Object> T call(FeedContext ctx, Supplier<T> action) {
        Objects.requireNonNull(ctx, "ctx");
        Objects.requireNonNull(action, "action");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            return action.get();
        }
        Map<Object, Object> resourcesBefore = new HashMap<>(TransactionSynchronizationManager.getResourceMap());
        if (hasEntityManagerHolder(resourcesBefore)) {
            throw jpaEntityManagerInPageTx();
        }
        Connection nonClosing = nonClosing(ctx.connection());
        ConnectionHolder holder = new ActiveConnectionHolder(nonClosing);
        holder.requested();

        List<DataSource> boundKeys = new ArrayList<>(4);
        boolean initializedSync = false;
        try {
            for (DataSource candidate : unwrapChain(dataSource)) {
                if (!TransactionSynchronizationManager.hasResource(candidate)) {
                    TransactionSynchronizationManager.bindResource(candidate, holder);
                    boundKeys.add(candidate);
                }
            }
            TransactionSynchronizationManager.setActualTransactionActive(true);
            if (!TransactionSynchronizationManager.isSynchronizationActive()) {
                TransactionSynchronizationManager.initSynchronization();
                initializedSync = true;
            }
            T result = action.get();
            if (hasEntityManagerHolder(TransactionSynchronizationManager.getResourceMap())) {
                throw jpaEntityManagerInPageTx();
            }
            if (initializedSync && !holder.isRollbackOnly()) {
                TransactionSynchronizationUtils.triggerBeforeCommit(false);
            }
            if (holder.isRollbackOnly()) {
                throw new UnexpectedRollbackException("Transaction rolled back because it has been marked as rollback-only");
            }
            return result;
        } finally {
            if (initializedSync) {
                TransactionSynchronizationUtils.triggerBeforeCompletion();
                List<TransactionSynchronization> callbacks = TransactionSynchronizationManager.getSynchronizations();
                TransactionSynchronizationManager.clearSynchronization();
                if (!callbacks.isEmpty()) {
                    ctx.afterCompletion(committed -> completed(callbacks, committed));
                }
            }
            TransactionSynchronizationManager.setActualTransactionActive(false);
            for (DataSource key : boundKeys) {
                TransactionSynchronizationManager.unbindResourceIfPossible(key);
            }
        }
    }

    @SuppressWarnings("ReferenceEquality")
    private static Connection nonClosing(Connection delegate) {
        return (Connection) Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> switch (method.getName()) {
                case "close" -> null;
                case "equals" -> args != null && proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                case "toString" -> "TidemarkCommitConnection[" + delegate + "]";
                default -> {
                    try {
                        yield method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw Objects.requireNonNullElse(e.getCause(), e);
                    }
                }
            });
    }

    private static boolean hasEntityManagerHolder(Map<Object, Object> resources) {
        for (Object value : resources.values()) {
            if (isEntityManagerHolder(value)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isEntityManagerHolder(@Nullable Object resource) {
        if (resource == null) {
            return false;
        }
        @Nullable Class<?> type = resource.getClass();
        while (type != null) {
            if (JPA_ENTITY_MANAGER_HOLDER.equals(type.getName())) {
                return true;
            }
            type = type.getSuperclass();
        }
        return false;
    }

    private static IllegalStateException jpaEntityManagerInPageTx() {
        return new IllegalStateException(
            "A JPA/Hibernate EntityManager (EntityManagerHolder) was bound inside TidemarkCommitTransaction. "
                + "JPA/Hibernate cannot join Tidemark's JDBC page connection and would commit or roll back in a "
                + "separate transaction, breaking atomic cursor advancement. Use JdbcClient, JdbcTemplate, or "
                + "Spring Data JDBC inside TidemarkCommitTransaction.");
    }

    private static void completed(List<TransactionSynchronization> callbacks, boolean committed) {
        try {
            if (committed) {
                TransactionSynchronizationUtils.invokeAfterCommit(callbacks);
            }
        } finally {
            TransactionSynchronizationUtils.invokeAfterCompletion(callbacks,
                committed ? TransactionSynchronization.STATUS_COMMITTED : TransactionSynchronization.STATUS_ROLLED_BACK);
        }
    }

    private static List<DataSource> unwrapChain(DataSource ds) {
        List<DataSource> chain = new ArrayList<>(4);
        DataSource current = ds;
        while (current != null && !containsIdentity(chain, current)) {
            chain.add(current);
            if (current instanceof DelegatingDataSource delegating) {
                current = delegating.getTargetDataSource();
            } else {
                current = null;
            }
        }
        return chain;
    }

    @SuppressWarnings("ReferenceEquality")
    private static boolean containsIdentity(List<DataSource> list, DataSource target) {
        for (DataSource item : list) {
            if (item == target) {
                return true;
            }
        }
        return false;
    }

    private static final class ActiveConnectionHolder extends ConnectionHolder {
        ActiveConnectionHolder(Connection connection) {
            super(new SimpleConnectionHandle(connection));
            setTransactionActive(true);
        }
    }
}

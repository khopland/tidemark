package io.github.khopland.tidemark.spring;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import javax.sql.DataSource;

import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.TransactionBinding;
import io.github.khopland.tidemark.test.TestDatabase;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurationPackages;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.LazyConnectionDataSourceProxy;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ExtendWith(OutputCaptureExtension.class)
final class SpringTransactionBindingTest {

    interface Events extends PublishedFeed<String> {}

    private final TestDatabase database = TestDatabase.empty();
    private final TestDatabase other = TestDatabase.empty();

    private final ApplicationContextRunner app = new ApplicationContextRunner()
        .withInitializer(ctx -> AutoConfigurationPackages.register(
            (BeanDefinitionRegistry) ctx.getBeanFactory(), getClass().getPackageName()))
        .withConfiguration(AutoConfigurations.of(TidemarkPublishAutoConfiguration.class, TidemarkAutoConfiguration.class))
        .withBean("dataSource", DataSource.class, database::dataSource, definition -> definition.setDestroyMethodName(""))
        .withUserConfiguration(Config.class);

    @Configuration
    static class Config {
        @Bean
        DataSourceTransactionManager transactionManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        FeedPublication<String> events() {
            return FeedPublication.of(Events.class);
        }
    }

    @AfterEach
    void drop() {
        database.close();
        other.close();
    }

    /** Looks from outside the transaction. */
    private final DataSource outside = database.newPool(1);

    private List<String> stored() {
        return new JdbcTemplate(outside).queryForList("SELECT convert_from(payload, 'UTF8') FROM tidemark.feed_event ORDER BY 1", String.class);
    }

    private static void afterCommit(Runnable action) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }

    @Test
    void anEventIsThereIfTheTransactionIs() {
        app.run(ctx -> {
            Events events = ctx.getBean(Events.class);
            TransactionTemplate tx = new TransactionTemplate(ctx.getBean(DataSourceTransactionManager.class));
            tx.executeWithoutResult(_ -> {
                events.append(null, "committed");
                assertThat(stored()).isEmpty();
            });
            tx.executeWithoutResult(status -> {
                events.append(null, "undone");
                status.setRollbackOnly();
            });
            events.append(null, "without");
            assertThat(stored()).containsExactly("committed", "without");
            assertThat(database.dataSource().getHikariPoolMXBean().getActiveConnections()).isZero();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anEventOfACallbackAfterTheCommitIsAppendedAtOnce(boolean anotherBefore) {
        app.run(ctx -> {
            Events events = ctx.getBean(Events.class);
            new TransactionTemplate(ctx.getBean(DataSourceTransactionManager.class)).executeWithoutResult(_ -> {
                afterCommit(() -> events.append(null, "late"));
                if (anotherBefore) {
                    events.append(null, "before");
                }
            });
            assertThat(stored()).containsExactlyElementsOf(anotherBefore ? List.of("before", "late") : List.of("late"));
        });
    }

    @Test
    void saysSoIfAnEventMayBeLost(CapturedOutput output) {
        app.run(ctx -> {
            Events events = ctx.getBean(Events.class);
            DataSourceTransactionManager unwatched = new DataSourceTransactionManager(database.dataSource());
            new TransactionTemplate(unwatched).executeWithoutResult(_ -> afterCommit(() -> events.append(null, "late")));
        });
        assertThat(output).contains("SpringTransactionBinding.watch(transactionManager)");
    }

    @Test
    void refusesATransactionOfAnotherDatabase() {
        app.run(ctx -> {
            Events events = ctx.getBean(Events.class);
            new TransactionTemplate(new DataSourceTransactionManager(other.dataSource())).executeWithoutResult(_ -> {
                assertThatThrownBy(() -> events.append(null, "lost?")).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("not on the database of the feeds");
                events.in(TransactionBinding.NONE).append(null, "at once");
            });
            assertThat(stored()).containsExactly("at once");
        });
    }

    /** A proxy that only JDBC knows as one, as those that log statements are. */
    private static final class Logging extends AbstractDataSource {

        private final DataSource target;

        Logging(DataSource target) {
            this.target = target;
        }

        @Override
        public Connection getConnection() throws SQLException {
            return target.getConnection();
        }

        @Override
        public Connection getConnection(String user, String password) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T unwrap(Class<T> type) throws SQLException {
            return type.isInstance(target) ? type.cast(target) : super.unwrap(type);
        }

        @Override
        public boolean isWrapperFor(Class<?> type) throws SQLException {
            return type.isInstance(target) || super.isWrapperFor(type);
        }
    }

    @Test
    void joinsThroughProxies() {
        app.run(ctx -> {
            Events events = ctx.getBean(Events.class);
            for (DataSource around : List.of(new LazyConnectionDataSourceProxy(database.dataSource()), new Logging(database.dataSource()),
                new LazyConnectionDataSourceProxy(new Logging(database.dataSource())))) {
                new TransactionTemplate(new DataSourceTransactionManager(around)).executeWithoutResult(status -> {
                    events.append(null, "undone");
                    status.setRollbackOnly();
                });
            }
            assertThat(stored()).isEmpty();
        });
    }
}

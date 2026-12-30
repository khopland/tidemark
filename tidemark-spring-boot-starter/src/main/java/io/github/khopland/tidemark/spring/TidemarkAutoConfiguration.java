package io.github.khopland.tidemark.spring;

import java.sql.Connection;
import java.util.Objects;

import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedExtension;
import io.github.khopland.tidemark.FeedObserver;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;

/**
 * Makes the {@link Feeds} of the application from its {@link FeedSpec}, {@link FeedExtension},
 * and {@link FeedObserver} beans, and starts and stops them with it.
 */
@AutoConfiguration(
    after = TidemarkObservabilityAutoConfiguration.class,
    afterName = {
        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
        "org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration"
    }
)
@ConditionalOnBean(DataSource.class)
@ConditionalOnProperty(name = "tidemark.enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(TidemarkProperties.class)
public class TidemarkAutoConfiguration {

    static DataSource resolveDataSource(TidemarkProperties properties, BeanFactory beans) {
        String name = properties.dataSource();
        DataSource dataSource = name != null ? beans.getBean(name, DataSource.class) : beans.getBean(DataSource.class);
        while (dataSource instanceof TransactionAwareDataSourceProxy proxy) {
            dataSource = Objects.requireNonNull(proxy.getTargetDataSource());
        }
        return dataSource;
    }

    @Bean
    @ConditionalOnMissingBean
    public Feeds feeds(
        TidemarkProperties properties, BeanFactory beans,
        ObjectProvider<FeedExtension> extensions,
        ObjectProvider<FeedObserver> observers,
        ObjectProvider<FeedsCustomizer> customizers
    ) {
        DataSource own = resolveDataSource(properties, beans);
        Feeds.Builder builder = Feeds.builder(own)
            .schema(properties.schema())
            .migrateSchema(properties.migrateSchema())
            .readInBackground(properties.readInBackground())
            .lease(properties.lease())
            .shutdownTimeout(properties.shutdownTimeout())
            .keeperInterval(properties.keeperInterval())
            .maxIdleWait(properties.maxIdleWait())
            .wakeMode(properties.wakeMode())
            .context(JdbcTemplate.class, ctx -> new JdbcTemplate(only(ctx.connection())))
            .context(JdbcClient.class, ctx -> JdbcClient.create(only(ctx.connection())))
            .defaultFeedOptions(properties.defaults()::applyTo);
        properties.feeds().forEach((feed, options) -> builder.overrideFeedOptions(feed, options::applyTo));
        extensions.orderedStream().forEach(builder::extension);
        observers.orderedStream().forEach(builder::observer);
        customizers.orderedStream().forEach(customizer -> customizer.customize(builder));
        return builder.build();
    }

    private static DataSource only(Connection connection) {
        return new SingleConnectionDataSource(connection, true);
    }

    @Bean
    @ConditionalOnMissingBean
    public TidemarkCommitTransaction tidemarkCommitTransaction(TidemarkProperties properties, BeanFactory beans) {
        String name = properties.dataSource();
        DataSource dataSource = name != null ? beans.getBean(name, DataSource.class) : beans.getBean(DataSource.class);
        return new TidemarkCommitTransaction(dataSource);
    }

    @Bean
    SmartInitializingSingleton tidemarkRegistrar(
        Feeds feeds,
        ObjectProvider<FeedSpec<?>> specs
    ) {
        return () -> specs.orderedStream().forEach(feeds::register);
    }

    @Bean
    FeedsLifecycle tidemarkLifecycle(Feeds feeds, TidemarkProperties properties) {
        return new FeedsLifecycle(feeds, properties.autoStart());
    }
}

package io.github.khopland.tidemark.spring;

import java.sql.Connection;
import java.util.Objects;

import javax.sql.DataSource;

import io.github.khopland.tidemark.EventCodecs;
import io.github.khopland.tidemark.FeedDefinition;
import io.github.khopland.tidemark.FeedObserver;
import io.github.khopland.tidemark.FeedPublication;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.JacksonEventCodecs;
import io.github.khopland.tidemark.TransactionBinding;
import io.github.khopland.tidemark.UpcasterRegistry;

import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.ConfigurableTransactionManager;
import tools.jackson.databind.json.JsonMapper;

/**
 * Makes the {@link Feeds} of the application from its {@link FeedSpec}, {@link FeedDefinition},
 * {@link FeedPublication}, {@link UpcasterRegistry} and {@link FeedObserver} beans, and starts and
 * stops them with it.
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
@Import(PublishedFeedRegistrar.class)
public class TidemarkAutoConfiguration {

    /** Events as JSON, written by the {@link JsonMapper} of the application. */
    @ConditionalOnClass(JsonMapper.class)
    static class Json {
        @Bean
        @ConditionalOnMissingBean(EventCodecs.class)
        EventCodecs tidemarkEventCodecs(ObjectProvider<JsonMapper> mapper) {
            JsonMapper own = mapper.getIfAvailable();
            return own != null ? new JacksonEventCodecs(own) : new JacksonEventCodecs();
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public Feeds feeds(
        TidemarkProperties properties, BeanFactory beans, ObjectProvider<EventCodecs> codecs,
        ObjectProvider<UpcasterRegistry> upcasters,
        ObjectProvider<TransactionBinding> transactions, ObjectProvider<FeedObserver> observers, ObjectProvider<FeedsCustomizer> customizers
    ) {
        String name = properties.dataSource();
        DataSource dataSource = name != null ? beans.getBean(name, DataSource.class) : beans.getBean(DataSource.class);
        while (dataSource instanceof TransactionAwareDataSourceProxy proxy) {
            dataSource = Objects.requireNonNull(proxy.getTargetDataSource());
        }
        DataSource own = dataSource;
        Feeds.Builder builder = Feeds.builder(own)
            .schema(properties.schema())
            .migrateSchema(properties.migrateSchema())
            .readInBackground(properties.readInBackground())
            .lease(properties.lease())
            .shutdownTimeout(properties.shutdownTimeout())
            .keeperInterval(properties.keeperInterval())
            .wakeMode(properties.wakeMode())
            .codecs(codecs.getIfAvailable(() -> EventCodecs.PLAIN))
            .upcasters(upcasters.getIfAvailable(UpcasterRegistry::empty))
            .transactions(transactions.getIfAvailable(() -> new SpringTransactionBinding(own)))
            .context(JdbcTemplate.class, ctx -> new JdbcTemplate(only(ctx.connection())))
            .context(JdbcClient.class, ctx -> JdbcClient.create(only(ctx.connection())))
            .defaultFeedOptions(properties.defaults()::applyTo);
        properties.feeds().forEach((feed, options) -> builder.overrideFeedOptions(feed, options::applyTo));
        observers.orderedStream().forEach(builder::observer);
        customizers.orderedStream().forEach(customizer -> customizer.customize(builder));
        return builder.build();
    }

    private static DataSource only(Connection connection) {
        return new SingleConnectionDataSource(connection, true);
    }

    @Bean
    SmartInitializingSingleton tidemarkRegistrar(
        Feeds feeds,
        ObjectProvider<FeedSpec<?>> specs,
        ObjectProvider<FeedDefinition<?>> definitions,
        ObjectProvider<FeedPublication<?>> publications,
        ObjectProvider<ConfigurableTransactionManager> transactionManagers
    ) {
        return () -> {
            specs.orderedStream().forEach(feeds::register);
            definitions.orderedStream().forEach(feeds::register);
            publications.orderedStream().forEach(feeds::register);
            transactionManagers.stream().forEach(SpringTransactionBinding::watch);
        };
    }

    @Bean
    FeedsLifecycle tidemarkLifecycle(Feeds feeds, TidemarkProperties properties) {
        return new FeedsLifecycle(feeds, properties.autoStart());
    }
}

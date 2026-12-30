package io.github.khopland.tidemark.spring;

import javax.sql.DataSource;

import io.github.khopland.tidemark.publish.EventCodecs;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.JacksonEventCodecs;
import io.github.khopland.tidemark.publish.PublishedFeeds;
import io.github.khopland.tidemark.publish.TransactionBinding;
import io.github.khopland.tidemark.publish.UpcasterRegistry;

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
import org.springframework.transaction.ConfigurableTransactionManager;
import tools.jackson.databind.json.JsonMapper;

/**
 * Auto-configures {@link PublishedFeeds} and {@link io.github.khopland.tidemark.publish.PublishedFeed}
 * beans only when {@code tidemark-publish} is on the classpath, so feed-only applications never create
 * publishing tables.
 */
@AutoConfiguration(
    before = TidemarkAutoConfiguration.class,
    afterName = {
        "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration",
        "org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration"
    }
)
@ConditionalOnClass(PublishedFeeds.class)
@ConditionalOnBean(DataSource.class)
@ConditionalOnProperty(name = "tidemark.enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(TidemarkProperties.class)
@Import(PublishedFeedRegistrar.class)
public class TidemarkPublishAutoConfiguration {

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
    public PublishedFeeds publishedFeeds(
        TidemarkProperties properties,
        BeanFactory beans,
        ObjectProvider<EventCodecs> codecs,
        ObjectProvider<UpcasterRegistry> upcasters,
        ObjectProvider<TransactionBinding> transactions,
        ObjectProvider<PublishedFeedsCustomizer> customizers
    ) {
        DataSource own = TidemarkAutoConfiguration.resolveDataSource(properties, beans);
        PublishedFeeds.Builder builder = PublishedFeeds.builder(own)
            .schema(properties.schema())
            .migrateSchema(properties.migrateSchema())
            .codecs(codecs.getIfAvailable(() -> EventCodecs.PLAIN))
            .upcasters(upcasters.getIfAvailable(UpcasterRegistry::empty))
            .transactions(transactions.getIfAvailable(() -> new SpringTransactionBinding(own)));
        customizers.orderedStream().forEach(customizer -> customizer.customize(builder));
        return builder.build();
    }

    @Bean
    SmartInitializingSingleton tidemarkPublishRegistrar(
        PublishedFeeds publishedFeeds,
        ObjectProvider<FeedPublication<?>> publications,
        ObjectProvider<ConfigurableTransactionManager> transactionManagers
    ) {
        return () -> {
            publications.orderedStream().forEach(publishedFeeds::register);
            transactionManagers.stream().forEach(SpringTransactionBinding::watch);
        };
    }
}

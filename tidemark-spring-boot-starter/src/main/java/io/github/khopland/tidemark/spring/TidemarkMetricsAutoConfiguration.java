package io.github.khopland.tidemark.spring;

import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.micrometer.FeedMetrics;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/** The gauges of {@code tidemark-micrometer}, which Spring Boot adds to the registries, as it does every {@code MeterBinder}. */
@AutoConfiguration(
    after = TidemarkAutoConfiguration.class,
    afterName = "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration"
)
@ConditionalOnClass(FeedMetrics.class)
@ConditionalOnBean({Feeds.class, MeterRegistry.class})
@ConditionalOnProperty(name = "tidemark.metrics.enabled", havingValue = "true", matchIfMissing = true)
public class TidemarkMetricsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    FeedMetrics feedMetrics(Feeds feeds, TidemarkProperties properties) {
        return new FeedMetrics(feeds, properties.metrics().interval(), properties.metrics().lagInterval());
    }
}

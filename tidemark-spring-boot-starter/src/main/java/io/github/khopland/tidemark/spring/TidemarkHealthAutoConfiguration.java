package io.github.khopland.tidemark.spring;

import io.github.khopland.tidemark.Feeds;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.context.annotation.Bean;

/** The health of the feeds, if the application has Actuator. {@code management.health.feeds.enabled=false} turns it off. */
@AutoConfiguration(after = TidemarkAutoConfiguration.class)
@ConditionalOnClass(AbstractHealthIndicator.class)
@ConditionalOnBean(Feeds.class)
@ConditionalOnProperty(name = "management.health.feeds.enabled", havingValue = "true", matchIfMissing = true)
public class TidemarkHealthAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    FeedsHealthIndicator feedsHealthIndicator(Feeds feeds) {
        return new FeedsHealthIndicator(feeds);
    }
}

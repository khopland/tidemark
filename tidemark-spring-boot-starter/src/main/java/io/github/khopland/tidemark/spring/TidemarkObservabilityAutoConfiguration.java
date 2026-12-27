package io.github.khopland.tidemark.spring;

import io.github.khopland.tidemark.micrometer.MicrometerFeedObserver;
import io.github.khopland.tidemark.micrometer.ObservationFeedObserver;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/** The observers of {@code tidemark-micrometer}, if the application has that and a registry. The feeds take them when they are made. */
@AutoConfiguration(
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration"
    }
)
@ConditionalOnClass(MicrometerFeedObserver.class)
@ConditionalOnProperty(name = "tidemark.enabled", havingValue = "true", matchIfMissing = true)
public class TidemarkObservabilityAutoConfiguration {

    @Bean
    @ConditionalOnBean(MeterRegistry.class)
    @ConditionalOnMissingBean
    MicrometerFeedObserver tidemarkMeters(MeterRegistry registry) {
        return new MicrometerFeedObserver(registry);
    }

    @Bean
    @ConditionalOnBean(ObservationRegistry.class)
    @ConditionalOnMissingBean
    ObservationFeedObserver tidemarkObservations(ObservationRegistry registry) {
        return new ObservationFeedObserver(registry);
    }
}

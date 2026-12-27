package io.github.khopland.tidemark.spring;

import io.github.khopland.tidemark.Feeds;

/**
 * A bean that changes the {@link Feeds.Builder} before the {@link Feeds} are made, such as to give events headers. Runs after
 * the {@code tidemark.*} properties are applied, in {@link org.springframework.core.annotation.Order @Order}.
 */
@FunctionalInterface
public interface FeedsCustomizer {

    void customize(Feeds.Builder builder);
}

package io.github.khopland.tidemark.spring;

import io.github.khopland.tidemark.publish.PublishedFeeds;

/** Customizes the auto-configured {@link PublishedFeeds} before it is built. */
@FunctionalInterface
public interface PublishedFeedsCustomizer {
    void customize(PublishedFeeds.Builder builder);
}

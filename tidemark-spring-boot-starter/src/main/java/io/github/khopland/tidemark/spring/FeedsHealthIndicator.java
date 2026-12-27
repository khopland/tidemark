package io.github.khopland.tidemark.spring;

import io.github.khopland.tidemark.FeedHealth;
import io.github.khopland.tidemark.Feeds;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

/**
 * {@link Feeds#health()} for the health endpoint, with what is wrong as details. A {@code DEGRADED} feed counts as up, unless
 * {@code management.endpoint.health.status} says otherwise. All nodes say the same, so don't make it part of the liveness probe.
 */
public final class FeedsHealthIndicator extends AbstractHealthIndicator {

    private final Feeds feeds;

    public FeedsHealthIndicator(Feeds feeds) {
        super("The health of the feeds could not be told");
        this.feeds = feeds;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        FeedHealth health = feeds.health();
        builder.status(switch (health.status()) {
            case UP -> Status.UP;
            case DEGRADED -> new Status("DEGRADED");
            case DOWN -> Status.DOWN;
            case STOPPED -> Status.UNKNOWN;
        });
        if (!health.problems().isEmpty()) {
            builder.withDetail("problems", health.problems());
        }
        if (health.error() != null) {
            builder.withDetail("error", health.error());
        }
    }
}

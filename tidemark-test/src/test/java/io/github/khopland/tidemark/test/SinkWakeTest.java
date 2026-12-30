package io.github.khopland.tidemark.test;

import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** An append wakes the sinks of its feed, which would otherwise poll after an hour. */
@Timeout(60)
final class SinkWakeTest {

    interface Signals extends PublishedFeed<String> {}

    private final BlockingQueue<String> sent = new LinkedBlockingQueue<>();
    @RegisterExtension
    final FeedTester tester = FeedTester.of((feeds, ds) -> feeds.readInBackground(true)
        .defaultFeedOptions(o -> o.pollInterval(Duration.ofHours(1)))
        .extension(PublishedFeeds.builder(ds)
            .publish(FeedPublication.of(Signals.class).to("queue", events -> events.forEach(event -> sent.add(event.value()))))
            .build()));

    @Test
    void everyAppendWakesTheSinks() throws Exception {
        Signals signals = tester.feeds().extension(PublishedFeeds.class).orElseThrow().publisher(Signals.class);
        for (int i = 0; i < 20; i++) {
            signals.append(null, "alone " + i);
            assertThat(sent.poll(20, TimeUnit.SECONDS)).isEqualTo("alone " + i);
        }
        try (Connection conn = tester.dataSource().getConnection()) {
            signals.on(conn).append(null, "on a connection");
        }
        assertThat(sent.poll(20, TimeUnit.SECONDS)).isEqualTo("on a connection");
    }
}

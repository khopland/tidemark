package io.github.khopland.tidemark.test;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.github.khopland.tidemark.publish.FeedFormat;
import io.github.khopland.tidemark.publish.FeedPage;
import io.github.khopland.tidemark.publish.FeedPublication;
import io.github.khopland.tidemark.publish.PublishedFeed;
import io.github.khopland.tidemark.publish.PublishedFeeds;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** A published feed that nothing reads for a while, as one without sinks, while many events are appended. */
@Timeout(60)
final class UnreadPublishedFeedTest {

    interface Readings extends PublishedFeed<String> {}

    /** The values, and how far the feed is numbered and deleted. */
    private static final FeedFormat<String> VALUES = new FeedFormat<>() {
        @Override
        public String contentType() {
            return "text/plain";
        }

        @Override
        public byte[] render(FeedPage<String> page) {
            return (page.trimmed() + ".." + page.last() + ": " + page.events().stream().map(event -> event.value())
                .collect(Collectors.joining(" "))).getBytes(StandardCharsets.UTF_8);
        }
    };

    @RegisterExtension
    final FeedTester tester = FeedTester.of((feeds, ds) -> feeds
        .extension(PublishedFeeds.builder(ds)
            .publish(FeedPublication.of(Readings.class).serve("/readings", VALUES).eventsPerDocument(2))
            .build()));

    @Test
    void theNewestDocumentHasTheNewestEventsHoweverManyWereAppended() {
        PublishedFeeds published = tester.feeds().extension(PublishedFeeds.class).orElseThrow();
        published.publisher(Readings.class).appendAll(IntStream.range(0, 12_000).mapToObj(i -> "v" + i).toList(), _ -> null);
        assertThat(document(published)).isEqualTo("0..12000: v11999 v11998");
    }

    private String document(PublishedFeeds published) {
        return new String(published.serve("/readings", URI.create("https://example.test/readings"), null).orElseThrow().body(),
            StandardCharsets.UTF_8);
    }
}

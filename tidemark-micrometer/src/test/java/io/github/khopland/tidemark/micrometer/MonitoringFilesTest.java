package io.github.khopland.tidemark.micrometer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedName;
import io.github.khopland.tidemark.FeedObserver;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.tidemark.test.FeedTester;
import io.github.khopland.tidemark.test.MemoryFeed;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** The dashboard and the alerts may only use meters and tags that there are, and the docs name all of them. */
final class MonitoringFilesTest {

    private static final Pattern SERIES = Pattern.compile("\\b(tidemark_feed_\\w+)(?:\\{([^}]*)})?");
    private static final Pattern MATCHER = Pattern.compile("(\\w+)=~?\\\\?\"([^\"\\\\]*)");
    private static final Pattern GROUPING = Pattern.compile("\\bby \\(([^)]*)\\)");
    private static final Pattern METER = Pattern.compile("(?m)^\\| `(tidemark\\.[a-z.]+)`");
    /** What Prometheus adds to each series. */
    private static final Set<String> TARGET_LABELS = Set.of("job", "instance");

    @FeedName("numbers")
    private record Numbers() implements FeedHandler<Integer> {

        @Override
        public FeedSource source() {
            return MemoryFeed.<Integer>of().append(1);
        }

        @Override
        public void onEntry(Integer entry, FeedContext context) {}
    }

    @RegisterExtension
    final FeedTester tester = FeedTester.of(new Numbers());

    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private String scraped = "";

    @BeforeEach
    void recordEverything() {
        MicrometerFeedObserver observer = new MicrometerFeedObserver(registry);
        for (FeedObserver.PollOutcome outcome : FeedObserver.PollOutcome.values()) {
            observer.onPollCompleted(new FeedObserver.Poll("numbers", "0", false, outcome, 1, 1, 1, 1, 1));
        }
        tester.read();
        try (FeedMetrics metrics = new FeedMetrics(tester.feeds(), Duration.ofHours(1))) {
            metrics.bindTo(registry);
            metrics.refresh();
            scraped = registry.scrape();
        }
    }

    @Test
    void theDashboardOnlyAsksForWhatIsThere() throws IOException {
        assertKnown("grafana-dashboard.json", 10);
    }

    @Test
    void theAlertsOnlyAskForWhatIsThere() throws IOException {
        assertKnown("prometheus-alerts.yml", 6);
    }

    @Test
    void theDocsNameEveryMeter() throws IOException {
        Set<String> documented = METER.matcher(Files.readString(Path.of("../docs/monitoring.md"))).results()
            .map(match -> match.group(1)).collect(Collectors.toSet());
        assertThat(documented).isEqualTo(registry.getMeters().stream().map(meter -> meter.getId().getName()).collect(Collectors.toSet()));
    }

    /** Checks the names of series, the tags they are filtered by with their values, and the tags they are grouped by. */
    private void assertKnown(String file, int atLeast) throws IOException {
        String text = Files.readString(Path.of("../monitoring", file));
        List<MatchResult> series = SERIES.matcher(text).results().toList();
        assertThat(series.stream().map(match -> match.group(1)).distinct()).hasSizeGreaterThanOrEqualTo(atLeast);
        assertThat(series).allSatisfy(match -> {
            List<String> samples = scraped.lines()
                .filter(line -> line.startsWith(match.group(1) + "{") || line.startsWith(match.group(1) + " ")).toList();
            assertThat(samples).as(match.group(1)).isNotEmpty();
            if (match.group(2) != null) {
                MATCHER.matcher(match.group(2)).results().filter(tag -> !TARGET_LABELS.contains(tag.group(1))).forEach(tag ->
                    assertThat(samples).as(match.group()).anyMatch(sample -> sample.contains(tag.group(1) + "=\"")
                        && (tag.group(2).startsWith("$") || sample.contains(tag.group(1) + "=\"" + tag.group(2) + "\""))));
            }
        });
        assertThat(GROUPING.matcher(text).results().flatMap(match -> List.of(match.group(1).split(", ", -1)).stream()).distinct())
            .allSatisfy(tag -> assertThat(TARGET_LABELS.contains(tag) || scraped.contains(tag + "=\"")).as(tag).isTrue());
    }
}

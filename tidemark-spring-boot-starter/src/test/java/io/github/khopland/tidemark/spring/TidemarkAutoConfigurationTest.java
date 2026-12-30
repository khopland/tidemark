package io.github.khopland.tidemark.spring;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import javax.sql.DataSource;

import io.github.khopland.tidemark.DedupScope;
import io.github.khopland.tidemark.Feed;
import io.github.khopland.tidemark.FeedHealthAction;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.micrometer.FeedMetrics;
import io.github.khopland.tidemark.micrometer.MicrometerFeedObserver;
import io.github.khopland.tidemark.micrometer.ObservationFeedObserver;
import io.github.khopland.tidemark.test.MemoryFeed;
import io.github.khopland.tidemark.test.TestDatabase;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;

import static org.assertj.core.api.Assertions.assertThat;

final class TidemarkAutoConfigurationTest {

    private final TestDatabase database = TestDatabase.empty();

    private final ApplicationContextRunner app = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(TidemarkAutoConfiguration.class, TidemarkHealthAutoConfiguration.class,
            TidemarkMetricsAutoConfiguration.class, TidemarkObservabilityAutoConfiguration.class, MetricsAutoConfiguration.class))
        .withBean("dataSource", DataSource.class, database::dataSource, definition -> definition.setDestroyMethodName(""))
        .withUserConfiguration(Config.class);

    private JdbcTemplate jdbc;

    @BeforeEach
    void createTable() {
        jdbc = new JdbcTemplate(database.dataSource());
        jdbc.execute("CREATE TABLE seen (entry text, how text)");
    }

    @AfterEach
    void drop() {
        database.close();
    }

    @Configuration
    static class Config {
        @Bean
        NumbersFeed numbersFeed() {
            return new NumbersFeed();
        }

        @Bean
        FeedSpec<String> numbersSpec(NumbersFeed feed) {
            return feed.spec();
        }
    }

    static class NumbersFeed {

        final MemoryFeed<String> source = MemoryFeed.<String>of().append(List.of("one", "two"));
        final List<String> failOn = new CopyOnWriteArrayList<>();

        FeedSpec<String> spec() {
            return FeedSpec.of(NumbersFeed.class)
                .from(source)
                .forEach((entry, ctx) -> {
                    ctx.get(JdbcClient.class).sql("INSERT INTO seen VALUES (?, 'client')").param(entry.value()).update();
                    ctx.get(JdbcTemplate.class).update("INSERT INTO seen VALUES (?, 'template')", entry.value());
                    if (failOn.contains(entry.value())) {
                        throw new IllegalStateException(entry.value());
                    }
                });
        }
    }

    private void await(String sql, Object expected) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!expected.equals(jdbc.queryForObject(sql, expected.getClass())) && System.nanoTime() < end) {
            Thread.sleep(10);
        }
        assertThat(jdbc.queryForObject(sql, expected.getClass())).isEqualTo(expected);
    }

    @Test
    void readsTheFeedsThatAreBeansUntilTheApplicationStops() {
        Feeds[] feeds = new Feeds[1];
        app.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            feeds[0] = ctx.getBean(Feeds.class);
            assertThat(feeds[0].isRunning()).isTrue();
            await("SELECT count(*) FROM seen", 4L);
            ctx.stop();
            assertThat(feeds[0].isRunning()).isFalse();
            ctx.start(); // as Spring's tests do with a context that is used again
            ctx.getBean(NumbersFeed.class).source.append("three");
            feeds[0].pollNow();
            await("SELECT count(*) FROM seen", 6L);
        });
        assertThat(feeds[0].isRunning()).isFalse();
    }

    @Test
    void whatAHandlerWritesWithSpringsClientsIsUndoneWithThePage() {
        app.withPropertyValues("tidemark.read-in-background=false").run(ctx -> {
            ctx.getBean(NumbersFeed.class).failOn.add("two");
            Feeds feeds = ctx.getBean(Feeds.class);
            feeds.readDue();
            assertThat(jdbc.queryForList("SELECT entry FROM seen", String.class)).isEmpty();
            Health health = ctx.getBean(FeedsHealthIndicator.class).health();
            assertThat(health.getStatus()).isEqualTo(Status.DOWN);
            assertThat(health.getDetails().get("problems")).asString().contains("numbers").contains("two");
        });
        app.withPropertyValues("tidemark.read-in-background=false", "tidemark.feeds.numbers.poison-policy=dead-letter",
            "tidemark.schema=letters").run(ctx -> {
                ctx.getBean(NumbersFeed.class).failOn.add("two");
                Feeds feeds = ctx.getBean(Feeds.class);
                feeds.readDue();
                assertThat(jdbc.queryForList("SELECT entry FROM seen", String.class)).containsExactly("one", "one");
                assertThat(feeds.feed("numbers").deadLetters(10)).hasSize(1);
            });
    }

    @Test
    void propertiesGoOverTheHandlersOptionsAndCustomizersOverThose() {
        app.withBean(FeedsCustomizer.class, () -> builder -> builder.overrideFeedOptions("numbers", options -> options.concurrency(9)))
            .withPropertyValues(
                "tidemark.auto-start=false", "tidemark.schema=other",
                "tidemark.defaults.dedup-scope=run", "tidemark.defaults.health-on-error=degraded", "tidemark.defaults.max-retry-backoff=8m",
                "tidemark.feeds.numbers.health-on-error=ignore", "tidemark.feeds.numbers.retry-backoff=3s",
                "tidemark.feeds.numbers.concurrency=2", "tidemark.feeds.numbers.poll-interval=1m",
                "tidemark.defaults.max-poll-interval=10m")
            .run(ctx -> {
                Feeds feeds = ctx.getBean(Feeds.class);
                assertThat(feeds.isRunning()).isFalse();
                assertThat(feeds.schema()).isEqualTo("other");
                assertThat(feeds.feeds()).extracting(Feed::name).containsExactly("numbers");
                FeedOptions options = feeds.feeds().getFirst().options();
                assertThat(options.dedupScope()).isEqualTo(DedupScope.RUN);
                assertThat(options.healthOnError()).isEqualTo(FeedHealthAction.IGNORE);
                assertThat(options.retryBackoff()).isEqualTo(Duration.ofSeconds(3));
                assertThat(options.maxRetryBackoff()).isEqualTo(Duration.ofMinutes(8));
                assertThat(options.pollInterval()).isEqualTo(Duration.ofMinutes(1));
                assertThat(options.maxPollInterval()).isEqualTo(Duration.ofMinutes(10));
                assertThat(options.concurrency()).isEqualTo(9);
                assertThat(ctx.getBean(FeedsHealthIndicator.class).health().getStatus()).isEqualTo(Status.UNKNOWN);
            });
    }

    @Test
    void howLongANodeSleepsIsAProperty() {
        app.withPropertyValues("tidemark.max-idle-wait=1ms").run(ctx ->
            assertThat(ctx).getFailure().rootCause().hasMessageContaining("maxIdleWait"));
    }

    @Test
    void aMisspelledFeedFailsTheStart() {
        app.withPropertyValues("tidemark.feeds.nubmers.page-size=5").run(ctx ->
            assertThat(ctx).getFailure().rootCause().hasMessageContaining("unknown feed 'nubmers'"));
    }

    @Test
    void usesTheDataSourceThatIsNamedAndNotItsTransactions() {
        app.withBean("proxied", DataSource.class, () -> new TransactionAwareDataSourceProxy(database.dataSource()))
            .run(ctx -> assertThat(ctx).getFailure().rootCause().hasMessageContaining("dataSource,proxied"));
        app.withBean("proxied", DataSource.class, () -> new TransactionAwareDataSourceProxy(database.dataSource()))
            .withPropertyValues("tidemark.data-source=proxied")
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                await("SELECT count(*) FROM seen", 4L);
            });
    }

    @Test
    void metersAndObservationsAreThereIfTheirRegistriesAre() {
        app.withBean(SimpleMeterRegistry.class).withBean(ObservationRegistry.class, ObservationRegistry::create).run(ctx -> {
            assertThat(ctx).hasSingleBean(MicrometerFeedObserver.class).hasSingleBean(ObservationFeedObserver.class);
            await("SELECT count(*) FROM seen", 4L);
            ctx.getBean(FeedMetrics.class).refresh();
            SimpleMeterRegistry registry = ctx.getBean(SimpleMeterRegistry.class);
            assertThat(registry.get(FeedMetrics.LAG).tag("feed", "numbers").gauges()).hasSize(1);
            assertThat(registry.get(MicrometerFeedObserver.INGESTED).tag("feed", "numbers").counter().count()).isEqualTo(2);
        });
        app.withBean(SimpleMeterRegistry.class).withPropertyValues("tidemark.metrics.lag-interval=0s").run(ctx -> {
            ctx.getBean(FeedMetrics.class).refresh();
            SimpleMeterRegistry registry = ctx.getBean(SimpleMeterRegistry.class);
            assertThat(registry.find(FeedMetrics.LAG).gauges()).isEmpty();
            assertThat(registry.find(FeedMetrics.FAILING).gauges()).isNotEmpty();
        });
        app.withBean(SimpleMeterRegistry.class).withPropertyValues("tidemark.metrics.enabled=false").run(ctx ->
            assertThat(ctx).hasSingleBean(MicrometerFeedObserver.class).doesNotHaveBean(FeedMetrics.class));
        app.run(ctx -> assertThat(ctx).doesNotHaveBean(MicrometerFeedObserver.class).doesNotHaveBean(FeedMetrics.class));
    }

    @Test
    void worksWithoutWhatIsOptional() {
        app.withConfiguration(AutoConfigurations.of(TidemarkPublishAutoConfiguration.class))
            .withClassLoader(new FilteredClassLoader("io.micrometer", "io.github.khopland.tidemark.micrometer",
                "io.github.khopland.tidemark.publish", "io.github.khopland.tidemark.web",
                "tools.jackson", "org.springframework.boot.health", "org.springframework.web"))
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                await("SELECT count(*) FROM seen", 4L);
                List<String> tables = jdbc.queryForList(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'tidemark' ORDER BY tablename", String.class);
                assertThat(tables).containsExactly("feed", "feed_issue", "feed_schema_version", "feed_seen_key");
            });
    }

    @Test
    void nothingIsThereIfItIsTurnedOffOrThereIsNoDatabase() {
        app.withPropertyValues("tidemark.enabled=false").run(ctx ->
            assertThat(ctx).hasNotFailed().doesNotHaveBean(Feeds.class).doesNotHaveBean(FeedsHealthIndicator.class));
        new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(TidemarkAutoConfiguration.class))
            .run(ctx -> assertThat(ctx).hasNotFailed().doesNotHaveBean(Feeds.class));
    }
}

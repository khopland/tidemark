package io.github.khopland.tidemark.spring;

import java.time.Duration;
import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.test.MemoryFeed;
import io.github.khopland.tidemark.test.TestDatabase;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

final class TidemarkDevToolsTest {

    private final TestDatabase database = TestDatabase.empty();

    private final ApplicationContextRunner app = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(TidemarkDevToolsAutoConfiguration.class, TidemarkAutoConfiguration.class))
        .withBean("dataSource", DataSource.class, database::dataSource, def -> def.setDestroyMethodName(""))
        .withUserConfiguration(Config.class);

    @AfterEach
    void close() {
        database.close();
    }

    @Configuration
    static class Config {
        @Bean
        FeedSpec<String> orders() {
            return FeedSpec.named("orders").from(MemoryFeed.<String>of()).forEach((_, _) -> {});
        }
    }

    @Test
    void devModeIsOffByDefaultWithoutDevTools() {
        app.withPropertyValues("tidemark.auto-start=false").run(ctx -> {
            assertThat(ctx).doesNotHaveBean("tidemarkDevFastTimings");
            assertThat(ctx).doesNotHaveBean("tidemarkDevStudioRoutes");
            assertThat(ctx).doesNotHaveBean("tidemarkDevMcpRoute");
        });
    }

    @Test
    void devModeTunesPollIntervalAndMountsLocalStudioAndOptInMcp() {
        app.withPropertyValues(
            "tidemark.auto-start=false",
            "tidemark.dev.enabled=true",
            "tidemark.dev.mcp-enabled=true"
        ).run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).hasBean("tidemarkDevFastTimings");
            assertThat(ctx).hasBean("tidemarkDevStudioRoutes");
            assertThat(ctx).hasBean("tidemarkDevMcpRoute");
            Feeds feeds = ctx.getBean(Feeds.class);
            assertThat(feeds.feeds().getFirst().options().pollInterval()).isEqualTo(Duration.ofSeconds(1));
        });
    }
}

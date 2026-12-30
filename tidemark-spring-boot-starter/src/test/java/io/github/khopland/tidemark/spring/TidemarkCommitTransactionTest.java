package io.github.khopland.tidemark.spring;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.test.MemoryFeed;
import io.github.khopland.tidemark.test.TestDatabase;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests {@link TidemarkCommitTransaction} and authenticated {@link StudioEndpoints}. */
final class TidemarkCommitTransactionTest {

    private final TestDatabase database = TestDatabase.empty();
    private JdbcTemplate jdbc;

    private final ApplicationContextRunner app = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(TidemarkAutoConfiguration.class))
        .withBean("dataSource", DataSource.class, database::dataSource, def -> def.setDestroyMethodName(""))
        .withUserConfiguration(Config.class);

    @BeforeEach
    void setUp() {
        jdbc = new JdbcTemplate(database.dataSource());
        jdbc.execute("CREATE TABLE spring_tx_items (val text PRIMARY KEY)");
    }

    @AfterEach
    void tearDown() {
        database.close();
    }

    @Configuration
    static class Config {
        @Bean
        JdbcClient jdbcClient(DataSource dataSource) {
            return JdbcClient.create(dataSource);
        }

        @Bean
        TxService txService(JdbcClient jdbcClient) {
            return new TxService(jdbcClient);
        }

        @Bean
        MemoryFeed<String> txSource() {
            return MemoryFeed.of();
        }

        @Bean
        FeedSpec<String> txFeed(MemoryFeed<String> txSource, TidemarkCommitTransaction tx, TxService service) {
            return FeedSpec.named("tx-feed")
                .from(txSource)
                .forEach((entry, ctx) -> tx.run(ctx, () -> service.handle(entry.value())));
        }
    }

    static final class TxService {
        private final JdbcClient jdbcClient;
        final AtomicBoolean failNext = new AtomicBoolean();
        final List<String> syncEvents = new CopyOnWriteArrayList<>();

        TxService(JdbcClient jdbcClient) {
            this.jdbcClient = jdbcClient;
        }

        void handle(String value) {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isTrue();
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    syncEvents.add("afterCommit:" + value);
                }

                @Override
                public void afterCompletion(int status) {
                    syncEvents.add("afterCompletion:" + value + ":" + status);
                }
            });
            jdbcClient.sql("INSERT INTO spring_tx_items (val) VALUES (?)").param(value).update();
            if (failNext.get()) {
                throw new IllegalStateException("simulated failure for " + value);
            }
        }
    }

    @Test
    void injectedJdbcClientCommitsAndRollsBackAtomicallyWithFeedCursorAndFiresSynchronizations() {
        app.withPropertyValues("tidemark.read-in-background=false").run(ctx -> {
            assertThat(ctx).hasNotFailed().hasSingleBean(TidemarkCommitTransaction.class);
            Feeds feeds = ctx.getBean(Feeds.class);
            MemoryFeed<String> source = ctx.getBean(MemoryFeed.class);
            TxService service = ctx.getBean(TxService.class);

            // 1) Failure rolls back injected JdbcClient write AND cursor, firing afterCompletion(ROLLED_BACK)
            source.append("v1");
            service.failNext.set(true);
            feeds.readDue();

            assertThat(jdbc.queryForList("SELECT val FROM spring_tx_items", String.class)).isEmpty();
            assertThat(feeds.feed("tx-feed").status().partitions().getFirst().cursor()).isEqualTo("0");
            assertThat(service.syncEvents).containsExactly(
                "afterCompletion:v1:" + TransactionSynchronization.STATUS_ROLLED_BACK);

            // 2) Recovery commits injected JdbcClient write AND cursor, firing afterCommit + afterCompletion(COMMITTED)
            service.syncEvents.clear();
            service.failNext.set(false);
            feeds.feed("tx-feed").pollNow();
            feeds.readDue();

            assertThat(jdbc.queryForList("SELECT val FROM spring_tx_items", String.class)).containsExactly("v1");
            assertThat(feeds.feed("tx-feed").status().partitions().getFirst().cursor()).isEqualTo("1");
            assertThat(service.syncEvents).containsExactly(
                "afterCommit:v1",
                "afterCompletion:v1:" + TransactionSynchronization.STATUS_COMMITTED);
        });
    }

    @Test
    void studioEndpointsUseAuthenticatedPrincipalAndCustomResolverOverSpoofedQueryParam() {
        app.withPropertyValues("tidemark.read-in-background=false").run(ctx -> {
            Feeds feeds = ctx.getBean(Feeds.class);
            RouterFunction<ServerResponse> routes = StudioEndpoints.routes(feeds, "/tidemark/studio");

            MockHttpServletRequest pauseReq = new MockHttpServletRequest("POST", "/tidemark/studio/api/feeds/tx-feed/pause");
            pauseReq.setParameter("by", "spoofed");
            pauseReq.setParameter("reason", "deploy");
            pauseReq.setUserPrincipal(() -> "operator-1");

            ServerRequest serverReq = ServerRequest.create(pauseReq, List.of());
            var handler = routes.route(serverReq).orElseThrow();
            ServerResponse response = handler.handle(serverReq);
            assertThat(response.statusCode().value()).isEqualTo(200);
            assertThat(feeds.feed("tx-feed").status().pausedBy()).isEqualTo("operator-1");

            // Custom resolver extracts actor from header on a pause action
            RouterFunction<ServerResponse> custom = StudioEndpoints.routes(feeds, "/ops",
                req -> req.headers().firstHeader("X-Operator"));
            MockHttpServletRequest customPauseReq = new MockHttpServletRequest("POST", "/ops/api/feeds/tx-feed/pause");
            customPauseReq.addHeader("X-Operator", "jwt-sub-99");
            customPauseReq.setParameter("reason", "window");
            ServerRequest customServerReq = ServerRequest.create(customPauseReq, List.of());
            assertThat(custom.route(customServerReq).orElseThrow().handle(customServerReq).statusCode().value()).isEqualTo(200);
            assertThat(feeds.feed("tx-feed").status().pausedBy()).isEqualTo("jwt-sub-99");

            // Verify history recorded both authenticated actors
            MockHttpServletRequest histReq = new MockHttpServletRequest("GET", "/ops/api/feeds/tx-feed/history");
            ServerRequest histServerReq = ServerRequest.create(histReq, List.of());
            ServerResponse histResp = custom.route(histServerReq).orElseThrow().handle(histServerReq);
            assertThat(histResp.statusCode().value()).isEqualTo(200);
            assertThat(feeds.feed("tx-feed").history(10)).extracting(h -> h.detail())
                .contains("operator-1: deploy", "jwt-sub-99: window");
            assertThat(new String(
                new io.github.khopland.tidemark.studio.TidemarkStudio(feeds)
                    .handle("GET", "/api/feeds/tx-feed/history", java.util.Map.of()).body(),
                StandardCharsets.UTF_8)).contains("operator-1: deploy").contains("jwt-sub-99: window");
        });
    }
}

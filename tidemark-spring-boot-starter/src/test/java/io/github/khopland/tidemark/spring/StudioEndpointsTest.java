package io.github.khopland.tidemark.spring;

import javax.sql.DataSource;

import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.test.MemoryFeed;
import io.github.khopland.tidemark.test.TestDatabase;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.filter.ForwardedHeaderFilter;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Studio does what the page asks for, and not what other sites do, with the login or from the machine of whoever visits them. */
final class StudioEndpointsTest {

    private static final String PAUSE = "/feeds/orders/pause";

    private static TestDatabase database;

    @BeforeAll
    static void createDatabase() {
        database = TestDatabase.empty();
    }

    @AfterAll
    static void dropDatabase() {
        database.close();
    }

    @Test
    void anActionFromThePageIsDone() {
        mounted((mvc, feeds) -> {
            mvc.perform(action(PAUSE).header("Sec-Fetch-Site", "same-origin")).andExpect(status().isOk());
            assertThat(paused(feeds)).isTrue();
            // Without Sec-Fetch-Site, as over plain HTTP. A proxy that ends TLS may leave the scheme as it is
            mvc.perform(action("/feeds/orders/resume").header(HttpHeaders.ORIGIN, "https://Ops.example")).andExpect(status().isOk());
            assertThat(paused(feeds)).isFalse();
        });
    }

    @Test
    void anActionFromAScriptIsDone() {
        mounted((mvc, feeds) -> {
            mvc.perform(action(PAUSE)).andExpect(status().isOk());
            assertThat(paused(feeds)).isTrue();
        });
    }

    @Test
    void anActionFromAnotherSiteIsRefused() {
        mounted((mvc, feeds) -> {
            for (String site : new String[] {"cross-site", "same-site"}) {
                mvc.perform(action(PAUSE).header("Sec-Fetch-Site", site).header(HttpHeaders.ORIGIN, "http://ops.example"))
                    .andExpect(status().isForbidden()).andExpect(jsonPath("$.error").value("Sent from another site"));
            }
            for (String origin : new String[] {"https://evil.example", "http://ops.example:8080", "null", "not an address"}) {
                mvc.perform(action(PAUSE).header(HttpHeaders.ORIGIN, origin)).andExpect(status().isForbidden());
            }
            assertThat(paused(feeds)).isFalse();
        });
    }

    /** A link to Studio from another site is fine. To show it there, for somebody to click on, is not. */
    @Test
    void anotherSiteCanLinkToThePageButNotShowIt() {
        mounted((mvc, _) -> mvc.perform(get("http://ops.example/ops/studio").header("Sec-Fetch-Site", "cross-site"))
            .andExpect(status().isOk()).andExpect(header().string("X-Frame-Options", "SAMEORIGIN")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"localhost", "localhost:8080", "shop.localhost:8080", "127.0.0.1:8080", "[::1]:8080"})
    void theLocalStudioAnswersToLocalNames(String host) {
        local(mvc -> mvc.perform(get("http://" + host + "/tidemark/studio/api/overview").header(HttpHeaders.HOST, host))
            .andExpect(status().isOk()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"evil.example", "evil.example:8080", "localhost.evil.example", "127.0.0.1.evil.example", "evillocalhost"})
    void theLocalStudioAnswersToNoOtherName(String host) {
        local(mvc -> {
            mvc.perform(get("http://" + host + "/tidemark/studio/api/overview").header(HttpHeaders.HOST, host))
                .andExpect(status().isForbidden());
            // To the browser, a site whose name points here is the same site
            mvc.perform(post("http://" + host + "/tidemark/studio/api/feeds/orders/reset").header(HttpHeaders.HOST, host)
                .header("Sec-Fetch-Site", "same-origin")).andExpect(status().isForbidden());
            // Either can hold the real name, when the application reads X-Forwarded-Host
            mvc.perform(get("http://localhost/tidemark/studio/api/overview").header(HttpHeaders.HOST, host)
                .header("X-Forwarded-Host", "localhost")).andExpect(status().isForbidden());
            mvc.perform(get("http://localhost/tidemark/studio/api/overview").header(HttpHeaders.HOST, "localhost")
                .header("X-Forwarded-Host", host)).andExpect(status().isForbidden());
        });
    }

    @Test
    void theLocalStudioAnswersNoOtherMachine() {
        local(mvc -> mvc.perform(get("http://localhost/tidemark/studio").with(request -> {
            request.setRemoteAddr("192.0.2.1");
            return request;
        })).andExpect(status().isForbidden()));
    }

    private static MockHttpServletRequestBuilder action(String action) {
        return post("http://ops.example/ops/studio/api" + action);
    }

    private static boolean paused(Feeds feeds) {
        return feeds.admin().statuses().getFirst().paused();
    }

    private static void mounted(MountedTest test) {
        app().withUserConfiguration(Routes.class).run(ctx -> {
            Feeds feeds = ctx.getBean(Feeds.class);
            feeds.feed("orders").resume();
            test.run(MockMvcBuilders.webAppContextSetup(ctx).build(), feeds);
        });
    }

    private static void local(LocalTest test) {
        app().withPropertyValues("tidemark.dev.enabled=true").run(ctx ->
            test.run(MockMvcBuilders.webAppContextSetup(ctx).addFilters(new ForwardedHeaderFilter()).build()));
    }

    private static WebApplicationContextRunner app() {
        return new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(TidemarkDevToolsAutoConfiguration.class, TidemarkAutoConfiguration.class))
            .withUserConfiguration(Config.class)
            .withPropertyValues("tidemark.read-in-background=false");
    }

    private interface MountedTest {
        void run(MockMvc mvc, Feeds feeds) throws Exception;
    }

    private interface LocalTest {
        void run(MockMvc mvc) throws Exception;
    }

    @Configuration
    static class Routes {
        @Bean
        RouterFunction<ServerResponse> studio(Feeds feeds) {
            return StudioEndpoints.routes(feeds, "/ops/studio");
        }
    }

    @Configuration
    @EnableWebMvc
    static class Config {
        @Bean(destroyMethod = "")
        static DataSource dataSource() {
            return database.dataSource();
        }

        @Bean
        FeedSpec<String> orders() {
            return FeedSpec.named("orders").from(MemoryFeed.<String>of()).forEach((_, _) -> {});
        }
    }
}

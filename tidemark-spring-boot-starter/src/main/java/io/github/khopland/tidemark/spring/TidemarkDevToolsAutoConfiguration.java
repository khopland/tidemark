package io.github.khopland.tidemark.spring;

import java.net.InetAddress;
import java.time.Duration;
import java.util.Locale;
import java.util.regex.Pattern;

import io.github.khopland.tidemark.Feed;
import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.studio.TidemarkStudio;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.http.HttpHeaders;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Local development integration for Spring Boot DevTools (or explicit {@code tidemark.dev.enabled=true}):
 * <ul>
 *   <li>Fast hot-restart timings ({@code lease=5s}, {@code shutdownTimeout=2s}, {@code pollInterval=1s})</li>
 *   <li>Optional automatic dead-letter retry on restart after fixing handler bugs</li>
 *   <li>Loopback-only ({@code 127.0.0.1}/{@code ::1}) local Tidemark Studio UI, at {@code localhost} or a loopback address</li>
 * </ul>
 */
@AutoConfiguration(before = TidemarkAutoConfiguration.class)
@Conditional(TidemarkDevToolsAutoConfiguration.DevModeCondition.class)
public class TidemarkDevToolsAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(TidemarkDevToolsAutoConfiguration.class);

    static final class DevModeCondition extends AnyNestedCondition {
        DevModeCondition() {
            super(ConfigurationPhase.PARSE_CONFIGURATION);
        }

        @ConditionalOnClass(name = "org.springframework.boot.devtools.env.DevToolsPropertyDefaultsPostProcessor")
        static class DevToolsPresent {}

        @ConditionalOnProperty(name = "tidemark.dev.enabled", havingValue = "true")
        static class ExplicitlyEnabled {}
    }

    /** Tunes lease, shutdown, and poll intervals for rapid DevTools hot-restarts. */
    @Bean
    @ConditionalOnProperty(name = "tidemark.dev.fast-timings", havingValue = "true", matchIfMissing = true)
    FeedsCustomizer tidemarkDevFastTimings() {
        return builder -> {
            log.info("Tidemark dev mode active: tuning lease=5s, shutdownTimeout=2s, default pollInterval=1s");
            builder.lease(Duration.ofSeconds(5))
                .shutdownTimeout(Duration.ofSeconds(2))
                .defaultFeedOptions(o -> o.pollInterval(Duration.ofSeconds(1)));
        };
    }

    /** Automatically retries dead letters after a local DevTools restart so code fixes take effect immediately. */
    @Bean
    @ConditionalOnProperty(name = "tidemark.dev.retry-dead-letters-on-restart", havingValue = "true")
    ApplicationListener<ApplicationReadyEvent> tidemarkDevRetryDeadLetters(Feeds feeds) {
        return _ -> {
            if (!feeds.isRunning()) {
                return;
            }
            for (Feed<?> feed : feeds.feeds()) {
                try {
                    int retried = feeds.feed(feed.name()).retryDeadLetters();
                    if (retried > 0) {
                        log.info("Tidemark dev mode: auto-retried {} dead letters on feed '{}'", retried, feed.name());
                    }
                } catch (Exception e) {
                    log.debug("Tidemark dev mode: dead-letter auto-retry skipped for '{}': {}", feed.name(), e.getMessage());
                }
            }
        };
    }

    @ConditionalOnClass({RouterFunction.class, TidemarkStudio.class})
    static class LocalStudio {

        private static final Pattern LOCAL_NAME = Pattern.compile("(.+\\.)?localhost|127(\\.\\d{1,3}){3}|\\[::1]");

        /** Auto-mounts Tidemark Studio on loopback-only requests in local dev mode. */
        @Bean
        @ConditionalOnProperty(name = "tidemark.dev.studio-enabled", havingValue = "true", matchIfMissing = true)
        RouterFunction<ServerResponse> tidemarkDevStudioRoutes(Feeds feeds, TidemarkProperties properties) {
            String path = properties.dev().studioPath();
            log.info("Tidemark dev mode: mounting loopback-only Studio UI at {}", path);
            return StudioEndpoints.routes(feeds, path).filter((request, next) ->
                isLoopback(request) && isAddressedAsLocal(request)
                    ? next.handle(request)
                    : StudioEndpoints.refuse("Only at localhost, from this machine"));
        }

        private static boolean isLoopback(ServerRequest request) {
            return request.remoteAddress()
                .map(addr -> addr.getAddress())
                .map(InetAddress::isLoopbackAddress)
                .orElse(false);
        }

        /**
         * There is no login here, and a request from this machine can still be somebody else's: a site can point its own name at
         * 127.0.0.1, which makes Studio part of that site to the browser, and a tunnel connects from here. Both show in the name.
         */
        private static boolean isAddressedAsLocal(ServerRequest request) {
            // Usually the same, but a filter may take the URI from X-Forwarded-Host, which such a site can set
            String header = request.headers().firstHeader(HttpHeaders.HOST);
            return isLocalName(request.uri().getHost()) && (header == null || isLocalName(header.replaceFirst(":\\d*$", "")));
        }

        private static boolean isLocalName(@Nullable String host) {
            return host != null && LOCAL_NAME.matcher(host.toLowerCase(Locale.ROOT)).matches();
        }
    }
}

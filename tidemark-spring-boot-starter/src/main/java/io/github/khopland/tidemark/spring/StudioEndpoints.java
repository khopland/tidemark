package io.github.khopland.tidemark.spring;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.studio.TidemarkStudio;

import org.springframework.http.HttpHeaders;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Mounts {@link TidemarkStudio} as a Spring MVC {@link RouterFunction} behind your application's
 * security rules.
 */
public final class StudioEndpoints {

    private StudioEndpoints() {}

    /**
     * Routes all requests under {@code basePath} (for example {@code /tidemark/studio}) to
     * {@link TidemarkStudio}. Wrap with a {@link RouterFunction#filter} or Spring Security rules
     * in production.
     */
    public static RouterFunction<ServerResponse> routes(Feeds feeds, String basePath) {
        Objects.requireNonNull(feeds, "feeds");
        String prefix = normalizePrefix(basePath);
        TidemarkStudio studio = new TidemarkStudio(feeds);
        return request -> {
            String path = request.path();
            if (path.equals(prefix) || path.startsWith(prefix + "/")) {
                String relative = path.substring(prefix.length());
                return Optional.of(req -> respond(studio, req, relative.isEmpty() ? "/" : relative));
            }
            return Optional.empty();
        };
    }

    private static ServerResponse respond(TidemarkStudio studio, ServerRequest request, String relativePath) {
        Map<String, String> query = new LinkedHashMap<>();
        request.params().forEach((k, vals) -> {
            if (!vals.isEmpty()) {
                query.put(k, vals.getFirst());
            }
        });
        TidemarkStudio.Response res = studio.handle(request.method().name(), relativePath, query);
        return ServerResponse.status(res.status())
            .header(HttpHeaders.CONTENT_TYPE, res.contentType())
            .body(res.body());
    }

    private static String normalizePrefix(String basePath) {
        String p = Objects.requireNonNull(basePath, "basePath").trim();
        if (!p.startsWith("/")) {
            p = "/" + p;
        }
        while (p.length() > 1 && p.endsWith("/")) {
            p = p.substring(0, p.length() - 1);
        }
        return p;
    }
}

package io.github.khopland.tidemark.spring;

import java.security.Principal;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

import io.github.khopland.tidemark.Feeds;
import io.github.khopland.tidemark.studio.TidemarkStudio;

import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Mounts {@link TidemarkStudio} as a Spring MVC {@link RouterFunction} behind your application's
 * security rules. Automatically forwards the authenticated {@link Principal#getName()} (or a custom
 * actor resolver) to {@link TidemarkStudio} so operator actions cannot spoof {@code ?by=}.
 */
public final class StudioEndpoints {

    private StudioEndpoints() {}

    /**
     * Routes all requests under {@code basePath} (for example {@code /tidemark/studio}) to
     * {@link TidemarkStudio}, extracting the authenticated actor from {@link ServerRequest#principal()}.
     */
    public static RouterFunction<ServerResponse> routes(Feeds feeds, String basePath) {
        return routes(feeds, basePath, req -> req.principal().map(Principal::getName).orElse(null));
    }

    /**
     * Routes all requests under {@code basePath} to {@link TidemarkStudio}, resolving the operator
     * identity via {@code actorResolver} (for example from a JWT claim or HTTP header).
     */
    public static RouterFunction<ServerResponse> routes(
        Feeds feeds, String basePath, Function<ServerRequest, @Nullable String> actorResolver
    ) {
        Objects.requireNonNull(feeds, "feeds");
        Objects.requireNonNull(actorResolver, "actorResolver");
        String prefix = normalizePrefix(basePath);
        TidemarkStudio studio = new TidemarkStudio(feeds);
        return request -> {
            String path = request.path();
            if (path.equals(prefix) || path.startsWith(prefix + "/")) {
                String relative = path.substring(prefix.length());
                return Optional.of(req -> respond(studio, req, relative.isEmpty() ? "/" : relative, actorResolver.apply(req)));
            }
            return Optional.empty();
        };
    }

    private static ServerResponse respond(
        TidemarkStudio studio, ServerRequest request, String relativePath, @Nullable String actor
    ) {
        Map<String, String> query = new LinkedHashMap<>();
        request.params().forEach((k, vals) -> {
            if (!vals.isEmpty()) {
                query.put(k, vals.getFirst());
            }
        });
        TidemarkStudio.Response res = studio.handle(request.method().name(), relativePath, query, actor);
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

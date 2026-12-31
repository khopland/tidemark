package io.github.khopland.tidemark.spring;

import java.net.URI;
import java.nio.charset.StandardCharsets;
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
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerRequest;
import org.springframework.web.servlet.function.ServerResponse;

/**
 * Mounts {@link TidemarkStudio} as a Spring MVC {@link RouterFunction} behind your application's
 * security rules. Automatically forwards the authenticated {@link Principal#getName()} (or a custom
 * actor resolver) to {@link TidemarkStudio} so operator actions cannot spoof {@code ?by=}.
 *
 * <p>Actions are refused with 403 when a browser sends them from another site, so the path needs no CSRF token. Who may open
 * Studio is up to your security rules.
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
        if (!HttpMethod.GET.equals(request.method()) && isFromAnotherSite(request)) {
            return refuse("Sent from another site");
        }
        Map<String, String> query = new LinkedHashMap<>();
        request.params().forEach((k, vals) -> {
            if (!vals.isEmpty()) {
                query.put(k, vals.getFirst());
            }
        });
        TidemarkStudio.Response res = studio.handle(request.method().name(), relativePath, query, actor);
        return ServerResponse.status(res.status())
            .header(HttpHeaders.CONTENT_TYPE, res.contentType())
            .header("X-Frame-Options", "SAMEORIGIN") // or another site could trick somebody into clicking on it
            .body(res.body());
    }

    /**
     * Browsers say where a request comes from, and scripts can't change it. Older ones, and those that don't trust the connection,
     * only send {@code Origin}. What sends neither is no browser, and has no login of somebody else to misuse.
     */
    private static boolean isFromAnotherSite(ServerRequest request) {
        String site = request.headers().firstHeader("Sec-Fetch-Site");
        if (site != null) {
            return !site.equals("same-origin") && !site.equals("none");
        }
        String origin = request.headers().firstHeader(HttpHeaders.ORIGIN);
        if (origin == null) {
            return false;
        }
        // Not the scheme: a proxy that ends TLS may not tell which one the browser used
        String own = request.uri().getAuthority();
        try {
            return own == null || !own.equalsIgnoreCase(URI.create(origin).getAuthority());
        } catch (IllegalArgumentException e) {
            return true;
        }
    }

    static ServerResponse refuse(String error) {
        return ServerResponse.status(HttpStatus.FORBIDDEN).contentType(MediaType.APPLICATION_JSON)
            .body(("{\"error\":\"" + error + "\"}").getBytes(StandardCharsets.UTF_8));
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

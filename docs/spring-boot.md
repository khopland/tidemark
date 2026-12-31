# Spring Boot

`tidemark-spring-boot-starter` is for Spring Boot 4. It makes feeds of your beans, in the application's own database:

```xml
<dependency>
  <groupId>io.github.khopland.tidemark</groupId>
  <artifactId>tidemark-spring-boot-starter</artifactId>
</dependency>
```

```java
@Configuration
class ReleasesConfiguration {

    @Bean
    FeedSpec<FeedItem> releasesFeed() {
        return FeedSpec.named("releases")
            .from(WebFeedSource.of("https://example.com/releases.atom")) // tidemark-web
            .forEach((entry, ctx) -> ctx.get(JdbcClient.class)
                .sql("INSERT INTO releases (id, title) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title")
                .params(entry.value().id(), entry.value().title())
                .update()); // commits together with the position
    }
}
```

That is all. The feeds start after your other beans, and stop before them. The first start creates the four core tables in a
schema of their own (no publishing tables unless you add `tidemark-publish`). Inject `Feeds` to
[operate them](feeds.md#operating-feeds).

**Write on the connection of the page.** `ctx.get(JdbcClient.class)` and `ctx.get(JdbcTemplate.class)` do, and so does
`ctx.connection()`. To let existing Spring services using injected `JdbcClient`, `JdbcTemplate`, or Spring Data JDBC
repositories join the page's transaction automatically, inject the auto-configured `TidemarkCommitTransaction` bean and wrap
the call in `tidemarkCommitTransaction.run(ctx, () -> myService.handle(entry.value()))`. JPA/Hibernate repositories cannot
join this JDBC-only connection, and `TidemarkCommitTransaction` fails fast if a JPA `EntityManagerHolder` is bound.

## Publishing

Add `tidemark-publish` to enable publishing (`TidemarkPublishAutoConfiguration` activates automatically only when
`tidemark-publish` is on the classpath). Declare the feed and say where it goes, then inject it where you append:

```java
public interface OrderEvents extends PublishedFeed<OrderEvent> {}

@Bean
FeedPublication<OrderEvent> orderEventsPublication() {
    return FeedPublication.of(OrderEvents.class).to("kafka", KafkaSink.topic("orders", "kafka:9092"));
}

@Service
class OrderService {

    private final OrderEvents orderEvents; // a bean, as the interface is in a package of the application

    @Transactional
    public void pay(Order order) {
        orders.save(order.paid());
        orderEvents.append(order.id(), new OrderPaid(order.id())); // there if the order is
    }
}
```

- The event commits with the `@Transactional` method, whether that uses JDBC or JPA. Without a transaction it is stored at once.
- After the commit, as in a `@TransactionalEventListener`, it is stored at once.
- In a transaction on another database, `append` throws. `orderEvents.in(TransactionBinding.NONE)` stores the event at once.
- In a feed handler, use `orderEvents.on(ctx.connection())`.
- Events are JSON, written by the application's `JsonMapper`. Declare an `EventCodecs` bean for something else.
- Customize `PublishedFeeds.Builder` (for example `eventHeaders(...)`) with a `PublishedFeedsCustomizer` bean.

What `serve(...)` describes is not reachable until you say so, as only you know who may read it:

```java
@Bean
RouterFunction<ServerResponse> feedRoutes(PublishedFeeds publishedFeeds) {
    return PublishedFeedEndpoints.routes(publishedFeeds); // checks nothing: cover the paths in your security, or add a filter
}
```

`PublishedFeedEndpoints.respond(...)` does the same for one document, from a controller. Both are for Spring MVC.

## Studio

Mount `TidemarkStudio` behind your Spring Security rules with `StudioEndpoints.routes(feeds, "/tidemark/studio")`. It
automatically forwards the authenticated `Principal#getName()` (or pass a custom `Function<ServerRequest, String>` actor
resolver for JWT claims) to `TidemarkStudio`, taking precedence over `?by=` so operator actions cannot be spoofed.

It has these pages:

- **Overview**: entries per second and lag since you opened it, and what fails or is paused.
- **Health**: what `feeds.health()` says, and since when.
- **Feeds**: every feed. Open one for its partitions, dead letters, parked keys, shadow differences, replays and history, to peek at
  entries, and to pause or move the feed or one partition.
- **Lineage**: which feeds read from which.

⌘K, Ctrl+K or `/` goes to a feed by its name. An address can be shared: the page and the feed are in it, after the `#`.

An action that a browser sends from another site gets a 403. The page sends no CSRF token, so leave its path out if Spring Security
asks for one: `csrf.ignoringRequestMatchers("/tidemark/studio/**")`. If you call `TidemarkStudio.handle(...)` yourself, that check
is yours to make.

With Spring Boot DevTools, or `tidemark.dev.enabled=true`, Studio is also at `/tidemark/studio` without a login. It only answers
requests from your own machine, to `localhost`, a name that ends in `.localhost`, or a loopback address. Change the path with
`tidemark.dev.studio-path`, or turn it off with `tidemark.dev.studio-enabled=false`.

## Properties

```yaml
tidemark:
  schema: tidemark
  defaults:                  # every feed, unless its handler says something else
    poll-interval: 10s
  feeds:
    releases:                # one feed, whatever its handler says
      page-size: 50
      health-on-error: degraded
    order-events-to-kafka:   # a sink of a published feed
      max-retry-backoff: 1m
```

| Property | Unless set | |
|---|---|---|
| `tidemark.enabled` | `true` | Whether there are feeds at all |
| `tidemark.auto-start` | `true` | Whether they start with the application, or when you call `feeds.start()` |
| `tidemark.read-in-background` | `true` | Whether they are read all the time, or only by `feeds.readDue()` |
| `tidemark.data-source` | the primary one | The name of the `DataSource` bean |
| `tidemark.schema` | `tidemark` | The schema for the tables |
| `tidemark.migrate-schema` | `true` | Whether to create and update the tables, or only check them |
| `tidemark.lease` | `30s` | How long a partition stays with a node that has died |
| `tidemark.shutdown-timeout` | `30s` | How long pages may take to finish when the application stops |
| `tidemark.keeper-interval` | `1m` | How often to look for new partitions, and delete what is old |
| `tidemark.wake-mode` | `POLL_ONLY` | `AUTO_LISTEN` for nodes that tell each other of changes, for one more connection each |
| `tidemark.max-idle-wait` | `1s` | How long a node sleeps at most when nothing is due, and so how long it can take to notice what others changed; see [cost](feeds.md#cost) |
| `tidemark.metrics.enabled` | `true` | Whether there are gauges |
| `tidemark.metrics.interval` | `15s` | How long to wait before they are read again |
| `tidemark.metrics.lag-interval` | as `metrics.interval` | How long to wait before the sources are asked for their lag again. `0s` for never |

`defaults.*` and `feeds.<name>.*` take the options of [`FeedOptions`](feeds.md#the-handler): `page-size`, `poll-interval`,
`max-poll-interval`, `concurrency`, `poison-policy`, `start-paused`, `dedup-retention`, `dedup-scope`, `retry-backoff`,
`max-retry-backoff`, `max-consecutive-failures`, `health-on-error`, `health-grace-period`, `health-on-pause` and
`pause-grace-period`. The start fails if there is no feed with the name.

For the rest of `Feeds.Builder`, declare a `FeedsCustomizer` (or `PublishedFeedsCustomizer` for `PublishedFeeds.Builder`):

```java
@Bean
PublishedFeedsCustomizer tenantOnEveryEvent() {
    return builder -> builder.eventHeaders(() -> Map.of("tenant", Tenant.current()));
}
```

## Health and metrics

With Actuator, the feeds are the component `feeds` of the health endpoint, with what is wrong as details. `DEGRADED` counts as up
unless `management.endpoint.health.status.order` has it. All nodes say the same, so keep it out of the liveness probe, or a source
that is down restarts every node. `management.health.feeds.enabled=false` turns it off.

Add `tidemark-micrometer` too, and its [metrics and traces](monitoring.md) go to the registries that the application has.
`FeedObserver` beans of your own are told of each page as well.

## Web feeds with a RestClient

`WebFeedSource` and the other sources of `tidemark-web` have a client of their own. To use a `RestClient`, with its interceptors,
credentials and SSL bundle:

```java
WebFeedSource.of("https://partner.example.com/feed.atom", HttpOption.transport(new RestClientTransport(restClient)));
```

It must not follow redirects, or it may take your credentials to another host: set `spring.http.clients.redirects` to `dont-follow`.

## Testing

With `tidemark.read-in-background=false`, nothing is read until the test says so:

```java
@SpringBootTest(properties = "tidemark.read-in-background=false")
class ReleasesFeedTest {

    @Autowired Feeds feeds;

    @Test
    void storesReleases() throws Exception {
        feeds.pollNow();
        feeds.readDue(); // returns when everything is read, or has failed
        // look in the database
    }
}
```

`feeds.resetForTests()` starts over, for tests that share a database.

## Native images

The starter tells GraalVM of the handlers that are beans, the entries and events in their type arguments, and the published
feeds. Types that only a method body mentions need `@RegisterReflectionForBinding`. No native image is built in the tests.

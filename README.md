# Tidemark

*A working name. Nothing is released yet.*

Read feeds on several nodes, with the position in Postgres. For Java 25.

A feed is anything you read from a position: an Atom or RSS feed, an HTTP API with a cursor, a Kafka topic, a table, a log file.
Reading one in an application that runs on several nodes raises the same questions each time: who reads it, how far did we get,
and what if a node dies halfway? Tidemark answers them with the Postgres you have. There is no broker, no leader election and
nothing else to run.

- **The position commits with your writes.** What a handler writes on the page's connection is stored exactly once.
- **Each partition is read by one node at a time**, and by another when that one stops or dies.
- **Operate it:** pause, seek, replay a range, look ahead, skip what fails.
- **Remember what was seen** with deduplication keys, for sources that repeat themselves.
- **Publish feeds too:** append events in your own transaction, and send them to Kafka or serve them as Atom or JSON.

## Example

Three nodes, one feed of releases, and a table with each release once:

```java
FeedSpec<FeedItem> releases = FeedSpec.named("releases")
    .from(WebFeedSource.of("https://example.com/releases.atom"))
    .coalesceBy(e -> e.value().id(), (_, newer) -> newer)
    .onEntry((entry, ctx) -> {
        ctx.update("""
                INSERT INTO releases (id, title) VALUES (?, ?)
                ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title""",
            entry.value().id(), entry.value().title());
        return Outcome.ok(); // commits together with the position
    });
```

```java
// The same on every node
try (Feeds feeds = Feeds.builder(dataSource).spec(releases).build()) {
    feeds.start(); // creates the tables, and reads in the background
    awaitShutdown();
}
```

One of the nodes takes the feed and reads it to its end. When it is due again, 5 seconds later, whichever node is first takes it.
Pull the plug on the node that is reading, and another goes on from the last page that committed once the lease has run out, after
30 seconds. A node that is stopped properly hands over at once.

A source with partitions, such as a Kafka topic, is spread over the nodes: each reads up to `concurrency` (4) partitions at a time.

```java
feeds.feed("releases").status();                                   // on any node
feeds.feed("releases").pause("they are moving servers", "kari");
feeds.feed("releases").seek(Position.BEGINNING);
feeds.health();                                                    // what fails or is paused, for a health check
```

## Install

Releases are on [GitHub Packages](https://github.com/khopland/tidemark/packages), not on Maven Central yet. Import the BOM, and
add the modules you need without a version:

```xml
<repositories>
  <repository>
    <id>github-tidemark</id>
    <url>https://maven.pkg.github.com/khopland/tidemark</url>
  </repository>
</repositories>

<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.khopland.tidemark</groupId>
      <artifactId>tidemark-bom</artifactId>
      <version>0.1.0</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>

<dependencies>
  <dependency>
    <groupId>io.github.khopland.tidemark</groupId>
    <artifactId>tidemark-core</artifactId>
  </dependency>
</dependencies>
```

GitHub asks for a token even for public packages: a [personal access token (classic)](https://github.com/settings/tokens) with the
scope `read:packages`. Put it in `~/.m2/settings.xml`, under the id of the repository:

```xml
<settings>
  <servers>
    <server>
      <id>github-tidemark</id>
      <username>your GitHub user name</username>
      <password>${env.GITHUB_PACKAGES_TOKEN}</password>
    </server>
  </servers>
</settings>
```

## Modules

| Module | What it has |
|---|---|
| `tidemark-bom` | The versions of the others, to import |
| `tidemark-core` | Declarative `FeedSpec` pipelines, `Entry<E>`, sealed `Outcome`, key-sharded virtual lanes, hybrid `LISTEN/NOTIFY`, cluster rate limits, shadow diffs, `TransactionalSink`, `FeedExtension`, and `JdbcFeedSource`. 4 core tables; needs only the Postgres driver, SLF4J and JSpecify |
| `tidemark-publish` | Optional transactional outbox & published feeds (`PublishedFeeds`, `PublishedFeed`, `PublishedFeedReader`, `UpcasterRegistry`, `EventCodecs`, unlimited or time-based retention, local multi-consumer topics). Adds `feed_log` and `feed_event` only when included |
| `tidemark-cdc` | Native PostgreSQL logical replication (`pgoutput`) `PostgresCdcSource` with `Lsn` cursors and leased slot failover |
| `tidemark-web` | Atom, RSS, JSON Feed, `AtomArchiveSource`, `AtomHopperSource`, `AtomOffsetSource`, `FeedHttp`, `HttpApiSource`, CloudEvents 1.0, `WebhookSink` (HMAC-SHA256 + circuit breaker), `WebhookIngress`, SSE and log files |
| `tidemark-studio` | Zero-dependency embeddable Ops UI and JSON API (`TidemarkStudio`) |
| `tidemark-kafka` | A Kafka topic as a source or a sink |
| `tidemark-spring-boot-starter` | Feeds as Spring Boot 4 beans, `TidemarkCommitTransaction`, optional `@Transactional` publishing, authenticated `StudioEndpoints`, DevTools integration and loopback-only local Studio |
| `tidemark-micrometer` | Metrics and traces, for Prometheus, OpenTelemetry and others |
| `tidemark-test` | A JUnit extension, sources in memory and test kits for your own sources |

Postgres 15 to 19.

## Documentation

- [Feeds](docs/feeds.md): how to read, operate, publish and test them
- [Spring Boot](docs/spring-boot.md): feeds as beans, with properties, health and metrics
- [Monitoring](docs/monitoring.md): health, metrics, a Grafana dashboard and alerts
- [Design](docs/design.md): how the nodes share the work, and what happens when one fails
- [Changelog](CHANGELOG.md), and [how a release is made](RELEASING.md)

## Build

```bash
mvn install                                                      # with all tests, on an embedded Postgres 17
mvn install -Dtidemark.test.forks=3                              # faster, with three of them
mvn install -Dembedded-postgres-binaries.version=15.20.0         # on another Postgres
```

Apache License 2.0. The code began as the feed modules of [Varde](https://github.com/khopland/varde).

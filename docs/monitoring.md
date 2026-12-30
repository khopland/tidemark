# Monitoring

## Health

`feeds.health()` tells which feeds fail or are paused, for a health check of your own; see
[Health](feeds.md#health). With Spring Boot it is a health indicator already.

## Metrics

`tidemark-micrometer` has meters for [Micrometer](https://micrometer.io), which sends them to Prometheus, OpenTelemetry, Datadog
and others:

```java
Feeds feeds = Feeds.builder(dataSource)
    .handler(new ReleasesFeed())
    .observer(new MicrometerFeedObserver(registry))
    .build();
FeedMetrics metrics = new FeedMetrics(feeds);
metrics.bindTo(registry);
feeds.start();
// and when the application stops: metrics.close(), then feeds.close()
```

| Meter | Type | Tags | What it is |
|---|---|---|---|
| `tidemark.feed.polls` | timer | `feed`, `replay`, `outcome` | Pages that were read and handled |
| `tidemark.feed.entries.raw` | counter | `feed`, `replay` | Entries that were read |
| `tidemark.feed.entries.accepted` | counter | `feed`, `replay` | Those that `filterPage` left |
| `tidemark.feed.entries.ingested` | counter | `feed`, `replay` | Those that were handled, so without those seen before |
| `tidemark.feed.entries.rejected` | counter | `feed`, `replay` | Those that became dead letters |
| `tidemark.feed.lag` | gauge | `feed`, `partition` | Entries that are not read yet, for sources that can tell |
| `tidemark.feed.failing` | gauge | `feed`, `partition` | 1 while the polls fail |
| `tidemark.feed.failures` | gauge | `feed`, `partition` | Polls that have failed in a row |
| `tidemark.feed.paused` | gauge | `feed`, `partition` | 1 while the partition or its feed is paused |
| `tidemark.feed.cursor.age` | gauge | `feed`, `partition` | Seconds since the partition moved. Grows too when there is nothing new |
| `tidemark.feed.dead.letters` | gauge | `feed` | Entries that were passed by, and can be [looked at and retried](feeds.md#dead-letters) |
| `tidemark.feed.status.age` | gauge | | Seconds since the gauges were read |

The timer and the counters, from `MicrometerFeedObserver`, are about the node, so add them up. The gauges, from `FeedMetrics`,
come from the database, so each node says the same: take the highest. The gauges are read in the background every 15 seconds, and
less often while the database is slow, so a scrape never waits for it.

Each node asks every source for its lag as often as that, and `JdbcFeedSource` counts the rows that are left. If that costs too
much, ask less often, or never with `Duration.ZERO`:

```java
FeedMetrics metrics = new FeedMetrics(feeds, Duration.ofSeconds(15), Duration.ofMinutes(5));
```

The sinks of a published feed are feeds as well: `tidemark.feed.lag` of `order-events-to-kafka` is what Kafka doesn't have yet.

## Dashboard and alerts

[grafana-dashboard.json](../monitoring/grafana-dashboard.json) is a Grafana dashboard of these meters, to import. The alerts in
[prometheus-alerts.yml](../monitoring/prometheus-alerts.yml) go in `rule_files` of Prometheus. They tell of feeds that fail, are
stuck, stay behind or were left paused, of new dead letters, and of a database that can't be asked. Set the limits to what your
feeds promise.

## Traces

`ObservationFeedObserver` opens an observation named `tidemark.feed.poll` around each page, which Micrometer Tracing makes a span
of. What the handler does is inside it. With Spring Boot it becomes a timer as well, `tidemark.feed.poll`, which says less than
`tidemark.feed.polls`:

```java
Feeds.builder(dataSource).observer(new ObservationFeedObserver(observationRegistry))
```

For something else, implement `FeedObserver`. What it throws is logged at debug level and doesn't disturb the feed.

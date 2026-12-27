# Changelog

## [Unreleased]

The first version. It began as the feed modules of Varde, and differs from Varde 0.3.0 in this:

- Feeds need no task queue. A lease on each partition's row decides which node reads it.
- `Feeds` replaces `VardeFeeds`, and is started and closed by itself. `@FeedName` replaces `@VardeName`.
- `FeedContext` has `connection()`, `beforeCommit`, `afterCommit`, `replayId()` and `get(type)`, and no longer pushes tasks.
- `retryBackoff(first, max)` replaces `retryPolicy`.
- `EventCodecs` replaces Varde's payload codecs for published feeds. Strings and bytes need none.
- `TransactionBinding` says which transaction an append joins, and `in(binding)` replaces `from(task)`.
- `FeedTester` runs feeds in a JUnit test.
- The SLF4J MDC keys are `feed`, `feed.partition` and `feed.replay`.
- The Kafka headers are `tidemark-event-id` and `tidemark-event-position` instead of `varde-event-id` and `varde-event-position`,
  and a served Atom feed has another feed id. The ids of its entries stay.
- `JdbcFeedSource` no longer skips rows of an identity column that commit out of order. It waits for the transactions that are writing
  to the table, and refuses views and standbys, where it can't see them. `commitOrdered()` reads as before.
- Events of published feeds have headers: `withHeaders(...)` for some, and `eventHeaders(...)` for all.
- `feeds.health()` tells which feeds fail or are paused, by the health options that the feeds have.
- Entries that are passed by are listed by `deadLetters(...)`, and handled with `retryDeadLetter(...)` or `retryDeadLetters()`.
- `tidemark-spring-boot-starter`: feeds as beans of Spring Boot 4, events that commit with `@Transactional` methods, properties and a
  health indicator. See [docs/spring-boot.md](docs/spring-boot.md).
- `tidemark-micrometer`: metrics and traces, with a Grafana dashboard and alerts for Prometheus.
- `KafkaSource` logs a warning when records were deleted before it read them, and `onGap(...)` takes the gap instead.
- `keepUntilSent(true)` keeps the events of a published feed past their retention until every sink has sent them.
- `tidemark-bom` has the versions of all modules. Releases are on GitHub Packages.
- The sources for RabbitMQ and SQS are left out.
- Tasks of Varde can still commit with a page, and events with a task; see [docs/feeds.md](docs/feeds.md#with-varde).
- The tables of Varde 0.3.0 are taken over with all that is in them; see [docs/feeds.md](docs/feeds.md#coming-from-varde).

[Unreleased]: https://github.com/khopland/tidemark/commits/main

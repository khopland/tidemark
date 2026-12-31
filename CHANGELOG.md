# Changelog

## [Unreleased]

## [0.2.0] - 2026-12-31

### Studio
- **A new page:** Studio has pages for the overview, the health, each feed and the lineage, with entries per second and lag over time. It shows what the old one left out: why a feed is paused and by whom, since when it fails, its replays and its history. Actions that can't be undone ask first. ⌘K goes to a feed by its name. The page is React now, and still one file in the jar without dependencies.
- **One partition at a time:** `pause`, `resume`, `poll`, `seek` and `reset` of the API take a `partition`, as `peek` does, and the page has buttons for it. Before, such a request was for the whole feed.
- **`GET api/overview` tells more:** the problems that `feeds.health()` finds, the clock of the database, the source and options of each feed, and for each partition when it was polled, moved, failed or was paused.
- **Fixed: the lineage showed feeds after ones that they don't read from,** when several feeds read the same one.

## [0.1.0] - 2026-12-31

### Performance
- **Fewer transactions for many partitions:** A node takes partitions that are due at about the same time together, and gives back together those whose turns end together. A partition can be read up to a twentieth of the shortest poll interval late, at most 250 ms. Wake-ups are as fast as before.
- **`clusterRateLimit` doesn't wait for the disk:** Each page took a permit in a transaction that was flushed.
- **The last page of a turn gives the partition back:** It does so in its own transaction, which saves a transaction and an update for each poll that finds something. Not with `afterCommit`, `afterCompletion` or a queue, where something comes after the commit.
- **Taking partitions is cheaper with many feeds:** Only the feeds that have something due are searched for it, and not each feed every time.
- **Nodes with more than 50 feeds ask less of Postgres:** Most of the time they only ask about the feeds that they know have something due.
- **Partitions that are quiet can be read less often:** Set `maxPollInterval` (`max-poll-interval`), and a partition waits for a tenth of the time since its last entry, up to that. Off unless you set it.
- **The keeper asks once for all feeds:** Every node asked twice for each feed, every `keeperInterval`.
- **`maxIdleWait` (`tidemark.max-idle-wait`):** How long a node sleeps at most when nothing is due, 1 second unless you set it.
- **Lag can be read less often than the other gauges, or never:** `new FeedMetrics(feeds, interval, lagInterval)`, or `tidemark.metrics.lag-interval`. Partitions whose lag isn't known have no `tidemark.feed.lag` now, where it was `NaN`. `FeedAdmin.snapshot(...)` reads the status of feeds with or without their lag.
- **`keepUntilSent` no longer asks the sinks for their lag** to find out which events can be deleted.

### Modular Publishing & Migration Features
- **Split Feed Publishing into `tidemark-publish`:** Moved `PublishedFeed`, `FeedPublication`, `FeedPublisher`, `EventCodec`/`EventCodecs`/`JacksonEventCodecs`, `Upcaster`/`UpcasterRegistry`, `TransactionBinding`, `FeedFormat`/`FeedPage`/`FeedResponse`, `FeedLogSource`, and `PublishedTopicSource` into a dedicated optional module `tidemark-publish` (`io.github.khopland.tidemark.publish`), integrated with `Feeds` via the new `FeedExtension` SPI. Core-only feed consumers now depend on zero JSON libraries and create only 4 tables (`feed_schema_version`, `feed`, `feed_seen_key`, `feed_issue`); `tidemark-publish` adds `feed_log`, `feed_event`, `feed_event_seq`, and `feed_publish_schema_version` via `PublishSchema` and conditional `TidemarkPublishAutoConfiguration`.
- **`PublishedFeedReader` & Unlimited Retention:** Added `PublishedFeeds.reader(...)` (`readForward`, inclusive `readBackward`, `latestPosition`, `trimmedPosition`, `positionAt`, `behind`) for custom HTTP/offset controllers, and `FeedPublication.keepForever()` / `retention(null)` for unbounded event logs.
- **Cutover & Reset Primitives:** Added `FeedSpec.startAt(StartAt)`, `FeedSpec.initialPosition(Position)`, `FeedClient.seedIfAbsent(Position)` (seed once without overwriting progress), `FeedSpec.onResetTx(ResetHandler)` (transactional projection reset), `FeedContext.isBackward()`, `FeedContext.afterCompletion(Consumer<Boolean>)`, and external-baseline `shadowOf` + persisted `shadow_promoted` flag disabling `dryRunRollback` cluster-wide upon `promoteShadow(...)`.
- **Atom & HTTP Sources (`tidemark-web`):** Added `AtomHopperSource`, `AtomOffsetSource` (`withLinkedUpperOffset` and `withNamedUpperOffset`), `FeedHttp`, and `HttpApiSource.builder(...)` (optional `ReverseCursorSource`, `SeeksToLatest`, `Bounded`, `Lag`, `accept`, `notFoundAsEmpty`); extended `AtomArchiveSource` with `Bounded`, `.linkRels(olderRel, newerRel)`, and `.notFoundAsEmpty()`; extended `XmlFeeds` / `FeedItem` with `<category>` parsing (`categories()`, `hasCategory(...)`) and inline XML `<content>` preservation.
- **Spring & Studio Hardening:** Added auto-configured `TidemarkCommitTransaction` (joins injected Spring `JdbcClient`/`JdbcTemplate`/Spring Data JDBC to the feed page's transaction with JPA fail-fast guard), authenticated actor precedence in `TidemarkStudio.handle(..., authenticatedActor)` and `StudioEndpoints.routes(...)`, and new Studio endpoints (`GET history`, `GET replays`, `POST skip-failing`, `POST clear-dedup`, external-baseline `POST promote`).

### Architecture
- **Compressed 4-Table Core Schema (`V001__feeds.sql`):** Squashed `V001`–`V004` into a single baseline `V001__feeds.sql` (`feed_schema_version`, `feed`, `feed_seen_key`, `feed_issue`): folded cluster rate-limit state (`rate_tokens`, `rate_updated_at`) onto the `feed` row (HOT-updated with `fillfactor = 70`), and unified dead letters, parked shard keys, and shadow diffs into `feed_issue` with per-kind partial indexes.
- **Parallel Range-Split Backfills & Replays (`Splittable<C>`):** Added the `Splittable<C>` source capability (implemented on `JdbcFeedSource`, `PublishedTopicSource`, `FeedLogSource`, `KafkaSource`, `PublishedFeedSource`, `PartitionedSource`, and `CursorSource.map(...)`) and `FeedClient.replayParallel(from, to, chunks)` to split a replay range into contiguous, non-overlapping parallel chunks distributed across all nodes in the cluster.
- **Batch & PostgreSQL `COPY` Write Helpers:** Added chunked `FeedContext.batchUpdate(sql, items, batchSize, binder)`, streaming `FeedContext.copyIn(table, columns, items, writer)` with `CopyRow` text-format escaping, and `FeedContext.copyInRaw(copySql, reader)` — all executing inside the page's transaction for atomic high-throughput ingestion.
- **Key-Sharded Parallel Commit Lanes & Per-Key Parking:** Added `FeedSpec.commitLanes(int)` for concurrent key-sharded Postgres transactions within a single partition (each fenced on the lease, but committed before the position, so a page that fails can run entries again), and `FeedSpec.onKeyError(KeyErrorPolicy.PARK_KEY)` for zero head-of-line blocking (failing keys park in `tidemark.feed_issue` in strict FIFO order while all other keys keep committing; inspected/managed via `FeedClient.parkedKeys(...)`, `discardParkedKey(...)`, and `TidemarkStudio`).
- **Priority Fair-Share Scheduling, AIMD Backpressure & Declarative Routing/Sinks:** Added `FeedSpec.priority(Priority)` for priority-ordered claiming on `Dispatcher`, `FeedSpec.backpressure(Backpressure.aimd(...))` for adaptive page sizing, `FeedSpec.to(FeedSink)`, `FeedSpec.publishTo(...)`, `FeedSpec.route(when(...), otherwise(...))`, `FeedContext.publish(...)`, and typed `Feeds.feed(FeedSpec<E>)`.
- **Local Multi-Consumer Postgres Topics (`fromPublished(...)`):** `FeedSpec.named("...").fromPublished(OrderEvents.class)` consumes a `PublishedFeed` directly from `tidemark.feed_event` with independent cursors, `StartAt.OLDEST`/`LATEST`, `keepUntilSent` protection, automatic Studio DAG lineage, and instant wakeups.
- **Automated Shadow Dry-Run Engine (`shadowOf(...)`):** `FeedSpec.shadowOf(baseline, comparator)` + `dryRunRollback(true)` runs handler SQL inside a savepoint, rolls back application writes while advancing the shadow cursor, records divergences automatically in `feed_issue`, and exposes confidence score + 1-click Promote in `TidemarkStudio`.
- **Declarative Pipeline API (`FeedSpec`, `Entry<E>`, sealed `Outcome`):** replaces `FeedHandler<E>` with an immutable pipeline DSL supporting `filter`, `dedupBy`, `coalesceBy`, `keyBy` + `parallelLanes`, `mapAsync` (virtual-thread async enrichment outside DB transactions), `clusterRateLimit`, `classifyErrors`, and explicit `Outcome` (`Ok`, `Skip`, `RetryAfter`, `DeadLetter`, `Pause`).
- **Convenient SQL helpers on `FeedContext`:** `ctx.update(sql, args...)` and `ctx.execute(sql, args...)`.
- **`TransactionalSink<E>`:** allows local Postgres sinks (such as Varde or DB projections) to commit atomically inside the sink's cursor-advance transaction.
- **Adaptive Hybrid `LISTEN/NOTIFY` (`WakeMode.AUTO_LISTEN`):** opt-in single-connection multiplexed Postgres `LISTEN` per JVM for sub-10ms cross-node wakeups with automatic fallback to polling behind transaction poolers.
- **Schema Evolution (`UpcasterRegistry`):** versioned payload upcaster chains (`v1 -> v2 -> v3`) applied transparently before decoding published events.
- **Cluster-wide Token-Bucket Rate Limiting & Shadow Feeds:** Postgres-backed rate limits (`clusterRateLimit`), shadow divergence tracking (`recordShadowDiff`, `shadowDiffs`), and `promoteShadow(...)`.
- **`tidemark-web`:** added `WebhookSink` (Standard Webhooks HMAC-SHA256 signing + per-endpoint circuit breaker), `WebhookIngress` (durable 202 webhook receiver), and `CloudEventsFormat` (CloudEvents 1.0 JSON batch format).
- **`tidemark-studio`:** zero-dependency embeddable Ops UI and JSON API (`TidemarkStudio`), mountable via `StudioEndpoints.routes(...)`, which refuses actions that a browser sends from another site.
- **`tidemark-spring-boot-starter`:** Spring Boot DevTools integration (fast restart timings, optional dead-letter auto-retry on restart, and a local Studio UI that only answers your own machine, at `localhost` or a loopback address).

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
- `tidemark-bom` has the versions of all modules. Releases are on Maven Central.
- The sources for RabbitMQ and SQS are left out.
- Tasks of Varde can still commit with a page, and events with a task; see [docs/feeds.md](docs/feeds.md#with-varde).
- The tables of Varde 0.3.0 are not taken over. A feed can start from the position it had there; see [docs/feeds.md](docs/feeds.md#coming-from-varde).

[Unreleased]: https://github.com/khopland/tidemark/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/khopland/tidemark/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/khopland/tidemark/releases/tag/v0.1.0

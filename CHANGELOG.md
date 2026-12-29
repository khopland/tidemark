# Changelog

## [Unreleased]

### Tidemark 2.0 Architecture
- **Compressed 5-Table Schema (`V001__feeds.sql`):** Squashed `V001`–`V004` into a single baseline `V001__feeds.sql` and reduced the schema from 8 tables to 5 (`feed_schema_version`, `feed`, `feed_seen_key`, `feed_event`, `feed_issue`): folded cluster rate-limit state (`rate_tokens`, `rate_updated_at`) onto the `feed` row (HOT-updated with `fillfactor = 70`), and unified dead letters, parked shard keys, and shadow diffs into `feed_issue` with per-kind partial indexes.
- **Parallel Range-Split Backfills & Replays (`Splittable<C>`):** Added the `Splittable<C>` source capability (implemented on `JdbcFeedSource`, `PublishedTopicSource`, `FeedLogSource`, `KafkaSource`, `PublishedFeedSource`, `PartitionedSource`, and `CursorSource.map(...)`) and `FeedClient.replayParallel(from, to, chunks)` to split a replay range into contiguous, non-overlapping parallel chunks distributed across all nodes in the cluster.
- **Batch & PostgreSQL `COPY` Write Helpers:** Added chunked `FeedContext.batchUpdate(sql, items, batchSize, binder)`, streaming `FeedContext.copyIn(table, columns, items, writer)` with `CopyRow` text-format escaping, and `FeedContext.copyInRaw(copySql, reader)` — all executing inside the page's transaction for atomic high-throughput ingestion.
- **Removed Legacy Code:** Removed `FeedDefinition` (use `FeedSpec` directly) and Varde 0.3.0 table migration shims (`FromVardeTest` / `varde-0.3.0.sql`). Tidemark stays focused as a Postgres-native feed library alongside Varde for task processing.
- **Key-Sharded Parallel Commit Lanes & Per-Key Parking:** Added `FeedSpec.commitLanes(int)` for concurrent key-sharded Postgres transactions within a single partition, and `FeedSpec.onKeyError(KeyErrorPolicy.PARK_KEY)` for zero head-of-line blocking (failing keys park in `tidemark.feed_issue` in strict FIFO order while all other keys keep committing; inspected/managed via `FeedClient.parkedKeys(...)`, `discardParkedKey(...)`, and `TidemarkStudio`).
- **Priority Fair-Share Scheduling, AIMD Backpressure & Declarative Routing/Sinks:** Added `FeedSpec.priority(Priority)` for priority-ordered claiming on `Dispatcher`, `FeedSpec.backpressure(Backpressure.aimd(...))` for adaptive page sizing, `FeedSpec.to(FeedSink)`, `FeedSpec.publishTo(...)`, `FeedSpec.route(when(...), otherwise(...))`, `FeedContext.publish(...)`, and typed `Feeds.feed(FeedSpec<E>)`.
- **Local Multi-Consumer Postgres Topics (`fromPublished(...)`):** `FeedSpec.named("...").fromPublished(OrderEvents.class)` consumes a `PublishedFeed` directly from `tidemark.feed_event` with independent cursors, `StartAt.OLDEST`/`LATEST`, `keepUntilSent` protection, automatic Studio DAG lineage, and instant wakeups.
- **Production-Grade `tidemark-cdc`:** Added consistent initial table snapshots (`withSnapshot(...)` + `CdcCursor` + `ChangeEvent.Snapshot`), zero-table WAL heartbeats (`heartbeatInterval` via `pg_logical_emit_message`), and typed multi-table routing (`CdcRouter`).
- **Automated Shadow Dry-Run Engine (`shadowOf(...)`):** `FeedSpec.shadowOf(baseline, comparator)` + `dryRunRollback(true)` runs handler SQL inside a savepoint, rolls back application writes while advancing the shadow cursor, records divergences automatically in `feed_issue`, and exposes confidence score + 1-click Promote in `TidemarkStudio`.
- **Declarative Pipeline API (`FeedSpec`, `FeedDefinition`, `Entry<E>`, sealed `Outcome`):** replaces `FeedHandler<E>` with an immutable pipeline DSL supporting `filter`, `dedupBy`, `coalesceBy`, `keyBy` + `parallelLanes`, `mapAsync` (virtual-thread async enrichment outside DB transactions), `clusterRateLimit`, `classifyErrors`, and explicit `Outcome` (`Ok`, `Skip`, `RetryAfter`, `DeadLetter`, `Pause`).
- **Convenient SQL helpers on `FeedContext`:** `ctx.update(sql, args...)` and `ctx.execute(sql, args...)`.
- **`TransactionalSink<E>`:** allows local Postgres sinks (such as Varde or DB projections) to commit atomically inside the sink's cursor-advance transaction.
- **Adaptive Hybrid `LISTEN/NOTIFY` (`WakeMode.AUTO_LISTEN`):** opt-in single-connection multiplexed Postgres `LISTEN` per JVM for sub-10ms cross-node wakeups with automatic fallback to polling behind transaction poolers.
- **Schema Evolution (`UpcasterRegistry`):** versioned payload upcaster chains (`v1 -> v2 -> v3`) applied transparently before decoding published events.
- **Cluster-wide Token-Bucket Rate Limiting & Shadow Feeds:** Postgres-backed rate limits (`clusterRateLimit`), shadow divergence tracking (`recordShadowDiff`, `shadowDiffs`), and `promoteShadow(...)`.
- **`tidemark-cdc`:** native PostgreSQL logical replication (`pgoutput`) `PostgresCdcSource` with `Lsn` cursors and leased slot failover.
- **`tidemark-web`:** added `WebhookSink` (Standard Webhooks HMAC-SHA256 signing + per-endpoint circuit breaker), `WebhookIngress` (durable 202 webhook receiver), and `CloudEventsFormat` (CloudEvents 1.0 JSON batch format).
- **`tidemark-studio`:** zero-dependency embeddable Ops UI and JSON API (`TidemarkStudio`), mountable via `StudioEndpoints.routes(...)`.
- **`tidemark-spring-boot-starter`:** Spring Boot DevTools integration (fast restart timings, optional dead-letter auto-retry on restart, and loopback-only local Studio UI).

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

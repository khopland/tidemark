# Feeds

Read an external stream or queue on several nodes, or [publish feeds of your own](#publishing-a-feed).
[design.md](design.md) says how the nodes share the work.

## Reading a feed

A feed's position is stored in Postgres and moves in the same transaction as what your handler writes.

```java
FeedSpec<FeedItem> releases = FeedSpec.named("releases")
    .from(WebFeedSource.of("https://example.com/releases.atom"))
    .filter(entry -> entry.value().title() != null)
    .forEach((entry, ctx) -> ctx.update("""
            INSERT INTO releases (id, title) VALUES (?, ?)
            ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title""",
        entry.value().id(), entry.value().title()));

Feeds feeds = Feeds.builder(dataSource).spec(releases).build();
feeds.start();
```

A web feed gives an item again when it has been edited, so the statement has to be ready for a release it has.

Run the same on every node, and `close()` the feeds when it stops. Pass a name with `FeedSpec.named("releases")`, or derive
it from a class (optionally annotated with `@FeedName`) via `FeedSpec.of(ReleasesFeed.class)`.

`start()` creates the four core tables (`feed_schema_version`, `feed`, `feed_seen_key`, `feed_issue`) in the schema `tidemark`
unless you set `schema(...)`. Publishing tables are only created if you add `tidemark-publish`. To manage migrations with a tool
of your own, set `migrateSchema(false)` and run what `FeedSchema.scripts(schema)` (and `PublishSchema.scripts(schema)` if using
`tidemark-publish`) returns.

## Configuring a `FeedSpec`

| Method | Purpose |
|---|---|
| `from(source)` | What to read; call `.map(...)` on a `CursorSource` or `AckSource` to transform entries without losing source capabilities |
| `forEach`, `forEachPage`, `onEntry`, `onPage`, `route`, `to` | Handle one entry or a whole page, return a sealed `Outcome`, route by predicate, or push to a `FeedSink`; use `ctx.connection()` / `ctx.update(...)` / `ctx.batchUpdate(...)` / `ctx.copyIn(...)` for SQL in the page's transaction |
| `filter`, `filterPage`, `coalesceBy` | Drop or coalesce entries in memory before database work |
| `dedupBy` | Skip entries already seen, either permanently across pages (`DedupScope.PERSISTENT`, default, kept for `dedupRetention`) or per backward pass (`DedupScope.RUN`, crash-safe in Postgres and cleared when the pass completes) |
| `direction` | `FORWARD` (default), `FORWARD_ONCE`, `BACKWARD` (continuous: each poll scans newest-to-oldest down to the previous high-water mark), `BACKWARD_ONCE` (one-shot backward pass), or `BACKWARD_THEN_FORWARD`; backward modes need a `ReverseCursorSource`. Check `ctx.isBackward()` to distinguish the backward and forward phases |
| `startAt`, `initialPosition` | Start new partitions at `StartAt.OLDEST`, `StartAt.LATEST`, or a seeded `Position` (never overwrites an existing cursor on restart) |
| `stopWhen` | End the pass at the first matching entry |
| `onDeadLetter` | Handle a skipped poison entry on a `CursorSource` inside the commit transaction, after its savepoint rolls back |
| `onResetTx` | Run SQL on the reset transaction (for example truncating a projection table) atomically with `FeedClient.reset()` |
| `shadowOf`, `dryRunRollback` | Shadow another Tidemark feed or an external legacy feed name, record diffs automatically, and optionally roll back application writes until `promoteShadow(...)` flips the persisted `shadow_promoted` flag |
| `keyBy`, `parallelLanes`, `commitLanes`, `onKeyError`, `mapAsync` | Parallel per-key enrichment outside the DB transaction, parallel key-sharded commit lanes, and `KeyErrorPolicy.PARK_KEY` |
| `stopOnError`, `classifyErrors` | Classify transient vs poison errors, or auto-pause the failing partition on fatal errors |
| `options(...)` | `pageSize` (500), `pollInterval` (5 s), `maxPollInterval` (as `pollInterval`), `concurrency` (4), `poisonPolicy`, `startPaused`, `dedupRetention` (90 days), `dedupScope`, `healthOnError`, `healthGracePeriod`, `healthOnPause` (`IGNORE`), `pauseGracePeriod` (`0s`), `maxConsecutiveFailures`, `retryBackoff` (1 s, doubling up to 5 min) |

A page is one transaction, and a partition
reads on, page after page, until it has caught up. Larger pages are faster, but set a smaller `pageSize` if the handler is
slow, so that transactions stay short, or if the API behind an `HttpApiSource` refuses to give 500 entries. If the handler fails and the feed can reject entries
(`PoisonPolicy.DEAD_LETTER`, an `AckSource`, or after `skipFailing`), the page is run again in halves until the failing
entries are alone. The handler then sees good entries more than once, but what it wrote for them is committed once, so keep
anything else it does repeatable.

A handler that calls `ctx.connection()` holds a connection from then on. To hold none while it does something slow, leave the
SQL to `ctx.beforeCommit(conn -> ...)`. `ctx.afterCommit(...)` runs something once the page has committed, if the node lives.

While `onEntry`, `onPage`, or `onDeadLetter` runs, the SLF4J MDC has `feed` and `feed.partition`, and `feed.replay` with the
id of the replay if it is one.

### Dead letters

An entry that is passed by, under `PoisonPolicy.DEAD_LETTER` or after `skipFailing`, is noted in the database with its position
and its error, in the transaction that moves on. Handle it once a fix is deployed:

```java
FeedClient<Order> orders = feeds.of(OrdersFeed.class);
orders.deadLetters(100);          // newest first
orders.peekBackward(Position.cursor(letter.cursor()), 1); // what the entry is, if the source can read backward
orders.retryDeadLetter(letter.id());
orders.retryDeadLetters();        // all of them, oldest first. Those that fail again stay
orders.discardDeadLetter(letter.id());
```

A retry reads the entry from the source again, so the source must still have it and be `Bounded`: tables, Kafka, published feeds,
`LogSource` and `WebFeedSource` are, and `letter.retryable()` says so for each. Messages of an `AckSource` are listed too, but
only their broker can give them again. The entry is handled after those that came later, so check for that if the order matters.
Dead letters are kept for 90 days, or until the feed is reset or sought to the beginning, when everything is read again.

### Lanes and keys that fail

`keyBy(...)` with `commitLanes(n)` handles a page in up to `n` transactions at once. Entries with the same key are in the same one,
in order. Each lane commits by itself, before the position moves. If one fails, or the node dies in between, the whole page is read
again, and **the lanes that did commit handle their entries again**. So make what the handler writes repeatable, as with
`ON CONFLICT`, or use `dedupBy(...)`, whose keys commit with the lane. Each lane also holds a connection of its own.

`onKeyError(KeyErrorPolicy.PARK_KEY)` sets an entry that fails aside, and those after it with the same key, and moves on with the
rest. They are tried again in order, after a backoff. That needs no lanes: without `commitLanes`, everything on the page commits
together with the position, as always.

### What a handler can count on

- One node reads a partition at a time. If a node dies, another goes on when its lease has run out (`lease`, 30 seconds).
- What it writes on `ctx.connection()` commits exactly once, together with the position. Not with
  [`commitLanes`](#lanes-and-keys-that-fail), which can write it again.
- What it does elsewhere may happen again: the page may be rolled back after it. Make it repeatable.

## Sources

| Module | Sources |
|---|---|
| `tidemark-core` | `JdbcFeedSource` (a database table), `PartitionedSource` (partitions that come and go, each with a source of its own) |
| `tidemark-publish` | `PublishedFeeds` (`fromPublished(...)` / `topic(...)` for local Postgres published feeds) |
| `tidemark-web` | `WebFeedSource` (Atom, RSS and JSON Feed), `AtomArchiveSource` (RFC 5005 and custom rel archives), `AtomHopperSource` (Atom Hopper `?marker=&direction=`), `AtomOffsetSource` (linked-upper and named-upper numeric Atom offset feeds), `PublishedFeedSource` (what another application publishes with `tidemark-publish`), `LogSource` (NDJSON and JSON text sequences, in a file or over HTTP), `SseSource` (server-sent events), `HttpApiSource` (any HTTP API, with builder support for reverse/latest/bounded/lag), and `FeedHttp` (standalone safe HTTP helper for custom sources) |
| `tidemark-kafka` | `KafkaSource` |
| `tidemark-test` | `MemoryFeed`, `MemoryQueue`, `MemoryPubSub` and test kits for your own sources |

Write your own by implementing one of these:

- **`CursorSource`** can seek and replay. The cursor is stored with your writes. Under `PoisonPolicy.DEAD_LETTER`, or
  when an operator calls `skipFailing`, poison entries roll back, invoke `onDeadLetter`, and let the rest of the page
  commit.
- **`AckSource`** is for brokers. Messages are acknowledged after Postgres commits, so they can arrive twice but are never
  lost. A message that keeps failing stops its partition by default until you deploy a fix or call `skipFailing`.
  `PoisonPolicy.DEAD_LETTER` rejects it and moves on; use that only if you can do without the message or the broker keeps
  rejected ones. There is no source for a broker here yet; `AckSourceTck` tests one of your own.
- **`LiveSource`** pushes entries as they happen.

A source is made with `of(...)` and changed with methods that return a new one:

```java
KafkaSource.strings("orders", "kafka:9092").maxIdleConsumers(16);
JdbcFeedSource.table(dataSource, "shop.orders o", "o.id", rs -> rs.getString("payload")).where("o.country = 'NO'");
```

To reshape entries before they reach a handler, call `source.map(mapper)` on any `CursorSource` or `AckSource` (pass a
second `cursorOf` function on a `Bounded` cursor source to keep replay support). An entry of an `AckSource` that the mapper
can't decode is handled by the feed's `PoisonPolicy`.

To read several addresses, or tables, as one feed, give each a partition with
`PartitionedSource.of(partitions, codec, sourceOf)`. It asks for the partitions every `keeperInterval`.

### Web feeds

A source reads only from the address you give it. It follows redirects itself, at most five and never from HTTPS to HTTP, and
leaves out the headers you configured, such as `Authorization`, once a redirect leads to another host. For that reason it
refuses an `HttpClient` of yours that follows redirects if you also configure headers. Links to older entries are followed
only on the feed's own origin; `followOtherOrigins()` allows others, without your headers.

Give `HttpOption`s to a source to set headers, timeouts and limits:

```java
WebFeedSource.of("https://example.com/feed.atom",
    HttpOption.header("Authorization", () -> "Bearer " + tokens.get()), // asked for each request
    HttpOption.timeout(Duration.ofSeconds(10)));
```

The timeout, 30 seconds unless set, covers the whole request, until the body has been read. Give a source of large documents
on a slow line more. For an `SseSource` it covers the time until the answer begins.

#### Using your own HTTP client

The sources use the JDK's HTTP client. To send their requests with another, such as one that signs them, renews tokens or
is traced, give them an `HttpTransport`, which takes a request and returns the status, headers and body. That is a few lines,
here for OkHttp:

```java
OkHttpClient client = new OkHttpClient.Builder().followRedirects(false).addInterceptor(signer).build();
HttpTransport transport = request -> {
    Response response = client.newCall(new Request.Builder()
        .url(request.uri().toString())
        .headers(Headers.of(request.headers()))
        .build()).execute();
    return new HttpTransport.Response(response.code(), response.headers().toMultimap(), response.body().byteStream());
};
WebFeedSource.of("https://partner.example.com/feed.atom", HttpOption.transport(transport));
```

and for a JAX-RS `Client`, as in Quarkus:

```java
HttpTransport transport = request -> {
    Response response = client.target(request.uri()).request().headers(new MultivaluedHashMap<>(request.headers())).get();
    return new HttpTransport.Response(response.getStatus(), response.getStringHeaders(),
        response.getEntity() instanceof InputStream body ? body : InputStream.nullInputStream());
};
```

- **Turn off redirects in the client.** The source follows them itself, and uses your client only on its own origin, so that
  the credentials it adds stay there. A client that follows redirects may take them along. With Spring Boot, set
  `spring.http.clients.redirects: dont-follow`; OkHttp follows them too unless told otherwise.
- **Return the body as a stream**, without reading it first. An `SseSource` may read one that never ends.
- `HttpOption.timeout`, `maxSize` and `header` work with any client.

For RFC 5005 sequential archives (`prev-archive` / `next-archive` links), use `AtomArchiveSource.of(headUri)` — call
`.linkRels("previous", "next")` for archives using custom link relations, and `.notFoundAsEmpty()` when HTTP 404 means an
empty archive. It walks both forward and backward (`ReverseCursorSource`) and supports `SeeksToLatest` and `Bounded` replay.
For Atom Hopper feeds (`?marker=&direction=forward|backward&limit=`), use `AtomHopperSource.of(endpoint)`. For numeric
offset-based Atom feeds, use `AtomOffsetSource.withLinkedUpperOffset(baseUrl)` or `AtomOffsetSource.withNamedUpperOffset(baseUrl)`.
`FeedItem` exposes parsed `<category>` tags (`categories()`, `hasCategory(term)`) and preserves inline XML inside `<content>`.
For custom JSON or REST cursor feeds, use `HttpApiSource.builder(...)` (optionally wiring `backward`, `latest`, `bounded`, `lag`,
`accept`, and `notFoundAsEmpty`), or `FeedHttp` inside your own `CursorSource`.

To copy a feed from one application to another over HTTP, serve a published feed with `SequenceJsonFormat.of()` and read it with
`PublishedFeedSource.of(endpoint, Payload.class)`. That pair supports forward and backward paging, bounds, time seek and
lag reporting.

`LogSource.of(ByteLog.file(path), Framing.LINES, EntryDecoder.json(Order.class))` reads an NDJSON file;
`ByteLog.http(address)` reads one over HTTP, by range.

Documents, API responses and server-sent events may each be 8 MiB, and records of a log 16 MiB. Raise it with
`HttpOption.maxSize` or `LogSource.withSizes`. `PublishedFeedSource` and `HttpApiSource` ask for a page of half as many
entries when an answer is larger.

### Kafka

A node keeps a consumer for each partition it reads, up to `maxIdleConsumers` (8), so that the next read goes on with what
Kafka has sent already. Raise it if a node reads more partitions than that. Consumers are not shared between threads, and
each gets deserializers of its own from the suppliers you pass.

If retention deletes records before the feed has read them, it goes on with the oldest there are and logs a warning. Take the
`KafkaGap` yourself with `onGap(...)`, to count it or raise an alarm. If your handler throws, the feed stays where it is until
someone seeks past the gap:

```java
KafkaSource.strings("orders", "kafka:9092").onGap(gap -> {
    throw new IllegalStateException(gap.toString());
});
```

### Database tables

`JdbcFeedSource.table` takes a table in Postgres with its schema and an alias, such as `shop.orders o`, and a `bigint` column that
grows. It reads each row once, when the cursor passes it, so `where` should be about what doesn't change: an order that is paid
later is not found by `o.paid`. Counting how far a feed is behind gives
up after `lagTimeout` (5 seconds).

Rows don't commit in the order of their ids: one transaction takes 41, another takes 42 and commits first. The source therefore
gives rows only when everyone who was writing to the table at the time is done. It blocks no writer, but **a transaction that
writes to the table and stays open holds the feed back**. The lag shows it, and after a minute the log says who.

| The value of the column | What to do |
|---|---|
| The `INSERT` takes it: an identity or `serial` column | Nothing |
| The application takes it first, as Hibernate does with `GenerationType.SEQUENCE`, or the sequence has a `CACHE` above 1 | **Rows can be skipped.** Use another column, or a [published feed](#publishing-a-feed) |
| It commits in order, by a single writer or under a lock | `commitOrdered()` saves looking for writers |
| It is in a view, a foreign table or on a standby | Reading fails, as writers can't be seen there. Read the table itself, or use `commitOrdered()` if it does commit in order |

## Operating feeds

`feeds.of(ReleasesFeed.class)`, or `feeds.feed("releases")` by name, returns a `FeedClient` for one feed. What it does, it
does to every partition, unless you narrow it with `partition(name)`:

```java
feeds.of(ReleasesFeed.class).pause("broker maintenance", "kari");
feeds.of(ReleasesFeed.class).partition("eu").seek(Position.at(yesterday));
```

- **Control:** `pause` (with a reason), `resume`, `pollNow`, `complete`, `reset` (runs `onResetTx` atomically), `clearDeduplicationKeys`, `skipFailing`
- **Passed by:** `deadLetters`, `retryDeadLetter`, `retryDeadLetters`, `discardDeadLetter`; see [dead letters](#dead-letters)
- **Position:** `seek(Position)` and `seedIfAbsent(Position)` (seeds an untouched partition once without overwriting progress), where a position is `Position.BEGINNING`, `CURRENT`, `LATEST`, `Position.at(time)` or `Position.cursor(text)`
- **Look without moving:** `peek`, `peekBackward`, `status`, `history` (the latest 100 actions)
- **Run again:** `replay` and `replayParallel` from one position to another, `cancelReplay` and `replays`, and `inject` to run entries of your own through the handler

`feeds.admin().statuses()` reads the status of every feed.

After a seek or a reset, a `BACKWARD_THEN_FORWARD` feed reads forward from the new position; only `reset` makes it
scan backward again. `reset` also resumes what is paused: the feed, and each of its partitions, whether you paused it or it
stopped after an error. A replay waits while its feed or partition is paused, and
is listed for 30 days after it ended.

### Health

`feeds.health()` tells whether the feeds are `UP`, `DEGRADED`, `DOWN` or `STOPPED` (not started here, or closed), with a list of
what is wrong. It reads only the database, for at most 5 seconds once it has a connection, and is `DOWN` if that fails. With the
JDK's server:

```java
server.createContext("/health", exchange -> {
    FeedHealth health = feeds.health();
    byte[] body = health.toString().getBytes(StandardCharsets.UTF_8); // names feeds and their errors, so not for everybody
    exchange.sendResponseHeaders(health.ok() ? 200 : 503, body.length);
    exchange.getResponseBody().write(body);
    exchange.close();
});
```

| Problem | Set by | Unless set |
|---|---|---|
| A partition fails, or the source can't tell which partitions it has | `healthOnError`, after `healthGracePeriod` | `DOWN`, at once |
| A feed or partition is paused | `healthOnPause`, after `pauseGracePeriod` | `IGNORE` |

What is ignored, or within its grace period, is in the list too. All nodes with the same feeds say the same, so don't let it
restart them: a source that is down would restart every one.

### Metrics

`tidemark-micrometer` has metrics and traces, with a Grafana dashboard and alerts; see [Monitoring](monitoring.md). For something
else, pass a `FeedObserver` to the builder.

### Cost

Postgres is usually what costs most. What drives it, and what you can do about it:

| Cost | What to do |
|---|---|
| Each poll takes a partition and gives it back | Raise `pollInterval` where nobody waits for the entries. Partitions that are due at about the same time share the statements |
| Partitions that seldom have something new are read as often as the others | Set `maxPollInterval`. A partition then waits for a tenth of the time since its last entry, up to that. What comes after a quiet time can be that much late, unless `pollNow` or a wake-up tells of it |
| A page is a transaction that is flushed to disk | Raise `pageSize` or `pollInterval` for fewer and larger pages |
| `afterCommit` and `afterCompletion` make the node give the partition back in a transaction of its own | Leave them out where nothing has to come after the commit. The last page then gives the partition back itself |
| Handlers that write an entry at a time | Use `forEachPage` or `onPage` with `ctx.batchUpdate(...)`, or `ctx.copyIn(...)` for many rows |
| Every node looks for changes of others each second, also when nothing is due | `maxIdleWait(Duration.ofSeconds(10))`, if a `pollNow` or a new replay on another node may take that long. Or `WakeMode.AUTO_LISTEN`, for one more connection for each node |
| Each node asks the sources for their lag every 15 seconds | Ask [less often](monitoring.md#metrics) |

## Publishing a feed

Feed publishing lives in the optional **`tidemark-publish`** module (`io.github.khopland.tidemark.publish`), so applications
that only consume feeds never create publishing tables (`feed_log`, `feed_event`, `feed_event_seq`, `feed_publish_schema_version`).

A published feed goes the other way: your code appends events, and configuration decides where they go. Code that appends
only knows the feed's interface, so you can add Kafka, Atom or JSON Feed later without touching it:

```java
public interface OrderEvents extends PublishedFeed<OrderEvent> {}

PublishedFeeds publishing = PublishedFeeds.builder(dataSource)
    .codecs(new JacksonEventCodecs())                                       // events as JSON; needs Jackson 3
    .publish(FeedPublication.of(OrderEvents.class)
        .to("kafka", KafkaSink.topic("orders", "kafka:9092"))               // tidemark-kafka
        .serve("/feeds/orders.atom", AtomFormat.of("Orders", this::toItem)) // tidemark-web
        .retention(Duration.ofDays(30)))                                    // default 7 days; or .keepForever()
    .build();

Feeds feeds = Feeds.builder(dataSource)
    .extension(publishing)
    .build();
OrderEvents orderEvents = publishing.publisher(OrderEvents.class);
feeds.start();
```

Hand `orderEvents` to the code that appends. `start()` fails if you append to a feed that has no `FeedPublication`. The
interface may have default methods that call `append`. In a unit test, pass a lambda:
`new OrderService((key, event) -> events.add(event))`.

To serve custom HTTP formats or legacy sequence/offset endpoints directly from a controller, use
`PublishedFeedReader<OrderEvent> reader = publishing.reader(OrderEvents.class)` (`readForward`, inclusive `readBackward`,
`latestPosition`, `trimmedPosition`, `positionAt`, `behind`). To consume a published feed locally inside the same database
with independent cursors, use `publishing.fromPublished("consumer-name", OrderEvents.class)`.

Without `codecs`, events can be `String` or `byte[]`. Implement `EventCodecs` for anything else.

### Appending

An event is stored in Postgres, with the work it belongs to if you say so, and disappears if that work is rolled back:

| Where | Call | The event commits with |
|---|---|---|
| Your own JDBC transaction | `orderEvents.on(conn).append(...)` | That transaction |
| `FeedHandler` | `orderEvents.on(ctx.connection()).append(...)` | The page and its position |
| Anywhere, with `transactions(...)` set | `orderEvents.append(...)` | The transaction that the `TransactionBinding` finds |
| Anywhere else | `orderEvents.append(...)` | Nothing: it is stored at once |

A `TransactionBinding` finds the transaction of the calling thread. The [Spring Boot starter](spring-boot.md#publishing) sets one
for `@Transactional`. For something else, implement its `join`, which runs the work on the connection of that transaction.

To append many events, use `orderEvents.appendAll(events, OrderEvent::id)`, with a function that gives each its key. It
stores them with one statement, which is many times faster than one at a time.

`withHeaders` says something about an event beside the event itself, such as its type:

```java
orderEvents.withHeaders(Map.of("type", "OrderPaid")).append(order.id(), event);
```

What every event should have, such as the trace it belongs to, is set once, and the code that appends needn't know:

```java
PublishedFeeds.builder(dataSource).eventHeaders(() -> Map.of("traceparent", tracing.current()))
```

Headers follow the event to `FeedEvent.headers()` in sinks and formats, to the headers of a Kafka record, and through
`SequenceJsonFormat` to `PublishedEntry.headers()`. Names that begin with `tidemark-` are taken.

A bare `append(...)` throws in a feed handler, where the event would be repeated if the page is handled again.

### Sinks

`to(name, sink)` pushes every event to another system, in order and at least once. `FeedEvent.id()`, the `tidemark-event-id`
header in Kafka, stays the same when an event is sent again.

Each sink is a feed of its own named `<feed>-to-<name>`, such as `order-events-to-kafka`. It has its own position, retries
and settings (`overrideFeedOptions("order-events-to-kafka", ...)`), and you operate it with
`publishing.sink(feeds, OrderEvents.class, "kafka")`. One that is down holds back neither your code nor the other sinks. A new sink
starts with the oldest event kept, or at the next one with `StartAt.LATEST`.

For another system, implement `FeedSink`. It has one required method, `send(List<FeedEvent<E>>)`.

### Served documents

`serve(path, format)` describes a document with the newest events, links to older ones and `ETag` support. It **opens no
endpoint**, because only your application knows who may read the feed. Answer the request from your web framework, behind your own
checks, here with the JDK's server:

```java
server.createContext("/feeds/", exchange -> {
    URI address = URI.create("https://example.com" + exchange.getRequestURI()); // as the reader sees it
    FeedResponse response = publishing.serve(address.getPath(), address, exchange.getRequestHeaders().getFirst("If-None-Match")).orElseThrow();
    exchange.getResponseHeaders().set("ETag", response.etag());
    exchange.getResponseHeaders().set("Content-Type", response.contentType());
    exchange.sendResponseHeaders(response.status(), response.body().length == 0 ? -1 : response.body().length);
    exchange.getResponseBody().write(response.body());
    exchange.close();
});
```

Links in the document are made from that address, so behind a proxy give the one the reader used. For another format,
implement `FeedFormat`; `tidemark-web` has `AtomFormat`, `JsonFeedFormat`, and `SequenceJsonFormat`.
`SequenceJsonFormat` serves sequence-paged JSON (`?after=`, `?before=`, `?at=`, `?limit=0`) for consumers using
`PublishedFeedSource`.

### Order and retention

Every sink and document sees the events in the order they were committed. An event from a slow transaction comes late, but
is never missed.

Events are deleted when their retention is over (unless you configure `.keepForever()` / `.retention(null)` for an unbounded
event log), even if a sink has not sent them. That sink then stops with an error instead of skipping them;
`seek(Position.BEGINNING)` lets it go on with the oldest event left.

With `keepUntilSent(true)`, events that are too old stay until every sink has sent them, so a sink that is down for longer than
the retention loses nothing. The table then grows until the sink is back, or you `complete()` its feed, so watch its lag. If
several applications on the same database publish the feed, set it in each: one without sinks deletes nothing and leaves that to
those that have them.

## Testing

`FeedTester` in `tidemark-test` runs feeds on an embedded Postgres, and reads them when the test says so:

```java
MemoryFeed<String> source = MemoryFeed.of();

@RegisterExtension
final FeedTester tester = FeedTester.of(new OrdersFeed(source));

@Test
void storesOrders() {
    source.append("order-1");
    tester.read();
    // look in tester.dataSource()
}
```

`advanceClock` lets time pass, and `node` starts another node on the same database. `CursorSourceTck` and `AckSourceTck` test a
source of your own.

## With Varde

[Varde](https://github.com/khopland/varde) is a task queue in Postgres. Neither library knows the other, but both take a
connection, so a task can be stored with a page, and an event with a task. They have to use the same database.

**A feed that pushes tasks.** The tasks commit with the page and its position. If the page fails, they are gone too, so no
entry is left without its task, and none gets two:

```java
@Override
public void onEntry(Release release, FeedContext ctx) throws SQLException {
    Varde.Pusher tasks = varde.on(ctx.connection());
    tasks.push(TaskDraft.of(ImportRelease.class, release.id(), release));
    ctx.afterCommit(tasks::afterCommit);   // wakes the workers; without it, they find the task at their next poll
}
```

**A task that appends an event.** The event is stored if, and only if, the task completes:

```java
@Override
public Decision handle(Task<Order> task) {
    ship(task.payload());
    task.onCommit(conn -> orderEvents.on(conn).append(task.identifier(), new OrderShipped(task.identifier())));
    return Decision.success();
}
```

`WithVardeTest` runs both against Varde 0.3.0.

## Coming from Varde

The feeds were a module of Varde up to 0.3.0. Tidemark has tables of its own and doesn't take over those of Varde, so give it
another schema than Varde's: `tidemark`, unless you set `schema(...)`. In a schema with the feed tables of Varde, `start()` fails.

Positions don't come along by themselves, and a feed without one starts from the beginning. Stop the feed in Varde, and let
Tidemark start where it was:

```java
FeedSpec.named("releases")
    .from(source)
    .initialPosition(partition -> vardeCursor("releases", partition)) // asked only for a partition that has no position yet
```

`vardeCursor` is yours: read `cursor_value` from `varde.feed` by `feed_name` and `partition_name`, and return
`Position.cursor(value)`, or null if there is none. Deduplication keys, the events of published feeds, pauses, replays and history
stay behind. So let the sinks of a published feed send what is left before you switch, and be ready to see an entry again that
only its key kept out.

In your code:

| Varde 0.3.0 | Tidemark |
|---|---|
| `varde-feed`, `varde-feed-web`, `varde-feed-kafka`, `varde-feed-test` | `tidemark-core`, `tidemark-web`, `tidemark-kafka`, `tidemark-test`, in the group `io.github.khopland.tidemark` |
| `varde-feed-rabbitmq`, `varde-feed-sqs` | Gone. Implement `AckSource`, or consume the queue with its own client and push a task with a deduplication key for each message |
| `io.github.khopland.varde.feed.*` | `io.github.khopland.tidemark.*` |
| `VardeFeeds.builder()`, in `Varde.Builder.configure` | `Feeds.builder(dataSource)`, which you start and close yourself |
| `ctx.push(...)`, `orderEvents.from(task)` | As [above](#with-varde) |
| `retryPolicy(...)` | `retryBackoff(first, max)` |
| `varde-spring-boot-starter`, with `varde.feed.*` | [`tidemark-spring-boot-starter`](spring-boot.md), with `tidemark.*`. `retry.initial-delay` and `retry.max-delay` are `retry-backoff` and `max-retry-backoff` |
| `varde-micrometer`, with meters `varde.feed.*` | [`tidemark-micrometer`](monitoring.md), with `tidemark.feed.*` |
| `/varde/admin/feeds` and the dashboard's page | Nothing: use `Feeds.feed(name)` |
| `JdbcFeedSource`, which took it that rows commit in order | It waits for those who write to the table, unless you call `commitOrdered()` |
| MDC keys `varde.feed`, `varde.partition`, `varde.replay` | `feed`, `feed.partition`, `feed.replay` |
| `tester.drain("feed.releases")` in tests | `FeedTester`, or `feeds.readDue("releases")` |

**Afterwards, clean up.** The feeds of Varde 0.3.0 were topics named `feed.<name>`, and their last tasks are still queued. No node
has a handler for them, so Varde's `health()` says so. Once no node runs 0.3.0, and you won't go back to it, remove them:

```java
admin.tasks(Selector.builder("feed.releases").limit(1_000).build()).cancel();
admin.topic("feed.releases").delete();
```

# Feeds

Read an external stream or queue on several nodes, or [publish feeds of your own](#publishing-a-feed).
[design.md](design.md) says how the nodes share the work.

## Reading a feed

A feed's position is stored in Postgres and moves in the same transaction as what your handler writes.

```java
public class ReleasesFeed implements FeedHandler<FeedItem> {
    @Override
    public FeedSource source() {
        return WebFeedSource.of("https://example.com/releases.atom");
    }

    @Override
    public boolean accept(FeedItem item) {
        return item.title() != null;
    }

    @Override
    public void onEntry(FeedItem item, FeedContext ctx) throws SQLException {
        try (PreparedStatement insert = ctx.connection().prepareStatement("""
                INSERT INTO releases (id, title) VALUES (?, ?)
                ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title""")) {
            insert.setString(1, item.id());
            insert.setString(2, item.title());
            insert.executeUpdate();
        }
    }
}

Feeds feeds = Feeds.builder(dataSource).handler(new ReleasesFeed()).build();
feeds.start();
```

A web feed gives an item again when it has been edited, so the statement has to be ready for a release it has.

Run the same on every node, and `close()` the feeds when it stops. The name of the class, here `releases`, is the name of the
feed, which its position is stored under. Give it another with `@FeedName`, for example before you rename the class.

`start()` creates the tables, in the schema `tidemark` unless you set `schema(...)`. To do that with a tool of your own, set
`migrateSchema(false)` and run what `FeedSchema.scripts(schema)` returns.

## The handler

| Method | Purpose |
|---|---|
| `source()` | What to read; call `.map(...)` on a `CursorSource` or `AckSource` to transform entries without losing source capabilities |
| `onEntry`, `onPage` | Handle one entry or a whole page, with `ctx.connection()` for SQL in the transaction of the page |
| `accept`, `filterPage` | Drop entries in memory before database work; override `filterPage` when filtering needs the whole page at once |
| `dedupKey` | Skip entries already seen, either permanently across pages (`DedupScope.PERSISTENT`, default, kept for `dedupRetention`) or per backward pass (`DedupScope.RUN`, crash-safe in Postgres and cleared when the pass completes) |
| `direction` | `FORWARD` (default), `FORWARD_ONCE`, `BACKWARD` (continuous: each poll scans newest-to-oldest down to the previous high-water mark), `BACKWARD_ONCE` (one-shot backward pass), or `BACKWARD_THEN_FORWARD`; backward modes need a `ReverseCursorSource` |
| `stopWhen` | End the pass at the first matching entry |
| `onDeadLetter` | Handle a skipped poison entry on a `CursorSource` inside the commit transaction, after its savepoint rolls back |
| `stopOnError` | Return `true` to pause the failing partition automatically instead of retrying. A poll that a shutdown interrupts is no failure |
| `configure` | `pageSize` (500), `pollInterval` (5 s), `concurrency` (4), `poisonPolicy`, `startPaused`, `dedupRetention` (90 days), `dedupScope`, `healthOnError`, `healthGracePeriod`, `healthOnPause` (`IGNORE`), `pauseGracePeriod` (`0s`), `maxConsecutiveFailures`, `retryBackoff` (1 s, doubling up to 5 min) |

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

### What a handler can count on

- One node reads a partition at a time. If a node dies, another goes on when its lease has run out (`lease`, 30 seconds).
- What it writes on `ctx.connection()` commits exactly once, together with the position.
- What it does elsewhere may happen again: the page may be rolled back after it. Make it repeatable.

## Sources

| Module | Sources |
|---|---|
| `tidemark-core` | `JdbcFeedSource` (a database table), `PartitionedSource` (partitions that come and go, each with a source of its own) |
| `tidemark-web` | `WebFeedSource` (Atom, RSS and JSON Feed), `AtomArchiveSource` (RFC 5005 archives), `PublishedFeedSource` (what another application publishes with this library), `LogSource` (NDJSON and JSON text sequences, in a file or over HTTP), `SseSource` (server-sent events) and `HttpApiSource` (any HTTP API) |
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

For RFC 5005 sequential archives (`prev-archive` / `next-archive` links), use `AtomArchiveSource.of(headUri)`. It walks
both forward and backward (`ReverseCursorSource`) and supports `SeeksToLatest` and `Bounded` replay.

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

- **Control:** `pause` (with a reason), `resume`, `pollNow`, `complete`, `reset`, `clearDeduplicationKeys`, `skipFailing`
- **Passed by:** `deadLetters`, `retryDeadLetter`, `retryDeadLetters`, `discardDeadLetter`; see [dead letters](#dead-letters)
- **Position:** `seek(Position)`, where a position is `Position.BEGINNING`, `CURRENT`, `LATEST`, `Position.at(time)` or
  `Position.cursor(text)`
- **Look without moving:** `peek`, `peekBackward`, `status`, `history` (the latest 100 actions)
- **Run again:** `replay` from one position to another, `cancelReplay` and `replays`, and `inject` to run entries of your
  own through the handler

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

`feeds.admin().withQueryTimeout(Duration.ofSeconds(5))` limits how long each of its statements may run, for callers such as
a dashboard that shouldn't wait on a slow database.

Give `Feeds.builder(...)` a `FeedObserver` to measure or trace each page.

## Publishing a feed

A published feed goes the other way: your code appends events, and configuration decides where they go. Code that appends
only knows the feed's interface, so you can add Kafka, Atom or JSON Feed later without touching it:

```java
public interface OrderEvents extends PublishedFeed<OrderEvent> {}

Feeds feeds = Feeds.builder(dataSource)
    .codecs(new JacksonEventCodecs())                                       // events as JSON; needs Jackson 3
    .publish(FeedPublication.of(OrderEvents.class)
        .to("kafka", KafkaSink.topic("orders", "kafka:9092"))               // tidemark-kafka
        .serve("/feeds/orders.atom", AtomFormat.of("Orders", this::toItem)) // tidemark-web
        .retention(Duration.ofDays(30)))                                    // default 7 days
    .build();
OrderEvents orderEvents = feeds.publisher(OrderEvents.class);
feeds.start();
```

Hand `orderEvents` to the code that appends. `start()` fails if you append to a feed that has no `FeedPublication`. The
interface may have default methods that call `append`. In a unit test, pass a lambda:
`new OrderService((key, event) -> events.add(event))`.

Without `codecs`, events can be `String` or `byte[]`. Implement `EventCodecs` for anything else.

### Appending

An event is stored in Postgres, with the work it belongs to if you say so, and disappears if that work is rolled back:

| Where | Call | The event commits with |
|---|---|---|
| Your own JDBC transaction | `orderEvents.on(conn).append(...)` | That transaction |
| `FeedHandler` | `orderEvents.on(ctx.connection()).append(...)` | The page and its position |
| Anywhere, with `transactions(...)` set | `orderEvents.append(...)` | The transaction that the `TransactionBinding` finds |
| Anywhere else | `orderEvents.append(...)` | Nothing: it is stored at once |

A `TransactionBinding` finds the transaction of the calling thread. With Spring it is this:

```java
TransactionBinding spring = work -> {
    if (!TransactionSynchronizationManager.isActualTransactionActive()) {
        return false;
    }
    Connection conn = DataSourceUtils.getConnection(dataSource);
    try {
        work.run(conn);
    } finally {
        DataSourceUtils.releaseConnection(conn, dataSource);
    }
    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
        @Override
        public void afterCommit() {
            work.wakeReaders(true);
        }
    });
    return true;
};
```

To append many events, use `orderEvents.appendAll(events, OrderEvent::id)`, with a function that gives each its key. It
stores them with one statement, which is many times faster than one at a time.

`withHeaders` says something about an event beside the event itself, such as its type:

```java
orderEvents.withHeaders(Map.of("type", "OrderPaid")).append(order.id(), event);
```

What every event should have, such as the trace it belongs to, is set once, and the code that appends needn't know:

```java
Feeds.builder(dataSource).eventHeaders(() -> Map.of("traceparent", tracing.current()))
```

Headers follow the event to `FeedEvent.headers()` in sinks and formats, to the headers of a Kafka record, and through
`SequenceJsonFormat` to `PublishedEntry.headers()`. Names that begin with `tidemark-` are taken.

A bare `append(...)` throws in a `FeedHandler`, where the event would be repeated if the page is handled again.

### Sinks

`to(name, sink)` pushes every event to another system, in order and at least once. `FeedEvent.id()`, the `tidemark-event-id`
header in Kafka, stays the same when an event is sent again.

Each sink is a feed of its own named `<feed>-to-<name>`, such as `order-events-to-kafka`. It has its own position, retries
and settings (`overrideFeedOptions("order-events-to-kafka", ...)`), and you operate it with
`feeds.sink(OrderEvents.class, "kafka")`. One that is down holds back neither your code nor the other sinks. A new sink
starts with the oldest event kept, or at the next one with `StartAt.LATEST`.

For another system, implement `FeedSink`. It has one required method, `send(List<FeedEvent<E>>)`.

### Served documents

`serve(path, format)` describes a document with the newest events, links to older ones and `ETag` support. It **opens no
endpoint**, because only your application knows who may read the feed. Answer the request from your web framework, behind your own
checks, here with the JDK's server:

```java
server.createContext("/feeds/", exchange -> {
    URI address = URI.create("https://example.com" + exchange.getRequestURI()); // as the reader sees it
    FeedResponse response = feeds.serve(address.getPath(), address, exchange.getRequestHeaders().getFirst("If-None-Match")).orElseThrow();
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

Events are deleted when their retention is over, even if a sink has not sent them. That sink then stops with an error
instead of skipping them; `seek(Position.BEGINNING)` lets it go on with the oldest event left.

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

The feeds were a module of Varde up to 0.3.0. Set `schema("varde")`, or the schema that Varde had, and `start()` takes over the
tables with all positions, deduplication keys, events, pauses and replays. The names of feeds are made as before, but from
`@FeedName` instead of `@VardeName`: a feed whose annotation you forget to change starts over.

Nodes with Varde 0.3.0 can go on reading while you deploy: each page is still committed once. They may log `cached plan must not
change result type` once for a connection, and try again.

In your code:

| Varde 0.3.0 | Tidemark |
|---|---|
| `varde-feed`, `varde-feed-web`, `varde-feed-kafka`, `varde-feed-test` | `tidemark-core`, `tidemark-web`, `tidemark-kafka`, `tidemark-test`, in the group `io.github.khopland.tidemark` |
| `varde-feed-rabbitmq`, `varde-feed-sqs` | Gone. Implement `AckSource`, or consume the queue with its own client and push a task with a deduplication key for each message |
| `io.github.khopland.varde.feed.*` | `io.github.khopland.tidemark.*` |
| `VardeFeeds.builder()`, in `Varde.Builder.configure` | `Feeds.builder(dataSource)`, which you start and close yourself |
| `ctx.push(...)`, `orderEvents.from(task)` | As [above](#with-varde) |
| `retryPolicy(...)` | `retryBackoff(first, max)` |
| `varde.feed.*` properties, meters, `/varde/admin/feeds` and the dashboard's page | Nothing yet: use `Feeds.Builder`, a `FeedObserver` and `Feeds.feed(name)` |
| The health indicator | `feeds.health()` |
| `JdbcFeedSource`, which took it that rows commit in order | It waits for those who write to the table, unless you call `commitOrdered()` |
| MDC keys `varde.feed`, `varde.partition`, `varde.replay` | `feed`, `feed.partition`, `feed.replay` |
| `tester.drain("feed.releases")` in tests | `FeedTester`, or `feeds.readDue("releases")` |

**Afterwards, clean up.** The feeds of Varde 0.3.0 were topics named `feed.<name>`, and their last tasks are still queued. No node
has a handler for them, so Varde's `health()` says so. Once no node runs 0.3.0, and you won't go back to it, remove them:

```java
admin.tasks(Selector.builder("feed.releases").limit(1_000).build()).cancel();
admin.topic("feed.releases").delete();
```

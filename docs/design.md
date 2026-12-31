# Design

How several nodes share the reading of feeds, with nothing but Postgres between them.

## Tables

`tidemark-core` creates four tables (no publishing tables unless you also use `tidemark-publish`):

- **`feed`** has a row for each feed (its pause flag, history, upstream lineage, `shadow_promoted` flag, and cluster rate-limit bucket),
  and each partition and each replay (position, counters, failures, lease and next poll).
- **`feed_seen_key`** has the deduplication keys. Its primary key is its only index. The keeper walks that index to find
  keys that are too old.
- **`feed_issue`** holds exceptions and diagnostics discriminated by `kind` with partial indexes per kind: dead letters
  (not the entries, but between which cursors to find them again), per-key parked entries (`KeyErrorPolicy.PARK_KEY`),
  and shadow feed divergences.
- **`feed_schema_version`** says which core scripts have run.

When you add the optional `tidemark-publish` module (`PublishedFeeds`), it creates its own tables via `PublishSchema`:

- **`feed_log`** has one row per published feed (how far its events are numbered and deleted).
- **`feed_event`** has the events of published feeds (with sequence `feed_event_seq`). An event commits without a position,
  and the first reader after that gives it the next one, so a reader that has passed a position can't miss an event that
  commits later. Its headers are names and values in turn, in an array.
- **`feed_publish_schema_version`** says which publish scripts have run.

There are no functions or triggers. Every statement is a file in `tidemark-core/src/main/resources/.../sql` or
`tidemark-publish/src/main/resources/.../sql`.

## Who reads what

Three columns on the row of a partition or replay decide who reads it:

| Column | Meaning |
|---|---|
| `lease_id` | The turn that reads it now. A new one for every turn, or null |
| `leased_until` | When others may take it, whether or not that turn has ended |
| `next_poll_at` | When it is to be read next. Null while it is read, unless somebody asked for another poll meanwhile, and for a new row, which is due at once |

**Take.** Each node has one thread, the `Dispatcher`, that takes what is due, as many partitions of a feed as it has room for
(`concurrency`). One statement does it for all feeds, with `FOR UPDATE SKIP LOCKED`. It first finds the feeds that have something
due, and only looks for the rows of those. It sets `lease_id`, `leased_until` and a null `next_poll_at`, and gives back the rows.
A second statement in the same round trip tells when something of each feed is due next. The node sleeps until then, but at most
`maxIdleWait` (1 second), as other nodes don't tell it what they change. It sleeps for at least a twentieth of the shortest poll
interval, or 250 ms if that is less, so that partitions due at about the same time are taken together. A partition can so be read
that much late. A wake-up, and room that a feed was waiting for, don't wait for that.

A node with more than 50 feeds (`Looks`) mostly asks only about those that it knows have something due, from the last time and
from the turns that ended since. It asks about all of them at least every fifth time, and every `maxIdleWait`, to see what other
nodes changed. With fewer feeds that costs about the same as to ask about some, so it always asks about all.

**Read.** Each partition taken gets a virtual thread that reads page after page until there is nothing left, or for a second.
No connection is held while the source is read.

**Give back.** The turn ends with one statement: no lease, and `next_poll_at` after the poll interval, at once if there is more to
read, or after a backoff if it failed. It keeps an earlier `next_poll_at` that somebody has set meanwhile, so no wake-up is lost
to a poll that was too early to see what it was for. The statement tells when the partition is due, so the node knows without
asking again.

With `maxPollInterval`, a partition that found nothing waits for a tenth of the time since its last entry was handled, but at
least `pollInterval` and at most that. It is worked out from `last_moved_at`, so every node comes to the same, and there is
nothing to keep or to reset.

Turns that end while another is being given back share the next statement. A turn that found nothing also waits up to 20 ms for
others to end, or a twentieth of its poll interval if that is less, so that sources that answer one after the other share one too.
It doesn't wait if its feed has no room for more, or if the node stops. The statement skips rows that are locked, since waiting
for one while it holds others could end in a deadlock. What it skipped, and what failed, is given back by itself.

The last page of a turn gives the partition back as it moves the position, in the transaction of the handler, which saves a
transaction and an update of the row. Not if something is to run after the commit: `afterCommit`, `afterCompletion`, or what a
queue is told. That comes before the next page, on any node, and so the partition is given back after it.

**Keep.** A thread renews all leases of the node with one statement every third of the lease (30 seconds). A partition that
isn't renewed is lost: its thread is interrupted.

Taking, renewing, giving back and the cluster-wide rate limit don't wait for the disk. If Postgres crashes and forgets one of them,
the partition is free, its lease runs out, or the feed gets the permits of the last moment again.

## Fences

Two things have to match when a turn moves a position, in the transaction of the handler:

- **`lease_id`**: nobody else has taken the partition. A node that froze past its lease and comes back can commit nothing.
- **`version`**: nobody has sought, paused or completed it. Each of these, and each page, adds one.

If either doesn't match, the page is rolled back and `FeedChangedException` ends the turn. That is not a failure of the feed.
Recording a failure and giving back are fenced on the lease too.

With `commitLanes`, several transactions commit before the one that moves the position. Each asks for the same two things last,
with `fence.sql`, and locks the row until it has committed, so a node that has lost the partition commits none of them. But the
lanes and the position are not one transaction: if a lane fails, those that did commit are run again. A page with one lane,
such as one that only parks keys, commits with the position. A parked entry that is handled again is fenced in the same way.

So the database decides, not the clocks: a lease that runs out too early only leads to double work. What a handler or a sink
sends to *other* systems can always be sent twice, and must be repeatable.

## Failures

`failures` counts polls that failed in a row. The next one waits 1 second, doubling up to 5 minutes, give or take 20% (see
`retryBackoff`). There is no limit, but `maxConsecutiveFailures` and `stopOnError` pause the partition instead.

| What happens | What follows |
|---|---|
| The handler or the source fails | Its count goes up, and the partition waits. Any node reads it next |
| A node dies | Its partitions are due when their leases run out |
| A node freezes and comes back | The others have read on; its page is rolled back, and its thread is interrupted |
| Postgres is gone | Turns try to give back for as long as their lease lasts. After that the lease has run out |
| The answer to a commit is lost | The next turn reads the position, and so goes on after the page. The turn counts as failed, unless the page gave the partition back too |
| An asynchronous standby takes over without the last commits | Positions and what the pages wrote are gone together, and read again |

An entry that is passed by gets a `'dead_letter'` row in `feed_issue` in the transaction that moves on, so neither is there without the
other. A retry deletes that row first, in the transaction of the handler. So of several at once, one handles the entry and the
others find that it is gone. It moves nothing, and needs no lease.

## Waking up

- **An event is appended.** The node that appended it sets `next_poll_at` of the feed's sinks to now, and takes them itself if
  it can. It does so at most every 100 ms. An append in somebody else's transaction can't tell when that commits, so the node
  does it 100 ms later. If that is too early, the sinks see the event at their next poll.
- **`pollNow`, `resume`, `seek`, a new replay** do the same for their partitions.
- **Other nodes** see it within `maxIdleWait` (1 second) in the default `WakeMode.POLL_ONLY` mode (zero extra connections,
  compatible with transaction poolers). Opt into `WakeMode.AUTO_LISTEN` for a single shared `LISTEN` connection per JVM with
  sub-10ms cross-node wakeups and automatic fallback to polling.

## Partitions that come and go

The keeper asks the sources for their partitions at the start and every `keeperInterval`, and creates the rows that are missing.
One query reads the rows of all feeds, so that is all it costs when nothing is new. A partition that is due, but that the source
no longer has, gets the `next_poll_at` `infinity`. The keeper makes it due when it is back.

## Tables of others

`JdbcFeedSource` reads tables that aren't made for it, where ids are taken in one order and commit in another. It can't number the
rows, so it finds out how far the ids are settled:

1. Read the highest id there is.
2. Then read from `pg_locks` which transactions hold the lock that writing to the table takes. An `INSERT` takes it before it
   takes an id, and keeps it until its transaction ends. So whoever took a lower id is among them, or has ended.
3. When all of them have ended, no row can appear up to that id. Read the rows.

A read waits up to a second for step 3. Then it leaves the rest to the next poll, and remembers whom it waits for, so that a table
that somebody always writes to moves on too. This is in the node's memory only: another node starts at step 1.

## Shutting down

`close()` takes nothing more and lets the turns finish the page they are at. After `shutdownTimeout` (30 seconds) it interrupts
them. Each turn gives its partition back, due at once, so the next node goes on without waiting for a lease. What an interrupted
handler throws counts as no failure.

## The schema

The library has its own scripts and its own table of versions, `feed_schema_version`, in a schema of its own (`tidemark` by
default). The statements name the columns they read, so that later scripts don't break nodes that are running during a rolling deploy.

## Adding to the context of a page

`FeedContext` has what another library needs to let a handler do more than SQL in the page's transaction:

- `beforeCommit` runs when the handler is done with the entries it was given, in their transaction. If these entries fail and
  are tried again in halves, it is dropped with the rest.
- `afterCommit` runs once the page has committed; `afterCompletion(Consumer<Boolean>)` runs after either commit (`true`) or rollback (`false`).
- `isBackward()` tells whether the current page is part of a backward pass (`BACKWARD`, `BACKWARD_ONCE`, or the initial backward scan of `BACKWARD_THEN_FORWARD`).
- `get(type)` gives an object that lives as long as the context, made by a function given to `Feeds.Builder.context`.

`FeedExtension` lets optional modules (such as `tidemark-publish`) plug schema migrations, relay feeds, keeper maintenance,
and test resets into `Feeds` without adding tables or dependencies to `tidemark-core`. `TransactionBinding` (in `tidemark-publish`)
finds the transaction for an append without a connection, such as Spring's, or the end of a Varde task.

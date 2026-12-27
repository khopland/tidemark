# Design

How several nodes share the reading of feeds, with nothing but Postgres between them.

## Tables

- **`feed`** has a row for each feed (its pause flag and history), each partition and each replay (position, counters,
  failures, lease and next poll), and each published feed (how far its events are numbered and deleted).
- **`feed_seen_key`** has the deduplication keys. Its primary key is its only index. The keeper walks that index to find
  keys that are too old.
- **`feed_event`** has the events of published feeds. An event commits without a position, and the first reader after that
  gives it the next one, so a reader that has passed a position can't miss an event that commits later. Its headers
  are names and values in turn, in an array.
- **`feed_dead_letter`** has the entries that were passed by: not the entries, but between which cursors to find them again.
- **`feed_schema_version`** says which scripts have run.

There are no functions or triggers. Every statement is a file in `tidemark-core/src/main/resources/.../sql`.

## Who reads what

Three columns on the row of a partition or replay decide who reads it:

| Column | Meaning |
|---|---|
| `lease_id` | The turn that reads it now. A new one for every turn, or null |
| `leased_until` | When others may take it, whether or not that turn has ended |
| `next_poll_at` | When it is to be read next. Null while it is read, unless somebody asked for another poll meanwhile, and for a new row, which is due at once |

**Take.** Each node has one thread, the `Dispatcher`, that takes what is due, as many partitions of a feed as it has room for
(`concurrency`). One statement does it for all feeds, with `FOR UPDATE SKIP LOCKED`. It sets `lease_id`, `leased_until` and a
null `next_poll_at`, and gives back the rows. A second statement in the same round trip tells when something is due next. The
node sleeps until then, but at most a second, as other nodes don't tell it what they change.

**Read.** Each partition taken gets a virtual thread that reads page after page until there is nothing left, or for a second.
No connection is held while the source is read.

**Give back.** The turn ends with one statement: no lease, and `next_poll_at` after the poll interval, at once if there is more
to read, or after a backoff if it failed. It keeps an earlier `next_poll_at` that somebody has set meanwhile, so no wake-up is
lost to a poll that was too early to see what it was for.

**Keep.** A thread renews all leases of the node with one statement every third of the lease (30 seconds). A partition that
isn't renewed is lost: its thread is interrupted.

Taking, renewing and giving back don't wait for the disk. If Postgres crashes and forgets one of them, the partition is free
or its lease runs out.

## Fences

Two things have to match when a turn moves a position, in the transaction of the handler:

- **`lease_id`**: nobody else has taken the partition. A node that froze past its lease and comes back can commit nothing.
- **`version`**: nobody has sought, paused or completed it. Each of these, and each page, adds one.

If either doesn't match, the page is rolled back and `FeedChangedException` ends the turn. That is not a failure of the feed.
Recording a failure and giving back are fenced on the lease too.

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
| The answer to a commit is lost | The turn counts as failed. The next one reads the position, and so goes on after the page |
| An asynchronous standby takes over without the last commits | Positions and what the pages wrote are gone together, and read again |

An entry that is passed by gets a row in `feed_dead_letter` in the transaction that moves on, so neither is there without the
other. A retry deletes that row first, in the transaction of the handler. So of several at once, one handles the entry and the
others find that it is gone. It moves nothing, and needs no lease.

## Waking up

- **An event is appended.** The node that appended it sets `next_poll_at` of the feed's sinks to now, and takes them itself if
  it can. It does so at most every 100 ms. An append in somebody else's transaction can't tell when that commits, so the node
  does it 100 ms later. If that is too early, the sinks see the event at their next poll.
- **`pollNow`, `resume`, `seek`, a new replay** do the same for their partitions.
- **Other nodes** see it within a second. There is no `LISTEN`, which would cost each node a connection of its own and doesn't
  work through a pooler.

## Partitions that come and go

The keeper asks the sources for their partitions at the start and every `keeperInterval`, and creates the rows that are
missing. A partition that is due, but that the source no longer has, gets the `next_poll_at` `infinity`. The keeper makes it due
when it is back.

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

## The schema, and coming from Varde

The library has its own scripts and its own table of versions, `feed_schema_version`, in a schema of its own (`tidemark` by
default).

The feeds used to be a module of Varde, whose release 0.3.0 has the same three tables without the lease columns. The first
script here creates the tables only if they are missing, and then adds the columns. So with `schema("varde")` it takes over the
tables where they are, with all positions, deduplication keys, events, replays and pauses.

The new columns may be null, and a null `next_poll_at` is due. So during a rolling deploy, nodes of Varde 0.3.0 go on reading
from the same tables. Both kinds may read the same page, but only one can commit it, because both check `version`. A
statement of the old nodes may fail once on each connection, because its table has got more columns. The statements here name the
columns they read, so that later scripts don't do that to nodes that run.

## Adding to the context of a page

`FeedContext` has what another library needs to let a handler do more than SQL in the page's transaction:

- `beforeCommit` runs when the handler is done with the entries it was given, in their transaction. If these entries fail and
  are tried again in halves, it is dropped with the rest.
- `afterCommit` runs once the page has committed.
- `get(type)` gives an object that lives as long as the context, made by a function given to `Feeds.Builder.context`.

`TransactionBinding` finds the transaction for an append without a connection, such as Spring's, or the end of a Varde task.

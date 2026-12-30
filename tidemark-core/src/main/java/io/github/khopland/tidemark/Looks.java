package io.github.khopland.tidemark;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * When a node looks for partitions that are due, and of which feeds. It knows when something of a feed is due from the last
 * look and from the turns that ended since. So if there are many feeds, most looks are only at those that have something. What
 * other nodes changed it doesn't know, so every few looks are at all feeds. Times are those of {@link System#nanoTime()}.
 */
final class Looks {

    /** All feeds are looked at when the last time was this many shortest waits ago, if it looks at some then anyway. */
    private static final int ALL_EVERY = 5;

    private final Set<String> feeds;
    private final int few;
    private final long shortest;
    private final LongSupplier longest;
    private final LongSupplier clock;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition sooner = lock.newCondition();
    /** From when on something of a feed may be due. Not here: nothing is, as far as this node knows. */
    private final Map<String, Long> dueAt = new HashMap<>();
    /** Something of any feed may be due that this node doesn't know of. */
    private boolean all = true;
    private long allAt;
    private long lookAt;

    /**
     * @param few      up to how many feeds are always all looked at. That costs about the same as to look at some, and lets
     *                 Postgres keep its plan, which it would make anew for a list that is short
     * @param shortest how many nanoseconds to wait at least, unless something can't, so that what is due soon is taken together
     * @param longest  how many to wait at most before all feeds are looked at
     */
    Looks(Set<String> feeds, int few, long shortest, LongSupplier longest, LongSupplier clock) {
        this.feeds = Set.copyOf(feeds);
        this.few = few;
        this.shortest = shortest;
        this.longest = longest;
        this.clock = clock;
        this.allAt = clock.getAsLong();
        this.lookAt = allAt;
    }

    /** Something of any feed may be due now. */
    void now() {
        lock.lock();
        try {
            all = true;
            lookAtLatest(clock.getAsLong());
        } finally {
            lock.unlock();
        }
    }

    /** Something of this feed may be due now. */
    void now(String feed) {
        lock.lock();
        try {
            long now = clock.getAsLong();
            due(feed, now);
            lookAtLatest(now);
        } finally {
            lock.unlock();
        }
    }

    /** Something of this feed is due in so many nanoseconds. */
    void in(String feed, long nanos) {
        lock.lock();
        try {
            long now = clock.getAsLong();
            due(feed, now + nanos);
            lookAtLatest(now + Math.max(shortest, nanos));
        } finally {
            lock.unlock();
        }
    }

    void await() throws InterruptedException {
        lock.lock();
        try {
            for (long left = lookAt - clock.getAsLong(); left > 0; left = lookAt - clock.getAsLong()) {
                sooner.awaitNanos(left);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the feeds to look at, and forgets what it knew of them. Who tells something from now on may have changed it too
     * late for this look, and gets another.
     */
    Set<String> start() {
        lock.lock();
        try {
            long now = clock.getAsLong();
            lookAt = now + TimeUnit.DAYS.toNanos(365);
            if (all || feeds.size() <= few || now - allAt >= Math.min(ALL_EVERY * shortest, longest.getAsLong())) {
                all = false;
                allAt = now;
                dueAt.clear();
                return feeds;
            }
            Set<String> due = dueAt.entrySet().stream().filter(feed -> feed.getValue() - now <= 0).map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
            dueAt.keySet().removeAll(due);
            return due;
        } finally {
            lock.unlock();
        }
    }

    /** Ends a look, which found in how many nanoseconds something of these feeds is due next. */
    void end(Map<String, Long> next) {
        lock.lock();
        try {
            long now = clock.getAsLong();
            next.forEach((feed, nanos) -> due(feed, now + nanos));
            long wait = allAt + longest.getAsLong() - now;
            for (long at : dueAt.values()) {
                wait = Math.min(wait, at - now);
            }
            lookAtLatest(now + Math.max(shortest, wait));
        } finally {
            lock.unlock();
        }
    }

    /** Ends a look that failed, and looks at all feeds in so many nanoseconds. */
    void failed(long nanos) {
        lock.lock();
        try {
            all = true;
            lookAtLatest(clock.getAsLong() + nanos);
        } finally {
            lock.unlock();
        }
    }

    private void due(String feed, long at) {
        dueAt.merge(feed, at, (one, other) -> one - other < 0 ? one : other);
    }

    private void lookAtLatest(long at) {
        if (at - lookAt < 0) {
            lookAt = at;
            sooner.signal();
        }
    }
}

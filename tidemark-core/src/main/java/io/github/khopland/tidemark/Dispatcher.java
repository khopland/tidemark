package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Takes the partitions and replays that are due, has each read by a thread of its own, and keeps the leases on them. */
final class Dispatcher {

    /** How long a partition is read before it gives others a turn. */
    private static final Duration TURN = Duration.ofSeconds(1);
    private static final Duration NO_LIMIT = Duration.ofDays(365);
    /** How long to wait after taking has failed. */
    private static final long RETRY_MILLIS = 1_000;
    /** Idle sleep when LISTEN/NOTIFY is actively delivering cross-node wakeups. */
    private static final long LISTEN_MAX_WAIT_MILLIS = 30_000;
    /** What is due but locked by somebody is tried again after this. */
    private static final long MIN_WAIT_MILLIS = 20;
    /** What gets due within this time is taken together, or within a twentieth of the shortest poll interval if that is less. */
    private static final long MAX_TOGETHER_MILLIS = 250;
    /** How long a turn that found nothing may wait for others to end, so that sources that answer one by one share a statement too. */
    private static final Duration LINGER = Duration.ofMillis(20);
    private static final Duration AFTER_INTERRUPT = Duration.ofSeconds(5);
    private static final Logger log = LoggerFactory.getLogger(Dispatcher.class);

    private final Map<String, Feed<?>> feeds;
    private final FeedStore store;
    private final FeedPoller poller;
    private final Duration lease;
    private final @Nullable WakeListener wakeListener;
    /** The longest a node takes to notice what other nodes changed when polling only. */
    private final long maxIdleWaitMillis;
    private final Map<UUID, Lease> leases = new ConcurrentHashMap<>();
    private final GiveBacks giveBacks;
    private final ReentrantLock timer = new ReentrantLock();
    private final Condition sooner = timer.newCondition();
    /** When to take next, by {@link System#nanoTime()}. Guarded by {@link #timer}. */
    private long takeAt = System.nanoTime();
    /** The feeds that had no room left when last taken. Something of them may be due that waits for one of their turns to end. */
    private volatile Set<String> full = Set.of();
    private final Thread taking = Thread.ofVirtual().name("tidemark-take").unstarted(this::takeWhileOpen);
    private final Thread renewing = Thread.ofVirtual().name("tidemark-renew").unstarted(this::renewWhileOpen);
    private volatile boolean open = true;
    private volatile boolean background;
    /** Turns that still can't give their partitions back leave them to the end of the lease. */
    private volatile boolean abandoned;

    Dispatcher(
        Map<String, Feed<?>> feeds, FeedStore store, FeedPoller poller, Duration lease, @Nullable WakeListener wakeListener,
        Duration maxIdleWait
    ) {
        this.feeds = feeds;
        this.store = store;
        this.poller = poller;
        this.lease = lease;
        this.wakeListener = wakeListener;
        this.maxIdleWaitMillis = maxIdleWait.toMillis();
        this.giveBacks = new GiveBacks(store);
    }

    /** @param background false to read only when {@link #readDue} is called */
    void start(boolean background) {
        this.background = background;
        renewing.start();
        if (background) {
            if (wakeListener != null) {
                wakeListener.start();
            }
            taking.start();
        }
    }

    private long maxWaitMillis() {
        return wakeListener != null && wakeListener.isListening()
            ? Math.max(LISTEN_MAX_WAIT_MILLIS, maxIdleWaitMillis) : maxIdleWaitMillis;
    }

    boolean isOpen() {
        return open;
    }

    /** Something may be due sooner than it was. */
    void signal() {
        takeWithin(0);
    }

    private void takeWithin(long nanos) {
        timer.lock();
        try {
            long at = System.nanoTime() + nanos;
            if (at - takeAt < 0) {
                takeAt = at;
                sooner.signal();
            }
        } finally {
            timer.unlock();
        }
    }

    /** Takes nothing more, and lets what is read finish its page. What takes longer than {@code timeout} is interrupted. */
    void close(Duration timeout) {
        open = false;
        if (wakeListener != null) {
            wakeListener.close();
        }
        signal();
        try {
            if (taking.isAlive()) {
                taking.join(); // not interrupted, as it would not know what it has taken. A statement ends, or the connection does
            }
            long end = System.nanoTime() + timeout.toNanos();
            join(end);
            if (!leases.isEmpty()) {
                log.warn("Interrupting what is still read after {}: {}", timeout, names(leases.values()));
                leases.values().forEach(Lease::interrupt);
                join(System.nanoTime() + AFTER_INTERRUPT.toNanos());
            }
        } catch (InterruptedException e) {
            leases.values().forEach(Lease::interrupt);
            Thread.currentThread().interrupt();
        }
        abandoned = true;
        renewing.interrupt();
        if (!leases.isEmpty()) {
            log.warn("Still read after an interrupt, and free for others in {}: {}", lease, names(leases.values()));
        }
    }

    private void join(long end) throws InterruptedException {
        for (Lease held : List.copyOf(leases.values())) {
            held.thread().join(Duration.ofNanos(Math.max(1, end - System.nanoTime())));
        }
    }

    private static List<String> names(Collection<Lease> leases) {
        return leases.stream().map(held -> held.row().feed() + "/" + held.row().partition()).sorted().toList();
    }

    // -------------------------------------------------------------------------
    // Taking
    // -------------------------------------------------------------------------

    private void takeWhileOpen() {
        boolean failing = false;
        while (open) {
            startTake();
            long wait = RETRY_MILLIS;
            try {
                wait = takeDue();
                failing = false;
            } catch (Throwable t) {
                if (!failing) {
                    log.warn("Failed to take the partitions of feeds that are due; trying again every second", t);
                }
                failing = true;
            }
            takeWithin(TimeUnit.MILLISECONDS.toNanos(wait));
            try {
                awaitTake();
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    /** Forgets when to take. Who signals from now on may have changed something too late for this time, and has it taken again. */
    private void startTake() {
        timer.lock();
        try {
            takeAt = System.nanoTime() + NO_LIMIT.toNanos();
        } finally {
            timer.unlock();
        }
    }

    private void awaitTake() throws InterruptedException {
        timer.lock();
        try {
            for (long left = takeAt - System.nanoTime(); left > 0; left = takeAt - System.nanoTime()) {
                sooner.awaitNanos(left);
            }
        } finally {
            timer.unlock();
        }
    }

    private long togetherMillis() {
        long shortest = feeds.values().stream().mapToLong(feed -> feed.options().pollInterval().toMillis()).min().orElse(0);
        return Math.clamp(shortest / 20, MIN_WAIT_MILLIS, MAX_TOGETHER_MILLIS);
    }

    /** Takes what there is room for, and returns how many milliseconds to wait for more. */
    private long takeDue() {
        Map<String, Integer> rooms = rooms(feeds.keySet());
        if (rooms.isEmpty()) {
            return maxWaitMillis(); // the end of a turn is signalled
        }
        FeedStore.Claims claims = take(rooms, TURN, new ArrayList<>());
        for (FeedStore.Claimed taken : claims.taken()) {
            rooms.merge(taken.row().feed(), -1, Integer::sum);
        }
        if (!rooms(full).isEmpty()) {
            return 0; // a turn ended while this was taken, and may not have seen that its feed was full
        }
        long wait = maxWaitMillis();
        for (Map.Entry<String, Long> next : claims.next().entrySet()) {
            if (rooms.getOrDefault(next.getKey(), 0) > 0) {
                wait = Math.min(wait, next.getValue() / 1_000 + 1);
            }
        }
        return Math.max(togetherMillis(), wait);
    }

    /** How many more partitions of each of these feeds this node may read, ordered by {@link Priority} (highest first). */
    private Map<String, Integer> rooms(Collection<String> names) {
        List<Feed<?>> ordered = new ArrayList<>(names.size());
        for (String name : names) {
            ordered.add(Objects.requireNonNull(feeds.get(name)));
        }
        ordered.sort((a, b) -> Integer.compare(b.priority().weight(), a.priority().weight()));
        Map<String, Integer> rooms = new java.util.LinkedHashMap<>();
        ordered.forEach(feed -> rooms.put(feed.name(), feed.options().concurrency()));
        leases.values().forEach(held -> rooms.computeIfPresent(held.row().feed(), (_, room) -> room - 1));
        rooms.values().removeIf(room -> room <= 0);
        return rooms;
    }

    private FeedStore.Claims take(Map<String, Integer> rooms, Duration limit, List<Lease> started) {
        long validUntil = System.nanoTime() + lease.toNanos();
        FeedStore.Claims claims = store.claim(rooms, lease);
        full = full(rooms, claims.taken()); // before the turns start, so that they see it when they end
        for (FeedStore.Claimed claimed : claims.taken()) {
            Lease held = new Lease(claimed, validUntil, turn -> read(turn, limit));
            leases.put(held.id(), held);
            started.add(held);
            held.thread().start();
        }
        return claims;
    }

    /** The feeds that have no room once these are taken. */
    private Set<String> full(Map<String, Integer> rooms, List<FeedStore.Claimed> taken) {
        Map<String, Integer> left = new HashMap<>(rooms);
        taken.forEach(claimed -> left.merge(claimed.row().feed(), -1, Integer::sum));
        return feeds.keySet().stream().filter(feed -> left.getOrDefault(feed, 0) <= 0).collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Reads what is due of these feeds, and waits for it. Returns once everything has been read to its end, or has failed.
     */
    void readDue(Collection<String> names) throws InterruptedException {
        Set<Long> read = new HashSet<>();
        boolean more = true;
        while (more && open) {
            more = false;
            Map<String, Integer> rooms = rooms(names);
            if (rooms.isEmpty()) {
                return;
            }
            List<Lease> started = new ArrayList<>();
            take(rooms, NO_LIMIT, started);
            for (Lease held : started) {
                held.thread().join();
                more |= read.add(held.row().id()) || TurnEnd.AGAIN.equals(held.end());
            }
        }
    }

    // -------------------------------------------------------------------------
    // Reading and giving back
    // -------------------------------------------------------------------------

    private void read(Lease held, Duration limit) {
        FeedPoller.@Nullable Turn turn = null;
        try {
            turn = poller.read(Objects.requireNonNull(feeds.get(held.row().feed())), held, limit);
        } finally {
            held.ending(turn != null ? turn.end() : new TurnEnd.Release(TURN, false)); // else the JVM itself fails
            Duration due = null;
            try {
                due = turn != null && turn.givenBack() ? turn.due() : giveBack(held, turn != null ? turn.row() : held.row());
            } finally {
                leases.remove(held.id());
                ended(held.row().feed(), due);
            }
        }
    }

    /** Has more taken at once if something may be due, and else when what was given back is. */
    private void ended(String feed, @Nullable Duration due) {
        if (due == null || !due.isPositive() || full.contains(feed)) {
            signal();
        } else {
            takeWithin(Math.max(due.toNanos(), TimeUnit.MILLISECONDS.toNanos(togetherMillis())));
        }
    }

    /**
     * Tries until it succeeds or the lease has run out, since nobody else can read the partition before that. Returns in how long
     * it is due, which is sooner than the turn asked for if somebody else did, or null if that isn't known.
     */
    private @Nullable Duration giveBack(Lease held, FeedRow row) {
        if (held.end() instanceof TurnEnd.Release release) {
            Duration due = giveBacks.giveBack(new FeedStore.Ended(row, held.id(), release), linger(row.feed(), release.delay()));
            if (due != null) {
                return due;
            }
        }
        while (true) {
            try {
                store.end(row, held.id(), Objects.requireNonNull(held.end()));
                return null;
            } catch (RuntimeException e) {
                if (abandoned || !held.valid()) {
                    log.warn("Failed to give back {}/{}; it can be read again when its lease has run out", row.feed(), row.partition(), e);
                    return null;
                }
                log.debug("Failed to give back {}/{}; trying again", row.feed(), row.partition(), e);
            }
            try {
                Thread.sleep(Duration.ofMillis(500));
            } catch (InterruptedException e) {
                return null;
            }
        }
    }

    /** At most a twentieth of the delay. Nothing if somebody waits for the turn to end: the feed has no room, or the node stops. */
    private Duration linger(String feed, Duration delay) {
        Duration part = delay.dividedBy(20);
        return !background || !open || full.contains(feed) ? Duration.ZERO : part.compareTo(LINGER) < 0 ? part : LINGER;
    }

    // -------------------------------------------------------------------------
    // Leases
    // -------------------------------------------------------------------------

    private void renewWhileOpen() {
        Duration wait = lease.dividedBy(3);
        while (true) {
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                return;
            }
            wait = renew() ? lease.dividedBy(3) : lease.dividedBy(30);
        }
    }

    private boolean renew() {
        List<Lease> held = List.copyOf(leases.values());
        if (held.isEmpty()) {
            return true;
        }
        boolean renewed = false;
        try {
            long validUntil = System.nanoTime() + lease.toNanos();
            Set<UUID> kept = store.renew(held.stream().collect(Collectors.toMap(Lease::id, one -> one.row().id())), lease);
            for (Lease one : held) {
                if (kept.contains(one.id())) {
                    one.renewed(validUntil);
                } else if (one.interrupt()) {
                    log.warn("Lost the lease on {}/{} to another node; stopping", one.row().feed(), one.row().partition());
                }
            }
            renewed = true;
        } catch (RuntimeException e) {
            log.warn("Failed to renew the leases on {}; trying again", names(held), e);
        }
        for (Lease one : held) {
            if (!one.valid() && one.interrupt()) {
                log.warn("The lease on {}/{} has run out; stopping", one.row().feed(), one.row().partition());
            }
        }
        return renewed;
    }
}

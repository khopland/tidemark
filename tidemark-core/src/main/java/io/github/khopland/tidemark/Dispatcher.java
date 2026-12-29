package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Takes the partitions and replays that are due, has each read by a thread of its own, and keeps the leases on them. */
final class Dispatcher {

    /** How long a partition is read before it gives others a turn. */
    private static final Duration TURN = Duration.ofSeconds(1);
    private static final Duration NO_LIMIT = Duration.ofDays(365);
    /** The longest a node takes to notice what other nodes changed when polling only. */
    private static final long MAX_WAIT_MILLIS = 1_000;
    /** Idle sleep when LISTEN/NOTIFY is actively delivering cross-node wakeups. */
    private static final long LISTEN_MAX_WAIT_MILLIS = 30_000;
    /** What is due but locked by somebody is tried again after this. */
    private static final long MIN_WAIT_MILLIS = 20;
    private static final Duration AFTER_INTERRUPT = Duration.ofSeconds(5);
    private static final Logger log = LoggerFactory.getLogger(Dispatcher.class);

    private final Map<String, Feed<?>> feeds;
    private final FeedStore store;
    private final FeedPoller poller;
    private final Duration lease;
    private final @Nullable WakeListener wakeListener;
    private final Map<UUID, Lease> leases = new ConcurrentHashMap<>();
    private final Semaphore signal = new Semaphore(0);
    private final Thread taking = Thread.ofVirtual().name("tidemark-take").unstarted(this::takeWhileOpen);
    private final Thread renewing = Thread.ofVirtual().name("tidemark-renew").unstarted(this::renewWhileOpen);
    private volatile boolean open = true;
    /** Turns that still can't give their partitions back leave them to the end of the lease. */
    private volatile boolean abandoned;

    Dispatcher(Map<String, Feed<?>> feeds, FeedStore store, FeedPoller poller, Duration lease, @Nullable WakeListener wakeListener) {
        this.feeds = feeds;
        this.store = store;
        this.poller = poller;
        this.lease = lease;
        this.wakeListener = wakeListener;
    }

    /** @param background false to read only when {@link #readDue} is called */
    void start(boolean background) {
        renewing.start();
        if (background) {
            if (wakeListener != null) {
                wakeListener.start();
            }
            taking.start();
        }
    }

    private long maxWaitMillis() {
        return wakeListener != null && wakeListener.isListening() ? LISTEN_MAX_WAIT_MILLIS : MAX_WAIT_MILLIS;
    }

    boolean isOpen() {
        return open;
    }

    /** Something may be due sooner than it was. */
    void signal() {
        signal.release();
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
            signal.drainPermits();
            long wait = MAX_WAIT_MILLIS;
            try {
                wait = takeDue();
                failing = false;
            } catch (Throwable t) {
                if (!failing) {
                    log.warn("Failed to take the partitions of feeds that are due; trying again every second", t);
                }
                failing = true;
            }
            try {
                if (signal.tryAcquire(wait, TimeUnit.MILLISECONDS)) {
                    log.trace("Signalled");
                }
            } catch (InterruptedException e) {
                return;
            }
        }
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
        long wait = maxWaitMillis();
        for (Map.Entry<String, Long> next : claims.next().entrySet()) {
            if (rooms.getOrDefault(next.getKey(), 0) > 0) {
                wait = Math.min(wait, next.getValue() / 1_000 + 1);
            }
        }
        return Math.max(MIN_WAIT_MILLIS, wait);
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
        for (FeedStore.Claimed claimed : claims.taken()) {
            Lease held = new Lease(claimed, validUntil, turn -> read(turn, limit));
            leases.put(held.id(), held);
            started.add(held);
            held.thread().start();
        }
        return claims;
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
            try {
                giveBack(held, turn != null ? turn.row() : held.row());
            } finally {
                leases.remove(held.id());
                signal();
            }
        }
    }

    /** Tries until it succeeds or the lease has run out, since nobody else can read the partition before that. */
    private void giveBack(Lease held, FeedRow row) {
        while (true) {
            try {
                store.end(row, held.id(), Objects.requireNonNull(held.end()));
                return;
            } catch (RuntimeException e) {
                if (abandoned || !held.valid()) {
                    log.warn("Failed to give back {}/{}; it can be read again when its lease has run out", row.feed(), row.partition(), e);
                    return;
                }
                log.debug("Failed to give back {}/{}; trying again", row.feed(), row.partition(), e);
            }
            try {
                Thread.sleep(Duration.ofMillis(500));
            } catch (InterruptedException e) {
                return;
            }
        }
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

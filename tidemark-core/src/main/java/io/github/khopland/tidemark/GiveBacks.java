package io.github.khopland.tidemark;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Gives partitions back together whose turns end at about the same time. A turn that nothing waits for may wait a moment for
 * others to end. Any other goes at once and takes along those that wait, and those that end meanwhile go together after that.
 */
final class GiveBacks {

    private static final Logger log = LoggerFactory.getLogger(GiveBacks.class);

    private static final class Waiting {
        private final FeedStore.Ended turn;
        /** Zero once another turn gives this back too. */
        private final CountDownLatch taken = new CountDownLatch(1);
        private boolean sent;
        private @Nullable Duration due;

        Waiting(FeedStore.Ended turn) {
            this.turn = turn;
        }
    }

    private final FeedStore store;
    private final Queue<Waiting> waiting = new ConcurrentLinkedQueue<>();
    /** Only who holds it takes from {@link #waiting}, and reads or changes what is in it. */
    private final ReentrantLock sending = new ReentrantLock();

    GiveBacks(FeedStore store) {
        this.store = store;
    }

    /**
     * Returns in how long the partition is due, or null if it has to be given back by itself: it may have been lost, somebody
     * has locked it, or the statement failed, perhaps because of another.
     *
     * @param linger how long to wait for others to end
     */
    @Nullable Duration giveBack(FeedStore.Ended turn, Duration linger) {
        Waiting mine = new Waiting(turn);
        waiting.add(mine);
        try {
            mine.taken.await(linger.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            // no reason to keep the partition
        }
        sending.lock();
        try {
            if (!mine.sent) {
                send();
            }
            return mine.due;
        } finally {
            sending.unlock();
        }
    }

    private void send() {
        List<Waiting> batch = new ArrayList<>();
        for (Waiting next = waiting.poll(); next != null; next = waiting.poll()) {
            next.sent = true;
            next.taken.countDown();
            batch.add(next);
        }
        try {
            Map<UUID, Duration> due = store.endAll(batch.stream().map(one -> one.turn).toList());
            batch.forEach(one -> one.due = due.get(one.turn.lease()));
        } catch (RuntimeException e) {
            log.debug("Failed to give back {} partitions together; trying each by itself", batch.size(), e);
        }
    }
}

package io.github.khopland.tidemark;

import java.util.UUID;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;

/**
 * A partition or replay that this node reads for now. Only the database knows whether it still holds, and each statement that
 * changes something asks it. This is what the node knows itself, to stop early.
 */
final class Lease {

    private final UUID id;
    private final FeedRow row;
    private final Thread thread;
    private volatile long validUntil;
    private volatile boolean interrupted;
    private volatile @Nullable TurnEnd end;

    /** @param validUntil as {@link System#nanoTime()}, counted from before the lease was asked for */
    Lease(FeedStore.Claimed claimed, long validUntil, Consumer<Lease> turn) {
        this.id = claimed.lease();
        this.row = claimed.row();
        this.validUntil = validUntil;
        this.thread = Thread.ofVirtual().name("tidemark-" + row.feed() + "/" + row.partition()).unstarted(() -> turn.accept(this));
    }

    UUID id() {
        return id;
    }

    /** The row as it was when it was taken. */
    FeedRow row() {
        return row;
    }

    Thread thread() {
        return thread;
    }

    void renewed(long validUntil) {
        this.validUntil = validUntil;
    }

    boolean valid() {
        return System.nanoTime() - validUntil < 0;
    }

    /** For just before something that can't be rolled back. */
    void check() {
        if (interrupted || !valid()) {
            throw new FeedChangedException("The lease on " + row.feed() + "/" + row.partition() + " was lost while it was read");
        }
    }

    /** Whether what fails now may fail because this node interrupted it, which says nothing of the feed or its entries. */
    boolean interrupted() {
        return interrupted;
    }

    /** Stops the turn. False if that is done already, or if it is ending by itself. */
    synchronized boolean interrupt() {
        if (end != null || interrupted) {
            return false;
        }
        interrupted = true;
        thread.interrupt();
        return true;
    }

    /** Called by the turn before it gives the partition back, which isn't to be interrupted. */
    synchronized void ending(TurnEnd end) {
        this.end = end;
        Thread.interrupted(); // cleared
    }

    /** Called by the turn if it could not give the partition back after all. */
    synchronized void goesOn() {
        this.end = null;
    }

    /** How the turn ended, or null while it is read. */
    @Nullable TurnEnd end() {
        return end;
    }
}

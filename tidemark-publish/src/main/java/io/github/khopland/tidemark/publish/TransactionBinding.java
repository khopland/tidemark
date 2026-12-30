package io.github.khopland.tidemark.publish;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Finds the transaction that a {@link PublishedFeed#append append} without a connection belongs to, such as the one that a
 * framework has opened for the calling thread. Set it with {@link PublishedFeeds.Builder#transactions}, or for some appends with
 * {@link PublishedFeed#in}.
 */
@FunctionalInterface
public interface TransactionBinding {

    /** There is no such transaction, and events are appended at once. */
    TransactionBinding NONE = _ -> false;

    /** An append to run in a transaction. */
    interface Work {

        /** Appends on a connection of the database that the feeds are in. Call it once, now or later. */
        void run(Connection conn) throws SQLException;

        /**
         * Lets those that read the feed know. Call it after the commit or, if there is no telling when that is, after
         * {@link #run}. Without it they see the events at their next poll.
         *
         * @param committed whether the transaction has committed, or else will shortly
         */
        void wakeReaders(boolean committed);
    }

    /**
     * Runs {@code work} in the current transaction, now or before that commits. Returns false if there is none, and the events
     * are then appended at once. Throws if there is one that they can't be appended in.
     */
    boolean join(Work work) throws SQLException;
}

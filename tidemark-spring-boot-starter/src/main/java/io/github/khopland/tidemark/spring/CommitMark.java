package io.github.khopland.tidemark.spring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Tells whether the current transaction has committed. Spring says it is active while its callbacks run after the commit, but
 * nothing commits what they write in it. The mark hears of the commit before the others, if it was made before it.
 */
final class CommitMark implements TransactionSynchronization {

    private static final Logger log = LoggerFactory.getLogger(CommitMark.class);

    private boolean committed;
    private boolean joined;

    private CommitMark() {}

    /** The mark of the current transaction, whose synchronization must be active. */
    static CommitMark current() {
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            if (synchronization instanceof CommitMark mark) {
                return mark;
            }
        }
        CommitMark mark = new CommitMark();
        TransactionSynchronizationManager.registerSynchronization(mark);
        return mark;
    }

    /** Whether there is a commit to come, for something that is written in the transaction in that case. */
    boolean join() {
        joined |= !committed;
        return !committed;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public void afterCommit() {
        committed = true;
    }

    @Override
    public void afterCompletion(int status) {
        if (joined && !committed && status == STATUS_COMMITTED) {
            log.error("An event was appended in a callback after the commit of a transaction, which was taken for one that is still open, so"
                + " the event may be lost. Call SpringTransactionBinding.watch(transactionManager) for a transaction manager that isn't a bean");
        }
    }
}

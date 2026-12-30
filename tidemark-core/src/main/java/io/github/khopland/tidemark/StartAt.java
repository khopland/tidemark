package io.github.khopland.tidemark;


/** Where a new feed or sink starts. It has no effect once a cursor has been stored. */
public enum StartAt {

    /** With the oldest event retention has kept. */
    OLDEST,

    /** With the first event published after the sink is added. */
    LATEST
}

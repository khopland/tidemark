package io.github.khopland.feedmark;

import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/** What to do with a {@link Throwable} from a source, handler or observer. */
final class Failures {

    private static final Logger log = LoggerFactory.getLogger(Failures.class);

    private Failures() {}

    /**
     * Whether the JVM itself fails, such as when it is out of memory, which says nothing of the feed it hit. Every other
     * failure is the feed's own, also if it is an {@link Error}.
     */
    private static boolean isFatal(Throwable t) {
        return t instanceof VirtualMachineError && !(t instanceof StackOverflowError);
    }

    static void rethrowFatal(Throwable t) {
        if (isFatal(t)) {
            throw (Error) t;
        }
    }

    /** What failed, as an exception for whoever only takes those. Throws {@code t} if it is fatal. */
    static Exception asException(Throwable t) {
        rethrowFatal(t);
        return t instanceof Exception e ? e : new FeedException(t.toString(), t);
    }

    /** Calls an observer, which never fails what it observes. */
    static <R extends @Nullable Object> R observed(R fallback, Supplier<R> callback) {
        try {
            return callback.get();
        } catch (Throwable t) {
            log.atLevel(isFatal(t) ? Level.ERROR : Level.DEBUG).log("Observer callback failed: {}", t.toString());
            return fallback;
        }
    }

    static void observe(Runnable callback) {
        Failures.<@Nullable Void>observed(null, () -> {
            callback.run();
            return null;
        });
    }
}

package io.github.khopland.tidemark;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.assertj.core.api.Assertions.assertThat;

/** Which feeds a node looks at, with a shortest wait of 10 and a longest of 1,000. */
@Timeout(10)
final class LooksTest {

    private static final Set<String> ALL = Set.of("a", "b", "c");

    /** Far from 0, and about to overflow, as {@link System#nanoTime()} may. */
    private final AtomicLong clock = new AtomicLong(Long.MAX_VALUE - 30);
    private final Looks looks = new Looks(ALL, 2, 10, () -> 1_000, clock::get);

    @Test
    void looksOnlyAtTheFeedsThatHaveSomethingDue() throws Exception {
        assertThat(looks.start()).isEqualTo(ALL);
        looks.end(Map.of("a", 5L, "b", 12L, "c", 500L));

        clock.addAndGet(10); // what is due before the shortest wait is over waits for that
        looks.await();
        assertThat(looks.start()).containsExactly("a");
        looks.in("a", 3); // its turn has ended before the look has
        looks.end(Map.of());

        clock.addAndGet(10);
        looks.await();
        assertThat(looks.start()).containsExactlyInAnyOrder("a", "b");
        looks.end(Map.of());
        looks.now("c");
        looks.await(); // which waits for nothing
        assertThat(looks.start()).containsExactly("c");
        assertThat(looks.start()).as("nothing is known to be due").isEmpty();
    }

    @Test
    void looksAtAllFeedsIfThereAreFew() {
        Looks few = new Looks(ALL, 3, 10, () -> 1_000, clock::get);
        few.start();
        few.end(Map.of("a", 0L));
        clock.addAndGet(10);
        assertThat(few.start()).isEqualTo(ALL);
    }

    @Test
    void looksAtAllFeedsEveryFewLooks() throws Exception {
        looks.start();
        for (int look = 1; look < 5; look++) {
            looks.end(Map.of("a", 0L));
            clock.addAndGet(10);
            looks.await();
            assertThat(looks.start()).containsExactly("a");
        }
        looks.end(Map.of("a", 0L));
        clock.addAndGet(10);
        assertThat(looks.start()).as("others may have changed something").isEqualTo(ALL);
    }

    @Test
    void looksAtAllFeedsAfterTheLongestWaitOrWhenTold() throws Exception {
        looks.start();
        looks.end(Map.of("a", 5_000L));
        clock.addAndGet(1_000);
        looks.await();
        assertThat(looks.start()).isEqualTo(ALL);

        looks.now(); // during a look, which may have been too early to see why
        looks.end(Map.of());
        looks.await();
        assertThat(looks.start()).isEqualTo(ALL);

        looks.failed(20);
        clock.addAndGet(20);
        looks.await();
        assertThat(looks.start()).as("what it knew is lost").isEqualTo(ALL);
    }
}

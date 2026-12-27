package io.github.khopland.tidemark.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedEvent;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.FeedOptions;
import io.github.khopland.tidemark.FeedPublication;
import io.github.khopland.tidemark.PoisonPolicy;
import io.github.khopland.tidemark.PublishedFeed;
import io.github.khopland.tidemark.source.FeedSource;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** What docs/feeds.md says about feeds that push tasks to Varde, and tasks that append events. Neither library knows the other. */
final class WithVardeTest {

    interface OrderEvents extends PublishedFeed<String> {}

    /** Pushes a task for each order, with the position of the feed. */
    private final class Orders implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return source;
        }

        @Override
        public void configure(FeedOptions.Builder options) {
            options.poisonPolicy(PoisonPolicy.DEAD_LETTER);
        }

        @Override
        public void onEntry(String order, FeedContext ctx) throws Exception {
            Varde.Pusher tasks = varde.on(ctx.connection());
            tasks.push(TaskDraft.of(Shipping.class, order, order));
            ctx.afterCommit(tasks::afterCommit);
            if (order.startsWith("bad")) {
                throw new IllegalArgumentException(order);
            }
        }
    }

    /** Appends an event for each order, with the completion of the task. */
    private final class Shipping implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.retryPolicy(RetryPolicy.none());
        }

        @Override
        public Decision handle(Task<String> task) {
            OrderEvents events = tester.feeds().publisher(OrderEvents.class);
            task.onCommit(conn -> events.on(conn).append(task.identifier(), "shipped"));
            handled.add(task.payload());
            return task.payload().startsWith("lost")
                ? Decision.deadLetter(new IllegalStateException("lost")) : Decision.success();
        }
    }

    private final MemoryFeed<String> source = MemoryFeed.of();
    private final BlockingQueue<String> handled = new LinkedBlockingQueue<>();
    private final List<String> shipped = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final FeedTester tester = FeedTester.of(feeds -> feeds.handler(new Orders())
        .publish(FeedPublication.of(OrderEvents.class).to("list", events -> events.stream().map(FeedEvent::key).forEach(shipped::add))));

    private Varde varde;

    @BeforeEach
    void startVarde() {
        varde = Varde.builder(tester.dataSource()).handler(new Shipping()).build();
        varde.start();
    }

    /** Closing waits for the tasks that run, so what they commit is there afterwards. */
    @AfterEach
    void closeVarde() {
        varde.close();
    }

    @Test
    void tasksComeWithThePageAndEventsWithTheTask() throws Exception {
        source.append(List.of("order-1", "bad-2", "lost-3", "order-4"));
        tester.read("orders");

        assertThat(List.of(next(), next(), next())).containsExactlyInAnyOrder("order-1", "lost-3", "order-4");
        varde.close();
        assertThat(handled).as("the task of the entry that failed").isEmpty();
        tester.read();
        assertThat(shipped).containsExactlyInAnyOrder("order-1", "order-4");
    }

    private String next() throws InterruptedException {
        String order = handled.poll(Duration.ofSeconds(20).toMillis(), TimeUnit.MILLISECONDS);
        assertThat(order).as("the next task").isNotNull();
        return order;
    }
}

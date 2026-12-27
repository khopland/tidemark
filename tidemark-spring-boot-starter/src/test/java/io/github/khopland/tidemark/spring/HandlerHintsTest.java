package io.github.khopland.tidemark.spring;

import java.util.List;

import io.github.khopland.tidemark.FeedContext;
import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.PublishedFeed;
import io.github.khopland.tidemark.source.FeedSource;

import org.junit.jupiter.api.Test;
import org.springframework.aot.generate.DefaultGenerationContext;
import org.springframework.aot.generate.InMemoryGeneratedFiles;
import org.springframework.aot.generate.NameGenerator;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.aot.ApplicationContextAotGenerator;
import org.springframework.core.ResolvableType;
import org.springframework.javapoet.ClassName;

import static org.assertj.core.api.Assertions.assertThat;

class HandlerHintsTest {

    record Order(String id, List<Line> lines) {}

    record Line(String product) {}

    record Event(String what) {}

    interface Events extends PublishedFeed<Event> {}

    /** Has the methods that a feed looks for, of which its beans override nothing themselves. */
    abstract static class ReaderBase implements FeedHandler<Event> {
        @Override
        public void onEntry(Event event, FeedContext ctx) {}
    }

    static class EventReader extends ReaderBase {
        @Override
        public FeedSource source() {
            throw new UnsupportedOperationException();
        }
    }

    static final class OrderFeed implements FeedHandler<List<Order>> {
        @Override
        public FeedSource source() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void onEntry(List<Order> orders, FeedContext ctx) {}
    }

    @Configuration
    static class Config {
        @Bean
        EventReader events() {
            return new EventReader();
        }

        @Bean
        OrderFeed orders() {
            return new OrderFeed();
        }
    }

    @Test
    void registersTheEntriesOfHandlersThatAreBeans() {
        RuntimeHints hints = hintsOf(Config.class);
        for (Class<?> entry : List.of(Order.class, Line.class, Event.class)) {
            assertThat(RuntimeHintsPredicates.reflection().onConstructorInvocation(entry.getDeclaredConstructors()[0])).accepts(hints);
            assertThat(RuntimeHintsPredicates.reflection().onMethodInvocation(entry.getRecordComponents()[0].getAccessor())).accepts(hints);
        }
    }

    @Test
    void letsAFeedSeeWhichMethodsItsHandlerHas() {
        RuntimeHints hints = hintsOf(Config.class);
        assertThat(List.of(EventReader.class, ReaderBase.class, FeedHandler.class))
            .allSatisfy(type -> assertThat(RuntimeHintsPredicates.reflection().onType(type)).accepts(hints));
    }

    private static RuntimeHints hintsOf(Class<?> config) {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.register(config);
            DefaultGenerationContext generated = new DefaultGenerationContext(
                new NameGenerator(ClassName.get(HandlerHintsTest.class)), new InMemoryGeneratedFiles());
            new ApplicationContextAotGenerator().processAheadOfTime(ctx, generated);
            return generated.getRuntimeHints();
        }
    }

    @Test
    void findsWhatFeedsReadAndPublish() {
        assertThat(HandlerHints.entriesOf(ResolvableType.forClass(Events.class))).containsExactly(Event.class);
        assertThat(HandlerHints.entriesOf(ResolvableType.forClass(EventReader.class))).containsExactly(Event.class);
        assertThat(HandlerHints.entriesOf(ResolvableType.forClass(String.class))).isEmpty();
    }
}

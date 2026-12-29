package io.github.khopland.tidemark.spring;

import java.util.List;

import io.github.khopland.tidemark.FeedDefinition;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.PublishedFeed;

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

    static final class EventReader implements FeedDefinition<Event> {
        @Override
        public FeedSpec<Event> spec() {
            throw new UnsupportedOperationException();
        }
    }

    static final class OrderFeed implements FeedDefinition<List<Order>> {
        @Override
        public FeedSpec<List<Order>> spec() {
            throw new UnsupportedOperationException();
        }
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
    void registersTheEntriesOfDefinitionsThatAreBeans() {
        RuntimeHints hints = hintsOf(Config.class);
        for (Class<?> entry : List.of(Order.class, Line.class, Event.class)) {
            assertThat(RuntimeHintsPredicates.reflection().onConstructorInvocation(entry.getDeclaredConstructors()[0])).accepts(hints);
            assertThat(RuntimeHintsPredicates.reflection().onMethodInvocation(entry.getRecordComponents()[0].getAccessor())).accepts(hints);
        }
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

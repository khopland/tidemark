package io.github.khopland.tidemark;

import java.util.List;

import io.github.khopland.tidemark.publish.PublishedFeed;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The names that positions are stored under. If a line here has to change, feeds in production start over. */
final class NamesTest {

    interface Base<T> extends PublishedFeed<List<T>> {}

    interface OrderEvents extends Base<String> {}

    @FeedName("chosen")
    interface Named extends PublishedFeed<String> {}

    interface Raw<T> extends PublishedFeed<T> {}

    @ParameterizedTest
    @CsvSource({"OrdersFeed,orders", "OrdersFeedHandler,orders", "OrdersHandler,orders", "HTTPServerFeed,http-server", "V2OrdersFeed,v2-orders",
        "Order_Lines,order-lines", "Feed,feed", "OrdersTopic,orders", "releases,releases"})
    void classNamesBecomeKebabCase(String type, String name) {
        assertThat(Names.kebab(type)).isEqualTo(name);
    }

    @Test
    void anAnnotationWins() {
        assertThat(Names.of(Named.class, PublishedFeed.class)).isEqualTo("chosen");
        assertThat(Names.of(OrderEvents.class, PublishedFeed.class)).isEqualTo("order-events");
    }

    @Test
    void typeArgumentsAreFoundThroughInterfacesInBetween() throws Exception {
        assertThat(Names.argument(OrderEvents.class, PublishedFeed.class))
            .isEqualTo(NamesTest.class.getDeclaredField("strings").getGenericType());
        assertThatThrownBy(() -> Names.argument(Raw.class, PublishedFeed.class)).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("must say what the type argument");
    }

    @SuppressWarnings("unused") // for its type
    private static List<String> strings = List.of();
}

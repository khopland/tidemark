package io.github.khopland.tidemark;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * The name under which the position of a {@link FeedDefinition}, or the events of a {@link PublishedFeed}, are kept. Without it,
 * the name is made from the class name: {@code OrderEventsFeed} is {@code order-events}. With it, the class can be renamed
 * without starting over.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface FeedName {

    /** Lower case letters, digits, {@code _} and {@code -}, at most 64, such as {@code order-events}. */
    String value();
}

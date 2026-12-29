package io.github.khopland.tidemark.spring;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.tidemark.FeedDefinition;
import io.github.khopland.tidemark.FeedSpec;
import io.github.khopland.tidemark.PublishedFeed;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.ResolvableType;

/**
 * Registers GraalVM native-image reflection hints for entry types of {@link FeedDefinition},
 * {@link FeedSpec}, and {@link PublishedFeed} beans.
 */
final class HandlerHints implements BeanRegistrationAotProcessor {

    @Override
    public @Nullable BeanRegistrationAotContribution processAheadOfTime(RegisteredBean bean) {
        Class<?> type = bean.getBeanClass();
        if (!FeedDefinition.class.isAssignableFrom(type) && !FeedSpec.class.isAssignableFrom(type)) {
            return null;
        }
        Class<?>[] entries = entriesOf(bean.getBeanType());
        if (entries.length == 0) {
            return null;
        }
        return (context, _) -> register(context.getRuntimeHints(), entries);
    }

    static void register(RuntimeHints hints, Class<?>... entries) {
        new BindingReflectionHintsRegistrar().registerReflectionHints(hints.reflection(), entries);
    }

    /** What the feed definition, spec, or published feed has in its type arguments. */
    static Class<?>[] entriesOf(ResolvableType type) {
        Set<Class<?>> entries = new LinkedHashSet<>();
        for (Class<?> feed : List.of(FeedDefinition.class, FeedSpec.class, PublishedFeed.class)) {
            for (ResolvableType entry : type.as(feed).getGenerics()) {
                collect(entry, entries);
            }
        }
        return entries.toArray(Class<?>[]::new);
    }

    /** Also what is in a {@code List<Order>} or an {@code Order[]}. */
    private static void collect(ResolvableType type, Set<Class<?>> entries) {
        if (type.isArray()) {
            collect(type.getComponentType(), entries);
            return;
        }
        Class<?> found = type.resolve();
        if (found != null && !found.isPrimitive() && !found.getName().startsWith("java.")) {
            entries.add(found);
        }
        for (ResolvableType argument : type.getGenerics()) {
            collect(argument, entries);
        }
    }
}

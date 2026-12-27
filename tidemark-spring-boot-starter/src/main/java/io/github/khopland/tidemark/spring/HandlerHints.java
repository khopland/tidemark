package io.github.khopland.tidemark.spring;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.tidemark.FeedHandler;
import io.github.khopland.tidemark.PublishedFeed;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.ReflectionHints;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.ResolvableType;
import org.springframework.util.ClassUtils;

/**
 * Lets a native image read the entries of the handlers that are beans, as far as their types tell, and see which methods the
 * handlers have.
 */
final class HandlerHints implements BeanRegistrationAotProcessor {

    @Override
    public @Nullable BeanRegistrationAotContribution processAheadOfTime(RegisteredBean bean) {
        Class<?> handler = bean.getBeanClass();
        if (!FeedHandler.class.isAssignableFrom(handler)) {
            return null;
        }
        Class<?>[] entries = entriesOf(bean.getBeanType());
        return (context, _) -> {
            register(context.getRuntimeHints(), entries);
            registerMethods(context.getRuntimeHints().reflection(), handler);
        };
    }

    /** A feed looks up whether its handler overrides some methods, which may be in a class or interface above it. */
    private static void registerMethods(ReflectionHints reflection, Class<?> handler) {
        ClassUtils.getAllInterfacesForClassAsSet(handler).forEach(reflection::registerType);
        for (Class<?> type = handler; type != null && type != Object.class; type = type.getSuperclass()) {
            reflection.registerType(type);
        }
    }

    static void register(RuntimeHints hints, Class<?>... entries) {
        new BindingReflectionHintsRegistrar().registerReflectionHints(hints.reflection(), entries);
    }

    /** What the feed or published feed has in its type arguments. */
    static Class<?>[] entriesOf(ResolvableType type) {
        Set<Class<?>> entries = new LinkedHashSet<>();
        for (Class<?> feed : List.of(FeedHandler.class, PublishedFeed.class)) {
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

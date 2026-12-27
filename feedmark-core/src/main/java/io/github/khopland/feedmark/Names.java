package io.github.khopland.feedmark;

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;

/**
 * The names that classes are stored under, and their type arguments. The rules must stay as they are, and those of Varde
 * 0.3.0: a feed that gets another name starts over.
 */
final class Names {

    private static final Pattern SUFFIX = Pattern.compile(
        "(?<=.)(?:(?:BatchTopic|Pipeline|KeyTopic|Topic|Workflow|Feed)?Handler|Topic|Workflow|Feed)$");
    /** Where a word starts: {@code orderPaid}, {@code v2Orders}, {@code HTTPServer}. */
    private static final Pattern WORD = Pattern.compile("(?<=[\\p{Ll}\\d])(?=\\p{Lu})|(?<=\\p{Lu})(?=\\p{Lu}\\p{Ll})|[_$]+");

    private Names() {}

    /**
     * The name of a class that implements {@code root}: what {@link FeedName} says, or else its own in kebab case. If it
     * implements an interface that extends {@code root}, that one is asked first.
     */
    static String of(Class<?> type, Class<?> root) {
        Class<?> unwrapped = unwrapProxy(type);
        Class<?> canonical = canonical(unwrapped, root);
        FeedName explicit = canonical.getAnnotation(FeedName.class);
        if (explicit == null) {
            explicit = unwrapped.getAnnotation(FeedName.class);
        }
        if (explicit != null) {
            return explicit.value();
        }
        String simple = canonical.getSimpleName();
        if (Proxy.isProxyClass(canonical) || canonical.isHidden() || simple.isEmpty()) {
            throw new IllegalArgumentException(canonical.getName() + " has no name of its own to store; use a named class or @FeedName");
        }
        return kebab(simple);
    }

    static String kebab(String simpleName) {
        String words = WORD.matcher(SUFFIX.matcher(simpleName).replaceFirst("")).replaceAll("-");
        return (words.startsWith("-") ? words.substring(1) : words).toLowerCase(Locale.ROOT);
    }

    /** The most specific interface that {@code type} implements and that extends {@code root}, or itself if there is none. */
    private static Class<?> canonical(Class<?> type, Class<?> root) {
        if (type.isInterface()) {
            return type;
        }
        Set<Class<?>> found = new LinkedHashSet<>();
        collect(type, root, found);
        List<Class<?>> leaves = found.stream()
            .filter(c -> found.stream().noneMatch(other -> other != c && c.isAssignableFrom(other))).toList();
        if (leaves.size() > 1) {
            throw new IllegalArgumentException(type.getName() + " implements multiple unrelated " + root.getSimpleName()
                + " interfaces: " + leaves.stream().map(Class::getName).toList());
        }
        return leaves.isEmpty() ? type : leaves.getFirst();
    }

    /** A generic interface, such as an application's own base, is no feed by itself. */
    private static void collect(Class<?> type, Class<?> root, Set<Class<?>> out) {
        for (Class<?> implemented : type.getInterfaces()) {
            if (root.isAssignableFrom(implemented) && implemented != root && implemented.getTypeParameters().length == 0) {
                out.add(implemented);
            }
            collect(implemented, root, out);
        }
        Class<?> parent = type.getSuperclass();
        if (parent != null && parent != Object.class) {
            collect(parent, root, out);
        }
    }

    /** The class behind a subclass that Spring, Quarkus or Micronaut generated. */
    static Class<?> unwrapProxy(Class<?> type) {
        Class<?> parent = type.getSuperclass();
        return isProxySubclass(type) && parent != null && parent != Object.class ? unwrapProxy(parent) : type;
    }

    private static boolean isProxySubclass(Class<?> type) {
        if (type.isInterface() || type.isPrimitive() || type.isArray() || Proxy.isProxyClass(type)) {
            return false;
        }
        String name = type.getName();
        return type.isSynthetic() || name.contains("$$") || name.endsWith("_ClientProxy") || name.endsWith("_Subclass")
            || name.contains("$Intercepted");
    }

    /** What the only type parameter of {@code target} is in {@code type}, which implements it. */
    static Type argument(Class<?> type, Class<?> target) {
        Type found = argument(unwrapProxy(type), target, Map.of());
        if (found == null || found instanceof TypeVariable<?>) {
            throw new IllegalArgumentException(type.getName() + " must say what the type argument of " + target.getSimpleName() + " is");
        }
        return found;
    }

    /** Looks for {@code target} above {@code type}, whose own type variables stand for {@code bindings}. */
    private static @Nullable Type argument(@Nullable Type type, Class<?> target, Map<TypeVariable<?>, Type> bindings) {
        Class<?> raw;
        Map<TypeVariable<?>, Type> own = new HashMap<>();
        if (type instanceof ParameterizedType generic) {
            raw = (Class<?>) generic.getRawType();
            Type[] args = generic.getActualTypeArguments();
            if (raw == target) {
                return substitute(args[0], bindings);
            }
            for (int i = 0; i < args.length; i++) {
                own.put(raw.getTypeParameters()[i], substitute(args[i], bindings));
            }
        } else if (type instanceof Class<?> plain && plain != target) {
            raw = plain;
        } else {
            return null; // the top, or target without its type arguments
        }
        for (Type parent : raw.getGenericInterfaces()) {
            Type found = argument(parent, target, own);
            if (found != null) {
                return found;
            }
        }
        return argument(raw.getGenericSuperclass(), target, own);
    }

    private static Type substitute(Type type, Map<TypeVariable<?>, Type> bindings) {
        return switch (type) {
            case TypeVariable<?> variable -> bindings.getOrDefault(variable, variable);
            case ParameterizedType generic -> new Generic((Class<?>) generic.getRawType(), generic.getOwnerType(),
                Stream.of(generic.getActualTypeArguments()).map(arg -> substitute(arg, bindings)).toList());
            case GenericArrayType array -> new GenericArray(substitute(array.getGenericComponentType(), bindings));
            default -> type;
        };
    }

    /** Equal to the JDK's own {@link ParameterizedType} of the same type, and it to this one. */
    private record Generic(Class<?> rawType, @Nullable Type ownerType, List<Type> arguments) implements ParameterizedType {
        @Override
        public Type[] getActualTypeArguments() {
            return arguments.toArray(Type[]::new);
        }

        @Override
        public Type getRawType() {
            return rawType;
        }

        @Override
        public @Nullable Type getOwnerType() {
            return ownerType;
        }

        @Override
        public boolean equals(@Nullable Object o) {
            return o instanceof ParameterizedType other && rawType.equals(other.getRawType())
                && Objects.equals(ownerType, other.getOwnerType()) && arguments.equals(List.of(other.getActualTypeArguments()));
        }

        @Override
        public int hashCode() {
            return arguments.hashCode() ^ Objects.hashCode(ownerType) ^ rawType.hashCode();
        }

        @Override
        public String toString() {
            return rawType.getName() + arguments.stream().map(Type::getTypeName).collect(Collectors.joining(", ", "<", ">"));
        }
    }

    /** Equal to the JDK's own {@link GenericArrayType} of the same type, and it to this one. */
    private record GenericArray(Type component) implements GenericArrayType {
        @Override
        public Type getGenericComponentType() {
            return component;
        }

        @Override
        public boolean equals(@Nullable Object o) {
            return o instanceof GenericArrayType other && component.equals(other.getGenericComponentType());
        }

        @Override
        public int hashCode() {
            return component.hashCode();
        }

        @Override
        public String toString() {
            return component.getTypeName() + "[]";
        }
    }
}

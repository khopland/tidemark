package io.github.khopland.tidemark.publish;

import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * Finds the {@link EventCodec} for a type of event. Without another one, only {@code String} and {@code byte[]} can be
 * published; {@link JacksonEventCodecs} takes the rest.
 */
@FunctionalInterface
public interface EventCodecs {

    /** {@code String} as UTF-8 ({@code text}), and {@code byte[]} as it is ({@code bin}). */
    EventCodecs PLAIN = type -> type == String.class
        ? codec("text", (String text) -> text.getBytes(StandardCharsets.UTF_8), bytes -> new String(bytes, StandardCharsets.UTF_8))
        : type == byte[].class ? codec("bin", (byte[] bytes) -> bytes, bytes -> bytes) : null;

    /** The codec for {@code type}, or null if there is none. */
    @Nullable EventCodec<?> codecFor(Type type);

    /** These, and {@code next} for the types that these don't know. */
    default EventCodecs or(EventCodecs next) {
        return type -> {
            EventCodec<?> codec = codecFor(type);
            return codec != null ? codec : next.codecFor(type);
        };
    }

    /** A codec of two functions. */
    static <E> EventCodec<E> codec(String contentType, Function<E, byte[]> encode, Function<byte[], E> decode) {
        return new EventCodec<>() {
            @Override
            public String contentType() {
                return contentType;
            }

            @Override
            public byte[] encode(E event) {
                return encode.apply(event);
            }

            @Override
            public E decode(byte[] bytes) {
                return decode.apply(bytes);
            }
        };
    }
}

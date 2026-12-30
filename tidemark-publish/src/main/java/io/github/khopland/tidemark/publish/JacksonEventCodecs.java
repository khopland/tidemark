package io.github.khopland.tidemark.publish;

import java.lang.reflect.Type;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;

/** Events as JSON, with Jackson 3, which the application has to depend on. {@code String} and {@code byte[]} stay as they are. */
public final class JacksonEventCodecs implements EventCodecs {

    private final JsonMapper mapper;

    public JacksonEventCodecs() {
        this(JsonMapper.builder().findAndAddModules().build());
    }

    public JacksonEventCodecs(JsonMapper mapper) {
        this.mapper = Objects.requireNonNull(mapper, "mapper");
    }

    @Override
    public @Nullable EventCodec<?> codecFor(Type type) {
        EventCodec<?> plain = PLAIN.codecFor(type);
        if (plain != null) {
            return plain;
        }
        JavaType java = mapper.constructType(type);
        return EventCodecs.<Object>codec("json", event -> mapper.writerFor(java).writeValueAsBytes(event), bytes -> mapper.readValue(bytes, java));
    }
}

package io.github.khopland.tidemark;

/**
 * Transforms an event payload from one schema version to the next (for example v1 -&gt; v2)
 * before deserialization, enabling zero-downtime schema evolution across reads, replays, and
 * dead-letter retries.
 */
@FunctionalInterface
public interface Upcaster {

    /**
     * Transforms the raw payload bytes from {@code fromVersion} to {@code fromVersion + 1}.
     *
     * @param payload     raw encoded payload bytes (e.g., UTF-8 JSON)
     * @param contentType media type of the payload (e.g., {@code application/json})
     * @return upgraded payload bytes
     */
    byte[] upcast(byte[] payload, String contentType) throws Exception;
}

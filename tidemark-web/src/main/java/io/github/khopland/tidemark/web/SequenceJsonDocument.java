package io.github.khopland.tidemark.web;

import java.util.List;

import org.jspecify.annotations.Nullable;

/** Wire representation of a sequence-paged JSON published feed document, shared by {@link PublishedFeedSource} and {@link SequenceJsonFormat}. */
record SequenceJsonDocument<E>(String feed, long trimmed, long last, boolean more, @Nullable Long atPosition, List<PublishedEntry<E>> events) {}

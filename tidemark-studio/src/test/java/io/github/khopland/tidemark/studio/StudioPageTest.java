package io.github.khopland.tidemark.studio;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The page as it was built from {@code frontend}, where its own tests are. Those also see to that what comes from the feeds, and
 * so from anybody, is only shown as text.
 */
final class StudioPageTest {

    /**
     * Studio doesn't know where it is mounted, and may be opened without a slash at the end. A file next to the page would be
     * looked for in the wrong place, and one from elsewhere would let others into Studio.
     */
    @Test
    void thePageNeedsNoOtherFile() {
        String page = page();
        String markup = page.replaceAll("(?s)(<(script|style)\\b[^>]*>).*?</\\2>", "$1");
        assertThat(markup).contains("<div id=\"root\">", "<script", "<style");
        assertThat(markup).doesNotContainPattern("(src|href)=\"(?!data:)");
        assertThat(page).doesNotContain("@import", "sourceMappingURL");
    }

    private static String page() {
        try (InputStream in = Objects.requireNonNull(TidemarkStudio.class.getResourceAsStream("index.html"),
            "No page: build this module without -DskipFrontend first")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}

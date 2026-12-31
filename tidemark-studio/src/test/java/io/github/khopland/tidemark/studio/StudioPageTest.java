package io.github.khopland.tidemark.studio;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The page shows errors, keys and entries that come from the feeds, and so from anybody. All of it has to go through {@code show},
 * which only takes what {@code html`...`} has escaped.
 */
final class StudioPageTest {

    private final String page = page();

    @Test
    void onlyShowWritesMarkup() {
        assertThat(page).containsOnlyOnce(".innerHTML = content.text;").containsOnlyOnce("innerHTML");
        assertThat(page).doesNotContain("outerHTML", "insertAdjacentHTML", "document.write", "srcdoc", "eval(", "new Function");
        assertThat(page).containsOnlyOnce("if (!(content instanceof Html)) throw");
        assertThat(page).containsOnlyOnce("new Html(").contains("return new Html(parts.reduce((text, part, i) => text + markup(values[i - 1]) + part));");
    }

    /** Escaping doesn't help in such an attribute: the browser undoes it before it runs the script. */
    @Test
    void noAttributeHoldsScript() {
        assertThat(page).doesNotContainPattern(Pattern.compile("\\son[a-z]+\\s*=\\s*[\"'`]", Pattern.CASE_INSENSITIVE));
        assertThat(page).doesNotContainIgnoringCase("javascript:");
    }

    /** A relative address would be looked for next to Studio, and not in it, when it is opened without a slash at the end. */
    @Test
    void everyRequestGoesToWhereStudioIsMounted() {
        assertThat(page).contains("fetch(`${base}/api/overview`)");
        assertThat(page).doesNotContainPattern("fetch\\((?!`\\$\\{base}/api/)");
    }

    private static String page() {
        try (InputStream in = Objects.requireNonNull(TidemarkStudio.class.getResourceAsStream("index.html"))) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}

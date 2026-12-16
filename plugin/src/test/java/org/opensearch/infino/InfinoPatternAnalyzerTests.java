/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Which text fields the table serves with the pattern analyzer, and which mappings it refuses. */
public class InfinoPatternAnalyzerTests extends OpenSearchTestCase {

    /** An index whose analyzer {@code upper} is a pattern analyzer with {@code lowercase: false}, which is refused. */
    private static final Settings UPPER = Settings.builder().put("index.analysis.analyzer.upper.type", "pattern").put("index.analysis.analyzer.upper.lowercase", false).build();

    private static Map<String, Object> mapping(String json) {
        return InfinoNative.object(json);
    }

    /**
     * A text multi-field with a pattern analyzer, refused or not, is no
     * reason to refuse the mapping: the table keeps no column of a text
     * multi-field, so a query on it is refused instead, as for any text
     * multi-field. Before, the whole index was refused.
     */
    public void testATextMultiFieldWithAPatternAnalyzerIsNotRefused() {
        Map<String, Object> m = mapping(
            "{\"properties\":{\"title\":{\"type\":\"text\",\"fields\":{\"pat\":{\"type\":\"text\",\"analyzer\":\"pattern\"},\"up\":{\"type\":\"text\",\"analyzer\":\"upper\"}}}}}"
        );
        assertNull(InfinoPatternAnalyzer.refusal(m, UPPER));
        assertEquals(List.of(), InfinoPatternAnalyzer.fields(propertiesOf(m), UPPER));
        // A dynamic template whose `fields` adds one is accepted too, so the document that maps it is.
        Map<String, Object> dynamic = mapping(
            "{\"dynamic_templates\":[{\"hosts\":{\"match\":\"h_*\",\"mapping\":{\"type\":\"text\",\"fields\":{\"pat\":{\"type\":\"text\",\"analyzer\":\"upper\"}}}}}]}"
        );
        assertNull(InfinoPatternAnalyzer.refusal(dynamic, UPPER));
        // The field's own analyzer is still judged.
        String why = InfinoPatternAnalyzer.refusal(mapping("{\"properties\":{\"title\":{\"type\":\"text\",\"analyzer\":\"upper\"}}}"), UPPER);
        assertNotNull(why);
        assertTrue(why, why.startsWith("[infino] field [title] uses analyzer [upper], a pattern analyzer with [lowercase: false]"));
    }

    /** On the hosted service, which does not serve the pattern analyzer yet, a mapping that would index a field with it is refused, naming the field. */
    public void testTheHostedServiceRefusesAPatternField() {
        Map<String, Object> m = mapping("{\"properties\":{\"msg\":{\"type\":\"text\"},\"host\":{\"type\":\"text\",\"analyzer\":\"pattern\"}}}");
        assertEquals(
            "[infino] field [host] uses the pattern analyzer, which tables on the hosted service do not serve yet",
            InfinoPatternAnalyzer.hostedRefusal(m, Settings.EMPTY)
        );
        assertNull(InfinoPatternAnalyzer.hostedRefusal(mapping("{\"properties\":{\"msg\":{\"type\":\"text\"}}}"), Settings.EMPTY));
        // A multi-field has no column, so it is not indexed with it there either.
        assertNull(
            InfinoPatternAnalyzer.hostedRefusal(
                mapping("{\"properties\":{\"msg\":{\"type\":\"text\",\"fields\":{\"pat\":{\"type\":\"text\",\"analyzer\":\"pattern\"}}}}}"),
                Settings.EMPTY
            )
        );
    }

    /** An analyzer the index declares with the pattern analyzer's defaults is that analyzer; one with other settings, or none at all, is not. */
    public void testServedPatternResolvesTheIndexsAnalyzers() {
        Settings settings = Settings.builder()
            .put(UPPER)
            .put("index.analysis.analyzer.pat.type", "pattern")
            .put("index.analysis.analyzer.split.tokenizer", "pattern")
            .putList("index.analysis.analyzer.split.filter", "lowercase")
            .build();
        assertTrue(InfinoPatternAnalyzer.servedPattern("pattern", settings));
        assertTrue(InfinoPatternAnalyzer.servedPattern("pat", settings));
        assertTrue(InfinoPatternAnalyzer.servedPattern("split", settings));
        assertFalse(InfinoPatternAnalyzer.servedPattern("upper", settings));
        assertFalse(InfinoPatternAnalyzer.servedPattern("standard", settings));
        assertFalse(InfinoPatternAnalyzer.servedPattern(null, settings));
    }

    /** The issue's analysis: a char_group tokenizer on whitespace, punctuation and symbol, and only lowercase. */
    private static Settings charGroup(String... on) {
        return Settings.builder()
            .put("index.analysis.tokenizer.t.type", "char_group")
            .putList("index.analysis.tokenizer.t.tokenize_on_chars", on)
            .put("index.analysis.analyzer.body.type", "custom")
            .put("index.analysis.analyzer.body.tokenizer", "t")
            .putList("index.analysis.analyzer.body.filter", "lowercase")
            .build();
    }

    private static final Map<String, Object> BODY = mapping("{\"properties\":{\"Body\":{\"type\":\"text\",\"analyzer\":\"body\"}}}");

    /**
     * A custom analyzer with a char_group tokenizer that splits ASCII text at
     * exactly the characters outside [A-Za-z0-9], in any spelling, and only
     * lowercase is served with the engine's split_by_non_alpha analyzer.
     */
    public void testACharGroupAnalyzerOnPunctuationIsServedWithSplitByNonAlpha() {
        StringBuilder each = new StringBuilder();
        for (char ch = '!'; ch <= '~'; ch++) {
            if (!Character.isLetterOrDigit(ch)) {
                each.append(ch);
            }
        }
        List<String> eachChar = new ArrayList<>(List.of("whitespace"));
        each.chars().forEach(ch -> eachChar.add(String.valueOf((char) ch)));
        for (Settings settings : List.of(
            charGroup("whitespace", "punctuation", "symbol"),
            charGroup("symbol", "whitespace", "punctuation", "-", "\\n"),
            charGroup("whitespace", "punctuation", "symbol", "\\u5f", "\\u005F"),
            charGroup(eachChar.toArray(String[]::new))
        )) {
            assertNull(InfinoPatternAnalyzer.refusal(BODY, settings));
            assertEquals(List.of("Body"), InfinoPatternAnalyzer.fields(propertiesOf(BODY), settings, InfinoPatternAnalyzer.Split.NON_ALPHA));
            assertEquals(List.of(), InfinoPatternAnalyzer.fields(propertiesOf(BODY), settings));
            assertTrue(InfinoPatternAnalyzer.served("body", settings, InfinoPatternAnalyzer.Split.NON_ALPHA));
        }
        assertEquals(
            "[infino] field [Body] uses the char_group analyzer, which tables on the hosted service do not serve yet",
            InfinoPatternAnalyzer.hostedRefusal(BODY, charGroup("whitespace", "punctuation", "symbol"))
        );
    }

    /** Any other char_group tokenizer, and any other custom analyzer, is refused, naming the field and the analyzer. */
    public void testOtherCustomAnalyzersAreRefused() {
        for (Settings settings : List.of(
            charGroup("whitespace"),
            charGroup("whitespace", "punctuation"),
            charGroup("whitespace", "punctuation", "symbol", "letter"),
            charGroup("whitespace", "punctuation", "symbol", "nonsense"),
            charGroup("whitespace", "punctuation", "symbol", "\\'"),
            charGroup("whitespace", "punctuation", "symbol", "\\u0005f"),
            charGroup("whitespace", "punctuation", "symbol", "\\u5g"),
            Settings.builder().put(charGroup("whitespace", "punctuation", "symbol")).put("index.analysis.tokenizer.t.max_token_length", 100).build(),
            Settings.builder().put(charGroup("whitespace", "punctuation", "symbol")).putList("index.analysis.analyzer.body.filter", "lowercase", "asciifolding").build(),
            Settings.builder().put(charGroup("whitespace", "punctuation", "symbol")).putList("index.analysis.analyzer.body.char_filter", "html_strip").build(),
            Settings.builder().put("index.analysis.analyzer.body.tokenizer", "whitespace").putList("index.analysis.analyzer.body.filter", "lowercase").build(),
            Settings.builder().put("index.analysis.analyzer.body.type", "custom").put("index.analysis.analyzer.body.tokenizer", "keyword").build()
        )) {
            String why = InfinoPatternAnalyzer.refusal(BODY, settings);
            assertNotNull(settings.toString(), why);
            assertTrue(why, why.startsWith("[infino] field [Body] uses analyzer [body], a custom analyzer with tokenizer ["));
        }
        // The standard tokenizer with only lowercase is the standard analyzer, and a built-in analyzer is kept as it is.
        Settings standard = Settings.builder()
            .put("index.analysis.analyzer.body.type", "custom")
            .put("index.analysis.analyzer.body.tokenizer", "standard")
            .putList("index.analysis.analyzer.body.filter", "lowercase")
            .build();
        assertNull(InfinoPatternAnalyzer.refusal(BODY, standard));
        assertNull(InfinoPatternAnalyzer.refusal(mapping("{\"properties\":{\"Body\":{\"type\":\"text\",\"analyzer\":\"whitespace\"}}}"), Settings.EMPTY));
        // A field indexed with the char_group analyzer and searched with another is refused.
        String why = InfinoPatternAnalyzer.refusal(
            mapping("{\"properties\":{\"Body\":{\"type\":\"text\",\"analyzer\":\"body\",\"search_analyzer\":\"standard\"}}}"),
            charGroup("whitespace", "punctuation", "symbol")
        );
        assertNotNull(why);
        assertTrue(why, why.endsWith("a char_group analyzer is served only when it both indexes and searches the field"));
    }

    /**
     * A tokenize_on_chars that names a character outside ASCII, as itself or
     * by its code, is refused: stock splits there and the engine does not.
     * Before, only the ASCII characters of the list were checked, and the
     * field was served with {@code foo}, a no-break space and {@code bar} as
     * one word.
     */
    public void testACharGroupThatNamesACharacterOutsideAsciiIsRefused() {
        for (String named : List.of("\u00a0", "\\u00a0", "\\ua0", "\u3001")) {
            String why = InfinoPatternAnalyzer.refusal(BODY, charGroup("whitespace", "punctuation", "symbol", named));
            assertNotNull(named, why);
            assertTrue(why, why.contains("splits on [" + named + "], a character outside ASCII"));
        }
    }

    /**
     * An index whose default analyzer the table cannot serve is refused when
     * documents may add text fields to it, as they would take that analyzer,
     * and is not when none can. A field that names its own is judged alone.
     * A default that is a pattern analyzer leaves the index to be made, as
     * before: the field a document brings is refused instead.
     */
    public void testADefaultAnalyzerIsRefusedWhereDocumentsAddFields() {
        Settings folding = Settings.builder()
            .put("index.analysis.analyzer.default.tokenizer", "standard")
            .putList("index.analysis.analyzer.default.filter", "lowercase", "asciifolding")
            .build();
        String tag = "\"properties\":{\"tag\":{\"type\":\"keyword\"},\"msg\":{\"type\":\"text\",\"analyzer\":\"standard\",\"search_analyzer\":\"standard\"}}}";
        String why = InfinoPatternAnalyzer.refusal(mapping("{" + tag), folding);
        assertNotNull(why);
        assertTrue(why, why.startsWith("[infino] a text field added by dynamic mapping uses analyzer [default], a custom analyzer with tokenizer [standard]"));
        assertNotNull(InfinoPatternAnalyzer.refusal(mapping("{}"), folding));
        assertNotNull(
            InfinoPatternAnalyzer.refusal(mapping("{\"dynamic\":false,\"properties\":{\"o\":{\"dynamic\":true,\"properties\":{}}}}"), folding)
        );
        for (String dynamic : List.of("false", "\"false\"", "\"strict\"")) {
            assertNull(dynamic, InfinoPatternAnalyzer.refusal(mapping("{\"dynamic\":" + dynamic + "," + tag), folding));
        }
        assertNull(InfinoPatternAnalyzer.refusal(mapping("{}"), Settings.EMPTY));
        Settings search = Settings.builder().put("index.analysis.analyzer.default_search.type", "pattern").build();
        assertNull(InfinoPatternAnalyzer.refusal(mapping("{}"), search));
        assertNotNull(
            InfinoPatternAnalyzer.broughtRefusal(
                InfinoPatternAnalyzer.refusals(mapping("{\"properties\":{\"f\":{\"type\":\"text\"}}}"), search, false, false)
            )
        );
    }

    /** The split_by_non_alpha analyzer's tokens, as the engine makes them. */
    public void testSplitByNonAlphaTokens() {
        InfinoPatternAnalyzer.Split split = InfinoPatternAnalyzer.Split.NON_ALPHA;
        assertEquals(List.of("email", "server", "rb", "38", "in", "send", "email"), split.tokens("email_server.rb:38:in 'send_email'"));
        assertEquals(List.of("vusers", "failed", "0"), split.tokens("vusers.failed: ....... 0"));
        assertEquals(List.of("café", "example"), split.tokens("Café.example"));
        assertEquals(List.of("cafÉ"), split.tokens("CAFÉ"));
        assertEquals(List.of("kelvin"), split.tokens("\u212Aelvin"));
        assertEquals(List.of("a".repeat(255), "a".repeat(45)), split.tokens("A".repeat(300)));
        assertTrue(split.token("send"));
        assertFalse(split.token("send_email"));
        assertFalse(split.token("Send"));
        assertFalse(split.token("a".repeat(256)));
        assertEquals(List.of("send_email"), InfinoPatternAnalyzer.Split.PATTERN.tokens("Send_Email"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> propertiesOf(Map<String, Object> m) {
        return (Map<String, Object>) m.get("properties");
    }
}

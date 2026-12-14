/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;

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

    @SuppressWarnings("unchecked")
    private static Map<String, Object> propertiesOf(Map<String, Object> m) {
        return (Map<String, Object>) m.get("properties");
    }
}

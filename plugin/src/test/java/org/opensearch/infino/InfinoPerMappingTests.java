/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Values read from a mapping once, and the bound on how many are kept. */
public class InfinoPerMappingTests extends OpenSearchTestCase {

    /** The bound the tests keep: small, so a few mappings pass it. */
    private static final int MAX = 2;

    private static MappingMetadata mapping(String field) {
        return new MappingMetadata("_doc", Map.of("properties", Map.of(field, Map.of("type", "keyword"))));
    }

    public void testABoundedCacheLetsTheLeastRecentlyReadGo() {
        List<MappingMetadata> reads = new ArrayList<>();
        InfinoPerMapping<String> kept = new InfinoPerMapping<>(m -> {
            reads.add(m);
            return m.source().string();
        }, MAX);
        MappingMetadata a = mapping("a");
        MappingMetadata b = mapping("b");
        MappingMetadata c = mapping("c");
        kept.get(a);
        kept.get(b);
        kept.get(a); // a is now the most recently read
        assertEquals(List.of(a, b), reads);
        kept.get(c); // past the bound: b, the least recently read, goes
        kept.get(a);
        assertEquals("a stays kept", List.of(a, b, c), reads);
        kept.get(b);
        assertEquals("b was let go, so it is read again", List.of(a, b, c, b), reads);
    }

    public void testTheSearchChecksKeepAtMostTheirBound() {
        MappingMetadata first = mapping("first");
        Map<String, Object> read = InfinoSearchChecks.properties(first);
        for (int i = 0; i < InfinoSearchChecks.MAX_KEPT_PROPERTIES; i++) {
            InfinoSearchChecks.properties(mapping("other_" + i));
        }
        Map<String, Object> again = InfinoSearchChecks.properties(first);
        assertNotSame("past the bound, the first mapping was let go and read again", read, again);
        assertEquals(read, again);
    }
}

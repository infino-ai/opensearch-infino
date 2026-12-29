/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.HashMap;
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

    public void testAWeightedCacheKeepsAtMostItsBudget() {
        List<MappingMetadata> reads = new ArrayList<>();
        InfinoPerMapping<String> kept = new InfinoPerMapping<>(m -> {
            reads.add(m);
            return m.source().string();
        }, v -> 2L, 5L);
        MappingMetadata a = mapping("a");
        MappingMetadata b = mapping("b");
        MappingMetadata c = mapping("c");
        kept.get(a);
        kept.get(b);
        kept.get(a);
        assertEquals("two of weight 2 fit a budget of 5", List.of(a, b), reads);
        kept.get(c); // 6 past 5: b, the least recently read, goes
        kept.get(a);
        assertEquals(List.of(a, b, c), reads);
        kept.get(b);
        assertEquals("b was let go, so it is read again", List.of(a, b, c, b), reads);
    }

    public void testAValueWeighingMoreThanTheBudgetIsStillKept() {
        List<MappingMetadata> reads = new ArrayList<>();
        InfinoPerMapping<String> kept = new InfinoPerMapping<>(m -> {
            reads.add(m);
            return m.source().string();
        }, v -> 10L, 5L);
        MappingMetadata a = mapping("a");
        kept.get(a);
        kept.get(a);
        assertEquals(List.of(a), reads);
    }

    /** A search's threads ask for a kept value at once, so none waits for another. */
    public void testAnUnboundedCacheReadsAKeptValueWithoutALock() throws Exception {
        List<MappingMetadata> reads = new ArrayList<>();
        InfinoPerMapping<String> kept = new InfinoPerMapping<>(m -> {
            reads.add(m);
            return m.source().string();
        });
        MappingMetadata a = mapping("a");
        String value = kept.get(a);
        String[] other = new String[1];
        Thread reader = new Thread(() -> other[0] = kept.get(a));
        synchronized (kept) {
            reader.start();
            reader.join(10_000);
            assertSame("read while another thread holds the lock", value, other[0]);
        }
        assertEquals("read once", List.of(a), reads);
    }

    /** Indices made from one template hold equal mappings of their own, which are read once. */
    public void testEqualMappingsShareOneValue() {
        List<MappingMetadata> reads = new ArrayList<>();
        InfinoPerMapping<String> kept = new InfinoPerMapping<>(m -> {
            reads.add(m);
            return m.source().string();
        });
        MappingMetadata a = mapping("a");
        MappingMetadata again = mapping("a");
        assertNotSame(a, again);
        assertSame(kept.get(a), kept.get(again));
        assertEquals(1, reads.size());
    }

    /** A mapping's fields at any depth, an object's and a multi-field among them. */
    public void testFieldsAreCountedAtAnyDepth() {
        Map<String, Object> properties = Map.of(
            "a",
            Map.of("type", "text", "fields", Map.of("keyword", Map.of("type", "keyword"))),
            "o",
            Map.of("properties", Map.of("x", Map.of("type", "long"), "y", Map.of("type", "ip")))
        );
        // 1 for the mapping, then a, a.keyword, o, o.x and o.y.
        assertEquals(6, InfinoSearchChecks.fieldsIn(properties));
    }

    /** As many mappings as one search over an application's 99 indices reads stay parsed together. */
    public void testTheSearchChecksKeepManyIndicesParsed() {
        List<MappingMetadata> mappings = new ArrayList<>();
        List<Map<String, Object>> read = new ArrayList<>();
        for (int i = 0; i < 99; i++) {
            mappings.add(mapping("field_" + i));
            read.add(InfinoSearchChecks.properties(mappings.get(i)));
        }
        for (int i = 0; i < mappings.size(); i++) {
            assertSame("mapping " + i + " stays parsed", read.get(i), InfinoSearchChecks.properties(mappings.get(i)));
        }
    }

    public void testTheSearchChecksKeepAtMostTheirBudget() {
        MappingMetadata first = mapping("first");
        Map<String, Object> read = InfinoSearchChecks.properties(first);
        // Each of these holds a tenth of the budget.
        int fields = (int) (InfinoSearchChecks.MAX_KEPT_FIELDS / 10);
        for (int i = 0; i < 11; i++) {
            Map<String, Object> properties = new HashMap<>();
            for (int f = 0; f < fields; f++) {
                properties.put("f" + f, Map.of("type", "keyword"));
            }
            InfinoSearchChecks.properties(new MappingMetadata("_doc", Map.of("properties", Map.of("m" + i, Map.of("properties", properties)))));
        }
        Map<String, Object> again = InfinoSearchChecks.properties(first);
        assertNotSame("past the budget, the first mapping was let go and read again", read, again);
        assertEquals(read, again);
    }
}

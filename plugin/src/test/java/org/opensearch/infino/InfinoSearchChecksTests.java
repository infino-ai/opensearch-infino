/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** A mapping's {@code properties} as the search checks read them: once per mapping, and read only. */
public class InfinoSearchChecksTests extends OpenSearchTestCase {

    private static MappingMetadata mapping(Map<String, Object> properties) {
        return new MappingMetadata("_doc", Map.of("properties", properties));
    }

    public void testAMappingsPropertiesAreReadOnceAndAChangedOnesAfresh() {
        MappingMetadata keyword = mapping(Map.of("tag", Map.of("type", "keyword")));
        Map<String, Object> first = InfinoSearchChecks.properties(keyword);
        assertSame("the same mapping is not parsed again", first, InfinoSearchChecks.properties(keyword));
        assertSame(
            "an equal mapping, as a new cluster state carries it, shares the read",
            first,
            InfinoSearchChecks.properties(mapping(Map.of("tag", Map.of("type", "keyword"))))
        );

        MappingMetadata text = mapping(Map.of("tag", Map.of("type", "text")));
        Map<String, Object> changed = InfinoSearchChecks.properties(text);
        assertNotSame("a changed mapping is read afresh", first, changed);
        assertEquals(Map.of("tag", Map.of("type", "text")), changed);
        assertEquals(Map.of("tag", Map.of("type", "keyword")), InfinoSearchChecks.properties(keyword));
    }

    public void testAMappingWithoutPropertiesHasNone() {
        assertEquals(Map.of(), InfinoSearchChecks.properties(null));
        assertEquals(Map.of(), InfinoSearchChecks.properties(new MappingMetadata("_doc", Map.of("dynamic", "strict"))));
    }

    public void testNestedPathsAreReadAtAnyDepth() {
        MappingMetadata m = mapping(
            Map.of(
                "cert",
                Map.of("type", "nested", "properties", Map.of("notAfter", Map.of("type", "date"))),
                "obj",
                Map.of("properties", Map.of("inner", Map.of("type", "nested", "properties", Map.of("x", Map.of("type", "keyword"))))),
                "plain",
                Map.of("properties", Map.of("leaf", Map.of("type", "keyword")))
            )
        );
        assertEquals(Set.of("cert", "obj.inner"), InfinoSearchChecks.nestedPaths(m));
        assertSame("found once per mapping", InfinoSearchChecks.nestedPaths(m), InfinoSearchChecks.nestedPaths(m));
        assertEquals(Set.of(), InfinoSearchChecks.nestedPaths(null));
        assertEquals(Set.of(), InfinoSearchChecks.nestedPaths(mapping(Map.of("tag", Map.of("type", "keyword")))));
    }

    @SuppressWarnings("unchecked")
    public void testNoCallerCanChangeTheSharedProperties() {
        MappingMetadata m = mapping(
            Map.of(
                "obj",
                Map.of("properties", Map.of("leaf", Map.of("type", "keyword"))),
                "date",
                Map.of("type", "date", "dynamic_date_formats", List.of("yyyy", Map.of("k", "v")))
            )
        );
        Map<String, Object> properties = InfinoSearchChecks.properties(m);
        Map<String, Object> obj = (Map<String, Object>) properties.get("obj");
        Map<String, Object> nested = (Map<String, Object>) obj.get("properties");
        Map<String, Object> leaf = (Map<String, Object>) nested.get("leaf");
        List<Object> formats = (List<Object>) ((Map<String, Object>) properties.get("date")).get("dynamic_date_formats");
        Map<String, Object> inList = (Map<String, Object>) formats.get(1);

        expectThrows(UnsupportedOperationException.class, () -> properties.put("other", Map.of()));
        expectThrows(UnsupportedOperationException.class, () -> properties.remove("obj"));
        expectThrows(UnsupportedOperationException.class, () -> nested.put("other", Map.of()));
        expectThrows(UnsupportedOperationException.class, () -> leaf.put("type", "text"));
        expectThrows(UnsupportedOperationException.class, () -> formats.add("MM"));
        expectThrows(UnsupportedOperationException.class, () -> formats.set(0, "MM"));
        expectThrows(UnsupportedOperationException.class, () -> inList.put("k", "w"));
    }
}

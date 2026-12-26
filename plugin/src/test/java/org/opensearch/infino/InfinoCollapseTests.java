/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.index.Index;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** A collapse over several indices shows each value once, as over one. */
public class InfinoCollapseTests extends OpenSearchTestCase {
    private static final List<String> TABLES = List.of("collapse_a", "collapse_b");
    private static final int ROWS = 60;

    /** What document {@code n} holds in {@code field}, null for none. */
    private static Object valueOf(String field, int n) {
        return switch (field) {
            case "kind" -> n % 7 == 0 ? null : "k" + n % 11;
            // Mapped as an integer in one index and as a long in the other.
            case "size" -> n % 5 == 0 ? null : n % 9;
            // Values that share their whole part.
            default -> 1 + n % 4 / 4.0;
        };
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        for (int t = 0; t < TABLES.size(); t++) {
            String table = TABLES.get(t);
            InfinoNative.dropTable(table);
            String size = t == 0 ? "integer" : "long";
            InfinoNative.ensureTable(
                table,
                "{\"properties\":{\"n\":{\"type\":\"integer\"},\"kind\":{\"type\":\"keyword\"},\"size\":{\"type\":\"" + size + "\"},\"ratio\":{\"type\":\"double\"}}}"
            );
            List<String> ids = new ArrayList<>();
            List<String> docs = new ArrayList<>();
            for (int n = t; n < ROWS; n += TABLES.size()) {
                Object kind = valueOf("kind", n);
                Object held = valueOf("size", n);
                ids.add("d" + n);
                docs.add(
                    "{\"n\":" + n + ",\"ratio\":" + valueOf("ratio", n) + (kind == null ? "" : ",\"kind\":\"" + kind + "\"") + (held == null ? "" : ",\"size\":" + held) + "}"
                );
            }
            assertEquals(ids.size(), InfinoNative.indexBatch(table, ids.toArray(new String[0]), docs.toArray(new String[0]), ids.size()).ok());
        }
    }

    @Override
    public void tearDown() throws Exception {
        TABLES.forEach(InfinoNative::dropTable);
        super.tearDown();
    }

    public void testEachValueIsShownOnceOverSeveralIndices() {
        for (String field : List.of("kind", "size", "ratio")) {
            for (SortOrder order : SortOrder.values()) {
                List<String> first = new ArrayList<>();
                Set<Object> shown = new HashSet<>();
                for (int i = 0; i < ROWS; i++) {
                    int n = order == SortOrder.ASC ? i : ROWS - 1 - i;
                    if (shown.add(valueOf(field, n))) {
                        first.add("d" + n);
                    }
                }
                for (int[] window : new int[][] { { 0, ROWS }, { 0, 3 }, { 2, 2 }, { 0, 7 } }) {
                    SearchSourceBuilder source = new SearchSourceBuilder().from(window[0]).size(window[1]).sort("n", order).collapse(new CollapseBuilder(field));
                    List<Index> indices = TABLES.stream().map(t -> new Index(t, "_na_")).toList();
                    SearchHit[] hits = InfinoSearch.search(indices, Index::getName, i -> InfinoAccess.NONE, source, true, null, System.nanoTime()).getHits().getHits();
                    List<String> expected = first.stream().skip(window[0]).limit(window[1]).toList();
                    assertEquals(field + " " + order + " " + Arrays.toString(window), expected, Arrays.stream(hits).map(SearchHit::getId).toList());
                }
            }
        }
    }
}

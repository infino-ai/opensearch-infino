/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A scroll's round sorted on one range-indexed field reads its page from the
 * range index, as a plain search does, and its hits carry the same ids,
 * sources and sort values (the row id among them, which the next round
 * resumes from) as the hit statement gives them.
 */
public class InfinoScrollRangeIndexTests extends OpenSearchTestCase {

    private static final String TABLE = "scroll_range_index";
    private static final Index INDEX = new Index(TABLE, "_na_");
    /** The documents' {@code n} values; two share a value and one has none. */
    private static final Integer[] VALUES = { 5, 9, null, 5, 1 };
    /** The bridge calls that read a page from the range index. */
    private static final List<String> RANGE_INDEX_READS = List.of("infino_sorted", "infino_sorted_where");

    private InfinoLib real;
    /** The bridge calls made, by name, in order. */
    private final List<String> calls = new CopyOnWriteArrayList<>();

    @Override
    public void setUp() throws Exception {
        super.setUp();
        real = InfinoNative.lib();
        InfinoNative.useLib(recording(real));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"kind\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
        String[] ids = new String[VALUES.length];
        String[] docs = new String[VALUES.length];
        for (int i = 0; i < VALUES.length; i++) {
            ids[i] = "d" + i;
            docs[i] = VALUES[i] == null ? "{\"kind\":\"keep\"}" : "{\"kind\":\"keep\",\"n\":" + VALUES[i] + "}";
        }
        assertEquals(VALUES.length, InfinoNative.indexBatch(TABLE, ids, docs, VALUES.length).ok());
    }

    @Override
    public void tearDown() throws Exception {
        try {
            InfinoNative.dropTable(TABLE);
        } finally {
            InfinoNative.useLib(real);
            super.tearDown();
        }
    }

    /** Every row sorted descending, rows missing the value last. */
    public void testARoundSortedWithMissingValuesLastReadsTheRangeIndex() {
        assertRoundReadsTheRangeIndex(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).sort("n", SortOrder.DESC));
    }

    /** Every row sorted ascending, rows missing the value last. */
    public void testARoundSortedAscendingReadsTheRangeIndex() {
        assertRoundReadsTheRangeIndex(
            new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).sort(SortBuilders.fieldSort("n").order(SortOrder.ASC))
        );
    }

    /**
     * The scroll round of {@code request} reads its page from the range index
     * with no statement, and gives each hit what the hit statement gives it.
     */
    private void assertRoundReadsTheRangeIndex(SearchSourceBuilder request) {
        SearchSourceBuilder round = InfinoSearch.scrollSource(request.size(VALUES.length).fetchSource(true));
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, round, System.currentTimeMillis());

        calls.clear();
        List<SearchHit> resumed = InfinoSearch.page(INDEX, plan, round, true, false, true, 0).hits();
        assertTrue("a scroll round reads the range index: " + calls, calls.stream().anyMatch(RANGE_INDEX_READS::contains));
        assertFalse("and plans no statement: " + calls, calls.contains("infino_sql"));

        // seq_no_primary_term keeps a page off the range index: its hit statement is the reference.
        SearchSourceBuilder statement = InfinoSearch.scrollSource(request).seqNoAndPrimaryTerm(true);
        calls.clear();
        List<SearchHit> stated = InfinoSearch.page(INDEX, InfinoSearch.plan(TABLE, statement, System.currentTimeMillis()), statement, true, false, true, 0)
            .hits();
        assertFalse("the reference reads no range index: " + calls, calls.stream().anyMatch(RANGE_INDEX_READS::contains));

        assertEquals(VALUES.length, resumed.size());
        assertEquals(stated.size(), resumed.size());
        for (int i = 0; i < stated.size(); i++) {
            assertEquals(stated.get(i).getId(), resumed.get(i).getId());
            assertEquals(stated.get(i).getSourceAsString(), resumed.get(i).getSourceAsString());
            assertArrayEquals(stated.get(i).getId(), stated.get(i).getSortValues(), resumed.get(i).getSortValues());
        }
    }

    /** {@code real}, noting the name of each bridge call. */
    private InfinoLib recording(InfinoLib real) {
        InvocationHandler handler = (Object proxy, Method method, Object[] args) -> {
            calls.add(method.getName());
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        };
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, handler);
    }
}

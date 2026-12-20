/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A scroll that names no sort pages in id order. Its round over a table the
 * engine reads with no statement takes the rows' ids from the engine and
 * sorts them as the engine sorts strings, by their UTF-8 bytes: the hits,
 * and their order, are the hit statement's.
 */
public class InfinoIdOrderPageTests extends OpenSearchTestCase {

    private static final String TABLE = "id_order_page";
    private static final Index INDEX = new Index(TABLE, "_na_");
    /** A private-use character: before the emoji in UTF-8 bytes, after it in UTF-16 units. */
    private static final String PRIVATE_USE = "";
    /** An emoji, written in UTF-16 as a surrogate pair. */
    private static final String EMOJI = "😀";
    /** The documents' ids, in no order. */
    private static final List<String> IDS = List.of("d10", EMOJI, "d2", "Z", PRIVATE_USE, "a", "é");
    /** {@link #IDS} as the engine sorts them, by UTF-8 bytes. */
    private static final List<String> IN_ID_ORDER = List.of("Z", "a", "d10", "d2", "é", PRIVATE_USE, EMOJI);
    /** A page shorter than the table. */
    private static final int SHORT_PAGE = 3;
    /** The bridge call that reads the rows' ids with no statement. */
    private static final String WALKED_READ = "infino_rows_where_columns";

    private InfinoLib real;
    /** The bridge calls made, by name, in order. */
    private final List<String> calls = new CopyOnWriteArrayList<>();

    @Override
    public void setUp() throws Exception {
        super.setUp();
        real = InfinoNative.lib();
        InfinoNative.useLib(recording(real));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"n\":{\"type\":\"long\"}}}");
        String[] ids = IDS.toArray(new String[0]);
        String[] docs = new String[ids.length];
        for (int i = 0; i < ids.length; i++) {
            docs[i] = "{\"n\":" + i + "}";
        }
        assertEquals(ids.length, InfinoNative.indexBatch(TABLE, ids, docs, ids.length).ok());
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

    /** Every row, in the engine's id order, with the statement's hits. */
    public void testAWholeRoundReadsTheIdsWithNoStatement() {
        assertRoundMatchesTheStatement(QueryBuilders.matchAllQuery(), IDS.size(), IN_ID_ORDER);
    }

    /** A page shorter than the table keeps the first rows in id order. */
    public void testAShortRoundKeepsTheFirstIds() {
        assertRoundMatchesTheStatement(QueryBuilders.matchAllQuery(), SHORT_PAGE, IN_ID_ORDER.subList(0, SHORT_PAGE));
    }

    /**
     * A round under a term filter reads the ids of the rows the filter keeps
     * alone, in id order, with the statement's hits: the even values of
     * {@code n}, held by the documents at the even places of {@link #IDS}.
     */
    public void testAFilteredRoundKeepsTheRowsItsFilterKeeps() {
        assertRoundMatchesTheStatement(
            QueryBuilders.termsQuery("n", 0L, 2L, 4L, 6L),
            IDS.size(),
            List.of("d10", "d2", "é", PRIVATE_USE)
        );
    }

    /** Rows sort by their ids' UTF-8 bytes, not their UTF-16 units, and a row without an id comes last. */
    public void testThePageSortsIdsByTheirUtf8Bytes() {
        assertTrue("UTF-16 units put the emoji first", EMOJI.compareTo(PRIVATE_USE) < 0);
        List<Map<String, Object>> rows = new ArrayList<>();
        rows.add(idRow(null));
        rows.add(idRow(EMOJI));
        rows.add(idRow(PRIVATE_USE));
        rows.add(idRow("a"));
        List<Map<String, Object>> page = InfinoSearch.idOrderPage(rows, rows.size());
        List<Object> ids = new ArrayList<>();
        for (Map<String, Object> row : page) {
            ids.add(row.get(InfinoQueryTranslator.OSID));
        }
        assertEquals(Arrays.asList("a", PRIVATE_USE, EMOJI, null), ids);
        assertEquals(2, InfinoSearch.idOrderPage(rows, 2).size());
    }

    /**
     * The scroll round of a request for {@code query} with no sort and {@code size} hits reads
     * the ids with no statement, and its hits are {@code expected} in order,
     * as the hit statement's are.
     */
    private void assertRoundMatchesTheStatement(QueryBuilder query, int size, List<String> expected) {
        SearchSourceBuilder request = new SearchSourceBuilder().query(query).size(size).fetchSource(true);
        SearchSourceBuilder round = InfinoSearch.scrollSource(request);
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, round, System.currentTimeMillis());
        assertTrue(InfinoSearch.sortsByIdAlone(plan));

        calls.clear();
        List<SearchHit> walked = InfinoSearch.page(INDEX, plan, round, true, false, true, 0).hits();
        assertTrue("the round reads the ids with no statement: " + calls, calls.contains(WALKED_READ));
        assertFalse("and plans none: " + calls, calls.contains("infino_sql"));

        // seq_no_primary_term keeps a page on its hit statement: the reference.
        SearchSourceBuilder statement = InfinoSearch.scrollSource(request).seqNoAndPrimaryTerm(true);
        calls.clear();
        List<SearchHit> stated = InfinoSearch.page(INDEX, InfinoSearch.plan(TABLE, statement, System.currentTimeMillis()), statement, true, false, true, 0)
            .hits();
        assertFalse("the reference reads no walked ids: " + calls, calls.contains(WALKED_READ));

        assertEquals(expected, idsOf(walked));
        assertEquals(idsOf(stated), idsOf(walked));
        for (int i = 0; i < stated.size(); i++) {
            assertEquals(stated.get(i).getSourceAsString(), walked.get(i).getSourceAsString());
            assertArrayEquals(stated.get(i).getId(), stated.get(i).getSortValues(), walked.get(i).getSortValues());
        }
    }

    private static List<String> idsOf(List<SearchHit> hits) {
        List<String> out = new ArrayList<>(hits.size());
        for (SearchHit h : hits) {
            out.add(h.getId());
        }
        return out;
    }

    private static Map<String, Object> idRow(String id) {
        Map<String, Object> row = new HashMap<>();
        row.put(InfinoQueryTranslator.OSID, id);
        return row;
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

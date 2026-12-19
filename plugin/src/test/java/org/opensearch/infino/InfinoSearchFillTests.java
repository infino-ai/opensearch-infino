/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A search over several indices reads each index's page without its hits'
 * sources and fills only the hits the merge keeps, as stock fetches only the
 * hits its shards' merge keeps.
 */
public class InfinoSearchFillTests extends OpenSearchTestCase {

    private static final String TABLE = "fill_chosen";
    private static final Index INDEX = new Index(TABLE, "_na_");
    private static final int DOCS = 4;

    private InfinoLib real;
    /** The ids each source lookup asked for, one entry per lookup. */
    private final List<List<String>> lookups = new CopyOnWriteArrayList<>();

    @Override
    public void setUp() throws Exception {
        super.setUp();
        real = InfinoNative.lib();
        InfinoNative.useLib(recording(real));
        // On storage that keeps its tables: a table served from memory takes no delete.
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"kind\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
        String[] ids = new String[DOCS];
        String[] docs = new String[DOCS];
        for (int i = 0; i < DOCS; i++) {
            ids[i] = "d" + i;
            docs[i] = "{\"kind\":\"keep\",\"n\":" + i + "}";
        }
        assertEquals(DOCS, InfinoNative.indexBatch(TABLE, ids, docs, DOCS).ok());
        lookups.clear();
    }

    @Override
    public void tearDown() throws Exception {
        try {
            InfinoNative.dropTable(TABLE);
        } finally {
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(real);
            super.tearDown();
        }
    }

    /**
     * A page left for the merge reads no source, and filling the two hits the
     * merge keeps reads those two documents' sources in one lookup and gives
     * them what a page that fills its own hits gives them; the others stay
     * without a source.
     */
    public void testADeferredPageFillsOnlyTheHitsTheMergeKeeps() {
        SearchSourceBuilder source = sortedBySourceId();
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        InfinoSearch.Page deferred = InfinoSearch.page(INDEX, plan, source, true, true, false, 0, true);
        assertNotNull(deferred.unfilled());
        assertEquals(DOCS, deferred.hits().size());
        assertEquals("a deferred page reads no source", List.of(), lookups);
        for (SearchHit h : deferred.hits()) {
            assertNull(h.getId(), h.getSourceRef());
        }

        SearchHit[] kept = { deferred.hits().get(0), deferred.hits().get(1) };
        assertTrue(InfinoSearch.fillChosen(List.of(INDEX), List.of(deferred), new SearchHits(kept, null, Float.NaN)));
        assertEquals(List.of(List.of(kept[0].getId(), kept[1].getId())), lookups);
        for (SearchHit h : deferred.hits().subList(2, DOCS)) {
            assertNull(h.getId(), h.getSourceRef());
        }

        InfinoSearch.Page filled = InfinoSearch.page(INDEX, plan, source, true, true, false, 0, false);
        assertNull(filled.unfilled());
        for (int i = 0; i < kept.length; i++) {
            assertEquals(filled.hits().get(i).getId(), kept[i].getId());
            assertEquals(filled.hits().get(i).getSourceAsString(), kept[i].getSourceAsString());
            assertEquals(filled.hits().get(i).getFields().keySet(), kept[i].getFields().keySet());
            assertEquals(filled.hits().get(i).field("kind").getValues(), kept[i].field("kind").getValues());
            assertEquals(filled.hits().get(i).field("n").getValues(), kept[i].field("n").getValues());
        }
    }

    /** A kept hit whose document was deleted after its page was read cannot be filled: the caller reads the page again. */
    public void testAKeptHitWhoseDocumentIsGoneIsNotFilled() {
        SearchSourceBuilder source = sortedBySourceId();
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        InfinoSearch.Page deferred = InfinoSearch.page(INDEX, plan, source, true, true, false, 0, true);
        SearchHit gone = deferred.hits().get(0);
        assertEquals(0, InfinoNative.deleteOsids(TABLE, new String[] { gone.getId() }, 1));
        assertFalse(InfinoSearch.fillChosen(List.of(INDEX), List.of(deferred), new SearchHits(new SearchHit[] { gone }, null, Float.NaN)));
    }

    /** A page none of whose hits the merge keeps reads no source. */
    public void testAPageWithNoKeptHitReadsNoSource() {
        SearchSourceBuilder source = sortedBySourceId();
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        InfinoSearch.Page deferred = InfinoSearch.page(INDEX, plan, source, true, true, false, 0, true);
        assertTrue(InfinoSearch.fillChosen(List.of(INDEX), List.of(deferred), new SearchHits(new SearchHit[0], null, Float.NaN)));
        assertEquals(List.of(), lookups);
    }

    /**
     * Sorted by a field, under a term query: such a page reads its sources by
     * id after its hit statement (the query keeps the statement from reading
     * them itself).
     */
    private static SearchSourceBuilder sortedBySourceId() {
        return new SearchSourceBuilder().size(DOCS)
            .query(QueryBuilders.termQuery("kind", "keep"))
            .sort("n", SortOrder.DESC)
            .fetchSource(true)
            .docValueField("kind")
            .fetchField("n");
    }

    /** {@code real}, noting the ids each source lookup asks for. */
    private InfinoLib recording(InfinoLib real) {
        InvocationHandler handler = (Object proxy, Method method, Object[] args) -> {
            if ("infino_get_many".equals(method.getName())) {
                lookups.add(new ArrayList<>(Arrays.asList((String[]) args[2]).subList(0, (Integer) args[3])));
            }
            try {
                return method.invoke(real, args);
            } catch (java.lang.reflect.InvocationTargetException e) {
                throw e.getCause();
            }
        };
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, handler);
    }
}

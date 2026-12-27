/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Pointer;

import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

/**
 * A search over several indices reads each index's page without its hits'
 * sources and fills only the hits the merge keeps, as stock fetches only the
 * hits its shards' merge keeps.
 */
public class InfinoSearchFillTests extends OpenSearchTestCase {

    private static final String TABLE = "fill_chosen";
    private static final Index INDEX = new Index(TABLE, "_na_");
    private static final int DOCS = 4;

    /** The statement that reads the sources of a page's ids. */
    private static final Pattern SOURCES_READ = Pattern.compile("^SELECT osid, source FROM \"(.+)\" WHERE osid IN \\((.+)\\)");

    private InfinoLib real;
    /** The ids each source lookup asked for, one entry per lookup. */
    private final List<List<String>> lookups = new CopyOnWriteArrayList<>();
    /** Whether a source lookup was one statement for all of its ids. */
    private final AtomicBoolean readInStatement = new AtomicBoolean();
    /** The SQL statements the page and its fill run, one entry per statement. */
    private final List<String> statements = new CopyOnWriteArrayList<>();
    /** When set, the next source lookup first deletes the first document it asks for, as a delete landing between a page and its fill does. */
    private final AtomicBoolean deleteBeforeNextLookup = new AtomicBoolean();

    @Override
    public void setUp() throws Exception {
        super.setUp();
        real = InfinoNative.lib();
        InfinoNative.useLib(recording(real));
        // On storage that keeps its tables: a table served from memory takes no delete.
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(
            TABLE,
            "{\"properties\":{\"kind\":{\"type\":\"keyword\",\"copy_to\":\"target\"},\"n\":{\"type\":\"long\"},"
                + "\"target\":{\"type\":\"keyword\"}}}"
        );
        String[] ids = new String[DOCS];
        String[] docs = new String[DOCS];
        for (int i = 0; i < DOCS; i++) {
            ids[i] = "d" + i;
            docs[i] = "{\"kind\":\"keep\",\"n\":" + i + "}";
        }
        assertEquals(DOCS, InfinoNative.indexBatch(TABLE, ids, docs, DOCS).ok());
        lookups.clear();
        statements.clear();
        readInStatement.set(false);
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
        assertEquals("a deferred page reads no copy_to target values", List.of(), targetReads());
        for (SearchHit h : deferred.hits()) {
            assertNull(h.getSourceRef());
        }

        SearchHit[] kept = { deferred.hits().get(0), deferred.hits().get(1) };
        assertTrue(InfinoSearch.fillChosen(List.of(INDEX), List.of(deferred), new SearchHits(kept, null, Float.NaN)));
        assertEquals(List.of(List.of(kept[0].getId(), kept[1].getId())), lookups);
        List<String> reads = targetReads();
        assertEquals("only the kept hits' target values are read", 1, reads.size());
        for (SearchHit h : kept) {
            assertTrue(reads.get(0).contains(InfinoQueryTranslator.literal(h.getId())));
        }
        for (SearchHit h : deferred.hits().subList(2, DOCS)) {
            assertNull(h.getSourceRef());
            assertFalse(reads.get(0).contains(InfinoQueryTranslator.literal(h.getId())));
        }

        InfinoSearch.Page filled = InfinoSearch.page(INDEX, plan, source, true, true, false, 0, false);
        assertNull(filled.unfilled());
        for (int i = 0; i < kept.length; i++) {
            assertEquals(filled.hits().get(i).getId(), kept[i].getId());
            assertEquals(filled.hits().get(i).getSourceAsString(), kept[i].getSourceAsString());
            assertEquals(filled.hits().get(i).getFields().keySet(), kept[i].getFields().keySet());
            assertEquals(filled.hits().get(i).field("kind").getValues(), kept[i].field("kind").getValues());
            assertEquals(filled.hits().get(i).field("n").getValues(), kept[i].field("n").getValues());
            assertEquals(filled.hits().get(i).field("target").getValues(), kept[i].field("target").getValues());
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

    /**
     * A search over several indices whose kept hit's document is deleted
     * between its page and its fill reads the pages again: the response still
     * carries a full window, every hit with its source, and not the deleted
     * document.
     */
    public void testASearchWhoseKeptDocumentIsDeletedBeforeItsFillReadsThePagesAgain() {
        String other = TABLE + "_other";
        Index otherIndex = new Index(other, "_na_");
        InfinoNative.dropTable(other);
        InfinoNative.ensureTable(other, "{\"properties\":{\"kind\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
        try {
            String[] ids = new String[DOCS];
            String[] docs = new String[DOCS];
            for (int i = 0; i < DOCS; i++) {
                ids[i] = "o" + i;
                docs[i] = "{\"kind\":\"keep\",\"n\":" + (i + DOCS / 2) + "}";
            }
            assertEquals(DOCS, InfinoNative.indexBatch(other, ids, docs, DOCS).ok());
            lookups.clear();
            deleteBeforeNextLookup.set(true);
            Map<Index, String> tables = Map.of(INDEX, TABLE, otherIndex, other);
            SearchSourceBuilder source = new SearchSourceBuilder().size(DOCS)
                .query(QueryBuilders.termQuery("kind", "keep"))
                .sort("n", SortOrder.DESC)
                .fetchSource(true);
            InfinoSearch.Searched searched = InfinoSearch.search(
                List.of(INDEX, otherIndex),
                tables::get,
                index -> InfinoAccess.NONE,
                source,
                null,
                null,
                null,
                true,
                null,
                System.nanoTime()
            );
            assertFalse("the fill found its document gone", deleteBeforeNextLookup.get());
            String deleted = lookups.get(0).get(0);
            SearchHit[] hits = searched.response().getHits().getHits();
            assertEquals("a full window", DOCS, hits.length);
            Set<String> seen = new HashSet<>();
            for (SearchHit h : hits) {
                assertNotNull("hit " + h.getId() + " carries its source", h.getSourceRef());
                assertNotEquals("the deleted document is not served", deleted, h.getId());
                assertTrue(seen.add(h.getIndex() + "/" + h.getId()));
            }
        } finally {
            InfinoNative.dropTable(other);
        }
    }

    /** Many hits of one index, filled on several threads, carry what a page that fills its own hits in turn gives them, from one read of their sources. */
    public void testManyHitsFilledTogetherAreThoseFilledInTurn() {
        int docs = 95;
        String[] ids = IntStream.range(0, docs).mapToObj(i -> "m" + i).toArray(String[]::new);
        String[] sources = IntStream.range(0, docs).mapToObj(i -> "{\"kind\":\"keep\",\"n\":" + (100 + i) + "}").toArray(String[]::new);
        assertEquals(docs, InfinoNative.indexBatch(TABLE, ids, sources, docs).ok());
        SearchSourceBuilder source = sortedBySourceId().size(docs);
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        List<SearchHit> inTurn = InfinoSearch.page(INDEX, plan, source, true, true, false, 0, false).hits();
        InfinoSearch.Page deferred = InfinoSearch.page(INDEX, plan, source, true, true, false, 0, true);
        lookups.clear();
        ThreadPool pool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
        InfinoServices.bind(null, pool);
        try {
            SearchHit[] kept = deferred.hits().toArray(SearchHit[]::new);
            assertTrue(InfinoSearch.fillChosen(List.of(INDEX), List.of(deferred), new SearchHits(kept, null, Float.NaN)));
        } finally {
            InfinoServices.bind(null, null);
            terminate(pool);
        }
        assertEquals("the sources are read at once", 1, lookups.size());
        assertEquals(docs, inTurn.size());
        assertEquals(inTurn, deferred.hits());
    }

    /** Writes {@code ids} into a table of their own, as an index's writer does: numbered from {@code seq}. */
    private static void writeNumbered(long seq, String... ids) {
        List<String> docs = IntStream.range(0, ids.length).mapToObj(i -> "{\"n\":" + i + "}").toList();
        Pointer batch = InfinoNative.prepare(TABLE, List.of(ids), docs);
        assertEquals(ids.length, InfinoNative.appendPrepared(TABLE, List.of(batch), List.of(), LongStream.range(seq, seq + ids.length).toArray()).ok());
    }

    private static void emptyTable() {
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"n\":{\"type\":\"long\"}}}");
    }

    /** Sources read in one statement (many ids) are those of a lookup of each id (few ids). */
    public void testSourcesAreThoseOfEachIdsLookup() {
        String[] ids = IntStream.range(0, 40).mapToObj(i -> (i % 2 == 0 ? "it's " : "\\\"é") + i).toArray(String[]::new);
        emptyTable();
        writeNumbered(0, ids);
        List<String> stored = new ArrayList<>(List.of(ids));
        assertEquals(0, InfinoNative.deleteOsids(TABLE, new String[] { ids[1] }, 1));
        stored.remove(ids[1]);
        for (int asked : new int[] { 1, 30 }) {
            List<String> page = new ArrayList<>(randomSubsetOf(asked, stored));
            page.addAll(List.of(ids[1], "none", page.get(0)));
            Map<String, String> each = InfinoNative.lookedUpSources(TABLE, page);
            assertEquals(asked, each.size());
            lookups.clear();
            readInStatement.set(false);
            assertEquals(each, InfinoNative.sources(TABLE, page));
            assertEquals(1, lookups.size());
            assertEquals(asked == 30, readInStatement.get());
        }
    }

    /** An id the table holds twice takes no other id's place. */
    public void testAnIdHeldTwiceLeavesEveryOtherHitItsSource() {
        String[] ids = IntStream.range(0, 24).mapToObj(i -> "t" + i / 2).toArray(String[]::new);
        emptyTable();
        writeNumbered(0, ids);
        List<String> page = Arrays.stream(ids).distinct().toList();
        Map<String, String> sources = InfinoNative.sources(TABLE, page);
        assertTrue(readInStatement.get());
        assertEquals(InfinoNative.lookedUpSources(TABLE, page), sources);
        assertEquals(12, sources.size());
    }

    /** A table that was written more rows than the engine reads without a plan, or that holds rows nobody numbered, keeps a lookup for each id. */
    public void testATableThatMayBeLargeLooksEachIdUp() {
        String[] ids = IntStream.range(0, 20).mapToObj(i -> "l" + i).toArray(String[]::new);
        int most = InfinoAggregationProcessor.MAX_WALKED_ROWS;
        for (long seq : new long[] { most - ids.length, most - ids.length + 1 }) {
            emptyTable();
            writeNumbered(seq, ids);
            readInStatement.set(false);
            assertEquals(20, InfinoNative.sources(TABLE, List.of(ids)).size());
            assertEquals(seq + ids.length <= most, readInStatement.get());
        }
        emptyTable();
        writeNumbered(0, ids);
        assertEquals(1, InfinoNative.indexBatch(TABLE, new String[] { "loaded" }, new String[] { "{\"n\":1}" }, 1).ok());
        readInStatement.set(false);
        assertEquals(20, InfinoNative.sources(TABLE, List.of(ids)).size());
        assertFalse(readInStatement.get());
    }

    /** Two indices that used one table each numbered its rows from zero: a page of more hits than one statement reads has every source. */
    public void testAPageOfMoreHitsThanAStatementReadsHasEverySource() {
        String[][] ids = IntStream.range(0, 2).mapToObj(g -> IntStream.range(0, 2_100).mapToObj(i -> "g" + g + "-" + i).toArray(String[]::new)).toArray(String[][]::new);
        emptyTable();
        writeNumbered(0, ids[0]);
        writeNumbered(0, ids[1]);
        List<String> page = Arrays.stream(ids).flatMap(Arrays::stream).toList();
        assertEquals(page.size(), InfinoNative.sources(TABLE, page).size());
    }

    /** An id with a character no statement can hold is looked up, and keeps no other hit from its source. */
    public void testAnIdNoStatementCanHold() {
        String[] ids = IntStream.range(0, 12).mapToObj(i -> i == 3 ? "a\0b" : "n" + i).toArray(String[]::new);
        emptyTable();
        writeNumbered(0, ids);
        assertEquals(InfinoNative.lookedUpSources(TABLE, List.of(ids)), InfinoNative.sources(TABLE, List.of(ids)));
    }

    /** A page none of whose hits the merge keeps reads no source. */
    public void testAPageWithNoKeptHitReadsNoSource() {
        SearchSourceBuilder source = sortedBySourceId();
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        InfinoSearch.Page deferred = InfinoSearch.page(INDEX, plan, source, true, true, false, 0, true);
        assertTrue(InfinoSearch.fillChosen(List.of(INDEX), List.of(deferred), new SearchHits(new SearchHit[0], null, Float.NaN)));
        assertEquals(List.of(), lookups);
        assertEquals("a page no hit of which is kept reads no copy_to target values", List.of(), targetReads());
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
            .docValueField("target")
            .fetchField("n");
    }

    /** {@code real}, noting the ids each source lookup asks for and each SQL statement. */
    private InfinoLib recording(InfinoLib real) {
        InvocationHandler handler = (Object proxy, Method method, Object[] args) -> {
            if ("infino_get_many".equals(method.getName())) {
                lookedUp((String) args[1], Arrays.asList((String[]) args[2]).subList(0, (Integer) args[3]));
            } else if (method.getName().startsWith("infino_sql") && args.length > 1 && args[1] instanceof String sql) {
                Matcher read = SOURCES_READ.matcher(sql);
                if (read.find()) {
                    readInStatement.set(true);
                    lookedUp(read.group(1), Arrays.stream(read.group(2).split(", ")).map(id -> id.replace("'", "")).toList());
                } else {
                    statements.add(sql);
                }
            }
            try {
                return method.invoke(real, args);
            } catch (java.lang.reflect.InvocationTargetException e) {
                throw e.getCause();
            }
        };
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, handler);
    }

    private void lookedUp(String table, List<String> ids) {
        lookups.add(new ArrayList<>(ids));
        if (deleteBeforeNextLookup.compareAndSet(true, false)) {
            assertEquals(0, InfinoNative.deleteOsids(table, new String[] { ids.get(0) }, 1));
        }
    }

    /** The statements that read a copy_to target's indexed values, as the bridge ran them. */
    private List<String> targetReads() {
        return statements.stream().filter(sql -> sql.contains("\"target\"")).toList();
    }
}

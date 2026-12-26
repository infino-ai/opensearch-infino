/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** A sorted page of a small table is put in order here, as the engine's statement orders it. */
public class InfinoSmallSortedPageTests extends OpenSearchTestCase {
    private static final String TABLE = "small_sorted_page";
    private static final String OTHER = "small_sorted_page_other";
    private static final String MAPPING = "{\"properties\":{\"k\":{\"type\":\"keyword\"},\"l\":{\"type\":\"long\"},\"i\":{\"type\":\"integer\"},"
        + "\"d\":{\"type\":\"double\"},\"f\":{\"type\":\"float\"},\"t\":{\"type\":\"date\"},\"n\":{\"type\":\"date_nanos\"},\"b\":{\"type\":\"boolean\"}}}";
    private static final List<String> FIELDS = List.of("k", "l", "i", "d", "f", "t", "n", "b");
    /** Among them a character past U+FFFF, which UTF-8 orders after U+FFFD and UTF-16 before it. */
    private static final String[] WORDS = { "", " ", "a", "A", "ab", "é", "漢", "\uFFFD", "😀", "10", "9" };
    private static final long[] LONGS = { 0, -1, 1, 7, Integer.MAX_VALUE, Integer.MIN_VALUE, 1L << 53, (1L << 53) + 1, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1 };
    private static final String[] DOUBLES = { "0.0", "-0.0", "1", "1.5", "-2.25", "1e300", "0.1" };

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        // On storage that keeps its tables: a table served from memory takes no delete.
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        for (String table : List.of(TABLE, OTHER)) {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, MAPPING);
        }
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        InfinoNative.dropTable(OTHER);
        InfinoNative.configure(InfinoNative.Target.node());
        super.tearDown();
    }

    private static String document() {
        List<String> fields = new ArrayList<>();
        for (String field : FIELDS) {
            if (rarely()) {
                continue;
            }
            Object value = switch (field) {
                case "k" -> "\"" + randomFrom(WORDS) + "\"";
                case "l" -> LONGS[between(0, LONGS.length - 1)];
                case "i" -> between(-3, 3);
                case "d" -> randomFrom(DOUBLES);
                case "f" -> randomFrom("0.5", "-0.0", "0.0", "3.3");
                case "t" -> between(-2, 2);
                case "n" -> "\"2020-01-01T00:00:00.00000" + between(0, 9) + "Z\"";
                default -> randomBoolean();
            };
            fields.add("\"" + field + "\":" + value);
        }
        return "{" + String.join(",", fields) + "}";
    }

    private static void index(String table, int from, int count) {
        String[] ids = new String[count];
        String[] docs = new String[count];
        for (int i = 0; i < count; i++) {
            ids[i] = table.equals(TABLE) ? "a" + (from + i) : "b" + (from + i);
            docs[i] = document();
        }
        // A document written again takes the place of its row.
        assertEquals(0, InfinoNative.deleteOsids(table, ids, count));
        assertEquals(List.of(), InfinoNative.indexBatch(table, ids, docs, count).failed());
    }

    private static SearchSourceBuilder randomSearch() {
        return randomSearch(FIELDS);
    }

    private static SearchSourceBuilder randomSearch(List<String> sortable) {
        SearchSourceBuilder source = new SearchSourceBuilder().trackTotalHits(true);
        for (String field : randomSubsetOf(between(1, 3), sortable)) {
            FieldSortBuilder sort = SortBuilders.fieldSort(field).order(randomFrom(SortOrder.values()));
            source.sort(randomBoolean() ? sort.missing("_first") : sort);
        }
        QueryBuilder query = switch (between(0, 3)) {
            case 0 -> QueryBuilders.existsQuery(randomFrom(FIELDS));
            case 1 -> QueryBuilders.rangeQuery("i").gte(between(-3, 3));
            case 2 -> QueryBuilders.boolQuery().mustNot(QueryBuilders.termQuery("k", randomFrom(WORDS)));
            default -> QueryBuilders.matchAllQuery();
        };
        return source.query(query);
    }

    private static SearchResponse search(List<String> tables, SearchSourceBuilder source) {
        return search(tables, source, InfinoAccess.NONE);
    }

    private static SearchResponse search(List<String> tables, SearchSourceBuilder source, InfinoAccess access) {
        List<Index> indices = tables.stream().map(t -> new Index(t, "_na_")).toList();
        return InfinoSearch.search(indices, Index::getName, i -> access, source, true, null, System.nanoTime());
    }

    private static List<String> ids(SearchResponse response) {
        return Arrays.stream(response.getHits().getHits()).map(SearchHit::getId).toList();
    }

    /** The ids of the page's statement, which the engine puts in order. */
    private static List<String> ordered(SearchSourceBuilder source, int fetch) {
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis(), InfinoAccess.NONE);
        return InfinoNative.sqlRows(InfinoSearch.hitStatement(plan, fetch, false)).stream().map(r -> r.get(InfinoQueryTranslator.OSID).toString()).toList();
    }

    private static List<String> statements(Runnable search) {
        InfinoSqlStatements statements = new InfinoSqlStatements();
        var logger = LogManager.getLogger(InfinoNative.class);
        Level level = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        try {
            search.run();
        } finally {
            Loggers.setLevel(logger, level);
            Loggers.removeAppender(logger, statements);
        }
        return statements.sql;
    }

    public void testASmallTablesPageIsInTheStatementsOrder() {
        int rows = between(1, 40);
        index(TABLE, 0, rows);
        // Some rows in a second file, and some replaced.
        index(TABLE, between(0, rows), between(1, 10));
        for (int i = 0; i < 60; i++) {
            SearchSourceBuilder source = randomSearch().size(between(1, 100));
            List<String> page = ordered(source, 100).stream().limit(source.size()).toList();
            assertEquals(source.toString(), page, ids(search(List.of(TABLE), source)));
            SearchSourceBuilder counted = source.shallowCopy().aggregation(AggregationBuilders.terms("k").field("k").size(100));
            SearchResponse response = search(List.of(TABLE), counted);
            assertEquals(counted.toString(), page, ids(response));
        }
    }

    public void testATableOfFewRowsIsReadWithNoOrder() {
        index(TABLE, 0, InfinoSearch.MAX_SMALL_TABLE_ROWS);
        SearchSourceBuilder source = new SearchSourceBuilder().sort("i").sort("k", SortOrder.DESC).size(19);
        assertFalse(statements(() -> search(List.of(TABLE), source)).stream().anyMatch(s -> s.contains("ORDER BY")));
        assertEquals(ordered(source, 19), ids(search(List.of(TABLE), source)));
        index(TABLE, InfinoSearch.MAX_SMALL_TABLE_ROWS, 1);
        assertTrue(statements(() -> search(List.of(TABLE), source)).stream().anyMatch(s -> s.contains("ORDER BY")));
        assertEquals(ordered(source, 19), ids(search(List.of(TABLE), source)));
    }

    /** A page that asks for versions is read by the ordered statement: hits and total are the same but for those. */
    public void testAnyWindowOfASmallTableHasTheStatementsHitsAndTotal() {
        index(TABLE, 0, 300);
        InfinoAccess ruled = new InfinoAccess(List.of(QueryBuilders.rangeQuery("i").lt(2)), null, null);
        for (int i = 0; i < 60; i++) {
            SearchSourceBuilder source = randomSearch().from(between(0, 320)).size(between(1, 60)).trackTotalHits(randomBoolean());
            if (randomBoolean()) {
                source.postFilter(QueryBuilders.termsQuery("k", "a", "é", "漢"));
            }
            InfinoAccess access = randomFrom(InfinoAccess.NONE, ruled);
            SearchResponse planned = search(List.of(TABLE), source.shallowCopy().version(true), access);
            SearchResponse small = search(List.of(TABLE), source, access);
            assertEquals(source.toString(), window(List.of(TABLE), source, access), shown(small));
            assertEquals(source.toString(), planned.getHits().getTotalHits(), small.getHits().getTotalHits());
        }
    }

    /** A page's total under any limit, over one table or two, with or without aggregations, is the planned page's. */
    public void testAnyLimitOnTheTotalReportsWhatThePlannedPageDoes() {
        index(TABLE, 0, 300);
        index(TABLE, 100, 50);
        index(OTHER, 0, 40);
        for (int i = 0; i < 120; i++) {
            SearchSourceBuilder source = randomSearch().from(between(0, 20)).size(between(1, 60)).trackTotalHitsUpTo(randomFrom(1, 5, 60, 299, 300, 10_000));
            if (randomBoolean()) {
                source.terminateAfter(1000);
            }
            if (randomBoolean()) {
                source.postFilter(QueryBuilders.termsQuery("k", "a", "\u00e9"));
            }
            if (randomBoolean()) {
                source.aggregation(AggregationBuilders.terms("k").field("k").size(100));
            }
            List<String> tables = randomBoolean() ? List.of(TABLE) : List.of(TABLE, OTHER);
            SearchResponse planned = search(tables, source.shallowCopy().version(true));
            SearchResponse small = search(tables, source);
            assertEquals(source.toString(), window(tables, source, InfinoAccess.NONE), shown(small));
            assertEquals(source.toString(), planned.getHits().getTotalHits(), small.getHits().getTotalHits());
            assertEquals(source.toString(), planned.isTerminatedEarly(), small.isTerminatedEarly());
        }
    }

    /** The hits of {@code source}'s page, cut here from the ordered statement's over every row: a limited sort over more rows can drop one of -0.0. */
    private static List<String> window(List<String> tables, SearchSourceBuilder source, InfinoAccess access) {
        List<String> all = shown(search(tables, source.shallowCopy().from(0).size(1_000).version(true), access));
        return all.stream().skip(source.from()).limit(source.size()).toList();
    }

    private static List<String> shown(SearchResponse response) {
        return Arrays.stream(response.getHits().getHits()).map(h -> h.getId() + " " + Arrays.toString(h.getSortValues()) + " " + h.getSourceAsString()).toList();
    }

    public void testTheRowsReadToBeSortedAreTheTotal() {
        index(TABLE, 0, 300);
        SearchSourceBuilder source = new SearchSourceBuilder().sort("i").sort("k").size(5).query(QueryBuilders.termQuery("b", true));
        List<String> read = statements(() -> search(List.of(TABLE), source));
        assertFalse(read.toString(), read.stream().anyMatch(s -> s.contains("COUNT(*)")));
    }

    public void testRowsWithLongValuesAreOrderedByTheEngine() {
        int length = 30_000;
        int rows = (InfinoSearch.MAX_SMALL_TABLE_ROWS << 10) / length + 1;
        String[] ids = new String[rows];
        String[] docs = new String[rows];
        for (int i = 0; i < rows; i++) {
            ids[i] = "a" + i;
            docs[i] = "{\"k\":\"" + randomAlphaOfLength(length) + "\"}";
        }
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, ids, docs, rows).failed());
        SearchSourceBuilder source = new SearchSourceBuilder().sort("k").size(5);
        assertTrue(statements(() -> search(List.of(TABLE), source)).stream().anyMatch(s -> s.contains("ORDER BY")));
        assertEquals(ordered(source, 5), ids(search(List.of(TABLE), source)));
    }

    public void testATablePastTheEnginesWalkIsOrderedByTheEngine() {
        int walked = InfinoAggregationProcessor.MAX_WALKED_ROWS;
        index(TABLE, 0, walked);
        SearchSourceBuilder source = new SearchSourceBuilder().size(10_000).fetchSource(false).sort("i").sort("l");
        assertFalse(statements(() -> search(List.of(TABLE), source)).stream().anyMatch(s -> s.contains("ORDER BY")));
        index(TABLE, walked, 1);
        assertTrue(statements(() -> search(List.of(TABLE), source)).stream().anyMatch(s -> s.contains("ORDER BY")));
    }

    public void testNumberedAndScrolledPagesAreTheSame() {
        index(TABLE, 0, 40);
        for (int i = 0; i < 20; i++) {
            SearchSourceBuilder source = randomSearch(List.of("k", "i", "d", "f", "t", "n", "b")).size(60);
            List<String> page = ids(search(List.of(TABLE), source));
            assertEquals(page, ids(search(List.of(TABLE), source.shallowCopy().version(true).seqNoAndPrimaryTerm(true))));
            assertEquals(source.toString(), page, scrolled(source.shallowCopy().size(randomFrom(7, 60))));
        }
    }

    public void testPagesAfterAZeroHoldEveryRowOnce() {
        String[] ids = new String[24];
        String[] docs = new String[24];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = "a" + i;
            String zero = new String[] { "-0.0", "0.0", "-1", "1.5" }[i % 4];
            docs[i] = i > 20 ? "{}" : "{\"d\":" + zero + ",\"f\":" + zero + "}";
        }
        assertEquals(List.of(), InfinoNative.indexBatch(TABLE, ids, docs, ids.length).failed());
        for (String field : List.of("d", "f")) {
            for (SortOrder order : SortOrder.values()) {
                for (String missing : List.of("_first", "_last")) {
                    SearchSourceBuilder source = new SearchSourceBuilder().sort(SortBuilders.fieldSort(field).order(order).missing(missing)).sort("_id");
                    List<String> whole = ids(search(List.of(TABLE), source.shallowCopy().size(ids.length)));
                    List<String> walked = new ArrayList<>();
                    SearchHit[] page = search(List.of(TABLE), source.shallowCopy().size(5)).getHits().getHits();
                    while (page.length > 0 && walked.size() <= ids.length) {
                        Arrays.stream(page).forEach(h -> walked.add(h.getId()));
                        page = search(List.of(TABLE), source.shallowCopy().size(5).searchAfter(page[page.length - 1].getSortValues())).getHits().getHits();
                    }
                    assertEquals(field + " " + order + " missing " + missing, whole, walked);
                }
            }
        }
    }

    /** The ids of every round of a scroll of {@code source}. */
    private static List<String> scrolled(SearchSourceBuilder source) {
        Index index = new Index(TABLE, "_na_");
        SearchSourceBuilder round = InfinoSearch.scrollSource(source);
        Map<Index, Object[]> after = new HashMap<>();
        List<String> ids = new ArrayList<>();
        while (true) {
            SearchHit[] hits = InfinoSearch.search(List.of(index), Index::getName, i -> InfinoAccess.NONE, round, after, null, "s", true, null, System.nanoTime())
                .response()
                .getHits()
                .getHits();
            if (hits.length == 0) {
                return ids;
            }
            Arrays.stream(hits).forEach(h -> ids.add(h.getId()));
            after.put(index, hits[hits.length - 1].getSortValues());
        }
    }

    public void testPagesOfSmallTablesMergeInTheEnginesOrder() {
        index(TABLE, 0, 25);
        index(OTHER, 0, 25);
        for (int i = 0; i < 30; i++) {
            SearchSourceBuilder source = randomSearch();
            List<String> whole = ids(search(List.of(TABLE, OTHER), source.size(100)));
            List<String> paged = new ArrayList<>();
            for (int from = 0; from < whole.size(); from += 7) {
                paged.addAll(ids(search(List.of(TABLE, OTHER), source.shallowCopy().from(from).size(7))));
            }
            assertEquals(source.toString(), whole, paged);
            assertEquals(source.toString(), ordered(source, 100), whole.stream().filter(id -> id.startsWith("a")).toList());
        }
    }

    public void testRowIdsSortAsTheStatementSortsThem() {
        index(TABLE, 0, 25);
        for (SortOrder order : SortOrder.values()) {
            SearchSourceBuilder source = new SearchSourceBuilder().sort("i").sort("_id", order).size(50);
            assertEquals(ordered(source, 50), ids(search(List.of(TABLE), source)));
        }
    }

    public void testAPageAfterAHitGoesOnWhereTheLastOneEnded() {
        index(TABLE, 0, 25);
        SearchSourceBuilder source = new SearchSourceBuilder().sort("i").sort("_id");
        List<String> whole = ids(search(List.of(TABLE), source.size(50)));
        SearchHit[] first = search(List.of(TABLE), source.shallowCopy().size(10)).getHits().getHits();
        SearchSourceBuilder next = source.shallowCopy().size(50).searchAfter(first[9].getSortValues());
        assertEquals(whole.subList(10, 25), ids(search(List.of(TABLE), next)));
    }

    public void testStringsMergeInUtf8Order() {
        InfinoNative.indexBatch(TABLE, new String[] { "a0" }, new String[] { "{\"k\":\"\uFFFD\"}" }, 1);
        InfinoNative.indexBatch(OTHER, new String[] { "b0" }, new String[] { "{\"k\":\"😀\"}" }, 1);
        assertEquals(List.of("a0", "b0"), ids(search(List.of(OTHER, TABLE), new SearchSourceBuilder().sort("k"))));
    }
}

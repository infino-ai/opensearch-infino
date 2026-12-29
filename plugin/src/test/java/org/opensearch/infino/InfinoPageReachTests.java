/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.metrics.TopHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;

/** A sorted page over several indices reads only those that can put a row on it ({@link InfinoPageReach}). */
public class InfinoPageReachTests extends OpenSearchTestCase {

    private static final int TABLES = 6;
    private static final int ROWS = 20;
    private static final String MAPPING = "{\"properties\":{\"n\":{\"type\":\"long\"},\"i\":{\"type\":\"integer\"},\"at\":{\"type\":\"date\"},\"k\":{\"type\":\"keyword\"}}}";
    /** The mapping of an index that lacks the fields sorted by. */
    private static final String BARE = "{\"properties\":{\"k\":{\"type\":\"keyword\"}}}";

    /** Named anew for each test: what one reads of a table decides how the next reads it. */
    private final List<Index> indices = IntStream.range(0, TABLES).mapToObj(t -> new Index("page_reach_" + t + "_" + randomInt(Integer.MAX_VALUE - 1), "_na_")).toList();

    @Override
    public void tearDown() throws Exception {
        indices.forEach(index -> InfinoNative.dropTable(index.getName()));
        super.tearDown();
    }

    /** The hits and the total are those of a search whose page every row fits, which rules no index out. */
    public void testTheHitsAreThoseOfAPageOfEveryRow() {
        for (int t = 0; t < TABLES; t++) {
            boolean bare = t == 2;
            List<String> docs = new ArrayList<>();
            for (int i = 0; i < ROWS; i++) {
                // Indices overlap a little and share values, so ties cross them.
                int value = 10 * t + randomInt(14);
                String values = bare || rarely() ? "" : "\"n\":" + (value - 25) + ",\"i\":" + value + ",\"at\":" + (1_700_000_000_000L + value) + ",";
                docs.add("{" + values + "\"k\":\"k" + randomInt(2) + "\"}");
            }
            index(t, bare ? BARE : MAPPING, docs);
        }
        for (int round = 0; round < 40; round++) {
            FieldSortBuilder sort = SortBuilders.fieldSort(randomFrom("n", "i", "at")).order(randomFrom(SortOrder.values())).unmappedType("long");
            Object missing = randomFrom("_first", "_last", null);
            if (missing != null) {
                sort.missing(missing);
            }
            QueryBuilder query = randomFrom(QueryBuilders.matchAllQuery(), QueryBuilders.termQuery("k", "k1"), QueryBuilders.rangeQuery("n").gte(0));
            int from = randomFrom(0, 0, 3);
            int size = randomIntBetween(1, 30);
            SearchHits every = search(new SearchSourceBuilder().query(query).sort(sort).size(TABLES * ROWS + 1).trackTotalHits(true));
            SearchHits page = search(new SearchSourceBuilder().query(query).sort(sort).from(from).size(size).trackTotalHits(true));
            List<String> rows = described(every);
            assertEquals(sort + " " + query, rows.subList(Math.min(from, rows.size()), Math.min(from + size, rows.size())), described(page));
            assertEquals(every.getTotalHits(), page.getTotalHits());
        }
    }

    /** Once an index's rows were seen, a later page starts with those that lead it and reads no other. */
    public void testAnIndexThatCannotReachThePageIsNotRead() {
        for (int t = 0; t < TABLES; t++) {
            int first = 100 * t;
            index(t, MAPPING, IntStream.range(0, ROWS).mapToObj(i -> "{\"n\":" + (first + i) + "}").toList());
        }
        for (String missing : List.of("_first", "_last")) {
            // The second sort has each index read by a statement, not from its range index, so the reads can be counted.
            SearchSourceBuilder newest = new SearchSourceBuilder().sort(SortBuilders.fieldSort("n").order(SortOrder.DESC).missing(missing)).sort("k").size(ROWS);
            search(newest);
            assertEquals(1, pagesRead(newest));
            assertEquals(TABLES * ROWS, search(newest).getTotalHits().value());
            SearchSourceBuilder filtered = newest.shallowCopy().query(QueryBuilders.rangeQuery("n").gte(0));
            assertEquals(1, pagesRead(filtered));
            // One more row than the leading index holds takes the next one too.
            assertEquals(2, pagesRead(newest.shallowCopy().size(ROWS + 1)));
            // Where the last page held all an index's rows and a statement would count them for the total, the page is read instead.
            SearchSourceBuilder several = filtered.shallowCopy()
                .query(QueryBuilders.boolQuery().filter(QueryBuilders.rangeQuery("n").gte(0)).mustNot(QueryBuilders.termQuery("k", "k1")));
            SearchSourceBuilder narrowed = newest.shallowCopy().postFilter(QueryBuilders.rangeQuery("n").gte(0));
            assertEquals("a range is counted from its index", 1, pagesReadOfWholeIndices(filtered));
            assertEquals("up to a limit, a statement counts several conditions", TABLES, pagesReadOfWholeIndices(several));
            assertEquals("every hit is counted without one", 1, pagesReadOfWholeIndices(several.shallowCopy().trackTotalHits(true)));
            assertEquals("a statement counts a post filter", TABLES, pagesReadOfWholeIndices(narrowed));
            assertEquals("no total is counted", 1, pagesReadOfWholeIndices(narrowed.shallowCopy().trackTotalHits(false)));
            // Every score is wanted, so every index is read.
            assertEquals(TABLES, pagesRead(newest.shallowCopy().trackScores(true)));
        }
    }

    /** An index is read for a row without the sorted value when those come first, though its other rows are past the page. */
    public void testARowWithoutTheValueReachesAPageThatStartsWithThem() {
        index(0, MAPPING, IntStream.range(0, ROWS).mapToObj(i -> "{\"n\":" + i + "}").toList());
        index(1, MAPPING, List.of("{\"n\":100}", "{}"));
        assertEquals("1-1", ids(search(List.of(0, 1), new SearchSourceBuilder().sort(SortBuilders.fieldSort("n").missing("_first")).size(5))).get(0));
    }

    /** Two dates in one millisecond tie on the page, so an index that holds only the later one is read. */
    public void testADateLaterInTheSameMillisecondReachesThePage() {
        String nanos = "{\"properties\":{\"at\":{\"type\":\"date_nanos\"},\"k\":{\"type\":\"keyword\"}}}";
        index(0, nanos, List.of("{\"at\":\"2024-01-01T00:00:00.000000001Z\",\"k\":\"b\"}"));
        index(1, nanos, List.of("{\"at\":\"2024-01-01T00:00:00.000000002Z\",\"k\":\"a\"}"));
        SearchSourceBuilder first = new SearchSourceBuilder().sort("at").sort("k").size(1);
        List<String> every = ids(search(List.of(0, 1), first.shallowCopy().size(10)));
        assertEquals(every.subList(0, 1), ids(search(List.of(0, 1), first)));
    }

    /** Hits of one collapse value fill one place on the page, so an index past them is still read. */
    public void testACollapsedPageReadsPastHitsOfOneValue() {
        index(0, MAPPING, List.of("{\"n\":1,\"k\":\"a\"}"));
        index(1, MAPPING, List.of("{\"n\":2,\"k\":\"a\"}"));
        index(2, MAPPING, List.of("{\"n\":100,\"k\":\"b\"}"));
        SearchSourceBuilder source = new SearchSourceBuilder().sort("n").collapse(new CollapseBuilder("k")).size(2);
        assertEquals(List.of("0-0", "2-0"), ids(search(List.of(0, 1, 2), source)));
    }

    /** A scroll's first page reads every index, as its later pages go on from the last hit read of each. */
    public void testAScrollReadsEveryIndex() {
        for (int t = 0; t < TABLES; t++) {
            int first = 100 * t;
            index(t, MAPPING, IntStream.range(0, ROWS).mapToObj(i -> "{\"n\":" + (first + i) + "}").toList());
        }
        SearchSourceBuilder source = new SearchSourceBuilder().sort("n").sort("k").size(ROWS);
        assertEquals(1, pagesRead(source));
        assertEquals(TABLES, pagesRead(() -> InfinoSearch.search(indices, Index::getName, index -> InfinoAccess.NONE, source, null, null, "scroll", true, null, System.nanoTime())));
    }

    /** A _doc sort before a field sort orders nothing, so the page is the field sort's in its own direction. */
    public void testADocSortBeforeAFieldSortLeavesTheFieldsDirection() {
        for (int t = 0; t < TABLES; t++) {
            int first = 100 * t;
            index(t, MAPPING, IntStream.range(0, ROWS).mapToObj(i -> "{\"n\":" + (first + i) + "}").toList());
        }
        SearchSourceBuilder page = new SearchSourceBuilder().sort("_doc").sort(SortBuilders.fieldSort("n").order(SortOrder.DESC).missing("_first")).trackTotalHits(true);
        List<String> rows = described(search(page.shallowCopy().size(TABLES * ROWS + 1)));
        for (int round = 0; round < 3; round++) {
            assertEquals(rows.subList(0, 5), described(search(page.shallowCopy().size(5))));
        }
    }

    /** What a field the mapping names holds is given under its name, an array of objects too. */
    public void testAMappedFieldGivenAsAnArrayOfObjectsIsAField() {
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        String table = indices.get(0).getName();
        InfinoNative.ensureTable(table, "{\"properties\":{\"k\":{\"type\":\"keyword\"},\"fo\":{\"type\":\"flat_object\"},\"loc\":{\"type\":\"geo_point\"}}}");
        String doc = "{\"k\":\"k\",\"fo\":[{\"a\":\"x\"},{\"a\":\"y\"}],\"loc\":[{\"lat\":1,\"lon\":2}]}";
        assertEquals(1, InfinoNative.indexBatch(table, new String[] { "a" }, new String[] { doc }, 1).ok());
        for (Map.Entry<String, String> field : Map.of("fo", "[{a=x}, {a=y}]", "loc", "[{lat=1, lon=2}]").entrySet()) {
            String name = field.getKey();
            SearchSourceBuilder source = new SearchSourceBuilder().fetchField(name)
                .aggregation(AggregationBuilders.terms("t").field("k").subAggregation(AggregationBuilders.topHits("top").fetchField(name)));
            SearchResponse response = InfinoSearch.search(indices.subList(0, 1), Index::getName, index -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime()).response();
            Terms terms = response.getAggregations().get("t");
            TopHits top = terms.getBuckets().get(0).getAggregations().get("top");
            for (SearchHit hit : List.of(response.getHits().getAt(0), top.getHits().getAt(0))) {
                assertNotNull(name, hit.field(name));
                assertEquals(field.getValue(), hit.field(name).getValues().toString());
            }
        }
    }

    /** Pages walked with search_after, whichever indices each rules out, are the pages of one search of every row. */
    public void testPagesAfterAHitAreThoseOfOneSearch() {
        for (int t = 0; t < TABLES; t++) {
            int table = t;
            index(t, MAPPING, IntStream.range(0, ROWS).mapToObj(i -> "{\"n\":" + (50 * table + 3 * i) + "}").toList());
        }
        for (SortOrder order : SortOrder.values()) {
            SearchSourceBuilder source = new SearchSourceBuilder().sort(SortBuilders.fieldSort("n").order(order)).sort("_id").trackTotalHits(true);
            List<String> rows = described(search(source.shallowCopy().size(TABLES * ROWS + 1)));
            List<String> walked = new ArrayList<>();
            SearchHits page = search(source.shallowCopy().size(7));
            while (page.getHits().length > 0) {
                assertEquals(TABLES * ROWS, page.getTotalHits().value());
                walked.addAll(described(page));
                page = search(source.shallowCopy().size(7).searchAfter(page.getHits()[page.getHits().length - 1].getSortValues()));
            }
            assertEquals(rows, walked);
        }
    }

    /** Text has no order among numbers, so a sort that meets both is refused, whichever index is named first. */
    public void testASortOverTextAndNumbersIsRefused() {
        index(0, MAPPING, List.of("{\"k\":\"1a\"}", "{\"k\":\"10\"}"));
        index(1, "{\"properties\":{\"k\":{\"type\":\"long\"}}}", List.of("{\"k\":9}", "{\"k\":10}"));
        index(2, "{\"properties\":{\"k\":{\"type\":\"ip\"}}}", List.of("{\"k\":\"10.0.0.1\"}"));
        SearchSourceBuilder source = new SearchSourceBuilder().sort("k");
        for (List<Integer> tables : List.of(List.of(0, 1), List.of(1, 0), List.of(1, 2), List.of(2, 1), List.of(0, 2, 1))) {
            IllegalArgumentException refused = expectThrows(IllegalArgumentException.class, () -> search(tables, source));
            assertThat(refused.getMessage(), containsString("reads text in one of"));
        }
    }

    /** Text and numbers under a second sort are refused only where the first one ties. */
    public void testALaterSortOverTextAndNumbersIsReadOnlyOnATie() {
        index(0, MAPPING, List.of("{\"n\":1,\"k\":\"a\"}", "{\"n\":3,\"k\":\"b\"}"));
        index(1, "{\"properties\":{\"n\":{\"type\":\"long\"},\"k\":{\"type\":\"long\"}}}", List.of("{\"n\":2,\"k\":5}", "{\"n\":4,\"k\":6}"));
        index(2, "{\"properties\":{\"n\":{\"type\":\"long\"},\"k\":{\"type\":\"long\"}}}", List.of("{\"n\":3,\"k\":7}"));
        SearchSourceBuilder source = new SearchSourceBuilder().sort("n").sort("k");
        assertEquals(List.of("0-0", "1-0", "0-1", "1-1"), ids(search(List.of(0, 1), source)));
        IllegalArgumentException refused = expectThrows(IllegalArgumentException.class, () -> search(List.of(0, 2), source));
        assertThat(refused.getMessage(), containsString("sort 2 reads text in one of"));
    }

    /** A tie of text and a number past the page is not read, so it refuses nothing. */
    public void testATiePastThePageIsNotRead() {
        index(0, MAPPING, List.of("{\"n\":1,\"k\":\"a\"}", "{\"n\":2,\"k\":\"b\"}", "{\"n\":9,\"k\":\"c\"}"));
        index(1, "{\"properties\":{\"n\":{\"type\":\"long\"},\"k\":{\"type\":\"long\"}}}", List.of("{\"n\":3,\"k\":5}", "{\"n\":4,\"k\":6}", "{\"n\":9,\"k\":7}"));
        SearchSourceBuilder source = new SearchSourceBuilder().sort("n").sort("k");
        assertEquals(List.of("0-0", "0-1", "1-0"), ids(search(List.of(0, 1), source.shallowCopy().size(3))));
        expectThrows(IllegalArgumentException.class, () -> search(List.of(0, 1), source.shallowCopy().size(6)));
    }

    /** Text and a number tie on 6, and the page is full before the merge compares them. Tracking scores has every index read its page. */
    public void testAMergeComparesOnlyTheHitsItNeeds() {
        String text = "{\"properties\":{\"n\":{\"type\":\"long\"},\"k\":{\"type\":\"keyword\"}}}";
        String number = "{\"properties\":{\"n\":{\"type\":\"long\"},\"k\":{\"type\":\"long\"}}}";
        index(0, number, List.of("{\"n\":1}", "{\"n\":2}", "{\"n\":3}"));
        index(1, number, List.of("{\"n\":4}"));
        index(2, number, List.of("{\"n\":5}"));
        index(3, text, List.of("{\"n\":6,\"k\":\"a\"}"));
        index(4, number, List.of("{\"n\":6,\"k\":1}"));
        assertEquals(List.of("0-0", "0-1"), ids(search(List.of(0, 1, 2, 3, 4), new SearchSourceBuilder().sort("n").sort("k").size(2).trackScores(true))));
    }

    /** A document with no number sorts as if it held the largest one, so the next sort decides between the two. */
    public void testAMissingNumberTiesWithTheLargest() {
        String mapping = "{\"properties\":{\"i\":{\"type\":\"integer\"},\"k\":{\"type\":\"keyword\"}}}";
        index(0, mapping, List.of("{\"i\":2147483647,\"k\":\"z\"}", "{\"k\":\"a\"}"));
        index(1, mapping, List.of("{\"i\":1}"));
        assertEquals(List.of("1-0", "0-1", "0-0"), ids(search(List.of(0, 1), new SearchSourceBuilder().sort("i").sort("k"))));
    }

    /** True sorts as 1 and false as 0 beside the numbers of another index. */
    public void testBooleansSortAmongNumbers() {
        index(0, "{\"properties\":{\"n\":{\"type\":\"boolean\"}}}", List.of("{\"n\":true}", "{\"n\":false}"));
        index(1, MAPPING, List.of("{\"n\":-1}", "{\"n\":2}"));
        for (List<Integer> tables : List.of(List.of(0, 1), List.of(1, 0))) {
            assertEquals(List.of("1-0", "0-1", "0-0", "1-1"), ids(search(tables, new SearchSourceBuilder().sort("n"))));
            assertEquals(List.of("1-1", "0-0", "0-1", "1-0"), ids(search(tables, new SearchSourceBuilder().sort("n", SortOrder.DESC))));
        }
    }

    /** A keyword's values are found whole wherever a document gives them: alone, in a list, empty, or as long as Lucene takes. */
    public void testAKeywordIsFoundInAListAsItIsAlone() {
        String longest = "x".repeat(32_766);
        List<String> values = List.of("", " ", "New York", "\u00e9 \u65e5\u672c", "A", longest);
        index(0, MAPPING, values.stream().map(v -> "{\"k\":[\"" + v + "\",\"other\"]}").toList());
        index(1, MAPPING, values.stream().map(v -> "{\"k\":\"" + v + "\"}").toList());
        for (int i = 0; i < values.size(); i++) {
            for (QueryBuilder query : List.of(QueryBuilders.termQuery("k", values.get(i)), QueryBuilders.termsQuery("k", values.get(i), "absent"))) {
                for (int t = 0; t < 2; t++) {
                    SearchHits hits = InfinoSearch.search(indices.subList(t, t + 1), Index::getName, index -> InfinoAccess.NONE, new SearchSourceBuilder().query(query), null, null, null, true, null, System.nanoTime()).response().getHits();
                    assertEquals(i + " in table " + t, List.of(t + "-" + i), Arrays.stream(hits.getHits()).map(SearchHit::getId).toList());
                }
            }
        }
    }

    private static List<String> described(SearchHits hits) {
        return Arrays.stream(hits.getHits()).map(h -> h.getIndex() + " " + h.getId() + " " + Arrays.toString(h.getSortValues())).collect(Collectors.toList());
    }

    private static List<String> ids(SearchHits hits) {
        return Arrays.stream(hits.getHits()).map(SearchHit::getId).toList();
    }

    private SearchHits search(SearchSourceBuilder source) {
        return search(IntStream.range(0, TABLES).boxed().toList(), source);
    }

    private SearchHits search(List<Integer> tables, SearchSourceBuilder source) {
        return InfinoSearch.search(tables.stream().map(indices::get).toList(), Index::getName, index -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
            .response()
            .getHits();
    }

    private void index(int table, String mapping, List<String> docs) {
        String name = indices.get(table).getName();
        InfinoNative.ensureTable(name, mapping);
        String[] ids = IntStream.range(0, docs.size()).mapToObj(i -> table + "-" + i).toArray(String[]::new);
        assertEquals(ids.length, InfinoNative.indexBatch(name, ids, docs.toArray(new String[0]), ids.length).ok());
    }

    /** {@link #pagesRead} right after a page that held every row of each index. */
    private int pagesReadOfWholeIndices(SearchSourceBuilder source) {
        search(source.shallowCopy().size(TABLES * ROWS + 1));
        return pagesRead(source);
    }

    /** How many indices {@code source}'s search reads a page of. */
    private int pagesRead(SearchSourceBuilder source) {
        return pagesRead(() -> search(source));
    }

    private static int pagesRead(Runnable search) {
        InfinoSqlStatements statements = new InfinoSqlStatements();
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        try {
            search.run();
        } finally {
            Loggers.removeAppender(logger, statements);
            Loggers.setLevel(logger, was);
        }
        return (int) statements.sql.stream().filter(sql -> sql.matches("(?s).*SELECT \"?osid\\b.*")).count();
    }
}

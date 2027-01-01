/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.common.logging.Loggers;
import org.opensearch.core.index.Index;
import org.opensearch.infino.InfinoAggregationProcessor.Grouped;
import org.opensearch.infino.InfinoAggregationProcessor.SortTerm;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * A top terms level ordered by one of its metrics picks its buckets from its
 * groups, as one ordered by count or key does, sorted by the value each
 * bucket shows and compared as stock compares them: ties broken by key, an
 * empty sum as 0, an empty min as +Infinity, an empty average last in
 * either direction.
 */
public class InfinoTermsMetricOrderTests extends OpenSearchTestCase {

    private static Map<String, Column> columns() {
        Map<String, Column> cols = new HashMap<>();
        cols.put("tag", new Column("tag", "str", true, false));
        cols.put("n", new Column("n", "i64", false, false));
        return cols;
    }

    private static Grouped level(TermsAggregationBuilder t) {
        return (Grouped) InfinoAggregationProcessor.Spec.of(t, columns(), "t", List.of("t"), q -> null, null, 0, false, 0L);
    }

    /** A group row: its key, count, and metric columns given as name, value pairs. */
    private static Map<String, Object> group(String key, long count, Object... columns) {
        Map<String, Object> row = new HashMap<>();
        row.put("k0", key);
        row.put("doc_count", count);
        for (int i = 0; i < columns.length; i += 2) {
            row.put((String) columns[i], columns[i + 1]);
        }
        return row;
    }

    /** The keys of the buckets the level picks from {@code groups}, in order. */
    private static List<Object> picked(Grouped level, List<Map<String, Object>> groups) {
        Map<String, List<Map<String, Object>>> readAhead = new HashMap<>();
        readAhead.put("inner", new ArrayList<>(groups));
        List<Map<String, Object>> rows = InfinoAggregationProcessor.pickTopTerms(level, "inner", readAhead, null);
        assertNotNull(rows);
        return rows.stream().map(r -> r.get("k0")).toList();
    }

    public void testASumOrderSortsByTheSumShownThenTheKey() {
        Grouped level = level(
            AggregationBuilders.terms("t")
                .field("tag")
                .size(3)
                .order(BucketOrder.aggregation("s", false))
                .subAggregation(AggregationBuilders.sum("s").field("n"))
        );
        List<Map<String, Object>> groups = List.of(
            group("d", 2, "m0_s", 5L),
            group("a", 1, "m0_s", 5L),
            group("b", 1, "m0_s", 9L),
            group("c", 1, "m0_s", null),
            group("e", 1, "m0_s", -3L)
        );
        // A tie on the sum goes to the lower key; a bucket with no values sums to 0.
        assertEquals(List.of("b", "a", "d", "c", "e"), picked(level, groups));
        Map<String, List<Map<String, Object>>> readAhead = new HashMap<>();
        readAhead.put("inner", new ArrayList<>(groups));
        for (Map<String, Object> row : InfinoAggregationProcessor.pickTopTerms(level, "inner", readAhead, null)) {
            assertEquals(6L, row.get("keyed_total"));
        }
    }

    public void testAnEmptyAverageSortsLastBothWays() {
        List<Map<String, Object>> groups = List.of(
            group("a", 2, "m0_s", 3L, "m0_c", 2L),
            group("b", 1, "m0_s", null, "m0_c", 0L),
            group("c", 1, "m0_s", -1L, "m0_c", 1L),
            group("d", 2, "m0_s", 3L, "m0_c", 2L)
        );
        for (boolean asc : new boolean[] { true, false }) {
            Grouped level = level(
                AggregationBuilders.terms("t")
                    .field("tag")
                    .order(BucketOrder.aggregation("v", asc))
                    .subAggregation(AggregationBuilders.avg("v").field("n"))
            );
            assertEquals(asc ? List.of("c", "a", "d", "b") : List.of("a", "d", "c", "b"), picked(level, groups));
        }
    }

    public void testAnEmptyMinIsInfinite() {
        Grouped level = level(
            AggregationBuilders.terms("t")
                .field("tag")
                .order(BucketOrder.aggregation("v", false))
                .subAggregation(AggregationBuilders.min("v").field("n"))
        );
        List<Map<String, Object>> groups = List.of(group("a", 1, "m0_v", 5L), group("b", 1, "m0_v", null), group("c", 1, "m0_v", 9L));
        assertEquals(List.of("b", "c", "a"), picked(level, groups));
    }

    /** The exact counts decide, not the estimates of them the buckets show. */
    public void testACardinalityOrderSortsByTheCount() {
        Grouped level = level(
            AggregationBuilders.terms("t")
                .field("tag")
                .order(BucketOrder.aggregation("u", false))
                .subAggregation(AggregationBuilders.cardinality("u").field("n"))
        );
        List<Map<String, Object>> groups = new ArrayList<>();
        List<Object> expected = new ArrayList<>();
        for (int i = 0; i < 1_000; i++) {
            groups.add(group("g" + i, 30_000, "m0_d", 20_000L + i));
            expected.add(0, "g" + i);
        }
        assertEquals(expected.subList(0, level.size), picked(level, groups));
    }

    public void testAStatsValueOrder() {
        Grouped level = level(
            AggregationBuilders.terms("t")
                .field("tag")
                .order(BucketOrder.aggregation("st.max", true))
                .subAggregation(AggregationBuilders.stats("st").field("n"))
        );
        List<Map<String, Object>> groups = List.of(
            group("a", 1, "m0_c", 1L, "m0_s", 4L, "m0_mn", 4L, "m0_mx", 4L),
            group("b", 1, "m0_c", 0L, "m0_s", null, "m0_mn", null, "m0_mx", null),
            group("c", 1, "m0_c", 1L, "m0_s", 2L, "m0_mn", 2L, "m0_mx", 2L)
        );
        // An empty max is -Infinity: first ascending.
        assertEquals(List.of("b", "c", "a"), picked(level, groups));
    }

    /** A compound order reads back term by term, with the key appended last as the window statement sorts. */
    public void testACompoundOrderReadsBackEachTerm() {
        Grouped level = level(
            AggregationBuilders.terms("t")
                .field("tag")
                .order(List.of(BucketOrder.aggregation("v", true), BucketOrder.count(false)))
                .subAggregation(AggregationBuilders.avg("v").field("n"))
        );
        List<SortTerm> terms = InfinoAggregationProcessor.sortTermsOf(level.orderTemplate, level.metrics);
        assertNotNull(terms);
        assertEquals(3, terms.size());
        assertEquals("v", terms.get(0).by().path());
        assertTrue(terms.get(0).asc());
        assertTrue(terms.get(1).byCount());
        assertFalse(terms.get(1).asc());
        assertNull(terms.get(2).by());
        assertFalse(terms.get(2).byCount());
        assertTrue(terms.get(2).asc());
        // a and b tie on the average, so the count decides between them, before the key would.
        List<Map<String, Object>> groups = List.of(
            group("a", 2, "m0_s", 3L, "m0_c", 2L),
            group("b", 4, "m0_s", 6L, "m0_c", 4L),
            group("c", 1, "m0_s", 1L, "m0_c", 1L)
        );
        assertEquals(List.of("c", "b", "a"), picked(level, groups));
    }

    /**
     * A level of more groups than are picked from, over a table too large to read, is sorted by the window statement as the picked ones are,
     * a group with no values as 0 or -Infinity, and the same search does not read its groups again to pick from.
     * The table has more rows than are grouped here without a statement.
     */
    public void testALevelOfManyGroupsSortsAlikeAndReadsThemOnce() {
        String table = "terms_metric_order_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
        int groups = 1_001;
        int rows = groups * (InfinoAggregationProcessor.MAX_WALKED_ROWS / groups + 1);
        String[] ids = new String[rows];
        String[] sources = new String[rows];
        for (int row = 0; row < rows; row++) {
            int i = row % groups;
            ids[row] = Integer.toString(row);
            // Every value is negative, so an empty sum is the greatest and an empty max the least.
            sources[row] = String.format(Locale.ROOT, i == 7 ? "{\"tag\":\"g%04d\"}" : "{\"tag\":\"g%04d\",\"n\":%d}", i, -1 - i);
        }
        InfinoSqlStatements statements = new InfinoSqlStatements();
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level before = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        try {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, "{\"properties\":{\"tag\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
            assertEquals(rows, InfinoNative.indexBatch(table, ids, sources, rows).ok());
            for (int search = 0; search < 2; search++) {
                assertEquals(List.of("g0007", "g0000"), topTwo(table, AggregationBuilders.sum("v").field("n")));
                assertEquals(List.of("g0000", "g0001"), topTwo(table, AggregationBuilders.max("v").field("n")));
            }
            long read = statements.sql.stream().filter(s -> s.contains(" LIMIT 1001")).count();
            assertEquals(statements.sql.toString(), 2, read);
        } finally {
            Loggers.removeAppender(logger, statements);
            Loggers.setLevel(logger, before);
            InfinoNative.dropTable(table);
        }
    }

    /** The first two terms of {@code table}'s tags ordered by {@code metric}, greatest first. */
    private static List<String> topTwo(String table, AggregationBuilder metric) {
        AggregationBuilder terms = AggregationBuilders.terms("t")
            .field("tag")
            .size(2)
            .order(BucketOrder.aggregation(metric.getName(), false))
            .subAggregation(metric);
        InfinoSearch.Plan plan = InfinoSearch.plan(table, new SearchSourceBuilder().size(0).aggregation(terms), System.currentTimeMillis());
        InternalAggregations answer = new InfinoAggregationProcessor(new Index(table, "_na_")).evaluate(List.of(terms), plan, null).aggregations();
        return ((Terms) answer.get("t")).getBuckets().stream().limit(2).map(Terms.Bucket::getKeyAsString).toList();
    }
}

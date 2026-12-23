/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.infino.InfinoAggregationProcessor.KeyKind;
import org.opensearch.infino.InfinoAggregationProcessor.MetricKind;
import org.opensearch.infino.InfinoAggregationProcessor.WalkedMetric;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.bucket.MultiBucketsAggregation;
import org.opensearch.search.aggregations.bucket.filter.Filter;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.metrics.Sum;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * A histogram's or terms level's groups computed from the rows the query keeps
 * ({@link InfinoAggregationProcessor#histogramOfRows},
 * {@link InfinoAggregationProcessor#termsOfRows}) are the ones its grouped
 * statement gives: the same keys, counts and figures, typed as the statement's
 * JSON rows type them, or none when they cannot be.
 */
public class InfinoWalkedGroupsTests extends OpenSearchTestCase {

    /** One row of the key column {@code t} and the integer column {@code n}. */
    private static Map<String, Object> row(Object t, Object n) {
        Map<String, Object> row = new HashMap<>();
        row.put("t", t);
        row.put("n", n);
        return row;
    }

    private static final List<WalkedMetric> SUM_AND_STATS = List.of(
        new WalkedMetric(MetricKind.SUM, "m0", "n"),
        new WalkedMetric(MetricKind.STATS, "m1", "n"),
        new WalkedMetric(MetricKind.VALUE_COUNT, "m2", "n")
    );

    public void testGroupsAreTheStatementsKeysCountsAndFigures() {
        List<Map<String, Object>> rows = List.of(
            row(1386004309500L, 8),
            row(1386004309999L, 2),
            row(1386004312000L, null),
            row(null, 100),
            row(1386004301000L, 5)
        );
        List<Map<String, Object>> groups = InfinoAggregationProcessor.histogramOfRows(rows, "t", true, 1000.0, 0.0, SUM_AND_STATS, 0, 100);
        assertNotNull(groups);
        // In key order; the row missing its key is in no group.
        assertEquals(3, groups.size());
        Map<String, Object> first = groups.get(0);
        assertEquals(1386004301000L, first.get("k0"));
        assertEquals(1, first.get("doc_count"));
        Map<String, Object> second = groups.get(1);
        assertEquals(1386004309000L, second.get("k0"));
        assertEquals(2, second.get("doc_count"));
        assertEquals(10, second.get("m0_s"));
        assertEquals(10, second.get("m1_s"));
        assertEquals(2, second.get("m1_c"));
        assertEquals(2, second.get("m1_mn"));
        assertEquals(8, second.get("m1_mx"));
        assertEquals(2, second.get("m2_c"));
        // A group whose rows hold no value: a count of zero, and no sum, least or greatest.
        Map<String, Object> third = groups.get(2);
        assertEquals(1, third.get("doc_count"));
        assertTrue(third.containsKey("m0_s"));
        assertNull(third.get("m0_s"));
        assertNull(third.get("m1_mn"));
        assertEquals(0, third.get("m2_c"));
    }

    public void testKeysAreTypedAsTheStatementsJsonRows() {
        // A key with a fraction is a double; an integral one an Integer, or a Long past one.
        assertEquals(Double.valueOf(0.5), InfinoAggregationProcessor.jsonNumber(0.5));
        assertEquals(Integer.valueOf(3), InfinoAggregationProcessor.jsonNumber(3.0));
        assertEquals(Long.valueOf(1386004309000L), InfinoAggregationProcessor.jsonNumber(1386004309000.0));
        assertEquals(Integer.valueOf(0), InfinoAggregationProcessor.jsonNumber(-0.0));
        assertNull(InfinoAggregationProcessor.jsonNumber(1e19));
        assertEquals(Integer.valueOf(7), InfinoAggregationProcessor.jsonInteger(7));
        assertEquals(Long.valueOf(1L << 40), InfinoAggregationProcessor.jsonInteger(1L << 40));
        // An offset and a fractional interval key the rows as the statement's double arithmetic
        // does: an integer key below zero too, which no date key is.
        List<Map<String, Object>> groups = InfinoAggregationProcessor.histogramOfRows(
            List.of(row(7, 1), row(-3, 1), row(5, 1)),
            "t",
            false,
            0.5,
            0.25,
            List.of(),
            0,
            100
        );
        assertNotNull(groups);
        assertEquals(3, groups.size());
        assertEquals(Double.valueOf(Math.floor((-3.0 - 0.25) / 0.5) * 0.5 + 0.25), groups.get(0).get("k0"));
        assertEquals(Double.valueOf(-3.25), groups.get(0).get("k0"));
        assertEquals(Double.valueOf(4.75), groups.get(1).get("k0"));
        assertEquals(Double.valueOf(6.75), groups.get(2).get("k0"));
    }

    public void testWhatTheStatementMustAnswerIsLeftToIt() {
        // A date before 1970 (handed over in whole milliseconds toward zero, where the statement floors it).
        assertNull(InfinoAggregationProcessor.histogramOfRows(List.of(row(-1L, 1)), "t", true, 1000.0, 0.0, SUM_AND_STATS, 0, 100));
        // A value that is no integer as read.
        assertNull(InfinoAggregationProcessor.histogramOfRows(List.of(row(1.5, 1)), "t", true, 1000.0, 0.0, SUM_AND_STATS, 0, 100));
        assertNull(InfinoAggregationProcessor.histogramOfRows(List.of(row(1L, "x")), "t", true, 1000.0, 0.0, SUM_AND_STATS, 0, 100));
        // A sum past a long.
        assertNull(
            InfinoAggregationProcessor.histogramOfRows(
                List.of(row(1L, Long.MAX_VALUE), row(2L, 1)),
                "t",
                true,
                1000.0,
                0.0,
                SUM_AND_STATS,
                0,
                100
            )
        );
        // More groups than max_buckets: the statement raises stock's error.
        List<Map<String, Object>> many = new ArrayList<>();
        for (long t = 0; t < 5; t++) {
            many.add(row(t * 1000, 1));
        }
        assertNull(InfinoAggregationProcessor.histogramOfRows(many, "t", true, 1000.0, 0.0, List.of(), 0, 4));
        assertEquals(5, InfinoAggregationProcessor.histogramOfRows(many, "t", true, 1000.0, 0.0, List.of(), 0, 5).size());
    }

    public void testGroupsUnderTheMinimumCountAreLeftOut() {
        List<Map<String, Object>> rows = List.of(row(0L, 1), row(10L, 1), row(2000L, 1));
        List<Map<String, Object>> groups = InfinoAggregationProcessor.histogramOfRows(rows, "t", true, 1000.0, 0.0, List.of(), 2, 100);
        assertNotNull(groups);
        assertEquals(1, groups.size());
        assertEquals(0, groups.get(0).get("k0"));
        assertEquals(2, groups.get(0).get("doc_count"));
    }

    /** Groups by their key, the missing key's under the text "null". */
    private static Map<String, Map<String, Object>> byKey(List<Map<String, Object>> groups) {
        return groups.stream().collect(Collectors.toMap(g -> String.valueOf(g.get("k0")), Function.identity()));
    }

    public void testTermsAreTheStatementsGroupsWithOrWithoutTheMissingKey() {
        List<Map<String, Object>> rows = List.of(row("a", 3), row("b", 1), row("a", null), row(null, 7), row(null, 2), row("c", 4));
        List<WalkedMetric> sum = List.of(new WalkedMetric(MetricKind.SUM, "m0", "n"));
        // With the presence check: the rows missing a key are in no group.
        Map<String, Map<String, Object>> present = byKey(InfinoAggregationProcessor.termsOfRows(rows, "t", false, sum));
        assertEquals(3, present.size());
        assertEquals(2, present.get("a").get("doc_count"));
        assertEquals(3, present.get("a").get("m0_s"));
        assertEquals(1, present.get("b").get("doc_count"));
        assertEquals(4, present.get("c").get("m0_s"));
        // Without it, as the GROUP BY the request total is read from: one more group, keyed null.
        Map<String, Map<String, Object>> all = byKey(InfinoAggregationProcessor.termsOfRows(rows, "t", true, sum));
        assertEquals(4, all.size());
        assertNull(all.get("null").get("k0"));
        assertEquals(2, all.get("null").get("doc_count"));
        assertEquals(9, all.get("null").get("m0_s"));
        // Integer and boolean keys group by value, as read.
        Map<String, Map<String, Object>> numbers = byKey(
            InfinoAggregationProcessor.termsOfRows(List.of(row(5, 1), row(5, 1), row(1L << 40, 1), row(true, 1)), "t", false, List.of())
        );
        assertEquals(2, numbers.get("5").get("doc_count"));
        assertEquals(1, numbers.get(String.valueOf(1L << 40)).get("doc_count"));
        assertEquals(Boolean.TRUE, numbers.get("true").get("k0"));
    }

    public void testTermsTheStatementMustGroupAreLeftToIt() {
        // A float key, whose zeros and NaNs a statement may group apart.
        assertNull(InfinoAggregationProcessor.termsOfRows(List.of(row(1.5, 1)), "t", false, List.of()));
        // A key that is a list or an object.
        assertNull(InfinoAggregationProcessor.termsOfRows(List.of(row(List.of("a"), 1)), "t", false, List.of()));
        // A sum past a long.
        assertNull(
            InfinoAggregationProcessor.termsOfRows(
                List.of(row("a", Long.MAX_VALUE), row("a", 1)),
                "t",
                false,
                List.of(new WalkedMetric(MetricKind.SUM, "m0", "n"))
            )
        );
    }

    private static final String TABLE = "walked_groups";

    private static final String MAPPING = "{\"properties\":{\"tag\":{\"type\":\"keyword\"},\"ip\":{\"type\":\"ip\"},"
        + "\"flag\":{\"type\":\"boolean\"},\"n\":{\"type\":\"integer\"},\"message\":{\"type\":\"text\"},\"body\":{\"type\":\"keyword\"},\"codes\":{\"type\":\"long\"},"
        + "\"span\":{\"type\":\"integer_range\"}}}";

    private static final QueryBuilder KEPT = QueryBuilders.rangeQuery("n").gte(4);

    /**
     * A table of {@link InfinoAggregationProcessor#MAX_WALKED_ROWS} rows is
     * grouped from its rows, one row more is grouped by the statement, and
     * both give every bucket its exact count and sum.
     */
    public void testATableIsGroupedFromItsRowsUpToTheBoundAndByTheStatementPastIt() {
        withTable(() -> {
            int bound = InfinoAggregationProcessor.MAX_WALKED_ROWS;
            index(0, bound);
            groupsAreExact(bound, true);
            index(bound, bound + 1);
            groupsAreExact(bound + 1, false);
        });
    }

    /** A filter under a level reads no column of its own, so the statement answers the level. */
    public void testALevelWithAFilterUnderItIsLeftToTheStatement() {
        NamedWriteableRegistry registry = InfinoServices.namedWriteableRegistry();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        try {
            withTable(() -> {
                index(0, 40);
                for (AggregationBuilder level : List.of(
                    AggregationBuilders.terms("a").field("flag"),
                    AggregationBuilders.histogram("a").field("n").interval(100)
                )) {
                    level.subAggregation(AggregationBuilders.filter("high", QueryBuilders.rangeQuery("n").gte(20)));
                    assertFalse(walks(() -> {
                        MultiBucketsAggregation answer = evaluate(level, KEPT).get("a");
                        long high = answer.getBuckets().stream().mapToLong(b -> ((Filter) b.getAggregations().get("high")).getDocCount()).sum();
                        assertEquals(20, high);
                    }));
                }
            });
        } finally {
            InfinoServices.namedWriteableRegistry(registry);
        }
    }

    /** A text match, which the engine cannot read as a plain page, and a count of strings are grouped by the statement. */
    public void testATextMatchOrACountOfStringsIsLeftToTheStatement() {
        withTable(() -> {
            index(0, 10);
            assertFalse(walks(() -> evaluate(AggregationBuilders.terms("a").field("tag"), QueryBuilders.matchQuery("message", "word"))));
            AggregationBuilder counted = AggregationBuilders.terms("a").field("ip").subAggregation(AggregationBuilders.count("c").field("tag"));
            assertFalse(walks(() -> evaluate(counted, KEPT)));
        });
    }

    /** More groups than are picked from an engine's answer are still picked from rows already read, with no second statement. */
    public void testEveryGroupComputedFromRowsIsPickedFromHoweverMany() {
        withTable(() -> {
            int size = 1_500;
            String[] ids = new String[size];
            String[] docs = new String[size];
            for (int i = 0; i < size; i++) {
                ids[i] = Integer.toString(i);
                docs[i] = "{\"tag\":\"t" + i % 1_400 + "\",\"n\":5}";
            }
            assertEquals(size, InfinoNative.indexBatch(TABLE, ids, docs, size).ok());
            for (boolean summed : new boolean[] { false, true }) {
                AggregationBuilder level = AggregationBuilders.terms("a").field("tag").size(100);
                if (summed) {
                    level.subAggregation(AggregationBuilders.sum("s").field("n"));
                }
                List<String> sql = statementsOf(() -> {
                    Terms answer = evaluate(level, KEPT).get("a");
                    // A shard answers size * 1.5 + 10 groups, the 100 tags of two rows first.
                    assertEquals(160, answer.getBuckets().size());
                    assertEquals(100, answer.getBuckets().stream().takeWhile(bucket -> bucket.getDocCount() == 2).count());
                    assertEquals(size - 260, answer.getSumOfOtherDocCounts());
                });
                assertFalse(sql.toString(), sql.stream().anyMatch(s -> s.contains("GROUP BY")));
            }
        });
    }

    /**
     * A range histogram is counted from the rows; where they are not read, a
     * range reaching more buckets than a request may build is still refused.
     */
    public void testARangeHistogramIsCountedFromTheRowsAndRefusedTooWideWithoutThem() {
        withTable(() -> {
            String[] ids = { "1", "2" };
            String[] docs = {
                "{\"span\":{\"gte\":1,\"lte\":2},\"n\":5,\"message\":\"narrow\"}",
                "{\"span\":{\"gte\":2,\"lte\":200000},\"n\":5,\"message\":\"wide\"}" };
            assertEquals(2, InfinoNative.indexBatch(TABLE, ids, docs, 2).ok());
            AggregationBuilder coarse = AggregationBuilders.histogram("a").field("span").interval(100_000);
            assertTrue(walks(() -> {
                MultiBucketsAggregation answer = evaluate(coarse, KEPT).get("a");
                assertEquals(List.of(2L, 1L, 1L), answer.getBuckets().stream().map(MultiBucketsAggregation.Bucket::getDocCount).collect(Collectors.toList()));
            }));
            AggregationBuilder fine = AggregationBuilders.histogram("a").field("span").interval(1);
            assertFalse(walks(() -> {
                RuntimeException refused = expectThrows(RuntimeException.class, () -> evaluate(fine, QueryBuilders.matchQuery("message", "wide")));
                assertTrue(refused.toString(), refused.toString().contains("buckets"));
            }));
        });
    }

    /** A field with several values in some documents is grouped from the rows as by the statement, unless the condition names it. */
    public void testAFieldOfSeveralValuesIsGroupedFromTheRowsAsByTheStatement() {
        withTable(() -> {
            String[] tags = { "", "\"tag\":\"a\",", "\"tag\":[\"a\",\"b\",\"a\"],", "\"tag\":[],", "\"tag\":[null,\"c\"]," };
            String[] ips = { "\"ip\":\"10.0.0.1\",", "\"ip\":[\"10.0.0.1\",\"10.0.0.2\"],", "" };
            index(60, i -> tags[i % 5] + ips[i % 3] + "\"n\":" + (i % 4 == 0 ? "[" + i % 40 + ",7]" : i % 40));
            for (String field : List.of("tag", "ip")) {
                isTheStatementsAnswer(AggregationBuilders.terms("a").field(field));
                isTheStatementsAnswer(AggregationBuilders.terms("a").field(field).size(1));
            }
            assertTrue(walks(() -> evaluate(AggregationBuilders.terms("a").field("n"), QueryBuilders.existsQuery("ip"))));
            assertFalse(walks(() -> evaluate(AggregationBuilders.terms("a").field("tag"), QueryBuilders.termQuery("tag", "a"))));
        });
    }

    /** Adds {@code size} documents of the fields {@code fieldsOf} gives each, all matching "word". */
    private static void index(int size, IntFunction<String> fieldsOf) {
        String[] ids = new String[size];
        String[] docs = new String[size];
        for (int i = 0; i < size; i++) {
            ids[i] = Integer.toString(i);
            docs[i] = "{" + fieldsOf.apply(i) + ",\"message\":\"word\"}";
        }
        assertEquals(size, InfinoNative.indexBatch(TABLE, ids, docs, size).ok());
    }

    /** Checks {@code agg} read from rows against the same documents read by the statement, which a text match leaves it to. */
    private static void isTheStatementsAnswer(AggregationBuilder agg) {
        QueryBuilder all = QueryBuilders.matchQuery("message", "word");
        InternalAggregations[] answers = new InternalAggregations[2];
        assertTrue(agg.toString(), walks(() -> answers[0] = evaluate(agg, QueryBuilders.matchAllQuery())));
        assertFalse(agg.toString(), walks(() -> answers[1] = evaluate(agg, all)));
        Terms walked = answers[0].get("a");
        assertFalse(walked.getBuckets().isEmpty());
        assertEquals(answers[1].<Terms>get("a"), walked);
    }

    /** Terms levels under others are grouped from the rows as by the statement: counts, order, metrics and what the size leaves out. */
    public void testNestedTermsAreGroupedFromTheRowsAsByTheStatement() {
        // A cardinality's sketch is read back through the plugin's registry, as on a node.
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        withTable(() -> {
            index(
                200,
                i -> (tag(i) == null ? "" : "\"tag\":\"" + tag(i) + "\",")
                    + (i % 11 == 0 ? "" : "\"ip\":\"10.0.0." + i % 5 + "\",")
                    + "\"flag\":" + (i % 2 == 0) + ",\"n\":" + i % 40
            );
            for (int size : new int[] { 1, 2, 10 }) {
                isTheStatementsAnswer(
                    AggregationBuilders.terms("a").field("tag").subAggregation(
                        AggregationBuilders.terms("b")
                            .field("ip")
                            .size(size)
                            .subAggregation(AggregationBuilders.sum("s").field("n"))
                            .subAggregation(AggregationBuilders.cardinality("d").field("n"))
                    )
                );
                isTheStatementsAnswer(
                    AggregationBuilders.terms("a").field("flag").subAggregation(
                        AggregationBuilders.terms("b").field("ip").subAggregation(AggregationBuilders.terms("c").field("tag").size(size))
                    )
                );
            }
        });
    }

    /** Long lists of numbers are bounded as long strings are, whatever the number of rows. */
    public void testAFewRowsOfLongListsAreLeftToTheStatement() {
        withTable(() -> {
            int size = 100;
            String numbers = IntStream.range(1_000_000, 1_006_000).mapToObj(Integer::toString).collect(Collectors.joining(","));
            String[] ids = new String[size];
            String[] docs = new String[size];
            for (int i = 0; i < size; i++) {
                ids[i] = Integer.toString(i);
                docs[i] = "{\"codes\":[" + numbers + "]}";
            }
            assertEquals(size, InfinoNative.indexBatch(TABLE, ids, docs, size).ok());
            for (boolean first : new boolean[] { true, false }) {
                assertEquals(first, walks(() -> {
                    Terms answer = evaluate(AggregationBuilders.terms("a").field("codes").size(5), QueryBuilders.matchAllQuery()).get("a");
                    assertEquals(1_000_000L, answer.getBuckets().get(0).getKeyAsNumber());
                    assertEquals(size, answer.getBuckets().get(0).getDocCount());
                }));
            }
        });
    }

    /** Rows too long to hand over are read up to the bound once, then grouped by the statement with no read of them. */
    public void testAFewRowsOfLongStringsAreLeftToTheStatement() {
        withTable(() -> {
            int size = 200;
            String[] ids = new String[size];
            String[] docs = new String[size];
            for (int i = 0; i < size; i++) {
                ids[i] = Integer.toString(i);
                docs[i] = "{\"body\":\"" + "x".repeat(32_000) + i % 100 + "\",\"flag\":true,\"n\":5}";
            }
            assertEquals(size, InfinoNative.indexBatch(TABLE, ids, docs, size).ok());
            for (boolean first : new boolean[] { true, false }) {
                assertEquals(first, walks(() -> {
                    Terms answer = evaluate(AggregationBuilders.terms("a").field("body").size(10), KEPT).get("a");
                    assertEquals(2, answer.getBuckets().get(0).getDocCount());
                    assertEquals(size - 2L * answer.getBuckets().size(), answer.getSumOfOtherDocCounts());
                }));
            }
            // The table's other columns are still read from rows.
            assertTrue(walks(() -> evaluate(AggregationBuilders.terms("a").field("flag"), KEPT)));
        });
    }

    private static void withTable(Runnable body) {
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, MAPPING);
        try {
            body.run();
        } finally {
            InfinoNative.dropTable(TABLE);
        }
    }

    private static String tag(int i) {
        return i % 7 == 0 ? null : "t" + i % 3;
    }

    /** Adds rows {@code from} to {@code to}, each seventh with no tag. */
    private static void index(int from, int to) {
        String[] ids = new String[to - from];
        String[] docs = new String[to - from];
        for (int i = from; i < to; i++) {
            ids[i - from] = Integer.toString(i);
            docs[i - from] = "{"
                + (tag(i) == null ? "" : "\"tag\":\"" + tag(i) + "\",")
                + "\"ip\":\"10.0.0." + i % 5 + "\",\"flag\":" + (i % 2 == 0) + ",\"n\":" + i % 40 + ",\"message\":\"word\"}";
        }
        assertEquals(ids.length, InfinoNative.indexBatch(TABLE, ids, docs, ids.length).ok());
    }

    /** Checks terms levels and a histogram over the kept rows of {@code size}, each read from rows only when {@code walked}. */
    private static void groupsAreExact(int size, boolean walked) {
        Map<String, IntFunction<String>> keys = Map.of(
            "tag", InfinoWalkedGroupsTests::tag,
            "ip", i -> "10.0.0." + i % 5,
            "flag", i -> Boolean.toString(i % 2 == 0)
        );
        keys.forEach((field, keyOf) -> isExact(size, walked, AggregationBuilders.terms("a").field(field), keyOf));
        isExact(size, walked, AggregationBuilders.histogram("a").field("n").interval(10), i -> Double.toString(i % 40 / 10 * 10));
    }

    private static void isExact(int size, boolean walked, AggregationBuilder level, IntFunction<String> keyOf) {
        Map<String, List<Long>> expected = new HashMap<>();
        for (int i = 0; i < size; i++) {
            if (i % 40 >= 4 && keyOf.apply(i) != null) {
                expected.merge(keyOf.apply(i), List.of(1L, (long) (i % 40)), (a, b) -> List.of(a.get(0) + b.get(0), a.get(1) + b.get(1)));
            }
        }
        Map<String, List<Long>> actual = new HashMap<>();
        level.subAggregation(AggregationBuilders.sum("s").field("n"));
        assertEquals(level.toString(), walked, walks(() -> {
            MultiBucketsAggregation answer = evaluate(level, KEPT).get("a");
            for (MultiBucketsAggregation.Bucket bucket : answer.getBuckets()) {
                long sum = (long) ((Sum) bucket.getAggregations().get("s")).getValue();
                actual.put(bucket.getKeyAsString(), List.of(bucket.getDocCount(), sum));
            }
        }));
        assertEquals(expected, actual);
    }

    /** Whether {@code body} reads a level's rows. */
    private static boolean walks(Runnable body) {
        String limit = " LIMIT " + (InfinoAggregationProcessor.MAX_WALKED_ROWS + 1) + " ";
        return statementsOf(body).stream().anyMatch(sql -> sql.contains(limit));
    }

    private static List<String> statementsOf(Runnable body) {
        InfinoSqlStatements statements = new InfinoSqlStatements();
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        try {
            body.run();
        } finally {
            Loggers.removeAppender(logger, statements);
            Loggers.setLevel(logger, was);
        }
        return List.copyOf(statements.sql);
    }

    private static InternalAggregations evaluate(AggregationBuilder agg, QueryBuilder query) {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(query).aggregation(agg);
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        return new InfinoAggregationProcessor(new Index(TABLE, "_na_")).evaluate(List.of(agg), plan, null).aggregations();
    }

    /** One document of a field some documents give several values: its own column {@code t} and its list {@code t[]}. */
    private static Map<String, Object> doc(Object own, List<?> list) {
        Map<String, Object> row = new HashMap<>();
        row.put("t", own);
        row.put("t[]", list);
        return row;
    }

    public void testValuesCountEachDocumentOnceInEachOfItsValuesGroups() {
        List<Map<String, Object>> rows = List.of(
            doc("a", null),
            doc(null, List.of("a", "b", "a")),
            doc("x", List.of("b")),
            doc(null, null),
            doc(null, List.of()),
            doc(null, Arrays.asList("c", null))
        );
        // With the presence check: a document counts once per distinct value, its list's when it has one.
        Map<String, Map<String, Object>> present = byKey(InfinoAggregationProcessor.termsOfValues(rows, "t", "t[]", false));
        assertEquals(3, present.size());
        assertEquals(2, present.get("a").get("doc_count"));
        assertEquals(2, present.get("b").get("doc_count"));
        assertEquals(1, present.get("c").get("doc_count"));
        // Without it: the document with no value at all and the list's null value, keyed null.
        // An empty list unnests to no row, so its document is in no group.
        Map<String, Map<String, Object>> all = byKey(InfinoAggregationProcessor.termsOfValues(rows, "t", "t[]", true));
        assertEquals(4, all.size());
        assertNull(all.get("null").get("k0"));
        assertEquals(2, all.get("null").get("doc_count"));
        // A field kept in its list alone: a document with no list unnests to no row.
        Map<String, Map<String, Object>> listOnly = byKey(
            InfinoAggregationProcessor.termsOfValues(List.of(doc(null, List.of("a")), doc("ignored", null)), null, "t[]", true)
        );
        assertEquals(1, listOnly.size());
        assertEquals(1, listOnly.get("a").get("doc_count"));
        // Integer values group by value, as read.
        Map<String, Map<String, Object>> numbers = byKey(
            InfinoAggregationProcessor.termsOfValues(List.of(doc(null, List.of(1, 2)), doc(1, null)), "t", "t[]", false)
        );
        assertEquals(2, numbers.get("1").get("doc_count"));
        assertEquals(1, numbers.get("2").get("doc_count"));
    }

    public void testValuesTheStatementMustGroupAreLeftToIt() {
        // A float value, whose zeros and NaNs a statement may group apart.
        assertNull(InfinoAggregationProcessor.termsOfValues(List.of(doc(null, List.of(1.5))), "t", "t[]", false));
        assertNull(InfinoAggregationProcessor.termsOfValues(List.of(doc(1.5, null)), "t", "t[]", false));
        // A list column that does not read as a list.
        Map<String, Object> notAList = doc(null, null);
        notAList.put("t[]", "a");
        assertNull(InfinoAggregationProcessor.termsOfValues(List.of(notAList), "t", "t[]", false));
    }

    /** One row of the parent column {@code p} and the child column {@code c}. */
    private static Map<String, Object> pair(Object p, Object c) {
        Map<String, Object> row = new HashMap<>();
        row.put("p", p);
        row.put("c", c);
        return row;
    }

    public void testNestedTermsAreTheWindowsGroupsUnderEachKeptParent() {
        List<Map<String, Object>> rows = List.of(
            pair("a", 3L),
            pair("a", 1L),
            pair("a", 3L),
            pair("a", 2L),
            pair("a", 1L),
            pair("a", null),
            pair("b", 7L),
            pair("x", 9L),
            pair("c", null)
        );
        List<List<Object>> kept = List.of(List.of("b"), List.of("a"), List.of("c"));
        List<Map<String, Object>> groups = InfinoAggregationProcessor.nestedTermsOfRows(
            rows,
            List.of("p", "c"),
            kept,
            List.of(),
            "doc_count DESC, {key} ASC",
            KeyKind.LONG,
            2
        );
        assertNotNull(groups);
        // In the kept parents' order; under each, by count and then key, the first two only.
        // The row under no kept parent and the rows missing the key are in no group; a parent with none has no groups.
        assertEquals(3, groups.size());
        Map<String, Object> b = groups.get(0);
        assertEquals("b", b.get("k0"));
        assertEquals(7L, b.get("k1"));
        assertEquals(1L, b.get("rn"));
        assertEquals(1L, b.get("keyed_total"));
        Map<String, Object> first = groups.get(1);
        assertEquals("a", first.get("k0"));
        assertEquals(1L, first.get("k1"));
        assertEquals(2, ((Number) first.get("doc_count")).intValue());
        assertEquals(1L, first.get("rn"));
        // keyed_total counts every group under the parent, the one past the size too.
        assertEquals(5L, first.get("keyed_total"));
        Map<String, Object> second = groups.get(2);
        assertEquals(3L, second.get("k1"));
        assertEquals(2L, second.get("rn"));
    }

    public void testNestedTermsTheStatementMustGroupAreLeftToIt() {
        // A float key, whose zeros and NaNs a statement may group apart.
        assertNull(
            InfinoAggregationProcessor.nestedTermsOfRows(
                List.of(pair("a", 1.5)),
                List.of("p", "c"),
                List.of(List.of("a")),
                List.of(),
                "doc_count DESC, {key} ASC",
                KeyKind.DOUBLE,
                10
            )
        );
    }
}

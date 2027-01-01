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
import org.opensearch.infino.InfinoAggregationProcessor.Listed;
import org.opensearch.infino.InfinoAggregationProcessor.MetricKind;
import org.opensearch.infino.InfinoAggregationProcessor.WalkedKey;
import org.opensearch.infino.InfinoAggregationProcessor.WalkedMetric;
import org.opensearch.script.Script;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.aggregations.bucket.MultiBucketsAggregation;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregation;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.filter.Filter;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.histogram.LongBounds;
import org.opensearch.search.aggregations.bucket.terms.IncludeExclude;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.Sum;
import org.opensearch.search.aggregations.metrics.NumericMetricsAggregation;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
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

    private static final WalkedKey KEY = new WalkedKey("t", null);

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
        assertEquals(Double.valueOf(-0.0), InfinoAggregationProcessor.jsonNumber(-0.0));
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
        Map<String, Map<String, Object>> present = byKey(InfinoAggregationProcessor.termsOfRows(rows, KEY, false, sum));
        assertEquals(3, present.size());
        assertEquals(2, present.get("a").get("doc_count"));
        assertEquals(3, present.get("a").get("m0_s"));
        assertEquals(1, present.get("b").get("doc_count"));
        assertEquals(4, present.get("c").get("m0_s"));
        // Without it, as the GROUP BY the request total is read from: one more group, keyed null.
        Map<String, Map<String, Object>> all = byKey(InfinoAggregationProcessor.termsOfRows(rows, KEY, true, sum));
        assertEquals(4, all.size());
        assertNull(all.get("null").get("k0"));
        assertEquals(2, all.get("null").get("doc_count"));
        assertEquals(9, all.get("null").get("m0_s"));
        // Integer and boolean keys group by value, as read.
        Map<String, Map<String, Object>> numbers = byKey(
            InfinoAggregationProcessor.termsOfRows(List.of(row(5, 1), row(5, 1), row(1L << 40, 1), row(true, 1)), KEY, false, List.of())
        );
        assertEquals(2, numbers.get("5").get("doc_count"));
        assertEquals(1, numbers.get(String.valueOf(1L << 40)).get("doc_count"));
        assertEquals(Boolean.TRUE, numbers.get("true").get("k0"));
    }

    /** Rows past one part's worth are grouped part by part: the groups are those counted row by row, a missing key's too. */
    public void testManyRowsAreGroupedInPartsAsTogether() {
        List<WalkedMetric> metrics = new ArrayList<>(SUM_AND_STATS);
        metrics.add(new WalkedMetric(MetricKind.CARDINALITY, "d", "n"));
        int size = 2 * InfinoAggregationProcessor.MAX_WALKED_ROWS + randomIntBetween(1, 500);
        List<Map<String, Object>> rows = new ArrayList<>();
        Map<String, List<Long>> expected = new HashMap<>();
        Map<String, Set<Object>> values = new HashMap<>();
        for (int i = 0; i < size; i++) {
            // Key "late" is in the last part alone.
            String key = i == size - 1 ? "late" : rarely() ? null : "k" + randomInt(5);
            Integer n = rarely() ? null : randomIntBetween(-1000, 1000);
            rows.add(row(key, n));
            expected.merge(String.valueOf(key), List.of(1L, n == null ? 0L : n), (a, b) -> List.of(a.get(0) + b.get(0), a.get(1) + b.get(1)));
            Set<Object> seen = values.computeIfAbsent(String.valueOf(key), k -> new HashSet<>());
            if (n != null) {
                seen.add(n);
            }
        }
        Map<String, Map<String, Object>> groups = byKey(InfinoAggregationProcessor.termsOfRows(rows, KEY, true, metrics));
        assertEquals(expected.keySet(), groups.keySet());
        expected.forEach((key, figures) -> {
            Map<String, Object> group = groups.get(key);
            assertEquals(key, figures.get(0).longValue(), ((Number) group.get("doc_count")).longValue());
            assertEquals(key, values.get(key).size(), group.get("d_d"));
            if (!values.get(key).isEmpty()) {
                assertEquals(key, figures.get(1).longValue(), ((Number) group.get("m0_s")).longValue());
                assertEquals(key, values.get(key).stream().mapToInt(v -> (int) v).min().getAsInt(), group.get("m1_mn"));
                assertEquals(key, values.get(key).stream().mapToInt(v -> (int) v).max().getAsInt(), group.get("m1_mx"));
            }
        });
        // A sum that passes a long only once the parts are added is left to the statement too.
        rows.set(0, row("a", Long.MAX_VALUE));
        rows.set(size - 1, row("a", Long.MAX_VALUE));
        assertNull(InfinoAggregationProcessor.termsOfRows(rows, KEY, true, metrics));
        // So is a key only the last part cannot group.
        rows.set(0, row("a", 1));
        rows.set(size - 1, row(1.5, 1));
        assertNull(InfinoAggregationProcessor.termsOfRows(rows, KEY, true, metrics));
    }

    public void testTermsTheStatementMustGroupAreLeftToIt() {
        // A float key, whose zeros and NaNs a statement may group apart.
        assertNull(InfinoAggregationProcessor.termsOfRows(List.of(row(1.5, 1)), KEY, false, List.of()));
        // A key that is a list or an object.
        assertNull(InfinoAggregationProcessor.termsOfRows(List.of(row(List.of("a"), 1)), KEY, false, List.of()));
        // A sum past a long.
        assertNull(
            InfinoAggregationProcessor.termsOfRows(
                List.of(row("a", Long.MAX_VALUE), row("a", 1)),
                KEY,
                false,
                List.of(new WalkedMetric(MetricKind.SUM, "m0", "n"))
            )
        );
    }

    private static final String TABLE = "walked_groups";

    private static final String MAPPING = "{\"properties\":{\"tag\":{\"type\":\"keyword\"},\"ip\":{\"type\":\"ip\"},"
        + "\"flag\":{\"type\":\"boolean\"},\"n\":{\"type\":\"integer\"},\"message\":{\"type\":\"text\"},\"body\":{\"type\":\"keyword\"},\"codes\":{\"type\":\"long\"},"
        + "\"span\":{\"type\":\"integer_range\"},\"at\":{\"type\":\"date\"}}}";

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
            // Past the bound in rows the query keeps too: a table's size alone does not rule out a read.
            index(bound, 2 * bound);
            groupsAreExact(2 * bound, false);
        });
    }

    /**
     * A search of several statements over a table past the bound reads the
     * rows its query keeps while they are within the bound, and leaves one row
     * more to the statements; the answer is the statements' either way.
     */
    public void testTheRowsAQueryKeepsOfALargeTableAreReadUpToTheBound() {
        withTable(() -> {
            int bound = InfinoAggregationProcessor.MAX_WALKED_ROWS;
            // Rows of n below 4 are not kept, so the table holds more than the query keeps.
            int size = 0;
            for (int kept = 0; kept < bound; size++) {
                kept += size % 40 >= 4 ? 1 : 0;
            }
            index(0, size);
            levelsAreExact(size, true);
            index(size, size + 1);
            assertTrue(size % 40 >= 4);
            levelsAreExact(size + 1, false);
        });
    }

    /** Checks a terms level and a histogram under it over the kept rows of {@code size}, read from rows only when {@code walked}. */
    private static void levelsAreExact(int size, boolean walked) {
        Map<String, Long> expected = new HashMap<>();
        for (int i = 0; i < size; i++) {
            if (i % 40 >= 4) {
                expected.merge((i % 2 == 0) + " " + (double) (i % 40 / 10 * 10), 1L, Long::sum);
            }
        }
        Map<String, Long> actual = new HashMap<>();
        AggregationBuilder level = AggregationBuilders.terms("a")
            .field("flag")
            .subAggregation(AggregationBuilders.histogram("b").field("n").interval(10));
        assertEquals(walked, walks(() -> {
            MultiBucketsAggregation answer = evaluate(level, KEPT).get("a");
            for (MultiBucketsAggregation.Bucket flag : answer.getBuckets()) {
                MultiBucketsAggregation under = flag.getAggregations().get("b");
                under.getBuckets().forEach(b -> actual.put(flag.getKeyAsString() + " " + b.getKeyAsString(), b.getDocCount()));
            }
        }));
        assertEquals(expected, actual);
    }

    /** Aggregations over the few rows a text match keeps of a large table are answered, whether or not the rows were counted before. */
    public void testAggregationsOverTheFewRowsATextMatchKeepsAnswerAsEachAlone() {
        withTable(() -> {
            index(0, InfinoAggregationProcessor.MAX_WALKED_ROWS + 10);
            assertEquals(1, InfinoNative.indexBatch(TABLE, new String[] { "rare" }, new String[] { "{\"tag\":\"a\",\"n\":3,\"message\":\"rare\"}" }, 1).ok());
            List<AggregationBuilder> aggs = List.of(
                AggregationBuilders.terms("tags").field("tag"),
                AggregationBuilders.terms("flags").field("flag"),
                AggregationBuilders.histogram("steps").field("n").interval(10)
            );
            QueryBuilder rare = QueryBuilders.matchQuery("message", "rare");
            List<String> alone = aggs.stream().map(agg -> evaluate(agg, rare).asList().get(0).toString()).toList();
            for (Long total : new Long[] { 1L, null }) {
                assertEquals("counted " + total, alone, evaluate(aggs, rare, total).asList().stream().map(Object::toString).toList());
            }
        });
    }

    /** A terms level under a filter is answered for a key that is no column: a field the index does not map, and a script. */
    public void testTermsUnderAFilterOverAKeyThatIsNoColumn() {
        withTable(() -> {
            index(0, 10);
            Map<TermsAggregationBuilder, Integer> levels = Map.of(
                AggregationBuilders.terms("t").field("absent"),
                0,
                AggregationBuilders.terms("t").script(new Script("doc['n'].value + 1")),
                8
            );
            levels.forEach((level, buckets) -> {
                Filter filter = evaluate(
                    AggregationBuilders.filter("f", QueryBuilders.rangeQuery("n").gte(2)).subAggregation(level),
                    QueryBuilders.matchAllQuery()
                ).get("f");
                Terms terms = filter.getAggregations().get("t");
                assertEquals(level.toString(), (int) buckets, terms.getBuckets().size());
            });
        });
    }

    /** Aggregations over more rows than are read at once run on several threads, and each answers as it does alone, in the request's order. */
    public void testAggregationsOverManyRowsRunAtOnceAnswerAsEachAlone() {
        withTable(() -> {
            index(0, 2 * InfinoAggregationProcessor.MAX_WALKED_ROWS);
            List<AggregationBuilder> aggs = List.of(
                AggregationBuilders.terms("tags").field("tag").subAggregation(AggregationBuilders.sum("s").field("n")),
                AggregationBuilders.sum("sum").field("n"),
                AggregationBuilders.histogram("steps").field("n").interval(10),
                AggregationBuilders.filter("high", QueryBuilders.rangeQuery("n").gte(20)).subAggregation(AggregationBuilders.terms("t").field("ip")),
                AggregationBuilders.cardinality("distinct").field("n"),
                AggregationBuilders.terms("flags").field("flag")
            );
            ThreadPool pool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
            try {
                // The rows a text match keeps are not known before a statement counts them.
                for (QueryBuilder query : List.of(KEPT, QueryBuilders.matchQuery("message", "word"), QueryBuilders.matchAllQuery())) {
                    List<String> alone = aggs.stream().map(agg -> evaluate(agg, query).asList().get(0).toString()).toList();
                    InfinoServices.bind(null, pool);
                    List<String> together = evaluate(aggs, query).asList().stream().map(Object::toString).toList();
                    InfinoServices.bind(null, null);
                    assertEquals(query.toString(), alone, together);
                }
            } finally {
                InfinoServices.bind(null, null);
                terminate(pool);
            }
        });
    }

    /** A document that repeats a value, or has two in one bucket, counts once there, in the statement of a level over any of its fields. */
    public void testADocumentThatRepeatsAValueCountsOnceInItsBucket() {
        withTable(() -> {
            int size = 300;
            IntFunction<List<String>> tags = i -> i % 5 == 0 ? List.of("t0") : List.of("t" + i % 3, "t" + i % 2, "t" + i % 3);
            IntFunction<List<String>> codes = i -> List.of("" + i % 4, "" + i % 4, "7");
            IntFunction<List<String>> ips = i -> List.of("10.0.0." + i % 5, "10.0.0." + i % 5, "10.0.0.9");
            String[] ids = new String[size];
            String[] docs = new String[size];
            for (int i = 0; i < size; i++) {
                ids[i] = Integer.toString(i);
                docs[i] = "{\"tag\":" + quoted(tags.apply(i)) + ",\"codes\":[" + String.join(",", codes.apply(i)) + "],\"ip\":" + quoted(ips.apply(i))
                    + ",\"at\":[\"2024-01-01T0" + i % 3 + ":10:00Z\",\"2024-01-01T0" + i % 3 + ":50:00Z\"],\"flag\":" + (i % 2 == 0) + ",\"n\":" + i
                    + ",\"message\":\"word\"}";
            }
            assertEquals(size, InfinoNative.indexBatch(TABLE, ids, docs, size).ok());
            countsOnce(size, AggregationBuilders.terms("a").field("tag"), tags);
            countsOnce(size, AggregationBuilders.terms("a").field("codes"), codes);
            countsOnce(size, AggregationBuilders.terms("a").field("ip"), ips);
            IntFunction<List<String>> hours = i -> List.of("2024-01-01T0" + i % 3 + ":00:00.000Z");
            countsOnce(size, AggregationBuilders.dateHistogram("a").field("at").fixedInterval(DateHistogramInterval.HOUR), hours);

            Map<String, Long> expected = new HashMap<>();
            for (int i = 0; i < size; i++) {
                for (String tag : Set.copyOf(tags.apply(i))) {
                    Set.copyOf(codes.apply(i)).forEach(code -> expected.merge(tag + " " + code, 1L, Long::sum));
                }
            }
            Map<String, Long> actual = new HashMap<>();
            AggregationBuilder nested = AggregationBuilders.terms("a").field("tag").subAggregation(AggregationBuilders.terms("b").field("codes"));
            MultiBucketsAggregation answer = evaluate(nested, QueryBuilders.matchQuery("message", "word")).get("a");
            for (MultiBucketsAggregation.Bucket tag : answer.getBuckets()) {
                MultiBucketsAggregation under = tag.getAggregations().get("b");
                under.getBuckets().forEach(code -> actual.put(tag.getKeyAsString() + " " + code.getKeyAsString(), code.getDocCount()));
            }
            assertEquals(expected, actual);
        });
    }

    /** Over a whole large table, a field of several values is counted from its column's terms and its lists apart, each document once a value. */
    public void testAFieldOfSeveralValuesIsCountedFromItsTermsAndItsLists() {
        withTable(() -> {
            int size = InfinoAggregationProcessor.MAX_WALKED_ROWS + 10;
            IntFunction<List<String>> tags = i -> i % 7 == 0 ? List.of() : i % 3 == 0 ? List.of("t" + i % 4) : List.of("t" + i % 5, "t" + i % 4, "t" + i % 5);
            index(size, i -> "\"tag\":" + quoted(tags.apply(i)) + ",\"flag\":" + (i % 2 == 0) + ",\"n\":" + i);
            Map<String, Long> expected = new HashMap<>();
            for (int i = 0; i < size; i++) {
                Set.copyOf(tags.apply(i)).forEach(tag -> expected.merge(tag, 1L, Long::sum));
            }
            for (int kept : new int[] { 2, 10 }) {
                AggregationBuilder agg = AggregationBuilders.terms("a").field("tag").size(kept).shardSize(kept).subAggregation(
                    AggregationBuilders.terms("b").field("flag")
                );
                Terms[] answers = new Terms[2];
                List<String> sql = statementsOf(() -> answers[0] = evaluate(agg, QueryBuilders.matchAllQuery()).get("a"));
                answers[1] = evaluate(agg, QueryBuilders.rangeQuery("n").gte(0)).get("a");
                assertEquals("the lists, then the level under the tags: " + sql, 2, sql.size());
                assertTrue(sql.get(0), sql.get(0).contains("unnest(array_distinct(\"tag[]\"))"));
                assertEquals(answers[1], answers[0]);
                long shown = 0;
                for (Terms.Bucket bucket : answers[0].getBuckets()) {
                    assertEquals(bucket.getKeyAsString(), (long) expected.get(bucket.getKeyAsString()), bucket.getDocCount());
                    shown += bucket.getDocCount();
                }
                assertEquals(expected.values().stream().mapToLong(n -> n).sum() - shown, answers[0].getSumOfOtherDocCounts());
            }
        });
    }

    /** Over a whole table whose rows are counted, terms levels read no row, unless another level reads the rows: those then answer all. */
    public void testTheGroupsOfAWholeCountedTableAreItsValueCounts() {
        withTable(() -> {
            AggregationBuilder tags = AggregationBuilders.terms("a").field("tag").size(2).shardSize(2);
            AggregationBuilder ips = AggregationBuilders.terms("b").field("ip");
            int read = 0;
            for (int size : new int[] { 100, 300 }) {
                index(read, size);
                read = size;
                long total = size;
                QueryBuilder every = QueryBuilders.rangeQuery("n").gte(0);
                InternalAggregations[] answers = new InternalAggregations[2];
                assertEquals(List.of(), statementsOf(() -> answers[0] = evaluate(List.of(tags), QueryBuilders.matchAllQuery(), total)));
                assertEquals(evaluate(tags, every).asList(), answers[0].asList());
                Terms counted = answers[0].get("a");
                long shown = counted.getBuckets().stream().mapToLong(Terms.Bucket::getDocCount).sum();
                assertEquals(IntStream.range(0, size).filter(i -> tag(i) != null).count(), shown + counted.getSumOfOtherDocCounts());
                assertEquals(List.of(), statementsOf(() -> answers[1] = evaluate(List.of(tags, ips), QueryBuilders.matchAllQuery(), total)));
                assertEquals(evaluate(List.of(tags, ips), every).asList(), answers[1].asList());
                List<AggregationBuilder> summed = List.of(tags, ips, AggregationBuilders.terms("c").field("tag").subAggregation(AggregationBuilders.sum("n").field("n")));
                List<String> sql = statementsOf(() -> answers[1] = evaluate(summed, QueryBuilders.matchAllQuery(), total));
                assertEquals("the rows the sums need answer every level", 1, sql.size());
                assertEquals(evaluate(summed, every).asList(), answers[1].asList());
            }
        });
    }

    /** The rows without a value count under what stands in for it, a value of the column or not; more values than are picked here are the statement's. */
    public void testAWholeTablesValueCountsTakeAStandIn() {
        withTable(() -> {
            index(0, 300);
            QueryBuilder every = QueryBuilders.rangeQuery("n").gte(0);
            for (AggregationBuilder agg : List.of(
                AggregationBuilders.terms("a").field("tag").missing("none"),
                AggregationBuilders.terms("a").field("tag").missing("t2").size(2).shardSize(2),
                AggregationBuilders.terms("a").field("tag").order(BucketOrder.key(false)),
                AggregationBuilders.terms("a").field("flag").missing(true),
                AggregationBuilders.terms("a").field("n").missing(3).size(4).shardSize(4),
                AggregationBuilders.terms("a").field("codes").missing(7)
            )) {
                List<Object> expected = List.copyOf(evaluate(agg, every).asList());
                for (Long total : new Long[] { 300L, null }) {
                    InternalAggregations[] answer = new InternalAggregations[1];
                    assertEquals(agg.toString(), List.of(), statementsOf(() -> answer[0] = evaluate(List.of(agg), QueryBuilders.matchAllQuery(), total)));
                    assertEquals(agg.toString(), expected, answer[0].asList());
                }
            }
            int many = 1_100;
            String[] ids = IntStream.range(0, many).mapToObj(i -> "many" + i).toArray(String[]::new);
            String[] docs = IntStream.range(0, many).mapToObj(i -> "{\"body\":\"b" + i + "\",\"n\":1}").toArray(String[]::new);
            assertEquals(many, InfinoNative.indexBatch(TABLE, ids, docs, many).ok());
            AggregationBuilder bodies = AggregationBuilders.terms("a").field("body").missing("none").size(3).shardSize(3);
            assertEquals(evaluate(bodies, every).asList(), evaluate(List.of(bodies), QueryBuilders.matchAllQuery(), 300L + many).asList());
        });
    }

    /** Two levels over one field, or two sources of a composite, each take every value of a document, so it counts under each pair of them. */
    public void testTwoLevelsOverOneFieldEachReadEveryValue() {
        withTable(() -> {
            int size = 120;
            IntFunction<List<String>> tags = i -> i % 5 == 0 ? List.of("t0") : List.of("t" + i % 3, "t" + (3 + i % 2));
            IntFunction<List<Integer>> hours = i -> List.of(i % 5, 24 + i % 7);
            String[] ids = new String[size];
            String[] docs = new String[size];
            for (int i = 0; i < size; i++) {
                ids[i] = Integer.toString(i);
                docs[i] = "{\"tag\":" + quoted(tags.apply(i)) + ",\"at\":" + quoted(hours.apply(i).stream().map(h -> hour(h)).toList()) + ",\"flag\":"
                    + (i % 2 == 0) + ",\"n\":" + i + "}";
            }
            assertEquals(size, InfinoNative.indexBatch(TABLE, ids, docs, size).ok());

            Map<String, List<Long>> tagPairs = pairs(size, tags, t -> t, t -> t);
            assertEquals(tagPairs, pairsOf(AggregationBuilders.terms("a").field("tag"), AggregationBuilders.terms("b").field("tag")));
            AggregationBuilder days = AggregationBuilders.dateHistogram("a").field("at").fixedInterval(DateHistogramInterval.DAY);
            AggregationBuilder byHour = AggregationBuilders.dateHistogram("b").field("at").fixedInterval(DateHistogramInterval.HOUR).minDocCount(1);
            assertEquals(pairs(size, hours, h -> hour(h / 24 * 24), InfinoWalkedGroupsTests::hour), pairsOf(days, byHour));

            CompositeAggregation composite = evaluate(
                AggregationBuilders.composite("a", List.of(new TermsValuesSourceBuilder("x").field("tag"), new TermsValuesSourceBuilder("y").field("tag")))
                    .size(100),
                KEPT_ALL
            ).get("a");
            Map<String, Long> counts = new HashMap<>();
            composite.getBuckets().forEach(b -> counts.put(b.getKey().get("x") + " " + b.getKey().get("y"), b.getDocCount()));
            assertEquals(tagPairs.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().get(0))), counts);
        });
    }

    private static final QueryBuilder KEPT_ALL = QueryBuilders.matchAllQuery();

    private static String hour(int h) {
        return String.format(Locale.ROOT, "2024-01-%02dT%02d:00:00.000Z", 1 + h / 24, h % 24);
    }

    /** The count and the sum of {@code n} of the documents under each pair of keys two of their values give. */
    private static <T> Map<String, List<Long>> pairs(int size, IntFunction<List<T>> valuesOf, Function<T, String> outer, Function<T, String> inner) {
        Map<String, List<Long>> pairs = new HashMap<>();
        for (int i = 0; i < size; i++) {
            Set<String> under = new HashSet<>();
            for (T a : valuesOf.apply(i)) {
                valuesOf.apply(i).forEach(b -> under.add(outer.apply(a) + " " + inner.apply(b)));
            }
            for (String pair : under) {
                pairs.merge(pair, List.of(1L, (long) i), (a, b) -> List.of(a.get(0) + b.get(0), a.get(1) + b.get(1)));
            }
        }
        return pairs;
    }

    private static Map<String, List<Long>> pairsOf(AggregationBuilder outer, AggregationBuilder inner) {
        outer.subAggregation(inner.subAggregation(AggregationBuilders.sum("s").field("n")));
        Map<String, List<Long>> pairs = new HashMap<>();
        MultiBucketsAggregation answer = evaluate(outer, KEPT_ALL).get("a");
        for (MultiBucketsAggregation.Bucket a : answer.getBuckets()) {
            for (MultiBucketsAggregation.Bucket b : ((MultiBucketsAggregation) a.getAggregations().get("b")).getBuckets()) {
                pairs.put(a.getKeyAsString() + " " + b.getKeyAsString(), List.of(b.getDocCount(), (long) ((Sum) b.getAggregations().get("s")).getValue()));
            }
        }
        return pairs;
    }

    private static String quoted(List<String> values) {
        return values.stream().map(v -> '"' + v + '"').collect(Collectors.joining(",", "[", "]"));
    }

    /** Checks the count and the sum of {@code n} of each of {@code level}'s buckets, a document in one for each distinct key {@code keysOf} gives it. */
    private static void countsOnce(int size, AggregationBuilder level, IntFunction<List<String>> keysOf) {
        Map<String, List<Long>> expected = new HashMap<>();
        for (int i = 0; i < size; i++) {
            for (String key : Set.copyOf(keysOf.apply(i))) {
                expected.merge(key, List.of(1L, (long) i), (a, b) -> List.of(a.get(0) + b.get(0), a.get(1) + b.get(1)));
            }
        }
        // A text match's rows are not read, so the statement answers.
        QueryBuilder query = QueryBuilders.matchQuery("message", "word");
        Map<String, Long> counts = new HashMap<>();
        MultiBucketsAggregation alone = evaluate(level, query).get("a");
        alone.getBuckets().forEach(b -> counts.put(b.getKeyAsString(), b.getDocCount()));
        assertEquals(level.toString(), expected.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().get(0))), counts);
        level.subAggregation(AggregationBuilders.sum("s").field("n"));
        Map<String, List<Long>> actual = new HashMap<>();
        MultiBucketsAggregation summed = evaluate(level, query).get("a");
        summed.getBuckets()
            .forEach(b -> actual.put(b.getKeyAsString(), List.of(b.getDocCount(), (long) ((Sum) b.getAggregations().get("s")).getValue())));
        assertEquals(level.toString(), expected, actual);
    }

    /** A filter under a level reads no column of its own, so the statement answers the level. */
    public void testALevelWithAFilterUnderItIsLeftToTheStatement() {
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

    /** A field with several values in some documents is grouped from the rows as by the statement, under a condition on the field too. */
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
            for (QueryBuilder query : List.of(
                QueryBuilders.termQuery("tag", "a"),
                QueryBuilders.termsQuery("tag", "b", "c"),
                QueryBuilders.existsQuery("tag"),
                QueryBuilders.boolQuery().mustNot(QueryBuilders.termQuery("tag", "b"))
            )) {
                isTheStatementsAnswer(AggregationBuilders.terms("a").field("tag"), query);
            }
        });
    }

    /** A date histogram of any interval, offset and time zone is grouped from the rows as by the statement. */
    public void testADateHistogramIsGroupedFromTheRowsAsByTheStatement() {
        withTable(() -> {
            Long[] from = { 0L, 1_000_000_000_000L, Instant.parse("2024-02-28T00:00:00Z").toEpochMilli(), Instant.parse("2024-12-31T00:00:00Z").toEpochMilli() };
            long twoDays = TimeUnit.DAYS.toMillis(2);
            index(200, i -> (i % 9 == 0 ? "" : "\"at\":" + (randomFrom(from) + randomLongBetween(0, twoDays)) + ",") + "\"n\":" + i % 40);
            for (String zone : List.of("UTC", "Europe/Berlin", "America/New_York", "Asia/Kolkata")) {
                for (DateHistogramInterval interval : List.of(DateHistogramInterval.HOUR, DateHistogramInterval.DAY, DateHistogramInterval.MONTH)) {
                    isTheStatementsAnswer(dates(zone).calendarInterval(interval));
                }
                isTheStatementsAnswer(dates(zone).fixedInterval(DateHistogramInterval.hours(randomIntBetween(1, 36))));
                isTheStatementsAnswer(dates(zone).fixedInterval(DateHistogramInterval.minutes(90)).offset(TimeUnit.MINUTES.toMillis(randomIntBetween(-80, 80))), KEPT);
            }
        });
    }

    /** A histogram of dates or numbers under terms levels is grouped from the rows as by the statement, each parent's rows apart. */
    public void testAHistogramUnderTermsIsGroupedFromTheRowsAsByTheStatement() {
        withTable(() -> {
            long day = TimeUnit.DAYS.toMillis(1);
            index(200, i -> (rarely() ? "" : "\"at\":" + (1_700_000_000_000L + randomLongBetween(0, 3 * day)) + ",")
                + (rarely() ? "" : "\"tag\":\"t" + randomInt(4) + "\",") + "\"flag\":" + randomBoolean() + ",\"n\":" + randomInt(40));
            for (int minimum : new int[] { 0, 1, 3 }) {
                for (AggregationBuilder histogram : List.of(
                    dates("Asia/Kolkata").calendarInterval(DateHistogramInterval.DAY).minDocCount(minimum),
                    dates("UTC").fixedInterval(DateHistogramInterval.hours(7)).minDocCount(minimum),
                    AggregationBuilders.histogram("b").field("n").interval(7).minDocCount(minimum).subAggregation(AggregationBuilders.sum("s").field("n"))
                )) {
                    isTheStatementsAnswer(AggregationBuilders.terms("a").field("tag").size(3).subAggregation(histogram));
                    isTheStatementsAnswer(
                        AggregationBuilders.terms("a").field("flag").subAggregation(AggregationBuilders.terms("t").field("tag").size(2).subAggregation(histogram)),
                        KEPT
                    );
                }
            }
        });
    }

    /** Levels that keep or leave out some terms are grouped from the rows as by the statement, those they drop counted by neither. */
    public void testLevelsWithListsOfTermsAreGroupedFromTheRowsAsByTheStatement() {
        withTable(() -> {
            index(0, 400);
            for (int size : new int[] { 1, 10 }) {
                AggregationBuilder ips = AggregationBuilders.terms("b").field("ip").size(size)
                    .includeExclude(new IncludeExclude(null, new String[] { "10.0.0.1", "::ffff:10.0.0.3" }))
                    .subAggregation(AggregationBuilders.sum("s").field("n"));
                AggregationBuilder tags = AggregationBuilders.terms("b").field("tag").size(size).includeExclude(new IncludeExclude("t[01]", null));
                for (AggregationBuilder level : List.of(
                    AggregationBuilders.terms("a").field("tag").size(size).includeExclude(new IncludeExclude(new String[] { "t0", "t2", "absent" }, null)).subAggregation(ips),
                    AggregationBuilders.terms("a").field("tag").size(size).missing("none").includeExclude(new IncludeExclude(new String[] { "none", "t1" }, null)).subAggregation(ips),
                    AggregationBuilders.terms("a").field("flag").includeExclude(new IncludeExclude(new String[] { "true" }, null))
                        .subAggregation(AggregationBuilders.histogram("b").field("n").interval(7)),
                    AggregationBuilders.terms("a").field("n").size(size).includeExclude(new IncludeExclude(new long[] { 4, 5, 39, 99 }, new long[] { 5 })).subAggregation(tags),
                    AggregationBuilders.histogram("a").field("n").interval(10).subAggregation(tags)
                )) {
                    isTheStatementsAnswer(level);
                    isTheStatementsAnswer(level, KEPT);
                }
                isTheStatementsAnswer(
                    AggregationBuilders.terms("a").field("tag").size(size).minDocCount(0).includeExclude(new IncludeExclude("t[01]", null)),
                    QueryBuilders.rangeQuery("n").lt(2)
                );
            }
        });
    }

    /** Over a table too large to read, a level that lists its terms is grouped by a statement that names them, not from every value of its column. */
    public void testAListOfTermsOverALargeTableIsReadByTheStatement() {
        withTable(() -> {
            index(0, InfinoAggregationProcessor.MAX_WALKED_ROWS + 1);
            AggregationBuilder level = AggregationBuilders.terms("a").field("n").includeExclude(new IncludeExclude(new long[] { 3, 5 }, null));
            List<String> sql = statementsOf(() -> assertEquals(2, evaluate(level, QueryBuilders.matchAllQuery()).<Terms>get("a").getBuckets().size()));
            assertTrue(sql.toString(), sql.stream().anyMatch(q -> q.contains("IN (3, 5)")));
        });
    }

    /** Levels under a histogram, and histograms between others, are grouped from the rows as by the statement. */
    public void testLevelsUnderAHistogramAreGroupedFromTheRowsAsByTheStatement() {
        withTable(() -> {
            long day = TimeUnit.DAYS.toMillis(1);
            index(200, i -> (rarely() ? "" : "\"at\":" + (1_700_000_000_000L + randomLongBetween(0, 3 * day)) + ",")
                + (rarely() ? "" : "\"tag\":\"t" + randomInt(4) + "\",") + "\"flag\":" + randomBoolean() + ",\"n\":" + randomInt(40));
            for (int minimum : new int[] { 0, 1, 3 }) {
                for (int size : new int[] { 1, 2, 10 }) {
                    AggregationBuilder tags = AggregationBuilders.terms("t").field("tag").size(size).subAggregation(AggregationBuilders.sum("s").field("n"));
                    AggregationBuilder flags = AggregationBuilders.terms("f").field("flag").subAggregation(tags);
                    isTheStatementsAnswer(dates("Asia/Kolkata").calendarInterval(DateHistogramInterval.DAY).minDocCount(minimum).subAggregation(tags));
                    isTheStatementsAnswer(AggregationBuilders.histogram("a").field("n").interval(7).minDocCount(minimum).subAggregation(flags), KEPT);
                    isTheStatementsAnswer(
                        AggregationBuilders.terms("a").field("flag").subAggregation(
                            AggregationBuilders.dateHistogram("h").field("at").fixedInterval(DateHistogramInterval.hours(7)).minDocCount(minimum).subAggregation(tags)
                        )
                    );
                }
                isTheStatementsAnswer(
                    AggregationBuilders.dateHistogram("a").field("at").fixedInterval(DateHistogramInterval.DAY).minDocCount(minimum).subAggregation(
                        AggregationBuilders.histogram("h").field("n").interval(10).minDocCount(minimum)
                    )
                );
            }
        });
    }

    /** Hundreds of histogram buckets above other levels are read by a statement a level, which does not name each. */
    public void testLevelsUnderHundredsOfBucketsAreGroupedFromTheRowsAsByTheStatement() {
        withTable(() -> {
            index(900, i -> "\"at\":" + (1_700_000_000_000L + randomLongBetween(0, TimeUnit.DAYS.toMillis(3))) + ",\"tag\":\"t" + randomInt(4)
                + "\",\"flag\":" + randomBoolean() + ",\"n\":" + i % 700);
            for (int size : new int[] { 1, 10 }) {
                // A metric between the levels has each read by its own statement.
                AggregationBuilder tags = AggregationBuilders.terms("t").field("tag").size(size).subAggregation(AggregationBuilders.sum("s").field("n"));
                AggregationBuilder hours = AggregationBuilders.dateHistogram("h").field("at").fixedInterval(DateHistogramInterval.HOUR).minDocCount(1);
                isTheStatementsAnswer(AggregationBuilders.histogram("a").field("n").interval(1).subAggregation(tags.subAggregation(hours)));
                isTheStatementsAnswer(
                    AggregationBuilders.dateHistogram("a").field("at").fixedInterval(DateHistogramInterval.minutes(10)).minDocCount(1).subAggregation(
                        AggregationBuilders.sum("s").field("n")
                    ).subAggregation(AggregationBuilders.histogram("h").field("n").interval(100).minDocCount(1))
                );
            }
        });
    }

    /** Only the groups under buckets the levels above kept count toward the limit of buckets. */
    public void testGroupsUnderBucketsNotKeptAreNotCountedAgainstTheLimit() {
        withTable(() -> {
            // Each of 100 values of "h" has 7 rows of every tag and one more of its own, so each keeps another tag.
            int every = 70_000;
            index(every + 100, i -> "\"h\":" + i % 100 + ",\"tag\":\"t" + (i < every ? i / 100 % 100 : i % 100) + "\",\"n\":" + i);
            AggregationBuilder rows = AggregationBuilders.histogram("r").field("n").interval(1).minDocCount(1);
            MultiBucketsAggregation answer = evaluate(
                AggregationBuilders.histogram("a").field("h").interval(1).subAggregation(AggregationBuilders.terms("t").field("tag").size(1).shardSize(1).subAggregation(rows)),
                QueryBuilders.matchAllQuery()
            ).get("a");
            assertEquals(100, answer.getBuckets().size());
            for (MultiBucketsAggregation.Bucket h : answer.getBuckets()) {
                Terms.Bucket tag = h.getAggregations().<Terms>get("t").getBuckets().get(0);
                assertEquals("t" + ((Number) h.getKey()).intValue(), tag.getKeyAsString());
                assertEquals(8, tag.getAggregations().<MultiBucketsAggregation>get("r").getBuckets().size());
            }
            AggregationBuilder tooMany = AggregationBuilders.histogram("a").field("n").interval(100).subAggregation(rows);
            expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> evaluate(tooMany, QueryBuilders.matchAllQuery()));
        });
    }

    /** Terms under thousands of buckets are each counted, and refused past the most buckets a request may build. */
    public void testTermsUnderThousandsOfBucketsAreCountedUpToTheLimit() {
        withTable(() -> {
            int size = 70_000;
            index(size, i -> "\"tag\":\"t" + i % 4 + "\",\"n\":" + i);
            AggregationBuilder tags = AggregationBuilders.terms("t").field("tag").size(3).order(BucketOrder.key(true)).subAggregation(AggregationBuilders.max("m").field("n"));
            MultiBucketsAggregation answer = evaluate(
                AggregationBuilders.histogram("a").field("n").interval(20).subAggregation(tags),
                QueryBuilders.matchAllQuery()
            ).get("a");
            assertEquals(size / 20, answer.getBuckets().size());
            for (MultiBucketsAggregation.Bucket twenty : answer.getBuckets()) {
                Terms under = twenty.getAggregations().get("t");
                int first = ((Number) twenty.getKey()).intValue();
                for (int t = 0; t < 3; t++) {
                    Terms.Bucket tag = under.getBuckets().get(t);
                    assertEquals("t" + t, tag.getKeyAsString());
                    assertEquals(5, tag.getDocCount());
                    assertEquals(first + 16 + t, ((NumericMetricsAggregation.SingleValue) tag.getAggregations().get("m")).value(), 0);
                }
            }
            AggregationBuilder tooMany = AggregationBuilders.histogram("a").field("n").interval(20).subAggregation(
                AggregationBuilders.terms("t").field("n").size(20).shardSize(20).subAggregation(AggregationBuilders.max("m").field("n"))
            );
            expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> evaluate(tooMany, QueryBuilders.matchAllQuery()));
        });
    }

    /** Dates before 1970 count in the bucket stock puts them in, and so do the levels under it. */
    public void testLevelsUnderAHistogramOfEarlyDatesCountEveryRow() {
        withTable(() -> {
            index(6, i -> "\"at\":" + (i * 1000 - 2500) + ",\"flag\":true,\"tag\":\"t" + i % 2 + "\"");
            AggregationBuilder hours = AggregationBuilders.dateHistogram("h").field("at").fixedInterval(DateHistogramInterval.HOUR).subAggregation(
                AggregationBuilders.terms("t").field("tag")
            );
            Terms flags = evaluate(AggregationBuilders.terms("a").field("flag").subAggregation(hours), QueryBuilders.matchAllQuery()).get("a");
            for (MultiBucketsAggregation answer : List.<MultiBucketsAggregation>of(
                evaluate(hours, QueryBuilders.matchAllQuery()).get("h"),
                flags.getBuckets().get(0).getAggregations().get("h")
            )) {
                Map<Long, List<Long>> counts = new TreeMap<>();
                for (MultiBucketsAggregation.Bucket hour : answer.getBuckets()) {
                    Terms tags = hour.getAggregations().get("t");
                    counts.put(((ZonedDateTime) hour.getKey()).toInstant().toEpochMilli(), tags.getBuckets().stream().map(Terms.Bucket::getDocCount).toList());
                }
                assertEquals(Map.of(-TimeUnit.HOURS.toMillis(1), List.of(2L, 1L), 0L, List.of(2L, 1L)), counts);
            }
        });
    }

    /** Where the clocks go back, the rows are grouped into the buckets a stock shard makes of the same dates. */
    public void testADateHistogramAcrossAClockChangeHasStocksBuckets() {
        withTable(() -> {
            long[] at = { 1730606400000L, 1730611000000L, 1730611800000L, 1730613000000L, 1730615300000L, 1730615400000L, 1730620800000L };
            index(at.length, i -> "\"at\":" + at[i] + ",\"n\":5");
            DateHistogramAggregationBuilder dates = dates("America/New_York").fixedInterval(DateHistogramInterval.minutes(90)).offset(-60_000);
            Map<Long, Long> stock = Map.of(1730606340000L, 2L, 1730611740000L, 3L, 1730615340000L, 1L, 1730620740000L, 1L);
            assertTrue(walks(() -> assertEquals(stock, countsOf(dates))));
        });
    }

    /** The date half an hour's clock change happens at is in the hour before it, as a row's value and as a hard bound. */
    public void testADateHistogramWhereTheClocksSkipHalfAnHour() {
        withTable(() -> {
            long hour = 1791037800000L;
            long change = 1791041400000L;
            index(3, i -> "\"at\":" + (change + (i - 1) * 60_000L) + ",\"n\":5");
            DateHistogramAggregationBuilder hours = dates("Australia/Lord_Howe").calendarInterval(DateHistogramInterval.HOUR);
            assertTrue(walks(() -> assertEquals(Map.of(hour, 3L), countsOf(hours))));
            hours.hardBounds(new LongBounds(hour, change + 1));
            assertEquals(Map.of(hour, 3L), countsOf(hours));
        });
    }

    private static Map<Long, Long> countsOf(DateHistogramAggregationBuilder dates) {
        MultiBucketsAggregation answer = evaluate(dates, KEPT).get("a");
        Map<Long, Long> counts = new TreeMap<>();
        answer.getBuckets().forEach(b -> counts.put(((ZonedDateTime) b.getKey()).toInstant().toEpochMilli(), b.getDocCount()));
        return counts;
    }

    /** A date before 1970 or a hard bound leaves a date histogram to the statement. */
    public void testADateHistogramTheStatementMustGroupIsLeftToIt() {
        withTable(() -> {
            index(5, i -> "\"at\":" + (i * 1000 - 1) + ",\"n\":" + i);
            DateHistogramAggregationBuilder hours = dates("UTC").fixedInterval(DateHistogramInterval.HOUR);
            assertTrue(statementsOf(() -> evaluate(hours, QueryBuilders.matchAllQuery())).stream().anyMatch(sql -> sql.contains("GROUP BY")));
            hours.hardBounds(new LongBounds(0L, 1000L));
            assertFalse(walks(() -> evaluate(hours, QueryBuilders.matchAllQuery())));
        });
    }

    private static DateHistogramAggregationBuilder dates(String zone) {
        return AggregationBuilders.dateHistogram("a")
            .field("at")
            .timeZone(ZoneId.of(zone))
            .minDocCount(1)
            .subAggregation(AggregationBuilders.stats("s").field("n"))
            .subAggregation(AggregationBuilders.cardinality("c").field("n"));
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
        isTheStatementsAnswer(agg, QueryBuilders.matchAllQuery());
    }

    private static void isTheStatementsAnswer(AggregationBuilder agg, QueryBuilder query) {
        QueryBuilder all = QueryBuilders.boolQuery().must(query).must(QueryBuilders.matchQuery("message", "word"));
        InternalAggregations[] answers = new InternalAggregations[2];
        assertTrue(agg + " " + query, walks(() -> answers[0] = evaluate(agg, query)));
        assertFalse(agg + " " + query, walks(() -> answers[1] = evaluate(agg, all)));
        MultiBucketsAggregation walked = answers[0].get("a");
        assertFalse(walked.getBuckets().isEmpty());
        assertEquals(agg + " " + query, answers[1].<MultiBucketsAggregation>get("a"), walked);
    }

    /** So are the levels and metrics under such a field, or it under others, and terms under an include or exclude, or in the order of a metric. */
    public void testFilteredAndOrderedTermsAreGroupedFromTheRowsAsByTheStatement() {
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        withTable(() -> {
            String[] tags = { "", "\"tag\":\"a\",", "\"tag\":[\"a\",\"b\",\"a\"],", "\"tag\":[\"d\",\"b\",\"c\"]," };
            index(
                120,
                i -> tags[i % 4] + (i % 11 == 0 ? "" : "\"ip\":\"10.0.0." + i % 5 + "\",") + (i % 7 == 0 ? "" : "\"n\":" + i % 13 + ",") + "\"flag\":" + (i % 2 == 0)
            );
            Map<String, List<IncludeExclude>> filters = Map.of(
                "tag",
                List.of(new IncludeExclude(new String[] { "a", "c" }, new String[] { "c" }), new IncludeExclude("[ab]", null)),
                "ip",
                List.of(new IncludeExclude(new String[] { "::ffff:10.0.0.1", "10.0.0.4" }, null)),
                "n",
                List.of(new IncludeExclude(new long[] { 1, 2, 12 }, null), new IncludeExclude(null, new long[] { 1 })),
                "flag",
                List.of(new IncludeExclude(new String[] { "true" }, null))
            );
            filters.forEach((field, kept) -> {
                List<IncludeExclude> each = new ArrayList<>(kept);
                each.add(null);
                for (IncludeExclude filter : each) {
                    for (BucketOrder order : List.of(BucketOrder.count(false), BucketOrder.aggregation("s", false), BucketOrder.aggregation("t.avg", true))) {
                        for (String other : List.of("tag", "ip")) {
                            for (boolean above : new boolean[] { true, false }) {
                                TermsAggregationBuilder own = AggregationBuilders.terms(above ? "a" : "b").field(field).size(2).order(order).includeExclude(filter);
                                own.subAggregation(AggregationBuilders.sum("s").field("n")).subAggregation(AggregationBuilders.stats("t").field("n"));
                                TermsAggregationBuilder beside = AggregationBuilders.terms(above ? "b" : "a").field(other).size(3);
                                isTheStatementsAnswer(above ? own.subAggregation(beside) : beside.subAggregation(own));
                            }
                        }
                    }
                }
            });
        });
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

    /** Levels ordered by a metric of theirs are ranked from the rows as by the statement, in either direction and where a group has no value. */
    public void testLevelsOrderedByAMetricAreRankedFromTheRowsAsByTheStatement() {
        withTable(() -> {
            index(
                200,
                i -> (tag(i) == null ? "" : "\"tag\":\"" + tag(i) + "\",") + (i % 5 == 0 ? "" : "\"n\":" + randomIntBetween(-9, 9) + ",")
                    + "\"ip\":\"10.0.0." + i % 15 + "\",\"flag\":" + randomBoolean()
            );
            for (boolean ascending : new boolean[] { true, false }) {
                for (String by : List.of("s", "v", "t.min", "t.max", "t.count", "d", "values")) {
                    List<BucketOrder> order = List.of(BucketOrder.aggregation(by, ascending), BucketOrder.count(false));
                    for (int size : new int[] { 1, 4, 20 }) {
                        isTheStatementsAnswer(
                            withMetrics(AggregationBuilders.terms("a").field("ip").size(size).order(order)).subAggregation(
                                withMetrics(AggregationBuilders.terms("b").field("tag").size(size).order(order)).subAggregation(
                                    withMetrics(AggregationBuilders.terms("c").field("flag").size(size).order(order))
                                )
                            )
                        );
                    }
                }
            }
        });
    }

    private static TermsAggregationBuilder withMetrics(TermsAggregationBuilder level) {
        return level.subAggregation(AggregationBuilders.sum("s").field("n"))
            .subAggregation(AggregationBuilders.avg("v").field("n"))
            .subAggregation(AggregationBuilders.stats("t").field("n"))
            .subAggregation(AggregationBuilders.cardinality("d").field("n"))
            .subAggregation(AggregationBuilders.count("values").field("n"));
    }

    /** Levels under a terms level or a histogram take one statement, whatever rows lack a key and however few buckets each keeps, and answer as from the rows. */
    public void testLevelsUnderOthersAreReadInOneStatement() {
        withTable(() -> {
            index(
                200,
                i -> (tag(i) == null ? "" : "\"tag\":\"" + tag(i) + "\",")
                    + (i % 11 == 0 ? "" : "\"ip\":\"10.0.0." + i % 5 + "\",")
                    + (i % 13 == 0 ? "" : "\"at\":\"" + hour(i % 30) + "\",")
                    + "\"flag\":" + (i % 2 == 0) + ",\"n\":" + i % 40
            );
            for (int size : new int[] { 1, 2, 10 }) {
                for (AggregationBuilder agg : List.of(
                    AggregationBuilders.terms("a").field("tag").size(size).subAggregation(
                        AggregationBuilders.dateHistogram("b").field("at").fixedInterval(DateHistogramInterval.HOUR).subAggregation(AggregationBuilders.sum("s").field("n"))
                    ),
                    AggregationBuilders.terms("a").field("ip").size(size).order(BucketOrder.key(false)).subAggregation(
                        AggregationBuilders.terms("b").field("tag").size(size).subAggregation(AggregationBuilders.cardinality("c").field("n"))
                    ),
                    AggregationBuilders.terms("a").field("flag").subAggregation(
                        AggregationBuilders.terms("b").field("ip").size(size).subAggregation(AggregationBuilders.terms("c").field("tag").size(size))
                    ),
                    AggregationBuilders.dateHistogram("a").field("at").fixedInterval(DateHistogramInterval.HOUR).minDocCount(1).subAggregation(
                        AggregationBuilders.terms("b").field("tag").size(size).subAggregation(AggregationBuilders.sum("s").field("n"))
                    ),
                    AggregationBuilders.terms("a").field("flag").subAggregation(
                        AggregationBuilders.histogram("b").field("n").interval(7).subAggregation(AggregationBuilders.terms("c").field("tag").size(size))
                    )
                )) {
                    MultiBucketsAggregation walked = evaluate(agg, QueryBuilders.matchAllQuery()).get("a");
                    // The first query is counted by the statement of its levels, the second before it.
                    for (QueryBuilder query : List.of(
                        QueryBuilders.boolQuery().must(QueryBuilders.matchAllQuery()).must(QueryBuilders.matchQuery("message", "word")),
                        QueryBuilders.matchQuery("message", "word")
                    )) {
                        InternalAggregations[] answer = new InternalAggregations[1];
                        List<String> grouped = statementsOf(() -> answer[0] = evaluate(agg, query)).stream().filter(sql -> sql.contains("GROUP BY")).toList();
                        assertEquals(grouped.toString(), 1, grouped.size());
                        assertEquals(agg + " " + query, walked, answer[0].<MultiBucketsAggregation>get("a"));
                    }
                }
            }
        });
    }

    /** More groups than are added up here leave each level to its own statement, and are not read again soon. */
    public void testLevelsOfManyGroupsTakeAStatementEach() {
        withTable(() -> {
            int size = InfinoAggregationProcessor.MAX_WALKED_ROWS + 10;
            index(size, i -> "\"flag\":" + (i % 2 == 0) + ",\"n\":" + i);
            AggregationBuilder agg = AggregationBuilders.terms("a").field("flag").subAggregation(AggregationBuilders.terms("b").field("n").size(3));
            for (int statements : new int[] { 3, 2 }) {
                InternalAggregations[] answer = new InternalAggregations[1];
                List<String> grouped = statementsOf(() -> answer[0] = evaluate(agg, QueryBuilders.matchQuery("message", "word"))).stream()
                    .filter(sql -> sql.contains("GROUP BY"))
                    .toList();
                assertEquals(grouped.toString(), statements, grouped.size());
                for (MultiBucketsAggregation.Bucket flag : answer[0].<MultiBucketsAggregation>get("a").getBuckets()) {
                    assertEquals(size / 2, flag.getDocCount());
                    int first = flag.getKeyAsString().equals("true") ? 0 : 1;
                    Terms under = flag.getAggregations().get("b");
                    assertEquals(first, under.getBuckets().get(0).getKeyAsNumber().intValue());
                    assertEquals(size / 2, under.getSumOfOtherDocCounts() + under.getBuckets().size());
                }
            }
        });
    }

    /** A value standing in for an absent one keys its rows as by the statement: one of its own, one the field holds too, above and below other levels. */
    public void testTermsWithAMissingValueAreGroupedFromTheRowsAsByTheStatement() {
        withTable(() -> {
            index(
                200,
                i -> "\"at\":" + i
                    + (tag(i) == null ? "" : ",\"tag\":\"" + tag(i) + "\"")
                    + (i % 11 == 0 ? "" : ",\"ip\":\"10.0.0." + i % 5 + "\"")
                    + (i % 5 == 0 ? "" : ",\"flag\":" + (i % 2 == 0))
                    + (i % 9 == 0 ? "" : ",\"n\":" + i % 40)
            );
            Map<String, List<Object>> standIns = Map.of(
                "tag",
                List.of("it's none", "t1"),
                "ip",
                List.of("10.0.0.99", "::ffff:10.0.0.2"),
                "flag",
                List.of(true, "false"),
                "n",
                List.of(-7, "3", 1L << 40)
            );
            standIns.forEach((field, values) -> {
                for (Object value : values) {
                    isTheStatementsAnswer(
                        AggregationBuilders.terms("a").field(field).missing(value).size(3).subAggregation(AggregationBuilders.sum("s").field("n"))
                    );
                    isTheStatementsAnswer(
                        AggregationBuilders.terms("a")
                            .field(field)
                            .missing(value)
                            .subAggregation(AggregationBuilders.terms("b").field("tag").missing("t2").size(2))
                    );
                    isTheStatementsAnswer(
                        AggregationBuilders.terms("a")
                            .field(field)
                            .missing(value)
                            .subAggregation(AggregationBuilders.histogram("b").field("n").interval(10))
                    );
                }
            });
            // A fraction makes every key of the statement a double, so it answers.
            assertFalse(walks(() -> evaluate(AggregationBuilders.terms("a").field("n").missing(1.5), QueryBuilders.matchAllQuery())));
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
            // Beside an aggregation of them, too, with no new try of the long one.
            List<String> sql = statementsOf(() -> evaluate(List.of(AggregationBuilders.terms("a").field("n"), AggregationBuilders.terms("b").field("body")), KEPT));
            assertEquals(sql.toString(), 2, sql.size());
            assertTrue(sql.toString(), sql.stream().filter(q -> q.contains("\"body\"")).allMatch(q -> q.contains("GROUP BY")));
        });
    }

    private static void withTable(Runnable body) {
        NamedWriteableRegistry registry = InfinoServices.namedWriteableRegistry();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, MAPPING);
        try {
            body.run();
        } finally {
            InfinoNative.dropTable(TABLE);
            InfinoServices.namedWriteableRegistry(registry);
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
        return statementsOf(body).stream().anyMatch(sql -> sql.contains(limit) && !sql.contains("GROUP BY"));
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
        return evaluate(List.of(agg), query);
    }

    private static InternalAggregations evaluate(List<AggregationBuilder> aggs, QueryBuilder query) {
        return evaluate(aggs, query, null);
    }

    /** {@link #evaluate(List, QueryBuilder)} where the rows the query keeps are counted already: {@code total}, null when not. */
    private static InternalAggregations evaluate(List<AggregationBuilder> aggs, QueryBuilder query, Long total) {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(query);
        aggs.forEach(source::aggregation);
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        return new InfinoAggregationProcessor(new Index(TABLE, "_na_")).evaluate(aggs, plan, total).aggregations();
    }

    /** One document of a field some documents give several values: its own column {@code t} and its list {@code t[]}. */
    private static Map<String, Object> doc(Object own, List<?> list) {
        Map<String, Object> row = new HashMap<>();
        row.put("t", own);
        row.put("t[]", list);
        return row;
    }

    /** The groups of a field kept in {@code column} (null for one with no such column) and {@code list}. */
    private static List<Map<String, Object>> termsOfValues(List<Map<String, Object>> rows, String column, String list) {
        WalkedKey key = new WalkedKey("value", null, null, new Listed(column, list), null);
        List<Map<String, Object>> each = InfinoAggregationProcessor.perValue(rows, List.of(key));
        return each == null ? null : InfinoAggregationProcessor.termsOfRows(each, key, false, List.of());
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
        // A document counts once per distinct value, its list's when it has one; with no value it is in no group.
        Map<String, Map<String, Object>> present = byKey(termsOfValues(rows, "t", "t[]"));
        assertEquals(3, present.size());
        assertEquals(2, present.get("a").get("doc_count"));
        assertEquals(2, present.get("b").get("doc_count"));
        assertEquals(1, present.get("c").get("doc_count"));
        // A field kept in its list alone: a document with no list unnests to no row.
        Map<String, Map<String, Object>> listOnly = byKey(
            termsOfValues(List.of(doc(null, List.of("a")), doc("ignored", null)), null, "t[]")
        );
        assertEquals(1, listOnly.size());
        assertEquals(1, listOnly.get("a").get("doc_count"));
        // Integer values group by value, as read.
        Map<String, Map<String, Object>> numbers = byKey(
            termsOfValues(List.of(doc(null, List.of(1, 2)), doc(1, null)), "t", "t[]")
        );
        assertEquals(2, numbers.get("1").get("doc_count"));
        assertEquals(1, numbers.get("2").get("doc_count"));
    }

    public void testValuesTheStatementMustGroupAreLeftToIt() {
        // A float value, whose zeros and NaNs a statement may group apart.
        assertNull(termsOfValues(List.of(doc(null, List.of(1.5))), "t", "t[]"));
        assertNull(termsOfValues(List.of(doc(1.5, null)), "t", "t[]"));
        // A list column that does not read as a list.
        Map<String, Object> notAList = doc(null, null);
        notAList.put("t[]", "a");
        assertNull(termsOfValues(List.of(notAList), "t", "t[]"));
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
            List.of(new WalkedKey("p", null), new WalkedKey("c", null)),
            kept,
            List.of(),
            InfinoAggregationProcessor.sortTermsOf("doc_count DESC, {key} ASC", List.of()),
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
                List.of(new WalkedKey("p", null), new WalkedKey("c", null)),
                List.of(List.of("a")),
                List.of(),
                InfinoAggregationProcessor.sortTermsOf("doc_count DESC, {key} ASC", List.of()),
                KeyKind.DOUBLE,
                10
            )
        );
    }
}

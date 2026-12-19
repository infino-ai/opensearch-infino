/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.infino.InfinoAggregationProcessor.MetricKind;
import org.opensearch.infino.InfinoAggregationProcessor.WalkedMetric;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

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
}

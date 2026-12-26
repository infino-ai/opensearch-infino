/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.infino.InfinoAggregationProcessor.Grouped;
import org.opensearch.infino.InfinoAggregationProcessor.Leaves;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.script.Script;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.CompositeValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.HistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.histogram.DoubleBounds;
import org.opensearch.search.aggregations.bucket.histogram.Histogram;
import org.opensearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.InternalHistogram;
import org.opensearch.search.aggregations.metrics.Percentiles;
import org.opensearch.search.aggregations.metrics.PercentilesMethod;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A histogram on a date field buckets the date's epoch milliseconds, as
 * stock's does, and its keys print as dates in the field's format.
 */
public class InfinoHistogramOnDateTests extends OpenSearchTestCase {

    /** A date of the "ts" column as an Int64 of UTC epoch milliseconds. */
    private static final String TS_MILLIS = "arrow_cast(arrow_cast(date_trunc('millisecond', \"ts\"), 'Timestamp(Millisecond, Some(\"UTC\"))'), 'Int64')";
    private static final double MINUTE = 60_000;
    private static final long T0 = 1_600_000_000_000L;
    /** The whole minute {@link #T0} falls in. */
    private static final long WHOLE_MINUTE = T0 - T0 % 60_000;

    private static Map<String, Column> columns() {
        Map<String, Column> cols = new HashMap<>();
        cols.put("ts", new Column("ts", "ts", false, false));
        cols.put("fmt", new Column("fmt", "ts", false, false, null, "yyyy/MM/dd HH:mm:ss||epoch_millis", null));
        cols.put("n", new Column("n", "i64", false, false));
        cols.put("k", new Column("k", "str", false, false));
        return cols;
    }

    private static Grouped histogram(HistogramAggregationBuilder h) {
        return Grouped.histogram(h, columns(), "t", List.of("t"), Leaves.NONE, null, false, 0L);
    }

    private static InternalHistogram built(Grouped g, double... keys) {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (double key : keys) {
            rows.add(Map.of("k0", key, "doc_count", 1L));
        }
        return (InternalHistogram) g.build(rows, "k0", row -> InternalAggregations.EMPTY, keys.length, 0, 0);
    }

    public void testADateIsBucketedByItsEpochMilliseconds() {
        Grouped g = histogram(new HistogramAggregationBuilder("h").field("ts").interval(MINUTE));
        assertEquals("floor(((" + TS_MILLIS + ") - 0.0) / 60000.0) * 60000.0 + 0.0", g.keyExpr);
    }

    public void testAnOffsetMovesTheBucketsOfADate() {
        Grouped g = histogram(new HistogramAggregationBuilder("h").field("ts").interval(MINUTE).offset(30_000));
        assertEquals("floor(((" + TS_MILLIS + ") - 30000.0) / 60000.0) * 60000.0 + 30000.0", g.keyExpr);
    }

    public void testANumberIsBucketedAsItIs() {
        Grouped g = histogram(new HistogramAggregationBuilder("h").field("n").interval(5));
        assertEquals("floor(((\"n\") - 0.0) / 5.0) * 5.0 + 0.0", g.keyExpr);
    }

    public void testAKeywordIsStillRefused() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> histogram(new HistogramAggregationBuilder("h").field("k").interval(MINUTE))
        );
        assertTrue(e.getMessage(), e.getMessage().endsWith("aggregation [h] needs a numeric value, [k] is string"));
    }

    /** A date's key prints in the field's default format, in UTC. */
    public void testADatesKeyPrintsAsADate() {
        InternalHistogram.Bucket b = built(histogram(new HistogramAggregationBuilder("h").field("ts").interval(MINUTE)), T0).getBuckets().get(0);
        assertEquals(T0, ((Double) b.getKey()).longValue());
        assertEquals("2020-09-13T12:26:40.000Z", b.getKeyAsString());
    }

    /** The field's own format prints the key, unless the request names another. */
    public void testTheFieldsFormatOrTheRequestsPrintsTheKey() {
        Grouped field = histogram(new HistogramAggregationBuilder("h").field("fmt").interval(MINUTE));
        assertEquals("2020/09/13 12:26:40", built(field, T0).getBuckets().get(0).getKeyAsString());
        Grouped asked = histogram(new HistogramAggregationBuilder("h").field("fmt").interval(MINUTE).format("epoch_second"));
        assertEquals("1600000000", built(asked, T0).getBuckets().get(0).getKeyAsString());
    }

    /** A number's key prints only in a format the request gives, as stock's. */
    public void testANumbersKeyPrintsInTheRequestsFormatOnly() {
        Grouped raw = histogram(new HistogramAggregationBuilder("h").field("n").interval(5));
        assertSame(DocValueFormat.RAW, built(raw, 10).getBuckets().get(0).getFormatter());
        Grouped formatted = histogram(new HistogramAggregationBuilder("h").field("n").interval(5).format("Value is ##0.0"));
        assertEquals("Value is 10.0", built(formatted, 10).getBuckets().get(0).getKeyAsString());
    }

    /**
     * As stock: a bucket is kept when its start, before the offset is added
     * back, is inside the hard bounds. The bounds are the level's WHERE, not
     * part of its key, so the rows outside them are not grouped at all; a
     * plain column also gets a range of its own values, a bucket wider on
     * each side, that the engine can skip files by.
     */
    public void testHardBoundsKeepOnlyTheRowsInsideThemInTheWhere() {
        Grouped g = histogram(
            new HistogramAggregationBuilder("h").field("ts").interval(MINUTE).offset(1000).hardBounds(new DoubleBounds((double) T0, null))
        );
        String start = "floor(((" + TS_MILLIS + ") - 1000.0) / 60000.0) * 60000.0";
        assertEquals(start + " + 1000.0", g.keyExpr);
        assertEquals("(\"ts\" >= '2020-09-13T12:25:41Z' AND " + start + " >= 1.6E12)", g.within);
        Grouped both = histogram(new HistogramAggregationBuilder("h").field("n").interval(5).hardBounds(new DoubleBounds(2.0, 6.0)));
        String n = "floor(((\"n\") - 0.0) / 5.0) * 5.0";
        assertEquals(n + " + 0.0", both.keyExpr);
        assertEquals("(\"n\" >= -3 AND " + n + " >= 2.0 AND \"n\" < 11 AND " + n + " <= 6.0)", both.within);
        assertNull("no bounds, every row", histogram(new HistogramAggregationBuilder("h").field("n").interval(5)).within);
    }

    /**
     * Stock reads a script with no field as numbers (a date as its epoch
     * milliseconds), so its key prints as a number unless the request gives
     * a format, even when the script returns a date.
     */
    public void testAScriptWithNoFieldKeysByANumberEvenForADate() {
        Grouped g = histogram(new HistogramAggregationBuilder("h").script(new Script("doc['ts'].value")).interval(MINUTE));
        assertTrue(g.keyExpr, g.keyExpr.contains("'Int64')"));
        InternalHistogram.Bucket b = built(g, T0).getBuckets().get(0);
        assertSame(DocValueFormat.RAW, b.getFormatter());
        Grouped formatted = histogram(new HistogramAggregationBuilder("h").script(new Script("doc['ts'].value")).interval(MINUTE).format("0"));
        assertEquals("1600000000000", built(formatted, T0).getBuckets().get(0).getKeyAsString());
    }

    /** A value script over a date field keeps the field's format, as stock's. */
    public void testAValueScriptOnADateFieldKeepsTheFieldsFormat() {
        Grouped g = histogram(new HistogramAggregationBuilder("h").field("fmt").script(new Script("_value")).interval(MINUTE));
        assertEquals("2020/09/13 12:26:40", built(g, T0).getBuckets().get(0).getKeyAsString());
    }

    /**
     * A histogram reads its groups only up to one past search.max_buckets;
     * past it, it fails with stock's own error, which stock's reduce raises
     * for all of the level's buckets at once: they are counted in the engine,
     * with no rows read. A group missing its key is no bucket and is left out:
     * it sorts after every bucket, so one read tells whether the buckets
     * pass the limit, with no second read.
     */
    public void testAHistogramPastMaxBucketsFailsWithStocksErrorWithoutReadingMore() {
        List<String> statements = new ArrayList<>();
        AtomicInteger groups = new AtomicInteger();
        // A group with no key, which the engine returns after the keyed ones (the order's flag).
        AtomicBoolean keyless = new AtomicBoolean();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with" -> new Memory(1);
            case "infino_sql" -> {
                String statement = (String) args[1];
                statements.add(statement);
                if (statement.startsWith("SELECT COUNT(*)")) {
                    yield string("[{\"n\":" + groups.get() + "}]");
                }
                // The engine applies the LIMIT: at most that many groups come back.
                int limit = Integer.parseInt(statement.substring(statement.lastIndexOf(' ') + 1));
                StringBuilder rows = new StringBuilder("[");
                int keyed = Math.min(limit, groups.get());
                for (int i = 0; i < keyed; i++) {
                    rows.append(i == 0 ? "" : ",").append("{\"k0\":").append(i).append(",\"doc_count\":1}");
                }
                if (keyless.get() && keyed < limit) {
                    rows.append(keyed == 0 ? "" : ",").append("{\"k0\":null,\"doc_count\":7}");
                }
                yield string(rows.append("]").toString());
            }
            default -> null;
        }));
        String read = "SELECT * FROM (SELECT g) t ORDER BY (k0 IS NULL), k0 LIMIT 4";
        String count = "SELECT COUNT(*) AS n FROM (SELECT g) t WHERE k0 IS NOT NULL";
        try {
            groups.set(3);
            assertEquals(3, InfinoAggregationProcessor.boundedByMaxBuckets("SELECT g", List.of("k0"), 3).size());
            assertEquals(List.of(read), statements);
            // Under the limit, a group missing its key is dropped from the one read.
            groups.set(2);
            keyless.set(true);
            statements.clear();
            List<Map<String, Object>> rows = InfinoAggregationProcessor.boundedByMaxBuckets("SELECT g", List.of("k0"), 3);
            assertEquals(2, rows.size());
            assertTrue(rows.stream().allMatch(row -> row.get("k0") != null));
            assertEquals(List.of(read), statements);
            // At the limit with it: the read is full, its last group has no key, so every bucket is in it.
            groups.set(3);
            statements.clear();
            rows = InfinoAggregationProcessor.boundedByMaxBuckets("SELECT g", List.of("k0"), 3);
            assertEquals(3, rows.size());
            assertTrue(rows.stream().allMatch(row -> row.get("k0") != null));
            assertEquals(List.of(read), statements);
            // One past it: every group read has its key, so the buckets pass the limit.
            groups.set(4);
            statements.clear();
            MultiBucketConsumerService.TooManyBucketsException e = expectThrows(
                MultiBucketConsumerService.TooManyBucketsException.class,
                () -> InfinoAggregationProcessor.boundedByMaxBuckets("SELECT g", List.of("k0"), 3)
            );
            assertEquals(
                "Trying to create too many buckets. Must be less than or equal to: [3] but was [4]. "
                    + "This limit can be set by changing the [search.max_buckets] cluster level setting.",
                e.getMessage()
            );
            assertEquals(List.of(read, count), statements);
            keyless.set(false);
            groups.set(50_000_000);
            statements.clear();
            e = expectThrows(
                MultiBucketConsumerService.TooManyBucketsException.class,
                () -> InfinoAggregationProcessor.boundedByMaxBuckets("SELECT g", List.of("k0"), 3)
            );
            assertEquals(
                "Trying to create too many buckets. Must be less than or equal to: [3] but was [50000000]. "
                    + "This limit can be set by changing the [search.max_buckets] cluster level setting.",
                e.getMessage()
            );
            assertEquals(3, e.getMaxBuckets());
            assertEquals(List.of(read, count), statements);
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * The same rule over the real engine: groups missing a key sort after
     * every bucket, for one key and under a parent, where a group missing
     * only the second key, (0, NULL), would sort before (1, 0) by the keys
     * alone. With exactly the limit of buckets and such groups, the buckets
     * are served; with one more, stock's error names them all.
     */
    public void testGroupsMissingAKeySortLastOverTheEngine() {
        String table = "max_buckets_nulls";
        InfinoNative.useLib(null);
        InfinoNative.readWindow(TimeValue.ZERO);
        try {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, "{\"properties\":{\"a\":{\"type\":\"long\"},\"b\":{\"type\":\"long\"}}}");
            // Groups of (a, b): (0, 0), (0, NULL), (1, 0), (2, 0), (NULL, NULL).
            String[] sources = { "{\"a\":0,\"b\":0}", "{\"a\":0}", "{\"a\":1,\"b\":0}", "{\"a\":2,\"b\":0}", "{}" };
            String[] ids = { "1", "2", "3", "4", "5" };
            assertEquals(ids.length, InfinoNative.indexBatch(table, ids, sources, ids.length).ok());
            String from = InfinoQueryTranslator.quoteIdent(table);
            String one = "SELECT \"a\" AS k0, COUNT(*) AS doc_count FROM " + from + " GROUP BY \"a\"";
            String two = "SELECT \"a\" AS k0, \"b\" AS k1, COUNT(*) AS doc_count FROM " + from + " GROUP BY \"a\", \"b\"";
            // One key: three buckets and a group missing it.
            assertEquals(List.of(0L, 1L, 2L), keys(InfinoAggregationProcessor.boundedByMaxBuckets(one, List.of("k0"), 3), "k0"));
            assertEquals(
                "Trying to create too many buckets. Must be less than or equal to: [2] but was [3]. "
                    + "This limit can be set by changing the [search.max_buckets] cluster level setting.",
                expectThrows(
                    MultiBucketConsumerService.TooManyBucketsException.class,
                    () -> InfinoAggregationProcessor.boundedByMaxBuckets(one, List.of("k0"), 2)
                ).getMessage()
            );
            // Two keys: three buckets and two groups missing one.
            List<Map<String, Object>> rows = InfinoAggregationProcessor.boundedByMaxBuckets(two, List.of("k0", "k1"), 3);
            assertEquals(List.of(0L, 1L, 2L), keys(rows, "k0"));
            assertEquals(List.of(0L, 0L, 0L), keys(rows, "k1"));
            assertEquals(
                "Trying to create too many buckets. Must be less than or equal to: [2] but was [3]. "
                    + "This limit can be set by changing the [search.max_buckets] cluster level setting.",
                expectThrows(
                    MultiBucketConsumerService.TooManyBucketsException.class,
                    () -> InfinoAggregationProcessor.boundedByMaxBuckets(two, List.of("k0", "k1"), 2)
                ).getMessage()
            );
        } finally {
            InfinoNative.dropTable(table);
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
        }
    }

    /** Each row's {@code alias}, as a long. */
    private static List<Long> keys(List<Map<String, Object>> rows, String alias) {
        List<Long> keys = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            keys.add(((Number) row.get(alias)).longValue());
        }
        return keys;
    }

    private static Pointer string(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Memory m = new Memory(bytes.length + 1);
        m.write(0, bytes, 0, bytes.length);
        m.setByte(bytes.length, (byte) 0);
        return m;
    }

    /** As stock, extended bounds reaching outside the hard bounds are refused. */
    public void testExtendedBoundsOutsideHardBoundsAreRefused() {
        HistogramAggregationBuilder h = new HistogramAggregationBuilder("h").field("n")
            .interval(5)
            .hardBounds(new DoubleBounds(0.0, 10.0))
            .extendedBounds(new DoubleBounds(-5.0, 10.0));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> histogram(h));
        assertEquals("Extended bounds have to be inside hard bounds, hard bounds: [0.0--10.0], extended bounds: [-5.0--10.0]", e.getMessage());
        // Inside them is served.
        histogram(h.extendedBounds(new DoubleBounds(0.0, 5.0)));
    }

    /** Stock keys a composite histogram source on a date by the date's text, which is not built here: still refused. */
    public void testACompositeHistogramSourceOnADateIsStillRefused() {
        List<CompositeValuesSourceBuilder<?>> sources = List.of(new HistogramValuesSourceBuilder("h").field("ts").interval(MINUTE));
        CompositeAggregationBuilder c = new CompositeAggregationBuilder("c", sources);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoAggregationProcessor.Composite.of(c, columns(), "t", Leaves.NONE, null, 0L)
        );
        assertTrue(e.getMessage(), e.getMessage().contains("needs a numeric value, [ts] is date"));
    }

    /**
     * A date histogram counted bucket by bucket goes to the hosted service as
     * one statement, one AND per bucket, which the service refuses past
     * {@link InfinoNative#MAX_CONNECTIVES}: there, a histogram of more
     * buckets is grouped even when dense enough to count, and one of exactly
     * that many is still counted. Over the node's own storage the same dense
     * histogram is counted. The bridge is the real one; the stub refuses
     * what the service refuses, and answers the one count of the whole span
     * as a table dense enough to count every bucket would.
     */
    public void testADenseHistogramPastTheConnectiveLimitIsGroupedOnTheHostedService() {
        String table = "dense_histogram_hosted";
        int limit = InfinoNative.MAX_CONNECTIVES;
        // The intervals of each call that counted more than one, in order.
        List<Integer> counted = Collections.synchronizedList(new ArrayList<>());
        Set<Pointer> ours = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));
        InfinoNative.useLib(null);
        InfinoLib real = InfinoNative.lib();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> {
            if (m.getName().equals("infino_count_intervals")) {
                int intervals = ((String) a[3]).split("\\],\\[", -1).length;
                Pointer answer = null;
                if (intervals == 1) {
                    answer = string("[" + (1L << 40) + "]");
                } else {
                    counted.add(intervals);
                    if (InfinoNative.hosted() && intervals > limit) {
                        answer = string("{\"error\":\"query has more than " + limit + " AND/OR connectives\"}");
                    }
                }
                if (answer != null) {
                    ours.add(answer);
                    return answer;
                }
            }
            if (m.getName().equals("infino_free_string") && ours.remove((Pointer) a[0])) {
                return null;
            }
            try {
                return m.invoke(real, a);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }));
        InfinoNative.readWindow(TimeValue.ZERO);
        // A date histogram's result is built through the wire format, which needs the registry.
        NamedWriteableRegistry registry = InfinoServices.namedWriteableRegistry();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        try {
            // Over the node's own storage, one past the limit is counted.
            minutes(table, 0, limit + 1);
            List<String> node = minuteHistogram(table);
            assertEquals(limit + 1, node.size());
            assertEquals(List.of(limit + 1), counted);

            InfinoNative.configure(new InfinoNative.Target("memory://", null, true, "a fake of the hosted service"));
            // On the hosted service, exactly the limit is still counted.
            minutes(table, 0, limit);
            counted.clear();
            assertEquals(node.subList(0, limit), minuteHistogram(table));
            assertEquals(List.of(limit), counted);
            // One past it is grouped, with the same buckets.
            minutes(table, limit, limit + 1);
            counted.clear();
            assertEquals(node, minuteHistogram(table));
            assertEquals(List.of(), counted);
        } finally {
            InfinoNative.dropTable(table);
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
            InfinoServices.namedWriteableRegistry(registry);
        }
    }

    /**
     * When the engine leaves a filtered histogram's buckets to predicates
     * (it counts no interval of the column), each bucket is written as its
     * interval under the request's range: about three connectives, not one.
     * On the hosted service the histogram is counted only while all of them
     * fit in one statement, and grouped past that, with the same buckets.
     * The bridge is the real one; the stub counts no interval and refuses
     * counts the way the service does.
     */
    public void testFilteredBucketPredicatesPastTheConnectiveLimitAreGroupedOnTheHostedService() {
        String table = "filtered_histogram_hosted";
        int limit = InfinoNative.MAX_CONNECTIVES;
        // The predicates of each count_where call of more than one, in order.
        List<List<Object>> counted = Collections.synchronizedList(new ArrayList<>());
        Set<Pointer> ours = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));
        InfinoNative.useLib(null);
        InfinoLib real = InfinoNative.lib();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (p, m, a) -> {
            Pointer answer = null;
            if (m.getName().equals("infino_count_intervals")) {
                answer = string("null");
            } else if (m.getName().equals("infino_count_where")) {
                List<Object> predicates = parseList((String) a[2]);
                if (predicates.size() > 1) {
                    counted.add(predicates);
                }
                int connectives = predicates.stream().mapToInt(x -> InfinoAggregationProcessor.connectives((String) x)).sum();
                if (InfinoNative.hosted() && connectives > limit) {
                    answer = string("{\"error\":\"query has more than " + limit + " AND/OR connectives\"}");
                }
            }
            if (answer != null) {
                ours.add(answer);
                return answer;
            }
            if (m.getName().equals("infino_free_string") && ours.remove((Pointer) a[0])) {
                return null;
            }
            try {
                return m.invoke(real, a);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }));
        InfinoNative.readWindow(TimeValue.ZERO);
        NamedWriteableRegistry registry = InfinoServices.namedWriteableRegistry();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        try {
            // Over the node's own storage: each bucket's predicate is its
            // interval (one AND) under the range (one more inside, one joining).
            int most = limit / 3;
            minutes(table, 0, most + 1);
            List<String> node = minuteHistogram(table, most + 1);
            assertEquals(most + 1, node.size());
            assertEquals(1, counted.size());
            assertEquals(most + 1, counted.get(0).size());
            assertEquals(3, InfinoAggregationProcessor.connectives((String) counted.get(0).get(0)));

            InfinoNative.configure(new InfinoNative.Target("memory://", null, true, "a fake of the hosted service"));
            minutes(table, 0, most + 1);
            // On the hosted service, predicates that fit in one statement are counted.
            counted.clear();
            assertEquals(node.subList(0, most), minuteHistogram(table, most));
            assertEquals(1, counted.size());
            assertEquals(most, counted.get(0).size());
            // One more bucket is past the limit: grouped, with the same buckets.
            counted.clear();
            assertEquals(node, minuteHistogram(table, most + 1));
            assertEquals(List.of(), counted);
        } finally {
            InfinoNative.dropTable(table);
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
            InfinoServices.namedWriteableRegistry(registry);
        }
    }

    /**
     * An HDR percentiles' values are read only over the rows in a bucket,
     * also past the number of buckets whose keys are named in the statement:
     * a script stock never runs on a document with no date, which here
     * divides by its zero, is not run on it either.
     */
    public void testPercentilesOverManyBucketsSkipTheRowsWithNoDate() {
        String table = "hdr_many_buckets";
        int buckets = 1_001;
        InfinoNative.useLib(null);
        InfinoNative.readWindow(TimeValue.ZERO);
        NamedWriteableRegistry registry = InfinoServices.namedWriteableRegistry();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        try {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, "{\"properties\":{\"ts\":{\"type\":\"date\"},\"p\":{\"type\":\"long\"}}}");
            String[] ids = new String[buckets + 1];
            String[] sources = new String[ids.length];
            for (int i = 0; i < buckets; i++) {
                ids[i] = Integer.toString(i);
                sources[i] = "{\"ts\":" + (WHOLE_MINUTE + i * (long) MINUTE) + ",\"p\":2}";
            }
            ids[buckets] = "no-date";
            sources[buckets] = "{\"p\":0}";
            assertEquals(ids.length, InfinoNative.indexBatch(table, ids, sources, ids.length).ok());
            DateHistogramAggregationBuilder agg = AggregationBuilders.dateHistogram("h")
                .field("ts")
                .fixedInterval(DateHistogramInterval.MINUTE)
                .subAggregation(
                    AggregationBuilders.percentiles("q").script(new Script("10 / doc['p'].value")).percentiles(50).method(PercentilesMethod.HDR)
                );
            SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(agg);
            InfinoSearch.Plan plan = InfinoSearch.plan(table, source, System.currentTimeMillis());
            InfinoAggregationProcessor.Counted answer = new InfinoAggregationProcessor(new Index(table, "_na_")).evaluate(List.of(agg), plan, null);
            List<? extends Histogram.Bucket> got = ((Histogram) answer.aggregations().get("h")).getBuckets();
            assertEquals(buckets, got.size());
            for (Histogram.Bucket b : got) {
                assertEquals(1, b.getDocCount());
                assertEquals(5.0, ((Percentiles) b.getAggregations().get("q")).percentile(50), 0.01);
            }
        } finally {
            InfinoNative.dropTable(table);
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
            InfinoServices.namedWriteableRegistry(registry);
        }
    }

    /** {@code json}, an array, as a list. */
    private static List<Object> parseList(String json) {
        try (
            XContentParser parser = JsonXContent.jsonXContent.createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, json)
        ) {
            return parser.list();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** One document a minute, at minutes {@code from} to {@code until} (exclusive) past a whole minute; a new table at 0. */
    private static void minutes(String table, int from, int until) {
        if (from == 0) {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, "{\"properties\":{\"ts\":{\"type\":\"date\"}}}");
        }
        String[] ids = new String[until - from];
        String[] sources = new String[ids.length];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = Integer.toString(from + i);
            sources[i] = "{\"ts\":" + (WHOLE_MINUTE + (from + i) * (long) MINUTE) + "}";
        }
        assertEquals(ids.length, InfinoNative.indexBatch(table, ids, sources, ids.length).ok());
    }

    /** A one-minute date histogram over every document of {@code table}: each bucket's key and count. */
    private static List<String> minuteHistogram(String table) {
        return histogram(table, new SearchSourceBuilder());
    }

    /** A one-minute date histogram over the first {@code minutes} minutes of {@code table}, a range on the date. */
    private static List<String> minuteHistogram(String table, int minutes) {
        RangeQueryBuilder range = QueryBuilders.rangeQuery("ts")
            .gte(Instant.ofEpochMilli(WHOLE_MINUTE).toString())
            .lt(Instant.ofEpochMilli(WHOLE_MINUTE + minutes * (long) MINUTE).toString());
        return histogram(table, new SearchSourceBuilder().query(range));
    }

    /** A one-minute date histogram under {@code source}'s query: each bucket's key and count. */
    private static List<String> histogram(String table, SearchSourceBuilder source) {
        DateHistogramAggregationBuilder agg = AggregationBuilders.dateHistogram("h").field("ts").fixedInterval(DateHistogramInterval.MINUTE);
        source.size(0).aggregation(agg);
        InfinoSearch.Plan plan = InfinoSearch.plan(table, source, System.currentTimeMillis());
        InfinoAggregationProcessor.Counted answer = new InfinoAggregationProcessor(new Index(table, "_na_")).evaluate(List.of(agg), plan, null);
        List<String> buckets = new ArrayList<>();
        for (Histogram.Bucket b : ((Histogram) answer.aggregations().get("h")).getBuckets()) {
            buckets.add(b.getKeyAsString() + "=" + b.getDocCount());
        }
        return buckets;
    }
}

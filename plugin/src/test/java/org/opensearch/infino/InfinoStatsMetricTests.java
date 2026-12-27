/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.script.Script;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.Aggregation;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.bucket.MultiBucketsAggregation;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregation;
import org.opensearch.search.aggregations.bucket.composite.HistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.filter.Filter;
import org.opensearch.search.aggregations.bucket.histogram.Histogram;
import org.opensearch.search.aggregations.bucket.missing.Missing;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.metrics.Avg;
import org.opensearch.search.aggregations.metrics.Cardinality;
import org.opensearch.search.aggregations.metrics.InternalTDigestPercentileRanks;
import org.opensearch.search.aggregations.metrics.Max;
import org.opensearch.search.aggregations.metrics.Min;
import org.opensearch.search.aggregations.metrics.PercentileRanks;
import org.opensearch.search.aggregations.metrics.PercentilesConfig;
import org.opensearch.search.aggregations.metrics.Stats;
import org.opensearch.search.aggregations.metrics.Sum;
import org.opensearch.search.aggregations.metrics.TDigestState;
import org.opensearch.search.aggregations.metrics.ValueCount;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator;
import org.opensearch.search.aggregations.support.ValueType;
import org.opensearch.search.aggregations.support.ValuesSourceAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * The {@code stats} metric read through the engine: its count, least,
 * greatest, sum and average are what the value_count, min, max, sum and avg
 * metrics read over the same values, at the top and under a bucket, over a
 * field some documents give several values, with a missing value or a
 * script, ordering a terms level by one of its values, and over several
 * indices read as one. A bucket with no values is stock's empty stats: a
 * count and sum of 0 and bounds that render as null.
 */
public class InfinoStatsMetricTests extends OpenSearchTestCase {

    private static final String TABLE = "stats_metric";
    /** A second table of the same mapping, read with {@link #TABLE} as one. */
    private static final String OTHER = "stats_metric_other";
    /** g a keyword to group by, l a long and d a double to read, h a long to histogram, t a date, n a long some documents give several values. */
    private static final String MAPPING = "{\"properties\":{\"year\":{\"type\":\"date\",\"format\":\"yyyy||epoch_millis\"},\"g\":{\"type\":\"keyword\"},\"l\":{\"type\":\"long\"},\"d\":{\"type\":\"double\"},"
        + "\"h\":{\"type\":\"long\"},\"t\":{\"type\":\"date\"},\"n\":{\"type\":\"long\"}}}";
    /** Documents the random comparison writes, at most. */
    private static final int MAX_DOCS = 60;
    /** The bound on each side of zero of the random longs. */
    private static final long LONG_BOUND = 1_000_000L;
    /**
     * How far two sums of the same doubles may differ: the engine may add
     * them in another order in each statement. Far above the rounding
     * error of adding {@link #MAX_DOCS} values below {@link #LONG_BOUND} in
     * any order.
     */
    private static final double DOUBLE_SUM_DELTA = 1e-3;
    /** One random document in this many gives no value, so a bucket counts fewer values than documents. */
    private static final int ONE_IN_WITHOUT = 5;
    /** The histogram's interval: the documents fall in its first and third buckets, the second empty between them. */
    private static final double INTERVAL = 10;
    /** What a stats over no value renders as, as stock's does. */
    private static final String EMPTY_STATS_JSON = "\"s\":{\"count\":0,\"min\":null,\"max\":null,\"avg\":null,\"sum\":0.0}";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        // A filter's and a date histogram's results are read back through the plugin's registry, as on a node.
        List<NamedWriteableRegistry.Entry> read = new ArrayList<>(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables());
        read.add(new NamedWriteableRegistry.Entry(InternalAggregation.class, InfinoPercentileRanks.NAME, InfinoPercentileRanks::new));
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(read));
        for (String t : List.of(TABLE, OTHER)) {
            InfinoNative.dropTable(t);
            InfinoNative.ensureTable(t, MAPPING);
        }
    }

    @Override
    public void tearDown() throws Exception {
        try {
            InfinoNative.dropTable(TABLE);
            InfinoNative.dropTable(OTHER);
        } finally {
            super.tearDown();
        }
    }

    private static void index(String table, List<String> sources) {
        String[] ids = new String[sources.size()];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = Integer.toString(i);
        }
        assertEquals(ids.length, InfinoNative.indexBatch(table, ids, sources.toArray(new String[0]), ids.length).ok());
    }

    private static InternalAggregation run(AggregationBuilder agg) {
        return run(agg, null);
    }

    /** {@code agg} over {@link #TABLE}'s documents that match {@code query} (null: every one), as one shard answers it. */
    private static InternalAggregation run(AggregationBuilder agg, QueryBuilder query) {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(agg);
        if (query != null) {
            source.query(query);
        }
        InfinoSearch.Plan plan = InfinoSearch.plan(TABLE, source, System.currentTimeMillis());
        return new InfinoAggregationProcessor(new Index(TABLE, "_na_")).evaluate(List.of(agg), plan, null).aggregations().get(agg.getName());
    }

    /** A date prints in its field's format or the request's, in the request's zone; a number only in the request's. */
    public void testAValuePrintsInItsFormat() {
        index(TABLE, List.of("{\"t\":1700000000810,\"l\":7,\"n\":[1,3]}", "{\"t\":1700000600000,\"l\":8,\"year\":1700000600000}"));
        index(OTHER, List.of("{\"t\":1690000000000,\"l\":2}"));
        ZoneId tokyo = ZoneId.of("Asia/Tokyo");
        PercentilesConfig hdr = new PercentilesConfig.Hdr();
        Map<ValuesSourceAggregationBuilder<?>, String> cases = new LinkedHashMap<>();
        cases.put(AggregationBuilders.min("m").field("t"), "\"value_as_string\":\"2023-07-22T04:26:40.000Z\"");
        cases.put(AggregationBuilders.max("m").field("t"), "\"value_as_string\":\"2023-11-14T22:23:20.000Z\"");
        cases.put(AggregationBuilders.max("m").field("t").format("yyyy-MM-dd HH:mm").timeZone(tokyo), "\"value_as_string\":\"2023-11-15 07:23\"");
        Script same = new Script("doc['t'].value.toInstant().toEpochMilli()");
        cases.put(AggregationBuilders.max("m").field("t").script(same), "\"value_as_string\":\"2023-11-14T22:23:20.000Z\"");
        cases.put(AggregationBuilders.max("m").field("t").script(same).format("yyyy-MM-dd"), "\"value_as_string\":\"2023-11-14\"");
        cases.put(AggregationBuilders.max("m").field("year").script(new Script("_value")), "\"value_as_string\":\"2023\"");
        Script number = new Script("doc['l'].value");
        cases.put(AggregationBuilders.max("m").script(number).userValueTypeHint(ValueType.DATE), "\"value_as_string\":\"1970-01-01T00:00:00.008Z\"");
        cases.put(AggregationBuilders.stats("m").script(number).userValueTypeHint(ValueType.DATE).format("yyyy-MM"), "\"max_as_string\":\"1970-01\"");
        cases.put(AggregationBuilders.max("m").script(number).userValueTypeHint(ValueType.LONG).format("0.0"), "\"value_as_string\":\"8.0\"");
        cases.put(AggregationBuilders.max("m").script(number).userValueTypeHint(ValueType.BOOLEAN).format("0.0"), "\"value_as_string\":\"true\"");
        cases.put(AggregationBuilders.max("m").field("nope").missing("2001-02-03").userValueTypeHint(ValueType.DATE), "\"value_as_string\":\"2001-02-03T00:00:00.000Z\"");
        cases.put(AggregationBuilders.max("m").field("nope").missing(1).userValueTypeHint(ValueType.BOOLEAN), "\"value_as_string\":\"true\"");
        cases.put(AggregationBuilders.range("m").field("nope").missing("5").userValueTypeHint(ValueType.DATE).addUnboundedFrom(4), "\"doc_count\":3");
        cases.put(AggregationBuilders.percentiles("m").field("t").percentiles(100).format("yyyy-MM"), "\"100.0_as_string\":\"2023-11\"");
        cases.put(AggregationBuilders.percentiles("m").field("t").percentiles(100).percentilesConfig(hdr).format("yyyy-MM"), "\"100.0_as_string\":\"2023-11\"");
        cases.put(AggregationBuilders.sum("m").field("l").format("0.00"), "\"value_as_string\":\"17.00\"");
        cases.put(AggregationBuilders.avg("m").field("n").format("0.0"), "\"value_as_string\":\"2.0\"");
        cases.put(AggregationBuilders.stats("m").field("l").format("#.0"), "\"max_as_string\":\"8.0\"");
        cases.put(AggregationBuilders.percentileRanks("m", new double[] { 8 }).field("l").format("0.0"), "\"8.0_as_string\":\"");
        cases.forEach((metric, text) -> {
            String shown = search(new SearchSourceBuilder().size(0).aggregation(metric), TABLE, OTHER).response().toString();
            assertTrue(metric + " gives " + shown, shown.contains(text));
        });
        // Without a format a number has no text, nor has a date where no document gives one.
        for (SearchSourceBuilder none : List.of(
            new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.max("m").field("l")),
            new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("l", 99)).aggregation(AggregationBuilders.max("m").field("t"))
        )) {
            String shown = search(none, TABLE, OTHER).response().toString();
            assertFalse(shown, shown.contains("as_string"));
        }
    }

    /** A key that is a date prints in its field's format or the request's, one that is a number only in the request's, as do a range's ends. */
    public void testAKeyPrintsInItsFormat() {
        index(TABLE, List.of("{\"t\":1700000000810,\"l\":7,\"d\":1.5}", "{\"t\":1700000600000,\"l\":8,\"d\":2.25,\"year\":978307200000}"));
        index(OTHER, List.of("{\"t\":1690000000000,\"l\":2}"));
        Script number = new Script("doc['l'].value");
        Map<AggregationBuilder, String> cases = new LinkedHashMap<>();
        cases.put(AggregationBuilders.terms("m").field("t"), "\"key\":1690000000000,\"key_as_string\":\"2023-07-22T04:26:40.000Z\"");
        cases.put(AggregationBuilders.terms("m").field("t").format("yyyy-MM"), "\"key\":1700000000810,\"key_as_string\":\"2023-11\"");
        cases.put(AggregationBuilders.terms("m").field("year"), "\"key\":978307200000,\"key_as_string\":\"2001\"");
        cases.put(AggregationBuilders.terms("m").field("l").format("0.0"), "\"key\":7,\"key_as_string\":\"7.0\"");
        cases.put(AggregationBuilders.terms("m").field("d").format("0.00"), "\"key\":1.5,\"key_as_string\":\"1.50\"");
        cases.put(AggregationBuilders.terms("m").script(number).userValueTypeHint(ValueType.LONG).format("0.0"), "\"key\":7,\"key_as_string\":\"7.0\"");
        cases.put(AggregationBuilders.terms("m").script(number).userValueTypeHint(ValueType.DATE), "\"key\":7,\"key_as_string\":\"1970-01-01T00:00:00.007Z\"");
        cases.put(AggregationBuilders.significantTerms("m").field("t").minDocCount(1), "\"key\":1700000600000,\"key_as_string\":\"2023-11-14T22:23:20.000Z\"");
        cases.put(AggregationBuilders.significantTerms("m").field("l").minDocCount(1).format("0.0"), "\"key\":8,\"key_as_string\":\"8.0\"");
        cases.put(AggregationBuilders.range("m").field("l").format("0.0").addUnboundedTo(8).addUnboundedFrom(8), "\"key\":\"*-8.0\",\"to\":8.0,\"to_as_string\":\"8.0\"");
        cases.put(AggregationBuilders.range("m").script(number).userValueTypeHint(ValueType.DATE).format("yyyy").addUnboundedTo(8), "\"key\":\"*-1970\",\"to\":8.0,\"to_as_string\":\"1970\"");
        cases.forEach((level, text) -> {
            String shown = search(new SearchSourceBuilder().size(0).query(QueryBuilders.rangeQuery("l").gte(level.getType().equals("significant_terms") ? 8 : 0)).aggregation(level), TABLE, OTHER)
                .response()
                .toString();
            assertTrue(level + " gives " + shown, shown.contains(text));
        });
        assertEquals("7.0", ((Terms) run(AggregationBuilders.terms("m").field("l").format("0.0"))).getBuckets().get(0).getKeyAsString());
        for (AggregationBuilder plain : List.of(AggregationBuilders.terms("m").field("l"), AggregationBuilders.terms("m").script(number).format("0.0"), AggregationBuilders.terms("m").script(number).userValueTypeHint(ValueType.STRING).format("0.0"))) {
            String shown = search(new SearchSourceBuilder().size(0).aggregation(plain), TABLE, OTHER).response().toString();
            assertFalse(shown, shown.contains("as_string"));
        }
    }

    /** The whole search over {@code tables}, each an index of its own, reduced and rendered as the response stock sends. */
    private static InfinoSearch.Searched search(SearchSourceBuilder source, String... tables) {
        List<Index> indices = new ArrayList<>();
        Map<Index, String> tableOf = new HashMap<>();
        for (String t : tables) {
            Index index = new Index(t + "_index", "_na_");
            indices.add(index);
            tableOf.put(index, t);
        }
        return InfinoSearch.search(indices, tableOf::get, index -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime());
    }

    private static void assertEmpty(Stats s) {
        assertEquals(0, s.getCount());
        assertEquals(0.0, s.getSum(), 0.0);
        assertEquals(Double.POSITIVE_INFINITY, s.getMin(), 0.0);
        assertEquals(Double.NEGATIVE_INFINITY, s.getMax(), 0.0);
        assertTrue(Double.isNaN(s.getAvg()));
    }

    private static void assertStats(Stats s, long count, double min, double max, double sum) {
        assertEquals(count, s.getCount());
        assertEquals(min, s.getMin(), 0.0);
        assertEquals(max, s.getMax(), 0.0);
        assertEquals(sum, s.getSum(), 0.0);
        assertEquals(sum / count, s.getAvg(), 0.0);
    }

    /**
     * Random longs, some documents giving none: the stats are the values'
     * count, bounds, sum and average, and each is what the metric of its
     * own reads, exactly. Over doubles the sum is the sum metric's.
     */
    public void testAtTheTopAsTheOtherMetricsReadThem() {
        int docs = randomIntBetween(1, MAX_DOCS);
        List<String> sources = new ArrayList<>();
        long count = 0;
        long sum = 0;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (int i = 0; i < docs; i++) {
            if (randomIntBetween(1, ONE_IN_WITHOUT) == 1) {
                sources.add("{\"g\":\"a\"}");
                continue;
            }
            long l = randomLongBetween(-LONG_BOUND, LONG_BOUND);
            double d = randomDoubleBetween(-LONG_BOUND, LONG_BOUND, true);
            sources.add("{\"g\":\"a\",\"l\":" + l + ",\"d\":" + d + "}");
            count++;
            sum += l;
            min = Math.min(min, l);
            max = Math.max(max, l);
        }
        index(TABLE, sources);
        Stats s = (Stats) run(AggregationBuilders.stats("s").field("l"));
        if (count == 0) {
            assertEmpty(s);
        } else {
            assertStats(s, count, min, max, sum);
        }
        assertEquals(((ValueCount) run(AggregationBuilders.count("s").field("l"))).getValue(), s.getCount());
        assertEquals(((Sum) run(AggregationBuilders.sum("s").field("l"))).getValue(), s.getSum(), 0.0);
        assertEquals(((Min) run(AggregationBuilders.min("s").field("l"))).getValue(), s.getMin(), 0.0);
        assertEquals(((Max) run(AggregationBuilders.max("s").field("l"))).getValue(), s.getMax(), 0.0);
        assertEquals(((Avg) run(AggregationBuilders.avg("s").field("l"))).getValue(), s.getAvg(), 0.0);
        Stats overDoubles = (Stats) run(AggregationBuilders.stats("s").field("d"));
        assertEquals(count, overDoubles.getCount());
        assertEquals(((Sum) run(AggregationBuilders.sum("s").field("d"))).getValue(), overDoubles.getSum(), DOUBLE_SUM_DELTA);
        assertEquals(((Min) run(AggregationBuilders.min("s").field("d"))).getValue(), overDoubles.getMin(), 0.0);
        assertEquals(((Max) run(AggregationBuilders.max("s").field("d"))).getValue(), overDoubles.getMax(), 0.0);
    }

    /**
     * Under terms, each bucket's own stats; a bucket whose documents give no
     * value, a field no document gives and a field the index does not map
     * are stock's empty stats.
     */
    public void testABucketWithNoValuesIsStocksEmptyStats() {
        index(TABLE, List.of("{\"g\":\"a\",\"l\":3}", "{\"g\":\"a\",\"l\":7}", "{\"g\":\"b\"}"));
        Terms t = (Terms) run(AggregationBuilders.terms("t").field("g").subAggregation(AggregationBuilders.stats("s").field("l")));
        assertStats(t.getBucketByKey("a").getAggregations().get("s"), 2, 3, 7, 10);
        assertEquals(1, t.getBucketByKey("b").getDocCount());
        assertEmpty(t.getBucketByKey("b").getAggregations().get("s"));
        assertEmpty((Stats) run(AggregationBuilders.stats("s").field("d")));
        assertEmpty((Stats) run(AggregationBuilders.stats("s").field("unmapped")));
        assertEmpty((Stats) run(AggregationBuilders.stats("s").field("l"), QueryBuilders.termQuery("g", "none")));
    }

    /**
     * The whole search, reduced: a histogram's empty bucket between two
     * others carries an empty stats, and a search that matches nothing
     * renders its stats as stock does, the bounds and average null.
     */
    public void testEmptyStatsRenderAsStocks() {
        index(TABLE, List.of("{\"h\":0,\"l\":3}", "{\"h\":1,\"l\":7}", "{\"h\":20,\"l\":1}"));
        SearchSourceBuilder histogram = new SearchSourceBuilder().size(0)
            .aggregation(AggregationBuilders.histogram("h").field("h").interval(INTERVAL).subAggregation(AggregationBuilders.stats("s").field("l")));
        Histogram h = search(histogram, TABLE).response().getAggregations().get("h");
        List<? extends Histogram.Bucket> buckets = h.getBuckets();
        assertEquals(3, buckets.size());
        assertStats(buckets.get(0).getAggregations().get("s"), 2, 3, 7, 10);
        assertEquals(0, buckets.get(1).getDocCount());
        assertEmpty(buckets.get(1).getAggregations().get("s"));
        assertStats(buckets.get(2).getAggregations().get("s"), 1, 1, 1, 1);
        SearchSourceBuilder none = new SearchSourceBuilder().size(0)
            .query(QueryBuilders.termQuery("g", "none"))
            .aggregation(AggregationBuilders.stats("s").field("l"));
        String rendered = search(none, TABLE).response().toString();
        assertTrue(rendered, rendered.contains(EMPTY_STATS_JSON));
    }

    /** Over a field some documents give several values, every value counts, a repeated one each time, as stock's doc values keep it. */
    public void testSeveralValuesPerDocumentEachCount() {
        index(TABLE, List.of("{\"g\":\"a\",\"n\":[1,9]}", "{\"g\":\"a\",\"n\":3}", "{\"g\":\"b\",\"n\":[4,4]}", "{\"g\":\"b\"}"));
        assertStats((Stats) run(AggregationBuilders.stats("s").field("n")), 5, 1, 9, 21);
        Terms t = (Terms) run(AggregationBuilders.terms("t").field("g").subAggregation(AggregationBuilders.stats("s").field("n")));
        assertStats(t.getBucketByKey("a").getAggregations().get("s"), 3, 1, 9, 13);
        assertStats(t.getBucketByKey("b").getAggregations().get("s"), 2, 4, 4, 8);
    }

    /** A script beside a field runs once for each value of the field: never on a document without one, and where it has several only for what reads a repeated value as one. */
    public void testAScriptBesideAFieldNeedsItsValue() {
        index(TABLE, List.of("{\"l\":7,\"g\":\"a\"}", "{\"l\":8,\"g\":\"a\"}", "{\"l\":9}", "{\"n\":[1,2],\"l\":4}"));
        Script other = new Script("doc['l'].value");
        assertStats((Stats) run(AggregationBuilders.stats("s").field("g").script(other)), 2, 7, 8, 15);
        assertStats((Stats) run(AggregationBuilders.stats("s").field("g").script(other).missing(5)), 4, 5, 8, 25);
        Terms t = (Terms) run(AggregationBuilders.terms("t").field("g").script(other));
        assertEquals(List.of("7", "8"), t.getBuckets().stream().map(Terms.Bucket::getKeyAsString).sorted().toList());
        CompositeAggregation c = (CompositeAggregation) run(AggregationBuilders.composite("c", List.of(new TermsValuesSourceBuilder("k").field("g").script(other).missingBucket(true))));
        assertEquals("{null=2, 7=1, 8=1}", c.getBuckets().stream().collect(Collectors.toMap(b -> String.valueOf(b.getKey().get("k")), b -> b.getDocCount(), (x, y) -> x, LinkedHashMap::new)).toString());
        for (AggregationBuilder several : List.of(
            AggregationBuilders.sum("s").field("n").script(other),
            AggregationBuilders.max("s").field("n").script(new Script("_value + 1")),
            AggregationBuilders.composite("s", List.of(new HistogramValuesSourceBuilder("k").field("n").script(other).interval(1)))
        )) {
            InfinoAggregationProcessor.Unsupported e = expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> run(several));
            assertTrue(e.getMessage(), e.getMessage().contains("with a script beside [n]"));
        }
        // Two documents have the field, one of them several times.
        index(TABLE, List.of("{\"n\":3,\"l\":6}"));
        assertEquals(6, ((Max) run(AggregationBuilders.max("m").field("n").script(other))).getValue(), 0);
        assertEquals(4, ((Min) run(AggregationBuilders.min("m").field("n").script(other))).getValue(), 0);
        assertEquals(2, ((Cardinality) run(AggregationBuilders.cardinality("m").field("n").script(other))).getValue());
        for (AggregationBuilder once : List.of(
            AggregationBuilders.terms("b").field("n").script(other),
            AggregationBuilders.histogram("b").field("n").script(other).interval(2).minDocCount(1),
            AggregationBuilders.range("b").field("n").script(other).addRange(4, 5).addRange(6, 7)
        )) {
            assertEquals(once.getName(), List.of(1L, 1L), ((MultiBucketsAggregation) run(once)).getBuckets().stream().map(MultiBucketsAggregation.Bucket::getDocCount).toList());
        }
        assertEquals(3, ((Missing) run(AggregationBuilders.missing("m").field("n").script(other))).getDocCount());
        // Another field's name may hold the word a script reads the field's own value by.
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"n\":{\"type\":\"long\"},\"n_value\":{\"type\":\"long\"}}}");
        index(TABLE, List.of("{\"n\":[1,2],\"n_value\":4}"));
        assertEquals(4, ((Max) run(AggregationBuilders.max("m").field("n").script(new Script("doc['n_value'].value")))).getValue(), 0);
    }

    /** A missing value stands in for a document that gives none, and a script's values are read as a field's are. */
    public void testMissingAndScript() {
        index(TABLE, List.of("{\"l\":3}", "{\"l\":7}", "{\"g\":\"a\"}"));
        assertStats((Stats) run(AggregationBuilders.stats("s").field("l").missing(10)), 3, 3, 10, 20);
        assertStats(
            (Stats) run(AggregationBuilders.stats("s").script(new Script("doc['l'].value * 2")), QueryBuilders.existsQuery("l")),
            2,
            6,
            14,
            20
        );
    }

    /** A value's rank is the rows below it and half of those equal to it, whatever the values are, under a bucket too and when parts are added up. */
    public void testPercentileRanksAreExact() throws IOException {
        for (int n = 0; n < 30; n++) {
            double base = randomFrom(0.0, 109.1875, -5.5, 1048576.0, 1.7e15);
            double step = randomFrom(0.25, 1.0, 1000.0);
            int kinds = randomFrom(1, 3, 100);
            double[][] rows = new double[2][];
            InternalAggregation[] parts = new InternalAggregation[2];
            double[] asked = IntStream.range(0, between(1, 12)).mapToDouble(i -> base + step * between(-1, kinds + 1)).toArray();
            asked[0] = Math.nextUp(base);
            AggregationBuilder ranks = AggregationBuilders.percentileRanks("r", asked).field("d");
            for (int p = 0; p < 2; p++) {
                InfinoNative.dropTable(TABLE);
                InfinoNative.ensureTable(TABLE, MAPPING);
                rows[p] = IntStream.range(0, between(1, 300)).mapToDouble(i -> base + step * (randomBoolean() ? 0 : between(0, kinds))).toArray();
                index(TABLE, Arrays.stream(rows[p]).mapToObj(v -> "{\"g\":\"a\",\"d\":" + v + "}").toList());
                parts[p] = run(ranks);
                assertRanks(rows[p], asked, parts[p]);
                assertRanks(rows[p], asked, ((Terms) run(AggregationBuilders.terms("t").field("g").subAggregation(ranks))).getBuckets().get(0).getAggregations().get("r"));
                parts[p] = copyWriteable(parts[p], InfinoServices.namedWriteableRegistry(), InfinoPercentileRanks::new);
            }
            double[] all = DoubleStream.concat(Arrays.stream(rows[0]), Arrays.stream(rows[1])).toArray();
            assertRanks(all, asked, parts[0].reduce(List.of(parts), InternalAggregation.ReduceContext.forPartialReduction(null, null, () -> PipelineAggregator.PipelineTree.EMPTY)));
        }
    }

    private static void assertRanks(double[] rows, double[] asked, Aggregation ranks) {
        for (double value : asked) {
            assertEquals(Arrays.toString(rows) + " at " + value, rank(rows, value), ((PercentileRanks) ranks).percent(value), 1e-9);
        }
    }

    /** The two zeros are one value, the largest double has a rank too, and each value of a document counts. */
    public void testPercentileRanksOfZerosTheLargestDoubleAndSeveralValues() {
        index(TABLE, List.of("{\"d\":-0.0}", "{\"d\":-0.0}", "{\"d\":0.0}", "{\"d\":0.0}", "{\"d\":3}", "{\"d\":-3}", "{\"n\":[1,2,2]}", "{\"n\":[2,3]}"));
        for (double zero : new double[] { 0.0, -0.0 }) {
            PercentileRanks ranks = (PercentileRanks) run(AggregationBuilders.percentileRanks("r", new double[] { zero }).field("d"));
            assertEquals(50, ranks.percent(zero), 0);
            assertEquals(50, ranks.percent(-zero), 0);
        }
        assertEquals(50, ((PercentileRanks) run(AggregationBuilders.percentileRanks("r", new double[] { 2 }).field("n"))).percent(2), 0);
        index(OTHER, Stream.concat(Stream.of("1"), Collections.nCopies(4, "" + Double.MAX_VALUE).stream()).map(v -> "{\"d\":" + v + "}").toList());
        double[] asked = { 1, Double.MAX_VALUE, Double.MAX_VALUE };
        InfinoSearch.Searched searched = search(new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.percentileRanks("r", asked).field("d")), OTHER);
        assertTrue(searched.response().toString(), searched.response().toString().contains("\"r\":{\"values\":{\"1.0\":10.0,\"1.7976931348623157E308\":60.0"));
    }

    /** Stock's own parts merge with the plugin's: one of an empty bucket changes no count, and one with rows leaves the digests to answer. */
    public void testPercentileRanksMergeWithStocksParts() {
        index(TABLE, Stream.concat(Stream.of("{\"l\":3}"), Collections.nCopies(9, "{\"l\":5}").stream()).toList());
        double[] asked = { 5, 7 };
        InternalAggregation ours = run(AggregationBuilders.percentileRanks("r", asked).field("l"));
        InternalAggregation.ReduceContext partial = InternalAggregation.ReduceContext.forPartialReduction(null, null, () -> PipelineAggregator.PipelineTree.EMPTY);
        TDigestState held = new TDigestState(100);
        InternalAggregation stock = new InternalTDigestPercentileRanks("r", asked, held, true, DocValueFormat.RAW, Map.of());
        // The last digit is stock's too.
        assertEquals(55.00000000000001, ((PercentileRanks) ours.reduce(List.of(ours, stock), partial)).percent(5), 0);
        IntStream.range(0, 30).forEach(i -> held.add(9));
        for (List<InternalAggregation> parts : List.of(List.of(ours, stock), List.of(stock, ours))) {
            assertEquals(12.5, ((PercentileRanks) parts.get(0).reduce(parts, partial)).percent(5), 12.5);
        }
    }

    private static double rank(double[] rows, double value) {
        return Arrays.stream(rows).map(v -> v < value ? 1 : v == value ? 0.5 : 0).sum() * 100 / rows.length;
    }

    /** Many dates of a group add up exactly: as doubles, their sum would lose milliseconds from about five thousand on. */
    public void testManyDatesAddUpExactly() {
        int rows = 20_000;
        long at = 1_700_000_001_001L;
        index(TABLE, Collections.nCopies(rows, "{\"g\":\"a\",\"t\":" + at + "}"));
        index(OTHER, Collections.nCopies(rows, "{\"g\":\"a\",\"t\":[" + at + "," + at + "]}"));
        for (String table : List.of(TABLE, OTHER)) {
            AggregationBuilder groups = AggregationBuilders.terms("g").field("g").subAggregation(AggregationBuilders.stats("s").field("t"));
            Terms found = search(new SearchSourceBuilder().size(0).aggregation(groups), table).response().getAggregations().get("g");
            Stats stats = found.getBuckets().get(0).getAggregations().get("s");
            assertEquals(at, stats.getAvg(), 0.0);
            assertEquals((double) (at * stats.getCount()), stats.getSum(), 0.0);
        }
    }

    /** A date is summed and averaged by its epoch milliseconds, each value of a document that gives several. */
    public void testADateIsReadAsItsMilliseconds() {
        long far = 5_000_000_000_000L;
        index(TABLE, List.of("{\"t\":" + far + "}", "{\"t\":" + (far + 2) + "}", "{\"l\":1}"));
        assertStats((Stats) run(AggregationBuilders.stats("s").field("t")), 2, far, far + 2, 2.0 * far + 2);
        assertEquals(far + 1, ((Avg) run(AggregationBuilders.avg("a").field("t"))).getValue(), 0.0);
        assertEquals(2.0 * far + 2, ((Sum) run(AggregationBuilders.sum("u").field("t"))).getValue(), 0.0);
        index(OTHER, List.of("{\"t\":[1000,3000]}", "{\"t\":8000}", "{\"l\":1}"));
        SearchSourceBuilder several = new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.stats("s").field("t"));
        assertStats(search(several, OTHER).response().getAggregations().get("s"), 3, 1000, 8000, 12_000);
    }

    /**
     * A terms level ordered by one value of a stats under it, its path the
     * stats' name and the value's, ties broken by key; by the stats' name
     * alone, which names no one value, it is refused.
     */
    public void testATermsLevelOrderedByOneOfItsValues() {
        index(
            TABLE,
            List.of("{\"g\":\"a\",\"l\":1}", "{\"g\":\"a\",\"l\":9}", "{\"g\":\"b\",\"l\":5}", "{\"g\":\"b\",\"l\":5}", "{\"g\":\"c\",\"l\":7}", "{\"g\":\"d\"}")
        );
        assertEquals(List.of("a", "c", "b", "d"), keys(BucketOrder.aggregation("s.max", false)));
        assertEquals(List.of("d", "b", "c", "a"), keys(BucketOrder.aggregation("s.max", true)));
        assertEquals(List.of("a", "b", "c", "d"), keys(BucketOrder.aggregation("s.min", true)));
        assertEquals(List.of("d", "c", "a", "b"), keys(BucketOrder.aggregation("s.sum", true)));
        assertEquals(List.of("a", "b", "c", "d"), keys(BucketOrder.aggregation("s.sum", false)));
        assertEquals(List.of("a", "b", "c", "d"), keys(BucketOrder.aggregation("s.count", false)));
        InfinoAggregationProcessor.Unsupported e = expectThrows(
            InfinoAggregationProcessor.Unsupported.class,
            () -> keys(BucketOrder.aggregation("s", false))
        );
        assertTrue(e.getMessage(), e.getMessage().contains("has an order the table cannot sort by"));
    }

    /** The same order by the average, over buckets that all hold values, as stock orders it. */
    public void testATermsLevelOrderedByItsAverage() {
        index(TABLE, List.of("{\"g\":\"a\",\"l\":1}", "{\"g\":\"a\",\"l\":9}", "{\"g\":\"b\",\"l\":5}", "{\"g\":\"b\",\"l\":5}", "{\"g\":\"c\",\"l\":7}"));
        assertEquals(List.of("c", "a", "b"), keys(BucketOrder.aggregation("s.avg", false)));
    }

    /**
     * A bucket with no values has a NaN average, which stock sorts last in
     * both directions. With a size cut, the buckets stock keeps are the ones
     * returned, not the empty one.
     */
    public void testATermsLevelOrderedByAnEmptyStatsAverage() {
        index(TABLE, List.of("{\"g\":\"a\",\"l\":1}", "{\"g\":\"a\",\"l\":9}", "{\"g\":\"b\",\"l\":5}", "{\"g\":\"c\",\"l\":7}", "{\"g\":\"d\"}"));
        assertEquals(List.of("c", "a"), keys(BucketOrder.aggregation("s.avg", false), 2));
        assertEquals(List.of("a", "b"), keys(BucketOrder.aggregation("s.avg", true), 2));
    }

    /**
     * A bucket whose documents give no value has stock's empty stats, and a
     * terms order reads those values: a sum of 0 and a max of -Infinity. With
     * a size cut, the bucket stock keeps is the one returned.
     */
    public void testATermsLevelOrderedByAnEmptyStatsSumOrMax() {
        index(TABLE, List.of("{\"g\":\"a\",\"l\":1}", "{\"g\":\"a\",\"l\":9}", "{\"g\":\"b\",\"l\":5}", "{\"g\":\"c\"}"));
        assertEquals(List.of("c", "b"), keys(BucketOrder.aggregation("s.sum", true), 2));
        assertEquals(List.of("a", "b"), keys(BucketOrder.aggregation("s.sum", false), 2));
        assertEquals(List.of("c", "b"), keys(BucketOrder.aggregation("s.max", true), 2));
        assertEquals(List.of("a", "b"), keys(BucketOrder.aggregation("s.max", false), 2));
    }

    private static List<String> keys(BucketOrder order) {
        Terms t = (Terms) run(AggregationBuilders.terms("t").field("g").order(order).subAggregation(AggregationBuilders.stats("s").field("l")));
        return keys(t);
    }

    private static List<String> keys(BucketOrder order, int size) {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .aggregation(
                // The shard's own cut is the requested one, so an order SQL gets
                // wrong loses a bucket before the reduce can sort it.
                AggregationBuilders.terms("t")
                    .field("g")
                    .size(size)
                    .shardSize(size)
                    .order(order)
                    .subAggregation(AggregationBuilders.stats("s").field("l"))
            );
        return keys((Terms) search(source, TABLE).response().getAggregations().get("t"));
    }

    private static List<String> keys(Terms t) {
        List<String> keys = new ArrayList<>();
        for (Terms.Bucket b : t.getBuckets()) {
            keys.add(b.getKeyAsString());
        }
        return keys;
    }

    /** Under a filter whose aggregations are all metrics, read in its parent's statement, the stats read only where the filter holds. */
    public void testUnderAFilterOfMetrics() {
        index(TABLE, List.of("{\"g\":\"a\",\"l\":1}", "{\"g\":\"a\",\"l\":9}", "{\"g\":\"b\",\"l\":5}"));
        Filter f = (Filter) run(AggregationBuilders.filter("f", QueryBuilders.termQuery("g", "a")).subAggregation(AggregationBuilders.stats("s").field("l")));
        assertEquals(2, f.getDocCount());
        assertStats(f.getAggregations().get("s"), 2, 1, 9, 10);
        Filter none = (Filter) run(
            AggregationBuilders.filter("f", QueryBuilders.termQuery("g", "none")).subAggregation(AggregationBuilders.stats("s").field("l"))
        );
        assertEquals(0, none.getDocCount());
        assertEmpty(none.getAggregations().get("s"));
    }

    /** Over two indices, at the top and under terms, the stats are the values of both, one index's empty bucket taking no part. */
    public void testOverSeveralIndices() {
        index(TABLE, List.of("{\"g\":\"a\",\"l\":1}", "{\"g\":\"b\"}"));
        index(OTHER, List.of("{\"g\":\"a\",\"l\":9}", "{\"g\":\"b\",\"l\":5}", "{\"g\":\"a\",\"n\":[2,3]}"));
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .aggregation(AggregationBuilders.stats("s").field("l"))
            .aggregation(AggregationBuilders.terms("t").field("g").subAggregation(AggregationBuilders.stats("s").field("l")))
            .aggregation(AggregationBuilders.stats("n").field("n"));
        InfinoSearch.Searched searched = search(source, TABLE, OTHER);
        assertStats(searched.response().getAggregations().get("s"), 3, 1, 9, 15);
        Terms t = searched.response().getAggregations().get("t");
        assertStats(t.getBucketByKey("a").getAggregations().get("s"), 2, 1, 9, 10);
        assertStats(t.getBucketByKey("b").getAggregations().get("s"), 1, 5, 5, 5);
        assertStats(searched.response().getAggregations().get("n"), 2, 2, 3, 5);
    }
}

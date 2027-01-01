/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.breaker.NoopCircuitBreaker;
import org.opensearch.core.indices.breaker.AllCircuitBreakerStats;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.indices.breaker.CircuitBreakerStats;
import org.opensearch.core.indices.breaker.NoneCircuitBreakerService;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.ExistsQueryBuilder;
import org.opensearch.index.query.MatchAllQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.indices.breaker.HierarchyCircuitBreakerService;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;
import org.opensearch.script.Script;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.aggregations.bucket.MultiBucketsAggregation;
import org.opensearch.search.aggregations.bucket.filter.Filter;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.histogram.DoubleBounds;
import org.opensearch.search.aggregations.bucket.histogram.Histogram;
import org.opensearch.search.aggregations.bucket.histogram.LongBounds;
import org.opensearch.search.aggregations.bucket.terms.IncludeExclude;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.Avg;
import org.opensearch.search.aggregations.metrics.Cardinality;
import org.opensearch.search.aggregations.metrics.CardinalityAggregationBuilder;
import org.opensearch.search.aggregations.metrics.InternalCardinality;
import org.opensearch.search.aggregations.metrics.InternalTDigestPercentiles;
import org.opensearch.search.aggregations.metrics.Max;
import org.opensearch.search.aggregations.metrics.Min;
import org.opensearch.search.aggregations.metrics.NumericMetricsAggregation;
import org.opensearch.search.aggregations.metrics.Stats;
import org.opensearch.search.aggregations.metrics.Sum;
import org.opensearch.search.aggregations.metrics.SumAggregationBuilder;
import org.opensearch.search.aggregations.metrics.TopHits;
import org.opensearch.search.aggregations.metrics.ValueCount;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.TreeMap;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * Cardinality and percentiles over several tables read as one, as a search
 * over several indices answers them: a field one index does not map is read
 * from the indices that map it, whichever index comes first, and a field two
 * indices map as different kinds of value is refused rather than answered
 * otherwise than stock would.
 */
public class InfinoAggregationOverSeveralTests extends OpenSearchTestCase {

    /** Maps neither field the aggregations read. */
    private static final String WITHOUT = "over_several_without";
    /** Maps user as a keyword and latency as a long. */
    private static final String WITH = "over_several_with";
    /** Maps user as a long. */
    private static final String USER_LONG = "over_several_user_long";
    /** Maps latency as an integer. */
    private static final String LATENCY_INT = "over_several_latency_int";
    /**
     * Map name as text with a keyword multi-field, who as an alias of uid, and
     * tags and n, which some documents give several values. Their documents
     * have the same ids, as two indices' documents may.
     */
    private static final String MULTI_A = "over_several_multi_a";
    private static final String MULTI_B = "over_several_multi_b";
    private static final String MULTI_MAPPING = "{\"properties\":{\"name\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}}},"
        + "\"uid\":{\"type\":\"keyword\"},\"who\":{\"type\":\"alias\",\"path\":\"uid\"},\"tags\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}";
    /** Rows of each of {@link #MULTI_A} and {@link #MULTI_B}. */
    private static final int MULTI_ROWS = 10;
    /** How far {@link #MULTI_B}'s names and uids are shifted from {@link #MULTI_A}'s, so the two share half of them. */
    private static final int SHIFT = 5;
    /** Every third document of each gives n two values: its own and this one's (A) or twice it (B). */
    private static final int SECOND_N = 10;
    /** Maps hostname as a keyword. */
    private static final String HOSTNAME = "over_several_hostname";
    /** Maps host.name as a keyword, with hostname an alias of it: the field renamed, its old name kept. */
    private static final String RENAMED = "over_several_renamed";
    /** Maps n as a long and a as an alias of it. */
    private static final String N_ALIASED = "over_several_n_aliased";
    /** Maps n as a long, and no alias. */
    private static final String N_PLAIN = "over_several_n_plain";
    /** Map p and q as longs, x an alias of p in one and of q in the other. */
    private static final String X_TO_P = "over_several_x_to_p";
    private static final String X_TO_Q = "over_several_x_to_q";
    /** Maps n as a long and a float, some documents of each giving it several values. */
    private static final String LIST_LONG = "over_several_list_long";
    private static final String LIST_FLOAT = "over_several_list_float";
    private static final List<String> TABLES = List.of(
        WITHOUT,
        WITH,
        USER_LONG,
        LATENCY_INT,
        MULTI_A,
        MULTI_B,
        HOSTNAME,
        RENAMED,
        N_ALIASED,
        N_PLAIN,
        X_TO_P,
        X_TO_Q,
        LIST_LONG,
        LIST_FLOAT
    );

    /** Rows of {@link #WITH}: user u(i mod USERS), latency i. */
    private static final int ROWS = 100;
    private static final int USERS = 10;
    private static final double MEDIAN = 50;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        // A cardinality's sketch is read back through the plugin's registry, as on a node.
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        for (String t : TABLES) {
            InfinoNative.dropTable(t);
        }
        InfinoNative.ensureTable(WITHOUT, "{\"properties\":{\"other\":{\"type\":\"keyword\"}}}");
        InfinoNative.ensureTable(WITH, "{\"properties\":{\"user\":{\"type\":\"keyword\"},\"latency\":{\"type\":\"long\"}}}");
        InfinoNative.ensureTable(USER_LONG, "{\"properties\":{\"user\":{\"type\":\"long\"}}}");
        InfinoNative.ensureTable(LATENCY_INT, "{\"properties\":{\"latency\":{\"type\":\"integer\"}}}");
        index(WITHOUT, List.of("{\"other\":\"x\"}"));
        List<String> with = new ArrayList<>();
        for (int i = 0; i < ROWS; i++) {
            with.add("{\"user\":\"u" + (i % USERS) + "\",\"latency\":" + i + "}");
        }
        index(WITH, with);
        index(USER_LONG, List.of("{\"user\":5}"));
        index(LATENCY_INT, List.of("{\"latency\":" + ROWS + "}"));
        InfinoNative.ensureTable(MULTI_A, MULTI_MAPPING);
        InfinoNative.ensureTable(MULTI_B, MULTI_MAPPING);
        List<String> a = new ArrayList<>();
        List<String> b = new ArrayList<>();
        for (int i = 0; i < MULTI_ROWS; i++) {
            boolean even = i % 2 == 0;
            String nA = i % 3 == 0 ? "[" + i + "," + SECOND_N + "]" : Integer.toString(i);
            String nB = i % 3 == 0 ? "[" + i + "," + 2 * SECOND_N + "]" : Integer.toString(i);
            a.add("{\"name\":\"n" + i + "\",\"uid\":\"u" + i + "\",\"tags\":" + (even ? "[\"red\",\"blue\"]" : "\"red\"") + ",\"n\":" + nA + "}");
            int j = i + SHIFT;
            b.add("{\"name\":\"n" + j + "\",\"uid\":\"u" + j + "\",\"tags\":" + (even ? "[\"red\",\"green\"]" : "\"blue\"") + ",\"n\":" + nB + "}");
        }
        index(MULTI_A, a);
        index(MULTI_B, b);
        InfinoNative.ensureTable(HOSTNAME, "{\"properties\":{\"hostname\":{\"type\":\"keyword\"},\"user\":{\"type\":\"keyword\"}}}");
        InfinoNative.ensureTable(
            RENAMED,
            "{\"properties\":{\"host\":{\"properties\":{\"name\":{\"type\":\"keyword\"}}},"
                + "\"hostname\":{\"type\":\"alias\",\"path\":\"host.name\"},\"user\":{\"type\":\"keyword\"}}}"
        );
        index(HOSTNAME, List.of("{\"hostname\":\"a1\",\"user\":\"u1\"}", "{\"hostname\":\"a2\",\"user\":\"u2\"}"));
        index(RENAMED, List.of("{\"host\":{\"name\":\"b1\"},\"user\":\"u2\"}", "{\"host\":{\"name\":\"b2\"},\"user\":\"u3\"}"));
        InfinoNative.ensureTable(N_ALIASED, "{\"properties\":{\"n\":{\"type\":\"long\"},\"a\":{\"type\":\"alias\",\"path\":\"n\"}}}");
        InfinoNative.ensureTable(N_PLAIN, "{\"properties\":{\"n\":{\"type\":\"long\"}}}");
        index(N_ALIASED, List.of("{\"n\":1}", "{\"n\":2}"));
        index(N_PLAIN, List.of("{\"n\":100}"));
        String pq = "\"p\":{\"type\":\"long\"},\"q\":{\"type\":\"long\"}";
        InfinoNative.ensureTable(X_TO_P, "{\"properties\":{" + pq + ",\"x\":{\"type\":\"alias\",\"path\":\"p\"}}}");
        InfinoNative.ensureTable(X_TO_Q, "{\"properties\":{" + pq + ",\"x\":{\"type\":\"alias\",\"path\":\"q\"}}}");
        index(X_TO_P, List.of("{\"p\":1,\"q\":10}"));
        index(X_TO_Q, List.of("{\"p\":2,\"q\":20}"));
        InfinoNative.ensureTable(LIST_LONG, "{\"properties\":{\"n\":{\"type\":\"long\"}}}");
        InfinoNative.ensureTable(LIST_FLOAT, "{\"properties\":{\"n\":{\"type\":\"float\"}}}");
        index(LIST_LONG, List.of("{\"n\":1}", "{\"n\":[2,3]}"));
        index(LIST_FLOAT, List.of("{\"n\":1.5}", "{\"n\":[2.5,3.5]}"));
    }

    @Override
    public void tearDown() throws Exception {
        try {
            for (String t : TABLES) {
                InfinoNative.dropTable(t);
            }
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

    /** {@code agg} over {@code tables} read as one, each table's rows under its own plan, the first table's plan leading. */
    private static InternalAggregations over(AggregationBuilder agg, String... tables) {
        return over(agg, false, tables);
    }

    /** {@link #over(AggregationBuilder, String...)}, computed from each table's rows, read before, with {@code kept}. */
    private static InternalAggregations over(AggregationBuilder agg, boolean kept, String... tables) {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(agg);
        long now = System.currentTimeMillis();
        List<InfinoSearch.Plan> plans = new ArrayList<>();
        List<String> indices = new ArrayList<>();
        for (String t : tables) {
            plans.add(InfinoSearch.plan(t, source, now));
            indices.add(t);
        }
        return new InfinoAggregationProcessor(new Index(tables[0], "_na_")).evaluateOver(
            List.of(agg),
            plans.get(0),
            plans,
            indices,
            null,
            kept ? plans.stream().map(p -> InfinoSearch.count(p.table(), p.query())).toList() : null,
            kept ? Arrays.asList(new InfinoAggregationProcessor.KeptRows[tables.length]) : null,
            new InfinoRowMemory()
        ).aggregations();
    }

    /**
     * Terms levels over several tables are the statements' when computed from
     * the tables' rows: which groups each shard drops, their rows counted as
     * other, orders, metrics and distinct counts, over rows missing a key, with
     * and without a value standing in for it, and a table without one of the fields.
     */
    public void testTermsOverSeveralAreTheStatementsWhenComputedFromTheRows() {
        String mapping = "{\"properties\":{\"p\":{\"type\":\"keyword\"},\"c\":{\"type\":\"ip\"},\"n\":{\"type\":\"long\"},\"at\":{\"type\":\"date\"},\"f\":{\"type\":\"boolean\"}}}";
        String[] tables = { "over_several_rows_a", "over_several_rows_b", "over_several_rows_c" };
        try {
            for (int t = 0; t < tables.length; t++) {
                boolean lacksC = t == 2;
                InfinoNative.dropTable(tables[t]);
                InfinoNative.ensureTable(tables[t], lacksC ? "{\"properties\":{\"p\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"},\"at\":{\"type\":\"date\"}}}" : mapping);
                List<String> docs = new ArrayList<>();
                for (int i = 0; i < 80; i++) {
                    List<String> fields = new ArrayList<>();
                    if (rarely() == false) {
                        fields.add("\"p\":\"p" + randomInt(6) + "\"");
                    }
                    if (lacksC == false && rarely() == false) {
                        fields.add("\"c\":\"10.0.0." + randomInt(9) + "\"");
                        fields.add("\"f\":" + randomBoolean());
                    }
                    if (rarely() == false) {
                        fields.add("\"n\":" + randomIntBetween(-5, 5));
                    }
                    if (rarely() == false) {
                        fields.add("\"at\":" + randomLongBetween(-TimeUnit.DAYS.toMillis(9_000), TimeUnit.DAYS.toMillis(20_000)));
                    }
                    docs.add("{" + String.join(",", fields) + "}");
                }
                index(tables[t], docs);
            }
            for (int size : new int[] { 1, 2, 4, 20 }) {
                for (List<BucketOrder> orders : List.of(
                    List.of(BucketOrder.count(false), BucketOrder.count(false)),
                    List.of(BucketOrder.key(true), BucketOrder.key(true)),
                    List.of(BucketOrder.key(false), BucketOrder.key(false)),
                    List.of(BucketOrder.aggregation("dn", false), BucketOrder.aggregation("s.sum", false)),
                    List.of(BucketOrder.aggregation("total", true), BucketOrder.aggregation("s.max", true)),
                    // The last table has no c, so each of its groups ties.
                    List.of(BucketOrder.aggregation("dc", true), BucketOrder.aggregation("dp", false)),
                    List.of(BucketOrder.aggregation("dc", false), BucketOrder.aggregation("s.min", false)),
                    List.of(BucketOrder.aggregation("last", false), BucketOrder.aggregation("when.avg", true)),
                    List.of(BucketOrder.compound(BucketOrder.aggregation("total", false), BucketOrder.count(false)), BucketOrder.aggregation("s.avg", false))
                )) {
                    TermsAggregationBuilder p = AggregationBuilders.terms("a").field("p").size(size).shardSize(size).order(orders.get(0));
                    TermsAggregationBuilder c = AggregationBuilders.terms("b").field("c").size(size).shardSize(size).order(orders.get(1));
                    TermsAggregationBuilder n = AggregationBuilders.terms("d").field("n").size(size).shardSize(size);
                    if (randomBoolean()) {
                        p.missing(randomFrom("none", "p1"));
                        c.missing(randomFrom("10.0.0.99", "10.0.0.3"));
                        n.missing(randomFrom(-9, 3));
                    }
                    if (randomBoolean()) {
                        p.includeExclude(randomFrom(
                            new IncludeExclude("p[0-4]", randomBoolean() ? null : "p2"),
                            new IncludeExclude(new String[] { "p0", "p1", "p2", "absent" }, randomBoolean() ? null : new String[] { "p2" })
                        ));
                    }
                    if (randomBoolean()) {
                        c.includeExclude(new IncludeExclude(new String[] { "10.0.0.3", "::ffff:10.0.0.4", "10.0.0.5", "10.0.0.99" }, null));
                    }
                    if (randomBoolean()) {
                        n.includeExclude(new IncludeExclude(randomBoolean() ? null : new long[] { -5, 0, 3, 4 }, new long[] { 4, -9 }));
                    }
                    AggregationBuilder agg = p.subAggregation(AggregationBuilders.cardinality("dc").field("c"))
                        .subAggregation(AggregationBuilders.cardinality("dn").field("n"))
                        .subAggregation(AggregationBuilders.sum("total").field("n"))
                        .subAggregation(AggregationBuilders.max("last").field("at"))
                        .subAggregation(
                            c.subAggregation(AggregationBuilders.cardinality("dp").field("p"))
                                .subAggregation(AggregationBuilders.stats("when").field("at"))
                                .subAggregation(AggregationBuilders.stats("s").field("n"))
                                .subAggregation(n.subAggregation(AggregationBuilders.cardinality("df").field("f")))
                        );
                    InternalAggregations[] answers = new InternalAggregations[1];
                    assertEquals("one read a table", tables.length, statementsOf(() -> answers[0] = over(agg, true, tables)).size());
                    Terms walked = answers[0].get("a");
                    assertFalse(walked.getBuckets().isEmpty());
                    assertEquals(agg.toString(), over(agg, tables).<Terms>get("a"), walked);
                }
            }
        } finally {
            for (String t : tables) {
                InfinoNative.dropTable(t);
            }
        }
    }

    /**
     * The same over a field some documents give several values, with metrics and levels under it, under include and exclude
     * lists and patterns, and in the order of a metric: a document counts in the bucket of each of its values, less the
     * ones its shard drops there, and in the levels under each.
     */
    public void testTermsOfSeveralValuesFilteredOrOrderedByAMetricAreTheStatementsOverSeveral() {
        String mapping = "{\"properties\":{\"m\":{\"type\":\"keyword\"},\"c\":{\"type\":\"ip\"},\"n\":{\"type\":\"long\"},\"v\":{\"type\":\"long\"}}}";
        String[] tables = { "over_several_values_a", "over_several_values_b", "over_several_values_c" };
        try {
            for (int t = 0; t < tables.length; t++) {
                InfinoNative.dropTable(tables[t]);
                InfinoNative.ensureTable(tables[t], mapping);
                List<String> docs = new ArrayList<>();
                for (int i = 0; i < 80; i++) {
                    List<String> fields = new ArrayList<>();
                    // No document of the last table has a list, so it has no column for one.
                    int values = t == 2 ? 1 : randomInt(3);
                    if (values > 0) {
                        fields.add("\"m\":[" + "\"m" + randomInt(5) + "\""
                            + (values > 1 ? ",\"m" + randomInt(5) + "\"" : "") + (values > 2 ? ",\"m" + randomInt(5) + "\"" : "") + "]");
                    }
                    if (rarely() == false) {
                        fields.add("\"c\":\"" + randomFrom("10.0.0.", "2001:db8::") + randomInt(5) + "\"");
                    }
                    if (rarely() == false) {
                        fields.add("\"n\":" + randomIntBetween(-5, 5));
                    }
                    fields.add("\"v\":" + randomIntBetween(-9, 9));
                    docs.add("{" + String.join(",", fields) + "}");
                }
                index(tables[t], docs);
            }
            for (int size : new int[] { 1, 2, 4, 20 }) {
                for (BucketOrder order : List.of(BucketOrder.count(false), BucketOrder.aggregation("s", false), BucketOrder.aggregation("dn", true))) {
                    Supplier<TermsAggregationBuilder> m = () -> AggregationBuilders.terms("a").field("m").size(size).shardSize(size).order(order);
                    Supplier<TermsAggregationBuilder> c = () -> AggregationBuilders.terms("b").field("c").size(size).shardSize(size).order(order);
                    IncludeExclude names = randomFrom(
                        new IncludeExclude(new String[] { "m1", "m2", "m4", "none" }, null),
                        new IncludeExclude(null, new String[] { "m0" }),
                        new IncludeExclude("m[1-3]", "m2")
                    );
                    IncludeExclude addresses = new IncludeExclude(new String[] { "10.0.0.1", "10.0.0.2", "2001:DB8:0::1" }, new String[] { "::ffff:10.0.0.2" });
                    for (List<TermsAggregationBuilder> levels : List.of(
                        List.of(m.get(), c.get()),
                        List.of(m.get().includeExclude(names), c.get()),
                        List.of(m.get().includeExclude(names), c.get().includeExclude(addresses)),
                        List.of(AggregationBuilders.terms("a").field("c").size(size).shardSize(size).includeExclude(addresses),
                            AggregationBuilders.terms("b").field("m").size(size).shardSize(size).order(order))
                    )) {
                        for (TermsAggregationBuilder level : levels) {
                            level.subAggregation(AggregationBuilders.sum("s").field("v")).subAggregation(AggregationBuilders.cardinality("dn").field("n"));
                        }
                        AggregationBuilder agg = levels.get(0).subAggregation(
                            levels.get(1).subAggregation(
                                AggregationBuilders.terms("d").field("n").size(size).shardSize(size).includeExclude(new IncludeExclude(null, new long[] { 0, 3 }))
                                    .subAggregation(AggregationBuilders.cardinality("dv").field("v"))
                            )
                        );
                        InternalAggregations[] answers = new InternalAggregations[1];
                        assertEquals("one read a table", tables.length, statementsOf(() -> answers[0] = over(agg, true, tables)).size());
                        assertEquals(agg.toString(), over(agg, tables).<Terms>get("a"), answers[0].<Terms>get("a"));
                    }
                }
            }
        } finally {
            for (String t : tables) {
                InfinoNative.dropTable(t);
            }
        }
    }

    /** A search over several small indices reads each once, for its count, every aggregation and those over all the indices. */
    public void testASearchReadsEachSmallIndexOnce() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .query(QueryBuilders.existsQuery("uid"))
            .aggregation(AggregationBuilders.terms("tags").field("tags"))
            .aggregation(AggregationBuilders.terms("uids").field("uid").size(100).subAggregation(AggregationBuilders.terms("under").field("uid")))
            .aggregation(AggregationBuilders.terms("distinct").field("uid").size(100).subAggregation(AggregationBuilders.cardinality("c").field("uid")));
        InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
        List<String> statements = statementsOf(
            () -> searched[0] = InfinoSearch.search(List.of(a, b), tables::get, index -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
        );
        assertEquals(statements.toString(), 2, statements.size());
        assertEquals(2 * MULTI_ROWS, searched[0].response().getHits().getTotalHits().value());
        Terms distinct = searched[0].response().getAggregations().get("distinct");
        assertEquals(MULTI_ROWS + SHIFT, distinct.getBuckets().size());
        for (Terms.Bucket bucket : distinct.getBuckets()) {
            assertEquals(1, bucket.getAggregations().<InternalCardinality>get("c").getValue());
        }
    }

    /** A sorted page as long as each index shares one read with the aggregations, and gives the hits and groups each gives apart. */
    public void testAPageAsLongAsTheIndexSharesItsReadWithTheAggregations() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        Function<SearchSourceBuilder, SearchResponse> search = source -> InfinoSearch.search(
            List.of(a, b),
            tables::get,
            i -> InfinoAccess.NONE,
            source,
            null,
            null,
            null,
            true,
            null,
            System.nanoTime()
        ).response();
        AggregationBuilder tags = AggregationBuilders.terms("t").field("tags");
        for (QueryBuilder query : List.of(
            QueryBuilders.matchAllQuery(),
            QueryBuilders.termsQuery("uid", "u5", "u6", "u7", "u12"),
            QueryBuilders.termQuery("uid", "absent")
        )) {
            for (SortOrder order : SortOrder.values()) {
                for (boolean withSource : new boolean[] { true, false }) {
                    for (int size : new int[] { MULTI_ROWS - 1, MULTI_ROWS, 5 * MULTI_ROWS }) {
                        Supplier<SearchSourceBuilder> page = () -> new SearchSourceBuilder().query(query).size(size).fetchSource(withSource).sort("uid", order);
                        SearchResponse[] both = new SearchResponse[1];
                        List<String> statements = statementsOf(() -> both[0] = search.apply(page.get().aggregation(tags)));
                        String of = query + " " + order + " " + size + " " + statements;
                        assertEquals(of, search.apply(page.get()).getHits(), both[0].getHits());
                        assertEquals(
                            of,
                            search.apply(new SearchSourceBuilder().query(query).size(0).aggregation(tags)).getAggregations().asList(),
                            both[0].getAggregations().asList()
                        );
                        if (size >= MULTI_ROWS) {
                            // The hits' sources are read by id after either.
                            long rowReads = statements.stream().filter(sql -> !sql.contains("SELECT osid, \"source\" FROM")).count();
                            assertTrue(of, rowReads <= tables.size());
                        }
                    }
                }
            }
        }
    }

    /** One index's rows are read before its aggregations only where that takes the place of a statement: no request plans more than it did. */
    public void testReadingRowsFirstNeverAddsAStatement() {
        Index a = new Index("over_several_a", "_na_");
        Map<AggregationBuilder, Integer> statements = Map.of(
            AggregationBuilders.sum("a").field("latency"),
            1,
            AggregationBuilders.cardinality("a").field("user"),
            1,
            AggregationBuilders.terms("a").field("user").subAggregation(AggregationBuilders.cardinality("c").field("latency")),
            1,
            // Not computed from rows: the one statement it was.
            AggregationBuilders.percentiles("a").field("latency"),
            1,
            AggregationBuilders.sum("a").field("latency").missing(1),
            1
        );
        statements.forEach((agg, expected) -> {
            SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(agg);
            InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
            List<String> sql = statementsOf(
                () -> searched[0] = InfinoSearch.search(List.of(a), i -> WITH, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
            );
            assertEquals(sql.toString(), expected.intValue(), sql.size());
            assertEquals(ROWS, searched[0].response().getHits().getTotalHits().value());
            if (agg instanceof SumAggregationBuilder) {
                assertEquals(ROWS * (ROWS - 1) / 2.0, searched[0].response().getAggregations().<Sum>get("a").getValue(), 0);
            }
        });
        // Over several indices, and over no row.
        assertEquals(USERS, ((InternalCardinality) over(AggregationBuilders.cardinality("c").field("user"), true, WITH, WITHOUT).get("c")).getValue());
        assertEquals(0, ((InternalCardinality) over(AggregationBuilders.cardinality("c").field("user"), true, WITHOUT, WITHOUT).get("c")).getValue());
    }

    /**
     * A distinct count of a keyword field over several whole indices is its terms' put together, with
     * no statement: values two indices share, documents without the field, an index that does not map
     * it. Past the terms read across, it is counted by a statement.
     */
    public void testADistinctCountOverSeveralIsOfTheirTerms() throws Exception {
        String[] tables = { "over_several_terms_a", "over_several_terms_b", "over_several_terms_c" };
        AggregationBuilder agg = AggregationBuilders.cardinality("a").field("k");
        // On storage that keeps its tables: a table served from memory takes no delete.
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        try {
            for (int t = 0; t < tables.length; t++) {
                InfinoNative.dropTable(tables[t]);
                InfinoNative.ensureTable(tables[t], "{\"properties\":{\"n\":{\"type\":\"long\"}" + (t == 2 ? "" : ",\"k\":{\"type\":\"keyword\"}") + "}}");
                int from = 20 * t;
                boolean lacksK = t == 2;
                index(tables[t], IntStream.range(0, 90).mapToObj(i -> "{\"n\":" + i + (lacksK || i % 7 == 0 ? "" : ",\"k\":\"k" + (from + i % 30) + "\"") + "}").toList());
            }
            assertEquals(50, distinct(agg, List.of(), tables));
            // A deleted document's value is not counted once no other has it.
            assertEquals(1, InfinoNative.indexBatch(tables[1], new String[] { "alone" }, new String[] { "{\"n\":1,\"k\":\"only here\"}" }, 1).ok());
            assertEquals(51, distinct(agg, List.of(), tables));
            assertEquals(0, InfinoNative.deleteOsids(tables[1], new String[] { "alone" }, 1));
            assertEquals(50, distinct(agg, List.of(), tables));
            index(tables[0], IntStream.range(0, 1_001).mapToObj(i -> "{\"k\":\"many" + i + "\"}").toList());
            assertEquals(50 + 1_001, distinct(agg, List.of("COUNT(DISTINCT"), tables));
        } finally {
            for (String table : tables) {
                InfinoNative.dropTable(table);
            }
            InfinoNative.configure(InfinoNative.Target.node());
        }
    }

    /** A distinct count of numbers or booleans over several whole indices is their values' put together, of either width. */
    public void testADistinctCountOfNumbersOverSeveralIsOfTheirValues() throws Exception {
        String[] tables = { "over_several_values_a", "over_several_values_b", "over_several_values_c" };
        AggregationBuilder v = AggregationBuilders.cardinality("a").field("v");
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        try {
            String[] types = { "long", "integer", null };
            for (int t = 0; t < tables.length; t++) {
                InfinoNative.dropTable(tables[t]);
                String field = types[t] == null ? "" : ",\"v\":{\"type\":\"" + types[t] + "\"},\"b\":{\"type\":\"boolean\"}";
                InfinoNative.ensureTable(tables[t], "{\"properties\":{\"n\":{\"type\":\"long\"}" + field + "}}");
                int from = 20 * t;
                boolean lacksV = types[t] == null;
                index(tables[t], IntStream.range(0, 90).mapToObj(i -> "{\"n\":" + i + (lacksV || i % 7 == 0 ? "" : ",\"v\":" + (from + i % 30) + ",\"b\":" + (i % 2 == 0)) + "}").toList());
            }
            assertEquals(50, distinct(v, List.of(), tables));
            assertEquals(2, distinct(AggregationBuilders.cardinality("a").field("b"), List.of(), tables));
            assertEquals(1, InfinoNative.indexBatch(tables[1], new String[] { "alone" }, new String[] { "{\"n\":1,\"v\":-5}" }, 1).ok());
            assertEquals(51, distinct(v, List.of(), tables));
            assertEquals(0, InfinoNative.deleteOsids(tables[1], new String[] { "alone" }, 1));
            assertEquals(50, distinct(v, List.of(), tables));
            index(tables[0], IntStream.range(0, 1_001).mapToObj(i -> "{\"v\":" + (1_000 + i) + "}").toList());
            assertEquals(50 + 1_001, distinct(v, List.of("COUNT(DISTINCT"), tables));
        } finally {
            for (String table : tables) {
                InfinoNative.dropTable(table);
            }
            InfinoNative.configure(InfinoNative.Target.node());
        }
    }

    /** The distinct count {@code agg} answers with, its statements those that hold each of {@code expected}, in order. */
    private static long distinct(AggregationBuilder agg, List<String> expected, String... tables) {
        InternalAggregations[] answers = new InternalAggregations[1];
        List<String> sql = statementsOf(() -> answers[0] = over(agg, tables));
        assertEquals(sql.toString(), expected.size(), sql.size());
        for (int i = 0; i < expected.size(); i++) {
            assertTrue(sql.get(i), sql.get(i).contains(expected.get(i)));
        }
        return ((InternalCardinality) answers[0].get("a")).getValue();
    }

    /** Over several filtered indices, reading rows first scans no more tables than never reading them. */
    public void testReadingRowsFirstOverSeveralReadsNoMoreTables() {
        List<Index> indices = List.of(new Index("over_several_a", "_na_"), new Index("over_several_b", "_na_"));
        for (AggregationBuilder agg : List.of(
            AggregationBuilders.sum("a").field("latency"),
            AggregationBuilders.cardinality("a").field("user"),
            AggregationBuilders.terms("a").field("user").subAggregation(AggregationBuilders.cardinality("c").field("latency")),
            AggregationBuilders.percentiles("a").field("latency"),
            AggregationBuilders.terms("a").field("user").minDocCount(2),
            AggregationBuilders.histogram("a").field("latency").interval(10).hardBounds(new DoubleBounds(0.0, 50.0)),
            AggregationBuilders.sum("a").field("latency").missing(1)
        )) {
            for (QueryBuilder query : List.of(
                QueryBuilders.termQuery("user", "u1"),
                QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery("user", "u1", "u2")).mustNot(QueryBuilders.termQuery("latency", 1))
            )) {
                SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(query).aggregation(agg);
                assertReadsAddNothing(() -> searchWith(indices, source), agg + " " + query);
            }
        }
        // Each index's rows are read in the place of its count, and answer both.
        List<String> read = statementsOf(
            () -> searchWith(
                indices,
                new SearchSourceBuilder().size(0)
                    .query(QueryBuilders.boolQuery().filter(QueryBuilders.termsQuery("user", "u1", "u2")).mustNot(QueryBuilders.termQuery("latency", 1)))
                    .aggregation(AggregationBuilders.sum("a").field("latency"))
            )
        );
        assertEquals(read.toString(), indices.size(), read.size());
        assertTrue(read.toString(), read.stream().allMatch(InfinoAggregationOverSeveralTests::readsRows));
    }

    /** An index one row over the bound has its rows read only for a query that keeps few of them, beside a small one too. */
    public void testAnIndexPastTheRowBoundReadsOnlyTheFewRowsAQueryKeeps() {
        int bound = InfinoAggregationProcessor.MAX_WALKED_ROWS;
        Map<String, Integer> sizes = Map.of("over_several_at_bound", bound, "over_several_past_bound", bound + 1);
        Index small = new Index(WITH, "_na_");
        try {
            for (Map.Entry<String, Integer> table : sizes.entrySet()) {
                InfinoNative.dropTable(table.getKey());
                InfinoNative.ensureTable(table.getKey(), "{\"properties\":{\"user\":{\"type\":\"keyword\"},\"latency\":{\"type\":\"long\"}}}");
                index(table.getKey(), IntStream.range(0, table.getValue()).mapToObj(i -> "{\"user\":\"u" + i % USERS + "\",\"latency\":" + i + "}").toList());
            }
            List<AggregationBuilder> aggs = List.of(
                AggregationBuilders.cardinality("c").field("latency"),
                AggregationBuilders.terms("t").field("user").subAggregation(AggregationBuilders.cardinality("c").field("latency")),
                AggregationBuilders.terms("s").field("user").subAggregation(AggregationBuilders.sum("s").field("latency"))
            );
            for (String table : sizes.keySet()) {
                Index large = new Index(table, "_na_");
                for (List<Index> indices : List.of(List.of(large), List.of(small, large), List.of(large, small))) {
                    for (QueryBuilder query : List.of(QueryBuilders.matchAllQuery(), QueryBuilders.rangeQuery("latency").gte(1).lt(ROWS))) {
                        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(query);
                        aggs.forEach(source::aggregation);
                        List<String> statements = assertReadsAddNothing(() -> searchTables(indices, source), indices + " " + query);
                        boolean read = statements.stream().anyMatch(sql -> readsRows(sql) && sql.contains('"' + table + '"'));
                        assertEquals(statements.toString(), sizes.get(table) <= bound || query instanceof RangeQueryBuilder, read);
                    }
                }
                // Figures without groups, over rows counted from an index, are read from the rows of a small table alone.
                for (QueryBuilder query : List.of(QueryBuilders.matchAllQuery(), QueryBuilders.termQuery("user", "u1"))) {
                    SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(query).aggregation(AggregationBuilders.sum("s").field("latency"));
                    InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
                    List<String> statements = statementsOf(() -> searched[0] = searchTables(List.of(large, small), source)).stream()
                        .filter(sql -> sql.contains('"' + table + '"'))
                        .toList();
                    assertEquals(statements.toString(), List.of(sizes.get(table) <= bound), statements.stream().map(InfinoAggregationOverSeveralTests::readsRows).toList());
                    IntStream kept = IntStream.range(0, sizes.get(table)).filter(i -> query instanceof MatchAllQueryBuilder || i % USERS == 1);
                    IntStream beside = IntStream.range(0, ROWS).filter(i -> query instanceof MatchAllQueryBuilder || i % USERS == 1);
                    assertEquals(kept.asLongStream().sum() + beside.sum(), searched[0].response().getAggregations().<Sum>get("s").getValue(), 0);
                }
            }
        } finally {
            sizes.keySet().forEach(InfinoNative::dropTable);
        }
    }

    /** Rows are charged to the request breaker while a search holds them, and given back when it ends, even if it fails. */
    public void testRowsAreChargedToTheRequestBreaker() {
        List<Index> indices = List.of(new Index("over_several_a", "_na_"), new Index("over_several_b", "_na_"));
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .aggregation(AggregationBuilders.terms("t").field("user").subAggregation(AggregationBuilders.cardinality("c").field("latency")));
        long rowsOfOne = ROWS * (InfinoRowMemory.ROW_BYTES + 2L * InfinoRowMemory.VALUE_BYTES);
        CountingBreaker roomy = new CountingBreaker(Long.MAX_VALUE);
        withBreaker(roomy, () -> searchWith(indices, source));
        // The second index is read with the first's rows held.
        assertThat(roomy.most, greaterThan(InfinoAggregationProcessor.MAX_WALKED_BYTES + rowsOfOne));
        assertEquals(0, roomy.getUsed());

        // Room for one index but not two: the statements answer, and nothing stays charged.
        CountingBreaker tight = new CountingBreaker(InfinoAggregationProcessor.MAX_WALKED_BYTES + rowsOfOne);
        String expected = answerOf(searchWith(indices, source));
        InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
        withBreaker(tight, () -> searched[0] = searchWith(indices, source));
        assertEquals(expected, answerOf(searched[0]));
        assertThat(tight.most, greaterThan(0L));
        assertEquals("a search that is answered counts no trip", 0, tight.getTrippedCount());
        assertEquals(0, tight.getUsed());

        // A search that fails once rows are read.
        CountingBreaker failed = new CountingBreaker(Long.MAX_VALUE);
        SearchSourceBuilder failing = new SearchSourceBuilder().size(0)
            .aggregation(AggregationBuilders.terms("a").field("user").subAggregation(AggregationBuilders.max("m").field("latency")))
            .aggregation(AggregationBuilders.global("g").subAggregation(AggregationBuilders.cardinality("c").field("user")));
        withBreaker(failed, () -> expectThrows(IllegalArgumentException.class, () -> searchWith(indices, failing)));
        assertThat(failed.most, greaterThan(0L));
        assertEquals(0, failed.getUsed());
    }

    /** Where the node's breakers have no room left for the rows, the statements answer and neither the request breaker nor the parent counts a trip. */
    public void testRowsWithNoRoomInTheNodesBreakersCountNoTrip() {
        List<Index> indices = List.of(new Index("over_several_a", "_na_"), new Index("over_several_b", "_na_"));
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .aggregation(AggregationBuilders.terms("t").field("user").subAggregation(AggregationBuilders.cardinality("c").field("latency")));
        String expected = answerOf(searchWith(indices, source));
        for (String limited : List.of("indices.breaker.total.limit", "indices.breaker.request.limit")) {
            Settings settings = Settings.builder().put("indices.breaker.total.use_real_memory", false).put(limited, "1mb").build();
            CircuitBreakerService node = new HierarchyCircuitBreakerService(
                settings,
                List.of(),
                new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
            );
            withBreakers(node, () -> {
                List<String> statements = statementsOf(() -> assertEquals(expected, answerOf(searchWith(indices, source))));
                assertTrue(statements.toString(), statements.stream().noneMatch(InfinoAggregationOverSeveralTests::readsRows));
            });
            for (CircuitBreakerStats breaker : node.stats().getAllStats()) {
                assertEquals(limited + " " + breaker.getName(), 0, breaker.getTrippedCount());
            }
        }
    }

    /** What is remembered of a table's rows goes with the table: one built again by its name is read afresh, and no other table is forgotten. */
    public void testATableBuiltAgainIsNotTakenForTheOneDropped() {
        String table = "over_several_rebuilt";
        Index index = new Index(table, "_na_");
        String mapping = "{\"properties\":{\"body\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}";
        List<AggregationBuilder> aggs = List.of(
            AggregationBuilders.terms("n").field("n").subAggregation(AggregationBuilders.cardinality("c").field("body"))
        );
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(QueryBuilders.rangeQuery("n").gte(0));
        aggs.forEach(source::aggregation);
        int rows = 4_000;
        // Together past what is read of one table.
        String filler = "x".repeat(InfinoAggregationProcessor.MAX_WALKED_BYTES / rows);
        try {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, mapping);
            index(table, IntStream.range(0, rows).mapToObj(i -> "{\"n\":" + i % USERS + ",\"body\":\"" + i + filler + "\"}").toList());
            searchTables(List.of(index), source);
            InfinoSearch.Plan plan = InfinoSearch.plan(table, source, 0);
            InfinoSearch.Plan other = InfinoSearch.plan(WITH, source, 0);
            InfinoAggregationProcessor.rememberKeptTooMuch(new InfinoRowReads(aggs), plan);
            InfinoAggregationProcessor.rememberKeptTooMuch(new InfinoRowReads(aggs), other);
            assertTrue(statementsOf(() -> searchTables(List.of(index), source)).stream().noneMatch(InfinoAggregationOverSeveralTests::readsRows));

            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, mapping);
            index(table, IntStream.range(0, rows).mapToObj(i -> "{\"n\":" + i % USERS + ",\"body\":\"" + i + "\"}").toList());
            assertFalse(InfinoAggregationProcessor.keptTooMuch(new InfinoRowReads(aggs), plan));
            assertTrue(InfinoAggregationProcessor.keptTooMuch(new InfinoRowReads(aggs), other));
            List<String> again = statementsOf(() -> searchTables(List.of(index), source));
            assertTrue(again.toString(), again.stream().anyMatch(InfinoAggregationOverSeveralTests::readsRows));
        } finally {
            InfinoNative.dropTable(table);
            InfinoAggregationProcessor.forgetTable(WITH);
        }
    }

    /** When the rows of several indices pass what a search may keep, the next search does not read them again. */
    public void testRowsPastWhatASearchKeepsAreNotReadAgain() {
        int rows = InfinoAggregationProcessor.MAX_WALKED_ROWS;
        List<Index> indices = IntStream.range(0, 10).mapToObj(i -> new Index("over_several_kept_" + i, "_na_")).toList();
        String filler = "x".repeat(800);
        AggregationBuilder agg = AggregationBuilders.terms("n").field("n").subAggregation(AggregationBuilders.cardinality("c").field("body"));
        try {
            for (Index index : indices) {
                InfinoNative.dropTable(index.getName());
                InfinoNative.ensureTable(index.getName(), "{\"properties\":{\"body\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
                index(index.getName(), IntStream.range(0, rows).mapToObj(i -> "{\"n\":" + i % USERS + ",\"body\":\"" + i + filler + "\"}").toList());
            }
            // The first query is counted without a statement, so rows are read for the aggregation; under the second they replace the count.
            QueryBuilder counted = QueryBuilders.boolQuery().filter(QueryBuilders.existsQuery("body")).mustNot(QueryBuilders.termQuery("n", USERS));
            for (QueryBuilder query : List.of(QueryBuilders.matchAllQuery(), counted)) {
                SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(query).aggregation(agg);
                CountingBreaker breaker = new CountingBreaker(Long.MAX_VALUE);
                withBreaker(breaker, () -> {
                    for (int search = 0; search < 2; search++) {
                        InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
                        List<String> statements = statementsOf(() -> searched[0] = searchTables(indices, source));
                        if (search > 0) {
                            assertTrue(statements.toString(), statements.stream().noneMatch(InfinoAggregationOverSeveralTests::readsRows));
                        }
                        Terms n = searched[0].response().getAggregations().get("n");
                        assertEquals(USERS, n.getBuckets().size());
                        assertEquals(rows * (long) indices.size(), n.getBuckets().stream().mapToLong(Terms.Bucket::getDocCount).sum());
                    }
                });
                assertThat(breaker.most, greaterThan(0L));
                assertEquals(0, breaker.getUsed());
            }
            // Once remembered, an aggregation computed per index reads only its own columns, without the long ones.
            SearchSourceBuilder beside = new SearchSourceBuilder().size(0).query(counted).aggregation(agg).aggregation(AggregationBuilders.terms("own").field("n"));
            statementsOf(() -> searchTables(indices, beside));
            List<String> again = statementsOf(() -> searchTables(indices, beside));
            assertTrue(again.toString(), again.stream().anyMatch(InfinoAggregationOverSeveralTests::readsRows));
            assertTrue(again.toString(), again.stream().noneMatch(sql -> readsRows(sql) && sql.substring(0, sql.indexOf(" FROM ")).contains("body")));
            // A narrower query keeps fewer rows, so they are read.
            SearchSourceBuilder narrow = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("n", 1)).aggregation(agg);
            assertTrue(statementsOf(() -> searchTables(indices, narrow)).stream().anyMatch(InfinoAggregationOverSeveralTests::readsRows));
        } finally {
            indices.forEach(index -> InfinoNative.dropTable(index.getName()));
        }
    }

    /** Of searches that differ in their range alone and match more rows than one search keeps, only the first reads any. */
    public void testAMovingRangePastWhatASearchKeepsReadsNoRows() {
        int rows = InfinoAggregationProcessor.MAX_WALKED_ROWS - 96;
        int tables = InfinoAggregationProcessor.MAX_KEPT_ROWS / rows + 2;
        List<Index> indices = IntStream.range(0, tables).mapToObj(i -> new Index("over_several_moving_" + i, "_na_")).toList();
        AggregationBuilder users = AggregationBuilders.cardinality("users").field("user");
        try {
            for (Index index : indices) {
                InfinoNative.dropTable(index.getName());
                InfinoNative.ensureTable(index.getName(), "{\"properties\":{\"at\":{\"type\":\"long\"},\"user\":{\"type\":\"keyword\"}}}");
                index(index.getName(), IntStream.range(0, rows).mapToObj(i -> "{\"at\":" + i + ",\"user\":\"u" + i % USERS + "\"}").toList());
            }
            for (int from = 1; from < 4; from++) {
                SearchSourceBuilder wide = new SearchSourceBuilder().size(0).trackTotalHits(true).query(QueryBuilders.rangeQuery("at").gte(from)).aggregation(users);
                InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
                List<String> statements = statementsOf(() -> searched[0] = searchTables(indices, wide));
                assertTrue(statements.toString(), from == 1 || statements.stream().noneMatch(InfinoAggregationOverSeveralTests::readsRows));
                assertEquals(USERS, ((Cardinality) searched[0].response().getAggregations().get("users")).getValue());
                assertEquals((rows - from) * (long) tables, searched[0].response().getHits().getTotalHits().value());
            }
            // A range that keeps few rows of the same tables is still answered from them.
            SearchSourceBuilder narrow = new SearchSourceBuilder().size(0).query(QueryBuilders.rangeQuery("at").gte(rows - 20)).aggregation(users);
            List<String> statements = statementsOf(() -> searchTables(indices, narrow));
            assertTrue(statements.toString(), statements.stream().allMatch(InfinoAggregationOverSeveralTests::readsRows));
        } finally {
            indices.forEach(index -> InfinoNative.dropTable(index.getName()));
        }
    }

    /** Indices read in parallel pass what a search may keep by about one read at most. */
    public void testRowsReadAtOnceStayWithinWhatASearchKeeps() {
        int rows = InfinoAggregationProcessor.MAX_WALKED_ROWS;
        List<Index> indices = IntStream.range(0, 12).mapToObj(i -> new Index("over_several_at_once_" + i, "_na_")).toList();
        String filler = "x".repeat(800);
        ThreadPool pool = new TestThreadPool(
            getTestName(),
            InfinoPlugin.searchPool(Settings.builder().put("thread_pool." + InfinoPlugin.SEARCH_POOL + ".size", 4).build())
        );
        InfinoServices.bind(null, pool);
        try {
            for (Index index : indices) {
                InfinoNative.dropTable(index.getName());
                InfinoNative.ensureTable(index.getName(), "{\"properties\":{\"body\":{\"type\":\"keyword\"}}}");
                index(index.getName(), IntStream.range(0, rows).mapToObj(i -> "{\"body\":\"" + i + filler + "\"}").toList());
            }
            CountingBreaker breaker = new CountingBreaker(Long.MAX_VALUE);
            SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                .aggregation(AggregationBuilders.terms("b").field("body").subAggregation(AggregationBuilders.cardinality("c").field("body")));
            withBreaker(breaker, () -> searchTables(indices, source));
            assertThat(breaker.most, greaterThan(InfinoRowMemory.MAX_KEPT_BYTES / 2));
            assertThat(breaker.most, lessThan(InfinoRowMemory.MAX_KEPT_BYTES + 3L * InfinoAggregationProcessor.MAX_WALKED_BYTES / 2));
            assertEquals(0, breaker.getUsed());
        } finally {
            InfinoServices.bind(null, null);
            terminate(pool);
            indices.forEach(index -> InfinoNative.dropTable(index.getName()));
        }
    }

    /** When a large index sends the answer to a statement, the rows kept of the small ones are given back before it runs. */
    public void testRowsOfSmallIndicesAreNotHeldWhileAStatementAnswers() {
        String large = "over_several_large";
        List<Index> indices = List.of(new Index(WITH, "_na_"), new Index(large, "_na_"));
        try {
            InfinoNative.dropTable(large);
            InfinoNative.ensureTable(large, "{\"properties\":{\"user\":{\"type\":\"keyword\"},\"latency\":{\"type\":\"long\"}}}");
            index(
                large,
                IntStream.rangeClosed(0, InfinoAggregationProcessor.MAX_WALKED_ROWS + 1).mapToObj(i -> "{\"user\":\"u" + i % USERS + "\",\"latency\":" + i + "}").toList()
            );
            SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                .query(QueryBuilders.boolQuery().filter(QueryBuilders.existsQuery("user")).mustNot(QueryBuilders.termQuery("latency", 1)))
                .aggregation(AggregationBuilders.cardinality("c").field("user"));
            CountingBreaker breaker = new CountingBreaker(Long.MAX_VALUE);
            long[] held = { -1 };
            AbstractAppender atUnion = new AbstractAppender("at_union", null, null, true, Property.EMPTY_ARRAY) {
                @Override
                public void append(LogEvent event) {
                    if (event.getMessage().getFormattedMessage().contains("UNION ALL")) {
                        held[0] = breaker.getUsed();
                    }
                }
            };
            atUnion.start();
            Logger logger = LogManager.getLogger(InfinoNative.class);
            Loggers.addAppender(logger, atUnion);
            try {
                withBreaker(breaker, () -> assertTrue(statementsOf(() -> searchTables(indices, source)).stream().anyMatch(InfinoAggregationOverSeveralTests::readsRows)));
            } finally {
                Loggers.removeAppender(logger, atUnion);
                atUnion.stop();
            }
            assertEquals(0, held[0]);
        } finally {
            InfinoNative.dropTable(large);
        }
    }

    /** Rows are kept for an aggregation over every index only when one is computed from them. */
    public void testRowsAreKeptOnlyForWhatIsComputedFromThem() {
        InfinoSearch.Plan plan = InfinoSearch.plan(MULTI_A, new SearchSourceBuilder().size(0), System.currentTimeMillis());
        AggregationBuilder distinct = AggregationBuilders.cardinality("c").field("uid");
        for (AggregationBuilder kept : List.of(
            distinct,
            AggregationBuilders.terms("a").field("uid").subAggregation(distinct),
            AggregationBuilders.terms("a").field("uid").order(BucketOrder.aggregation("c", false)).subAggregation(distinct),
            AggregationBuilders.terms("a").field("tags").subAggregation(distinct),
            AggregationBuilders.terms("a").field("uid").subAggregation(AggregationBuilders.terms("b").field("uid").subAggregation(distinct))
        )) {
            assertTrue(kept.toString(), new InfinoRowReads(List.of(kept)).any(plan, true));
        }
        for (AggregationBuilder left : List.of(
            AggregationBuilders.percentiles("a").field("uid"),
            AggregationBuilders.terms("a").field("uid").minDocCount(2).subAggregation(distinct),
            AggregationBuilders.terms("a").field("uid").subAggregation(AggregationBuilders.terms("b").field("uid").minDocCount(2).subAggregation(distinct)),
            AggregationBuilders.terms("a").field("uid").minDocCount(0).subAggregation(distinct),
            AggregationBuilders.terms("a")
                .field("uid")
                .subAggregation(AggregationBuilders.terms("b").field("uid").subAggregation(distinct))
                .subAggregation(AggregationBuilders.terms("d").field("uid").subAggregation(distinct)),
            // The same where the table does not have the field.
            AggregationBuilders.percentiles("a").field("ghost"),
            AggregationBuilders.terms("a").field("ghost").minDocCount(2).subAggregation(distinct)
        )) {
            assertFalse(left.toString(), new InfinoRowReads(List.of(left)).any(plan, true));
        }
        // One statement answers both, whether or not the rows answer one.
        assertFalse(new InfinoRowReads(List.of(distinct, AggregationBuilders.percentiles("p").field("n"))).any(plan, true));
        // The top level is computed from the rows even though the one under it is not.
        AggregationBuilder half = AggregationBuilders.terms("a").field("uid").subAggregation(AggregationBuilders.terms("b").field("uid").minDocCount(2));
        assertTrue(new InfinoRowReads(List.of(half)).any(plan, false));
        // The level below is computed from the rows even though a statement counts the top one.
        AggregationBuilder under = AggregationBuilders.terms("a")
            .field("uid")
            .minDocCount(2)
            .subAggregation(distinct)
            .subAggregation(AggregationBuilders.terms("b").field("uid"));
        assertTrue(new InfinoRowReads(List.of(under)).any(plan, false));
        assertFalse(new InfinoRowReads(List.of(under)).any(plan, true));
        // A query on the field itself keeps whole documents, whose values are all counted.
        InfinoSearch.Plan tagged = InfinoSearch.plan(
            MULTI_A,
            new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("tags", "red")),
            System.currentTimeMillis()
        );
        AggregationBuilder tags = AggregationBuilders.terms("a").field("tags");
        assertTrue(new InfinoRowReads(List.of(tags)).any(plan, false));
        assertTrue(new InfinoRowReads(List.of(tags)).any(tagged, false));
        assertEquals(Set.of("tags", "tags[]"), new InfinoRowReads(List.of(tags)).columns(tagged));
    }

    /** Each index is read once for its count and all its aggregations, one of them over the several-valued field the query names. */
    public void testAFieldOfSeveralValuesTheQueryNamesIsReadWithTheRest() {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .trackTotalHits(true)
            .query(QueryBuilders.termQuery("tags", "red"))
            .aggregation(AggregationBuilders.terms("t").field("tags"))
            .aggregation(AggregationBuilders.cardinality("c").field("uid"));
        InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
        List<Index> indices = List.of(new Index(MULTI_A, "_na_"), new Index(MULTI_B, "_na_"));
        List<String> sql = statementsOf(
            () -> searched[0] = InfinoSearch.search(indices, i -> i.getName(), i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
        );
        assertEquals(sql.toString(), 2, sql.size());
        // Of MULTI_A every document is red and every other one blue too; of MULTI_B every other one is red, and green.
        int half = (MULTI_ROWS + 1) / 2;
        assertEquals(MULTI_ROWS + half, searched[0].response().getHits().getTotalHits().value());
        Map<String, Long> counts = new HashMap<>();
        searched[0].response().getAggregations().<Terms>get("t").getBuckets().forEach(b -> counts.put(b.getKeyAsString(), b.getDocCount()));
        assertEquals(Map.of("red", (long) MULTI_ROWS + half, "blue", (long) half, "green", (long) half), counts);
    }

    /** Kept rows count for themselves and for each value, a list's one by one, and a string for its characters as Java stores them. */
    public void testKeptRowsAreCountedByTheHeapTheyTake() {
        int string = InfinoRowMemory.STRING_BYTES;
        assertEquals(string + 3, InfinoRowMemory.bytesBeside("ab\u00e9"));
        assertEquals(string + 6, InfinoRowMemory.bytesBeside("ab\u65e5"));
        assertEquals(0, InfinoRowMemory.bytesBeside(1L));
        assertEquals(2L * InfinoRowMemory.VALUE_BYTES + string + 1, InfinoRowMemory.bytesBeside(List.of(1L, "a")));
        assertEquals(5L * (InfinoRowMemory.ROW_BYTES + 2L * InfinoRowMemory.VALUE_BYTES), InfinoRowMemory.bytesOf(5, 2));
    }

    /** An index whose statistics rule the query out adds no statement to a cardinality over the rows of the others. */
    public void testACardinalityIsComputedFromTheRowsReadWhereAnotherIndexMatchesNone() {
        Index a = new Index("over_several_none_a", "_na_");
        Index b = new Index("over_several_none_b", "_na_");
        try {
            for (Index index : List.of(a, b)) {
                InfinoNative.dropTable(index.getName());
                InfinoNative.ensureTable(index.getName(), "{\"properties\":{\"n\":{\"type\":\"long\"}}}");
                int from = index == a ? 0 : 1_000;
                index(index.getName(), IntStream.range(from, from + USERS).mapToObj(n -> "{\"n\":" + n + "}").toList());
            }
            SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                .query(QueryBuilders.rangeQuery("n").gte(2).lte(100))
                .aggregation(AggregationBuilders.cardinality("c").field("n"));
            InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
            List<String> sql = statementsOf(
                () -> searched[0] = InfinoSearch.search(List.of(a, b), Index::getName, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
            );
            assertEquals(USERS - 2, searched[0].response().getAggregations().<InternalCardinality>get("c").getValue());
            assertEquals(sql.toString(), 1, sql.size());
        } finally {
            InfinoNative.dropTable(a.getName());
            InfinoNative.dropTable(b.getName());
        }
    }

    /**
     * A histogram of dates or numbers over several tables, alone or under terms that drop groups per
     * shard, is the statements' when computed from their rows, a table without the metrics' field too.
     */
    public void testAHistogramOverSeveralIsTheStatementsWhenComputedFromTheRows() {
        String[] tables = { "over_several_dates_a", "over_several_dates_b", "over_several_dates_c" };
        try {
            for (String table : tables) {
                boolean lacksC = table.equals(tables[2]);
                InfinoNative.dropTable(table);
                InfinoNative.ensureTable(
                    table,
                    "{\"properties\":{\"at\":{\"type\":\"date\"},\"p\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}" + (lacksC ? "" : ",\"c\":{\"type\":\"ip\"}") + "}}"
                );
                List<String> docs = new ArrayList<>();
                for (int i = 0; i < 80; i++) {
                    String at = rarely() ? "" : "\"at\":" + (1_700_000_000_000L + randomLongBetween(0, TimeUnit.DAYS.toMillis(3))) + ",";
                    String c = lacksC || rarely() ? "" : "\"c\":\"10.0.0." + randomInt(9) + "\",";
                    docs.add("{" + at + c + "\"p\":\"p" + randomInt(6) + "\",\"n\":" + randomIntBetween(-5, 5) + "}");
                }
                index(table, docs);
            }
            for (int minimum : new int[] { 0, 1, 3 }) {
                for (AggregationBuilder agg : List.of(
                    AggregationBuilders.dateHistogram("a").field("at").fixedInterval(DateHistogramInterval.hours(5)).minDocCount(minimum),
                    AggregationBuilders.dateHistogram("a")
                        .field("at")
                        .calendarInterval(DateHistogramInterval.DAY)
                        .timeZone(ZoneId.of("Asia/Kolkata"))
                        .minDocCount(minimum),
                    AggregationBuilders.histogram("a").field("n").interval(3).offset(1).minDocCount(minimum)
                )) {
                    agg.subAggregation(AggregationBuilders.cardinality("dc").field("c"))
                        .subAggregation(AggregationBuilders.stats("s").field("n"))
                        .subAggregation(AggregationBuilders.stats("when").field("at"));
                    for (AggregationBuilder whole : List.of(agg, AggregationBuilders.terms("a").field("p").size(3).shardSize(3).subAggregation(agg))) {
                        InternalAggregations[] answers = new InternalAggregations[1];
                        assertEquals("one read a table", tables.length, statementsOf(() -> answers[0] = over(whole, true, tables)).size());
                        MultiBucketsAggregation walked = answers[0].get("a");
                        assertFalse(walked.getBuckets().isEmpty());
                        assertEquals(whole.toString(), over(whole, tables).<MultiBucketsAggregation>get("a"), walked);
                    }
                }
            }
        } finally {
            for (String t : tables) {
                InfinoNative.dropTable(t);
            }
        }
    }

    /** Over several indices, rows are read first only for aggregations computed from them: any other runs the statements it did. */
    public void testNoRowsAreReadForAggregationsTheyCannotAnswer() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        List<AggregationBuilder> unanswered = List.of(
            AggregationBuilders.percentiles("a").field("n"),
            AggregationBuilders.terms("a").field("uid").minDocCount(2).subAggregation(AggregationBuilders.cardinality("c").field("uid")),
            AggregationBuilders.terms("a").field("ghost").subAggregation(AggregationBuilders.cardinality("c").field("uid")),
            AggregationBuilders.terms("a")
                .field("uid")
                .subAggregation(AggregationBuilders.cardinality("c").field("uid"))
                .subAggregation(AggregationBuilders.terms("b").field("uid"))
                .subAggregation(AggregationBuilders.terms("d").field("uid"))
        );
        for (AggregationBuilder agg : unanswered) {
            // The first two are counted without a statement, so a read could only be for the aggregation. Under the last,
            // rows without the field may still be read in place of the count, since another index may map it.
            for (QueryBuilder query : new QueryBuilder[] { null, QueryBuilders.matchAllQuery(), QueryBuilders.existsQuery("uid") }) {
                if (query instanceof ExistsQueryBuilder && agg instanceof TermsAggregationBuilder t && t.field().equals("ghost")) {
                    continue;
                }
                SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(query).aggregation(agg);
                List<String> statements = statementsOf(
                    () -> InfinoSearch.search(List.of(a, b), tables::get, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
                );
                // A level's groups are read up to the same limit as rows are.
                assertTrue(agg + " " + statements, statements.stream().noneMatch(sql -> readsRows(sql) && !sql.contains(" GROUP BY ")));
            }
        }
    }

    /** Aggregations that share an index's rows run no more statements together than each on its own. */
    public void testAggregationsTogetherRunNoMoreStatementsThanApart() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        List<AggregationBuilder> aggs = List.of(
            AggregationBuilders.terms("top").field("user").order(BucketOrder.aggregation("s", false)).subAggregation(AggregationBuilders.sum("s").field("latency")),
            AggregationBuilders.terms("ghost").field("user").subAggregation(AggregationBuilders.sum("s").field("ghost")),
            AggregationBuilders.terms("plain").field("user").subAggregation(AggregationBuilders.max("s").field("latency")),
            AggregationBuilders.histogram("hist").field("latency").interval(10).subAggregation(AggregationBuilders.cardinality("c").field("user")),
            AggregationBuilders.terms("distinct").field("user").subAggregation(AggregationBuilders.cardinality("c").field("latency")),
            AggregationBuilders.percentiles("p").field("latency")
        );
        for (List<Index> indices : List.of(List.of(a), List.of(a, b))) {
            for (QueryBuilder query : new QueryBuilder[] { null, QueryBuilders.termQuery("user", "u1") }) {
                int apart = 0;
                SearchSourceBuilder together = new SearchSourceBuilder().size(0).query(query);
                Map<String, String> alone = new HashMap<>();
                for (AggregationBuilder agg : aggs) {
                    InfinoSearch.Searched[] one = new InfinoSearch.Searched[1];
                    apart += statementsOf(() -> one[0] = searchWith(indices, new SearchSourceBuilder().size(0).query(query).aggregation(agg))).size();
                    alone.put(agg.getName(), Strings.toString(MediaTypeRegistry.JSON, one[0].response().getAggregations().<InternalAggregation>get(agg.getName())));
                    together.aggregation(agg);
                }
                InfinoSearch.Searched[] all = new InfinoSearch.Searched[1];
                List<String> statements = statementsOf(() -> all[0] = searchWith(indices, together));
                assertTrue(statements.size() + " over " + apart + ": " + statements, statements.size() <= apart);
                alone.forEach(
                    (name, answer) -> assertEquals(answer, Strings.toString(MediaTypeRegistry.JSON, all[0].response().getAggregations().<InternalAggregation>get(name)))
                );
            }
        }
    }

    /** Two aggregations of one index share one read of its rows. */
    public void testTwoAggregationsOfOneIndexShareItsRows() {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .aggregation(AggregationBuilders.terms("users").field("user").subAggregation(AggregationBuilders.sum("s").field("latency")))
            .aggregation(AggregationBuilders.terms("latencies").field("latency").subAggregation(AggregationBuilders.cardinality("c").field("user")));
        List<String> statements = statementsOf(() -> searchWith(List.of(new Index("over_several_a", "_na_")), source));
        assertEquals(statements.toString(), 1, statements.size());
    }

    /** Metrics of dates and whole numbers over small indices are computed from one read of each, with a query and without. */
    public void testMetricsOfDatesAreComputedFromTheRows() {
        String[] tables = { "over_several_figures_a", "over_several_figures_b" };
        List<Index> indices = Arrays.stream(tables).map(t -> new Index(t, "_na_")).toList();
        try {
            List<long[]> rows = new ArrayList<>();
            for (String table : tables) {
                InfinoNative.dropTable(table);
                InfinoNative.ensureTable(table, "{\"properties\":{\"at\":{\"type\":\"date\"},\"n\":{\"type\":\"long\"}}}");
                List<String> docs = new ArrayList<>();
                for (int i = 0; i < 40; i++) {
                    // Before 1970 too, and some documents without a date.
                    long at = randomLongBetween(-TimeUnit.DAYS.toMillis(9_000), TimeUnit.DAYS.toMillis(20_000));
                    boolean dated = i % 7 != 0;
                    docs.add("{" + (dated ? "\"at\":" + at + "," : "") + "\"n\":" + i + "}");
                    rows.add(dated ? new long[] { i, at } : new long[] { i });
                }
                index(table, docs);
            }
            // Every row, some, those without a date, and none.
            for (int[] range : new int[][] { null, { 5, 30 }, { 7, 7 }, { 100, 200 } }) {
                SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                    .query(range == null ? null : QueryBuilders.rangeQuery("n").gte(range[0]).lte(range[1]))
                    .aggregation(AggregationBuilders.min("min").field("at"))
                    .aggregation(AggregationBuilders.max("max").field("at"))
                    .aggregation(AggregationBuilders.stats("stats").field("at"))
                    .aggregation(AggregationBuilders.avg("avg").field("at"))
                    .aggregation(AggregationBuilders.sum("sum").field("n"));
                InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
                List<String> statements = statementsOf(() -> searched[0] = searchTables(indices, source));
                assertTrue(statements.toString(), statements.size() <= tables.length && statements.stream().allMatch(sql -> readsRows(sql)));

                List<long[]> kept = rows.stream().filter(row -> range == null || row[0] >= range[0] && row[0] <= range[1]).toList();
                LongSummaryStatistics at = kept.stream().filter(row -> row.length > 1).mapToLong(row -> row[1]).summaryStatistics();
                boolean none = at.getCount() == 0;
                Aggregations answer = searched[0].response().getAggregations();
                assertEquals(kept.size(), searched[0].response().getHits().getTotalHits().value());
                // Beside a page of hits, whose total is known before the metrics are computed.
                assertEquals(answerOf(searched[0]), answerOf(searchTables(indices, source.shallowCopy().size(5))));
                for (Index alone : indices) {
                    assertEquals(answerOf(searchTables(List.of(alone), source)), answerOf(searchTables(List.of(alone), source.shallowCopy().size(5))));
                }
                assertEquals(none ? Double.POSITIVE_INFINITY : at.getMin(), answer.<Min>get("min").getValue(), 0);
                assertEquals(none ? Double.NEGATIVE_INFINITY : at.getMax(), answer.<Max>get("max").getValue(), 0);
                assertEquals(at.getCount(), answer.<Stats>get("stats").getCount());
                assertEquals(at.getSum(), answer.<Stats>get("stats").getSum(), 0);
                assertEquals(none ? Double.NaN : (double) at.getSum() / at.getCount(), answer.<Avg>get("avg").getValue(), 0);
                assertEquals(kept.stream().mapToLong(row -> row[0]).sum(), answer.<Sum>get("sum").getValue(), 0);
            }
        } finally {
            for (String table : tables) {
                InfinoNative.dropTable(table);
            }
        }
    }

    /** Rows of long strings are read once, then left to the statements, with the same answers. */
    public void testLongStringsAreNotReadAgain() {
        String[] tables = { "over_several_wide_a", "over_several_wide_b" };
        Index a = new Index(tables[0], "_na_");
        Index b = new Index(tables[1], "_na_");
        try {
            for (String t : tables) {
                InfinoNative.dropTable(t);
                InfinoNative.ensureTable(t, "{\"properties\":{\"body\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
                List<String> rows = new ArrayList<>();
                for (int i = 0; i < 2 * ROWS; i++) {
                    rows.add("{\"n\":" + i % USERS + ",\"body\":\"" + (t + i).repeat(1_400) + "\"}");
                }
                index(t, rows);
            }
            SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                .aggregation(AggregationBuilders.terms("n").field("n").subAggregation(AggregationBuilders.cardinality("c").field("body")));
            for (int search = 0; search < 2; search++) {
                InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
                List<String> statements = statementsOf(
                    () -> searched[0] = InfinoSearch.search(List.of(a, b), Index::getName, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
                );
                boolean read = statements.stream().anyMatch(sql -> sql.contains("LIMIT " + (InfinoAggregationProcessor.MAX_WALKED_ROWS + 1)));
                assertEquals(statements.toString(), search == 0, read);
                Terms n = searched[0].response().getAggregations().get("n");
                assertEquals(USERS, n.getBuckets().size());
                for (Terms.Bucket bucket : n.getBuckets()) {
                    assertEquals(4L * ROWS / USERS, bucket.getAggregations().<InternalCardinality>get("c").getValue());
                }
            }
        } finally {
            for (String t : tables) {
                InfinoNative.dropTable(t);
            }
        }
    }

    private static InfinoSearch.Searched searchWith(List<Index> indices, SearchSourceBuilder source) {
        return InfinoSearch.search(indices, i -> WITH, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime());
    }

    /** A search of {@code indices}, each its own table. */
    private static InfinoSearch.Searched searchTables(List<Index> indices, SearchSourceBuilder source) {
        return InfinoSearch.search(indices, Index::getName, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime());
    }

    /** Whether {@code sql} reads an index's rows to compute aggregations from. */
    private static boolean readsRows(String sql) {
        return sql.contains("LIMIT " + (InfinoAggregationProcessor.MAX_WALKED_ROWS + 1));
    }

    private static String answerOf(InfinoSearch.Searched searched) {
        return searched.response().getHits().getTotalHits() + Strings.toString(MediaTypeRegistry.JSON, searched.response().getAggregations());
    }

    /** How many tables {@code statements} read, one for each branch of a union. */
    private static int tablesRead(List<String> statements) {
        return statements.stream().mapToInt(sql -> sql.split("FROM \"", -1).length - 1).sum();
    }

    /** Checks that {@code search} scans no more tables than it does with row reading off, with the same answer; returns its statements. */
    private static List<String> assertReadsAddNothing(Supplier<InfinoSearch.Searched> search, String what) {
        InfinoSearch.Searched[] answers = new InfinoSearch.Searched[2];
        List<String> statements = statementsOf(() -> answers[0] = search.get());
        List<List<String>> unread = new ArrayList<>();
        withBreaker(new CountingBreaker(0), () -> unread.add(statementsOf(() -> answers[1] = search.get())));
        assertTrue(what + " " + unread, unread.get(0).stream().noneMatch(InfinoAggregationOverSeveralTests::readsRows));
        assertTrue(what + " " + statements + " against " + unread, tablesRead(statements) <= tablesRead(unread.get(0)));
        assertEquals(what, answerOf(answers[1]), answerOf(answers[0]));
        return statements;
    }

    private static void withBreaker(CircuitBreaker breaker, Runnable body) {
        withBreakers(new NoneCircuitBreakerService() {
            @Override
            public CircuitBreaker getBreaker(String name) {
                return breaker;
            }

            @Override
            public AllCircuitBreakerStats stats() {
                return new AllCircuitBreakerStats(
                    new CircuitBreakerStats[] {
                        new CircuitBreakerStats(CircuitBreaker.REQUEST, breaker.getLimit(), breaker.getUsed(), breaker.getOverhead(), breaker.getTrippedCount()) }
                );
            }
        }, body);
    }

    private static void withBreakers(CircuitBreakerService service, Runnable body) {
        CircuitBreakerService was = InfinoServices.breakers();
        InfinoServices.breakers(service);
        try {
            body.run();
        } finally {
            InfinoServices.breakers(was);
        }
    }

    /** A breaker of {@code limit} bytes that remembers the most it held. */
    private static final class CountingBreaker extends NoopCircuitBreaker {
        private final long limit;
        private long used;
        private long tripped;
        private long most;

        CountingBreaker(long limit) {
            super(CircuitBreaker.REQUEST);
            this.limit = limit;
        }

        @Override
        public synchronized double addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (used + bytes > limit) {
                tripped++;
                throw new CircuitBreakingException(label, bytes, limit, Durability.TRANSIENT);
            }
            return addWithoutBreaking(bytes);
        }

        @Override
        public synchronized long addWithoutBreaking(long bytes) {
            used += bytes;
            most = Math.max(most, used);
            return used;
        }

        @Override
        public synchronized long getUsed() {
            return used;
        }

        @Override
        public long getLimit() {
            return limit;
        }

        @Override
        public double getOverhead() {
            return 1.0;
        }

        @Override
        public synchronized long getTrippedCount() {
            return tripped;
        }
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

    private static long cardinality(String... tables) {
        return ((InternalCardinality) over(AggregationBuilders.cardinality("c").field("user"), tables).get("c")).getValue();
    }

    private static double median(String... tables) {
        return ((InternalTDigestPercentiles) over(AggregationBuilders.percentiles("p").field("latency").percentiles(MEDIAN), tables).get("p"))
            .percentile(MEDIAN);
    }

    /** A terms script over several tables reads only the columns it names, not every column of every table. */
    public void testAScriptReadsOnlyTheColumnsItNames() {
        AggregationBuilder agg = AggregationBuilders.terms("t")
            .script(new Script("doc['user'].value + ':'"))
            .subAggregation(AggregationBuilders.cardinality("c").field("user"));
        Set<String> read = InfinoAggregationProcessor.columnsRead(List.of(agg), InfinoNative.columns(WITH), System.currentTimeMillis());
        assertNotNull(read);
        assertTrue(read.contains("user"));
        assertFalse(read.contains("latency"));
    }

    public void testAFieldTheFirstIndexDoesNotMapIsReadFromTheOthers() {
        assertEquals(USERS, cardinality(WITH));
        // Planned against the first table's columns, the field read as unmapped in every table: 0.
        assertEquals(USERS, cardinality(WITHOUT, WITH));
        assertEquals(USERS, cardinality(WITH, WITHOUT));
        double alone = median(WITH);
        assertEquals(alone, median(WITHOUT, WITH), 0);
        assertEquals(alone, median(WITH, WITHOUT), 0);
    }

    /** A field named as a column of the plugin's own (a hit's score, its source) is read like any other. */
    public void testAFieldNamedLikeAnOwnColumnIsReadFromEveryIndex() {
        String mapping = "{\"properties\":{\"kind\":{\"type\":\"keyword\"},\"score\":{\"type\":\"long\"},\"source\":{\"type\":\"keyword\"}}}";
        List<String> tables = List.of("over_several_own_a", "over_several_own_b");
        try {
            for (String table : tables) {
                InfinoNative.dropTable(table);
                InfinoNative.ensureTable(table, mapping);
                index(table, List.of("{\"kind\":\"x\",\"score\":3,\"source\":\"s\"}", "{\"kind\":\"x\",\"score\":4,\"source\":\"t\"}"));
            }
            String[] both = tables.toArray(new String[0]);
            // The percentiles read the indices as one.
            AggregationBuilder median = AggregationBuilders.percentiles("m").field("score").percentiles(50);
            Terms kinds = over(AggregationBuilders.terms("k").field("kind").subAggregation(AggregationBuilders.sum("s").field("score")).subAggregation(median), both).get("k");
            assertEquals(14, ((Sum) kinds.getBuckets().get(0).getAggregations().get("s")).getValue(), 0);
            for (String field : List.of("score", "source")) {
                Terms values = over(AggregationBuilders.terms("k").field(field).subAggregation(AggregationBuilders.cardinality("c").field("kind")), both).get("k");
                assertEquals(field, List.of(2L, 2L), values.getBuckets().stream().map(Terms.Bucket::getDocCount).toList());
            }
        } finally {
            tables.forEach(InfinoNative::dropTable);
        }
    }

    /** One date past what nanoseconds hold (1677 to 2262) leaves the buckets of the others, and its own, as they are. */
    public void testADateHistogramTakesAnyDate() {
        String table = "over_several_far_dates";
        try {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, "{\"properties\":{\"at\":{\"type\":\"date\"}}}");
            index(table, List.of("{\"at\":\"1600-01-01\"}", "{\"at\":\"2024-01-01\"}", "{\"at\":\"9999-12-31\"}"));
            Supplier<DateHistogramAggregationBuilder> dates = () -> AggregationBuilders.dateHistogram("d").field("at").minDocCount(1);
            for (AggregationBuilder agg : List.of(
                dates.get().fixedInterval(DateHistogramInterval.DAY),
                dates.get().fixedInterval(DateHistogramInterval.minutes(30)),
                dates.get().calendarInterval(DateHistogramInterval.DAY),
                dates.get().fixedInterval(DateHistogramInterval.DAY).timeZone(ZoneId.of("Asia/Kolkata"))
            )) {
                Histogram days = over(agg, table, WITHOUT).get("d");
                assertEquals(agg.toString(), 3, days.getBuckets().size());
            }
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    public void testAFieldMappedAsDifferentKindsIsRefused() {
        InfinoAggregationProcessor.Unsupported e = expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> cardinality(WITH, USER_LONG));
        assertEquals("[infino] aggregation [c] on [user] over several indices that map it as different types is not served", e.getMessage());
        e = expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> cardinality(USER_LONG, WITH));
        assertEquals("[infino] aggregation [c] on [user] over several indices that map it as different types is not served", e.getMessage());
        // Under a bucket too.
        e = expectThrows(
            InfinoAggregationProcessor.Unsupported.class,
            () -> over(AggregationBuilders.terms("t").field("other").subAggregation(AggregationBuilders.cardinality("c").field("user")), WITH, USER_LONG)
        );
        assertEquals("[infino] aggregation [c] on [user] over several indices that map it as different types is not served", e.getMessage());
        // A field of different kinds that the aggregations do not read is no reason to refuse.
        assertEquals(MEDIAN, median(WITH, USER_LONG), 1);
    }

    /** A point's column is text, so it is read as one with another index's keyword column. */
    public void testAPointInOneIndexAndAKeywordInAnotherAreOneKind() {
        String point = "over_several_point";
        String keyword = "over_several_point_keyword";
        try {
            InfinoNative.dropTable(point);
            InfinoNative.dropTable(keyword);
            InfinoNative.ensureTable(point, "{\"properties\":{\"user\":{\"type\":\"geo_point\"}}}");
            InfinoNative.ensureTable(keyword, "{\"properties\":{\"user\":{\"type\":\"keyword\"}}}");
            index(point, List.of("{\"user\":\"1.5,2.5\"}", "{\"user\":\"3.5,4.5\"}"));
            index(keyword, List.of("{\"user\":\"a\"}", "{\"user\":\"a\"}"));
            assertEquals(3, cardinality(point, keyword));
            assertEquals(3, cardinality(keyword, point));
        } finally {
            InfinoNative.dropTable(point);
            InfinoNative.dropTable(keyword);
        }
    }

    /**
     * An index the search reads no row of (the security plugin's own) takes no
     * part in an aggregation over several indices read as one: its columns
     * would join the union's, so here its long {@code user} would meet the
     * others' keyword one and refuse the cardinality.
     */
    public void testAnIndexReadOfNoRowTakesNoPartOverSeveral() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Index unread = new Index("over_several_unread", "_na_");
        Map<Index, String> tables = Map.of(a, WITH, b, WITHOUT, unread, USER_LONG);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.cardinality("c").field("user"));
        InfinoSearch.Searched searched = InfinoSearch.search(
            List.of(a, b, unread),
            tables::get,
            index -> index.equals(unread) ? InfinoAccess.NO_ROWS : InfinoAccess.NONE,
            source,
            null,
            null,
            null,
            true,
            null,
            System.nanoTime()
        );
        InternalCardinality c = searched.response().getAggregations().get("c");
        assertEquals(USERS, c.getValue());
    }

    /** Percentiles over several indices read only those holding a document the query keeps, and answer as over them all. */
    public void testAnIndexTheQueryKeepsNoDocumentOfIsNotRead() {
        List<Index> all = List.of(WITH, WITHOUT, LATENCY_INT).stream().map(t -> new Index(t, "_na_")).toList();
        for (Map.Entry<Integer, Integer> kept : Map.of(0, 2, ROWS, 1, 2 * ROWS, 0).entrySet()) {
            SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                .query(QueryBuilders.rangeQuery("latency").gte(kept.getKey()))
                .aggregation(AggregationBuilders.percentiles("p").field("latency").percentiles(100));
            InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
            List<String> statements = statementsOf(() -> searched[0] = searchTables(all, source));
            String digest = statements.stream().filter(sql -> sql.contains("UNION ALL")).findFirst().orElse("");
            assertEquals(statements.toString(), kept.getValue() > 1, !digest.isEmpty());
            assertFalse(digest, digest.contains(WITHOUT));
            double most = searched[0].response().getAggregations().<InternalTDigestPercentiles>get("p").percentile(100);
            assertEquals(kept.getValue() == 0 ? Double.NaN : ROWS, most, 0);
        }
    }

    /** Terms under terms are ranked without a window statement, equal counts by the key's own order: an address by its bytes, not its text. */
    public void testTermsUnderTermsAreRankedWithoutAWindow() {
        Index index = new Index("over_several_nested_terms", "_na_");
        String mapping = "{\"properties\":{\"s\":{\"type\":\"ip\"},\"d\":{\"type\":\"ip\"},\"k\":{\"type\":\"keyword\"},\"l\":{\"type\":\"long\"},\"n\":{\"type\":\"long\"}}}";
        // Under each source: 9 twice; 2 and 10 once each, which tie, and sort the other way as text.
        List<String> rows = new ArrayList<>();
        for (int s = 1; s <= 3; s++) {
            for (int v : new int[] { 10, 9, 2, 9 }) {
                rows.add("{\"s\":\"10.0.0." + s + "\",\"d\":\"10.0.0." + v + "\",\"k\":\"" + v + "\",\"l\":" + v + ",\"n\":" + v + "}");
            }
            rows.add("{\"s\":\"10.0.0." + s + "\",\"n\":1}");
        }
        Map<String, List<String>> expected = Map.of(
            "d", List.of("10.0.0.9 2", "10.0.0.2 1"),
            "k", List.of("9 2", "10 1"),
            "l", List.of("9 2", "2 1")
        );
        try {
            InfinoNative.dropTable(index.getName());
            InfinoNative.ensureTable(index.getName(), mapping);
            index(index.getName(), rows);
            expected.forEach((field, buckets) -> {
                // The sum beside the inner level keeps the two levels from being read as one.
                SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(
                    AggregationBuilders.terms("s").field("s").subAggregation(AggregationBuilders.sum("n").field("n")).subAggregation(AggregationBuilders.terms("in").field(field).size(2))
                );
                InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
                List<List<String>> statements = new ArrayList<>();
                // No room to keep rows, so statements answer.
                withBreaker(new CountingBreaker(0), () -> statements.add(statementsOf(() -> searched[0] = searchTables(List.of(index), source))));
                assertTrue(statements.toString(), statements.get(0).stream().noneMatch(sql -> sql.contains("ROW_NUMBER()")));
                Terms sources = searched[0].response().getAggregations().get("s");
                assertEquals(List.of("10.0.0.1", "10.0.0.2", "10.0.0.3"), sources.getBuckets().stream().map(b -> b.getKeyAsString()).toList());
                for (Terms.Bucket under : sources.getBuckets()) {
                    Terms in = under.getAggregations().get("in");
                    assertEquals(field, buckets, in.getBuckets().stream().map(b -> b.getKeyAsString() + " " + b.getDocCount()).toList());
                    assertEquals(field, 1, in.getSumOfOtherDocCounts());
                    assertEquals(31, under.getAggregations().<Sum>get("n").getValue(), 0);
                }
            });
        } finally {
            InfinoNative.dropTable(index.getName());
        }
    }

    /** Longs that round to one double are different parents: each bucket has only its own rows' buckets under it, at every depth. */
    public void testNestedLevelsKeepLongsPastDoublePrecisionApart() {
        for (long near : new long[] { 1L << 53, -(1L << 53) - 4, 1L << 62, Long.MAX_VALUE - 3, Long.MIN_VALUE }) {
            assertNestedLongsStayApart(near);
        }
    }

    /** Nested terms over the longs from {@code near} to {@code near + 3} count each row under its own keys. */
    private static void assertNestedLongsStayApart(long near) {
        Index index = new Index("over_several_long_keys", "_na_");
        try {
            InfinoNative.dropTable(index.getName());
            InfinoNative.ensureTable(index.getName(), "{\"properties\":{\"v\":{\"type\":\"long\"},\"w\":{\"type\":\"long\"},\"k\":{\"type\":\"keyword\"}}}");
            List<String> rows = new ArrayList<>();
            Map<String, Long> expected = new TreeMap<>();
            for (int i = 0; i < 60; i++) {
                long v = near + randomIntBetween(0, 3);
                long w = near + randomIntBetween(0, 3);
                String k = "k" + randomIntBetween(0, 2);
                rows.add("{\"v\":" + v + ",\"w\":" + w + ",\"k\":\"" + k + "\"}");
                expected.merge(v + "/" + w + "/" + k, 1L, Long::sum);
            }
            index(index.getName(), rows);
            SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                .aggregation(
                    AggregationBuilders.terms("v")
                        .field("v")
                        .subAggregation(AggregationBuilders.terms("w").field("w").subAggregation(AggregationBuilders.terms("k").field("k")))
                );
            InfinoSearch.Searched searched = InfinoSearch.search(
                List.of(index),
                Index::getName,
                i -> InfinoAccess.NONE,
                source,
                null,
                null,
                null,
                true,
                null,
                System.nanoTime()
            );
            Map<String, Long> counted = new TreeMap<>();
            Terms parents = searched.response().getAggregations().get("v");
            for (Terms.Bucket v : parents.getBuckets()) {
                Terms children = v.getAggregations().get("w");
                for (Terms.Bucket w : children.getBuckets()) {
                    Terms leaves = w.getAggregations().get("k");
                    for (Terms.Bucket k : leaves.getBuckets()) {
                        counted.merge(v.getKeyAsString() + "/" + w.getKeyAsString() + "/" + k.getKeyAsString(), k.getDocCount(), Long::sum);
                    }
                }
            }
            assertEquals("keys from " + near, expected, counted);
        } finally {
            InfinoNative.dropTable(index.getName());
        }
    }

    /** Under a group, the terms no document holds are those of the indices with a document in the group, as a stock shard lists only its own. */
    public void testTermsWithoutARowAreOfTheIndicesHoldingTheGroup() {
        Map<Index, List<String>> rows = new LinkedHashMap<>();
        rows.put(new Index("over_several_zero_a", "_na_"), List.of("{\"g\":\"x\",\"k\":\"k0\",\"n\":1}", "{\"g\":\"x\",\"k\":\"k5\"}", "{\"g\":\"z\",\"k\":\"k0\"}"));
        rows.put(new Index("over_several_zero_b", "_na_"), List.of("{\"g\":\"y\",\"k\":\"k1\"}", "{\"g\":\"y\",\"k\":\"k4\"}", "{\"g\":\"z\",\"k\":\"k4\"}"));
        try {
            rows.forEach((index, documents) -> {
                InfinoNative.dropTable(index.getName());
                InfinoNative.ensureTable(index.getName(), "{\"properties\":{\"g\":{\"type\":\"keyword\"},\"k\":{\"type\":\"keyword\"}}}");
                index(index.getName(), documents);
            });
            TermsAggregationBuilder keys = AggregationBuilders.terms("k").field("k").minDocCount(0);
            SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.terms("g").field("g").order(BucketOrder.key(true)).subAggregation(keys));
            Function<SearchSourceBuilder, Aggregations> search = of -> InfinoSearch.search(List.copyOf(rows.keySet()), Index::getName, index -> InfinoAccess.NONE, of, null, null, null, true, null, System.nanoTime()).response().getAggregations();
            // A minimum is held against the indices' sum, and each index still lists its own terms.
            for (int minimum : List.of(1, 2)) {
                ((TermsAggregationBuilder) source.aggregations().getAggregatorFactories().iterator().next()).minDocCount(minimum);
                Terms groups = search.apply(source).get("g");
                List<String> found = new ArrayList<>();
                for (Terms.Bucket group : groups.getBuckets()) {
                    Terms terms = group.getAggregations().get("k");
                    terms.getBuckets().forEach(term -> found.add(group.getKeyAsString() + " " + term.getKeyAsString() + " " + term.getDocCount()));
                }
                assertEquals(List.of("x k0 1", "x k5 1", "y k1 1", "y k4 1", "z k0 1", "z k4 1", "z k1 0", "z k5 0"), found);
            }
            // A distinct count has the indices read as one, which does not tell those of a group, nor those that map a range's field.
            keys.subAggregation(AggregationBuilders.cardinality("c").field("g"));
            SearchSourceBuilder ranged = new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.range("r").field("n").addUnboundedTo(3).subAggregation(keys));
            for (SearchSourceBuilder grouped : List.of(source, ranged)) {
                Exception refused = expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> search.apply(grouped));
                assertTrue(refused.getMessage(), refused.getMessage().contains("aggregation [k] with min_doc_count 0 under another's buckets"));
            }
            // At the top, and in a filter there, every index lists its terms, those of the documents the query leaves out too.
            SearchSourceBuilder top = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("g", "z")).aggregation(keys);
            top.aggregation(AggregationBuilders.filter("f", QueryBuilders.termQuery("g", "z")).subAggregation(keys));
            Aggregations answer = search.apply(top);
            for (Aggregations level : List.of(answer, answer.<Filter>get("f").getAggregations())) {
                assertEquals(List.of("k0 1", "k4 1", "k1 0", "k5 0"), level.<Terms>get("k").getBuckets().stream().map(term -> term.getKeyAsString() + " " + term.getDocCount()).toList());
            }
            // An index none of whose documents the query keeps lists its terms as well.
            Terms ofOne = search.apply(new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("g", "x")).aggregation(keys)).get("k");
            assertEquals(List.of("k0 1", "k5 1", "k1 0", "k4 0"), ofOne.getBuckets().stream().map(term -> term.getKeyAsString() + " " + term.getDocCount()).toList());
        } finally {
            rows.keySet().forEach(index -> InfinoNative.dropTable(index.getName()));
        }
    }

    /**
     * A minimum document count applies to a bucket's documents in every index
     * together: a search over several indices answers as one over an index
     * holding all their rows, whichever levels ask for a minimum.
     */
    public void testAMinimumCountAppliesToTheDocumentsOfEveryIndex() {
        List<Index> parts = List.of(new Index("over_several_min_a", "_na_"), new Index("over_several_min_b", "_na_"), new Index("over_several_min_c", "_na_"));
        Index whole = new Index("over_several_min_all", "_na_");
        List<Index> created = new ArrayList<>(parts);
        created.add(whole);
        try {
            List<String> all = new ArrayList<>();
            for (Index index : created) {
                InfinoNative.dropTable(index.getName());
                InfinoNative.ensureTable(
                    index.getName(),
                    "{\"properties\":{\"k\":{\"type\":\"keyword\"},\"v\":{\"type\":\"long\"},\"tags\":{\"type\":\"keyword\"},\"at\":{\"type\":\"date\"}}}"
                );
            }
            for (Index part : parts) {
                List<String> rows = new ArrayList<>();
                for (int i = randomIntBetween(1, 12); i > 0; i--) {
                    rows.add(
                        "{\"k\":\"k" + randomIntBetween(0, 6) + "\",\"v\":" + randomIntBetween(0, 60) + ",\"tags\":[\"t" + randomIntBetween(0, 4) + "\",\"t"
                            + randomIntBetween(0, 4) + "\"],\"at\":" + randomIntBetween(0, 6) * 86_400_000L + "}"
                    );
                }
                index(part.getName(), rows);
                all.addAll(rows);
            }
            index(whole.getName(), all);
            for (int round = 0; round < 60; round++) {
                AggregationBuilder agg = minimumCounted("outer");
                if (randomBoolean()) {
                    AggregationBuilder inner = minimumCounted("inner");
                    if (inner instanceof TermsAggregationBuilder t && t.minDocCount() == 0) {
                        // Under a group, each index lists only its own terms (testTermsWithoutARowAreOfTheIndicesHoldingTheGroup).
                        t.minDocCount(1);
                    }
                    agg.subAggregation(inner);
                }
                if (randomBoolean()) {
                    agg.subAggregation(AggregationBuilders.sum("s").field("v"));
                }
                if (randomIntBetween(0, 3) == 0) {
                    agg.subAggregation(AggregationBuilders.cardinality("c").field("k"));
                }
                SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(agg);
                if (randomBoolean()) {
                    source.query(QueryBuilders.rangeQuery("v").gte(randomIntBetween(0, 30)));
                }
                assertEquals(source.toString(), aggregationsOf(List.of(whole), source), aggregationsOf(parts, source));
            }
        } finally {
            for (Index index : created) {
                InfinoNative.dropTable(index.getName());
            }
        }
    }

    /** The bucket limits count the buckets that reach the minimum over every index, not each index's own. */
    public void testBucketLimitsCountOnlyBucketsThatReachTheMinimum() {
        int most = 1_000;
        int tooMany = InfinoSearch.maxBuckets() + 1;
        Index a = new Index("over_several_most_a", "_na_");
        Index b = new Index("over_several_most_b", "_na_");
        try {
            for (Index index : List.of(a, b)) {
                InfinoNative.dropTable(index.getName());
                InfinoNative.ensureTable(index.getName(), "{\"properties\":{\"v\":{\"type\":\"long\"}}}");
            }
            List<String> rows = new ArrayList<>();
            for (int v = 0; v < tooMany; v++) {
                rows.add("{\"v\":" + v + "}");
            }
            index(a.getName(), rows);
            index(b.getName(), List.of("{\"v\":7}"));
            AggregationBuilder h = AggregationBuilders.histogram("h").field("v").interval(1).minDocCount(2);
            assertEquals(
                "{\"aggregations\":{\"h\":{\"buckets\":[{\"key\":7.0,\"doc_count\":2,\"t\":{\"doc_count_error_upper_bound\":0,\"sum_other_doc_count\":0,"
                    + "\"buckets\":[{\"key\":7,\"doc_count\":2}]}}]}}}",
                aggregationsOf(List.of(a, b), new SearchSourceBuilder().size(0).aggregation(h.subAggregation(AggregationBuilders.terms("t").field("v"))))
            );
            // What is under the buckets that reach it is read without the many others.
            index(b.getName(), rows.subList(0, most));
            Histogram reached = InfinoSearch.search(List.of(a, b), Index::getName, index -> InfinoAccess.NONE, new SearchSourceBuilder().size(0).aggregation(h), null, null, null, true, null, System.nanoTime())
                .response()
                .getAggregations()
                .get("h");
            assertEquals(most, reached.getBuckets().size());
            reached.getBuckets().forEach(bucket -> assertEquals(bucket.getDocCount(), ((Terms) bucket.getAggregations().get("t")).getBuckets().get(0).getDocCount()));
            // Buckets that do reach it are still limited.
            index(b.getName(), rows.subList(most, tooMany));
            Exception e = expectThrows(
                MultiBucketConsumerService.TooManyBucketsException.class,
                () -> aggregationsOf(List.of(a, b), new SearchSourceBuilder().size(0).aggregation(h))
            );
            assertTrue(e.getMessage(), e.getMessage().contains("Trying to create too many buckets"));
        } finally {
            InfinoNative.dropTable(a.getName());
            InfinoNative.dropTable(b.getName());
        }
    }

    /** A terms level with a minimum count answers as stock's shards and reduce do, its other count under a cut included. */
    public void testAMinimumCountUnderASizeCutCountsOtherAsStock() {
        List<Index> parts = List.of(new Index("over_several_cut_a", "_na_"), new Index("over_several_cut_b", "_na_"), new Index("over_several_cut_none", "_na_"));
        try {
            List<Map<Long, Long>> counts = new ArrayList<>();
            for (Index part : parts) {
                InfinoNative.dropTable(part.getName());
                InfinoNative.ensureTable(part.getName(), "{\"properties\":{\"v\":{\"type\":\"long\"}}}");
                Map<Long, Long> held = new HashMap<>();
                List<String> rows = new ArrayList<>();
                for (int i = part.getName().endsWith("none") ? 0 : 60; i > 0; i--) {
                    long v = Math.min(randomIntBetween(0, 14), randomIntBetween(0, 14));
                    held.merge(v, 1L, Long::sum);
                    rows.add("{\"v\":" + v + "}");
                }
                if (!rows.isEmpty()) {
                    index(part.getName(), rows);
                }
                counts.add(held);
            }
            for (int round = 0; round < 80; round++) {
                int size = randomIntBetween(1, 6);
                int shardSize = randomIntBetween(size, 9);
                long least = randomIntBetween(2, 12);
                long shardLeast = randomIntBetween(0, 4);
                boolean several = randomBoolean();
                // One index keeps its slots for the groups that reach the minimum, so only an order that ranks those first is stock's.
                int order = several ? randomIntBetween(0, 3) : 0;
                AggregationBuilder agg = AggregationBuilders.terms("t")
                    .field("v")
                    .size(size)
                    .shardSize(shardSize)
                    .minDocCount(least)
                    .shardMinDocCount(shardLeast)
                    .order(List.of(BucketOrder.count(false), BucketOrder.count(true), BucketOrder.key(true), BucketOrder.key(false)).get(order));
                SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(agg);
                List<Index> searched = several ? parts : parts.subList(0, 1);
                Terms t = InfinoSearch.search(searched, Index::getName, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
                    .response()
                    .getAggregations()
                    .get("t");
                // The reduce reads no error off an answer without buckets.
                String error = several && !t.getBuckets().isEmpty() ? "error=" + t.getDocCountError() + " " : "";
                StringBuilder answer = new StringBuilder(error + "other=" + t.getSumOfOtherDocCounts());
                t.getBuckets().forEach(b -> answer.append(' ').append(b.getKeyAsString()).append('=').append(b.getDocCount()));
                assertEquals(
                    searched.size() + " " + source + counts,
                    (error.isEmpty() ? "" : "error=" + stockError(counts, order, shardSize, Math.min(least, shardLeast)) + " ")
                        + stockTerms(counts.subList(0, searched.size()), order, size, shardSize, least, Math.min(least, shardLeast)),
                    answer.toString()
                );
            }
        } finally {
            parts.forEach(part -> InfinoNative.dropTable(part.getName()));
        }
    }

    /** Stock's error: the last count each shard with a full shard size sends, added up; none is known (-1) when lower counts come first, and none is made by key. */
    private static long stockError(List<Map<Long, Long>> counts, int order, int shardSize, long shardLeast) {
        long error = 0;
        for (Map<Long, Long> shard : counts) {
            List<Long> sent = shard.values().stream().filter(c -> c >= shardLeast).sorted(Comparator.reverseOrder()).toList();
            if (sent.size() >= shardSize && order < 2) {
                if (order == 1) {
                    return -1;
                }
                error += sent.get(shardSize - 1);
            }
        }
        return error;
    }

    /** Terms over shards holding {@code counts}: each sends its top {@code shardSize} as stock does, leaving groups under {@code shardLeast} out, and the reduce adds them up and drops those under {@code least}. */
    private static String stockTerms(List<Map<Long, Long>> counts, int order, int size, int shardSize, long least, long shardLeast) {
        Comparator<Map.Entry<Long, Long>> byKey = Map.Entry.comparingByKey();
        Comparator<Map.Entry<Long, Long>> byCount = Map.Entry.comparingByValue();
        Comparator<Map.Entry<Long, Long>> by = List.of(byCount.reversed().thenComparing(byKey), byCount.thenComparing(byKey), byKey, byKey.reversed()).get(order);
        long other = 0;
        Map<Long, Long> sums = new HashMap<>();
        for (Map<Long, Long> shard : counts) {
            List<Map.Entry<Long, Long>> groups = new ArrayList<>(shard.entrySet().stream().filter(g -> g.getValue() >= shardLeast).sorted(by).toList());
            for (int i = 0; i < groups.size(); i++) {
                if (i < shardSize) {
                    sums.merge(groups.get(i).getKey(), groups.get(i).getValue(), Long::sum);
                } else {
                    other += groups.get(i).getValue();
                }
            }
        }
        List<Map.Entry<Long, Long>> reduced = sums.entrySet().stream().filter(g -> g.getValue() >= least).sorted(by).toList();
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < reduced.size(); i++) {
            if (i < size) {
                out.append(' ').append(reduced.get(i).getKey()).append('=').append(reduced.get(i).getValue());
            } else {
                other += reduced.get(i).getValue();
            }
        }
        return "other=" + other + out;
    }

    /** A metric over a field no index maps is known without a statement, beside one that needs the rows. */
    public void testAMetricOnAFieldNoIndexMapsRunsNoStatement() {
        Map<AggregationBuilder, Double> none = Map.of(
            AggregationBuilders.sum("a").field("ghost"),
            0.0,
            AggregationBuilders.avg("a").field("ghost"),
            Double.NaN,
            AggregationBuilders.min("a").field("ghost"),
            Double.POSITIVE_INFINITY,
            AggregationBuilders.max("a").field("ghost"),
            Double.NEGATIVE_INFINITY,
            AggregationBuilders.count("a").field("ghost"),
            0.0,
            AggregationBuilders.cardinality("a").field("ghost"),
            0.0
        );
        List<Index> both = List.of(new Index(MULTI_A, "_na_"), new Index(MULTI_B, "_na_"));
        for (List<Index> indices : List.of(both, both.subList(0, 1))) {
            none.forEach((agg, value) -> {
                InfinoSearch.Searched[] searched = new InfinoSearch.Searched[1];
                List<String> statements = statementsOf(() -> searched[0] = searchTables(indices, new SearchSourceBuilder().size(0).aggregation(agg)));
                assertTrue(agg + ": " + statements, statements.stream().noneMatch(sql -> sql.contains("NULL")));
                Aggregations answer = searched[0].response().getAggregations();
                assertEquals(agg.toString(), value, ((NumericMetricsAggregation.SingleValue) answer.get("a")).value(), 0);
                SearchSourceBuilder beside = new SearchSourceBuilder().size(0).aggregation(agg).aggregation(AggregationBuilders.cardinality("b").field("uid"));
                Aggregations two = searchTables(indices, beside).response().getAggregations();
                assertEquals(agg.toString(), value, ((NumericMetricsAggregation.SingleValue) two.get("a")).value(), 0);
                assertTrue(((NumericMetricsAggregation.SingleValue) two.get("b")).value() > 0);
            });
            // A value given for the missing ones is one a row.
            InternalAggregation given = (InternalAggregation) searchTables(
                indices,
                new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.sum("a").field("ghost").missing(2))
            ).response().getAggregations().get("a");
            assertTrue(((NumericMetricsAggregation.SingleValue) given).value() > 0);
        }
    }

    /** Two shards of one index are read as one with hits under a minimum, each hit from either table. */
    public void testAMinimumCountAboveTopHitsReadsTheShardsOfOneIndexTogether() {
        Index index = new Index("over_several_a", "_na_");
        TermsAggregationBuilder agg = AggregationBuilders.terms("t").field("uid").minDocCount(2);
        agg.subAggregation(AggregationBuilders.topHits("h").size(5));
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("uid", "u5")).aggregation(agg);
        long now = System.currentTimeMillis();
        List<InfinoSearch.Plan> plans = List.of(InfinoSearch.plan(MULTI_A, source, now, InfinoAccess.NONE), InfinoSearch.plan(MULTI_B, source, now, InfinoAccess.NONE));
        Terms t = (Terms) InfinoExactAggregation.overAll(List.of(agg), List.of(index, index), plans, List.of(InfinoAccess.NONE, InfinoAccess.NONE), null, null, null, new InfinoRowMemory()).get("t");
        assertEquals(1, t.getBuckets().size());
        assertEquals(2, t.getBuckets().get(0).getDocCount());
        TopHits hits = t.getBuckets().get(0).getAggregations().get("h");
        assertEquals(2, hits.getHits().getHits().length);
    }

    /** An index read under a field rule is not read with another as one: each answers its part under its own rule. */
    public void testAMinimumCountKeepsEachIndexsFieldRule() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        InfinoAccess hidden = new InfinoAccess(null, field -> !field.equals("tags"), null);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("uid", "u5")).aggregation(AggregationBuilders.terms("t").field("uid").size(100).minDocCount(2));
        Terms t = InfinoSearch.search(List.of(a, b), tables::get, i -> i == a ? hidden : InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
            .response()
            .getAggregations()
            .get("t");
        assertEquals(1, t.getBuckets().size());
        assertEquals(2, t.getBuckets().get(0).getDocCount());
    }

    /** Conditions the indices' tables pass the engine's limit with only together are read index by index. */
    public void testAMinimumCountUnderALongQueryOverManyIndices() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        BoolQueryBuilder any = QueryBuilders.boolQuery().should(QueryBuilders.termQuery("uid", "u5"));
        for (int i = 0; i < 200; i++) {
            any.should(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("uid", "no" + i)).filter(QueryBuilders.termQuery("tags", "no" + i)));
        }
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(any).aggregation(AggregationBuilders.terms("t").field("uid").minDocCount(2));
        assertTrue(aggregationsOf(tables, source), aggregationsOf(tables, source).contains("{\"key\":\"u5\",\"doc_count\":2}"));
    }

    private static String aggregationsOf(Map<Index, String> tables, SearchSourceBuilder source) {
        List<Index> indices = tables.keySet().stream().sorted(Comparator.comparing(Index::getName)).toList();
        InfinoSearch.Searched searched = InfinoSearch.search(indices, tables::get, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime());
        return Strings.toString(MediaTypeRegistry.JSON, searched.response().getAggregations());
    }

    /** Hits name one index, so a level holding them is answered index by index, and the minimum still applies to the sums. */
    public void testAMinimumCountAboveTopHitsAppliesOverEveryIndex() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .query(QueryBuilders.termQuery("uid", "u5"))
            .aggregation(AggregationBuilders.terms("t").field("uid").minDocCount(2).subAggregation(AggregationBuilders.topHits("h").size(5)));
        Terms t = InfinoSearch.search(List.of(a, b), tables::get, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
            .response()
            .getAggregations()
            .get("t");
        assertEquals(1, t.getBuckets().size());
        assertEquals(2, t.getBuckets().get(0).getDocCount());
        TopHits hits = t.getBuckets().get(0).getAggregations().get("h");
        assertEquals(Set.of("over_several_a", "over_several_b"), Arrays.stream(hits.getHits().getHits()).map(h -> h.getIndex()).collect(Collectors.toSet()));
    }

    /** A terms level, histogram or date histogram named {@code name}, with a random minimum document count. */
    private static AggregationBuilder minimumCounted(String name) {
        int least = randomIntBetween(0, 4);
        return switch (randomIntBetween(0, 3)) {
            case 0 -> AggregationBuilders.terms(name).field("k").size(100).minDocCount(least);
            // A term a document holds one of several of has no zero-count bucket to compare.
            case 1 -> AggregationBuilders.terms(name).field("tags").size(100).minDocCount(Math.max(1, least));
            case 2 -> AggregationBuilders.histogram(name).field("v").interval(10).minDocCount(least);
            default -> AggregationBuilders.dateHistogram(name).field("at").fixedInterval(DateHistogramInterval.DAY).minDocCount(least);
        };
    }

    /** The aggregations of {@code source} over {@code indices}, as the response prints them. */
    private static String aggregationsOf(List<Index> indices, SearchSourceBuilder source) {
        return aggregationsOf(indices.stream().collect(Collectors.toMap(i -> i, Index::getName)), source);
    }

    /**
     * Indices that store a field differently, or lack it, answer as indices
     * with one mapping and the same documents do.
     */
    public void testAFieldStoredInDifferentWaysReadsAsOne() {
        String none = "";
        String[][] fields = {
            { "keyword", "\"f\":{\"type\":\"keyword\"},", "\"f\":{\"type\":\"keyword\",\"index\":false}," },
            { "text", "\"f\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}}},", none },
            { "ip", "\"f\":{\"type\":\"ip\"},", none },
            { "long", "\"f\":{\"type\":\"long\"},", none },
            { "double", "\"f\":{\"type\":\"double\"},", none },
            { "boolean", "\"f\":{\"type\":\"boolean\"},", none },
            { "date", "\"f\":{\"type\":\"date\"},", none } };
        int indices = 3;
        for (String[] field : fields) {
            boolean string = field[0].equals("keyword") || field[0].equals("text");
            int first = randomIntBetween(0, indices - 1);
            List<Index> mixed = new ArrayList<>();
            List<Index> alike = new ArrayList<>();
            try {
                for (int i = 0; i < indices; i++) {
                    String stored = i == first ? field[1] : i == (first + 1) % indices ? field[2] : randomFrom(field[1], field[2], none);
                    List<String> rows = new ArrayList<>();
                    for (int r = randomIntBetween(4, 12); r > 0; r--) {
                        int v = randomIntBetween(0, 3);
                        String value = switch (field[0]) {
                            case "ip" -> "\"10.0.0." + v + "\"";
                            case "boolean" -> String.valueOf(v % 2 == 0);
                            case "long", "double", "date" -> String.valueOf(v);
                            default -> "\"v" + v + "\"";
                        };
                        boolean holds = !stored.equals(none) && randomIntBetween(0, 5) > 0;
                        rows.add("{\"at\":" + i + ",\"n\":" + randomIntBetween(0, 9) + ",\"k\":\"k" + randomIntBetween(0, 2) + "\"" + (holds ? ",\"f\":" + value : "") + "}");
                    }
                    for (List<Index> side : List.of(mixed, alike)) {
                        Index index = new Index("over_several_stored_" + (side == mixed ? "mixed_" : "alike_") + i, "_na_");
                        side.add(index);
                        InfinoNative.dropTable(index.getName());
                        InfinoNative.ensureTable(
                            index.getName(),
                            "{\"properties\":{" + (side == mixed ? stored : field[1]) + "\"at\":{\"type\":\"long\"},\"n\":{\"type\":\"long\"},\"k\":{\"type\":\"keyword\"}}}"
                        );
                        index(index.getName(), rows);
                    }
                }
                for (int round = 0; round < 4; round++) {
                    TermsAggregationBuilder terms = AggregationBuilders.terms("f").size(5).shardSize(randomIntBetween(5, 6)).shardMinDocCount(randomIntBetween(0, 3)).minDocCount(randomIntBetween(1, 3));
                    if (randomBoolean()) {
                        terms.size(1).shardSize(randomIntBetween(1, 2));
                    }
                    terms.field(field[0].equals("text") ? "f.keyword" : "f");
                    if (string && randomBoolean()) {
                        terms.missing("zz");
                    } else if (string && randomBoolean()) {
                        terms.script(new Script("_value + 'a'"));
                    }
                    if (randomBoolean()) {
                        terms.order(BucketOrder.key(randomBoolean()));
                    }
                    terms.subAggregation(AggregationBuilders.cardinality("c").field(randomFrom("n", "k")));
                    AggregationBuilder agg = switch (randomIntBetween(0, 2)) {
                        case 0 -> AggregationBuilders.terms("k").field("k").size(1).shardSize(1).subAggregation(terms);
                        case 1 -> terms.subAggregation(
                            AggregationBuilders.terms("k").field("k").size(1).shardSize(1).subAggregation(AggregationBuilders.cardinality("n").field("n"))
                        );
                        default -> terms;
                    };
                    SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(agg);
                    if (randomIntBetween(0, 3) > 0) {
                        source.query(QueryBuilders.termsQuery("at", randomSubsetOf(randomIntBetween(1, indices), 0, 1, 2)));
                    }
                    assertEquals(field[0] + " " + source, aggregationsOf(alike, source), aggregationsOf(mixed, source));
                }
            } finally {
                for (List<Index> side : List.of(mixed, alike)) {
                    for (Index index : side) {
                        InfinoNative.dropTable(index.getName());
                    }
                }
            }
        }
    }

    /** A keyword field indexed in one index only, under a query that keeps rows of that index alone. */
    public void testAFieldWithNoTermIndexInOneIndexIsCutPerShard() {
        String mapping = "{\"properties\":{\"f\":{\"type\":\"keyword\"%s},\"n\":{\"type\":\"long\"}}}";
        assertEquals(
            "{\"aggregations\":{\"t\":{\"doc_count_error_upper_bound\":2,\"sum_other_doc_count\":1,\"buckets\":[{\"key\":\"a\",\"doc_count\":2,\"c\":{\"value\":2}}]}}}",
            overTwo(
                String.format(Locale.ROOT, mapping, ""),
                List.of("{\"f\":\"a\",\"n\":1}", "{\"f\":\"a\",\"n\":2}", "{\"f\":\"b\",\"n\":3}"),
                String.format(Locale.ROOT, mapping, ",\"index\":false"),
                List.of("{\"f\":\"a\",\"n\":9}"),
                new SearchSourceBuilder().size(0)
                    .query(QueryBuilders.rangeQuery("n").lt(5))
                    .aggregation(AggregationBuilders.terms("t").field("f").size(1).shardSize(1).subAggregation(AggregationBuilders.cardinality("c").field("n")))
            )
        );
    }

    /** A column has the tables' own type where they agree, one that holds the values of all where they do not, and none over different kinds. */
    public void testAUnionReadsAColumnAsOneType() {
        String millis = "Timestamp(ms, \"UTC\")";
        Map<String, Column> a = Map.of(
            "at", readAs("at", "ts", "Timestamp(µs)", "Timestamp(µs)"),
            "day", readAs("day", "ts", "Timestamp(ns)", "Timestamp(ns)"),
            "small", readAs("small", "i64", "Int32", "Int32"),
            "big", readAs("big", "i64", "UInt64", "UInt64"),
            "code", readAs("code", "i64", "Int64", "Int64"),
            "indexed", readAs("indexed", "str", "LargeUtf8", "LargeUtf8"),
            "plain", readAs("plain", "str", "Utf8View", "LargeUtf8"),
            "viewed", new Column("viewed", "str", false, false)
        );
        // b lacks day, and the bridge does not say what a reads viewed as.
        Map<String, Column> b = Map.of(
            "at", readAs("at", "ts", millis, millis),
            "small", readAs("small", "i64", "Int64", "Int64"),
            "big", readAs("big", "i64", "Int64", "Int64"),
            "code", readAs("code", "str", "LargeUtf8", "LargeUtf8"),
            "indexed", readAs("indexed", "str", "LargeUtf8", "LargeUtf8"),
            "plain", readAs("plain", "str", "Utf8View", "LargeUtf8"),
            "viewed", readAs("viewed", "str", "Utf8View", "LargeUtf8")
        );
        Map<String, String> types =
            Map.of("at", millis, "day", "Timestamp(ns)", "small", "Int64", "big", "Decimal128(20, 0)", "indexed", "LargeUtf8", "plain", "Utf8View", "viewed", "Utf8View");
        assertEquals(types, InfinoAggregationProcessor.unionTypes(a, List.of(a, b), Set.of(), List.of(false, false)));
        assertEquals("\"indexed\"", InfinoAggregationProcessor.readAs(a.get("indexed"), "LargeUtf8", false, a.get("indexed")));
        assertEquals("arrow_cast(NULL, 'Timestamp(ns)')", InfinoAggregationProcessor.readAs(null, "Timestamp(ns)", false, a.get("day")));
        // Only the branch read through a search is cast.
        assertEquals("Utf8View", InfinoAggregationProcessor.unionTypes(a, List.of(a, b), Set.of(), List.of(true, false)).get("plain"));
        assertEquals("arrow_cast(\"plain\", 'Utf8View')", InfinoAggregationProcessor.readAs(a.get("plain"), "Utf8View", true, a.get("plain")));
        assertEquals("\"plain\"", InfinoAggregationProcessor.readAs(b.get("plain"), "Utf8View", false, a.get("plain")));
    }

    /** The null that stands in for a missing column is of the type the union gives the others. */
    public void testAMissingColumnsNullIsOfTheTypeItIsSaidToBe() {
        for (SqlType type : List.of(SqlType.STRING, SqlType.BOOL, SqlType.INT, SqlType.FLOAT, SqlType.DATE)) {
            String missing = InfinoAggregationProcessor.Source.unmapped("f", type).expr();
            assertEquals(InfinoAggregationProcessor.Source.arrowType(type), InfinoNative.sqlRows("SELECT arrow_typeof(" + missing + ") AS t").get(0).get("t"));
        }
    }

    /**
     * The engine compares a union's column with the first table's own where
     * the tables store it as different types, of any kind, and where the union
     * reads it as one.
     */
    public void testAComparisonTakesColumnsStoredAsDifferentTypes() {
        String[][] stored = {
            { "str", "LargeUtf8", "Utf8View", "('a'), ('a'), ('b')" },
            { "i64", "Int32", "Int64", "(1), (1), (2)" },
            { "i64", "UInt64", "Int64", "(1), (1), (2)" },
            { "f64", "Float32", "Float64", "(1.5), (1.5), (2.5)" },
            { "ts", "Timestamp(µs)", "Timestamp(ms, \"UTC\")", "('2024-01-01'), ('2024-01-01'), ('2024-01-02')" },
            { "ts", "Date32", "Timestamp(ms, \"UTC\")", "('2024-01-01'), ('2024-01-01'), ('2024-01-02')" } };
        for (String[] s : stored) {
            Column first = readAs("f", s[0], s[1], s[1]);
            Column second = readAs("f", s[0], s[2], s[2]);
            String type = InfinoAggregationProcessor.unionTypes(Map.of("f", first), List.of(Map.of("f", first), Map.of("f", second)), Set.of(), List.of(false, false)).get("f");
            String apart = afterDropping(s[3], "arrow_cast(v, '" + s[1] + "')", "arrow_cast(v, '" + s[2] + "')", "f", "f");
            String together = afterDropping(
                s[3],
                "arrow_cast(v, '" + s[1] + "')",
                "arrow_cast(v, '" + s[2] + "')",
                InfinoAggregationProcessor.readAs(first, type, false, first),
                InfinoAggregationProcessor.readAs(second, type, false, second)
            );
            for (String sql : List.of(apart, together)) {
                // The first table's second key is left out, as the group its shard dropped.
                assertEquals(sql, List.of(1L, 4L), InfinoNative.sqlRows(sql).stream().map(row -> ((Number) row.get("n")).longValue()).toList());
            }
        }
    }

    /** Counts of the keys of two tables' rows, read as {@code firstRead} and {@code secondRead}, without the keys past the first table's top one. */
    private static String afterDropping(String values, String first, String second, String firstRead, String secondRead) {
        String one = "SELECT 0 AS s, " + firstRead + " AS f FROM (SELECT " + first + " AS f FROM (VALUES " + values + ") AS t(v))";
        String other = "SELECT 1 AS s, " + secondRead + " AS f FROM (SELECT " + second + " AS f FROM (VALUES " + values + ") AS t(v))";
        return "SELECT f, COUNT(*) AS n FROM (" + one + " UNION ALL " + other + ") u WHERE NOT EXISTS (SELECT 1 FROM (SELECT k, shard FROM"
            + " (SELECT k, shard, ROW_NUMBER() OVER (PARTITION BY shard ORDER BY n DESC) AS place FROM (SELECT f AS k, s AS shard, COUNT(*) AS n FROM ("
            + one + ") GROUP BY 1, 2)) WHERE place > 1) dropped WHERE dropped.shard = s AND dropped.k IS NOT DISTINCT FROM f) GROUP BY f ORDER BY n";
    }

    /** An unsigned value past the signed limit is read whole beside a signed column. */
    public void testAnUnsignedColumnBesideASignedOneKeepsItsValues() {
        Column big = readAs("f", "i64", "UInt64", "UInt64");
        String read = InfinoAggregationProcessor.readAs(big, "Decimal128(20, 0)", false, big);
        assertEquals(
            "18446744073709551615",
            String.valueOf(InfinoNative.sqlRows("SELECT " + read + " AS v FROM (SELECT arrow_cast('18446744073709551615', 'UInt64') AS f)").get(0).get("v"))
        );
    }

    private static Column readAs(String name, String type, String table, String search) {
        return new Column(name, type, false, false).readAs(new InfinoNative.ReadAs(table, search));
    }

    /** A date finer than a millisecond is cut down to one, before 1970 too. */
    public void testAUnionsDateCastRoundsDown() {
        Column at = readAs("d", "ts", "Timestamp(µs)", "Timestamp(µs)");
        String millis = InfinoAggregationProcessor.readAs(at, "Timestamp(ms, \"UTC\")", false, at);
        for (String[] date : new String[][] {
            { "arrow_cast('1969-12-31T23:59:59.999500', 'Timestamp(µs)')", "-1" },
            { "arrow_cast('1970-01-01T00:00:00.001500', 'Timestamp(ns)')", "1" },
            { "arrow_cast('1969-12-31', 'Date32')", "-86400000" } }) {
            List<Map<String, Object>> rows = InfinoNative.sqlRows("SELECT arrow_cast(" + millis + ", 'Int64') AS ms FROM (VALUES (" + date[0] + "), (NULL)) AS t(d) WHERE d IS NOT NULL");
            assertEquals(date[0], date[1], String.valueOf(rows.get(0).get("ms")));
        }
    }

    /** A filter above the union splits a text column by its own analyzer though only one index is read through a search. */
    public void testATextFilterKeepsItsAnalyzerWhenOneIndexIsSearched() {
        String mapping = "{\"_split_by_non_alpha_analyzer\":[\"body\"],\"properties\":{\"msg\":{\"type\":\"%s\"},\"body\":{\"type\":\"text\"},\"n\":{\"type\":\"long\"}}}";
        assertEquals(
            "{\"aggregations\":{\"f\":{\"doc_count\":2,\"c\":{\"value\":2}}}}",
            overTwo(
                String.format(Locale.ROOT, mapping, "text"),
                List.of("{\"msg\":\"disk full\",\"body\":\"send_email\",\"n\":1}", "{\"msg\":\"disk\",\"body\":\"other\",\"n\":2}"),
                String.format(Locale.ROOT, mapping, "keyword"),
                List.of("{\"msg\":\"disk\",\"body\":\"send_email\",\"n\":3}"),
                new SearchSourceBuilder().size(0)
                    .query(QueryBuilders.matchQuery("msg", "disk"))
                    .aggregation(AggregationBuilders.filter("f", QueryBuilders.matchQuery("body", "email")).subAggregation(AggregationBuilders.cardinality("c").field("n")))
            )
        );
    }

    /** A field has one type when one index is read through a search and the other from its table. */
    public void testAFieldReadThroughASearchAndATableReadsAsOne() {
        String rest = "\"host\":{\"type\":\"ip\"},\"n\":{\"type\":\"long\"}}}";
        assertEquals(
            "{\"aggregations\":{\"t\":{\"doc_count_error_upper_bound\":3,\"sum_other_doc_count\":3,\"buckets\":[{\"key\":\"10.0.0.1\",\"doc_count\":3,\"c\":{\"value\":3}}]}}}",
            overTwo(
                "{\"properties\":{\"msg\":{\"type\":\"text\"}," + rest,
                List.of(
                    "{\"msg\":\"disk full\",\"host\":\"10.0.0.1\",\"n\":1}",
                    "{\"msg\":\"disk\",\"host\":\"10.0.0.1\",\"n\":2}",
                    "{\"msg\":\"disk\",\"host\":\"10.0.0.2\",\"n\":3}",
                    "{\"msg\":\"disk\",\"host\":\"10.0.0.3\",\"n\":4}",
                    "{\"msg\":\"disk\",\"host\":\"10.0.0.4\",\"n\":5}"
                ),
                "{\"properties\":{\"msg\":{\"type\":\"keyword\"}," + rest,
                List.of("{\"msg\":\"disk\",\"host\":\"10.0.0.1\",\"n\":6}"),
                new SearchSourceBuilder().size(0)
                    .query(QueryBuilders.matchQuery("msg", "disk"))
                    .aggregation(AggregationBuilders.terms("t").field("host").size(1).shardSize(1).subAggregation(AggregationBuilders.cardinality("c").field("n")))
            )
        );
    }

    /** A filter on a field mapped long in one index and keyword in the other matches both. */
    public void testAFilterReadsAFieldOfDifferentKindsPerIndex() {
        assertEquals(
            "{\"aggregations\":{\"f\":{\"doc_count\":2,\"c\":{\"value\":2}}}}",
            overTwo(
                "{\"properties\":{\"code\":{\"type\":\"long\"},\"n\":{\"type\":\"long\"}}}",
                List.of("{\"code\":5,\"n\":1}", "{\"code\":6,\"n\":2}"),
                "{\"properties\":{\"code\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}",
                List.of("{\"code\":\"abc\",\"n\":3}", "{\"code\":\"5\",\"n\":4}"),
                new SearchSourceBuilder().size(0)
                    .aggregation(AggregationBuilders.filter("f", QueryBuilders.termQuery("code", "5")).subAggregation(AggregationBuilders.cardinality("c").field("n")))
            )
        );
    }

    /** {@link #aggregationsOf} over two indices of these mappings and rows. */
    private static String overTwo(String mappingA, List<String> rowsA, String mappingB, List<String> rowsB, SearchSourceBuilder source) {
        Index a = new Index("over_several_two_a", "_na_");
        Index b = new Index("over_several_two_b", "_na_");
        try {
            InfinoNative.dropTable(a.getName());
            InfinoNative.dropTable(b.getName());
            InfinoNative.ensureTable(a.getName(), mappingA);
            InfinoNative.ensureTable(b.getName(), mappingB);
            index(a.getName(), rowsA);
            index(b.getName(), rowsB);
            return aggregationsOf(List.of(a, b), source);
        } finally {
            InfinoNative.dropTable(a.getName());
            InfinoNative.dropTable(b.getName());
        }
    }

    /**
     * A terms level at {@code min_doc_count} 0 over no matching row lists
     * only terms of the documents the request's document rule keeps.
     */
    public void testZeroCountTermsKeepTheDocumentRule() {
        Index a = new Index("over_several_a", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .query(QueryBuilders.termQuery("uid", "u1"))
            .aggregation(AggregationBuilders.terms("t").field("uid").minDocCount(0));
        InfinoAccess access = new InfinoAccess(List.of(QueryBuilders.termQuery("tags", "blue")), null, null);
        InfinoSearch.Searched searched = InfinoSearch.search(
            List.of(a),
            tables::get,
            index -> access,
            source,
            null,
            null,
            null,
            true,
            null,
            System.nanoTime()
        );
        assertEquals(0, searched.response().getHits().getTotalHits().value());
        Terms t = searched.response().getAggregations().get("t");
        List<String> keys = new ArrayList<>();
        for (Terms.Bucket bucket : t.getBuckets()) {
            keys.add(bucket.getKeyAsString());
            assertEquals(0, bucket.getDocCount());
        }
        keys.sort(null);
        assertEquals(List.of("u0", "u2", "u4", "u6", "u8"), keys);
    }

    /**
     * A size-0 aggregation over several indices counts each index once: the
     * count that decides whether the index holds a row is the total the
     * aggregations take, not a capped check before it. Removing that reuse
     * leaves a "LIMIT 1) capped" statement for every index with rows.
     */
    public void testASizeZeroAggregationCountsEachIndexOnce() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .query(QueryBuilders.termQuery("uid", "u5"))
            .aggregation(AggregationBuilders.terms("t").field("uid"));
        InfinoSqlStatements statements = new InfinoSqlStatements();
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        InfinoSearch.Searched searched;
        try {
            searched = InfinoSearch.search(
                List.of(a, b),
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
        } finally {
            Loggers.removeAppender(logger, statements);
            Loggers.setLevel(logger, was);
        }
        assertEquals(2, searched.response().getHits().getTotalHits().value());
        Terms t = searched.response().getAggregations().get("t");
        assertEquals(1, t.getBuckets().size());
        assertEquals("u5", t.getBuckets().get(0).getKeyAsString());
        assertEquals(2, t.getBuckets().get(0).getDocCount());
        assertFalse(statements.sql.isEmpty());
        assertTrue(statements.sql.toString(), statements.sql.stream().noneMatch(s -> s.contains("LIMIT 1) capped")));
    }

    /**
     * A multi-index page with no aggregation that an empty index could be
     * skipped for keeps the short-page total it reads: a count before the hits
     * on every multi-index page adds one statement per index here.
     */
    public void testAMultiIndexHitPageIsNotCountedFirst() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        SearchSourceBuilder source = new SearchSourceBuilder().size(10).query(QueryBuilders.termQuery("uid", "u5"));
        InfinoSqlStatements statements = new InfinoSqlStatements();
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        InfinoSearch.Searched searched;
        try {
            searched = InfinoSearch.search(
                List.of(a, b),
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
        } finally {
            Loggers.removeAppender(logger, statements);
            Loggers.setLevel(logger, was);
        }
        assertEquals(2, searched.response().getHits().getTotalHits().value());
        assertEquals(2, searched.response().getHits().getHits().length);
        assertFalse(statements.sql.isEmpty());
        assertTrue(statements.sql.toString(), statements.sql.stream().noneMatch(s -> s.contains("SELECT COUNT(*) AS c")));
    }

    /**
     * A size-10 aggregation page with rows in every index reads its hits as
     * #495 does: a short page is its own total, so no index counts first.
     */
    public void testAMultiIndexAggregationPageIsNotCountedFirst() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        SearchSourceBuilder source = new SearchSourceBuilder().size(10)
            .query(
                QueryBuilders.boolQuery()
                    .filter(QueryBuilders.matchQuery("name", "n5"))
                    .filter(QueryBuilders.termQuery("uid", "u5"))
            )
            .aggregation(AggregationBuilders.terms("t").field("uid").minDocCount(1));
        InfinoSqlStatements statements = new InfinoSqlStatements();
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        InfinoSearch.Searched searched;
        try {
            searched = InfinoSearch.search(
                List.of(a, b),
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
        } finally {
            Loggers.removeAppender(logger, statements);
            Loggers.setLevel(logger, was);
        }
        assertEquals(2, searched.response().getHits().getTotalHits().value());
        assertEquals(2, searched.response().getHits().getHits().length);
        Terms t = searched.response().getAggregations().get("t");
        assertEquals(1, t.getBuckets().size());
        assertEquals("u5", t.getBuckets().get(0).getKeyAsString());
        assertEquals(2, t.getBuckets().get(0).getDocCount());
        assertFalse(statements.sql.isEmpty());
        assertTrue(statements.sql.toString(), statements.sql.stream().noneMatch(s -> s.contains("SELECT COUNT(*) AS c")));
    }

    /**
     * A size-0 aggregation over one index with a kept row and one with none
     * reads only the first index's buckets: setting {@code skipsEmpty} to
     * false adds an aggregation statement over the empty index.
     */
    public void testAnIndexWithNoKeptRowRunsNoAggregationStatement() {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .query(QueryBuilders.termQuery("uid", "u0"))
            .aggregation(AggregationBuilders.terms("t").field("uid").subAggregation(AggregationBuilders.avg("a").field("n")));
        InfinoSqlStatements statements = new InfinoSqlStatements();
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        InfinoSearch.Searched searched;
        try {
            searched = InfinoSearch.search(
                List.of(a, b),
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
        } finally {
            Loggers.removeAppender(logger, statements);
            Loggers.setLevel(logger, was);
        }
        assertEquals(1, searched.response().getHits().getTotalHits().value());
        Terms t = searched.response().getAggregations().get("t");
        assertEquals(1, t.getBuckets().size());
        assertEquals("u0", t.getBuckets().get(0).getKeyAsString());
        assertFalse(statements.sql.isEmpty());
        assertTrue(statements.sql.toString(), statements.sql.stream().anyMatch(s -> s.contains(MULTI_A) && s.contains("doc_count")));
        assertTrue(statements.sql.toString(), statements.sql.stream().noneMatch(s -> s.contains(MULTI_B) && s.contains("doc_count")));
    }

    /**
     * The all-empty answer takes its key formats from the first index the
     * search reads, not an earlier index it reads no row of: here an unmapped
     * {@code ts} there must not replace the read index's date format.
     */
    public void testAnAllEmptyAnswerUsesTheFirstIndexRead() {
        String unreadTable = "over_several_unread_ts";
        String readTable = "over_several_read_ts";
        InfinoNative.dropTable(unreadTable);
        InfinoNative.dropTable(readTable);
        InfinoNative.ensureTable(unreadTable, "{\"properties\":{\"kind\":{\"type\":\"keyword\"}}}");
        InfinoNative.ensureTable(
            readTable,
            "{\"properties\":{\"kind\":{\"type\":\"keyword\"},\"ts\":{\"type\":\"date\",\"format\":\"yyyy-MM-dd\"}}}"
        );
        try {
            Index unread = new Index("over_several_unread", "_na_");
            Index read = new Index("over_several_read", "_na_");
            Map<Index, String> tables = Map.of(unread, unreadTable, read, readTable);
            SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                .query(QueryBuilders.termQuery("kind", "absent"))
                .aggregation(
                    AggregationBuilders.dateHistogram("h")
                        .field("ts")
                        .calendarInterval(DateHistogramInterval.DAY)
                        .minDocCount(0)
                        .extendedBounds(new LongBounds(0L, 86_400_000L))
                );
            InfinoSearch.Searched searched = InfinoSearch.search(
                List.of(unread, read),
                tables::get,
                index -> index.equals(unread) ? InfinoAccess.NO_ROWS : InfinoAccess.NONE,
                source,
                null,
                null,
                null,
                true,
                null,
                System.nanoTime()
            );
            Histogram h = searched.response().getAggregations().get("h");
            assertEquals("1970-01-01", h.getBuckets().get(0).getKeyAsString());
        } finally {
            InfinoNative.dropTable(unreadTable);
            InfinoNative.dropTable(readTable);
        }
    }

    public void testIntegersOfAnyWidthAreOneKind() {
        // latency is a long in one table, an integer in the other: stock reads both as longs.
        long now = System.currentTimeMillis();
        SearchSourceBuilder source = new SearchSourceBuilder().size(0);
        Column asLong = InfinoSearch.plan(WITH, source, now).cols().get("latency");
        Column asInt = InfinoSearch.plan(LATENCY_INT, source, now).cols().get("latency");
        assertTrue(InfinoAggregationProcessor.sameKind(asLong, asInt));
        assertFalse(
            InfinoAggregationProcessor.sameKind(
                InfinoSearch.plan(WITH, source, now).cols().get("user"),
                InfinoSearch.plan(USER_LONG, source, now).cols().get("user")
            )
        );
        InternalTDigestPercentiles p = (InternalTDigestPercentiles) over(
            AggregationBuilders.percentiles("p").field("latency").percentiles(100),
            WITH,
            LATENCY_INT
        ).get("p");
        assertEquals(ROWS, p.percentile(100), 0);
    }

    /**
     * A keyword multi-field and a field alias over several indices: the
     * plan keys their columns by the field's name, so the union's columns
     * are keyed so too. Keyed by the column's name, name.keyword met the
     * text column name and was refused as mapped as different types, and
     * the alias was not found at all.
     */
    public void testAKeywordSubfieldAndAnAliasAreReadOverSeveral() {
        CardinalityAggregationBuilder byKeyword = AggregationBuilders.cardinality("c").field("name.keyword");
        assertEquals(MULTI_ROWS, ((InternalCardinality) over(byKeyword, MULTI_A).get("c")).getValue());
        assertEquals(MULTI_ROWS + SHIFT, ((InternalCardinality) over(byKeyword, MULTI_A, MULTI_B).get("c")).getValue());
        // Two shards of one index: the same mapping twice.
        assertEquals(MULTI_ROWS, ((InternalCardinality) over(byKeyword, MULTI_A, MULTI_A).get("c")).getValue());
        CardinalityAggregationBuilder byAlias = AggregationBuilders.cardinality("c").field("who");
        assertEquals(MULTI_ROWS + SHIFT, ((InternalCardinality) over(byAlias, MULTI_A, MULTI_B).get("c")).getValue());
        Terms t = (Terms) over(
            AggregationBuilders.terms("t").field("who").size(1).order(BucketOrder.key(true)).subAggregation(byKeyword),
            MULTI_A,
            MULTI_B
        ).get("t");
        assertEquals("u0", t.getBuckets().get(0).getKeyAsString());
        assertEquals(1, ((InternalCardinality) t.getBuckets().get(0).getAggregations().get("c")).getValue());
    }

    /**
     * A terms level over a field some documents give several values, with
     * a cardinality and a sum over another such field under it, over two
     * indices whose documents have the same ids: each document is told apart
     * by its index as well as its id. By id alone, A's document 0 and B's
     * document 0 both tagged red were one document, and B's documents read
     * A's figures; the statement did not parse either, as the union was
     * given a second alias.
     */
    public void testFieldsOfSeveralValuesAreReadPerDocumentOfEachIndex() {
        Terms t = (Terms) over(
            AggregationBuilders.terms("t")
                .field("tags")
                .subAggregation(AggregationBuilders.cardinality("c").field("uid"))
                .subAggregation(AggregationBuilders.sum("s").field("n"))
                .subAggregation(AggregationBuilders.count("v").field("n")),
            MULTI_A,
            MULTI_B
        ).get("t");
        Map<String, long[]> got = new HashMap<>();
        for (Terms.Bucket b : t.getBuckets()) {
            got.put(
                b.getKeyAsString(),
                new long[] {
                    b.getDocCount(),
                    ((InternalCardinality) b.getAggregations().get("c")).getValue(),
                    (long) ((Sum) b.getAggregations().get("s")).getValue(),
                    ((ValueCount) b.getAggregations().get("v")).getValue() }
            );
        }
        // Worked out from the documents setUp writes: {documents, distinct uids, sum of n, values of n}.
        assertArrayEquals(new long[] { 15, 12, 145, 21 }, got.get("red"));
        assertArrayEquals(new long[] { 10, 8, 105, 14 }, got.get("blue"));
        assertArrayEquals(new long[] { 5, 5, 60, 7 }, got.get("green"));
        assertEquals(3, got.size());
        // A sum alone over both, beside a cardinality, reads every index's values.
        InternalAggregations top = over(AggregationBuilders.sum("s").field("n"), MULTI_A, MULTI_B);
        assertEquals(210, ((Sum) top.get("s")).getValue(), 0);
    }

    /**
     * A terms level over several indices keeps each index's shard size of
     * terms, and only the indices with more matching rows than that are read
     * to find and cut the terms dropped; when no index has more, none is.
     */
    public void testATermsLevelIsCutOnlyOnTheIndicesThatMayDropTerms() {
        // A holds u0 to u9 and B u5 to u14, once each: A matches six rows, B two.
        String[] uids = { "u0", "u1", "u2", "u3", "u5", "u6" };
        InfinoSqlStatements cut = new InfinoSqlStatements();
        Terms three = termsWithCardinality(3, uids, cut);
        // A keeps u0 to u2 and drops its u3, u5 and u6; B keeps its u5 and u6.
        assertEquals(List.of("u0", "u1", "u2"), three.getBuckets().stream().map(Terms.Bucket::getKeyAsString).toList());
        assertEquals(5, three.getSumOfOtherDocCounts());
        List<String> checks = cut.sql.stream().filter(s -> s.contains("AS dropped_rows")).toList();
        assertEquals(cut.sql.toString(), 1, checks.size());
        assertTrue(checks.get(0), checks.get(0).contains("FROM \"" + MULTI_A + "\""));
        assertFalse(checks.get(0), checks.get(0).contains("FROM \"" + MULTI_B + "\""));
        // B's two rows just fill a shard size of two, so its last count is part of the error beside A's.
        assertEquals(2, termsWithCardinality(2, uids, new InfinoSqlStatements()).getDocCountError());
        InfinoSqlStatements whole = new InfinoSqlStatements();
        Terms ten = termsWithCardinality(10, uids, whole);
        assertEquals(6, ten.getBuckets().size());
        assertEquals(2, ten.getBucketByKey("u5").getDocCount());
        assertEquals(1, ((InternalCardinality) ten.getBucketByKey("u5").getAggregations().get("c")).getValue());
        assertTrue(whole.sql.toString(), whole.sql.stream().noneMatch(s -> s.contains("AS dropped_rows")));
    }

    /** Terms of several indices that fill the shard size only once merged have no error, rarest first too: each index sent every term it has. */
    public void testTermsThatFillTheShardSizeOnlyOnceMergedHaveNoError() {
        // A holds u0 and u1 of these, B u12 and u13.
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .query(QueryBuilders.termsQuery("uid", "u0", "u1", "u12", "u13"))
            .aggregation(
                AggregationBuilders.terms("t")
                    .field("uid")
                    .size(3)
                    .shardSize(3)
                    .order(BucketOrder.count(true))
                    .subAggregation(AggregationBuilders.cardinality("c").field("name.keyword"))
            );
        String answer = aggregationsOf(Map.of(new Index("over_several_a", "_na_"), MULTI_A, new Index("over_several_b", "_na_"), MULTI_B), source);
        assertTrue(answer, answer.contains("\"doc_count_error_upper_bound\":0,\"sum_other_doc_count\":1,"));
    }

    /** A terms level of {@code size} and its shard size over the rows of both {@link #MULTI_A} and {@link #MULTI_B} holding one of {@code uids}, each bucket with a cardinality, its statements kept in {@code statements}. */
    private static Terms termsWithCardinality(int size, String[] uids, InfinoSqlStatements statements) {
        Index a = new Index("over_several_a", "_na_");
        Index b = new Index("over_several_b", "_na_");
        Map<Index, String> tables = Map.of(a, MULTI_A, b, MULTI_B);
        SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .query(QueryBuilders.termsQuery("uid", uids))
            .aggregation(
                // A missing value keeps the level to its statements: its rows alone would answer it otherwise.
                AggregationBuilders.terms("t")
                    .field("uid")
                    .size(size)
                    .shardSize(size)
                    .subAggregation(AggregationBuilders.cardinality("c").field("name.keyword").missing("none"))
            );
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        try {
            return InfinoSearch.search(
                List.of(a, b),
                tables::get,
                index -> InfinoAccess.NONE,
                source,
                null,
                null,
                null,
                true,
                null,
                System.nanoTime()
            ).response().getAggregations().get("t");
        } finally {
            Loggers.removeAppender(logger, statements);
            Loggers.setLevel(logger, was);
        }
    }

    /**
     * A terms level under one over a field of several values, over two
     * indices whose documents have the same ids: each index's documents
     * count apart, so u5, tagged red in both, holds two documents.
     */
    public void testATermsLevelUnderOneOfSeveralValuesCountsEachIndexsDocuments() {
        Terms t = (Terms) over(
            AggregationBuilders.terms("t")
                .field("tags")
                .subAggregation(
                    AggregationBuilders.terms("u").field("uid").size(MULTI_ROWS + SHIFT).subAggregation(AggregationBuilders.cardinality("c").field("name.keyword"))
                ),
            MULTI_A,
            MULTI_B
        ).get("t");
        Terms red = t.getBucketByKey("red").getAggregations().get("u");
        // A's ten documents and B's five even ones: u0 to u9, u11 and u13.
        assertEquals(12, red.getBuckets().size());
        assertEquals(2, red.getBucketByKey("u5").getDocCount());
        assertEquals(1, ((InternalCardinality) red.getBucketByKey("u5").getAggregations().get("c")).getValue());
        assertEquals(1, red.getBucketByKey("u11").getDocCount());
        Terms blue = t.getBucketByKey("blue").getAggregations().get("u");
        assertEquals(2, blue.getBucketByKey("u6").getDocCount());
    }

    /**
     * A range over a field of several values, which reads the documents any
     * of whose values falls in a range by id from one table, is refused over
     * several indices rather than read from the first index's documents.
     */
    public void testARangeOverAFieldOfSeveralValuesIsRefusedOverSeveral() {
        InfinoAggregationProcessor.Unsupported e = expectThrows(
            InfinoAggregationProcessor.Unsupported.class,
            () -> over(
                AggregationBuilders.range("r").field("n").addRange(0, SHIFT).subAggregation(AggregationBuilders.cardinality("c").field("uid")),
                MULTI_A,
                MULTI_B
            )
        );
        assertEquals(
            "[infino] a bucket over [n], which documents give several values, read per document over several indices read as one is not served",
            e.getMessage()
        );
    }

    /**
     * A global bucket reads rows the query does not keep, which the union of
     * several indices does not hold: over a cardinality it is refused rather
     * than answered from the query's rows only.
     */
    public void testAGlobalCardinalityIsRefusedOverSeveral() {
        InfinoAggregationProcessor.Unsupported e = expectThrows(
            InfinoAggregationProcessor.Unsupported.class,
            () -> over(AggregationBuilders.global("g").subAggregation(AggregationBuilders.cardinality("c").field("user")), WITH, WITHOUT)
        );
        assertEquals(
            "[infino] aggregation [g] of type [global] with a cardinality or percentiles under it, over several indices, is not served",
            e.getMessage()
        );
    }

    /** The message an aggregation on {@code field} over indices that do not map it to one field is refused with. */
    private static String notOneField(String agg, String field) {
        return "[infino] aggregation [" + agg + "] on [" + field + "] over several indices that do not map it to the same field is not served";
    }

    /**
     * A field renamed in one index, with an alias under its old name: the
     * name reads column hostname in one table and host.name in the other.
     * The union carries one column per name, so whichever plan came first,
     * the other index's values were left out, or its branch named a column
     * its table does not have. Refused, either way round; a field both map
     * alike is still served beside it.
     */
    public void testAFieldNamingDifferentColumnsIsRefused() {
        CardinalityAggregationBuilder byHost = AggregationBuilders.cardinality("c").field("hostname");
        for (String[] tables : List.of(new String[] { HOSTNAME, RENAMED }, new String[] { RENAMED, HOSTNAME })) {
            InfinoAggregationProcessor.Unsupported e = expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> over(byHost, tables));
            assertEquals(notOneField("c", "hostname"), e.getMessage());
            e = expectThrows(
                InfinoAggregationProcessor.Unsupported.class,
                () -> over(AggregationBuilders.terms("t").field("user").subAggregation(byHost), tables)
            );
            assertEquals(notOneField("c", "hostname"), e.getMessage());
            assertEquals(3, ((InternalCardinality) over(AggregationBuilders.cardinality("c").field("user"), tables).get("c")).getValue());
        }
        // An alias to p in one index and to q in the other.
        InfinoAggregationProcessor.Unsupported e = expectThrows(
            InfinoAggregationProcessor.Unsupported.class,
            () -> over(AggregationBuilders.sum("s").field("x"), X_TO_P, X_TO_Q)
        );
        assertEquals(notOneField("s", "x"), e.getMessage());
    }

    /**
     * A number alias one index maps and the other does not, though it holds
     * the column: stock reads the alias as unmapped there. Read as doubles
     * like a field of numbers of two kinds, a percentile of it took in the
     * other index's n. Refused, and n itself is still served.
     */
    public void testANumberAliasOneIndexMapsIsRefused() {
        for (String[] tables : List.of(new String[] { N_ALIASED, N_PLAIN }, new String[] { N_PLAIN, N_ALIASED })) {
            InfinoAggregationProcessor.Unsupported e = expectThrows(
                InfinoAggregationProcessor.Unsupported.class,
                () -> over(AggregationBuilders.percentiles("p").field("a").percentiles(100), tables)
            );
            assertEquals(notOneField("p", "a"), e.getMessage());
            InternalTDigestPercentiles p = (InternalTDigestPercentiles) over(AggregationBuilders.percentiles("p").field("n").percentiles(100), tables)
                .get("p");
            assertEquals(100, p.percentile(100), 0);
        }
    }

    /**
     * A field mapped as a long in one index and a float in the other, some
     * documents of each giving it several values: their lists, of longs and
     * of doubles, cannot be read as one, and without them a metric left out
     * every document of several values. Refused.
     */
    public void testListsOfLongsAndOfDoublesAreRefused() {
        InfinoAggregationProcessor.Unsupported e = expectThrows(
            InfinoAggregationProcessor.Unsupported.class,
            () -> over(AggregationBuilders.sum("s").field("n"), LIST_LONG, LIST_FLOAT)
        );
        assertEquals("[infino] aggregation [s] on [n] over several indices that map it as different types is not served", e.getMessage());
    }
}

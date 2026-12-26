/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.infino.InfinoNative.Column;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;
import org.opensearch.script.Script;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.InternalAggregations;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.histogram.Histogram;
import org.opensearch.search.aggregations.bucket.histogram.LongBounds;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.CardinalityAggregationBuilder;
import org.opensearch.search.aggregations.metrics.InternalCardinality;
import org.opensearch.search.aggregations.metrics.InternalTDigestPercentiles;
import org.opensearch.search.aggregations.metrics.Sum;
import org.opensearch.search.aggregations.metrics.TopHits;
import org.opensearch.search.aggregations.metrics.ValueCount;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.Set;
import java.util.stream.Collectors;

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
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).aggregation(agg);
        long now = System.currentTimeMillis();
        List<InfinoSearch.Plan> plans = new ArrayList<>();
        List<String> indices = new ArrayList<>();
        for (String t : tables) {
            plans.add(InfinoSearch.plan(t, source, now));
            indices.add(t);
        }
        return new InfinoAggregationProcessor(new Index(tables[0], "_na_")).evaluateOver(List.of(agg), plans.get(0), plans, indices, null, null)
            .aggregations();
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
                    agg.subAggregation(minimumCounted("inner"));
                }
                if (randomBoolean()) {
                    agg.subAggregation(AggregationBuilders.sum("s").field("v"));
                }
                // Zero-count terms are refused beside a cardinality over several indices.
                boolean zeroCounts = agg instanceof TermsAggregationBuilder t && t.minDocCount() == 0;
                if (!zeroCounts && randomIntBetween(0, 3) == 0) {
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
            // Buckets that do reach it are still limited.
            index(b.getName(), rows.subList(0, most + 1));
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

    /** Two shards of one index are read as one with hits under a minimum, each hit from either table. */
    public void testAMinimumCountAboveTopHitsReadsTheShardsOfOneIndexTogether() {
        Index index = new Index("over_several_a", "_na_");
        TermsAggregationBuilder agg = AggregationBuilders.terms("t").field("uid").minDocCount(2);
        agg.subAggregation(AggregationBuilders.topHits("h").size(5));
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("uid", "u5")).aggregation(agg);
        long now = System.currentTimeMillis();
        List<InfinoSearch.Plan> plans = List.of(InfinoSearch.plan(MULTI_A, source, now, InfinoAccess.NONE), InfinoSearch.plan(MULTI_B, source, now, InfinoAccess.NONE));
        Terms t = (Terms) InfinoExactAggregation.overAll(List.of(agg), List.of(index, index), plans, List.of(InfinoAccess.NONE, InfinoAccess.NONE), null, null).get("t");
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
     * The engine cannot compare a union's column with the first table's own
     * where the tables store it as different types, of any kind; it can once
     * the union reads it as one.
     */
    public void testAComparisonNeedsOneTypeForEveryKind() {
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
            Exception e = expectThrows(RuntimeException.class, () -> InfinoNative.sqlRows(apart));
            assertTrue(s[1] + ": " + e.getMessage(), e.getMessage().contains("Invalid comparison operation"));
            String together = afterDropping(
                s[3],
                "arrow_cast(v, '" + s[1] + "')",
                "arrow_cast(v, '" + s[2] + "')",
                InfinoAggregationProcessor.readAs(first, type, false, first),
                InfinoAggregationProcessor.readAs(second, type, false, second)
            );
            // The first table's second key is left out, as the group its shard dropped.
            assertEquals(s[1], List.of(1L, 4L), InfinoNative.sqlRows(together).stream().map(row -> ((Number) row.get("n")).longValue()).toList());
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
                AggregationBuilders.terms("t").field("uid").size(size).shardSize(size).subAggregation(AggregationBuilders.cardinality("c").field("name.keyword"))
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
     * A global bucket and a terms level at {@code min_doc_count} 0 read rows
     * the query does not keep, which the union of several indices does not
     * hold: beside a cardinality over several indices each is refused rather
     * than answered from the query's rows only.
     */
    public void testAggregationsOfRowsTheQueryDropsAreRefusedOverSeveral() {
        InfinoAggregationProcessor.Unsupported e = expectThrows(
            InfinoAggregationProcessor.Unsupported.class,
            () -> over(AggregationBuilders.global("g").subAggregation(AggregationBuilders.cardinality("c").field("user")), WITH, WITHOUT)
        );
        assertEquals(
            "[infino] aggregation [g] of type [global] with a cardinality or percentiles under it, over several indices, is not served",
            e.getMessage()
        );
        AggregationBuilder zeroCounts = AggregationBuilders.terms("t")
            .field("user")
            .minDocCount(0)
            .subAggregation(AggregationBuilders.cardinality("c").field("latency"));
        e = expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> over(zeroCounts, WITH, WITHOUT));
        assertEquals(
            "[infino] an aggregation that reads rows the query does not keep, with an exact aggregation over several indices, is not served",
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

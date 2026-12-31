/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.Version;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.logging.Loggers;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.Strings;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.indices.breaker.CircuitBreakerService;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.indices.breaker.HierarchyCircuitBreakerService;
import org.opensearch.script.Script;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.Aggregation;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.aggregations.bucket.MultiBucketsAggregation;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregation;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.CompositeValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.DateHistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.HistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.filter.Filter;
import org.opensearch.search.aggregations.bucket.filter.FiltersAggregator;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.histogram.DoubleBounds;
import org.opensearch.search.aggregations.bucket.histogram.Histogram;
import org.opensearch.search.aggregations.bucket.histogram.LongBounds;
import org.opensearch.search.aggregations.bucket.range.Range;
import org.opensearch.search.aggregations.bucket.range.RangeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.terms.SignificantTerms;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.Cardinality;
import org.opensearch.search.aggregations.metrics.Percentiles;
import org.opensearch.search.aggregations.metrics.PercentilesConfig;
import org.opensearch.search.aggregations.metrics.Stats;
import org.opensearch.search.aggregations.metrics.TopHits;
import org.opensearch.search.aggregations.support.ValueType;
import org.opensearch.search.aggregations.support.ValuesSourceAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.IntSummaryStatistics;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.lessThanOrEqualTo;

/** What is under a level's buckets is read for all of them together, and is what each bucket's documents give alone. */
public class InfinoAggregationUnderGroupsTests extends OpenSearchTestCase {

    private static final String TABLE = "under_groups";
    /** More rows than are ever grouped here rather than by the engine. */
    private static final int ROWS = InfinoAggregationProcessor.MAX_WALKED_ROWS + 1_000;
    private static final long START = 1_700_000_040_000L;
    private static final int FEW = 5;
    private static final int MANY = 200;
    /** Keys that pass the engine's limit of connectives in pairs with a few others, each pair named on its own. */
    private static final int KEYS = 500;
    /** Longs in order, each apart from the double nearest to it. */
    private static final List<Long> HUGE = List.of(-3_356_064_425_258_417_221L, 3_356_064_425_258_417_221L, 4_060_817_394_486_017_793L, 6_300_002_266_959_933_145L);

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"few\":{\"type\":\"integer\"},\"many\":{\"type\":\"integer\"},\"n\":{\"type\":\"long\"},"
            + "\"tag\":{\"type\":\"keyword\"},\"several\":{\"type\":\"keyword\"},\"message\":{\"type\":\"text\"},\"at\":{\"type\":\"date\"},"
            + "\"numbers\":{\"type\":\"long\"},\"host\":{\"properties\":{\"Name\":{\"type\":\"keyword\"}}},\"same\":{\"type\":\"keyword\"},\"zero\":{\"type\":\"double\"},\"huge\":{\"type\":\"long\"},\"span\":{\"type\":\"integer_range\"},\"ips\":{\"type\":\"ip\"},\"ratio\":{\"type\":\"double\"},\"sometimes\":{\"type\":\"double\"},"
            + "\"flag\":{\"type\":\"boolean\"},\"times\":{\"type\":\"date\"},\"sizes\":{\"type\":\"double\"},\"zeros\":{\"type\":\"double\"},\"seldom\":{\"type\":\"date\"},\"number\":{\"type\":\"double\"},\"decimal\":{\"type\":\"double\"},\"below\":{\"type\":\"long\"},\"small\":{\"type\":\"float\"},\"far\":{\"type\":\"date\"}}}");
        String[] ids = IntStream.range(0, ROWS).mapToObj(Integer::toString).toArray(String[]::new);
        String[] docs = IntStream.range(0, ROWS).mapToObj(i -> "{\"few\":" + i % FEW + ",\"many\":" + i % MANY + ",\"n\":" + i * 7 % 101
            + (i % 11 == 0 ? "" : ",\"tag\":\"t" + i % 13 + "\"") + ",\"several\":[\"s" + i % 3 + "\",\"s" + i % 7 + "\"],\"message\":\"" + (i % 17 == 0 ? "rare word" : "word")
            + "\",\"at\":" + (START + i * 60_000L) + ",\"numbers\":[" + i % 9 + "," + i % 31 + "],\"same\":\"same\""
            + ",\"host\":{\"Name\":\"h" + i % 4 + "\"},\"only list\":[\"o" + i % 2 + "\",\"o" + i % 5 + "\"],\"zero\":" + (i % 3 == 0 ? "-0.0" : i % 3 == 1 ? "0.0" : "1.5")
            + ",\"huge\":" + HUGE.get(i / 3 % HUGE.size()) + ",\"span\":{\"gte\":" + i % 20 + ",\"lte\":" + (i % 20 + i % 7) + "},\"ips\":[\"10.0.0." + i % 5 + "\",\"::" + (i % 3 + 1) + "\"],\"ratio\":" + i % 4 * 0.1 + (i % 3 == 0 ? "" : ",\"sometimes\":" + i % 40 + ",\"seldom\":" + (START + i * 60_000L))
            + ",\"decimal\":" + (i % KEYS > 0 ? Double.toString(i % KEYS * 0.1) : i / KEYS % 2 == 0 ? "-0.0" : "0.0") + ",\"below\":" + (-1 - i % KEYS) + ",\"small\":" + i % 1500 * 0.1
            + ",\"number\":" + i % 1500 * 0.5 + ",\"far\":" + (START + i % 1500 * 1000L) + ",\"flag\":" + (i % 3 == 0) + ",\"times\":[" + (START + i % 8 * 1000L) + "," + (START + i % 5 * 1000L) + "],\"sizes\":[" + i % 6 * 0.5 + "," + i % 5 * 0.25 + "],\"zeros\":[" + (i % 2 == 0 ? "-0.0" : "0.0") + ",12]}").toArray(String[]::new);
        assertEquals(ROWS, InfinoNative.indexBatch(TABLE, ids, docs, ROWS).ok());
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static AggregationBuilder range() {
        return AggregationBuilders.range("range").field("n").addUnboundedTo(30).addRange(20, 60).addUnboundedFrom(99_999);
    }

    private static AggregationBuilder filters() {
        return AggregationBuilders.filters("filters",
            new FiltersAggregator.KeyedFilter("tag", QueryBuilders.termQuery("tag", "t3")),
            new FiltersAggregator.KeyedFilter("text", QueryBuilders.matchQuery("message", "rare"))
        ).otherBucket(true);
    }

    /** What to read under a level, by name: each is read whole for every bucket. */
    private static Map<String, List<Supplier<AggregationBuilder>>> together() {
        Map<String, List<Supplier<AggregationBuilder>>> out = new LinkedHashMap<>();
        out.put("a range", List.of(InfinoAggregationUnderGroupsTests::range));
        out.put("a range with a level in it", List.of(() -> range().subAggregation(AggregationBuilders.terms("tags").field("tag").size(3))));
        out.put("filters with a metric", List.of(() -> filters().subAggregation(AggregationBuilders.avg("avg").field("n"))));
        out.put("filters with an HDR metric", List.of(() -> filters().subAggregation(AggregationBuilders.percentiles("p").field("n").percentilesConfig(new PercentilesConfig.Hdr()))));
        out.put("a filter in a filter", List.of(() -> AggregationBuilders.filter("low", QueryBuilders.rangeQuery("n").lt(50))
            .subAggregation(AggregationBuilders.filter("tagged", QueryBuilders.existsQuery("tag")).subAggregation(AggregationBuilders.sum("sum").field("n")))));
        out.put("levels side by side", List.of(
            () -> AggregationBuilders.terms("tags").field("tag").size(4),
            () -> AggregationBuilders.histogram("n").field("n").interval(25).minDocCount(1),
            InfinoAggregationUnderGroupsTests::range
        ));
        out.put("a level over a field of several values", List.of(() -> AggregationBuilders.missing("none").field("tag").subAggregation(AggregationBuilders.terms("several").field("several"))));
        out.put("top hits", List.of(() -> range().subAggregation(AggregationBuilders.topHits("top").size(2).sort("at", SortOrder.DESC))));
        List<BucketOrder> orders = List.of(BucketOrder.count(false), BucketOrder.key(true), BucketOrder.key(false), BucketOrder.count(true), BucketOrder.aggregation("avg", true));
        for (BucketOrder order : orders) {
            // Twenty hold every term; three are full where a bucket holds many.
            for (int size : order == orders.get(3) || order == orders.get(4) ? List.of(20) : List.of(20, 3)) {
                out.put(size + " terms, those with no row too, by " + Strings.toString(XContentType.JSON, order), List.of(
                    () -> empty("tags", size, order),
                    () -> range().subAggregation(empty("tags", size, order).subAggregation(AggregationBuilders.terms("inner").field("few").size(2)))
                ));
            }
        }
        return out;
    }

    /** The terms of the index in {@code order}, those no row of the bucket holds too. */
    private static AggregationBuilder empty(String name, int size, BucketOrder order) {
        return AggregationBuilders.terms(name).field("tag").minDocCount(0).size(size).shardSize(size).order(order).subAggregation(AggregationBuilders.avg("avg").field("n"));
    }

    /** The statements a search runs follow from its shape, not from how many buckets the data gives a level. */
    public void testTheStatementsDoNotGrowWithTheBuckets() {
        together().forEach((name, under) -> assertEquals(name, statements("few", under), statements("many", under)));
    }

    /** However many buckets are keyed by decimals, dates or negative numbers, they are read together, as each holds alone. */
    public void testManyBucketsOfNumbersAndDates() {
        List<Supplier<AggregationBuilder>> under = List.of(
            () -> AggregationBuilders.histogram("n").field("n").interval(25).minDocCount(1),
            () -> AggregationBuilders.terms("tags").field("tag").size(3)
        );
        // The first decimals are both zeros.
        for (List<String> fields : List.of(List.of("flag", "decimal"), List.of("flag", "far"), List.of("below", "huge"), List.of("number"), List.of("far"), List.of("small"))) {
            int many = fields.size() == 1 ? 3 * KEYS : KEYS;
            List<Integer> ran = new ArrayList<>();
            List<Boolean> joined = new ArrayList<>();
            for (int size : List.of(FEW, many)) {
                InfinoSqlStatements statements = new InfinoSqlStatements();
                List<Aggregations> found = new ArrayList<>();
                withStatements(statements, () -> found.add(search(QueryBuilders.matchAllQuery(), levels(fields, size, under))));
                ran.add(statements.sql.size());
                joined.add(statements.sql.stream().anyMatch(sql -> sql.contains("EXISTS")));
                assertHoldWhatTheyHoldAlone(found.get(0), fields, QueryBuilders.boolQuery(), under);
            }
            // Many groups may be read once more before they are known to be too many to rank here.
            assertTrue(fields + " " + ran, ran.get(1) <= ran.get(0) + 1);
            // The keys of one level are a list, by which the engine skips files.
            assertEquals(fields.toString(), List.of(false, fields.size() > 1), joined);
        }
        List<Supplier<AggregationBuilder>> odd = List.of(() -> AggregationBuilders.significantTerms("odd").field("tag"));
        InfinoSqlStatements statements = new InfinoSqlStatements();
        List<Aggregations> found = new ArrayList<>();
        withStatements(statements, () -> found.add(search(QueryBuilders.matchAllQuery(), levels(List.of("flag", "decimal"), KEYS, odd))));
        assertTrue(statements.sql.size() + " statements", statements.sql.size() < 20);
        assertHoldWhatTheyHoldAlone(found.get(0), List.of("flag", "decimal"), QueryBuilders.boolQuery(), odd);
        // A document is in the bucket of each of its values.
        assertHoldWhatTheyHoldAlone(search(QueryBuilders.matchAllQuery(), levels(List.of("several"), KEYS, odd)), List.of("several"), QueryBuilders.boolQuery(), odd);
    }

    /** What is under hundreds of decimals under a flag, a distinct count in it, is read over two indices as over the one that holds it. */
    public void testManyBucketsOfDecimalsOverTwoIndices() {
        String other = TABLE + "_other";
        InfinoNative.dropTable(other);
        try {
            InfinoNative.ensureTable(other, "{\"properties\":{\"n\":{\"type\":\"long\"},\"tag\":{\"type\":\"keyword\"},\"flag\":{\"type\":\"boolean\"},\"decimal\":{\"type\":\"double\"}}}");
            assertEquals(1, InfinoNative.indexBatch(other, new String[] { "0" }, new String[] { "{\"n\":1,\"flag\":true,\"decimal\":1000.5}" }, 1).ok());
            SearchSourceBuilder source = searching(
                QueryBuilders.matchAllQuery(),
                levels(List.of("flag", "decimal"), KEYS + 1, List.of(
                    () -> AggregationBuilders.terms("tags").field("tag").size(3).subAggregation(AggregationBuilders.cardinality("distinct").field("n"))
                ))
            );
            List<? extends Terms.Bucket> alone = aggregations(source).<Terms>get("level").getBuckets();
            List<? extends Terms.Bucket> both = search(List.of(TABLE, other), source).<Terms>get("level").getBuckets();
            assertEquals(List.of(2, 2), List.of(alone.size(), both.size()));
            for (int i = 0; i < both.size(); i++) {
                List<String> expected = figures(alone.get(i));
                assertEquals(KEYS, expected.size());
                // The one document of the other index comes last under its flag.
                assertEquals(expected, figures(both.get(i)).subList(0, KEYS));
            }
        } finally {
            InfinoNative.dropTable(other);
        }
    }

    /** The key, count and aggregations of each bucket under {@code flag}. */
    private static List<String> figures(Terms.Bucket flag) {
        List<String> out = new ArrayList<>();
        for (Terms.Bucket b : flag.getAggregations().<Terms>get("level").getBuckets()) {
            out.add(b.getKeyAsString() + " " + b.getDocCount() + " " + shown((Aggregations) b.getAggregations()));
        }
        return out;
    }

    /** A terms level of {@code size} over each of {@code fields}, in the order of their keys, one under another. */
    private static AggregationBuilder levels(List<String> fields, int size, List<Supplier<AggregationBuilder>> under) {
        AggregationBuilder level = AggregationBuilders.terms("level").field(fields.get(0)).size(size).order(BucketOrder.key(true));
        return with(level, fields.size() == 1 ? under : List.of(() -> levels(fields.subList(1, fields.size()), size, under)));
    }

    /** Checks ten or fewer buckets of each of the {@link #levels} over {@code fields} against searches of their own. */
    private static void assertHoldWhatTheyHoldAlone(Aggregations found, List<String> fields, BoolQueryBuilder in, List<Supplier<AggregationBuilder>> under) {
        List<? extends Terms.Bucket> buckets = found.<Terms>get("level").getBuckets();
        assertFalse(buckets.isEmpty());
        for (int i = 0; i < buckets.size(); i += Math.max(1, buckets.size() / 10)) {
            Terms.Bucket bucket = buckets.get(i);
            BoolQueryBuilder own = QueryBuilders.boolQuery().filter(in).filter(QueryBuilders.termQuery(fields.get(0), fields.get(0).equals("flag") ? bucket.getKeyAsString() : bucket.getKey()));
            if (fields.size() > 1) {
                assertHoldWhatTheyHoldAlone(bucket.getAggregations(), fields.subList(1, fields.size()), own, under);
                continue;
            }
            SearchSourceBuilder alone = new SearchSourceBuilder().size(0).query(own);
            under.forEach(a -> alone.aggregation(a.get()));
            assertEquals(own.toString(), shown(aggregations(alone)), shown((Aggregations) bucket.getAggregations()));
        }
    }

    /** Nothing is read for a term no row of a group holds, and full groups share the read of what else they hold. */
    public void testTermsWithoutARowCostNoStatementEach() {
        for (AggregationBuilder read : List.of(AggregationBuilders.significantTerms("odd").field("few"), AggregationBuilders.topHits("top").size(1).sort("at", SortOrder.DESC))) {
            List<Integer> ran = new ArrayList<>();
            for (int least : List.of(1, 0)) {
                AggregationBuilder tags = AggregationBuilders.terms("tags").field("tag").size(20).minDocCount(least).subAggregation(read);
                ran.add(statements("few", List.of(() -> AggregationBuilders.filter("two", QueryBuilders.termsQuery("tag", "t0", "t1")).subAggregation(tags))));
            }
            assertTrue(read.getName() + " " + ran, ran.get(1) <= ran.get(0) + 2);
        }
        List<Supplier<AggregationBuilder>> full = List.of(() -> empty("tags", 3, BucketOrder.count(true)));
        assertEquals(statements("few", full), statements("many", full));
    }

    /** More terms than a statement may list, of numbers and dates, are read under full groups, and those without a row are named in no statement. */
    public void testMoreTermsThanAStatementListsWithoutARow() {
        for (String field : List.of("far", "number")) {
            Supplier<AggregationBuilder> least = () -> AggregationBuilders.terms("terms").field(field).size(10).shardSize(10).minDocCount(0).order(BucketOrder.count(true));
            // The one bucket of the first holds every term, so all of them are read.
            for (String parent : List.of("same", "few")) {
                Terms level = search(QueryBuilders.matchAllQuery(), AggregationBuilders.terms("level").field(parent).subAggregation(least.get())).get("level");
                assertFalse(level.getBuckets().isEmpty());
                for (MultiBucketsAggregation.Bucket bucket : level.getBuckets()) {
                    SearchSourceBuilder alone = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery(parent, bucket.getKey())).aggregation(least.get());
                    assertEquals(shown(aggregations(alone)), shown((Aggregations) bucket.getAggregations()));
                }
            }
        }
        InfinoSqlStatements ran = new InfinoSqlStatements();
        AggregationBuilder nested = AggregationBuilders.terms("tags").field("tag").size(20).minDocCount(0).subAggregation(
            AggregationBuilders.terms("numbers").field("number").size(500).minDocCount(0).subAggregation(AggregationBuilders.terms("flags").field("flag").minDocCount(0))
        );
        withStatements(ran, () -> assertEquals(13, search(QueryBuilders.termsQuery("number", new double[] { 0, 0.5, 1 }), nested).<Terms>get("tags").getBuckets().size()));
        ran.sql.forEach(sql -> assertTrue(sql, InfinoAggregationProcessor.connectives(sql) < 60));
    }

    /** The limit of buckets counts the terms a group answers with, not the more it was read with. */
    public void testTermsWithoutARowCountAsTheAnswerHoldsThem() {
        AggregationBuilder level = AggregationBuilders.terms("level").field("many").size(MANY).subAggregation(AggregationBuilders.terms("tags").field("tag").size(3).minDocCount(0));
        withMaxBuckets(MANY * 4, () -> {
            Terms found = search(QueryBuilders.matchAllQuery(), level).get("level");
            assertEquals(MANY, found.getBuckets().size());
            found.getBuckets().forEach(bucket -> assertEquals(3, bucket.getAggregations().<Terms>get("tags").getBuckets().size()));
        });
        withMaxBuckets(MANY * 2, () -> expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> search(QueryBuilders.matchAllQuery(), level)));
    }

    /** Each bucket holds what its aggregations answer over its own documents. */
    public void testEachBucketHoldsWhatItsDocumentsGive() {
        Map<String, List<Supplier<AggregationBuilder>>> cases = together();
        cases.put("ranges a document is in by any of its values", List.of(InfinoAggregationUnderGroupsTests::numbers));
        // Buckets of two and of five of the index's terms, where the three first in order may be ones without a row.
        for (BucketOrder order : List.of(BucketOrder.count(true), BucketOrder.aggregation("avg", true))) {
            cases.put("some of the terms, by " + Strings.toString(XContentType.JSON, order), List.of(() -> AggregationBuilders.filters("some",
                new FiltersAggregator.KeyedFilter("two", QueryBuilders.termsQuery("tag", "t0", "t1")),
                new FiltersAggregator.KeyedFilter("five", QueryBuilders.termsQuery("tag", "t0", "t1", "t10", "t11", "t12"))
            ).subAggregation(empty("tags", 3, order))));
        }
        cases.put("significant terms", List.of(() -> filters().subAggregation(AggregationBuilders.significantTerms("odd").field("tag"))));
        cases.put("a text filter", List.of(() -> AggregationBuilders.filter("rare", QueryBuilders.matchQuery("message", "rare"))));
        cases.put("conditions on a field that is only a list", List.of(
            () -> AggregationBuilders.filter("one", QueryBuilders.termQuery("only list", "o1")).subAggregation(AggregationBuilders.terms("tags").field("tag")),
            () -> AggregationBuilders.filter("not", QueryBuilders.boolQuery().mustNot(QueryBuilders.termsQuery("only list", "o1", "o3"))).subAggregation(AggregationBuilders.topHits("top").size(2).sort("at", SortOrder.DESC))
        ));
        cases.forEach((name, under) -> {
            for (String field : List.of("few", "tag", "host.Name", "several", "only list", "zero")) {
                AggregationBuilder level = AggregationBuilders.terms("level").field(field).size(20);
                MultiBucketsAggregation buckets = search(QueryBuilders.matchAllQuery(), with(level, under)).get("level");
                assertFalse(buckets.getBuckets().isEmpty());
                for (MultiBucketsAggregation.Bucket bucket : buckets.getBuckets()) {
                    SearchSourceBuilder alone = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery(field, bucket.getKey()));
                    under.forEach(a -> alone.aggregation(a.get()));
                    assertEquals(name + " under " + field + " " + bucket.getKeyAsString(), shown(aggregations(alone)), shown((Aggregations) bucket.getAggregations()));
                }
            }
        });
    }

    /** The query's own condition on a field that is only a list holds beside the levels that read its values. */
    public void testAQueryOnAFieldThatIsOnlyAList() {
        AggregationBuilder level = AggregationBuilders.terms("level").field("only list").order(BucketOrder.key(true)).subAggregation(numbers());
        Terms found = search(QueryBuilders.termQuery("only list", "o3"), level).get("level");
        Map<String, Long> held = new TreeMap<>();
        IntStream.range(0, ROWS).filter(i -> i % 5 == 3).forEach(i -> Stream.of("o" + i % 2, "o3").distinct().forEach(value -> held.merge(value, 1L, Long::sum)));
        assertEquals(held.toString(), found.getBuckets().stream().collect(Collectors.toMap(Terms.Bucket::getKeyAsString, Terms.Bucket::getDocCount, Long::sum, TreeMap::new)).toString());
    }

    /** A limit that only what is asked for fits in changes no bucket. */
    public void testALowLimitChangesNoAnswer() {
        Supplier<AggregationBuilder> all = () -> AggregationBuilders.filter("all", QueryBuilders.rangeQuery("n").lt(101))
            .subAggregation(AggregationBuilders.percentiles("p").field("n").percentilesConfig(new PercentilesConfig.Hdr()));
        // More hits asked for than a bucket has documents, so one given twice shows.
        AggregationBuilder low = AggregationBuilders.filter("low", QueryBuilders.rangeQuery("n").lt(5))
            .subAggregation(AggregationBuilders.topHits("top").size(9).sort("at", SortOrder.DESC));
        Map<AggregationBuilder, Integer> limits = Map.of(
            AggregationBuilders.terms("level").field("few").subAggregation(all.get()), 50,
            AggregationBuilders.histogram("level").field("few").interval(1).subAggregation(AggregationBuilders.terms("tags").field("tag").size(20).subAggregation(all.get())), 70,
            AggregationBuilders.terms("level").field("tag").size(20).subAggregation(AggregationBuilders.histogram("many").field("many").interval(20).subAggregation(low)), 200
        );
        limits.forEach((level, most) -> {
            String whole = shown(search(QueryBuilders.matchAllQuery(), level));
            withMaxBuckets(most, () -> assertEquals(whole, shown(search(QueryBuilders.matchAllQuery(), level))));
        });
    }

    /** Top hits come in their order under two levels that both hold -0.0 and 0.0 as one bucket. */
    public void testTopHitsUnderTwoLevelsOfBothZeros() {
        String table = "under_groups_zeros";
        int rows = 400;
        String[] zeros = { "-0.0", "0.0", "1.5", "2.5" };
        String[] ids = IntStream.range(0, rows).mapToObj(Integer::toString).toArray(String[]::new);
        String[] docs = IntStream.range(0, rows).mapToObj(i -> "{\"v\":" + zeros[i / 4 % 2] + ",\"w\":" + zeros[i % 4] + ",\"i\":" + i + "}").toArray(String[]::new);
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"v\":{\"type\":\"double\"},\"w\":{\"type\":\"double\"},\"i\":{\"type\":\"long\"}}}");
            assertEquals(rows, InfinoNative.indexBatch(table, ids, docs, rows).ok());
            Supplier<AggregationBuilder> top = () -> AggregationBuilders.topHits("top").size(3).sort("i", SortOrder.DESC);
            for (boolean filtered : new boolean[] { false, true }) {
                AggregationBuilder inner = AggregationBuilders.terms("w").field("w").subAggregation(
                    filtered ? AggregationBuilders.filter("all", QueryBuilders.existsQuery("i")).subAggregation(top.get()) : top.get()
                );
                Terms outer = search(List.of(table), new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.terms("v").field("v").subAggregation(inner))).get("v");
                assertEquals(1, outer.getBuckets().size());
                List<? extends Terms.Bucket> buckets = outer.getBuckets().get(0).getAggregations().<Terms>get("w").getBuckets();
                assertEquals(3, buckets.size());
                for (Terms.Bucket bucket : buckets) {
                    double key = bucket.getKeyAsNumber().doubleValue();
                    Aggregations of = filtered ? bucket.getAggregations().<Filter>get("all").getAggregations() : bucket.getAggregations();
                    List<String> last = IntStream.range(0, rows).map(i -> rows - 1 - i).filter(i -> Double.parseDouble(zeros[i % 4]) == key).limit(3).mapToObj(Integer::toString).toList();
                    assertEquals(filtered + " " + key, last, ids(of.<TopHits>get("top")));
                }
            }
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** A small answer over a field that is only a list is read once for the levels side by side. */
    public void testLevelsSideBySideOverAFieldThatIsOnlyAList() {
        InfinoSqlStatements ran = new InfinoSqlStatements();
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("many", 3))
            .aggregation(AggregationBuilders.terms("list").field("only list"))
            .aggregation(AggregationBuilders.terms("tags").field("tag"));
        withStatements(ran, () -> {
            Terms list = aggregations(source).get("list");
            assertEquals(Map.of("o1", 26L, "o3", 26L), list.getBuckets().stream().collect(Collectors.toMap(Terms.Bucket::getKeyAsString, Terms.Bucket::getDocCount)));
        });
        assertEquals(ran.sql.toString(), 1, ran.sql.size());
    }

    /** Dates in and out of the range nanoseconds hold are significant terms side by side. */
    public void testSignificantDatesFarApart() {
        String table = "under_groups_far";
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"at\":{\"type\":\"date\"},\"n\":{\"type\":\"long\"}}}");
            String[] ids = IntStream.range(0, 12).mapToObj(Integer::toString).toArray(String[]::new);
            String[] docs = IntStream.range(0, 12).mapToObj(i -> "{\"at\":" + (i > 5 ? 0 : i % 2 == 0 ? START : -14_831_769_600_000L) + ",\"n\":" + (i > 5 ? 2 : 1) + "}").toArray(String[]::new);
            assertEquals(12, InfinoNative.indexBatch(table, ids, docs, 12).ok());
            SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(QueryBuilders.termQuery("n", 1)).aggregation(AggregationBuilders.significantTerms("odd").field("at").minDocCount(1));
            SignificantTerms odd = search(List.of(table), source).get("odd");
            assertEquals(2, odd.getBuckets().size());
            odd.getBuckets().forEach(bucket -> assertEquals(3, bucket.getSupersetDf()));
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** A histogram's buckets of longs a double cannot tell apart hold their documents, whichever side works their keys out. */
    public void testBucketsOfLongsPastWhatADoubleHolds() {
        List<Supplier<AggregationBuilder>> under = List.of(
            () -> AggregationBuilders.filter("low", QueryBuilders.rangeQuery("n").lt(50)).subAggregation(AggregationBuilders.terms("few").field("few")),
            () -> AggregationBuilders.terms("tags").field("tag").size(20),
            () -> AggregationBuilders.topHits("top").size(2).sort("at", SortOrder.DESC)
        );
        for (double interval : new double[] { 1, 7, 10, 1000 }) {
            for (QueryBuilder query : List.of(QueryBuilders.matchAllQuery(), QueryBuilders.rangeQuery("many").lt(12))) {
                for (Supplier<AggregationBuilder> read : under) {
                    MultiBucketsAggregation level = search(query, with(AggregationBuilders.histogram("level").field("huge").interval(interval).minDocCount(1), List.of(read))).get("level");
                    assertEquals(HUGE.size(), level.getBuckets().size());
                    for (int i = 0; i < HUGE.size(); i++) {
                        QueryBuilder own = QueryBuilders.boolQuery().filter(query).filter(QueryBuilders.termQuery("huge", HUGE.get(i)));
                        SearchSourceBuilder alone = new SearchSourceBuilder().size(0).query(own).aggregation(read.get());
                        assertEquals(interval + " " + HUGE.get(i), shown(aggregations(alone)), shown((Aggregations) level.getBuckets().get(i).getAggregations()));
                    }
                }
            }
        }
    }

    /** Buckets whose keys would read alike put together keep what is their own. */
    public void testKeysWithControlCharactersStayApart() {
        String table = "under_groups_control";
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"a\":{\"type\":\"keyword\"},\"b\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
            String[] docs = { "{\"a\":\"x\\u0001y\",\"b\":\"z\",\"n\":1}", "{\"a\":\"x\",\"b\":\"y\\u0001z\",\"n\":2}" };
            assertEquals(2, InfinoNative.indexBatch(table, new String[] { "0", "1" }, docs, 2).ok());
            AggregationBuilder level = AggregationBuilders.terms("a").field("a").subAggregation(
                AggregationBuilders.terms("b").field("b").subAggregation(
                    AggregationBuilders.filter("all", QueryBuilders.existsQuery("n"))
                        .subAggregation(AggregationBuilders.topHits("top"))
                        .subAggregation(AggregationBuilders.percentiles("p").field("n").percentiles(100).percentilesConfig(new PercentilesConfig.Hdr()))
                )
            );
            Terms found = search(List.of(table), new SearchSourceBuilder().size(0).query(QueryBuilders.matchAllQuery()).aggregation(level)).get("a");
            for (Terms.Bucket bucket : found.getBuckets()) {
                Filter all = ((Terms) bucket.getAggregations().get("b")).getBuckets().get(0).getAggregations().get("all");
                int row = bucket.getKeyAsString().equals("x") ? 1 : 0;
                assertEquals(List.of(Integer.toString(row)), ids((TopHits) all.getAggregations().get("top")));
                assertEquals(row + 1, ((Percentiles) all.getAggregations().get("p")).percentile(100), 0.01);
            }
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** A composite's page costs the same statements however many buckets it holds. */
    public void testTheStatementsOfACompositeDoNotGrowWithItsPage() {
        Map<String, List<Supplier<AggregationBuilder>>> cases = together();
        cases.put("an HDR metric and top hits of its own", List.of(
            () -> AggregationBuilders.percentiles("p").field("n").percentilesConfig(new PercentilesConfig.Hdr()),
            () -> AggregationBuilders.topHits("top").size(2).sort("at", SortOrder.DESC)
        ));
        List<Supplier<CompositeValuesSourceBuilder<?>>> sources = List.of(
            () -> new TermsValuesSourceBuilder("many").field("many"),
            () -> new TermsValuesSourceBuilder("ips").field("ips"),
            () -> new TermsValuesSourceBuilder("seldom").field("seldom").missingBucket(true),
            () -> new DateHistogramValuesSourceBuilder("minute").field("seldom").fixedInterval(DateHistogramInterval.MINUTE).missingBucket(true)
        );
        cases.forEach((name, under) -> sources.forEach(source -> {
            int[] statements = new int[2];
            for (int i = 0; i < 2; i++) {
                InfinoSqlStatements ran = new InfinoSqlStatements();
                AggregationBuilder page = with(new CompositeAggregationBuilder("level", List.of(source.get())).size(i == 0 ? FEW : MANY), under);
                withStatements(ran, () -> search(QueryBuilders.rangeQuery("n").gte(0), page));
                statements[i] = ran.sql.size();
            }
            assertEquals(name + " under " + source.get().name(), statements[0], statements[1]);
        }));
    }

    /** A page's buckets are named in a list for each set of keys they miss, however many buckets there are. */
    public void testBucketsMissingKeysAreNamedInLists() {
        InfinoSqlStatements ran = new InfinoSqlStatements();
        AggregationBuilder page = new CompositeAggregationBuilder("level", List.of(
            new TermsValuesSourceBuilder("tag").field("tag").missingBucket(true),
            new TermsValuesSourceBuilder("sometimes").field("sometimes").missingBucket(true).order(SortOrder.DESC),
            new TermsValuesSourceBuilder("many").field("many")
        )).size(5_000).subAggregation(AggregationBuilders.terms("few").field("few").subAggregation(numbers()));
        withStatements(ran, () -> assertTrue(search(QueryBuilders.rangeQuery("n").gte(0), page).<CompositeAggregation>get("level").getBuckets().size() > 1_000));
        ran.sql.forEach(sql -> assertTrue(sql, InfinoAggregationProcessor.connectives(sql) < 40));
    }

    /** A page over six sources, one an address, whose buckets miss every set of keys is read in short statements. */
    public void testAPageMissingEverySetOfKeysIsReadInShortStatements() {
        String table = "under_groups_missing";
        int fields = 6;
        int rows = 1 << fields;
        String[] ids = IntStream.range(0, rows).mapToObj(Integer::toString).toArray(String[]::new);
        String[] docs = IntStream.range(0, rows).mapToObj(i -> "{\"same\":\"same\"" + IntStream.range(0, fields).filter(f -> (i >> f & 1) == 1)
            .mapToObj(f -> ",\"f" + f + "\":" + (f == 0 ? "\"10.0.0." + i + "\"" : String.valueOf(i))).collect(Collectors.joining()) + "}").toArray(String[]::new);
        List<CompositeValuesSourceBuilder<?>> sources = new ArrayList<>();
        IntStream.range(0, fields).forEach(f -> sources.add(new TermsValuesSourceBuilder("f" + f).field("f" + f).missingBucket(true)));
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"same\":{\"type\":\"keyword\"}" + IntStream.range(0, fields)
                .mapToObj(f -> ",\"f" + f + "\":{\"type\":\"" + (f == 0 ? "ip" : "long") + "\"}").collect(Collectors.joining()) + "}}");
            assertEquals(rows, InfinoNative.indexBatch(table, ids, docs, rows).ok());
            SearchSourceBuilder source = new SearchSourceBuilder().size(0)
                .aggregation(new CompositeAggregationBuilder("level", sources).size(rows).subAggregation(AggregationBuilders.terms("same").field("same")));
            InfinoSqlStatements ran = new InfinoSqlStatements();
            withStatements(ran, () -> {
                List<CompositeAggregation.Bucket> buckets = List.copyOf(search(List.of(table), source).<CompositeAggregation>get("level").getBuckets());
                assertEquals(rows, buckets.size());
                buckets.forEach(bucket -> assertEquals(1, bucket.getAggregations().<Terms>get("same").getBuckets().get(0).getDocCount()));
            });
            assertTrue(ran.sql.size() + " statements", ran.sql.size() < 5);
            ran.sql.forEach(sql -> assertTrue(sql.length() + " characters", sql.length() < 40_000));
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** Each bucket of a page whose sources miss keys together or apart holds what its own documents give. */
    public void testBucketsMissingSeveralKeysHoldWhatTheirDocumentsGive() {
        AggregationBuilder page = new CompositeAggregationBuilder("level", List.of(
            new TermsValuesSourceBuilder("tag").field("tag").missingBucket(true),
            new TermsValuesSourceBuilder("sometimes").field("sometimes").missingBucket(true),
            new TermsValuesSourceBuilder("few").field("few")
        )).size(1_000).subAggregation(AggregationBuilders.terms("same").field("same").subAggregation(numbers()));
        int[] seen = new int[4];
        for (CompositeAggregation.Bucket bucket : search(QueryBuilders.matchAllQuery(), page).<CompositeAggregation>get("level").getBuckets()) {
            BoolQueryBuilder own = QueryBuilders.boolQuery();
            bucket.getKey().forEach((field, key) -> {
                if (key == null) {
                    own.mustNot(QueryBuilders.existsQuery(field));
                } else {
                    own.filter(QueryBuilders.termQuery(field, key));
                }
            });
            seen[(bucket.getKey().get("tag") == null ? 1 : 0) + (bucket.getKey().get("sometimes") == null ? 2 : 0)]++;
            SearchSourceBuilder alone = new SearchSourceBuilder().size(0).query(own).aggregation(AggregationBuilders.terms("same").field("same").subAggregation(numbers()));
            assertEquals(bucket.getKeyAsString(), shown(aggregations(alone)), shown((Aggregations) bucket.getAggregations()));
        }
        assertTrue(Arrays.toString(seen), Arrays.stream(seen).allMatch(count -> count > 1));
    }

    /** A source of a composite, and the documents of its bucket with a key. */
    private record Keyed(Supplier<CompositeValuesSourceBuilder<?>> source, Function<Object, QueryBuilder> holds) {}

    /** Each bucket of a composite's pages holds what its aggregations answer over its own documents, whatever its sources are. */
    public void testEachBucketOfACompositeHoldsWhatItsDocumentsGive() {
        ZoneId zone = ZoneId.of("America/New_York");
        Function<Object, QueryBuilder> tagged = key -> key == null ? QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery("tag")) : QueryBuilders.termQuery("tag", key);
        Map<String, Keyed> sources = new LinkedHashMap<>();
        sources.put("few", new Keyed(() -> new TermsValuesSourceBuilder("few").field("few").order(SortOrder.DESC), key -> QueryBuilders.termQuery("few", key)));
        sources.put("tag", new Keyed(() -> new TermsValuesSourceBuilder("tag").field("tag"), tagged));
        sources.put("no tag first", new Keyed(() -> new TermsValuesSourceBuilder("no tag first").field("tag").missingBucket(true), tagged));
        sources.put("no tag last", new Keyed(() -> new TermsValuesSourceBuilder("no tag last").field("tag").missingBucket(true).order(SortOrder.DESC), tagged));
        sources.put("several", new Keyed(() -> new TermsValuesSourceBuilder("several").field("several"), key -> QueryBuilders.termQuery("several", key)));
        sources.put("ips", new Keyed(() -> new TermsValuesSourceBuilder("ips").field("ips"), key -> QueryBuilders.termQuery("ips", key)));
        sources.put("ratio", new Keyed(() -> new TermsValuesSourceBuilder("ratio").field("ratio"), key -> QueryBuilders.termQuery("ratio", key)));
        sources.put("tens", new Keyed(() -> new HistogramValuesSourceBuilder("tens").field("n").interval(10), key -> QueryBuilders.rangeQuery("n").gte(key).lt(((Number) key).doubleValue() + 10)));
        sources.put("tens or none", new Keyed(
            () -> new HistogramValuesSourceBuilder("tens or none").field("sometimes").interval(10).missingBucket(true),
            key -> key == null
                ? QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery("sometimes"))
                : QueryBuilders.rangeQuery("sometimes").gte(key).lt(((Number) key).doubleValue() + 10)
        ));
        sources.put("at", new Keyed(() -> new TermsValuesSourceBuilder("at").field("at"), key -> QueryBuilders.termQuery("at", key)));
        sources.put("times", new Keyed(() -> new TermsValuesSourceBuilder("times").field("times"), key -> QueryBuilders.termQuery("times", key)));
        sources.put("sizes", new Keyed(() -> new TermsValuesSourceBuilder("sizes").field("sizes"), key -> QueryBuilders.termQuery("sizes", key)));
        sources.put("not flag", new Keyed(
            () -> new TermsValuesSourceBuilder("not flag").script(new Script("!doc['flag'].value")).userValuetypeHint(ValueType.BOOLEAN),
            key -> QueryBuilders.termQuery("flag", !(Boolean) key)
        ));
        sources.put("minute or none", new Keyed(
            () -> new DateHistogramValuesSourceBuilder("minute or none").field("seldom").fixedInterval(DateHistogramInterval.MINUTE).missingBucket(true),
            key -> key == null ? QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery("seldom")) : QueryBuilders.rangeQuery("seldom").gte(key).lt((Long) key + 60_000)
        ));
        sources.put("day", new Keyed(
            () -> new DateHistogramValuesSourceBuilder("day").field("at").calendarInterval(DateHistogramInterval.DAY).timeZone(zone),
            key -> QueryBuilders.rangeQuery("at").gte(key).lt(Instant.ofEpochMilli((Long) key).atZone(zone).plusDays(1).toInstant().toEpochMilli())
        ));
        List<Supplier<AggregationBuilder>> under = new ArrayList<>(List.of(
            () -> AggregationBuilders.percentiles("p").field("n").percentilesConfig(new PercentilesConfig.Hdr()),
            () -> AggregationBuilders.topHits("newest").size(2).sort("at", SortOrder.DESC),
            () -> range().subAggregation(AggregationBuilders.topHits("top").size(1).sort("at", SortOrder.DESC)),
            () -> filters().subAggregation(AggregationBuilders.avg("avg").field("n")),
            () -> AggregationBuilders.terms("tags").field("tag").size(3),
            () -> AggregationBuilders.histogram("twenties").field("n").interval(20).minDocCount(1).subAggregation(AggregationBuilders.max("last").field("n")),
            () -> AggregationBuilders.dateHistogram("days").field("at").calendarInterval(DateHistogramInterval.DAY).minDocCount(1)
                .subAggregation(AggregationBuilders.histogram("fifties").field("n").interval(50).minDocCount(1)),
            () -> AggregationBuilders.terms("others").field("few").size(3).subAggregation(AggregationBuilders.max("last").field("n")),
            () -> AggregationBuilders.terms("all").field("few").minDocCount(0),
            () -> AggregationBuilders.filter("low", QueryBuilders.rangeQuery("n").lt(50)).subAggregation(AggregationBuilders.terms("several").field("several"))
        ));
        List<String> names = new ArrayList<>(sources.keySet());
        List<List<String>> pages = new ArrayList<>(names.stream().map(List::of).toList());
        pages.add(List.of("few", "no tag first"));
        pages.add(List.of("no tag last", "tens"));
        pages.add(List.of("day", "several"));
        pages.add(List.of("tens", "day"));
        pages.add(List.of("ips", "ratio", "few"));
        for (List<String> page : pages) {
            Map<String, Object> after = null;
            for (int read = 0; read < 3; read++) {
                CompositeAggregationBuilder level = new CompositeAggregationBuilder("level", page.stream().<CompositeValuesSourceBuilder<?>>map(name -> sources.get(name).source().get()).toList()).size(read == 2 ? 1 : 6);
                if (after != null) {
                    level.aggregateAfter(after);
                }
                CompositeAggregation found = search(QueryBuilders.matchAllQuery(), with(level, under)).get("level");
                for (CompositeAggregation.Bucket bucket : found.getBuckets()) {
                    var alone = QueryBuilders.boolQuery();
                    page.forEach(name -> alone.filter(sources.get(name).holds().apply(bucket.getKey().get(name))));
                    SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(alone).trackTotalHits(true);
                    under.forEach(a -> source.aggregation(a.get()));
                    assertEquals(page + " " + bucket.getKey(), shown(aggregations(source)), shown((Aggregations) bucket.getAggregations()));
                }
                assertTrue(page + " page " + read, read > 0 || !found.getBuckets().isEmpty());
                after = found.afterKey();
                if (after == null) {
                    break;
                }
            }
        }
    }

    /** A range's buckets are counted in one statement, however many it has. */
    public void testARangeIsOneStatement() {
        assertEquals(statements("few", List.of(() -> ranges(2))), statements("few", List.of(() -> ranges(20))));
    }

    /** Ranges of a field with several values count the same beside a metric that reads those values. */
    public void testRangesOfSeveralValuesBesideTheirMetrics() {
        AggregationBuilder all = AggregationBuilders.filter("all", QueryBuilders.matchAllQuery()).subAggregation(numbers());
        Range alone = search(QueryBuilders.matchAllQuery(), numbers()).get("numbers");
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(QueryBuilders.matchAllQuery());
        List.of(numbers(), AggregationBuilders.avg("avg").field("numbers"), all.subAggregation(AggregationBuilders.max("max").field("numbers"))).forEach(source::aggregation);
        Aggregations beside = aggregations(source);
        for (Aggregations found : List.of(beside, beside.<Filter>get("all").getAggregations())) {
            assertEquals(counts(alone), counts(found.get("numbers")));
        }
    }

    private static List<Long> counts(Range range) {
        return range.getBuckets().stream().map(Range.Bucket::getDocCount).toList();
    }

    private static AggregationBuilder numbers() {
        return AggregationBuilders.range("numbers").field("numbers").addUnboundedTo(10).addRange(5, 30).addUnboundedFrom(20);
    }

    private static AggregationBuilder ranges(int buckets) {
        RangeAggregationBuilder range = AggregationBuilders.range("ranges").field("n");
        IntStream.range(0, buckets).forEach(i -> range.addRange(i, i + 5));
        return range;
    }

    /** Top hits under more buckets than one statement names. */
    public void testTopHitsUnderManyBuckets() {
        int minutes = 3;
        Supplier<AggregationBuilder> top = () -> AggregationBuilders.topHits("top").size(2).sort("at", SortOrder.DESC);
        for (boolean alone : List.of(true, false)) {
            AggregationBuilder at = AggregationBuilders.dateHistogram("level").field("at").fixedInterval(DateHistogramInterval.minutes(minutes)).minDocCount(1);
            AggregationBuilder level = alone ? at : AggregationBuilders.terms("level").field("tag").size(20).subAggregation(at);
            at.subAggregation(top.get());
            at.subAggregation(AggregationBuilders.range("range").field("n").addUnboundedTo(50).addUnboundedFrom(50).subAggregation(top.get()));
            InfinoSqlStatements statements = new InfinoSqlStatements();
            Aggregations[] found = new Aggregations[1];
            withStatements(statements, () -> found[0] = search(QueryBuilders.matchAllQuery(), level));
            assertTrue(statements.sql.size() + " statements", statements.sql.size() < 40);
            int buckets = 0;
            MultiBucketsAggregation outer = found[0].get("level");
            for (MultiBucketsAggregation.Bucket parent : alone ? List.<MultiBucketsAggregation.Bucket>of() : outer.getBuckets()) {
                buckets += hold(((Aggregations) parent.getAggregations()).get("level"), minutes, parent.getKeyAsString());
            }
            buckets += alone ? hold(outer, minutes, null) : 0;
            assertTrue(buckets + " buckets", buckets > 1_000);
        }
    }

    /** Checks each of {@code buckets} of {@code minutes} rows, of those with {@code tag} (null for all), and says how many there are. */
    private static int hold(MultiBucketsAggregation buckets, int minutes, String tag) {
        for (MultiBucketsAggregation.Bucket bucket : buckets.getBuckets()) {
            long first = (((ZonedDateTime) bucket.getKey()).toInstant().toEpochMilli() - START) / 60_000L;
            List<Integer> rows = new ArrayList<>();
            for (long row = first + minutes - 1; row >= first; row--) {
                if (row >= 0 && row < ROWS && (tag == null || tag.equals(row % 11 == 0 ? null : "t" + row % 13))) {
                    rows.add((int) row);
                }
            }
            Aggregations under = (Aggregations) bucket.getAggregations();
            assertEquals(ids(rows, row -> true), ids(under.get("top")));
            List<? extends Range.Bucket> ranges = ((Range) under.get("range")).getBuckets();
            assertEquals(ids(rows, row -> row * 7 % 101 < 50), ids(((Aggregations) ranges.get(0).getAggregations()).get("top")));
            assertEquals(ids(rows, row -> row * 7 % 101 >= 50), ids(((Aggregations) ranges.get(1).getAggregations()).get("top")));
        }
        return buckets.getBuckets().size();
    }

    /** A document stands once in the bucket two of its values fall in, and among the top hits there and of a range inside. */
    public void testTopHitsUnderIntervalsOfSeveralValues() {
        Supplier<AggregationBuilder> top = () -> AggregationBuilders.topHits("top").from(1).size(2).sort("at", SortOrder.DESC);
        AggregationBuilder level = AggregationBuilders.histogram("level").field("numbers").interval(10).minDocCount(1).subAggregation(top.get())
            .subAggregation(AggregationBuilders.range("range").field("n").addUnboundedTo(50).addUnboundedFrom(50).subAggregation(top.get()));
        InfinoSqlStatements statements = new InfinoSqlStatements();
        MultiBucketsAggregation[] found = new MultiBucketsAggregation[1];
        withStatements(statements, () -> found[0] = search(QueryBuilders.matchAllQuery(), level).get("level"));
        assertTrue(statements.sql.size() + " statements", statements.sql.size() < 10);
        assertEquals(4, found[0].getBuckets().size());
        for (MultiBucketsAggregation.Bucket bucket : found[0].getBuckets()) {
            int tens = ((Number) bucket.getKey()).intValue() / 10;
            List<Integer> rows = IntStream.range(0, ROWS).map(i -> ROWS - 1 - i).filter(i -> i % 9 / 10 == tens || i % 31 / 10 == tens).boxed().toList();
            assertEquals(rows.size(), bucket.getDocCount());
            Aggregations under = (Aggregations) bucket.getAggregations();
            assertEquals(second(rows, row -> true), ids(under.get("top")));
            List<? extends Range.Bucket> ranges = ((Range) under.get("range")).getBuckets();
            assertEquals(second(rows, row -> row * 7 % 101 < 50), ids(((Aggregations) ranges.get(0).getAggregations()).get("top")));
            assertEquals(second(rows, row -> row * 7 % 101 >= 50), ids(((Aggregations) ranges.get(1).getAggregations()).get("top")));
        }
    }

    /** An interval's bucket has one list of top hits whichever zero its values are. */
    public void testTopHitsUnderAnIntervalOfBothZeros() {
        AggregationBuilder level = AggregationBuilders.histogram("level").field("zeros").interval(10).subAggregation(AggregationBuilders.topHits("top").from(1).size(2).sort("at", SortOrder.DESC));
        MultiBucketsAggregation found = search(QueryBuilders.matchAllQuery(), level).get("level");
        List<String> all = second(IntStream.range(0, ROWS).map(i -> ROWS - 1 - i).boxed().toList(), row -> true);
        assertEquals(List.of(all, all), found.getBuckets().stream().map(bucket -> ids(((Aggregations) bucket.getAggregations()).get("top"))).toList());
    }

    private static List<String> second(List<Integer> rows, IntPredicate kept) {
        return rows.stream().filter(kept::test).skip(1).limit(2).map(String::valueOf).toList();
    }

    private static List<String> ids(List<Integer> rows, IntPredicate kept) {
        return rows.stream().filter(kept::test).limit(2).map(String::valueOf).toList();
    }

    private static List<String> ids(TopHits top) {
        return Arrays.stream(top.getHits().getHits()).map(SearchHit::getId).toList();
    }

    /** What cannot be read for all the buckets is refused once: each level above does not read again for it. */
    public void testARefusalIsNotReadAgainByEachLevel() {
        List<Integer> statements = new ArrayList<>();
        for (int depth = 1; depth <= 5; depth++) {
            AggregationBuilder inner = AggregationBuilders.dateHistogram("minutes").field("at").fixedInterval(DateHistogramInterval.minutes(1)).minDocCount(1);
            for (int i = 0; i < depth; i++) {
                inner = AggregationBuilders.filter("f" + i, QueryBuilders.rangeQuery("n").gte(i)).subAggregation(AggregationBuilders.terms("t" + i).field("few").size(2).subAggregation(inner));
            }
            AggregationBuilder nested = inner;
            InfinoSqlStatements ran = new InfinoSqlStatements();
            AggregationBuilder level = AggregationBuilders.terms("level").field("few").size(2).subAggregation(nested);
            withMaxBuckets(300, () -> withStatements(ran, () -> expectThrows(RuntimeException.class, () -> search(QueryBuilders.matchAllQuery(), level))));
            statements.add(ran.sql.size());
        }
        int each = statements.get(1) - statements.get(0);
        for (int i = 2; i < statements.size(); i++) {
            assertTrue("statements by depth: " + statements, statements.get(i) - statements.get(i - 1) <= each + 1);
        }
    }

    /** The empty buckets start and end where stock's do: the bounds' own days, each moved by the offset. */
    public void testExtendedBoundsOfADayWithAnOffset() {
        AggregationBuilder days = AggregationBuilders.dateHistogram("days").field("at").calendarInterval(DateHistogramInterval.DAY).offset("+6h").minDocCount(0)
            .extendedBounds(new LongBounds(Instant.parse("2023-11-12T03:00:00Z").toEpochMilli(), Instant.parse("2023-11-17T03:00:00Z").toEpochMilli()));
        Histogram answer = search(QueryBuilders.rangeQuery("at").lt(START + 60 * 60_000L), days).get("days");
        assertEquals(
            List.of("2023-11-12T06:00Z 0", "2023-11-13T06:00Z 0", "2023-11-14T06:00Z 60", "2023-11-15T06:00Z 0", "2023-11-16T06:00Z 0", "2023-11-17T06:00Z 0"),
            answer.getBuckets().stream().map(day -> day.getKey() + " " + day.getDocCount()).toList()
        );
    }

    /** A range too wide to bucket refuses the search only from a bucket the answer keeps, under a field of one value and of several. */
    public void testARangeTooWideInABucketLeftOutIsNotRefused() {
        List<AggregationBuilder> levels = Stream.of("few", "tag").flatMap(field -> {
            Supplier<TermsAggregationBuilder> level = () -> AggregationBuilders.terms("level").field(field).size(FEW).shardSize(FEW);
            Supplier<AggregationBuilder> spans = () -> AggregationBuilders.histogram("spans").field("span").interval(1).minDocCount(1);
            AggregationBuilder low = AggregationBuilders.filter("low", QueryBuilders.rangeQuery("n").lt(50)).subAggregation(spans.get());
            return Stream.<AggregationBuilder>of(level.get().subAggregation(spans.get()), level.get().subAggregation(low));
        }).toList();
        Supplier<List<List<String>>> kept = () -> levels.stream().map(level -> search(QueryBuilders.matchAllQuery(), level).<Terms>get("level").getBuckets().stream()
            .map(bucket -> bucket.getKeyAsString() + shown(bucket.getAggregations())).toList()).toList();
        List<List<String>> without = kept.get();
        String wide = "{\"few\":99,\"tag\":[\"rare\",\"rarer\"],\"n\":1,\"span\":{\"gte\":0,\"lte\":2000000}}";
        assertEquals(1, InfinoNative.indexBatch(TABLE, new String[] { "wide" }, new String[] { wide }, 1).ok());
        assertEquals(without, kept.get());
        for (AggregationBuilder level : levels) {
            expectThrows(InfinoAggregationProcessor.Unsupported.class, () -> search(QueryBuilders.termQuery("few", 99), level));
        }
    }

    /** Each hour keeps the one user no other hour keeps, and what is read under it is that user's alone, not every kept user's of the hour. */
    public void testOnlyTheRowsOfTheBucketsKeptAreRead() {
        String table = "under_groups_kept_only";
        int hours = 70;
        int most = 3;
        List<String> docs = new ArrayList<>();
        for (int hour = 0; hour < hours; hour++) {
            for (int user = 0; user < hours; user++) {
                for (int item = 0; item < (user == hour ? most : 1); item++) {
                    docs.add("{\"at\":" + (START + hour * 3_600_000L) + ",\"user\":\"u" + user + "\",\"item\":" + item + "}");
                }
            }
        }
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"at\":{\"type\":\"date\"},\"user\":{\"type\":\"keyword\"},\"item\":{\"type\":\"integer\"}}}");
            assertEquals(docs.size(), InfinoNative.indexBatch(table, IntStream.range(0, docs.size()).mapToObj(Integer::toString).toArray(String[]::new), docs.toArray(String[]::new), docs.size()).ok());
            for (AggregationBuilder under : List.of(
                AggregationBuilders.terms("under").field("item").size(100),
                AggregationBuilders.histogram("under").field("item").interval(1).minDocCount(1),
                AggregationBuilders.topHits("under").size(most).sort("item"),
                AggregationBuilders.percentiles("under").field("item").percentilesConfig(new PercentilesConfig.Hdr()),
                AggregationBuilders.filter("under", QueryBuilders.rangeQuery("item").gte(0)).subAggregation(AggregationBuilders.terms("items").field("item"))
            )) {
                InfinoSqlStatements read = new InfinoSqlStatements();
                withStatements(read, () -> {
                    Histogram found = search(List.of(table), searching(QueryBuilders.matchAllQuery(), AggregationBuilders.dateHistogram("at").field("at").fixedInterval(DateHistogramInterval.HOUR)
                        .subAggregation(AggregationBuilders.terms("user").field("user").size(1).shardSize(1).subAggregation(under)))).get("at");
                    for (int hour = 0; hour < hours; hour++) {
                        Terms.Bucket user = ((Terms) ((Aggregations) found.getBuckets().get(hour).getAggregations()).get("user")).getBuckets().get(0);
                        assertEquals(List.of("u" + hour, (long) most), List.of(user.getKeyAsString(), user.getDocCount()));
                    }
                });
                List<String> named = read.sql.stream().map(sql -> sql.substring("[infino] sql: ".length()).replaceFirst(" -> \\d+ chars$", "")).filter(sql -> sql.contains("_infino_kept")).toList();
                assertFalse(under.getType(), named.isEmpty());
                named.forEach(sql -> assertThat(sql, InfinoNative.sqlRows(sql).size(), lessThanOrEqualTo(hours * most)));
            }
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** A level that keeps more buckets than an answer may hold is refused before the levels under it are read. */
    public void testNothingIsReadUnderTooManyBuckets() {
        InfinoSqlStatements level = new InfinoSqlStatements();
        InfinoSqlStatements nested = new InfinoSqlStatements();
        QueryBuilder some = QueryBuilders.rangeQuery("n").gte(1);
        Supplier<TermsAggregationBuilder> many = () -> AggregationBuilders.terms("level").field("many").size(MANY);
        withStatements(level, () -> search(some, many.get()));
        withStatements(nested, () -> withMaxBuckets(
            FEW,
            () -> expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> search(some, many.get().subAggregation(AggregationBuilders.terms("n").field("n").size(200).subAggregation(AggregationBuilders.max("most").field("at")))))
        ));
        assertThat(nested.sql.toString(), nested.sql.size(), lessThanOrEqualTo(level.sql.size() + 1));
    }

    /** Terms no document holds, listed under each of many buckets, are refused as they pass the limit, not once all are in memory. */
    public void testTermsWithoutARowUnderManyBucketsAreRefusedAtTheLimit() {
        String table = "under_groups_zeros";
        int rows = InfinoAggregationProcessor.MAX_WALKED_ROWS + 1_000;
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"g\":{\"type\":\"keyword\"},\"k\":{\"type\":\"keyword\"}}}");
            String[] ids = IntStream.range(0, rows).mapToObj(Integer::toString).toArray(String[]::new);
            assertEquals(rows, InfinoNative.indexBatch(table, ids, IntStream.range(0, rows).mapToObj(i -> "{\"g\":\"g" + i + "\",\"k\":\"k" + i + "\"}").toArray(String[]::new), rows).ok());
            SearchSourceBuilder source = searching(QueryBuilders.matchAllQuery(), AggregationBuilders.terms("g").field("g").size(rows).subAggregation(AggregationBuilders.terms("k").field("k").size(rows).minDocCount(0)));
            expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> search(List.of(table), source));
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** A term counts the documents outside the bounds of the histogram under it, which are in none of its buckets. */
    public void testATermCountsWhatTheBoundsUnderItLeaveOut() {
        Terms level = search(QueryBuilders.matchAllQuery(), AggregationBuilders.terms("level").field("few").subAggregation(AggregationBuilders.histogram("n").field("n").interval(1).minDocCount(1).hardBounds(new DoubleBounds(10.0, 20.0)))).get("level");
        assertEquals(FEW, level.getBuckets().size());
        for (Terms.Bucket bucket : level.getBuckets()) {
            int few = bucket.getKeyAsNumber().intValue();
            assertEquals(IntStream.range(0, ROWS).filter(i -> i % FEW == few).count(), bucket.getDocCount());
            Histogram within = bucket.getAggregations().get("n");
            assertEquals(
                IntStream.range(0, ROWS).filter(i -> i % FEW == few && i * 7 % 101 >= 10 && i * 7 % 101 <= 20).count(),
                within.getBuckets().stream().mapToLong(MultiBucketsAggregation.Bucket::getDocCount).sum()
            );
        }
    }

    /** A metric over the field that keys the buckets reads every value of a document, in each bucket the document is in. */
    public void testAMetricOverTheListThatKeysItsBucketsReadsEveryValue() {
        Terms level = search(QueryBuilders.matchAllQuery(), AggregationBuilders.terms("level").field("numbers").size(50).subAggregation(AggregationBuilders.stats("stats").field("numbers"))).get("level");
        assertEquals(31, level.getBuckets().size());
        for (Terms.Bucket bucket : level.getBuckets()) {
            int number = bucket.getKeyAsNumber().intValue();
            Stats stats = bucket.getAggregations().get("stats");
            IntSummaryStatistics values = IntStream.range(0, ROWS).filter(i -> i % 9 == number || i % 31 == number).flatMap(i -> IntStream.of(i % 9, i % 31)).summaryStatistics();
            assertEquals(List.of(values.getCount(), (double) values.getMin(), (double) values.getMax(), (double) values.getSum()), List.of(stats.getCount(), stats.getMin(), stats.getMax(), stats.getSum()));
        }
    }

    /** Top hits sorted by the field that keys the buckets sort by each document's lowest value, not by the bucket's. */
    public void testTopHitsSortedByTheListThatKeysTheirBuckets() {
        Terms level = search(QueryBuilders.matchAllQuery(), AggregationBuilders.terms("level").field("numbers").size(50).subAggregation(AggregationBuilders.topHits("top").size(5).sort("numbers").sort("n").sort("at"))).get("level");
        for (Terms.Bucket bucket : level.getBuckets()) {
            int number = bucket.getKeyAsNumber().intValue();
            TopHits top = bucket.getAggregations().get("top");
            assertEquals(
                IntStream.range(0, ROWS).filter(i -> i % 9 == number || i % 31 == number).boxed()
                    .sorted(Comparator.<Integer>comparingInt(i -> Math.min(i % 9, i % 31)).thenComparingInt(i -> i * 7 % 101).thenComparingInt(i -> i))
                    .limit(5).map(i -> i + " " + Math.min(i % 9, i % 31)).toList(),
                Arrays.stream(top.getHits().getHits()).map(hit -> hit.getId() + " " + hit.getSortValues()[0]).toList()
            );
        }
    }

    /** A field may have the name the engine gives a count. */
    public void testAFieldNamedAsTheCountOfRows() {
        String table = "under_groups_named";
        for (String type : List.of("long", "keyword")) {
            InfinoNative.dropTable(table);
            InfinoNative.ensureTable(table, "{\"properties\":{\"" + InfinoNative.VALUE_COUNT + "\":{\"type\":\"" + type + "\"},\"n\":{\"type\":\"long\"}}}");
            String[] ids = IntStream.range(0, ROWS).mapToObj(Integer::toString).toArray(String[]::new);
            assertEquals(ROWS, InfinoNative.indexBatch(table, ids, IntStream.range(0, ROWS).mapToObj(i -> "{\"" + InfinoNative.VALUE_COUNT + "\":" + i % FEW + ",\"n\":" + i + "}").toArray(String[]::new), ROWS).ok());
            Aggregations found = search(List.of(table), searching(QueryBuilders.matchAllQuery(), AggregationBuilders.cardinality("c").field(InfinoNative.VALUE_COUNT)));
            assertEquals(FEW, ((Cardinality) found.get("c")).getValue());
            Terms terms = search(List.of(table), searching(QueryBuilders.matchAllQuery(), AggregationBuilders.terms("t").field(InfinoNative.VALUE_COUNT))).get("t");
            assertEquals(ROWS, terms.getBuckets().stream().mapToLong(Terms.Bucket::getDocCount).sum());
            InfinoNative.dropTable(table);
        }
    }

    /** Runs {@code work} on a node that serves {@code most} buckets a search. */
    private void withMaxBuckets(int most, Runnable work) {
        ThreadPool pool = new TestThreadPool(getTestName());
        ClusterService clusters = ClusterServiceUtils.createClusterService(
            pool,
            new DiscoveryNode("node", buildNewFakeTransportAddress(), Version.CURRENT),
            new ClusterSettings(Settings.builder().put(MultiBucketConsumerService.MAX_BUCKET_SETTING.getKey(), most).build(), ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        try {
            InfinoServices.bind(clusters, null);
            work.run();
        } finally {
            InfinoServices.bind(null, null);
            clusters.close();
            terminate(pool);
        }
    }

    /** A search that passes the limit of buckets is refused by the same statements however many buckets it nests under. */
    public void testALimitPassedIsNotReadAgainForEachBucket() {
        List<Integer> ran = new ArrayList<>();
        for (String field : List.of("few", "many")) {
            InfinoSqlStatements statements = new InfinoSqlStatements();
            AggregationBuilder level = AggregationBuilders.terms("level").field(field).size(MANY).subAggregation(
                AggregationBuilders.filter("all", QueryBuilders.rangeQuery("n").gte(0)).subAggregation(AggregationBuilders.histogram("n").field("n").interval(1).minDocCount(1))
            );
            withStatements(statements, () -> withMaxBuckets(
                MANY * 2,
                () -> expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> search(QueryBuilders.rangeQuery("n").gte(0), level))
            ));
            ran.add(statements.sql.size());
        }
        assertEquals(ran.get(0), ran.get(1));
        ran.clear();
        // A shard keeps more terms than these sizes ask for.
        for (int size : List.of(20, 60)) {
            InfinoSqlStatements statements = new InfinoSqlStatements();
            AggregationBuilder level = AggregationBuilders.terms("level").field("many").size(size).subAggregation(
                AggregationBuilders.filter("all", QueryBuilders.rangeQuery("n").gte(0)).subAggregation(AggregationBuilders.histogram("n").field("n").interval(1).minDocCount(1))
            );
            withStatements(statements, () -> withMaxBuckets(
                size,
                () -> expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> search(QueryBuilders.rangeQuery("n").gte(0), level))
            ));
            ran.add(statements.sql.size());
        }
        assertEquals(ran.get(0), ran.get(1));
    }

    /** What is under the terms a shard keeps past the request's size does not count against the most buckets of an answer. */
    public void testBucketsPastTheSizeDoNotCount() {
        int tags = 13;
        for (int size : List.of(1, 2, 5)) {
            for (boolean filtered : List.of(true, false)) {
                AggregationBuilder rows = AggregationBuilders.histogram("rows").field("many").interval(1).minDocCount(1);
                AggregationBuilder terms = AggregationBuilders.terms("tags").field("tag").size(size).subAggregation(
                    filtered ? AggregationBuilders.filter("all", QueryBuilders.rangeQuery("n").gte(0)).subAggregation(rows) : rows
                );
                for (AggregationBuilder level : List.of(
                    AggregationBuilders.histogram("level").field("n").interval(1).subAggregation(terms),
                    AggregationBuilders.composite("level", List.of(new TermsValuesSourceBuilder("n").field("n"))).size(200).subAggregation(terms)
                )) {
                    String whole = shown(search(QueryBuilders.matchAllQuery(), level));
                    // The reduce counts what is under one parent's surplus terms until it drops them.
                    int underOne = tags * (1 + ROWS / 101 / tags + 1);
                    withMaxBuckets(whole.split("doc_count\"").length + underOne, () -> assertEquals(whole, shown(search(QueryBuilders.matchAllQuery(), level))));
                    withMaxBuckets(10, () -> expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> search(QueryBuilders.matchAllQuery(), level)));
                }
            }
        }
    }

    /** Terms past the size leave room for those within it under more buckets than are read at once, and in the read that names the buckets kept. */
    public void testSurplusTermsUnderManyBuckets() {
        String table = "under_groups_surplus";
        int parents = 1_250;
        int rows = parents * 12;
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"i\":{\"type\":\"long\"},\"p\":{\"type\":\"long\"},\"four\":{\"type\":\"keyword\"},\"three\":{\"type\":\"keyword\"},"
                + "\"g\":{\"type\":\"long\"},\"tag\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"},\"rank\":{\"type\":\"long\"},\"at\":{\"type\":\"date\"}}}");
            String[] ids = IntStream.range(0, rows).mapToObj(Integer::toString).toArray(String[]::new);
            String[] docs = IntStream.range(0, rows).mapToObj(i -> "{\"i\":" + i + ",\"p\":" + i / 12 + ",\"four\":\"f" + i % 12 / 3 + "\",\"three\":\"t" + i % 3
                + "\",\"g\":" + i / 100 + ",\"tag\":\"g" + i % 100 / 25 + "\",\"n\":" + i % 25 + ",\"rank\":" + (i / 100 + i % 100 / 25) % 4 + ",\"at\":" + (START + 60_000L * (i < 1_200 ? i / 2 * 24 : i - 1_199 + (i - 1_200) / 23)) + "}").toArray(String[]::new);
            assertEquals(rows, InfinoNative.indexBatch(table, ids, docs, rows).ok());
            QueryBuilder all = QueryBuilders.matchAllQuery();
            AggregationBuilder one = AggregationBuilders.histogram("p").field("p").interval(1).subAggregation(AggregationBuilders.terms("four").field("four").size(1));
            IntFunction<AggregationBuilder> two = kept -> AggregationBuilders.histogram("p").field("p").interval(1)
                .subAggregation(AggregationBuilders.terms("four").field("four").size(1).subAggregation(AggregationBuilders.terms("three").field("three").size(1).shardSize(kept)));
            // The reduce holds one parent's surplus beside the buckets of the answer: at most 4 terms and the 3 under each.
            assertServedWithin(parents * 2 + 16, table, all, one);
            // The lower level keeps a surplus of its own, then none: what is under the upper one's is read either way.
            assertServedWithin(parents * 3 + 16, table, all, two.apply(3));
            assertServedWithin(parents * 3 + 16, table, all, two.apply(1));
            // Of 4 tags a shard keeps 2, not the same under each bucket: the groups of all 4 pass twice the limit, those of the 2 only the limit.
            AggregationBuilder named = AggregationBuilders.histogram("g").field("g").interval(1)
                .subAggregation(AggregationBuilders.terms("tag").field("tag").size(1).shardSize(2).order(BucketOrder.aggregation("rank", false)).subAggregation(AggregationBuilders.max("rank").field("rank")).subAggregation(AggregationBuilders.histogram("n").field("n").interval(1).minDocCount(1)));
            assertServedWithin(60 * (2 + 25) + 60, table, QueryBuilders.rangeQuery("i").lt(6_000), named);
            // What is under every term of the first level counts, so no more than the limit is read of it.
            AggregationBuilder first = AggregationBuilders.terms("tag").field("tag").size(1).subAggregation(AggregationBuilders.histogram("i").field("i").interval(1).minDocCount(1));
            InfinoSqlStatements read = new InfinoSqlStatements();
            withStatements(read, () -> withMaxBuckets(5_000, () -> expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> search(List.of(table), searching(all, first)))));
            assertEquals(5_001, mostRead(read));
            Supplier<AggregationBuilder> held = () -> AggregationBuilders.filter("held", QueryBuilders.rangeQuery("i").gte(0)).subAggregation(AggregationBuilders.histogram("i").field("i").interval(1).minDocCount(1));
            // 600 minutes hold two rows, and the minutes between more rows than the limit. Stock counts those too and refuses; here they are left out.
            assertServedWithin(2_450, table, all, AggregationBuilders.dateHistogram("at").field("at").fixedInterval(DateHistogramInterval.MINUTE).minDocCount(2).subAggregation(held.get()));
            // Here the minutes between hold more than eleven times the limit.
            assertServedWithin(1_210, table, all, AggregationBuilders.dateHistogram("at").field("at").fixedInterval(DateHistogramInterval.MINUTE).minDocCount(2)
                .subAggregation(AggregationBuilders.histogram("g").field("g").interval(1).minDocCount(1)));
            // A page whose own buckets hold too many is refused at once, not a bucket at a time.
            AggregationBuilder page = AggregationBuilders.composite("page", List.of(new DateHistogramValuesSourceBuilder("at").field("at").fixedInterval(DateHistogramInterval.MINUTE))).size(1_000).subAggregation(held.get());
            InfinoSqlStatements statements = new InfinoSqlStatements();
            withStatements(statements, () -> withMaxBuckets(1_010, () -> expectThrows(MultiBucketConsumerService.TooManyBucketsException.class, () -> search(List.of(table), searching(all, page)))));
            assertTrue(statements.sql.size() + " statements", statements.sql.size() < 10);
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** A term left out may hold more buckets than the one kept, as the term of the most rows may have them all in one. */
    public void testSurplusTermsOfMoreBucketsThanTheOneKept() {
        String table = "under_groups_uneven";
        int parents = 30;
        int each = 170;
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"p\":{\"type\":\"long\"},\"tag\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
            String[] ids = IntStream.range(0, parents * each).mapToObj(Integer::toString).toArray(String[]::new);
            // Under each parent: 20 rows of one tag in one bucket, and 10 tags of 15 rows in as many buckets.
            String[] docs = IntStream.range(0, parents * each).mapToObj(i -> "{\"p\":" + i / each + ",\"tag\":\"" + (i % each < 20 ? "top" : "t" + i % each % 10) + "\",\"n\":" + (i % each < 20 ? 0 : (i % each - 20) / 10) + "}").toArray(String[]::new);
            assertEquals(docs.length, InfinoNative.indexBatch(table, ids, docs, docs.length).ok());
            AggregationBuilder tags = AggregationBuilders.terms("tag").field("tag").size(1).subAggregation(AggregationBuilders.histogram("n").field("n").interval(1).minDocCount(1));
            // Each parent's bucket, its tag and that tag's one bucket, beside the 10 other tags of one parent and what is under them.
            assertServedWithin(parents * 3 + 10 * 16, table, QueryBuilders.matchAllQuery(), AggregationBuilders.histogram("p").field("p").interval(1).subAggregation(tags));
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** Under many buckets a terms level is served when only the groups under a term left out pass the limit. */
    public void testTermsUnderManyBucketsOfATermLeftOut() {
        String table = "under_groups_left_out";
        int parents = 1_001;
        int kept = 2 * parents;
        int left = 2_200;
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"p\":{\"type\":\"long\"},\"tag\":{\"type\":\"keyword\"},\"k\":{\"type\":\"long\"}}}");
            String[] ids = IntStream.range(0, kept + left).mapToObj(Integer::toString).toArray(String[]::new);
            // Even parents keep tag a and odd ones tag b, each with one key; the many keys are under tag b of even ones.
            // More rows than a search reads whole, so the levels are statements.
            String[] docs = IntStream.range(0, kept + left).mapToObj(i -> i < kept
                ? "{\"p\":" + i % parents + ",\"tag\":\"" + (i % parents % 2 == 0 ? "a" : "b") + "\",\"k\":0}"
                : "{\"p\":" + (i - kept) % (parents / 2) * 2 + ",\"tag\":\"b\",\"k\":" + i + "}").toArray(String[]::new);
            assertEquals(docs.length, InfinoNative.indexBatch(table, ids, docs, docs.length).ok());
            for (BucketOrder order : List.of(BucketOrder.key(true), BucketOrder.count(false))) {
                AggregationBuilder keys = AggregationBuilders.terms("k").field("k").size(5).shardSize(5).order(order);
                assertServedWithin(3 * parents, table, QueryBuilders.matchAllQuery(), AggregationBuilders.histogram("p").field("p").interval(1)
                    .subAggregation(AggregationBuilders.terms("tag").field("tag").size(1).order(BucketOrder.key(true)).subAggregation(AggregationBuilders.filter("f", QueryBuilders.matchAllQuery()).subAggregation(keys))));
            }
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** Many groups of a level are charged to the request breaker: they are refused where it has no room, and given back when the search ends. */
    public void testManyGroupsAreChargedToTheRequestBreaker() {
        String table = "under_groups_charged";
        int rows = 2_000;
        InfinoNative.dropTable(table);
        CircuitBreakerService before = InfinoServices.breakers();
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"i\":{\"type\":\"long\"},\"g\":{\"type\":\"long\"}}}");
            String[] ids = IntStream.range(0, rows).mapToObj(Integer::toString).toArray(String[]::new);
            assertEquals(rows, InfinoNative.indexBatch(table, ids, IntStream.range(0, rows).mapToObj(i -> "{\"i\":" + i + ",\"g\":" + i % 7 + "}").toArray(String[]::new), rows).ok());
            SearchSourceBuilder source = searching(QueryBuilders.matchAllQuery(), AggregationBuilders.histogram("i").field("i").interval(1).subAggregation(AggregationBuilders.histogram("g").field("g").interval(1).minDocCount(1)));
            for (String limit : List.of("100kb", "10mb")) {
                Settings settings = Settings.builder().put("indices.breaker.total.use_real_memory", false).put("indices.breaker.request.limit", limit).build();
                CircuitBreakerService node = new HierarchyCircuitBreakerService(settings, List.of(), new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS));
                InfinoServices.breakers(node);
                if (limit.equals("100kb")) {
                    expectThrows(CircuitBreakingException.class, () -> search(List.of(table), source));
                } else {
                    search(List.of(table), source);
                }
                assertEquals(0, node.getBreaker(CircuitBreaker.REQUEST).getUsed());
            }
        } finally {
            InfinoServices.breakers(before);
            InfinoNative.dropTable(table);
        }
    }

    /** That a node of {@code most} buckets answers as one without a limit does, and no statement reads past the bound that protects memory. */
    private void assertServedWithin(int most, String table, QueryBuilder query, AggregationBuilder aggregation) {
        String whole = shown(search(List.of(table), searching(query, aggregation)));
        InfinoSqlStatements statements = new InfinoSqlStatements();
        withStatements(statements, () -> withMaxBuckets(most, () -> assertEquals(whole, shown(search(List.of(table), searching(query, aggregation))))));
        assertTrue(statements.sql.toString(), mostRead(statements) <= 11L * MultiBucketConsumerService.DEFAULT_MAX_BUCKETS + 1);
    }

    /** The largest LIMIT among {@code statements}. */
    private static long mostRead(InfinoSqlStatements statements) {
        return statements.sql.stream().flatMap(sql -> Pattern.compile(" LIMIT (\\d+)").matcher(sql).results()).mapToLong(limit -> Long.parseLong(limit.group(1))).max().orElseThrow();
    }

    private static SearchSourceBuilder searching(QueryBuilder query, AggregationBuilder aggregation) {
        return new SearchSourceBuilder().size(0).query(query).aggregation(aggregation);
    }

    /** What is under the few buckets kept is right when the groups of the others alone pass the most a statement reads, whatever dates they are at. */
    public void testBucketsKeptAmongManyOthers() {
        String table = "under_groups_pairs";
        int rows = 1_000;
        int pairs = 10;
        // Every row is a group of its own but the pairs; the dates run from 1500 to 2047.
        String[] ids = IntStream.range(0, rows).mapToObj(Integer::toString).toArray(String[]::new);
        String[] docs = IntStream.range(0, rows).mapToObj(i -> {
            int each = i % (rows / pairs) == 1 ? i - 1 : i;
            return "{\"each\":" + each + ",\"far\":" + (-14_831_769_600_000L + each * 200L * 86_400_000L) + ",\"i\":" + i + ",\"pair\":" + (i % (rows / pairs) < 2 ? i / (rows / pairs) : -1) + "}";
        }).toArray(String[]::new);
        InfinoNative.dropTable(table);
        try {
            InfinoNative.ensureTable(table, "{\"properties\":{\"each\":{\"type\":\"long\"},\"far\":{\"type\":\"date\"},\"i\":{\"type\":\"long\"},\"pair\":{\"type\":\"integer\"}}}");
            assertEquals(rows, InfinoNative.indexBatch(table, ids, docs, rows).ok());
            for (Supplier<ValuesSourceAggregationBuilder<?>> level : List.<Supplier<ValuesSourceAggregationBuilder<?>>>of(
                () -> AggregationBuilders.histogram("level").field("each").interval(1).minDocCount(2),
                () -> AggregationBuilders.dateHistogram("level").field("far").calendarInterval(DateHistogramInterval.DAY).minDocCount(2)
            )) {
                for (int pair = -1; pair < pairs; pair++) {
                    int only = pair;
                    // One pair, or every one, and all the rows that are in none.
                    QueryBuilder held = only < 0 ? QueryBuilders.existsQuery("pair") : QueryBuilders.termsQuery("pair", List.of(-1, only));
                    Supplier<SearchSourceBuilder> source = () -> new SearchSourceBuilder().size(0).query(QueryBuilders.matchAllQuery()).aggregation(
                        level.get().subAggregation(
                            AggregationBuilders.filter("held", held)
                                .subAggregation(AggregationBuilders.range("range").field("i").addUnboundedTo(rows).addUnboundedFrom(0))
                                .subAggregation(AggregationBuilders.topHits("top").size(2).sort("i", SortOrder.DESC))
                                .subAggregation(AggregationBuilders.percentiles("p").field("i").percentilesConfig(new PercentilesConfig.Hdr()))
                        )
                    );
                    Aggregations found = search(List.of(table), source.get());
                    int full = 0;
                    for (MultiBucketsAggregation.Bucket bucket : found.<MultiBucketsAggregation>get("level").getBuckets()) {
                        Filter of = ((Aggregations) bucket.getAggregations()).get("held");
                        assertEquals(List.of(of.getDocCount(), of.getDocCount()), counts(of.getAggregations().get("range")));
                        full += of.getDocCount() == 2 ? 1 : 0;
                    }
                    assertEquals(only < 0 ? pairs : 1, full);
                    withMaxBuckets(100, () -> assertEquals("pair " + only, shown(found), shown(search(List.of(table), source.get()))));
                }
            }
        } finally {
            InfinoNative.dropTable(table);
        }
    }

    /** Whole ranges in the buckets of a histogram whose interval is not whole. */
    public void testWholeRangesUnderAFractionalInterval() {
        MultiBucketsAggregation level = search(
            QueryBuilders.matchAllQuery(),
            AggregationBuilders.histogram("level").field("span").interval(2.5).minDocCount(1)
                .subAggregation(AggregationBuilders.filter("all", QueryBuilders.existsQuery("n")).subAggregation(AggregationBuilders.composite("odd", List.of(new TermsValuesSourceBuilder("same").field("same")))))
        ).get("level");
        for (MultiBucketsAggregation.Bucket bucket : level.getBuckets()) {
            double low = ((Number) bucket.getKey()).doubleValue();
            long rows = IntStream.range(0, ROWS).filter(i -> i % 20 < low + 2.5 && i % 20 + i % 7 >= low).count();
            assertEquals(rows, bucket.getDocCount());
            Filter all = ((Aggregations) bucket.getAggregations()).get("all");
            assertEquals(rows, all.getDocCount());
            CompositeAggregation odd = all.getAggregations().get("odd");
            assertEquals(rows, odd.getBuckets().get(0).getDocCount());
        }
    }

    /**
     * Over two indices read as one, each keeping two terms: what is under a term leaves out the rows of the index that dropped it, as
     * its own count does.
     */
    public void testWhatIsUnderATermLeavesOutTheIndexThatDroppedIt() {
        List<String> tables = List.of("under_groups_a", "under_groups_b");
        int[][] rows = { { 50, 30, 5 }, { 10, 40, 35 } };
        List<String> ips = List.of("10.0.0.1", "10.0.0.2", "::1");
        try {
            for (int t = 0; t < 2; t++) {
                InfinoNative.dropTable(tables.get(t));
                InfinoNative.ensureTable(tables.get(t), "{\"properties\":{\"tag\":{\"type\":\"keyword\"},\"ip\":{\"type\":\"ip\"},\"number\":{\"type\":\"long\"},"
                    + "\"several\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}");
                List<String> docs = new ArrayList<>();
                for (int v = 0; v < 3; v++) {
                    for (int i = 0; i < rows[t][v]; i++) {
                        docs.add("{\"tag\":\"t" + v + "\",\"ip\":\"" + ips.get(v) + "\",\"number\":" + v + ",\"several\":[\"t" + v + "\",\"t" + v + "\"],\"n\":" + i + "}");
                    }
                }
                String[] ids = IntStream.range(0, docs.size()).mapToObj(Integer::toString).toArray(String[]::new);
                assertEquals(ids.length, InfinoNative.indexBatch(tables.get(t), ids, docs.toArray(String[]::new), ids.length).ok());
            }
            for (String field : List.of("tag", "ip", "number")) {
                AggregationBuilder level = AggregationBuilders.terms("level").field(field).size(2).shardSize(2)
                    // Read once over both indices, where each on its own cannot be added up.
                    .subAggregation(AggregationBuilders.cardinality("distinct").field("n"))
                    .subAggregation(AggregationBuilders.terms("inner").field("n").size(3).shardSize(3))
                    .subAggregation(AggregationBuilders.filter("filter", QueryBuilders.rangeQuery("n").gte(0)).subAggregation(AggregationBuilders.terms("inner").field(field).size(3).shardSize(3)))
                    .subAggregation(AggregationBuilders.range("range").field("n").addUnboundedFrom(0).addUnboundedTo(0).subAggregation(AggregationBuilders.cardinality("distinct").field("n")));
                Terms terms = search(tables, new SearchSourceBuilder().size(0).query(QueryBuilders.matchAllQuery()).aggregation(level)).get("level");
                assertEquals(field, List.of(70L, 50L), terms.getBuckets().stream().map(Terms.Bucket::getDocCount).toList());
                for (Terms.Bucket bucket : terms.getBuckets()) {
                    long count = bucket.getDocCount();
                    Aggregations under = bucket.getAggregations();
                    Filter filter = under.get("filter");
                    Range.Bucket range = ((Range) under.get("range")).getBuckets().get(1);
                    assertEquals(field, count, filter.getDocCount());
                    assertEquals(field, count, ((Terms) filter.getAggregations().get("inner")).getBuckets().get(0).getDocCount());
                    assertEquals(field, count, range.getDocCount());
                    assertEquals(field, count == 50 ? 50 : 40, ((Cardinality) range.getAggregations().get("distinct")).getValue());
                }
            }
            // Only one group has a row in the filter, and it is still read by its values.
            AggregationBuilder one = AggregationBuilders.terms("level").field("several").size(3)
                .subAggregation(AggregationBuilders.cardinality("distinct").field("n"))
                .subAggregation(AggregationBuilders.filter("filter", QueryBuilders.termQuery("n", 49)).subAggregation(AggregationBuilders.terms("inner").field("tag")));
            Terms groups = search(tables, new SearchSourceBuilder().size(0).query(QueryBuilders.matchAllQuery()).aggregation(one)).get("level");
            for (Terms.Bucket bucket : groups.getBuckets()) {
                List<? extends Terms.Bucket> inner = ((Terms) ((Filter) bucket.getAggregations().get("filter")).getAggregations().get("inner")).getBuckets();
                assertEquals(bucket.getKeyAsString(), bucket.getKeyAsString().equals("t0") ? 1 : 0, inner.size());
            }
            // The dropped rows are not told apart per document there.
            AggregationBuilder several = AggregationBuilders.terms("level").field("several").size(2).shardSize(2).subAggregation(ranges(2).subAggregation(AggregationBuilders.cardinality("distinct").field("n")));
            Exception refused = expectThrows(IllegalArgumentException.class, () -> search(tables, new SearchSourceBuilder().size(0).query(QueryBuilders.matchAllQuery()).aggregation(several)));
            assertTrue(refused.getMessage(), refused.getMessage().contains("[several], which documents give several values"));
        } finally {
            tables.forEach(InfinoNative::dropTable);
        }
    }

    private static AggregationBuilder with(AggregationBuilder level, List<Supplier<AggregationBuilder>> under) {
        under.forEach(a -> level.subAggregation(a.get()));
        return level;
    }

    private static String shown(Aggregations aggregations) {
        StringBuilder out = new StringBuilder();
        for (Aggregation a : aggregations) {
            out.append(Strings.toString(XContentType.JSON, (ToXContent) a, true, true)).append('\n');
        }
        return out.toString();
    }

    private static Aggregations search(QueryBuilder query, AggregationBuilder aggregation) {
        return aggregations(searching(query, aggregation));
    }

    private static Aggregations aggregations(SearchSourceBuilder source) {
        return search(List.of(TABLE), source);
    }

    private static Aggregations search(List<String> tables, SearchSourceBuilder source) {
        return InfinoSearch.search(tables.stream().map(t -> new Index(t, "_na_")).toList(), Index::getName, index -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
            .response()
            .getAggregations();
    }

    private static int statements(String field, List<Supplier<AggregationBuilder>> under) {
        InfinoSqlStatements statements = new InfinoSqlStatements();
        withStatements(statements, () -> search(QueryBuilders.rangeQuery("n").gte(0), with(AggregationBuilders.histogram("level").field(field).interval(1), under)));
        return statements.sql.size();
    }

    private static void withStatements(InfinoSqlStatements statements, Runnable work) {
        Logger logger = LogManager.getLogger(InfinoNative.class);
        Level was = logger.getLevel();
        Loggers.addAppender(logger, statements);
        Loggers.setLevel(logger, Level.DEBUG);
        try {
            work.run();
        } finally {
            Loggers.setLevel(logger, was);
            Loggers.removeAppender(logger, statements);
        }
    }
}

/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.Aggregation;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.BucketOrder;
import org.opensearch.search.aggregations.bucket.SingleBucketAggregation;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.filter.Filters;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.aggregations.bucket.range.Range;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.metrics.Cardinality;
import org.opensearch.search.aggregations.metrics.Sum;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** A filter aggregation whose query reads a field's several values answers for the documents any of whose values match. */
public class InfinoFilterAggregationMultiValuedTests extends OpenSearchTestCase {

    private static final String A = "filter_multi_a";
    private static final String B = "filter_multi_b";
    private static final QueryBuilder PREFIX_B = QueryBuilders.prefixQuery("k", "b");

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        String mapping = "{\"properties\":{\"k\":{\"type\":\"keyword\"},\"g\":{\"type\":\"keyword\"},\"n\":{\"type\":\"integer\"},"
            + "\"m\":{\"type\":\"long\"},\"d\":{\"type\":\"date\"},\"body\":{\"type\":\"text\"}}}";
        for (String t : List.of(A, B)) {
            InfinoNative.dropTable(t);
            InfinoNative.ensureTable(t, mapping);
        }
        String[] docs = {
            "{\"k\":\"b\",\"g\":\"x\",\"n\":0,\"d\":\"2024-01-01\",\"m\":1,\"body\":\"red\"}",
            "{\"k\":[\"a\",\"bc\"],\"g\":\"y\",\"n\":1,\"d\":\"2024-01-01\",\"m\":[2,30],\"body\":\"blue\"}",
            "{\"k\":\"c\",\"g\":\"x\",\"n\":2,\"d\":\"2024-01-02\",\"m\":3,\"body\":\"red\"}",
            "{\"g\":\"y\",\"n\":3,\"d\":\"2024-01-04\",\"m\":4,\"body\":\"red\"}",
            "{\"k\":[\"a\",\"b2\",\"b\"],\"g\":\"x\",\"n\":4,\"d\":\"2024-01-04\",\"m\":5,\"body\":\"red\"}" };
        String[] ids = { "0", "1", "2", "3", "4" };
        InfinoNative.indexBatch(A, ids, docs, docs.length);
        // The same ids, of which only document 2 has a value under the prefix.
        String[] other = {
            "{\"k\":\"c\",\"g\":\"x\",\"n\":10,\"d\":\"2024-01-02\"}",
            "{\"k\":\"c\",\"g\":\"x\",\"n\":10,\"d\":\"2024-01-02\"}",
            "{\"k\":[\"a\",\"b\"],\"g\":\"z\",\"n\":100,\"d\":\"2024-01-04\"}" };
        InfinoNative.indexBatch(B, new String[] { "0", "1", "2" }, other, other.length);
    }

    @Override
    public void tearDown() throws Exception {
        try {
            InfinoNative.dropTable(A);
            InfinoNative.dropTable(B);
        } finally {
            super.tearDown();
        }
    }

    private static Aggregations search(QueryBuilder query, List<String> tables, AggregationBuilder... aggs) {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).query(query);
        for (AggregationBuilder a : aggs) {
            source.aggregation(a);
        }
        Map<Index, String> byIndex = new HashMap<>();
        List<Index> indices = new ArrayList<>();
        for (String t : tables) {
            Index i = new Index(t, "_na_");
            indices.add(i);
            byIndex.put(i, t);
        }
        return InfinoSearch.search(indices, byIndex::get, i -> InfinoAccess.NONE, source, null, null, null, true, null, System.nanoTime())
            .response()
            .getAggregations();
    }

    private static Aggregations one(AggregationBuilder... aggs) {
        return search(QueryBuilders.matchAllQuery(), List.of(A), aggs);
    }

    public void testCounts() {
        SingleBucketAggregation f = one(AggregationBuilders.filter("f", PREFIX_B)).get("f");
        assertEquals(3, f.getDocCount());
    }

    /** One id names a document of each index: each is tested by its own index's values. */
    public void testOverSeveralIndicesReadAsOne() {
        SingleBucketAggregation f = search(
            QueryBuilders.matchAllQuery(),
            List.of(A, B),
            AggregationBuilders.filter("f", PREFIX_B)
                .subAggregation(AggregationBuilders.cardinality("c").field("g"))
                .subAggregation(AggregationBuilders.sum("s").field("n"))
        ).get("f");
        assertEquals(4, f.getDocCount());
        assertEquals(3, ((Cardinality) f.getAggregations().get("c")).getValue());
        assertEquals(105.0, ((Sum) f.getAggregations().get("s")).getValue(), 0);
    }

    /** The filter alone, beside a cardinality that makes the search read the indices as one. */
    public void testCountOverSeveralIndicesReadAsOne() {
        Aggregations out = search(
            QueryBuilders.matchAllQuery(),
            List.of(A, B),
            AggregationBuilders.filter("f", PREFIX_B),
            AggregationBuilders.filters("fs", PREFIX_B),
            AggregationBuilders.cardinality("c").field("g")
        );
        assertEquals(4, ((SingleBucketAggregation) out.get("f")).getDocCount());
        assertEquals(4, ((Filters) out.get("fs")).getBuckets().get(0).getDocCount());
    }

    public void testUnderATextQueryAndBesideATextClause() {
        SingleBucketAggregation f = search(QueryBuilders.matchQuery("body", "red"), List.of(A), AggregationBuilders.filter("f", PREFIX_B)).get("f");
        assertEquals(2, f.getDocCount());
        SingleBucketAggregation g = one(
            AggregationBuilders.filter("f", QueryBuilders.boolQuery().must(PREFIX_B).must(QueryBuilders.matchQuery("body", "blue")))
        ).get("f");
        assertEquals(1, g.getDocCount());
    }

    /** A metric over a field with several values reads a relation of its own, which the filter is counted over. */
    public void testMetricOverSeveralValues() {
        Aggregations out = one(
            AggregationBuilders.filter("f", PREFIX_B).subAggregation(AggregationBuilders.sum("s").field("m")),
            AggregationBuilders.filter("bare", PREFIX_B)
        );
        SingleBucketAggregation f = out.get("f");
        assertEquals(3, f.getDocCount());
        assertEquals(38.0, ((Sum) f.getAggregations().get("s")).getValue(), 0);
        assertEquals(3, ((SingleBucketAggregation) out.get("bare")).getDocCount());
    }

    /** A filter under a level of buckets, and one under another filter, reads each bucket's own documents. */
    public void testUnderBuckets() {
        for (List<String> tables : List.of(List.of(A), List.of(A, B))) {
            Aggregations out = search(
                QueryBuilders.rangeQuery("n").lte(4),
                tables,
                AggregationBuilders.terms("g")
                    .field("g")
                    .subAggregation(AggregationBuilders.filter("f", PREFIX_B).subAggregation(AggregationBuilders.sum("s").field("n")))
                    .subAggregation(AggregationBuilders.cardinality("c").field("g")),
                AggregationBuilders.filter("o", QueryBuilders.prefixQuery("k", "a"))
                    .subAggregation(AggregationBuilders.filter("f", PREFIX_B).subAggregation(AggregationBuilders.max("m").field("n"))),
                AggregationBuilders.terms("k").field("k").subAggregation(AggregationBuilders.filter("f", PREFIX_B))
            );
            Terms g = out.get("g");
            SingleBucketAggregation x = g.getBucketByKey("x").getAggregations().get("f");
            assertEquals(2, x.getDocCount());
            assertEquals(4.0, ((Sum) x.getAggregations().get("s")).getValue(), 0);
            assertEquals(1, ((SingleBucketAggregation) g.getBucketByKey("y").getAggregations().get("f")).getDocCount());
            SingleBucketAggregation o = out.get("o");
            assertEquals(2, o.getDocCount());
            assertEquals(2, ((SingleBucketAggregation) o.getAggregations().get("f")).getDocCount());
            // Under a bucket of one of its values, a document is kept for any of them.
            Terms k = out.get("k");
            assertEquals(2, ((SingleBucketAggregation) k.getBucketByKey("a").getAggregations().get("f")).getDocCount());
            assertEquals(0, ((SingleBucketAggregation) k.getBucketByKey("c").getAggregations().get("f")).getDocCount());
        }
    }

    public void testUnderAGlobal() {
        SingleBucketAggregation g = search(
            QueryBuilders.termQuery("n", 0),
            List.of(A),
            AggregationBuilders.global("all").subAggregation(AggregationBuilders.filter("f", PREFIX_B))
        ).get("all");
        assertEquals(5, g.getDocCount());
        assertEquals(3, ((SingleBucketAggregation) g.getAggregations().get("f")).getDocCount());
    }

    public void testRangeOverSeveralValues() {
        Aggregations out = one(
            AggregationBuilders.range("r").field("m").addUnboundedTo(3).addUnboundedFrom(3),
            AggregationBuilders.sum("s").field("m")
        );
        Range r = out.get("r");
        assertEquals(2, r.getBuckets().get(0).getDocCount());
        assertEquals(4, r.getBuckets().get(1).getDocCount());
        assertEquals(45.0, ((Sum) out.get("s")).getValue(), 0);
    }

    /** A pattern beside a text clause, under buckets, keeps the documents both match. */
    public void testAPatternBesideATextClauseUnderBuckets() {
        QueryBuilder both = QueryBuilders.boolQuery().must(PREFIX_B).must(QueryBuilders.matchQuery("body", "red"));
        Terms g = one(AggregationBuilders.terms("g").field("g").subAggregation(AggregationBuilders.filter("f", both))).get("g");
        assertEquals(2, ((SingleBucketAggregation) g.getBucketByKey("x").getAggregations().get("f")).getDocCount());
        assertEquals(0, ((SingleBucketAggregation) g.getBucketByKey("y").getAggregations().get("f")).getDocCount());
    }

    private static AggregationBuilder[] shapes(QueryBuilder b, QueryBuilder a) {
        return new AggregationBuilder[] {
            AggregationBuilders.terms("g").field("g").subAggregation(AggregationBuilders.filter("f", b).subAggregation(AggregationBuilders.sum("s").field("n"))),
            AggregationBuilders.terms("k").field("k").subAggregation(AggregationBuilders.filter("f", b).subAggregation(AggregationBuilders.sum("s").field("m"))),
            AggregationBuilders.terms("z").field("g").minDocCount(0).subAggregation(AggregationBuilders.filter("f", b)),
            AggregationBuilders.terms("tt").field("g").subAggregation(AggregationBuilders.terms("n").field("n").subAggregation(AggregationBuilders.filter("f", b))),
            AggregationBuilders.histogram("h").field("n").interval(2).minDocCount(0).subAggregation(AggregationBuilders.filter("f", b)),
            AggregationBuilders.range("r").field("n").addUnboundedTo(2).addUnboundedFrom(2).subAggregation(AggregationBuilders.filter("f", b)),
            AggregationBuilders.missing("mi").field("k").subAggregation(AggregationBuilders.filter("f", b)),
            AggregationBuilders.significantTerms("sig").field("g").minDocCount(1).subAggregation(AggregationBuilders.filter("f", b)),
            AggregationBuilders.terms("o").field("g").order(BucketOrder.aggregation("q", false))
                .subAggregation(AggregationBuilders.sum("q").field("n")).subAggregation(AggregationBuilders.filter("f", b)),
            AggregationBuilders.terms("p").field("g").subAggregation(AggregationBuilders.filter("f", b).subAggregation(AggregationBuilders.percentiles("pc").field("n"))),
            new CompositeAggregationBuilder("c", List.of(new TermsValuesSourceBuilder("g").field("g"))).subAggregation(AggregationBuilders.filter("f", b)),
            AggregationBuilders.terms("top").field("g").subAggregation(AggregationBuilders.filter("f", b)).subAggregation(AggregationBuilders.topHits("th").size(1)),
            AggregationBuilders.filter("nn", QueryBuilders.boolQuery().mustNot(b)).subAggregation(AggregationBuilders.filter("f", QueryBuilders.rangeQuery("n").gte(3))),
            AggregationBuilders.terms("msm").field("g").subAggregation(AggregationBuilders.filter("f", QueryBuilders.boolQuery().should(b)
                .should(a).should(QueryBuilders.termQuery("n", 0)).minimumShouldMatch(2))),
            AggregationBuilders.filters("fs", b),
            AggregationBuilders.filters("fo", b, a).otherBucket(true).subAggregation(AggregationBuilders.sum("s").field("n")),
            // A cardinality makes a search of several indices read them as one.
            AggregationBuilders.filters("fc", b, a).subAggregation(AggregationBuilders.cardinality("c").field("g")),
            AggregationBuilders.terms("fu").field("g").subAggregation(AggregationBuilders.filters("fs", b, a)),
            AggregationBuilders.filters("ff", a).subAggregation(AggregationBuilders.filter("f", b)),
            AggregationBuilders.dateHistogram("d").field("d").calendarInterval(DateHistogramInterval.DAY).minDocCount(0)
                .subAggregation(AggregationBuilders.filter("f", b).subAggregation(AggregationBuilders.sum("s").field("n"))),
            AggregationBuilders.filter("fd", b)
                .subAggregation(AggregationBuilders.dateHistogram("d").field("d").calendarInterval(DateHistogramInterval.DAY)),
            AggregationBuilders.terms("two").field("g").subAggregation(AggregationBuilders.filter("f", b)).subAggregation(AggregationBuilders.filter("e", a)),
        };
    }

    /** A filter by a pattern answers as one naming the same documents by a field of one value. */
    public void testAnswersAsAFilterByOneValueInEveryShape() {
        Map<String, QueryBuilder> queries = new LinkedHashMap<>();
        queries.put("all", QueryBuilders.matchAllQuery());
        queries.put("match", QueryBuilders.matchQuery("body", "red"));
        queries.put("filterMatch", QueryBuilders.boolQuery().filter(QueryBuilders.matchQuery("body", "red")));
        queries.put("filterMatchAndPrefix", QueryBuilders.boolQuery().filter(QueryBuilders.matchQuery("body", "red")).filter(QueryBuilders.prefixQuery("k", "b")));
        queries.put("notMatch", QueryBuilders.boolQuery().mustNot(QueryBuilders.matchQuery("body", "blue")));
        queries.put("shouldMatch", QueryBuilders.boolQuery().should(QueryBuilders.matchQuery("body", "blue")).should(QueryBuilders.matchQuery("body", "red")));
        queries.put("phrase", QueryBuilders.boolQuery().filter(QueryBuilders.matchPhraseQuery("body", "red")));
        queries.put("prefix", QueryBuilders.prefixQuery("k", "a"));
        queries.put("none", QueryBuilders.termQuery("n", 77));
        List<String> bad = new ArrayList<>();
        for (Map.Entry<String, QueryBuilder> q : queries.entrySet()) {
            for (List<String> tables : List.of(List.of(A), List.of(A, B))) {
                AggregationBuilder[] patterns = shapes(PREFIX_B, QueryBuilders.prefixQuery("k", "a"));
                AggregationBuilder[] plain = shapes(QueryBuilders.termsQuery("n", new int[] { 0, 1, 4, 100 }), QueryBuilders.termsQuery("n", new int[] { 1, 4, 100 }));
                for (int i = 0; i < patterns.length; i++) {
                    String expected = answer(q.getValue(), tables, plain[i]);
                    String got = answer(q.getValue(), tables, patterns[i]);
                    String what = q.getKey() + "/" + tables.size() + "/" + plain[i].getName();
                    if (expected.startsWith("ERROR") || expected.equals(got) == false) {
                        bad.add(what + "\n    want " + expected + "\n    got  " + got);
                    }
                }
            }
        }
        assertTrue(String.join("\n", bad), bad.isEmpty());
    }

    private static String answer(QueryBuilder q, List<String> tables, AggregationBuilder a) {
        try (XContentBuilder x = XContentFactory.jsonBuilder()) {
            x.startObject();
            for (Aggregation g : search(q, tables, a)) {
                ((ToXContent) g).toXContent(x, ToXContent.EMPTY_PARAMS);
            }
            return x.endObject().toString();
        } catch (Exception e) {
            return "ERROR " + e.getMessage();
        }
    }
}

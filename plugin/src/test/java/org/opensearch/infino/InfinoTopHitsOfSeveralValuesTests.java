/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.script.Script;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.bucket.histogram.Histogram;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.metrics.TopHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Arrays;
import java.util.List;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

/** Top hits under a field documents give several values: a document is a hit in the bucket of each of its values, once. */
public class InfinoTopHitsOfSeveralValuesTests extends OpenSearchTestCase {

    private static final String TABLE = "top_hits_several";
    private static final int ROWS = 300;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"n\":{\"type\":\"long\"},\"group\":{\"type\":\"keyword\"},\"several\":{\"type\":\"keyword\"},\"days\":{\"type\":\"long\"}}}");
        String[] ids = IntStream.range(0, ROWS).mapToObj(Integer::toString).toArray(String[]::new);
        String[] docs = IntStream.range(0, ROWS).mapToObj(i -> "{\"n\":" + i + ",\"group\":\"g" + i % 2 + "\",\"several\":[\"s" + i % 3 + "\",\"s" + i % 7 + "\"],\"days\":[" + i % 5 + "," + i % 11 + "]}")
            .toArray(String[]::new);
        assertEquals(ROWS, InfinoNative.indexBatch(TABLE, ids, docs, ROWS).ok());
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static AggregationBuilder top() {
        return AggregationBuilders.topHits("top").size(3).sort("n", SortOrder.DESC);
    }

    private static TermsAggregationBuilder terms(String field) {
        return AggregationBuilders.terms(field).field(field).size(20);
    }

    private static boolean gives(int row, String value) {
        return value.equals("s" + row % 3) || value.equals("s" + row % 7);
    }

    public void testUnderTheField() {
        for (Terms.Bucket b : buckets(search(terms("several").subAggregation(top())), "several", 7)) {
            assertTop(b, row -> gives(row, b.getKeyAsString()));
        }
    }

    public void testUnderALevelInTheField() {
        for (Terms.Bucket b : buckets(search(terms("several").subAggregation(terms("group").subAggregation(top()))), "several", 7)) {
            for (Terms.Bucket g : buckets(b.getAggregations(), "group", 2)) {
                assertTop(g, row -> gives(row, b.getKeyAsString()) && g.getKeyAsString().equals("g" + row % 2));
            }
        }
    }

    public void testUnderTheFieldInALevel() {
        for (Terms.Bucket g : buckets(search(terms("group").subAggregation(terms("several").subAggregation(top()))), "group", 2)) {
            for (Terms.Bucket b : buckets(g.getAggregations(), "several", 7)) {
                assertTop(b, row -> gives(row, b.getKeyAsString()) && g.getKeyAsString().equals("g" + row % 2));
            }
        }
    }

    public void testUnderTheValuesOfAScript() {
        AggregationBuilder scripted = AggregationBuilders.terms("each").script(new Script("['all', doc['group'].value]")).size(20);
        for (Terms.Bucket b : buckets(search(scripted.subAggregation(top()).subAggregation(terms("group").subAggregation(top()))), "each", 3)) {
            IntPredicate in = row -> b.getKeyAsString().equals("all") || b.getKeyAsString().equals("g" + row % 2);
            assertTop(b, in);
            for (Terms.Bucket g : buckets(b.getAggregations(), "group", b.getKeyAsString().equals("all") ? 2 : 1)) {
                assertTop(g, row -> in.test(row) && g.getKeyAsString().equals("g" + row % 2));
            }
        }
    }

    /** Two of a document's values may round to one bucket, which holds it once. */
    public void testUnderRoundedValues() {
        AggregationBuilder rounded = AggregationBuilders.histogram("days").field("days").interval(5).minDocCount(1);
        Histogram days = search(rounded.subAggregation(terms("group").subAggregation(top()))).get("days");
        assertEquals(3, days.getBuckets().size());
        for (Histogram.Bucket day : days.getBuckets()) {
            int fives = ((Number) day.getKey()).intValue() / 5;
            for (Terms.Bucket g : buckets(day.getAggregations(), "group", 2)) {
                assertTop(g, row -> (row % 5 / 5 == fives || row % 11 / 5 == fives) && g.getKeyAsString().equals("g" + row % 2));
            }
        }
    }

    private static void assertTop(Terms.Bucket bucket, IntPredicate in) {
        TopHits top = bucket.getAggregations().get("top");
        List<String> expected = IntStream.iterate(ROWS - 1, i -> i >= 0, i -> i - 1).filter(in).limit(3).mapToObj(Integer::toString).toList();
        assertEquals(bucket.getKeyAsString(), expected, Arrays.stream(top.getHits().getHits()).map(SearchHit::getId).toList());
        assertEquals(bucket.getDocCount(), top.getHits().getTotalHits().value());
    }

    private static List<? extends Terms.Bucket> buckets(Aggregations aggregations, String name, int count) {
        Terms terms = aggregations.get(name);
        assertEquals(count, terms.getBuckets().size());
        return terms.getBuckets();
    }

    private static Aggregations search(AggregationBuilder aggregation) {
        return InfinoSearch.search(List.of(new Index(TABLE, "_na_")), Index::getName, index -> InfinoAccess.NONE, new SearchSourceBuilder().size(0).aggregation(aggregation), null, null, null, true, null, System.nanoTime())
            .response()
            .getAggregations();
    }
}

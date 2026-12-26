/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.search.SearchResponse;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.index.Index;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.RangeQueryBuilder;
import org.opensearch.search.SearchModule;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.aggregations.bucket.MultiBucketsAggregation;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.DateHistogramValuesSourceBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramAggregationBuilder;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;

/** A date range may end, or start, past the dates nanoseconds hold (1677 to 2262). */
public class InfinoFarDateRangeTests extends OpenSearchTestCase {
    private static final String TABLE = "far_date_range";

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoServices.namedWriteableRegistry(new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()));
        InfinoNative.dropTable(TABLE);
        InfinoNative.ensureTable(TABLE, "{\"properties\":{\"d\":{\"type\":\"date\"}}}");
        String[] docs = { "{\"d\":\"2019-05-01\"}", "{\"d\":\"2021-05-01\"}", "{\"d\":\"2021-06-01\"}", "{\"d\":\"2023-05-01\"}", "{}" };
        assertEquals(docs.length, InfinoNative.indexBatch(TABLE, new String[] { "a", "b", "c", "d", "e" }, docs, docs.length).ok());
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.dropTable(TABLE);
        super.tearDown();
    }

    private static SearchResponse search(RangeQueryBuilder range, AggregationBuilder... aggs) {
        SearchSourceBuilder source = new SearchSourceBuilder().query(range).trackTotalHits(true);
        for (AggregationBuilder agg : aggs) {
            source.aggregation(agg);
        }
        return InfinoSearch.search(List.of(new Index(TABLE, "_na_")), Index::getName, i -> InfinoAccess.NONE, source, true, null, System.nanoTime());
    }

    private static List<Long> counts(SearchResponse response, String agg) {
        MultiBucketsAggregation answered = response.getAggregations().get(agg);
        return answered.getBuckets().stream().map(MultiBucketsAggregation.Bucket::getDocCount).filter(n -> n > 0).toList();
    }

    public void testARangeReachesPastWhatNanosecondsHold() {
        AggregationBuilder years = new DateHistogramAggregationBuilder("years").field("d").calendarInterval(DateHistogramInterval.YEAR);
        AggregationBuilder pages = new CompositeAggregationBuilder(
            "pages",
            List.of(new DateHistogramValuesSourceBuilder("y").field("d").calendarInterval(DateHistogramInterval.YEAR))
        );
        RangeQueryBuilder[] ranges = {
            QueryBuilders.rangeQuery("d").gte("2020-01-01").lte("9999-12-31T23:59:59Z"),
            QueryBuilders.rangeQuery("d").gt("2020-01-01").lt("9999-12-31"),
            QueryBuilders.rangeQuery("d").gte("2020-01-01").lte(Long.MAX_VALUE).format("strict_date||epoch_millis"),
        };
        for (RangeQueryBuilder range : ranges) {
            SearchResponse response = search(range, years, pages);
            assertEquals(range.toString(), 3, response.getHits().getTotalHits().value());
            assertEquals(range.toString(), List.of(2L, 1L), counts(response, "years"));
            assertEquals(range.toString(), List.of(2L, 1L), counts(response, "pages"));
        }
        SearchResponse past = search(QueryBuilders.rangeQuery("d").gte("0001-01-01").lt("2022-01-01"), years, pages);
        assertEquals(3, past.getHits().getTotalHits().value());
        assertEquals(List.of(1L, 2L), counts(past, "years"));
        assertEquals(List.of(1L, 2L), counts(past, "pages"));
    }
}

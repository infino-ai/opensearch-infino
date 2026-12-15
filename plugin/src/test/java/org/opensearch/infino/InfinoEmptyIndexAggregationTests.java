/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;

/** Which aggregations an index holding no row the query keeps adds nothing to, so it is not read for them. */
public class InfinoEmptyIndexAggregationTests extends OpenSearchTestCase {

    public void testBucketsAndMetricsOfTheRowsKeptAddNothing() {
        assertTrue(
            InfinoAggregationProcessor.emptyAddsNothing(
                List.of(
                    AggregationBuilders.terms("t").field("protocol").size(1000),
                    AggregationBuilders.dateHistogram("h")
                        .field("lastPacket")
                        .fixedInterval(DateHistogramInterval.minutes(1))
                        .subAggregation(AggregationBuilders.sum("bytes").field("totDataBytes")),
                    AggregationBuilders.cardinality("c").field("ip"),
                    AggregationBuilders.missing("m").field("f"),
                    AggregationBuilders.topHits("top")
                )
            )
        );
    }

    public void testAGlobalUnderAnotherAggregationIsRefused() {
        InfinoAggregationProcessor.Unsupported e = expectThrows(
            InfinoAggregationProcessor.Unsupported.class,
            () -> InfinoAggregationProcessor.Spec.of(
                AggregationBuilders.terms("t").field("f").subAggregation(AggregationBuilders.global("g")),
                Map.of(),
                "t",
                List.of("t"),
                q -> null,
                null,
                0,
                false,
                0L
            )
        );
        assertEquals("[infino] Aggregation [t] cannot have a global sub-aggregation [g]", e.getMessage());
    }

    public void testAggregationsThatReadMoreThanTheRowsKeptAreRead() {
        assertFalse("global reads every row", InfinoAggregationProcessor.emptyAddsNothing(List.of(AggregationBuilders.global("g"))));
        assertFalse(
            "a terms with min_doc_count 0 lists terms no kept row holds",
            InfinoAggregationProcessor.emptyAddsNothing(List.of(AggregationBuilders.terms("t").field("f").minDocCount(0)))
        );
        assertFalse(
            "significant_terms reads every row as its background",
            InfinoAggregationProcessor.emptyAddsNothing(List.of(AggregationBuilders.significantTerms("s").field("f")))
        );
        assertFalse(
            "under a bucket that adds nothing, one that reads more is still read",
            InfinoAggregationProcessor.emptyAddsNothing(
                List.of(AggregationBuilders.terms("t").field("f").subAggregation(AggregationBuilders.terms("u").field("g").minDocCount(0)))
            )
        );
        assertFalse(
            "a scripted_metric's reduce sees one state per index",
            InfinoAggregationProcessor.emptyAddsNothing(List.of(AggregationBuilders.scriptedMetric("m")))
        );
    }
}

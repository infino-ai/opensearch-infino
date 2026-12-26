/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.util.BigArrays;
import org.opensearch.infino.InfinoScriptTranslator.SqlType;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.InternalAggregation;
import org.opensearch.search.aggregations.metrics.InternalTopHits;
import org.opensearch.search.aggregations.metrics.TopHitsAggregationBuilder;
import org.opensearch.search.aggregations.pipeline.PipelineAggregator;
import org.opensearch.search.fetch.subphase.FetchSourceContext;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;
import java.util.Map;

/** A sorted top_hits over several indices merges their hits by the sort, as stock's does. */
public class InfinoTopHitsMergeTests extends OpenSearchTestCase {

    private static final TopHitsAggregationBuilder LAST = AggregationBuilders.topHits("last").size(1);

    private static InternalAggregation.ReduceContext finalReduce() {
        return InternalAggregation.ReduceContext.forFinalReduction(
            BigArrays.NON_RECYCLING_INSTANCE,
            null,
            buckets -> {},
            PipelineAggregator.PipelineTree.EMPTY
        );
    }

    /** One index's top_hits over {@code rows}, newest first by {@code ts}. */
    private static InternalAggregation part(List<InfinoSearch.SortSpec> sorts, List<Map<String, Object>> rows) {
        return InfinoSearch.topHits(
            LAST,
            0,
            1,
            sorts,
            FetchSourceContext.DO_NOT_FETCH_SOURCE,
            List.of(),
            List.of(),
            Map.of(),
            null,
            InfinoSearch.CopyTargets.NONE,
            rows,
            rows.size(),
            null,
            null
        );
    }

    private static Map<String, Object> row(String id, long ts) {
        return Map.of(InfinoQueryTranslator.OSID, id, "ts", ts);
    }

    public void testTheNewestHitOfAnyIndexWins() {
        List<InfinoSearch.SortSpec> byTimeDesc = List.of(new InfinoSearch.SortSpec("ts", "ts", SqlType.DATE, true, false, false));
        InternalAggregation older = part(byTimeDesc, List.of(row("a1", 1_000L), row("a2", 900L)));
        InternalAggregation newer = part(byTimeDesc, List.of(row("c1", 3_000L), row("c2", 2_000L)));
        InternalAggregation empty = part(byTimeDesc, List.of());
        // The older index first, as the first index of a pattern is: its hit must not win for coming first.
        InternalTopHits merged = (InternalTopHits) older.reduce(List.of(older, empty, newer), finalReduce());
        assertEquals(1, merged.getHits().getHits().length);
        assertEquals("c1", merged.getHits().getAt(0).getId());
    }

    public void testAnAscendingSortTakesTheOldest() {
        List<InfinoSearch.SortSpec> byTimeAsc = List.of(new InfinoSearch.SortSpec("ts", "ts", SqlType.DATE, false, false, false));
        InternalAggregation later = part(byTimeAsc, List.of(row("c2", 2_000L), row("c1", 3_000L)));
        InternalAggregation earlier = part(byTimeAsc, List.of(row("a2", 900L), row("a1", 1_000L)));
        InternalTopHits merged = (InternalTopHits) later.reduce(List.of(later, earlier), finalReduce());
        assertEquals("a2", merged.getHits().getAt(0).getId());
    }
}

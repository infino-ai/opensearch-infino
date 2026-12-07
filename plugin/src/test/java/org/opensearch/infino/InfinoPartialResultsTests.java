/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.OriginalIndices;
import org.opensearch.action.search.SearchPhaseExecutionException;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.search.SearchService;
import org.opensearch.search.SearchShardTarget;
import org.opensearch.test.OpenSearchTestCase;

import java.util.List;

/**
 * Whether a search over several proxy indices, some of which fail, answers
 * from the others or fails whole, as stock decides it: by the request's
 * allow_partial_search_results, else the cluster's default.
 */
public class InfinoPartialResultsTests extends OpenSearchTestCase {

    /** Why the failing index fails, as a shard reports a text field without fielddata. */
    private static final String WHY = "Text fields are not optimised for operations that require per-document field data";

    private static ClusterSettings cluster(Boolean allowPartial) {
        Settings.Builder settings = Settings.builder();
        if (allowPartial != null) {
            settings.put(SearchService.DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS.getKey(), allowPartial);
        }
        return new ClusterSettings(settings.build(), ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
    }

    private static List<ShardSearchFailure> failed(String index) {
        SearchShardTarget target = new SearchShardTarget("node", new ShardId(index, "_na_", 0), null, OriginalIndices.NONE);
        return List.of(new ShardSearchFailure(new IllegalArgumentException(WHY), target));
    }

    public void testTheRequestDecidesElseTheClusterDefault() {
        assertTrue(InfinoSearch.allowPartial(new SearchRequest(), null));
        assertTrue(InfinoSearch.allowPartial(new SearchRequest(), cluster(null)));
        assertFalse(InfinoSearch.allowPartial(new SearchRequest(), cluster(false)));
        assertTrue(InfinoSearch.allowPartial(new SearchRequest().allowPartialSearchResults(true), cluster(false)));
        assertFalse(InfinoSearch.allowPartial(new SearchRequest().allowPartialSearchResults(false), cluster(true)));
    }

    public void testAFailedIndexIsReportedWhenAPartialAnswerIsAllowed() {
        InfinoSearch.refuseFailures(1, failed("b"), true);
        InfinoSearch.refuseFailures(2, List.of(), false);
    }

    public void testAFailedIndexFailsTheSearchWhenAPartialAnswerIsNotAllowed() {
        SearchPhaseExecutionException e = expectThrows(
            SearchPhaseExecutionException.class,
            () -> InfinoSearch.refuseFailures(1, failed("b"), false)
        );
        assertEquals("query", e.getPhaseName());
        assertEquals("Partial shards failure", e.getMessage());
        assertEquals(1, e.shardFailures().length);
        assertEquals("b", e.shardFailures()[0].index());
        // The cause is the first failure's root cause, as stock reports it.
        assertEquals(WHY, e.getCause().getMessage());
        assertEquals(RestStatus.BAD_REQUEST, e.status());
    }

    public void testNoIndexAnsweringFailsTheSearchEitherWay() {
        for (boolean allowPartial : new boolean[] { true, false }) {
            SearchPhaseExecutionException e = expectThrows(
                SearchPhaseExecutionException.class,
                () -> InfinoSearch.refuseFailures(0, failed("b"), allowPartial)
            );
            assertEquals("all shards failed", e.getMessage());
            assertEquals(WHY, e.getCause().getMessage());
            assertEquals(RestStatus.BAD_REQUEST, e.status());
        }
    }
}

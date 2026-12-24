/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.OpenSearchException;
import org.opensearch.Version;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.ActionType;
import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.test.client.NoOpClient;
import org.opensearch.action.search.SearchAction;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.tasks.Task;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.action.search.SearchPhaseExecutionException;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchResponseSections;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.core.common.breaker.CircuitBreakingException;
import org.opensearch.core.common.breaker.CircuitBreaker;
import org.opensearch.core.common.io.stream.NotSerializableExceptionWrapper;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.MultiBucketConsumerService;
import org.opensearch.search.query.QueryPhaseExecutionException;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.search.internal.InternalSearchResponse;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * A shard-mode search some shard refused is refused whole; any other shard
 * failure stays a partial result. A search refused because a shard is
 * rebuilding its skeleton answers 503 with a Retry-After header.
 */
public class InfinoSearchActionFilterTests extends OpenSearchTestCase {

    private static SearchResponse withFailures(ShardSearchFailure... failures) {
        SearchResponseSections sections = new InternalSearchResponse(SearchHits.empty(), null, null, null, false, null, 1);
        return new SearchResponse(sections, null, 3, 3 - failures.length, 0, 1, failures, SearchResponse.Clusters.EMPTY);
    }

    public void testAShardRefusalFailsTheSearch() {
        IllegalArgumentException refused = new IllegalArgumentException("[infino] sort mode [median] on [field], which documents give several values, is not served");
        RuntimeException wrapped = new RuntimeException("Query Failed [Failed to execute main query]", refused);
        IllegalArgumentException thrown = expectThrows(
            IllegalArgumentException.class,
            () -> InfinoSearchActionFilter.refuseIfAnyShardRefused(withFailures(new ShardSearchFailure(wrapped)))
        );
        assertSame(refused, thrown);
    }

    public void testOtherShardFailuresStayPartial() {
        InfinoSearchActionFilter.refuseIfAnyShardRefused(withFailures());
        InfinoSearchActionFilter.refuseIfAnyShardRefused(
            withFailures(new ShardSearchFailure(new IllegalArgumentException("Unable to retrieve the requested [fields] since _source is disabled")))
        );
        assertNull(InfinoSearchActionFilter.refusal(new IllegalStateException("node closed")));
        assertNotNull(InfinoSearchActionFilter.refusal(new IllegalStateException("unsupported: [infino] aggregation [a] is not served")));
    }

    /** Fail the search as the filter does, with no partial results asked for and no scroll. */
    private static void refuse(SearchResponse response) {
        InfinoSearchActionFilter.refuseShardFailures(response, null, id -> fail("no scroll to clear: " + id));
    }

    /** A first scroll page, with scroll {@code scrollId}, of a search over three shards. */
    private static SearchResponse scrollPage(String scrollId, ShardSearchFailure... failures) {
        SearchResponseSections sections = new InternalSearchResponse(SearchHits.empty(), null, null, null, false, null, 1);
        return new SearchResponse(sections, scrollId, 3, 3 - failures.length, 0, 1, failures, SearchResponse.Clusters.EMPTY);
    }

    /** The engine's refusal of a search for the node's memory budget, as the bridge marks it. */
    private static InfinoNative.InfinoException overBudget() {
        return new InfinoNative.InfinoException(
            "over budget: search: over connection memory budget: requested 900 B with 200 B in use of a 1000 B limit",
            RestStatus.TOO_MANY_REQUESTS,
            false,
            true
        );
    }

    /**
     * A search some shard's table refused for the memory budget is refused
     * whole with that 429, rather than answered from the other shards,
     * whether the shard is on this node or another.
     */
    public void testAShardRefusedForTheMemoryBudgetFailsTheSearch() {
        InfinoNative.InfinoException refused = overBudget();
        RuntimeException wrapped = new RuntimeException("Query Failed [Failed to execute main query]", refused);
        InfinoNative.InfinoException thrown = expectThrows(
            InfinoNative.InfinoException.class,
            () -> refuse(withFailures(new ShardSearchFailure(wrapped)))
        );
        assertSame(refused, thrown);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, thrown.status());

        NotSerializableExceptionWrapper remote = new NotSerializableExceptionWrapper(overBudget());
        OpenSearchException fromAnotherNode = expectThrows(
            OpenSearchException.class,
            () -> refuse(withFailures(new ShardSearchFailure(remote)))
        );
        assertSame(remote, fromAnotherNode);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, fromAnotherNode.status());
    }

    /**
     * A refusal of a read of documents' sources names the read first; from
     * another node only its status and message remain.
     */
    public void testARefusedReadOfSourcesFailsTheSearchFromAnyNode() {
        InfinoNative.InfinoException read = new InfinoNative.InfinoException(
            "get_many idx: over budget: query_sql: process memory limit",
            RestStatus.TOO_MANY_REQUESTS,
            false,
            true
        );
        NotSerializableExceptionWrapper remote = new NotSerializableExceptionWrapper(read);
        OpenSearchException thrown = expectThrows(
            OpenSearchException.class,
            () -> refuse(
                withFailures(new ShardSearchFailure(new IllegalStateException("node closed")), new ShardSearchFailure(remote))
            )
        );
        assertSame(remote, thrown);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, thrown.status());
    }

    /** A refusal for what a search asks wins over one for the budget: sending it again would not help. */
    public void testARefusalForTheRequestWinsOverOneForTheBudget() {
        IllegalArgumentException refused = new IllegalArgumentException("[infino] aggregation [a] is not served");
        IllegalArgumentException thrown = expectThrows(
            IllegalArgumentException.class,
            () -> refuse(withFailures(new ShardSearchFailure(overBudget()), new ShardSearchFailure(refused)))
        );
        assertSame(refused, thrown);
    }

    /** A search pool's own rejection, or another 429, stays a partial result as stock leaves it. */
    public void testAnotherTooManyRequestsStaysPartial() {
        refuse(
            withFailures(new ShardSearchFailure(new OpenSearchRejectedExecutionException("rejected execution of search on [search] pool")))
        );
        refuse(
            withFailures(new ShardSearchFailure(new InfinoNative.InfinoException("search: server returned 429", RestStatus.TOO_MANY_REQUESTS)))
        );
        assertNull(InfinoSearchActionFilter.budgetRefusal(new IllegalStateException("over budget: not a status of its own")));
        CircuitBreakingException breaker = new CircuitBreakingException(
            "[request] Data too large, data for [<agg [over budget: x]>] would be larger than the limit",
            CircuitBreaker.Durability.TRANSIENT
        );
        assertEquals(RestStatus.TOO_MANY_REQUESTS, breaker.status());
        refuse(withFailures(new ShardSearchFailure(breaker)));
        refuse(withFailures(new ShardSearchFailure(new NotSerializableExceptionWrapper(breaker))));
        InfinoNative.InfinoException notABudget = new InfinoNative.InfinoException("get_doc over budget: 1: storage failed", RestStatus.INTERNAL_SERVER_ERROR);
        assertNull(InfinoSearchActionFilter.budgetRefusal(notABudget));
        assertNull(InfinoSearchActionFilter.budgetRefusal(new NotSerializableExceptionWrapper(notABudget)));
    }

    /**
     * A client that asks for partial results gets them when a shard's table
     * is refused for the budget, as from stock; one that asks for none, or
     * leaves it to the default, gets the 429. A refusal for what the search
     * asks fails it either way.
     */
    public void testAPartialResultAskedForIsKeptWhenAShardIsRefusedForTheBudget() {
        SearchResponse refused = withFailures(new ShardSearchFailure(overBudget()));
        InfinoSearchActionFilter.refuseShardFailures(refused, true, id -> fail(id));
        expectThrows(InfinoNative.InfinoException.class, () -> InfinoSearchActionFilter.refuseShardFailures(refused, false, id -> fail(id)));
        expectThrows(InfinoNative.InfinoException.class, () -> InfinoSearchActionFilter.refuseShardFailures(refused, null, id -> fail(id)));
        IllegalArgumentException notServed = new IllegalArgumentException("[infino] aggregation [a] is not served");
        expectThrows(
            IllegalArgumentException.class,
            () -> InfinoSearchActionFilter.refuseShardFailures(withFailures(new ShardSearchFailure(notServed)), true, id -> fail(id))
        );
    }

    /**
     * The scroll a refused first page opened is cleared, since the client
     * never gets its id; one answered keeps its scroll.
     */
    public void testTheScrollOfARefusedFirstPageIsCleared() {
        List<String> cleared = new ArrayList<>();
        expectThrows(
            InfinoNative.InfinoException.class,
            () -> InfinoSearchActionFilter.refuseShardFailures(scrollPage("s1", new ShardSearchFailure(overBudget())), null, cleared::add)
        );
        assertEquals(List.of("s1"), cleared);
        expectThrows(
            IllegalArgumentException.class,
            () -> InfinoSearchActionFilter.refuseShardFailures(
                scrollPage("s2", new ShardSearchFailure(new IllegalArgumentException("[infino] aggregation [a] is not served"))),
                null,
                cleared::add
            )
        );
        assertEquals(List.of("s1", "s2"), cleared);
        InfinoSearchActionFilter.refuseShardFailures(scrollPage("s3", new ShardSearchFailure(overBudget())), true, cleared::add);
        InfinoSearchActionFilter.refuseShardFailures(scrollPage("s4"), null, cleared::add);
        assertEquals(List.of("s1", "s2"), cleared);
    }

    /**
     * The refusal as it crosses the wire from the shard's node: a query
     * phase failure caused by it, written and read back as the transport
     * does, is still found, with its 429.
     */
    public void testARefusalReadBackFromTheWireIsFound() throws IOException {
        QueryPhaseExecutionException shard = new QueryPhaseExecutionException(null, "Query Failed [Failed to execute main query]", overBudget());
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeException(shard);
        Exception read = out.bytes().streamInput().readException();
        assertNotSame(shard, read);
        Throwable found = InfinoSearchActionFilter.budgetRefusal(read);
        assertNotNull(String.valueOf(read), found);
        assertTrue(found.toString(), found instanceof NotSerializableExceptionWrapper);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ((OpenSearchException) found).status());
        expectThrows(OpenSearchException.class, () -> refuse(withFailures(new ShardSearchFailure(read))));
    }

    /**
     * The filter honours the partial results the client asked for: over a
     * shard-mode index, a search one of whose shards the budget refused
     * answers 200 from the others when it asked for partial results, and
     * 429 when it left that to the default, which the search sets on the
     * request before the shards answer. A refused search that opened a
     * scroll has it cleared.
     */
    public void testTheFilterKeepsAPartialResultOnlyWhenTheSearchAskedForOne() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
        ClusterService clusters = ClusterServiceUtils.createClusterService(threadPool);
        try {
            IndexMetadata md = IndexMetadata.builder("idx")
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                        .put(IndexMetadata.SETTING_INDEX_UUID, "uuid")
                        .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                        .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_SHARD)
                )
                .numberOfShards(3)
                .numberOfReplicas(0)
                .putMapping("{\"properties\":{\"n\":{\"type\":\"long\"}}}")
                .build();
            ClusterServiceUtils.setState(
                clusters,
                ClusterState.builder(clusters.state()).metadata(Metadata.builder().put(md, true)).routingTable(RoutingTable.builder().addAsNew(md).build())
            );
            InfinoSearchActionFilter filter = new InfinoSearchActionFilter(
                () -> clusters,
                () -> new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY)),
                () -> null
            );
            ActionFilterChain<SearchRequest, SearchResponse> shards = new ActionFilterChain<>() {
                @Override
                public void proceed(Task task, String action, SearchRequest request, ActionListener<SearchResponse> listener) {
                    if (request.allowPartialSearchResults() == null) {
                        request.allowPartialSearchResults(true); // the cluster's default, as stock resolves it
                    }
                    listener.onResponse(scrollPage(request.scroll() == null ? null : "s1", new ShardSearchFailure(overBudget())));
                }
            };

            PlainActionFuture<SearchResponse> partial = new PlainActionFuture<>();
            filter.filter(null, SearchAction.NAME, new SearchRequest("idx").allowPartialSearchResults(true), partial, shards);
            assertEquals(1, partial.actionGet().getFailedShards());

            PlainActionFuture<SearchResponse> byDefault = new PlainActionFuture<>();
            filter.filter(null, SearchAction.NAME, new SearchRequest("idx"), byDefault, shards);
            OpenSearchException refused = expectThrows(OpenSearchException.class, byDefault::actionGet);
            assertEquals(RestStatus.TOO_MANY_REQUESTS, refused.status());

            List<String> cleared = new ArrayList<>();
            NoOpClient client = new NoOpClient(threadPool) {
                @Override
                protected <Q extends ActionRequest, P extends ActionResponse> void doExecute(ActionType<P> action, Q request, ActionListener<P> listener) {
                    if (request instanceof ClearScrollRequest clear) {
                        cleared.addAll(clear.getScrollIds());
                    }
                }
            };
            InfinoClient.client = client;
            try {
                PlainActionFuture<SearchResponse> scrolled = new PlainActionFuture<>();
                filter.filter(null, SearchAction.NAME, new SearchRequest("idx").scroll(TimeValue.timeValueMinutes(1)), scrolled, shards);
                expectThrows(OpenSearchException.class, scrolled::actionGet);
                assertEquals(List.of("s1"), cleared);
            } finally {
                InfinoClient.client = null;
            }
        } finally {
            clusters.close();
            ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
        }
    }

    /** The refusal a shard rebuilding its skeleton answers with, as the shard throws it. */
    private static InfinoNative.InfinoException rebuilding() {
        return new InfinoNative.InfinoException(InfinoQueryPhaseSearcher.SKELETON_INCOMPLETE + "[idx][0]", RestStatus.SERVICE_UNAVAILABLE);
    }

    /** The 503 a client sees: the shard's message, and how long to wait before trying again. */
    private static void assertRetryAfter(Exception e) {
        assertTrue(e.toString(), e instanceof OpenSearchException);
        OpenSearchException refused = (OpenSearchException) e;
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, refused.status());
        assertTrue(refused.getMessage(), refused.getMessage().startsWith(InfinoQueryPhaseSearcher.SKELETON_INCOMPLETE));
        assertEquals(
            List.of(String.valueOf(InfinoSearchActionFilter.REBUILD_RETRY_AFTER_SECONDS)),
            refused.getHeader(InfinoSearchActionFilter.RETRY_AFTER)
        );
    }

    public void testASearchEveryShardOfWhichIsRebuildingAnswers503WithRetryAfter() {
        SearchPhaseExecutionException failed = new SearchPhaseExecutionException(
            "query",
            "all shards failed",
            new ShardSearchFailure[] { new ShardSearchFailure(new RuntimeException("Query Failed", rebuilding())) }
        );
        assertRetryAfter(InfinoSearchActionFilter.retryAfter(failed));
    }

    public void testASearchOneShardOfWhichIsRebuildingAnswers503WithRetryAfter() {
        RuntimeException thrown = expectThrows(
            RuntimeException.class,
            () -> InfinoSearchActionFilter.refuseIfAnyShardRefused(withFailures(new ShardSearchFailure(rebuilding())))
        );
        assertRetryAfter(InfinoSearchActionFilter.retryAfter(thrown));
        // As read back from another node, with the type's name before the message.
        RuntimeException remote = new RuntimeException("infino_exception: " + rebuilding().getMessage());
        assertRetryAfter(InfinoSearchActionFilter.retryAfter(remote));
    }

    public void testOtherFailuresAreLeftAsTheyAre() {
        IllegalStateException other = new IllegalStateException("node closed");
        assertSame(other, InfinoSearchActionFilter.retryAfter(other));
        SearchPhaseExecutionException failed = new SearchPhaseExecutionException(
            "query",
            "all shards failed",
            new ShardSearchFailure[] { new ShardSearchFailure(new IllegalArgumentException("[infino] aggregation [a] is not served")) }
        );
        assertSame(failed, InfinoSearchActionFilter.retryAfter(failed));
    }

    public void testTooManyBucketsIsTheCauseOfTheSearchsFailure() {
        MultiBucketConsumerService.TooManyBucketsException tooMany = new MultiBucketConsumerService.TooManyBucketsException("over the limit", 10);
        SearchPhaseExecutionException failed = (SearchPhaseExecutionException) InfinoSearchActionFilter.asSearchFailure(tooMany);
        assertSame(tooMany, failed.getCause());
        assertEquals("fetch", failed.getPhaseName());
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, failed.status());
        IllegalArgumentException other = new IllegalArgumentException("[infino] aggregation [a] is not served");
        assertSame(other, InfinoSearchActionFilter.asSearchFailure(other));
    }
}

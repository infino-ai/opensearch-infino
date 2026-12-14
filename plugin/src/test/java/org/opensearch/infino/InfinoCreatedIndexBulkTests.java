/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.metadata.ProcessClusterEventTimeoutException;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * How a bulk goes on once the indices it created are created: a bulk for
 * an index this node has not applied yet, or whose creation failed, never
 * reaches the stock bulk, which would write a proxy index's shard (where no
 * read looks) and acknowledge the documents.
 */
public class InfinoCreatedIndexBulkTests extends OpenSearchTestCase {

    private static final String NEW = "logs";
    private static final String PLAIN = "plain";
    /** A name by date math: the index of today's date, as a daily log index is named. */
    private static final String DAILY = "<logs-{now/d}>";
    /** A name by date math of an alias, whose write index is {@link #BACKING}. */
    private static final String DAILY_ALIAS = "<logs-alias-{now/d}>";
    private static final String BACKING = "logs-backing";
    /** How long a test waits for a step that should take moments. */
    private static final long WAIT_SECONDS = 10;
    /** A bulk timeout no test reaches. */
    private static final TimeValue LONG = TimeValue.timeValueSeconds(30);
    /** A bulk timeout a test waits out. */
    private static final TimeValue SHORT = TimeValue.timeValueMillis(50);

    private ThreadPool threadPool;
    private ClusterService clusters;
    private IndexNameExpressionResolver resolver;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
        clusters = ClusterServiceUtils.createClusterService(threadPool);
        resolver = new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY));
        InfinoServices.bind(clusters, threadPool, resolver);
    }

    @Override
    public void tearDown() throws Exception {
        InfinoServices.bind(null, null, null);
        clusters.close();
        terminate(threadPool);
        super.tearDown();
    }

    private static IndexMetadata index(String name, boolean proxy) {
        Settings.Builder settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid");
        if (proxy) {
            settings.put(InfinoPlugin.INFINO_ENABLED.getKey(), true).put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY);
        }
        return IndexMetadata.builder(name).settings(settings).numberOfShards(1).numberOfReplicas(0).build();
    }

    private void holding(IndexMetadata md) {
        ClusterState state = clusters.state();
        ClusterServiceUtils.setState(clusters, ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(md, true)));
    }

    private static BulkRequest bulk(TimeValue timeout, String... indices) {
        BulkRequest bulk = new BulkRequest();
        int id = 0;
        for (String index : indices) {
            bulk.add(new IndexRequest(index).id(Integer.toString(id++)).source(Map.of("f", 1)));
        }
        return bulk.timeout(timeout);
    }

    /** Where {@link InfinoBulkActionFilter#serveCreated} sent a bulk: to its indices (with the Infino-backed ones) or to the stock bulk. */
    private static final class Outcome {
        final CompletableFuture<Map<String, IndexMetadata>> served = new CompletableFuture<>();
        final AtomicInteger stock = new AtomicInteger();
        final CompletableFuture<Exception> failed = new CompletableFuture<>();

        void serve(BulkRequest bulk, ClusterService clusters, List<String> created, BulkItemResponse[] answered) {
            InfinoBulkActionFilter.serveCreated(
                bulk,
                clusters,
                created,
                answered,
                (concrete, infino) -> served.complete(infino),
                stock::incrementAndGet,
                failed::complete
            );
        }
    }

    /**
     * Created by another writer, or acknowledged before this node applied
     * it: the bulk waits for this node to apply the index, then serves it
     * from its table. Before, it found no proxy index and went to the stock
     * bulk, which wrote the shard and acknowledged the documents.
     */
    public void testABulkWaitsForThisNodeToApplyTheIndexItCreated() throws Exception {
        holding(index(PLAIN, false));
        BulkRequest bulk = bulk(LONG, NEW, PLAIN, NEW);
        BulkItemResponse[] answered = new BulkItemResponse[3];
        Outcome outcome = new Outcome();
        outcome.serve(bulk, clusters, List.of(NEW), answered);
        assertFalse("served before this node held the index", outcome.served.isDone());
        assertEquals(0, outcome.stock.get());

        holding(index(NEW, true));
        Map<String, IndexMetadata> infino = outcome.served.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(List.of(NEW), List.copyOf(infino.keySet()));
        assertEquals(0, outcome.stock.get());
        assertFalse(outcome.failed.isDone());
        for (BulkItemResponse item : answered) {
            assertNull(item);
        }
    }

    /**
     * An index this node does not apply within the bulk's timeout answers
     * its items unavailable, which a client retries; the bulk's other items
     * go on, past the stock bulk as the bulk came.
     */
    public void testAnIndexNotAppliedInTimeAnswersItsItemsUnavailable() throws Exception {
        holding(index(PLAIN, false));
        BulkRequest bulk = bulk(SHORT, NEW, PLAIN, NEW);
        BulkItemResponse[] answered = new BulkItemResponse[3];
        Outcome outcome = new Outcome();
        outcome.serve(bulk, clusters, List.of(NEW), answered);

        Map<String, IndexMetadata> infino = outcome.served.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertTrue(infino.isEmpty());
        assertEquals("the stock bulk would write every item of the bulk as it came", 0, outcome.stock.get());
        for (int slot : new int[] { 0, 2 }) {
            assertTrue(answered[slot].isFailed());
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, answered[slot].status());
            assertEquals(NEW, answered[slot].getFailure().getIndex());
        }
        assertNull(answered[1]);
    }

    /** A bulk timeout of zero gives no wait: the items are answered unavailable at once. */
    public void testAZeroTimeoutAnswersAtOnce() throws Exception {
        BulkRequest bulk = bulk(TimeValue.ZERO, NEW);
        BulkItemResponse[] answered = new BulkItemResponse[1];
        Outcome outcome = new Outcome();
        outcome.serve(bulk, clusters, List.of(NEW), answered);
        assertTrue(outcome.served.get(WAIT_SECONDS, TimeUnit.SECONDS).isEmpty());
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, answered[0].status());
        assertEquals(0, outcome.stock.get());
    }

    /**
     * A creation that failed (here a cluster manager timeout) answered its
     * items with that failure, as the stock bulk answers them. The bulk then
     * goes on without the stock bulk, which would be handed every item as
     * the bulk came and write them to the index once it exists.
     */
    public void testAFailedCreationNeverReachesTheStockBulk() throws Exception {
        BulkRequest bulk = bulk(LONG, NEW, NEW);
        BulkItemResponse[] answered = new BulkItemResponse[2];
        InfinoBulkActionFilter.failItemsOf(
            NEW,
            new ProcessClusterEventTimeoutException(LONG, "auto create [" + NEW + "]"),
            bulk,
            answered
        );
        Outcome outcome = new Outcome();
        outcome.serve(bulk, clusters, List.of(NEW), answered);
        assertTrue(outcome.served.get(WAIT_SECONDS, TimeUnit.SECONDS).isEmpty());
        assertEquals(0, outcome.stock.get());
        for (BulkItemResponse item : answered) {
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, item.status());
        }
    }

    /** A bulk over indices none of which is Infino-backed, and none answered, goes to the stock bulk as before. */
    public void testAStockBulkStillGoesToTheStockBulk() throws Exception {
        holding(index(PLAIN, false));
        BulkRequest bulk = bulk(LONG, PLAIN, PLAIN);
        Outcome outcome = new Outcome();
        outcome.serve(bulk, clusters, List.of(PLAIN), new BulkItemResponse[2]);
        assertEquals(1, outcome.stock.get());
        assertFalse(outcome.served.isDone());
    }

    /**
     * A bulk that names a new proxy index by date math is served from the
     * table of the index the name resolves to. Before, the name was looked
     * up as it came, no proxy index had it, and the stock bulk wrote the
     * index's shard, where no read looks, and acknowledged the documents.
     */
    public void testADateMathNameIsServedFromTheIndexItResolvesTo() throws Exception {
        String today = resolver.resolveDateMathExpression(DAILY);
        holding(index(today, true));
        BulkRequest bulk = bulk(LONG, DAILY, DAILY);
        Outcome outcome = new Outcome();
        outcome.serve(bulk, clusters, List.of(DAILY), new BulkItemResponse[2]);
        assertEquals("the stock bulk would write the proxy index's shard", 0, outcome.stock.get());
        Map<String, IndexMetadata> infino = outcome.served.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(List.of(today), List.copyOf(infino.keySet()));
    }

    /** An alias named by date math writes to its write index, as the stock bulk resolves it. */
    public void testADateMathAliasResolvesToItsWriteIndex() {
        String alias = resolver.resolveDateMathExpression(DAILY_ALIAS);
        IndexMetadata backing = IndexMetadata.builder(index(BACKING, true))
            .putAlias(AliasMetadata.builder(alias).writeIndex(true).build())
            .build();
        holding(backing);
        BulkRequest bulk = bulk(LONG, DAILY_ALIAS, "<bad-{now/d>");
        assertEquals(List.of(BACKING, "<bad-{now/d>"), InfinoBulkActionFilter.concreteIndices(clusters.state(), bulk));
    }

    /** Only names an unanswered item writes to, and that the state does not hold, are waited for. */
    public void testNotAppliedNamesOnlyTheMissingNamesAnItemStillWrites() {
        BulkRequest bulk = bulk(LONG, NEW, "other", PLAIN);
        BulkItemResponse[] answered = new BulkItemResponse[3];
        InfinoBulkActionFilter.failItemsOf("other", new IllegalArgumentException("cannot create"), bulk, answered);
        ClusterState state = ClusterState.builder(clusters.state())
            .metadata(Metadata.builder(clusters.state().metadata()).put(index(PLAIN, false), true))
            .build();
        assertEquals(List.of(NEW), InfinoBulkActionFilter.notApplied(state, null, List.of(NEW, "other", PLAIN), bulk, answered));
    }
}

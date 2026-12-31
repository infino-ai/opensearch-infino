/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.WriteRequest.RefreshPolicy;
import org.opensearch.action.update.UpdateAction;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.action.update.UpdateResponse;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/** An update as its own action, turned into a bulk of one. */
public class InfinoUpdateActionFilterTests extends OpenSearchTestCase {

    private ThreadPool threadPool;
    private ClusterService clusters;
    private TransportService transportBefore;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
        clusters = ClusterServiceUtils.createClusterService(threadPool);
        transportBefore = InfinoServices.transportService();
        InfinoServices.bind(clusters, threadPool, new IndexNameExpressionResolver(threadPool.getThreadContext()));
    }

    @Override
    public void tearDown() throws Exception {
        InfinoServices.bindTransport(transportBefore);
        InfinoServices.bind(null, null, null);
        clusters.close();
        terminate(threadPool);
        super.tearDown();
    }

    /** The bulk sent to the node that writes the index is one that node takes: the update's refresh policy is on the bulk, none on its item. */
    public void testAnUpdateSentToTheWriterNodeCarriesItsRefreshPolicyOnTheBulk() throws Exception {
        IndexMetadata md = IndexMetadata.builder("jobs")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_INDEX_UUID, "jobs-uuid")
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                    .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY)
            )
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        DiscoveryNode other = new DiscoveryNode("other", buildNewFakeTransportAddress(), Version.CURRENT);
        ClusterState now = clusters.state();
        ClusterServiceUtils.setState(
            clusters,
            ClusterState.builder(new ClusterName("test"))
                .nodes(DiscoveryNodes.builder(now.nodes()).add(other))
                .metadata(Metadata.builder().put(md, false))
                .routingTable(
                    RoutingTable.builder()
                        .add(
                            IndexRoutingTable.builder(md.getIndex())
                                .addShard(TestShardRouting.newShardRouting(new ShardId(md.getIndex(), 0), "other", true, ShardRoutingState.STARTED))
                        )
                        .build()
                )
                .build()
        );
        TransportService transport = mock(TransportService.class);
        AtomicReference<BulkRequest> sent = new AtomicReference<>();
        doAnswer(invocation -> {
            sent.set(invocation.getArgument(2));
            return null;
        }).when(transport).sendRequest(any(), any(), any(), any());
        InfinoServices.bindTransport(transport);
        UpdateRequest update = new UpdateRequest("jobs", "1").doc("{\"released\":true}", XContentType.JSON).setRefreshPolicy(RefreshPolicy.IMMEDIATE);
        ActionFilterChain<UpdateRequest, UpdateResponse> chain = (task, action, request, listener) -> fail("went on to the shard");

        new InfinoUpdateActionFilter(() -> clusters, new InfinoTables(), () -> new InfinoWriter(() -> Runnable::run, 10, Long.MAX_VALUE)).filter(
            null,
            UpdateAction.NAME,
            update,
            ActionListener.wrap(r -> {}, e -> { throw new AssertionError(e); }),
            chain
        );

        assertBusy(() -> assertNotNull(sent.get()));
        assertNull(String.valueOf(sent.get().validate()), sent.get().validate());
        assertEquals(RefreshPolicy.IMMEDIATE, sent.get().getRefreshPolicy());
    }
}

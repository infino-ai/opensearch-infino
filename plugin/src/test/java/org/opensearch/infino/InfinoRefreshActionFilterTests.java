/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.action.UnavailableShardsException;
import org.opensearch.action.admin.indices.refresh.RefreshAction;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.broadcast.BroadcastResponse;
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
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.NodeNotConnectedException;
import org.opensearch.transport.TransportResponseHandler;
import org.opensearch.transport.TransportService;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/** A proxy-mode refresh waits for the writes accepted before it, wherever their writer has moved. */
public class InfinoRefreshActionFilterTests extends OpenSearchTestCase {

    private static final String INDEX = "logs";

    private ThreadPool threadPool;
    private ClusterService clusters;
    private IndexNameExpressionResolver resolver;
    private List<Runnable> appends;
    private InfinoWriter writer;
    private TransportService transportBefore;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
        clusters = ClusterServiceUtils.createClusterService(threadPool);
        resolver = new IndexNameExpressionResolver(threadPool.getThreadContext());
        InfinoServices.bind(clusters, threadPool, resolver);
        appends = new ArrayList<>();
        writer = new InfinoWriter(() -> appends::add, 10, Long.MAX_VALUE);
        transportBefore = InfinoServices.transportService();
        InfinoNative.useLib(noRowsBridge());
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.useLib(null);
        InfinoServices.bindTransport(transportBefore);
        InfinoServices.bind(null, null, null);
        clusters.close();
        terminate(threadPool);
        super.tearDown();
    }

    /** A refresh of an index this node writes waits for that table's writes, then goes on to the shards. */
    public void testAnIndexWrittenHereWaitsForItsWrites() throws Exception {
        IndexMetadata md = proxyIndex(INDEX);
        state(md, true, false);
        pendingWrite(md);
        AtomicInteger proceeded = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        apply(new RefreshRequest(INDEX), failure, proceeded, null);

        assertEquals(0, proceeded.get());
        assertNull(failure.get());
        runAppends();
        // This node's view of the table moves first, off the caller's thread.
        assertBusy(() -> assertEquals(1, proceeded.get()));
    }

    /**
     * An index another node writes is refreshed there, marked forwarded, and
     * goes on once that node answers, and once every other node has moved
     * its view of the table to the latest commit.
     */
    public void testAnIndexWrittenElsewhereIsRefreshedOnItsWriterNode() throws Exception {
        IndexMetadata md = proxyIndex(INDEX);
        DiscoveryNode remote = state(md, false, true);
        pendingWrite(md);
        TransportService transport = mock(TransportService.class);
        AtomicReference<DiscoveryNode> sentTo = new AtomicReference<>();
        AtomicReference<String> action = new AtomicReference<>();
        AtomicReference<RefreshRequest> part = new AtomicReference<>();
        AtomicReference<TransportResponseHandler<BroadcastResponse>> handler = new AtomicReference<>();
        doAnswer(invocation -> {
            sentTo.set(invocation.getArgument(0));
            action.set(invocation.getArgument(1));
            part.set(invocation.getArgument(2));
            handler.set(invocation.getArgument(3));
            return null;
        }).when(transport).sendRequest(any(), any(), any(), any());
        List<String> asked = answerViewRefreshes(transport);
        AtomicInteger proceeded = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        apply(new RefreshRequest(INDEX), failure, proceeded, transport);

        assertEquals(remote.getId(), sentTo.get().getId());
        assertEquals(RefreshAction.NAME, action.get());
        assertArrayEquals(new String[] { INDEX }, part.get().indices());
        assertEquals(0, proceeded.get());
        handler.get().handleResponse(null);
        assertEquals("the writer's answer alone leaves this node's own write", 0, proceeded.get());
        assertTrue("no view moves before the writes are in", asked.isEmpty());
        runAppends();
        assertBusy(() -> assertEquals(1, proceeded.get()));
        assertEquals("every other node moves its view of the table", List.of(remote.getId()), asked);
        assertNull(failure.get());
    }

    /**
     * A refresh that already came from another node waits for the writes this
     * node admitted before its writer moved, and goes on to the writer once
     * more.
     */
    public void testAForwardedRefreshWaitsForItsOwnWritesAndGoesOnToTheWriter() {
        IndexMetadata md = proxyIndex(INDEX);
        DiscoveryNode remote = state(md, false, true);
        pendingWrite(md);
        TransportService transport = mock(TransportService.class);
        AtomicReference<DiscoveryNode> sentTo = new AtomicReference<>();
        AtomicReference<RefreshRequest> part = new AtomicReference<>();
        AtomicReference<String> forwardedAgain = new AtomicReference<>();
        AtomicReference<TransportResponseHandler<BroadcastResponse>> handler = new AtomicReference<>();
        doAnswer(invocation -> {
            sentTo.set(invocation.getArgument(0));
            part.set(invocation.getArgument(2));
            forwardedAgain.set(threadPool.getThreadContext().getHeader(InfinoBulkActionFilter.FORWARDED_AGAIN));
            handler.set(invocation.getArgument(3));
            return null;
        }).when(transport).sendRequest(any(), any(), any(), any());
        threadPool.getThreadContext().putHeader(InfinoBulkActionFilter.FORWARDED, "true");
        AtomicInteger proceeded = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        apply(new RefreshRequest(INDEX), failure, proceeded, transport);

        assertEquals(remote.getId(), sentTo.get().getId());
        assertArrayEquals(new String[] { INDEX }, part.get().indices());
        assertEquals("the second forward is marked forwarded again", "true", forwardedAgain.get());
        assertEquals(0, proceeded.get());
        assertNull(failure.get());
        handler.get().handleResponse(null);
        assertEquals("the writer's answer alone leaves this node's own write", 0, proceeded.get());
        runAppends();
        assertEquals("the node the refresh came to moves the views, not this one", 1, proceeded.get());
    }

    /** A refresh forwarded again to the node that writes its index waits for its writes and goes no further. */
    public void testAForwardedAgainRefreshWaitsAtTheWriter() {
        IndexMetadata md = proxyIndex(INDEX);
        state(md, true, false);
        pendingWrite(md);
        TransportService transport = mock(TransportService.class);
        threadPool.getThreadContext().putHeader(InfinoBulkActionFilter.FORWARDED, "true");
        threadPool.getThreadContext().putHeader(InfinoBulkActionFilter.FORWARDED_AGAIN, "true");
        AtomicInteger proceeded = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        apply(new RefreshRequest(INDEX), failure, proceeded, transport);

        assertEquals(0, proceeded.get());
        assertNull(failure.get());
        verifyNoInteractions(transport);
        runAppends();
        assertEquals(1, proceeded.get());
    }

    /** A refresh forwarded again that still finds another writer fails rather than return before that writer's writes. */
    public void testAForwardedAgainRefreshFailsWhenTheWriterMovedAgain() {
        IndexMetadata md = proxyIndex(INDEX);
        state(md, false, true);
        TransportService transport = mock(TransportService.class);
        threadPool.getThreadContext().putHeader(InfinoBulkActionFilter.FORWARDED, "true");
        threadPool.getThreadContext().putHeader(InfinoBulkActionFilter.FORWARDED_AGAIN, "true");
        AtomicInteger proceeded = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        apply(new RefreshRequest(INDEX), failure, proceeded, transport);

        assertEquals(0, proceeded.get());
        assertNotNull(failure.get());
        assertTrue(String.valueOf(failure.get()), failure.get() instanceof UnavailableShardsException);
        verifyNoInteractions(transport);
    }

    /** A refresh whose index went away while it waited fails rather than leave its caller waiting. */
    public void testAProceedFailureFailsTheRefresh() throws Exception {
        IndexMetadata md = proxyIndex(INDEX);
        state(md, true, false);
        pendingWrite(md);
        AtomicInteger proceeded = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();
        IllegalStateException gone = new IllegalStateException("the index was deleted");

        apply(new RefreshRequest(INDEX), failure, proceeded, null, gone);

        assertEquals(0, proceeded.get());
        assertNull(failure.get());
        runAppends();
        assertBusy(() -> assertSame(gone, failure.get()));
        assertEquals(1, proceeded.get());
    }

    /** A refresh sent on to the node writing its index fails when that node cannot be reached. */
    public void testAFailedForwardFailsTheRefresh() {
        IndexMetadata md = proxyIndex(INDEX);
        DiscoveryNode remote = state(md, false, true);
        pendingWrite(md);
        TransportService transport = mock(TransportService.class);
        doAnswer(invocation -> {
            TransportResponseHandler<BroadcastResponse> handler = invocation.getArgument(3);
            handler.handleException(new NodeNotConnectedException(remote, "the node is gone"));
            return null;
        }).when(transport).sendRequest(any(), any(), any(), any());
        AtomicInteger proceeded = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        apply(new RefreshRequest(INDEX), failure, proceeded, transport);

        assertEquals(0, proceeded.get());
        assertNotNull(failure.get());
        assertTrue(String.valueOf(failure.get()), failure.get().getMessage().contains("the node is gone"));
    }

    private void apply(
        RefreshRequest request,
        AtomicReference<Exception> failure,
        AtomicInteger proceeded,
        TransportService transport
    ) {
        apply(request, failure, proceeded, transport, null);
    }

    private void apply(
        RefreshRequest request,
        AtomicReference<Exception> failure,
        AtomicInteger proceeded,
        TransportService transport,
        RuntimeException proceedFailure
    ) {
        InfinoServices.bindTransport(transport);
        InfinoRefreshActionFilter filter = new InfinoRefreshActionFilter(() -> clusters, () -> resolver, () -> writer);
        ActionListener<BroadcastResponse> listener = ActionListener.wrap(response -> {}, failure::set);
        ActionFilterChain<RefreshRequest, BroadcastResponse> chain = (task, action, req, chainListener) -> {
            proceeded.incrementAndGet();
            if (proceedFailure != null) {
                throw proceedFailure;
            }
            chainListener.onResponse(null);
        };
        filter.apply(null, RefreshAction.NAME, request, listener, chain);
    }

    /**
     * Have {@code transport} answer each request to move a node's view of a
     * table ({@link InfinoViewRefresh#ACTION}) at once: the ids of the nodes
     * asked, in order.
     */
    private static List<String> answerViewRefreshes(TransportService transport) {
        List<String> asked = Collections.synchronizedList(new ArrayList<>());
        doAnswer(invocation -> {
            if (InfinoViewRefresh.ACTION.equals(invocation.getArgument(1))) {
                asked.add(((DiscoveryNode) invocation.getArgument(0)).getId());
                TransportResponseHandler<TransportResponse.Empty> handler = invocation.getArgument(4);
                handler.handleResponse(TransportResponse.Empty.INSTANCE);
            }
            return null;
        }).when(transport).sendRequest(any(DiscoveryNode.class), any(), any(), any(), any());
        return asked;
    }

    /** A write accepted before the refresh: its append is held until the test runs it. */
    private void pendingWrite(IndexMetadata md) {
        String table = InfinoTables.tablesOf(md).get(0);
        writer.submit(
            table,
            new InfinoWriter.Waiter(
                new ShardId("i", "_na_", 0),
                "i",
                List.of(),
                new BulkItemResponse[0],
                System.nanoTime(),
                ActionListener.wrap(response -> {}, exception -> {})
            )
        );
        assertFalse("the append was handed to the test", appends.isEmpty());
    }

    private void runAppends() {
        List<Runnable> running = new ArrayList<>(appends);
        appends.clear();
        for (Runnable append : running) {
            append.run();
        }
    }

    /**
     * A cluster of this node and, when {@code remote} is given, another one;
     * the index's primary is on this node or that other one.
     */
    private DiscoveryNode state(IndexMetadata md, boolean local, boolean remote) {
        DiscoveryNode here = clusters.localNode();
        DiscoveryNode there = new DiscoveryNode("remote", buildNewFakeTransportAddress(), Version.CURRENT);
        DiscoveryNodes.Builder nodes = DiscoveryNodes.builder().add(here).localNodeId(here.getId()).clusterManagerNodeId(here.getId());
        if (remote) {
            nodes.add(there);
        }
        ShardId shard = new ShardId(md.getIndex(), 0);
        String primary = local ? here.getId() : there.getId();
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .nodes(nodes)
            .metadata(Metadata.builder().put(md, false))
            .routingTable(
                RoutingTable.builder()
                    .add(
                        IndexRoutingTable.builder(md.getIndex())
                            .addShard(TestShardRouting.newShardRouting(shard, primary, true, ShardRoutingState.STARTED))
                    )
                    .build()
            )
            .build();
        ClusterServiceUtils.setState(clusters, state);
        return there;
    }

    private static IndexMetadata proxyIndex(String name) {
        return IndexMetadata.builder(name)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid")
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                    .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY)
            )
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
    }

    /** A bridge that opens, reads no rows and answers nothing else, for appends with no rows to write. */
    private static InfinoLib noRowsBridge() {
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> {
            if ("infino_open_with".equals(method.getName())) {
                return new Memory(1);
            }
            return method.getReturnType() == Pointer.class ? cString("[]") : null;
        });
    }

    private static Pointer cString(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Memory m = new Memory(bytes.length + 1);
        m.write(0, bytes, 0, bytes.length);
        m.setByte(bytes.length, (byte) 0);
        return m;
    }
}
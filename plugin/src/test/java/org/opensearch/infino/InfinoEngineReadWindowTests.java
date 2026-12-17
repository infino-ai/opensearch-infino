/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.lucene.index.NoMergePolicy;
import org.opensearch.Version;
import org.opensearch.action.get.GetAction;
import org.opensearch.action.get.GetRequest;
import org.opensearch.action.get.GetResponse;
import org.opensearch.action.support.PlainActionFuture;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineTestCase;
import org.opensearch.index.mapper.ParsedDocument;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;
import org.opensearch.test.ClusterServiceUtils;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * A shard-mode engine on a fake of the hosted service whose reads trail
 * each commit by the read window, as the service's may: what the engine's
 * commits keep in memory for the window, how a realtime read finds a write
 * there, and how what is kept is bounded and dropped.
 */
public class InfinoEngineReadWindowTests extends EngineTestCase {

    /** The read window of the fake service, and of the engine. */
    private static final long WINDOW = TimeUnit.MILLISECONDS.toNanos(500);
    /** How long a test waits for the scheduled drop of what was kept, past the window. */
    private static final long DROPPED_WITHIN_SECONDS = 5;

    private LaggingService service;
    private Store infinoStore;
    private InfinoEngine infino;
    private String table;

    @Override
    protected Settings indexSettings() {
        return Settings.builder()
            .put(super.indexSettings())
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_SHARD)
            .build();
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        // The test framework's random term may not fit the epoch the engine takes its table over at.
        primaryTerm.set(InfinoEngineFenceTests.FIRST_TERM);
        InfinoNative.readWindow(TimeValue.timeValueNanos(WINDOW));
        service = new LaggingService(InfinoNative.lib(), WINDOW);
        InfinoNative.useLib(service.lib());
        InfinoNative.configure(new InfinoNative.Target("memory://", null, true, "a fake of the hosted service"));
        InfinoEngine.copyOf(shardId, TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED));
        infinoStore = createStore();
        Path translog = createTempDir();
        infinoStore.createEmpty(defaultSettings.getIndexVersionCreated().luceneVersion);
        String translogUuid = Translog.createEmptyTranslog(translog, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        infinoStore.associateIndexWithNewTranslog(translogUuid);
        // Not the shard's replication tracker: a commit takes what this copy has synced.
        EngineConfig config = config(defaultSettings, infinoStore, translog, NoMergePolicy.INSTANCE, null, null, () -> Long.MAX_VALUE);
        infino = new InfinoEngine(config);
        infino.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, infino), infino.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
        table = InfinoPlugin.tables().ensure(defaultSettings.getIndexMetadata(), shardId.id());
        // The copy took over the shard just now: let the takeover's own wait pass first.
        TimeUnit.NANOSECONDS.sleep(WINDOW);
    }

    @Override
    public void tearDown() throws Exception {
        try {
            if (infino != null) {
                infino.close();
            }
            if (infinoStore != null) {
                infinoStore.close();
            }
        } finally {
            InfinoEngine.forgetCopy(shardId);
            InfinoEngine.maxRecentBytes(-1);
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
            super.tearDown();
        }
    }

    /** Index {@code id} with source {@code {"n": n}} as the primary, and commit it as a write's sync does, with no refresh. */
    private void writeAndSync(String id, int n) throws Exception {
        ParsedDocument doc = testParsedDocument(id, null, testDocumentWithTextField(), new BytesArray("{\"n\":" + n + "}"), null);
        infino.index(indexForDoc(doc));
        infino.commitBeforeSync();
    }

    /** {@code id}'s document as a realtime get reads it now. */
    private InfinoNative.Doc read(String id) {
        return InfinoEngine.currentDocs(table, List.of(id), System.nanoTime()).get(id);
    }

    /**
     * A realtime read inside the read window of a commit finds that commit's
     * write, with its sequence number, though the service still answers from
     * before it: a new document, and then a replaced one.
     */
    public void testARealtimeReadInsideTheWindowFindsTheCommittedWrite() throws Exception {
        writeAndSync("1", 1);
        assertTrue("the service answers from before the commit", service.lagging(table));
        InfinoNative.Doc created = read("1");
        assertNotNull("a document created inside the window is found", created);
        assertTrue(created.source(), created.source().contains("\"n\":1"));
        assertEquals(0, created.seq());

        TimeUnit.NANOSECONDS.sleep(WINDOW);
        assertTrue("past the window the service has it", read("1").source().contains("\"n\":1"));

        writeAndSync("1", 2);
        assertTrue(service.lagging(table));
        InfinoNative.Doc replaced = read("1");
        assertTrue("the replacing write, not the row from before it: " + replaced.source(), replaced.source().contains("\"n\":2"));
        assertEquals(1, replaced.seq());
    }

    /**
     * What a commit keeps for the read window is dropped once the window has
     * passed, though nothing reads or writes the shard again: an index that
     * is loaded and then only searched does not hold its last writes.
     */
    public void testWhatIsKeptIsDroppedWithoutAnotherReadOrWrite() throws Exception {
        writeAndSync("1", 1);
        assertTrue("the commit is kept for the window", infino.keptForReadWindow() > 0);
        assertBusy(() -> assertEquals(0, infino.keptForReadWindow()), DROPPED_WITHIN_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * A commit that would take what is kept past its bound is not kept: the
     * commit waits out the window instead, so a read right after it finds
     * the write in the table.
     */
    public void testACommitPastTheBoundWaitsOutTheWindowInstead() throws Exception {
        InfinoEngine.maxRecentBytes(1);
        long start = System.nanoTime();
        writeAndSync("1", 1);
        assertTrue("the commit waited out the window", System.nanoTime() - start >= WINDOW);
        assertEquals("nothing is kept", 0, infino.keptForReadWindow());
        assertFalse("the service has it", service.lagging(table));
        assertTrue(read("1").source().contains("\"n\":1"));
    }

    /**
     * A get that reaches the table just after this node's copy took the
     * shard over, inside the window of a commit another node may have made,
     * is stopped and run again once that window has passed, holding no
     * thread meanwhile, and then answered with the latest write.
     */
    public void testAGetJustAfterATakeoverWaitsOutTheWindowAndIsAnswered() throws Exception {
        writeAndSync("1", 1);
        TimeUnit.NANOSECONDS.sleep(WINDOW); // the commit is in the table, and no longer kept in memory
        DiscoveryNode local = new DiscoveryNode("node", buildNewFakeTransportAddress(), Version.CURRENT);
        IndexMetadata md = defaultSettings.getIndexMetadata();
        ClusterState state = ClusterState.builder(new ClusterName("test"))
            .nodes(DiscoveryNodes.builder().add(local).localNodeId("node").clusterManagerNodeId("node"))
            .metadata(Metadata.builder().put(md, false))
            .routingTable(
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(md.getIndex()).addShard(TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED)))
                    .build()
            )
            .build();
        ClusterService clusters = ClusterServiceUtils.createClusterService(threadPool, local);
        ClusterServiceUtils.setState(clusters, state);
        InfinoServices.bind(clusters, threadPool);
        try {
            long start = System.nanoTime();
            // A promotion: this node holds the primary now as another copy.
            InfinoEngine.copyOf(shardId, TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED));
            InfinoGetActionFilter filter = new InfinoGetActionFilter(
                () -> clusters,
                () -> new IndexNameExpressionResolver(threadPool.getThreadContext()),
                InfinoPlugin.tables()
            );
            PlainActionFuture<GetResponse> answer = new PlainActionFuture<>();
            filter.apply(null, GetAction.NAME, new GetRequest(md.getIndex().getName(), "1"), answer, (task, action, request, listener) -> {
                throw new AssertionError("the get went on to the shard");
            });
            GetResponse got = answer.get(DROPPED_WITHIN_SECONDS, TimeUnit.SECONDS);
            assertTrue("the get waited out the takeover's window", System.nanoTime() - start >= WINDOW);
            assertTrue(got.isExists());
            assertEquals(0, got.getSeqNo());
            assertTrue(got.getSourceAsString(), got.getSourceAsString().contains("\"n\":1"));
        } finally {
            InfinoServices.bind(null, null);
            clusters.close();
        }
    }

    /**
     * While the memory budget has no room and commits pause, a refresh asked
     * for tries the commit once, and a scheduled one makes no call: a search
     * after {@code refresh=true} finds the writes once the table takes them.
     * The hosted service's rate pause holds for both.
     */
    public void testARefreshAskedForTriesOnceWhileCommitsPause() throws Exception {
        service.noRoom = true;
        writeAndSync("1", 1);
        int paused = service.appends.get();
        assertTrue("the sync tried the commit", paused > 0);
        infino.maybeRefresh("schedule");
        assertEquals("a scheduled refresh keeps to the pause", paused, service.appends.get());
        service.noRoom = false;
        infino.refresh("api");
        assertEquals("the refresh asked for tried once", paused + 1, service.appends.get());
        TimeUnit.NANOSECONDS.sleep(WINDOW);
        assertTrue(read("1").source().contains("\"n\":1"));

        service.rateLimited = true;
        writeAndSync("2", 2);
        int limited = service.appends.get();
        infino.refresh("api");
        assertEquals("a refresh asked for keeps to the rate pause", limited, service.appends.get());
    }

    /**
     * A fake of the hosted service over the node's own bridge: each read by
     * id of a table within {@code window} of a write to it answers as the
     * table was before that write (the last answer read before it, or
     * nothing), as the service may answer from a snapshot taken before a
     * commit.
     */
    static final class LaggingService implements InvocationHandler {
        private final InfinoLib real;
        private final long window;
        /** When each table was last written, by name. */
        private final Map<String, Long> wroteAt = new ConcurrentHashMap<>();
        /** The last answer each read gave before the latest write, by call, table and ids. */
        private final Map<String, String> before = new ConcurrentHashMap<>();
        /** Whether appends are refused whole for the memory budget, or for the request rate, and how many were made. */
        volatile boolean noRoom;
        volatile boolean rateLimited;
        final java.util.concurrent.atomic.AtomicInteger appends = new java.util.concurrent.atomic.AtomicInteger();

        LaggingService(InfinoLib real, long window) {
            this.real = real;
            this.window = window;
        }

        InfinoLib lib() {
            return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, this);
        }

        /** Whether a read of {@code table} now answers from before its latest write. */
        boolean lagging(String table) {
            Long at = wroteAt.get(table);
            return at != null && System.nanoTime() - at < window;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            switch (method.getName()) {
                case "infino_free_string":
                    if (args[0] instanceof Memory) {
                        return null; // an answer of this fake's own
                    }
                    break;
                case "infino_append_prepared", "infino_index_batch", "infino_index_batch_buf", "infino_delete_osids": {
                    if (method.getName().equals("infino_append_prepared")) {
                        appends.incrementAndGet();
                        if (noRoom) {
                            return cString("{\"error\":\"over budget\",\"status\":429,\"over_budget\":true}");
                        }
                        if (rateLimited) {
                            return cString("{\"error\":\"too many requests\",\"status\":429}");
                        }
                    }
                    Object answer = call(method, args);
                    wroteAt.put((String) args[1], System.nanoTime());
                    return answer;
                }
                case "infino_get_docs", "infino_get_docs_latest": {
                    String table = (String) args[1];
                    String key = method.getName() + "/" + table + "/" + Arrays.toString((String[]) args[2]);
                    if (lagging(table)) {
                        return cString(before.getOrDefault(key, "{\"docs\":{}}"));
                    }
                    Pointer p = (Pointer) call(method, args);
                    if (p == null) {
                        return null;
                    }
                    String answer = p.getString(0, StandardCharsets.UTF_8.name());
                    real.infino_free_string(p);
                    if (answer.startsWith("{\"error\"") == false) {
                        before.put(key, answer);
                    }
                    return cString(answer);
                }
                default:
                    break;
            }
            return call(method, args);
        }

        private Object call(Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        private static Pointer cString(String s) {
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            Memory m = new Memory(bytes.length + 1);
            m.write(0, bytes, 0, bytes.length);
            m.setByte(bytes.length, (byte) 0);
            return m;
        }
    }
}

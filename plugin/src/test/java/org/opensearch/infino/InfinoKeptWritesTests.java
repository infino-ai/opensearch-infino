/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.opensearch.Version;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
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
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Index state management's own writes while the account is full
 * ({@link InfinoKeptWrites}): kept in memory, read back by id, checked by
 * their sequence numbers, and written to the table once it takes rows, over
 * tables of the real bridge whose appends a full account refuses.
 */
public class InfinoKeptWritesTests extends OpenSearchTestCase {

    /** What the bridge says of an append a full account refuses. */
    private static final String REASON = InfinoNative.ACCOUNT_FULL + ": server returned 403: account row limit reached: 10 of 10 rows stored";
    private static final String CONFIG_MAPPING = "\"managed_index\":{\"type\":\"object\",\"enabled\":false},"
        + "\"managed_index_metadata\":{\"type\":\"object\",\"enabled\":false},\"policy\":{\"type\":\"object\",\"enabled\":false}";
    private static final String LOCK_MAPPING = "\"lock_time\":{\"type\":\"long\"},\"released\":{\"type\":\"boolean\"}";
    private static final String PROGRESS = "u1#metadata";

    /** How many appends go through before the account is full; negative for no limit. */
    private volatile int room = -1;
    private volatile int refusals;
    private int preparedRows;
    private ThreadPool threadPool;
    private ClusterService clusters;
    private InfinoWriter writer;
    private IndexMetadata config;
    private IndexMetadata lock;
    private String configTable;
    private String lockTable;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoNative.useLib(limited(InfinoNative.lib()));
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        threadPool = new TestThreadPool(getTestName());
        config = index(InfinoKeptWrites.CONFIG_INDEX, CONFIG_MAPPING);
        lock = index(InfinoKeptWrites.LOCK_INDEX, LOCK_MAPPING);
        clusters = ClusterServiceUtils.createClusterService(threadPool, node("node"));
        primariesOn("node");
        InfinoServices.bind(clusters, threadPool);
        writer = new InfinoWriter(() -> Runnable::run, 100, 1 << 20);
        InfinoServices.bindWriter(writer);
        InfinoTables tables = new InfinoTables();
        configTable = tables.ensure(config);
        lockTable = tables.ensure(lock);
    }

    @Override
    public void tearDown() throws Exception {
        InfinoServices.bind(null, null);
        InfinoServices.bindWriter(null);
        clusters.close();
        terminate(threadPool);
        InfinoNative.configure(InfinoNative.Target.node());
        InfinoNative.useLib(null);
        super.tearDown();
    }

    private static DiscoveryNode node(String id) {
        return new DiscoveryNode(id, buildNewFakeTransportAddress(), Version.CURRENT);
    }

    /** Both indices' primaries start on {@code node}, each as a new copy. */
    private void primariesOn(String node) {
        RoutingTable.Builder routing = RoutingTable.builder();
        for (IndexMetadata md : List.of(config, lock)) {
            ShardId shard = new ShardId(md.getIndex(), 0);
            routing.add(IndexRoutingTable.builder(md.getIndex()).addShard(TestShardRouting.newShardRouting(shard, node, true, ShardRoutingState.STARTED)));
        }
        ClusterServiceUtils.setState(
            clusters,
            ClusterState.builder(new ClusterName("test"))
                .version(clusters.state().version() + 1)
                .nodes(DiscoveryNodes.builder().add(node("node")).add(node("other")).localNodeId("node").clusterManagerNodeId("node"))
                .metadata(Metadata.builder().put(config, false).put(lock, false))
                .routingTable(routing.build())
                .build()
        );
    }

    private static IndexMetadata index(String name, String fields) throws Exception {
        return IndexMetadata.builder(name)
            .settings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put(IndexMetadata.SETTING_INDEX_UUID, name + "-uuid")
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                    .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY)
            )
            .creationDate(1)
            .putMapping("{\"_doc\":{\"properties\":{" + fields + "}}}")
            .build();
    }

    /** The library, refusing appends as the bridge reports them once {@link #room} is used up. */
    private InfinoLib limited(InfinoLib real) {
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> {
            switch (method.getName()) {
                case "infino_free_string":
                    if (args[0] instanceof Memory) {
                        return null; // an answer of this stand-in's own
                    }
                    break;
                case "infino_prepare_batch":
                    preparedRows = (int) args[args.length - 1];
                    break;
                case "infino_append_prepared":
                    if (room == 0) {
                        refusals++;
                        for (Pointer p : (Pointer[]) args[2]) {
                            real.infino_free_prepared(p);
                        }
                        StringJoiner failed = new StringJoiner(",", "{\"ok\":0,\"failed\":[", "]}");
                        for (int i = 0; i < preparedRows; i++) {
                            failed.add("{\"b\":0,\"i\":" + i + ",\"reason\":\"" + REASON + "\",\"permanent\":false,\"status\":429}");
                        }
                        byte[] bytes = failed.toString().getBytes(StandardCharsets.UTF_8);
                        Memory m = new Memory(bytes.length + 1);
                        m.write(0, bytes, 0, bytes.length);
                        m.setByte(bytes.length, (byte) 0);
                        return m;
                    }
                    room--;
                    break;
                default:
                    break;
            }
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    private BulkItemResponse send(IndexMetadata md, DocWriteRequest<?> request, InfinoWriter.Write write) {
        AtomicReference<BulkResponse> answered = new AtomicReference<>();
        writer.submit(
            md == config ? configTable : lockTable,
            new InfinoWriter.Waiter(
                new ShardId(md.getIndex(), 0),
                md.getIndex().getName(),
                List.of(new InfinoWriter.Outcome(0, request, write, null)),
                new BulkItemResponse[1],
                System.nanoTime(),
                ActionListener.wrap(answered::set, e -> { throw new AssertionError("the bulk failed whole", e); })
            )
        );
        return answered.get().getItems()[0];
    }

    /** Index {@code source} as {@code id}, over the write numbered {@code ifSeqNo} when it is not negative. */
    private BulkItemResponse index(IndexMetadata md, String id, String source, long ifSeqNo) {
        IndexRequest request = new IndexRequest(md.getIndex().getName()).id(id).source(source, XContentType.JSON);
        if (ifSeqNo >= 0) {
            request.setIfSeqNo(ifSeqNo).setIfPrimaryTerm(InfinoDocumentVersion.PRIMARY_TERM);
        }
        return send(md, request, new InfinoWriter.Write(id, source, true));
    }

    private BulkItemResponse create(IndexMetadata md, String id, String source) {
        return send(md, new IndexRequest(md.getIndex().getName()).id(id).source(source, XContentType.JSON).create(true), new InfinoWriter.Write(id, source, true, true));
    }

    private BulkItemResponse update(IndexMetadata md, String id, String partial, long ifSeqNo) {
        UpdateRequest request = new UpdateRequest(md.getIndex().getName(), id).doc(partial, XContentType.JSON)
            .setIfSeqNo(ifSeqNo)
            .setIfPrimaryTerm(InfinoDocumentVersion.PRIMARY_TERM);
        return send(md, request, InfinoWriter.Write.update(request));
    }

    private BulkItemResponse delete(IndexMetadata md, String id) {
        return send(md, new DeleteRequest(md.getIndex().getName(), id), new InfinoWriter.Write(id, null, true));
    }

    /** The document a get answers, null for none. */
    private InfinoNative.Doc get(IndexMetadata md, String id) {
        return InfinoGetActionFilter.docOf(md, md == config ? configTable : lockTable, id, true);
    }

    /** The document the table itself holds, null for none. */
    private InfinoNative.Doc inTable(IndexMetadata md, String id) {
        return InfinoNative.docsOf(md == config ? configTable : lockTable, List.of(id), true).get(id);
    }

    private static long seq(BulkItemResponse taken) {
        assertFalse(taken.getFailureMessage(), taken.isFailed());
        return taken.getResponse().getSeqNo();
    }

    private static void assertStatus(RestStatus status, BulkItemResponse refused) {
        assertTrue("taken: " + refused.getId(), refused.isFailed());
        assertEquals(refused.getFailureMessage(), status, refused.getFailure().getStatus());
    }

    private static String progress(String step) {
        return "{\"managed_index_metadata\":{\"step\":\"" + step + "\"}}";
    }

    private static String job(String enabled, String changePolicy) {
        return "{\"managed_index\":{\"index\":\"a\",\"enabled\":" + enabled + ",\"change_policy\":" + changePolicy + "}}";
    }

    private static final String POLICY = "{\"policy\":{\"description\":\"a\"}}";

    /** Have what is kept for the config index sent to the table: a policy is never kept, so the kept rows are sent before it is judged. */
    private void writeBack() {
        index(config, "p-probe", POLICY, -1);
    }

    /** A lock is taken, released and taken again on a full account, each over the last by its sequence number, and a stale one conflicts. */
    public void testALockIsTakenAndReleasedOnAFullAccount() {
        room = 0;
        BulkItemResponse taken = create(lock, "l", "{\"lock_time\":1,\"released\":false}");
        assertEquals(RestStatus.CREATED, taken.status());
        assertStatus(RestStatus.CONFLICT, create(lock, "l", "{\"lock_time\":2,\"released\":false}"));
        long released = seq(update(lock, "l", "{\"released\":true}", seq(taken)));
        assertStatus(RestStatus.CONFLICT, update(lock, "l", "{\"released\":true}", seq(taken)));
        assertEquals("{\"lock_time\":1,\"released\":true}", get(lock, "l").source());
        assertEquals(released, get(lock, "l").seq());
        assertEquals(2, get(lock, "l").version());
        assertNull("the table got nothing", inTable(lock, "l"));
        assertEquals("the service is not asked for each write", 1, refusals);
    }

    /** The progress of a managed index goes on from the table's own row, and is written back once with the numbers it was answered with. */
    public void testProgressGoesOnAndIsWrittenBackOnceThereIsSpace() {
        long before = seq(index(config, PROGRESS, progress("one"), -1));
        room = 0;
        long two = seq(index(config, PROGRESS, progress("two"), before));
        long three = seq(index(config, PROGRESS, progress("three"), two));
        assertStatus(RestStatus.CONFLICT, index(config, PROGRESS, progress("late"), before));
        assertEquals(progress("one"), inTable(config, PROGRESS).source());
        assertEquals(progress("three"), get(config, PROGRESS).source());
        writeBack();
        assertEquals("still full: still kept", progress("three"), get(config, PROGRESS).source());

        room = -1;
        writeBack();
        InfinoNative.Doc landed = inTable(config, PROGRESS);
        assertEquals(progress("three"), landed.source());
        assertEquals(three, landed.seq());
        assertEquals(3, landed.version());
        long four = seq(index(config, PROGRESS, progress("four"), three));
        assertTrue(four > three);
        assertEquals("written to the table again", progress("four"), inTable(config, PROGRESS).source());
    }

    /** What a person asks for is refused with 429 on a full account, before and after something is kept, and taken once there is space. */
    public void testWhatAPersonAsksForIsStillRefused() {
        seq(index(config, "u1", job("true", "null"), -1));
        seq(index(config, "p", POLICY, -1));
        room = 0;
        for (int i = 0; i < 2; i++) {
            assertStatus(RestStatus.TOO_MANY_REQUESTS, index(config, "p", "{\"policy\":{\"description\":\"b\"}}", -1));
            BulkItemResponse refused = index(config, "p2", POLICY, -1);
            assertStatus(RestStatus.TOO_MANY_REQUESTS, refused);
            assertFalse(
                "index state management sends a rejected execution again for ever",
                refused.getFailure().getCause() instanceof OpenSearchRejectedExecutionException
            );
            assertStatus(RestStatus.TOO_MANY_REQUESTS, create(config, "u2", job("true", "null")));
            assertStatus(RestStatus.TOO_MANY_REQUESTS, index(config, "u1", job("true", "{\"policy_id\":\"q\"}"), -1));
            seq(index(config, PROGRESS, progress("step" + i), -1));
        }
        assertEquals(POLICY, get(config, "p").source());
        seq(index(config, "u1", job("false", "null"), -1));
        assertEquals("a job's own change is kept", job("false", "null"), get(config, "u1").source());
        room = -1;
        seq(index(config, "p2", POLICY, -1));
        assertEquals(POLICY, inTable(config, "p2").source());
        assertEquals("and what was kept went before it", progress("step1"), inTable(config, PROGRESS).source());
    }

    /** A delete goes to the table on a full account, and what was kept of the document does not come back. */
    public void testADeleteOfAKeptDocumentIsFinal() {
        seq(index(config, PROGRESS, progress("one"), -1));
        room = 0;
        seq(index(config, PROGRESS, progress("two"), -1));
        seq(create(config, "u2#metadata", progress("new")));
        seq(delete(config, PROGRESS));
        seq(delete(config, "u2#metadata"));
        assertNull(inTable(config, PROGRESS));
        assertNull(get(config, PROGRESS));
        room = -1;
        writeBack();
        assertNull(get(config, PROGRESS));
        assertNull(get(config, "u2#metadata"));
    }

    /** A write back the account refuses partway leaves the rest kept, and every document reads as it was last written throughout. */
    public void testAWriteBackRefusedHalfwayLosesNothing() {
        int docs = InfinoKeptWrites.WRITE_BACK_ROWS + 20;
        room = 0;
        for (int i = 0; i < docs; i++) {
            seq(index(config, "u" + i + "#metadata", progress("s" + i), -1));
        }
        room = 1;
        writeBack();
        int landed = 0;
        for (int i = 0; i < docs; i++) {
            landed += inTable(config, "u" + i + "#metadata") == null ? 0 : 1;
            assertEquals(progress("s" + i), get(config, "u" + i + "#metadata").source());
        }
        assertEquals(InfinoKeptWrites.WRITE_BACK_ROWS, landed);
        room = -1;
        writeBack();
        for (int i = 0; i < docs; i++) {
            assertEquals(progress("s" + i), inTable(config, "u" + i + "#metadata").source());
        }
    }

    /** A document another writer wrote since is left as it is. */
    public void testAWriteBackLeavesANewerRowAlone() {
        seq(index(config, PROGRESS, progress("one"), -1));
        room = 0;
        seq(index(config, PROGRESS, progress("mine"), -1));
        room = -1;
        Pointer other = InfinoNative.prepare(configTable, List.of(PROGRESS), List.of(progress("theirs")));
        InfinoNative.appendPrepared(configTable, List.of(other), List.of(PROGRESS), new long[] { 50 }, new long[] { 9 });
        writeBack();
        assertEquals(progress("theirs"), inTable(config, PROGRESS).source());
        assertEquals(progress("theirs"), get(config, PROGRESS).source());
    }

    /** Once another copy writes the table, or this node starts again as one, what was kept is gone: a read and the next write go on from the table. */
    public void testWhatIsKeptEndsWithTheCopyThatWrites() {
        long before = seq(index(config, PROGRESS, progress("one"), -1));
        room = 0;
        long kept = seq(index(config, PROGRESS, progress("two"), before));
        primariesOn("other");
        assertEquals("a node that no longer writes the table does not answer from memory", progress("one"), get(config, PROGRESS).source());
        primariesOn("node");
        assertEquals("nor does a later copy on the same node", progress("one"), get(config, PROGRESS).source());
        assertStatus(RestStatus.CONFLICT, index(config, PROGRESS, progress("three"), kept));
        seq(index(config, PROGRESS, progress("three"), before));
        assertEquals(progress("three"), get(config, PROGRESS).source());
    }

    /** Past the bound a new document is refused with 429; one already kept is still written over. */
    public void testMemoryIsBounded() {
        InfinoKeptWrites keeping = new InfinoKeptWrites("t");
        InfinoKeptWrites.Row row = new InfinoKeptWrites.Row("{}", "{}", List.of(), 1, 1, null);
        for (int i = 0; i < InfinoKeptWrites.MAX_ROWS; i++) {
            assertTrue(keeping.keep("d" + i, row, "a", "u"));
        }
        assertFalse(keeping.keep("one more", row, "a", "u"));
        assertTrue(keeping.keep("d0", row, "a", "u"));
        keeping.remove(List.of("d1"));
        assertTrue(keeping.keep("one more", row, "a", "u"));
        InfinoKeptWrites large = new InfinoKeptWrites("t");
        String half = "x".repeat((int) (InfinoKeptWrites.MAX_CHARS / 2));
        assertTrue(large.keep("a", new InfinoKeptWrites.Row(half, half, List.of(), 1, 1, null), "a", "u"));
        assertTrue(large.keep("b", new InfinoKeptWrites.Row(half, half, List.of(), 1, 1, null), "a", "u"));
        assertFalse(large.keep("c", row, "a", "u"));
        assertEquals(Map.of(), large.docs(List.of("c")));
    }

    /** An index of a person's is never kept, whatever its documents look like. */
    public void testOnlyIndexStateManagementsIndicesAreKept() {
        assertFalse(InfinoKeptWrites.keepsFor("logs"));
        assertFalse(InfinoKeptWrites.keeps("logs", PROGRESS, progress("one"), true));
        assertFalse(InfinoKeptWrites.keepsFor(".opendistro-ism-managed-index-history-2026.12.31-1"));
    }
}

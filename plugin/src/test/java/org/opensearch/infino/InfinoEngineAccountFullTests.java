/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.lucene.index.NoMergePolicy;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.ExceptionsHelper;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineTestCase;
import org.opensearch.index.mapper.ParsedDocument;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A shard-mode engine whose hosted account is full: the service refuses each
 * call that adds rows and takes deletes and reads. The writes of the commit
 * that finds out are acknowledged and kept, later ones are refused with a
 * 429, and once there is space the ones kept land with nothing asking.
 */
public class InfinoEngineAccountFullTests extends EngineTestCase {

    /** The bridge's reason for a write to a full account. */
    private static final String REASON = InfinoNative.ACCOUNT_FULL
        + ": backend: append: server returned 403: the key was refused for this call: account row limit reached: 10 of 10 rows stored";
    /** How long a test waits for a retry: past the first few pauses. */
    private static final long LANDS_WITHIN_SECONDS = 20;

    /** Whether the account is full. */
    private volatile boolean full;
    /** The appends, and the declares, refused because it is. */
    private final AtomicInteger refusedAppends = new AtomicInteger();
    private final AtomicInteger refusedDeclares = new AtomicInteger();
    /** The rows of the last batch prepared: each append here carries it. */
    private volatile int preparedRows;

    private Store store;
    private Path translog;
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
        InfinoNative.useLib(limitedLib(InfinoNative.lib()));
        // On disk: a replay replaces the rows a commit wrote before, which takes durable storage.
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        InfinoEngine.copyOf(shardId, TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED));
        store = createStore();
        translog = createTempDir();
        store.createEmpty(defaultSettings.getIndexVersionCreated().luceneVersion);
        String translogUuid = Translog.createEmptyTranslog(translog, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        store.associateIndexWithNewTranslog(translogUuid);
        infino = open();
        table = InfinoPlugin.tables().ensure(defaultSettings.getIndexMetadata(), shardId.id());
    }

    @Override
    public void tearDown() throws Exception {
        try {
            if (infino != null) {
                infino.close();
            }
            if (store != null) {
                store.close();
            }
        } finally {
            InfinoEngine.forgetCopy(shardId);
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
            super.tearDown();
        }
    }

    /** The library, refusing appends and declares as the bridge reports them while the account is {@link #full}. */
    private InfinoLib limitedLib(InfinoLib real) {
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> {
            switch (method.getName()) {
                case "infino_free_string":
                    if (args[0] instanceof Memory) {
                        return null; // an answer of this stand-in's own
                    }
                    break;
                case "infino_prepare_batch_meta":
                    preparedRows = (int) args[args.length - 1];
                    break;
                case "infino_append_prepared":
                    if (full) {
                        refusedAppends.incrementAndGet();
                        for (Pointer p : (Pointer[]) args[2]) {
                            real.infino_free_prepared(p);
                        }
                        StringJoiner failed = new StringJoiner(",", "{\"ok\":0,\"failed\":[", "]}");
                        for (int i = 0; i < preparedRows; i++) {
                            failed.add("{\"b\":0,\"i\":" + i + ",\"reason\":\"" + REASON + "\",\"permanent\":false,\"status\":429}");
                        }
                        return cString(failed.toString());
                    }
                    break;
                case "infino_ensure_table":
                    if (full) {
                        refusedDeclares.incrementAndGet();
                        return cString("{\"error\":\"" + REASON + "\",\"status\":429}");
                    }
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

    private static Pointer cString(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Memory m = new Memory(bytes.length + 1);
        m.write(0, bytes, 0, bytes.length);
        m.setByte(bytes.length, (byte) 0);
        return m;
    }

    /** An engine on the shard's store and translog, its translog replayed. */
    private InfinoEngine open() throws Exception {
        // Not the shard's replication tracker: a commit takes what this copy has synced.
        EngineConfig config = config(defaultSettings, store, translog, NoMergePolicy.INSTANCE, null, null, () -> Long.MAX_VALUE);
        InfinoEngine engine = new InfinoEngine(config);
        engine.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, engine), engine.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
        return engine;
    }

    /** Index {@code id} as the primary and sync it, as a write is acknowledged. */
    private Engine.IndexResult write(String id) throws Exception {
        ParsedDocument doc = testParsedDocument(id, null, testDocumentWithTextField(), new BytesArray("{\"n\":1}"), null);
        Engine.IndexResult result = infino.index(indexForDoc(doc));
        infino.commitBeforeSync();
        return result;
    }

    private Set<String> inTable(String... ids) {
        return InfinoNative.existingOsidsLatest(table, List.of(ids));
    }

    private static void assertRefused(Engine.IndexResult result) {
        assertEquals(Engine.Result.Type.FAILURE, result.getResultType());
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(result.getFailure()));
        assertTrue(result.getFailure().getMessage(), result.getFailure().getMessage().contains("account row limit reached"));
        assertEquals("nothing of it was applied", SequenceNumbers.UNASSIGNED_SEQ_NO, result.getSeqNo());
    }

    /**
     * The writes that find the account full are acknowledged and kept; every
     * later one is refused, calling nothing, until those have landed, which
     * they do on their own once there is space. A delete is taken meanwhile
     * and lands though the writes beside it do not.
     */
    public void testAFullAccountRefusesNewWritesAndTheOnesKeptLandOnTheirOwn() throws Exception {
        assertEquals(Engine.Result.Type.SUCCESS, write("before").getResultType());
        assertEquals(Set.of("before"), inTable("before"));

        full = true;
        assertEquals("the write that finds out is acknowledged", Engine.Result.Type.SUCCESS, write("kept").getResultType());
        assertEquals(1, refusedAppends.get());
        long applied = infino.getProcessedLocalCheckpoint();
        for (int i = 0; i < 50; i++) {
            Engine.IndexResult refused = write("later" + i);
            assertRefused(refused);
            assertTrue(refused.getFailure() instanceof OpenSearchRejectedExecutionException);
        }
        assertEquals("no refused write reached the shard", applied, infino.getProcessedLocalCheckpoint());

        Engine.DeleteResult deleted = infino.delete(new Engine.Delete("before", newUid("before"), primaryTerm.get()));
        assertEquals(Engine.Result.Type.SUCCESS, deleted.getResultType());
        infino.commitBeforeSync();
        infino.refresh("test");
        assertTrue("a reader holds a write the table does not", ahead());
        assertBusy(() -> assertTrue("the delete lands", inTable("before").isEmpty()), LANDS_WITHIN_SECONDS, TimeUnit.SECONDS);
        assertRefused(write("later"));
        assertTrue("tried again after pauses, not for each write: " + refusedAppends.get(), refusedAppends.get() < 10);
        assertNotNull("a get by id finds the write kept", InfinoEngine.pending(table, "kept"));

        full = false;
        assertBusy(() -> assertEquals(Set.of("kept"), inTable("kept")), LANDS_WITHIN_SECONDS, TimeUnit.SECONDS);
        assertBusy(() -> assertFalse("the reader is no longer ahead", ahead()));
        assertEquals("new writes are taken again", Engine.Result.Type.SUCCESS, write("after").getResultType());
        assertEquals(Set.of("kept", "after"), inTable("kept", "after", "later0"));
    }

    private boolean ahead() throws Exception {
        try (Engine.Searcher searcher = infino.acquireSearcher("test")) {
            return InfinoEngine.aheadOfTable(table, searcher.getDirectoryReader().getVersion());
        }
    }

    /**
     * A node that stops while the account is full loses no write it
     * acknowledged: the shard opens though the account is still full, goes on
     * refusing new writes, and the replayed ones land once there is space.
     */
    public void testAWriteKeptWhileTheAccountIsFullSurvivesARestart() throws Exception {
        full = true;
        assertEquals(Engine.Result.Type.SUCCESS, write("kept").getResultType());
        infino.close();
        infino = open();
        infino.refresh("test");
        assertRefused(write("later"));
        assertTrue(inTable("kept").isEmpty());
        full = false;
        assertBusy(() -> assertEquals(Set.of("kept"), inTable("kept")), LANDS_WITHIN_SECONDS, TimeUnit.SECONDS);
        assertEquals(Engine.Result.Type.SUCCESS, write("after").getResultType());
    }

    /**
     * A write whose field needs a column the full account refuses is refused
     * itself, before it is applied, and the writes after it make no call
     * until a pause has passed; then one finds out whether there is space.
     */
    public void testARefusedColumnPausesTheWritesAfterIt() throws Exception {
        full = true;
        InfinoPlugin.tables().forget(table); // declared again at the next write, as after a mapping change
        for (int i = 0; i < 20; i++) {
            assertRefused(write("a" + i));
        }
        assertTrue("declares: " + refusedDeclares.get(), refusedDeclares.get() < 5);
        assertEquals(0, refusedAppends.get());
        full = false;
        assertBusy(() -> assertEquals(Engine.Result.Type.SUCCESS, write("b").getResultType()), LANDS_WITHIN_SECONDS, TimeUnit.SECONDS);
        assertEquals(Set.of("b"), inTable("b", "a0"));
    }
}

/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Pointer;

import org.apache.lucene.index.NoMergePolicy;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineTestCase;
import org.opensearch.index.mapper.ParsedDocument;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A shard-mode engine whose writes waiting for a commit reach the bound a
 * client's write is refused at: the refused write is answered as its own
 * failed result, and leaves no trace. Before, the refusal was thrown, which
 * fails a whole bulk request: every item of it was answered 429, though the
 * items before the refused one were in the skeleton, the translog and the
 * batch, and the next commit wrote them to the table. The commit a full
 * batch asks for fails no write either: the write that filled it is applied.
 */
public class InfinoEngineBacklogTests extends EngineTestCase {

    /** The writes that may wait for a commit in these tests, lowered from four batches' worth. */
    private static final long BOUND = 2;

    /** Whether the library fails each append, writing nothing. */
    private volatile boolean failAppends;
    /** The appends failed so. */
    private final AtomicInteger failedAppends = new AtomicInteger();

    private Store store;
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
        InfinoNative.useLib(failingLib(InfinoNative.lib()));
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        InfinoEngine.copyOf(shardId, TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED));
        store = createStore();
        Path translog = createTempDir();
        store.createEmpty(defaultSettings.getIndexVersionCreated().luceneVersion);
        String translogUuid = Translog.createEmptyTranslog(translog, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        store.associateIndexWithNewTranslog(translogUuid);
        // Not the shard's replication tracker: a commit takes what this copy has synced.
        EngineConfig config = config(defaultSettings, store, translog, NoMergePolicy.INSTANCE, null, null, () -> Long.MAX_VALUE);
        infino = new InfinoEngine(config);
        infino.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, infino), infino.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
        table = InfinoPlugin.tables().ensure(defaultSettings.getIndexMetadata(), shardId.id());
        InfinoEngine.maxPendingWrites(BOUND);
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
            InfinoEngine.maxPendingWrites(-1);
            InfinoEngine.fullBatchDocs(-1);
            InfinoEngine.forgetCopy(shardId);
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
            super.tearDown();
        }
    }

    /** {@code real}, but an append fails while {@link #failAppends}: the bridge answers null, which the plugin throws. */
    private InfinoLib failingLib(InfinoLib real) {
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> {
            if (failAppends && method.getName().equals("infino_append_prepared")) {
                failedAppends.incrementAndGet();
                for (Pointer prepared : (Pointer[]) args[2]) {
                    real.infino_free_prepared(prepared);
                }
                return null;
            }
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    /** Index {@code id} as the primary, with no sync: the write waits for a commit. */
    private Engine.IndexResult index(String id) throws Exception {
        ParsedDocument doc = testParsedDocument(id, null, testDocumentWithTextField(), new BytesArray("{\"n\":1}"), null);
        return infino.index(indexForDoc(doc));
    }

    /** {@code id}'s document as a read sees it now: a pending write's, else the table's; null when neither holds it. */
    private InfinoNative.Doc read(String id) {
        return InfinoEngine.currentDocs(table, List.of(id), System.nanoTime()).get(id);
    }

    /** The highest sequence number the engine gave an operation. */
    private long maxSeqNo() {
        return infino.getSeqNoStats(SequenceNumbers.NO_OPS_PERFORMED).getMaxSeqNo();
    }

    /** {@code result} is a refusal for the backlog: a 429, with no sequence number given. */
    private static void assertRefused(Engine.Result result) {
        assertEquals(Engine.Result.Type.FAILURE, result.getResultType());
        assertTrue(String.valueOf(result.getFailure()), result.getFailure() instanceof OpenSearchRejectedExecutionException);
        assertEquals("no sequence number, so no copy is sent it", SequenceNumbers.UNASSIGNED_SEQ_NO, result.getSeqNo());
    }

    /**
     * A write past the bound is answered as its own failed result, not
     * thrown: it is given no sequence number and is neither in the batch
     * nor, after the writes before it commit, in the skeleton or the table.
     * Sent again once they commit, it is written once.
     */
    public void testAWriteRefusedForTheBacklogLeavesNoTrace() throws Exception {
        assertEquals(Engine.Result.Type.SUCCESS, index("a").getResultType());
        assertEquals(Engine.Result.Type.SUCCESS, index("b").getResultType());
        assertNotNull("two writes wait: the bound is reached", infino.backlog());

        assertRefused(index("c"));
        assertEquals("the refused write took no sequence number", 1, maxSeqNo());
        assertNull("the refused write is not in the batch", read("c"));

        infino.refresh("test");
        assertNull(infino.backlog());
        assertNull("the refused write is not in the table", read("c"));
        try (Engine.Searcher searcher = infino.acquireSearcher("test")) {
            assertEquals("the skeleton holds the two writes taken", 2, searcher.getIndexReader().numDocs());
        }

        Engine.IndexResult again = index("c");
        assertEquals("sent again, the write is taken", Engine.Result.Type.SUCCESS, again.getResultType());
        assertTrue(again.isCreated());
        assertEquals(2, again.getSeqNo());
        infino.refresh("test");
        assertNotNull(read("c"));
        try (Engine.Searcher searcher = infino.acquireSearcher("test")) {
            assertEquals("written once", 3, searcher.getIndexReader().numDocs());
        }
    }

    /** A delete past the bound is refused the same way: the document stays, and the delete sent again removes it. */
    public void testADeleteRefusedForTheBacklogLeavesNoTrace() throws Exception {
        index("a");
        index("b");
        assertNotNull(infino.backlog());

        Engine.DeleteResult refused = infino.delete(new Engine.Delete("a", newUid("a"), primaryTerm.get()));
        assertRefused(refused);
        assertEquals("the refused delete took no sequence number", 1, maxSeqNo());

        infino.refresh("test");
        assertNotNull("the refused delete removed nothing", read("a"));

        Engine.DeleteResult again = infino.delete(new Engine.Delete("a", newUid("a"), primaryTerm.get()));
        assertEquals(Engine.Result.Type.SUCCESS, again.getResultType());
        assertTrue(again.isFound());
        infino.refresh("test");
        assertNull("the delete sent again removed it", read("a"));
    }

    /**
     * The commit a full batch asks for fails: the write that filled the
     * batch is applied, so it succeeds all the same, and both writes wait in
     * the batch. The next commit that the table takes stores each once.
     */
    public void testAFailedCommitOfAFullBatchFailsNoWrite() throws Exception {
        InfinoEngine.fullBatchDocs(2);
        failAppends = true;
        assertEquals(Engine.Result.Type.SUCCESS, index("a").getResultType());
        assertEquals("the batch is not full yet", 0, failedAppends.get());

        Engine.IndexResult filled = index("b");
        assertEquals("the full batch's commit ran and failed", 1, failedAppends.get());
        assertEquals("the write is applied, so it succeeds", Engine.Result.Type.SUCCESS, filled.getResultType());
        assertEquals(1, filled.getSeqNo());
        assertNotNull("both writes wait in the batch", infino.backlog());
        assertTrue("the table holds neither", InfinoNative.existingOsidsLatest(table, List.of("a", "b")).isEmpty());

        failAppends = false;
        infino.commitBeforeSync();
        assertNull("no write waits any more", infino.backlog());
        assertEquals("the table holds both", 2, InfinoNative.existingOsidsLatest(table, List.of("a", "b")).size());
        Object rows = InfinoNative.sqlRows("SELECT COUNT(*) AS c FROM \"" + table + "\"").get(0).get("c");
        assertEquals("each stored once", 2, ((Number) rows).intValue());
    }
}

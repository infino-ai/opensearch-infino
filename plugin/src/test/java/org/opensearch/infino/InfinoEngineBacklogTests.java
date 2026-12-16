/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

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

import java.nio.file.Path;
import java.util.List;

/**
 * A shard-mode engine whose writes waiting for a commit reach the bound a
 * client's write is refused at: the refused write is answered as its own
 * failed result, and leaves no trace. Before, the refusal was thrown, which
 * fails a whole bulk request: every item of it was answered 429, though the
 * items before the refused one were in the skeleton, the translog and the
 * batch, and the next commit wrote them to the table.
 */
public class InfinoEngineBacklogTests extends EngineTestCase {

    /** The writes that may wait for a commit in these tests, lowered from four batches' worth. */
    private static final long BOUND = 2;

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
            InfinoEngine.forgetCopy(shardId);
            InfinoNative.configure(InfinoNative.Target.node());
            super.tearDown();
        }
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
}

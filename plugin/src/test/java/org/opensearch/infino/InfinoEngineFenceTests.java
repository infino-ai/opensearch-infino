/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.store.AlreadyClosedException;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineTestCase;
import org.opensearch.index.mapper.ParsedDocument;
import org.opensearch.index.seqno.ReplicationTracker;
import org.opensearch.index.seqno.RetentionLeases;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A default-mode primary cuts off the primary it replaced: as it takes the
 * shard over it takes the table's writes over at its primary term, before
 * it reads the table or writes its history into it, and a primary whose
 * commit the table refuses because a later one took over fails its engine
 * rather than writing on ({@link InfinoFence}).
 *
 * <p>The engine reaches the real bridge on the node's own storage, which
 * keeps fence numbers; a stand-in records the calls, and plays the table's
 * refusal where a test asks for it (one connection is one node, so a second
 * node that takes the table over cannot be played here).
 */
public class InfinoEngineFenceTests extends EngineTestCase {

    /** What the bridge answers a commit the table refused because a later writer took its writes over. */
    private static final String FENCED = "{\"error\":\"fenced: the table holds a later commit under this scope\",\"fenced\":true,\"status\":503}";
    /** The calls that read the table or write it, none of which may come before the takeover. */
    private static final Set<String> TABLE_CALLS = Set.of(
        "infino_columns",
        "infino_sql",
        "infino_sql_latest",
        "infino_append_prepared",
        "infino_delete_osids"
    );

    /** The primary term the shard starts at. */
    private static final long FIRST_TERM = 1L;

    /** The sequence number through which the copies hold the moved copy's two writes ("a" at 0, "b" at 1). */
    private static final long MOVED_COPY_HELD_THROUGH = 1L;

    private Recording lib;
    private Store store;
    private Path translog;
    private InfinoEngine infino;
    private String table;

    @Override
    protected Settings indexSettings() {
        return Settings.builder()
            .put(super.indexSettings())
            .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
            .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_DEFAULT)
            .build();
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        // A real primary term counts promotions and stays small; the test framework's is random and
        // may not fit the fence's epoch, which takes the high 32 bits of a sequence number.
        primaryTerm.set(FIRST_TERM);
        lib = new Recording(InfinoNative.lib());
        InfinoNative.useLib(lib.lib());
        // On disk: a table in memory keeps no fence numbers, and takes every writer's commit.
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        InfinoEngine.copyOf(shardId, TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED));
        store = createStore();
        translog = createTempDir();
        store.createEmpty(defaultSettings.getIndexVersionCreated().luceneVersion);
        String translogUuid = Translog.createEmptyTranslog(translog, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        store.associateIndexWithNewTranslog(translogUuid);
        EngineConfig config = config(defaultSettings, store, translog, NoMergePolicy.INSTANCE, null, null, () -> Long.MAX_VALUE);
        infino = new InfinoEngine(config);
        infino.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, infino), infino.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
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

    /** Index {@code id} as the primary, acknowledged once its sync commits. */
    private void write(String id) throws Exception {
        ParsedDocument doc = testParsedDocument(id, null, testDocumentWithTextField(), new BytesArray("{\"n\":1}"), null);
        infino.index(indexForDoc(doc));
        infino.commitBeforeSync();
    }

    /**
     * A copy that becomes the shard's primary takes the table's writes over
     * under the shard's scope, at the primary term it is promoted at, before
     * it reads the table or writes into it: past the takeover no commit of
     * the primary it replaced lands, whatever that one still had in flight.
     * Its writes from then on land.
     */
    public void testAPromotionTakesTheTableOverBeforeItReadsOrWritesIt() throws Exception {
        write("a");
        long term = primaryTerm.get() + 1;
        lib.calls.clear();
        infino.fillSeqNoGaps(term);
        String takeOver = "infino_take_over " + table + " " + InfinoFence.scope(shardId) + " " + term;
        int at = lib.calls.indexOf(takeOver);
        assertTrue("took the table over: " + lib.calls, at >= 0);
        for (String call : lib.calls.subList(0, at)) {
            assertFalse("read or wrote the table before taking it over: " + lib.calls, TABLE_CALLS.contains(call));
        }
        write("b");
        assertEquals(Set.of("a", "b"), InfinoNative.existingOsidsLatest(table, List.of("a", "b")));
    }

    /**
     * A primary that moved here takes the table's writes over at its
     * primary term before its first commit, and before it writes into the
     * table the history the primary it took over from may have left out:
     * past the takeover no commit of that primary lands. Its writes from
     * then on land.
     */
    public void testACopyThatMovedHereTakesTheTableOverBeforeItsFirstCommit() throws Exception {
        write("a");
        infino.close();
        InfinoEngine.copyOf(
            shardId,
            TestShardRouting.newShardRouting(shardId, "other", "node", true, ShardRoutingState.RELOCATING).getTargetRelocatingShard()
        );
        // The copy takes the shard's writes: its checkpoints are in primary mode, and it has not handed the shard off.
        ReplicationTracker tracker = mock(ReplicationTracker.class);
        when(tracker.isPrimaryMode()).thenReturn(true);
        when(tracker.isRelocated()).thenReturn(false);
        when(tracker.getAsLong()).thenReturn(Long.MAX_VALUE);
        when(tracker.getGlobalCheckpoint()).thenReturn(MOVED_COPY_HELD_THROUGH);
        when(tracker.getRetentionLeases()).thenReturn(RetentionLeases.EMPTY);
        // The copy's first commit may be the one that replays its history as it opens: the record starts
        // before it. Only that commit takes the table over here (no promotion runs), so a takeover recorded
        // is the hand-off's.
        lib.calls.clear();
        EngineConfig config = config(defaultSettings, store, translog, NoMergePolicy.INSTANCE, null, null, tracker);
        infino = new InfinoEngine(config);
        infino.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, infino), infino.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
        write("b");
        String takeOver = "infino_take_over " + table + " " + InfinoFence.scope(shardId) + " " + primaryTerm.get();
        int at = lib.calls.indexOf(takeOver);
        assertTrue("took the table over: " + lib.calls, at >= 0);
        for (String call : lib.calls.subList(0, at)) {
            assertFalse("read or wrote the table before taking it over: " + lib.calls, TABLE_CALLS.contains(call));
        }
        assertEquals(Set.of("a", "b"), InfinoNative.existingOsidsLatest(table, List.of("a", "b")));
    }

    /**
     * A commit the table refuses because a later primary took its writes
     * over fails the engine: this copy was replaced (it was paused, or cut
     * off) and writes the table no more. Its writes stay in its translog,
     * and the new primary holds those it acknowledged. Before, the commit
     * failed, its writes went back to the batch, and the copy took writes on
     * and tried again at each sync.
     */
    public void testACommitRefusedAsFencedFailsTheEngine() throws Exception {
        write("a");
        lib.fenced = true;
        ParsedDocument doc = testParsedDocument("b", null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null);
        infino.index(indexForDoc(doc));
        InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, infino::commitBeforeSync);
        assertTrue(e.getMessage(), e.fenced());
        assertTrue(InfinoEngine.fenced(new IllegalStateException("wrapped", e)));
        ParsedDocument next = testParsedDocument("c", null, testDocumentWithTextField(), new BytesArray("{\"n\":3}"), null);
        expectThrows(AlreadyClosedException.class, () -> infino.index(indexForDoc(next)));
        assertEquals("nothing of the refused commit landed", Set.of(), InfinoNative.existingOsidsLatest(table, List.of("b")));
    }

    /**
     * Forwards each call to the real bridge and records its name, the
     * takeover's with its table, scope and epoch; while {@link #fenced},
     * answers every append as the table refusing a replaced writer.
     */
    static final class Recording implements InvocationHandler {
        private final InfinoLib real;
        final List<String> calls = new CopyOnWriteArrayList<>();
        volatile boolean fenced;

        Recording(InfinoLib real) {
            this.real = real;
        }

        InfinoLib lib() {
            return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if ("infino_take_over".equals(name)) {
                calls.add(name + " " + args[1] + " " + args[2] + " " + args[3]);
            } else {
                calls.add(name);
            }
            if ("infino_free_string".equals(name) && args[0] instanceof Memory) {
                return null; // an answer of this stand-in's own
            }
            if (fenced && "infino_append_prepared".equals(name)) {
                for (Object p : (Object[]) args[2]) {
                    real.infino_free_prepared((Pointer) p);
                }
                return answer(FENCED);
            }
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        private static Memory answer(String json) {
            byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
            Memory m = new Memory(bytes.length + 1);
            m.write(0, bytes, 0, bytes.length);
            m.setByte(bytes.length, (byte) 0);
            return m;
        }
    }
}

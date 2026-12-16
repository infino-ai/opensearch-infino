/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.store.AlreadyClosedException;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.service.ClusterService;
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

    /** The sequence number through which the copies hold the moved copy's writes in the late-commit test ("b" at 0, "c" at 1). */
    private static final long MOVED_COPY_HELD_THROUGH_LATE = 1L;

    /** The version of the cluster state in which the copy the primary moves from writes the shard. */
    private static final long SOURCE_STATE_VERSION = 40L;

    /** The version of a later cluster state, in which the primary moves to this node. */
    private static final long MOVE_STATE_VERSION = 41L;

    private Recording lib;
    private Store store;
    private Path translog;
    private InfinoEngine infino;
    private String table;
    /** The storage the table is on, which a second connection (another node) opens too. */
    private String data;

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
        // A real primary term counts promotions and stays small; the test framework's is random and
        // may not fit the fence's epoch, which takes the high 32 bits of a sequence number.
        primaryTerm.set(FIRST_TERM);
        lib = new Recording(InfinoNative.lib());
        InfinoNative.useLib(lib.lib());
        // On disk: a table in memory keeps no fence numbers, and takes every writer's commit.
        data = "file://" + createTempDir().toAbsolutePath();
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
            InfinoServices.bind(null, null);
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
     * The copy a primary moved from may still commit after the copy that
     * moved here took the table over (its hand-off commit failed, and it
     * commits again before it learns it handed off). The move keeps the
     * primary term, so the epoch is a cluster state version: the copy that
     * moved here takes the table over above the copy it moved from, the old
     * copy's late commits are refused as fenced, and every write of the new
     * copy lands. At the primary term both copies took the table over at one
     * epoch and shared its numbers: the old copy's late commits took the
     * numbers the new copy's next commits then carried, the table skipped
     * those as retries, and the new copy acknowledged writes that never
     * landed.
     */
    public void testACopyThatMovedHereRefusesTheLateCommitsOfTheCopyItMovedFrom() throws Exception {
        infino.close();
        ShardRouting source = TestShardRouting.newShardRouting(shardId, "other", true, ShardRoutingState.STARTED);
        ShardRouting moving = source.relocate("node", 0L);
        ShardRouting target = moving.getTargetRelocatingShard();
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);

        // The copy the primary moves from, on another node (a connection of its own), took the table over and wrote "a".
        when(clusters.state()).thenReturn(state(SOURCE_STATE_VERSION, source));
        long sourceEpoch = InfinoFence.shardEpoch(shardId, source.allocationId().getId(), primaryTerm.get());
        InfinoLib real = lib.real;
        Pointer other = real.infino_open(data);
        try {
            String declared = answer(real, real.infino_ensure_table(other, table, "{}"));
            assertFalse(declared, declared.contains("\"error\""));
            String took = answer(real, real.infino_take_over(other, table, InfinoFence.scope(shardId), sourceEpoch));
            assertFalse(took, took.contains("\"error\""));
            String first = append(real, other, "a");
            assertFalse(first, first.contains("\"error\""));

            // The primary moves here. As this copy takes the table over, the old copy commits twice more.
            when(clusters.state()).thenReturn(state(MOVE_STATE_VERSION, moving));
            InfinoEngine.copyOf(shardId, target);
            List<String> late = new CopyOnWriteArrayList<>();
            lib.afterTakeOver = () -> {
                late.add(append(real, other, "x"));
                late.add(append(real, other, "y"));
            };
            infino = new InfinoEngine(config(defaultSettings, store, translog, NoMergePolicy.INSTANCE, null, null, primaryCheckpoints(MOVED_COPY_HELD_THROUGH_LATE)));
            infino.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, infino), infino.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
            write("b");
            write("c");

            assertEquals("the old copy committed late twice: " + late, 2, late.size());
            assertEquals(
                "every acknowledged write of this copy landed, and none of the old copy's late ones: " + late,
                Set.of("a", "b", "c"),
                InfinoNative.existingOsidsLatest(table, List.of("a", "b", "c", "x", "y"))
            );
            for (String answer : late) {
                assertTrue("the old copy's late commit is refused as fenced: " + answer, answer.contains("\"fenced\":true"));
            }
            String takeOver = "infino_take_over " + table + " " + InfinoFence.scope(shardId) + " " + MOVE_STATE_VERSION;
            assertTrue("took the table over at the version of the state that moves the primary here: " + lib.calls, lib.calls.contains(takeOver));
        } finally {
            real.infino_close(other);
        }
    }

    /**
     * A shard-mode copy's epoch is the version of a cluster state that names
     * it the shard's writer: its primary, or the target its primary moves
     * to. A primary moving away takes nothing over, a replica waits for the
     * state that promotes it, and a copy the state does not hold is refused.
     */
    public void testAShardCopysEpochIsTheVersionOfAStateThatNamesItTheWriter() {
        ShardRouting primary = TestShardRouting.newShardRouting(shardId, "a", true, ShardRoutingState.STARTED);
        ShardRouting replica = TestShardRouting.newShardRouting(shardId, "b", false, ShardRoutingState.STARTED);
        String id = primary.allocationId().getId();
        assertEquals(SOURCE_STATE_VERSION, InfinoFence.shardEpoch(state(SOURCE_STATE_VERSION, primary, replica), shardId, id));
        ShardRouting moving = primary.relocate("c", 0L);
        ClusterState moves = state(MOVE_STATE_VERSION, moving, replica);
        assertEquals(InfinoFence.NONE, InfinoFence.shardEpoch(moves, shardId, id));
        assertEquals(MOVE_STATE_VERSION, InfinoFence.shardEpoch(moves, shardId, moving.getTargetRelocatingShard().allocationId().getId()));
        assertEquals(InfinoFence.NOT_YET_NAMED, InfinoFence.shardEpoch(moves, shardId, replica.allocationId().getId()));
        expectThrows(IllegalStateException.class, () -> InfinoFence.shardEpoch(moves, shardId, "gone"));
    }

    /** A cluster state of {@code version} whose routing holds {@code copies} of the shard, the first its primary. */
    private ClusterState state(long version, ShardRouting... copies) {
        IndexShardRoutingTable.Builder shard = new IndexShardRoutingTable.Builder(shardId);
        for (ShardRouting copy : copies) {
            shard.addShard(copy);
        }
        RoutingTable routing = RoutingTable.builder().add(IndexRoutingTable.builder(shardId.getIndex()).addIndexShard(shard.build())).build();
        return ClusterState.builder(ClusterName.DEFAULT).version(version).routingTable(routing).build();
    }

    /** Checkpoints of a copy that takes the shard's writes: in primary mode, not handed off, the copies holding {@code heldThrough}. */
    private static ReplicationTracker primaryCheckpoints(long heldThrough) {
        ReplicationTracker tracker = mock(ReplicationTracker.class);
        when(tracker.isPrimaryMode()).thenReturn(true);
        when(tracker.isRelocated()).thenReturn(false);
        when(tracker.getAsLong()).thenReturn(Long.MAX_VALUE);
        when(tracker.getGlobalCheckpoint()).thenReturn(heldThrough);
        when(tracker.getRetentionLeases()).thenReturn(RetentionLeases.EMPTY);
        return tracker;
    }

    /** Append document {@code id} to the table through connection {@code h} (another node), as the bridge answers it. */
    private String append(InfinoLib real, Pointer h, String id) {
        return answer(real, real.infino_index_batch(h, table, new String[] { id }, new String[] { "{\"n\":1}" }, 1));
    }

    /** The text of a bridge answer, freed. */
    private static String answer(InfinoLib real, Pointer p) {
        try {
            return p == null ? "null" : p.getString(0);
        } finally {
            if (p != null) {
                real.infino_free_string(p);
            }
        }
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
        final InfinoLib real;
        final List<String> calls = new CopyOnWriteArrayList<>();
        volatile boolean fenced;
        /** Run once, right after the next takeover this stand-in forwards: what another node does meanwhile. */
        volatile Runnable afterTakeOver;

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
            Object out;
            try {
                out = method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            Runnable after = afterTakeOver;
            if (after != null && "infino_take_over".equals(name)) {
                afterTakeOver = null;
                after.run();
            }
            return out;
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

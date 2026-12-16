/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.store.AlreadyClosedException;
import org.opensearch.Version;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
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
import org.mockito.Mockito;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A default-mode primary cuts off the primary it replaced: as it takes the
 * shard over it takes the table's writes over at the version of a cluster
 * state that names it (at its primary term here, with no cluster), before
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
    /** What the bridge answers a commit another writer took the table over from partway. */
    private static final String FENCED_PARTWAY =
        "{\"ok\":0,\"failed\":[{\"b\":0,\"i\":0,\"reason\":\"fenced: taken over\",\"permanent\":false,\"status\":503,\"fenced\":true}],\"fenced\":true}";
    /** The calls that read the table or write it, none of which may come before the takeover. */
    private static final Set<String> TABLE_CALLS = Set.of(
        "infino_columns",
        "infino_sql",
        "infino_sql_latest",
        "infino_append_prepared",
        "infino_delete_osids"
    );

    /** The primary term the shard starts at, which an engine with no cluster state takes its table over at. */
    static final long FIRST_TERM = 1L;

    /** The sequence number through which the copies hold the moved copy's two writes ("a" at 0, "b" at 1). */
    private static final long MOVED_COPY_HELD_THROUGH = 1L;

    /** The sequence number through which the copies hold the moved copy's writes in the late-commit test ("b" at 0, "c" at 1). */
    private static final long MOVED_COPY_HELD_THROUGH_LATE = 1L;

    /** The version of the cluster state in which the copy the primary moves from writes the shard. */
    private static final long SOURCE_STATE_VERSION = 40L;

    /** The version of a later cluster state, in which the primary moves to this node. */
    private static final long MOVE_STATE_VERSION = 41L;

    /** The epoch the copy the primary moves to takes the table over at in that state: the second of its two. */
    private static final long TARGET_EPOCH = 2 * MOVE_STATE_VERSION + 1;

    /** The version of a later cluster state, in which that move failed and the copy it left is the shard's primary again. */
    private static final long MOVE_FAILED_STATE_VERSION = 42L;

    /** The version of a later cluster state, in which the shard, failed on this node, is opened here again. */
    private static final long REOPENED_STATE_VERSION = 44L;

    /** How long the test of a copy never promoted waits for a state that names it. */
    private static final long SHORT_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(50);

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
        InfinoEngine.forgetMoved(table); // every test's table has this name, and an earlier one may have taken its over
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
     * under the shard's scope (at the primary term it is promoted at, with no
     * cluster state here), before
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
     * A primary that moved here takes the table's writes over before its
     * first commit, and before it writes into the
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
        long sourceEpoch = InfinoFence.shardEpoch(shardId, source.allocationId().getId(), primaryTerm.get(), false, false, () -> false);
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
            String takeOver = "infino_take_over " + table + " " + InfinoFence.scope(shardId) + " " + TARGET_EPOCH;
            assertTrue("took the table over at the version of the state that moves the primary here: " + lib.calls, lib.calls.contains(takeOver));
        } finally {
            real.infino_close(other);
        }
    }

    /**
     * A shard-mode copy's epoch comes from the version of a cluster state that
     * names it the shard's writer: its primary, or, one above it, the target
     * its primary moves to. A primary moving away takes nothing over, and a replica, or a copy
     * the state does not hold, waits for a state that names it.
     */
    public void testAShardCopysEpochIsTheVersionOfAStateThatNamesItTheWriter() {
        ShardRouting primary = TestShardRouting.newShardRouting(shardId, "a", true, ShardRoutingState.STARTED);
        ShardRouting replica = TestShardRouting.newShardRouting(shardId, "b", false, ShardRoutingState.STARTED);
        String id = primary.allocationId().getId();
        assertEquals(2 * SOURCE_STATE_VERSION, InfinoFence.shardEpoch(state(SOURCE_STATE_VERSION, primary, replica), shardId, id, false));
        ShardRouting moving = primary.relocate("c", 0L);
        ClusterState moves = state(MOVE_STATE_VERSION, moving, replica);
        assertEquals(InfinoFence.NONE, InfinoFence.shardEpoch(moves, shardId, id, false));
        assertEquals(TARGET_EPOCH, InfinoFence.shardEpoch(moves, shardId, moving.getTargetRelocatingShard().allocationId().getId(), false));
        // Promoted in the state that moves the shard on: below the copy it moves to.
        assertEquals(TARGET_EPOCH - 1, InfinoFence.shardEpoch(moves, shardId, id, true));
        assertEquals(InfinoFence.NOT_YET_NAMED, InfinoFence.shardEpoch(moves, shardId, replica.allocationId().getId(), false));
        assertEquals(InfinoFence.NOT_YET_NAMED, InfinoFence.shardEpoch(moves, shardId, "another", false));
    }

    /**
     * A move may fail after its target took the table over (the target's
     * answer to the hand-off is lost, or the move is cancelled as it
     * arrives), and the copy it was to leave is the shard's primary again.
     * The table refuses that copy's next commit, the engine fails, and the
     * shard opens again from this copy's store under a later cluster state,
     * takes the table over above the target and writes what the table lacks:
     * every write it took is in the table.
     */
    public void testAPrimaryWhoseMoveFailedAfterTheTargetTookOverRecoversEveryWrite() throws Exception {
        ShardRouting source = TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED);
        ShardRouting moving = source.relocate("other", 0L);
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        when(clusters.state()).thenReturn(state(SOURCE_STATE_VERSION, source));
        InfinoEngine.copyOf(shardId, source);
        infino.fillSeqNoGaps(primaryTerm.get());
        write("a");

        InfinoLib real = lib.real;
        Pointer other = real.infino_open(data);
        try {
            // The target, on another node, takes the table over; then the move fails.
            long targetEpoch = InfinoFence.shardEpoch(state(MOVE_STATE_VERSION, moving), shardId, moving.getTargetRelocatingShard().allocationId().getId(), false);
            String took = answer(real, real.infino_take_over(other, table, InfinoFence.scope(shardId), targetEpoch));
            assertFalse(took, took.contains("\"error\""));
            when(clusters.state()).thenReturn(state(MOVE_FAILED_STATE_VERSION, source));

            infino.index(indexForDoc(testParsedDocument("b", null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null)));
            InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, infino::commitBeforeSync);
            assertTrue(e.getMessage(), e.fenced());
            assertEquals("the refused write is not in the table yet", Set.of("a"), InfinoNative.existingOsidsLatest(table, List.of("a", "b")));

            // The shard failed, so the master opens it again, here: the same store and translog.
            when(clusters.state()).thenReturn(state(REOPENED_STATE_VERSION, source));
            openAgain();
            infino.fillSeqNoGaps(primaryTerm.get());
            write("c");
            assertEquals("every write is in the table", Set.of("a", "b", "c"), InfinoNative.existingOsidsLatest(table, List.of("a", "b", "c")));
        } finally {
            real.infino_close(other);
        }
    }

    /**
     * A copy another one replaced takes nothing over by opening again on a
     * node that still has the old cluster state: its takeover is refused, as
     * the new primary's epoch is above it, and the new primary's writes land
     * all along. Once the state names the other copy, it waits for one that
     * names it, and gets none ({@link #testACopyNeverPromotedStopsWaitingAndTakesNothingOver}).
     */
    public void testAReplacedCopyTakesNothingOverByOpeningAgain() throws Exception {
        ShardRouting replaced = TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED);
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        when(clusters.state()).thenReturn(state(SOURCE_STATE_VERSION, replaced));
        InfinoEngine.copyOf(shardId, replaced);
        infino.fillSeqNoGaps(primaryTerm.get());
        write("a");
        infino.index(indexForDoc(testParsedDocument("b", null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null)));

        InfinoLib real = lib.real;
        Pointer other = real.infino_open(data);
        try {
            String took = answer(real, real.infino_take_over(other, table, InfinoFence.scope(shardId), 2 * MOVE_STATE_VERSION));
            assertFalse(took, took.contains("\"error\""));
            expectThrows(InfinoNative.InfinoException.class, infino::commitBeforeSync);
            infino.close();

            // This node still has the state from before it was replaced.
            Exception stale = expectThrows(Exception.class, this::openAgain);
            assertTrue("refused as fenced: " + stale, InfinoEngine.fenced(stale));
            String first = append(real, other, "x");
            assertFalse("the new primary still writes: " + first, first.contains("\"error\""));

            assertEquals(Set.of("a", "x"), InfinoNative.existingOsidsLatest(table, List.of("a", "b", "x")));
        } finally {
            real.infino_close(other);
        }
    }

    /** A replica takes nothing over by opening: only the shard's primary writes the table. */
    public void testAReplicaTakesNothingOverByOpening() throws Exception {
        write("a");
        infino.close();
        ShardRouting primary = TestShardRouting.newShardRouting(shardId, "other", true, ShardRoutingState.STARTED);
        ShardRouting replica = TestShardRouting.newShardRouting(shardId, "node", false, ShardRoutingState.STARTED);
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        when(clusters.state()).thenReturn(state(SOURCE_STATE_VERSION, primary, replica));
        InfinoEngine.copyOf(shardId, replica);
        lib.calls.clear();
        openAgain();
        assertFalse("asked for no takeover: " + lib.calls, lib.calls.stream().anyMatch(c -> c.startsWith("infino_take_over")));
    }

    /** Open the shard again from this copy's store and translog, as a recovery from the store does before it fills the shard's gaps. */
    private void openAgain() throws Exception {
        if (infino != null) {
            infino.close();
        }
        infino = new InfinoEngine(config(defaultSettings, store, translog, NoMergePolicy.INSTANCE, null, null, () -> Long.MAX_VALUE));
        infino.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, infino), infino.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
    }

    /**
     * OpenSearch starts a shard's recovery while it applies the state that
     * assigns the shard, and makes that state the node's only after: a copy
     * opened from its store may read the state before, which holds no routing
     * of a new index, and no allocation of a primary after a restart. It waits
     * for the one that names it.
     */
    public void testACopyOpenedBeforeItsStateIsAppliedWaitsForIt() {
        ShardRouting primary = TestShardRouting.newShardRouting(shardId, "a", true, ShardRoutingState.STARTED);
        ClusterState noIndex = ClusterState.builder(ClusterName.DEFAULT).version(SOURCE_STATE_VERSION).build();
        ClusterState unassigned = state(SOURCE_STATE_VERSION, TestShardRouting.newShardRouting(shardId, null, true, ShardRoutingState.UNASSIGNED));
        for (ClusterState before : List.of(noIndex, unassigned)) {
            ClusterService clusters = mock(ClusterService.class);
            InfinoServices.bind(clusters, null);
            when(clusters.state()).thenReturn(before, before, state(MOVE_STATE_VERSION, primary));
            assertEquals(2 * MOVE_STATE_VERSION, InfinoFence.shardEpoch(shardId, primary.allocationId().getId(), primaryTerm.get(), false, false, () -> false));
        }
    }

    /** A copy that closes stops waiting at once: its close may run on the thread that would apply the state it waits for. */
    public void testAClosingCopyDoesNotWaitForItsState() {
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        when(clusters.state()).thenReturn(ClusterState.builder(ClusterName.DEFAULT).version(SOURCE_STATE_VERSION).build());
        expectThrows(AlreadyClosedException.class, () -> InfinoFence.shardEpoch(shardId, "a", primaryTerm.get(), false, false, () -> true));
    }

    /**
     * A primary opened from its store takes the table over before it commits
     * anything its translog's replay writes: with no takeover first, a
     * commit of the primary before it, still in flight, could land on top of
     * the replay's.
     */
    public void testAPrimaryOpenedFromItsStoreTakesTheTableOverBeforeItsReplayCommits() throws Exception {
        write("a");
        infino.index(indexForDoc(testParsedDocument("b", null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null)));
        lib.calls.clear();
        openAgain();
        int took = lib.calls.indexOf("infino_take_over " + table + " " + InfinoFence.scope(shardId) + " " + primaryTerm.get());
        int wrote = lib.calls.indexOf("infino_append_prepared");
        assertTrue("the replay committed: " + lib.calls, wrote >= 0);
        assertTrue("took the table over first: " + lib.calls, took >= 0 && took < wrote);
        assertEquals(Set.of("a", "b"), InfinoNative.existingOsidsLatest(table, List.of("a", "b")));
    }

    /**
     * While a node of a build from before fences is in the cluster, a shard's
     * primary takes nothing over, and writes without a token: that node could
     * not read the table after a takeover. Once it is gone, the primary takes
     * the table over at once, with no write to follow, and once only.
     */
    public void testNothingIsTakenOverWhileANodeOfAnEarlierBuildIsHere() throws Exception {
        ShardRouting primary = TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED);
        ClusterState upgraded = state(MOVE_STATE_VERSION, primary);
        DiscoveryNode earlier = new DiscoveryNode("earlier", buildNewFakeTransportAddress(), Version.CURRENT);
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        ClusterState mixed = ClusterState.builder(state(SOURCE_STATE_VERSION, primary)).nodes(DiscoveryNodes.builder().add(earlier)).build();
        when(clusters.state()).thenReturn(mixed);
        InfinoEngine.copyOf(shardId, primary);
        lib.calls.clear();
        infino.fillSeqNoGaps(primaryTerm.get());
        write("a");
        assertFalse("took over: " + lib.calls, lib.calls.stream().anyMatch(c -> c.startsWith("infino_take_over")));
        when(clusters.state()).thenReturn(upgraded);
        InfinoEngine.onClusterChanged(new ClusterChangedEvent("test", upgraded, mixed));
        String takeOver = "infino_take_over " + table + " " + InfinoFence.scope(shardId) + " " + 2 * MOVE_STATE_VERSION;
        assertBusy(() -> assertTrue("took the table over: " + lib.calls, lib.calls.contains(takeOver)));
        write("b");
        assertEquals("took it over once: " + lib.calls, 1, lib.calls.stream().filter(c -> c.startsWith("infino_take_over")).count());
        assertEquals(Set.of("a", "b"), InfinoNative.existingOsidsLatest(table, List.of("a", "b")));
    }

    /**
     * One cluster state may promote a copy and move the shard on at once, as
     * when its node is excluded: the copy still becomes the primary, takes
     * the table over and writes its history, and the copy the shard moves to
     * takes it over above that. Before, the promotion failed, and with it the
     * shard's only copy left.
     */
    public void testACopyPromotedByTheStateThatMovesItOnStillTakesTheTableOver() throws Exception {
        ShardRouting moving = TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED).relocate("other", 0L);
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        when(clusters.state()).thenReturn(state(MOVE_STATE_VERSION, moving));
        InfinoEngine.copyOf(shardId, moving);
        lib.calls.clear();
        infino.fillSeqNoGaps(primaryTerm.get());
        write("a");
        assertTrue(
            "took the table over: " + lib.calls,
            lib.calls.contains("infino_take_over " + table + " " + InfinoFence.scope(shardId) + " " + (TARGET_EPOCH - 1))
        );
        InfinoLib real = lib.real;
        Pointer other = real.infino_open(data);
        try {
            String took = answer(real, real.infino_take_over(other, table, InfinoFence.scope(shardId), TARGET_EPOCH));
            assertFalse(took, took.contains("\"error\""));
            infino.index(indexForDoc(testParsedDocument("late", null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null)));
            assertTrue(expectThrows(InfinoNative.InfinoException.class, infino::commitBeforeSync).fenced());
        } finally {
            real.infino_close(other);
        }
        assertEquals(Set.of("a"), InfinoNative.existingOsidsLatest(table, List.of("a", "late")));
    }

    /**
     * A copy that closes before it took the table over reads no cluster state
     * and commits nothing: its close may run on the thread that applies the
     * states, where reading one is refused.
     */
    public void testAClosingCopyThatNeverTookTheTableOverReadsNoState() throws Exception {
        ReplicationTracker tracker = openAsTheTargetOfAMove();
        when(tracker.isPrimaryMode()).thenReturn(true);
        infino.index(indexForDoc(testParsedDocument("b", null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null)));
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        when(clusters.state()).thenThrow(new AssertionError("read on the applier thread"));
        lib.calls.clear();
        infino.flushAndClose();
        assertFalse("committed: " + lib.calls, lib.calls.contains("infino_append_prepared"));
    }

    /**
     * A copy the primary is moving to replays its own translog before the
     * hand-off, and flushes after: it takes nothing over and writes nothing,
     * as the primary it moves from still writes the table.
     */
    public void testACopyThePrimaryMovesToTakesNothingOverBeforeTheHandOff() throws Exception {
        write("a");
        infino.index(indexForDoc(testParsedDocument("b", null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null)));
        lib.calls.clear();
        openAsTheTargetOfAMove();
        infino.flush(true, true);
        assertFalse("took over: " + lib.calls, lib.calls.stream().anyMatch(c -> c.startsWith("infino_take_over")));
        assertFalse("committed: " + lib.calls, lib.calls.contains("infino_append_prepared"));
    }

    /** Open the shard from this copy's store as the target of the primary's move to this node, before the hand-off: its checkpoints, returned, are not in primary mode. */
    private ReplicationTracker openAsTheTargetOfAMove() throws Exception {
        infino.close();
        ShardRouting source = TestShardRouting.newShardRouting(shardId, "other", true, ShardRoutingState.STARTED);
        InfinoEngine.copyOf(shardId, source.relocate("node", 0L).getTargetRelocatingShard());
        ReplicationTracker tracker = primaryCheckpoints(MOVED_COPY_HELD_THROUGH_LATE);
        when(tracker.isPrimaryMode()).thenReturn(false);
        infino = new InfinoEngine(config(defaultSettings, store, translog, NoMergePolicy.INSTANCE, null, null, tracker));
        infino.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, infino), infino.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
        return tracker;
    }

    /** A commit fenced partway fails the engine as one refused whole does: the bridge answers what landed, and marks the rest fenced. */
    public void testACommitFencedPartwayFailsTheEngine() throws Exception {
        write("a");
        lib.refusal = FENCED_PARTWAY;
        lib.fenced = true;
        infino.index(indexForDoc(testParsedDocument("b", null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null)));
        InfinoNative.InfinoException e = expectThrows(InfinoNative.InfinoException.class, infino::commitBeforeSync);
        assertTrue(e.getMessage(), e.fenced());
        ParsedDocument next = testParsedDocument("c", null, testDocumentWithTextField(), new BytesArray("{\"n\":3}"), null);
        expectThrows(AlreadyClosedException.class, () -> infino.index(indexForDoc(next)));
    }

    /** A copy promoted in a state this node has not finished applying waits for it, and takes the epoch of the state that names it. */
    public void testAPromotedCopyWaitsForTheStateThatNamesIt() {
        ShardRouting primary = TestShardRouting.newShardRouting(shardId, "a", true, ShardRoutingState.STARTED);
        ShardRouting replica = TestShardRouting.newShardRouting(shardId, "b", false, ShardRoutingState.STARTED);
        ClusterState before = state(SOURCE_STATE_VERSION, primary, replica);
        ClusterState promotes = state(MOVE_STATE_VERSION, replica.moveActiveReplicaToPrimary());
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        when(clusters.state()).thenReturn(before, before, promotes);
        assertEquals(2 * MOVE_STATE_VERSION, InfinoFence.shardEpoch(shardId, replica.allocationId().getId(), primaryTerm.get(), false, false, () -> false));
        verify(clusters, times(3)).state();
    }

    /** A copy no state names the writer takes nothing over: it throws once its wait is up. */
    public void testACopyNeverPromotedStopsWaitingAndTakesNothingOver() {
        ShardRouting primary = TestShardRouting.newShardRouting(shardId, "a", true, ShardRoutingState.STARTED);
        ShardRouting replica = TestShardRouting.newShardRouting(shardId, "b", false, ShardRoutingState.STARTED);
        ClusterState stays = state(SOURCE_STATE_VERSION, primary, replica);
        ClusterService clusters = mock(ClusterService.class);
        InfinoServices.bind(clusters, null);
        when(clusters.state()).thenReturn(stays);
        long start = System.nanoTime();
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> InfinoFence.shardEpoch(shardId, replica.allocationId().getId(), primaryTerm.get(), false, false, () -> false, SHORT_WAIT_NANOS)
        );
        assertTrue(e.getMessage(), e.getMessage().contains("does not name copy"));
        assertTrue("waited before it threw", System.nanoTime() - start >= SHORT_WAIT_NANOS);
        verify(clusters, Mockito.atLeast(2)).state();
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
        /** What an append is answered with while {@link #fenced}. */
        volatile String refusal = FENCED;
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
                return answer(refusal);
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

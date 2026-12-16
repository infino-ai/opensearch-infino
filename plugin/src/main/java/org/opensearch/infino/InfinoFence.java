/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.AlreadyClosedException;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;

import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/**
 * How a node that starts writing an index's table cuts off the node that
 * wrote it before. Every write a node commits to a table it took
 * over carries an idempotency token, {@code Fence{scope, epoch, seq}}. The
 * table records the highest pair it committed for the scope. It refuses a
 * commit of an earlier epoch, whatever its {@code seq}; within one epoch it
 * skips a commit whose {@code seq} is at or below the one it holds, as the
 * retry of a commit that landed. A node that takes the writes over first
 * commits nothing under its own epoch, above every number of the writers
 * before it ({@link InfinoNative#takeOver}); from then on every commit of an
 * earlier writer is refused, so a node that lost the role without knowing
 * it (paused, or cut off from the cluster with an old cluster state) gets
 * an error instead of committing late over the new writer's commits.
 *
 * <p>The bridge numbers the commits: the epoch, and a counter that rises
 * with each commit of the epoch's writer. In proxy mode, where one copy
 * writes the index's table, the epoch is the version of the cluster state
 * in which the node found itself the writer (it holds the active primary of
 * shard 0, under an allocation it had not written as).
 * The cluster state version rises across the whole cluster, so the node
 * that became the writer later always holds the higher epoch, a relocation
 * or a promotion included (each is a new allocation), and a node that wakes
 * with an old cluster state holds an old one. A takeover at the epoch the
 * table already holds (a node that takes the writes over again under the
 * same cluster state) goes on past the table's last number.
 *
 * <p>The scope is the index's UUID. An index made again over a kept table
 * (one named with {@code index.infino.table}, or an index the registry made
 * again on a new cluster) has a new UUID, so its writers start a scope of
 * their own rather than below the old index's cluster state versions. That
 * leaves a writer of the old index, should one still run, uncut by the new
 * index's writers: the old index is gone by then, and its copies with it.
 * An index imported as dangling into a rebuilt cluster keeps its UUID while
 * the new cluster's state versions start low: its takeovers are refused
 * until the version passes the epoch the table holds. The table holds an
 * epoch below 2^32, so past that cluster state version no takeover succeeds
 * and the table's writes fail, naming the version; a cluster that publishes
 * ten states a second gets there after about 13 years (in shard mode, which
 * takes two epochs a state, after half that).
 *
 * <p>The first takeover of a table moves its manifest list to a format that
 * engines before 0.13.11 cannot read: a node of such a build that has the
 * table open goes on answering searches from before the move, and fails
 * reads by id. So while a node of the cluster runs a build from before
 * fences ({@link #everyNodeFences}), no node takes a table over: writes
 * carry no token, as those of that build carry none, and a writer that was
 * replaced without knowing it is not cut off, as before fences. Once every
 * node fences, the writer takes its tables over, and settles each one's
 * numbers again past the takeover. A writer that was paused before then and
 * wakes after it, with its old cluster state, still writes without a token,
 * which the table takes.
 *
 * <p>A table on a hosted account keeps no tokens: its writes carry none and
 * are not fenced.
 *
 * <p>In shard mode each shard writes its own table, through its primary
 * ({@link InfinoEngine}). The primary takes the table over as it starts
 * taking the shard's writes: on a promotion and on a start from its store,
 * before it writes the history the table may lack, and on a copy that moved
 * here, before its first commit. The epoch comes from the version of a
 * cluster state that names this copy the shard's writer
 * ({@link #shardEpoch(ClusterState, ShardId, String, boolean)}), two epochs
 * to a state: one state may promote a copy and start moving the shard off it
 * at once, and the copy it moves to must come above the one it moves from.
 * The scope is the index's UUID and the shard's number.
 *
 * <p>Not the primary term: a move keeps the term, so the copy that moved
 * here would take the table over at the epoch of the copy it moved from,
 * and the two would share one run of numbers. A commit the old copy still
 * made after the takeover would take a number the new copy's next commit
 * then carries, and the table would skip that commit as a retry and answer
 * it as taken: acknowledged writes that never land. Every cluster state
 * names one copy the writer of a shard, or a copy and the target it is
 * moving to, and any other writer is named only in later states, so each
 * writer's epoch is above every epoch of the writers before it, and their late
 * commits are refused.
 */
final class InfinoFence {

    private static final Logger log = InfinoLog.getLogger(InfinoFence.class);

    /** No epoch: a writer that does not know which copy writes the table, or a shard-mode primary handing its shard off, and takes nothing over. */
    static final long NONE = 0L;

    /** What {@link #shardEpoch(ClusterState, ShardId, String, boolean)} answers for a copy the state does not name the shard's writer yet. */
    static final long NOT_YET_NAMED = -1L;

    /** How many epochs one cluster state gives a shard: its primary's, then that of the copy it moves to. */
    private static final long EPOCHS_PER_STATE = 2L;

    /** What a shard's copy takes its table over at while a node of the cluster runs a build from before fences: nothing, and it writes on. */
    static final long HELD_OFF = -2L;

    /** How long a copy waits for this node to apply the cluster state that names it the shard's writer. */
    static final long NAMED_WAIT_NANOS = TimeUnit.SECONDS.toNanos(30);

    /** The first pause between reads of the cluster state while a copy waits; it doubles up to {@link #NAMED_POLL_MAX_NANOS}. */
    private static final long NAMED_POLL_MIN_NANOS = TimeUnit.MILLISECONDS.toNanos(5);

    /** The longest pause between reads of the cluster state while a copy waits. */
    private static final long NAMED_POLL_MAX_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    /**
     * The node attribute a node whose build fences its writes carries, by
     * which the others tell it from a node of an earlier build: the version
     * a node reports is OpenSearch's, not the plugin's.
     */
    static final String NODE_ATTRIBUTE = "infino_fence";

    /** The value of {@link #NODE_ATTRIBUTE}: the major version of the manifest list a takeover leaves a table at. */
    static final String NODE_ATTRIBUTE_VALUE = "6";

    private InfinoFence() {}

    /** The nodes that hold takeovers off, by name, as last logged ({@link #onClusterChanged}). */
    private static final AtomicReference<Set<String>> HOLDING_OFF = new AtomicReference<>(Set.of());

    /**
     * Log which nodes hold every takeover off ({@link #everyNodeFences}),
     * once each time they change, and when none does any more: until then no
     * write is fenced, which nothing else shows. Every node counts, one that
     * only coordinates or manages the cluster too: with a plugin of an
     * earlier build it opens tables as well, and a node does not say whether
     * it has the plugin.
     */
    static void onClusterChanged(ClusterChangedEvent event) {
        if (event.nodesChanged() == false) {
            return;
        }
        Set<String> holding = new TreeSet<>();
        for (DiscoveryNode node : event.state().nodes()) {
            if (fences(node) == false) {
                holding.add(node.getName());
            }
        }
        if (holding.equals(HOLDING_OFF.getAndSet(holding))) {
            return;
        }
        if (holding.isEmpty()) {
            log.info("[infino] every node fences its writes now: each table is taken over by its writer");
        } else {
            log.warn(
                "[infino] nodes {} run an earlier version of the plugin, or none: until they are upgraded or removed, writes are not fenced, and a writer that was replaced without knowing it is not cut off",
                holding
            );
        }
    }

    /** Whether {@code node} runs a build that fences its writes ({@link #NODE_ATTRIBUTE}). */
    private static boolean fences(DiscoveryNode node) {
        return node.getAttributes().containsKey(NODE_ATTRIBUTE);
    }

    /**
     * Whether every node of {@code nodes} runs a build that fences its
     * writes, and so opens a table after a takeover. A node without the
     * plugin counts as one that does not: it is not known to.
     */
    static boolean everyNodeFences(DiscoveryNodes nodes) {
        for (DiscoveryNode node : nodes) {
            if (fences(node) == false) {
                return false;
            }
        }
        return true;
    }

    /** The scope a table's writers of {@code index} commit under. */
    static String scope(Index index) {
        return index.getUUID();
    }

    /** The scope the primaries of shard-mode {@code shard} commit to its table under. */
    static String scope(ShardId shard) {
        return shard.getIndex().getUUID() + "/" + shard.id();
    }

    /**
     * The epoch the copy of {@code shard} under {@code allocation} takes its
     * table over at, from this node's cluster state
     * ({@link #shardEpoch(ClusterState, ShardId, String, boolean)}); {@code primaryTerm}
     * on a node without a cluster (an engine test). A copy being promoted, or
     * opened from its store, runs this as the state that names it is applied,
     * and this node's state may still be the one before: it waits, up to
     * {@link #NAMED_WAIT_NANOS}, for one that names it, and throws past that,
     * or once {@code stopped} says the copy is closing.
     *
     * <p>{@link #HELD_OFF} while a node of the cluster runs a build from
     * before fences ({@link #everyNodeFences}), unless the table was taken
     * over here before ({@code again}): it has moved then, and refuses a
     * writer that stays at its old number. {@code becoming} is whether the
     * copy is only now becoming the primary.
     */
    static long shardEpoch(ShardId shard, String allocation, long primaryTerm, boolean becoming, boolean again, BooleanSupplier stopped) {
        return shardEpoch(shard, allocation, primaryTerm, becoming, again, stopped, NAMED_WAIT_NANOS);
    }

    /** As {@link #shardEpoch(ShardId, String, long, boolean, boolean, BooleanSupplier)}, waiting up to {@code waitNanos}. */
    static long shardEpoch(ShardId shard, String allocation, long primaryTerm, boolean becoming, boolean again, BooleanSupplier stopped, long waitNanos) {
        ClusterService clusters = InfinoServices.clusterService();
        if (clusters == null) {
            return primaryTerm;
        }
        long deadline = System.nanoTime() + waitNanos;
        long pause = NAMED_POLL_MIN_NANOS;
        while (true) {
            ClusterState state = clusters.state();
            long epoch = shardEpoch(state, shard, allocation, becoming);
            if (epoch != NOT_YET_NAMED) {
                return epoch != NONE && again == false && everyNodeFences(state.nodes()) == false ? HELD_OFF : epoch;
            }
            if (stopped.getAsBoolean()) {
                throw new AlreadyClosedException("[infino] copy " + allocation + " of " + shard + " closes before a cluster state names it the shard's writer");
            }
            if (System.nanoTime() - deadline >= 0) {
                throw new IllegalStateException(
                    "[infino] cluster state " + state.version() + " does not name copy " + allocation + " of " + shard + " its primary: it does not take the table over"
                );
            }
            LockSupport.parkNanos(pause);
            pause = Math.min(pause * 2, NAMED_POLL_MAX_NANOS);
        }
    }

    /**
     * The epoch the copy of {@code shard} under {@code allocation} takes its
     * table over at, read from {@code state}, this node's latest applied
     * cluster state:
     *
     * <ul>
     * <li>the first of its version's two epochs ({@link #EPOCHS_PER_STATE}),
     * when it names the copy the shard's primary and the primary is not
     * moving, and the second, when it names the copy the target the primary
     * moves to. Every writer before this copy took the table over at an
     * earlier state's epoch, or at the first of this one's as the primary it
     * moves from; every writer after it is named only in later states.
     * <li>the first too, when the primary is moving to another node and the
     * copy is only now becoming the primary ({@code becoming}): one state may
     * promote it and move the shard on, and the copy it moves to takes
     * nothing over before the promotion is done, as its recovery waits for
     * this copy. Should that copy's node then lag behind the state read here,
     * its takeover is refused, and the move fails and is tried again.
     * <li>{@link #NONE}, for any other primary that is moving: the copy hands
     * the shard off and takes nothing over (the target writes what the table
     * lacks). An epoch it took now could pass the target's.
     * <li>{@link #NOT_YET_NAMED}, when it names the copy a replica, or does
     * not hold it: the copy is being promoted, or opened, in a state this
     * node has not finished applying (OpenSearch starts a shard's recovery
     * while it applies the state that assigns the shard, and makes that state
     * the node's only after). A copy that is not the shard's any more reads
     * the same, and no later state names it, so it takes nothing over.
     * </ul>
     */
    static long shardEpoch(ClusterState state, ShardId shard, String allocation, boolean becoming) {
        IndexRoutingTable index = state.routingTable().index(shard.getIndex());
        IndexShardRoutingTable copies = index == null ? null : index.shard(shard.id());
        if (allocation != null && copies != null) {
            ShardRouting primary = copies.primaryShard();
            if (primary != null && primary.allocationId() != null) {
                if (allocation.equals(primary.allocationId().getId())) {
                    return primary.relocating() && becoming == false ? NONE : state.version() * EPOCHS_PER_STATE;
                }
                if (primary.relocating() && allocation.equals(primary.allocationId().getRelocationId())) {
                    return state.version() * EPOCHS_PER_STATE + 1;
                }
            }
        }
        return NOT_YET_NAMED;
    }
}

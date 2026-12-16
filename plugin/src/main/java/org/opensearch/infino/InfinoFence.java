/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.core.index.Index;

/**
 * How a node that starts writing a proxy-mode index's table cuts off the
 * node that wrote it before. Every write a node commits to a table it took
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
 * with each commit of the epoch's writer. The epoch is the version of the
 * cluster state in which the node found itself the writer (it holds the
 * active primary of shard 0, under an allocation it had not written as).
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
 * ten states a second gets there after about 13 years.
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
 */
final class InfinoFence {

    /** No epoch: a writer that does not know which copy writes the table, and takes nothing over. */
    static final long NONE = 0L;

    /**
     * The node attribute a node whose build fences its writes carries, by
     * which the others tell it from a node of an earlier build: the version
     * a node reports is OpenSearch's, not the plugin's.
     */
    static final String NODE_ATTRIBUTE = "infino_fence";

    /** The value of {@link #NODE_ATTRIBUTE}: the major version of the manifest list a takeover leaves a table at. */
    static final String NODE_ATTRIBUTE_VALUE = "6";

    private InfinoFence() {}

    /**
     * Whether every node of {@code nodes} runs a build that fences its
     * writes, and so opens a table after a takeover. A node without the
     * plugin counts as one that does not: it is not known to.
     */
    static boolean everyNodeFences(DiscoveryNodes nodes) {
        for (DiscoveryNode node : nodes) {
            if (!node.getAttributes().containsKey(NODE_ATTRIBUTE)) {
                return false;
            }
        }
        return true;
    }

    /** The scope a table's writers of {@code index} commit under. */
    static String scope(Index index) {
        return index.getUUID();
    }
}

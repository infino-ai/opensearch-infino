/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;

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
 * writes the index's table, the epoch is the version of the cluster state in which the node found itself the writer (it holds the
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
 * until the version passes the epoch the table holds.
 *
 * <p>A table on a hosted account keeps no tokens: its writes carry none and
 * are not fenced.
 *
 * <p>In default mode each shard writes its own table, through its primary
 * ({@link InfinoEngine}). The primary takes the table over as it starts
 * taking the shard's writes: on a promotion and on a start from its store,
 * before it writes the history the table may lack, and on a copy that moved
 * here, before its first commit. The epoch is the shard's primary term,
 * which OpenSearch raises on every promotion, so a primary that was paused
 * and replaced holds a lower one; a move keeps the term, and the copy that
 * moved here goes on past the numbers of the copy it moved from. The scope
 * is the index's UUID and the shard's number.
 */
final class InfinoFence {

    /** No epoch: a writer that does not know which copy writes the table, and takes nothing over. */
    static final long NONE = 0L;

    private InfinoFence() {}

    /** The scope a table's writers of {@code index} commit under. */
    static String scope(Index index) {
        return index.getUUID();
    }

    /** The scope the primaries of default-mode {@code shard} commit to its table under. */
    static String scope(ShardId shard) {
        return shard.getIndex().getUUID() + "/" + shard.id();
    }
}

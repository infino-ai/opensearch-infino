/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.core.index.Index;

/**
 * How a node that starts writing a proxy-mode index's table cuts off the
 * node that wrote it before. Every write a node commits to a table it took
 * over carries an idempotency token, {@code Fence{scope, seq}}, whose number
 * rises with each commit, and the table refuses a commit whose number is
 * below the highest it holds for the scope. A node that takes the writes
 * over first commits nothing under a number above every number of the
 * writers before it ({@link InfinoNative#takeOver}); from then on every
 * commit of an earlier writer is refused, so a node that lost the role
 * without knowing it (paused, or cut off from the cluster with an old
 * cluster state) gets an error instead of committing late over the new
 * writer's commits.
 *
 * <p>The bridge numbers the commits: an epoch in the high bits, and a
 * counter in the low bits, which rises with each commit of the epoch's
 * writer. The epoch is the version of the cluster state in which the node
 * found itself the writer (it holds the active primary of shard 0). A proxy
 * index's writes do not go through the shard, so a relocation has no
 * hand-off and keeps the primary term; the cluster state version rises
 * across the whole cluster, so the node that became the writer later always
 * holds the higher epoch, and a node that wakes with an old cluster state
 * holds an old one.
 *
 * <p>The scope is the index's UUID. An index made again over a kept table
 * (one named with {@code index.infino.table}, or an index the registry made
 * again on a new cluster) has a new UUID, so its writers start a scope of
 * their own rather than below the old index's cluster state versions. That
 * leaves a writer of the old index, should one still run, uncut by the new
 * index's writers: the old index is gone by then, and its copies with it.
 */
final class InfinoFence {

    /** No epoch: a writer that does not know which copy writes the table, and takes nothing over. */
    static final long NONE = 0L;

    private InfinoFence() {}

    /** The scope a table's writers of {@code index} commit under. */
    static String scope(Index index) {
        return index.getUUID();
    }
}

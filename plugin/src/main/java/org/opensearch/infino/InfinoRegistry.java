/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Pointer;

import org.apache.logging.log4j.Logger;
import org.opensearch.action.admin.indices.alias.Alias;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.AbstractScopedSettings;
import org.opensearch.common.settings.IndexScopedSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.index.Index;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.gateway.GatewayService;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * The indices, kept beside their tables so a fresh cluster gets them back.
 *
 * <p>A node is stateless: nothing it needs survives in the cluster. The
 * tables are on the hosted service or the customer's bucket, and so is this
 * registry, one row per Infino-backed index with its settings, mapping and
 * aliases as the cluster last held them. When a cluster comes up with no
 * index of its own, the elected cluster manager reads the registry and
 * creates every index it names, with the same shape; its table, named by the
 * index, is found by name, so the rows are there before the first request.
 * Cluster state is a cache of this, rebuilt at boot, never the source.
 * Until an index is back, no client may create it, or one of its aliases,
 * over its table ({@link InfinoRestoreGateActionFilter}).
 *
 * <p>A shard-mode index comes back marked {@link InfinoPlugin#INFINO_REBUILT}:
 * its Lucene skeleton lived on the old node, and the new one starts empty
 * over a table that already holds rows.
 *
 * <p>The manager records an index whenever its metadata moves (created, a
 * field mapped, an alias added); the node that deletes an index deletes its
 * row. That delete runs after the index delete is acknowledged, and can fail
 * or be cut short by a stop: so a row records its index's UUID, and a restore
 * never brings back an index the cluster's own graveyard says it deleted
 * ({@link Outcome#DELETED}). The security plugin's configuration index and Dashboards' saved
 * objects come back the same way, so a fresh node needs neither
 * {@code securityadmin} nor a saved-objects migration.
 *
 * <p>A row can also come from outside the cluster: a loader that writes a
 * table in this shape writes its index's row beside it (a load of a Lucene
 * index's snapshot into such a table does), and
 * {@code POST /_plugins/_infino/account/indices} creates it on a running
 * cluster, as a fresh one would at boot ({@link #restore}). Such a loader
 * may register the cluster state its source held besides the indices too,
 * one row per item, which that call applies first ({@link InfinoClusterState}).
 */
final class InfinoRegistry {

    private static final Logger log = InfinoLog.getLogger(InfinoRegistry.class);

    /** The registry table, in the same database as the indices' tables. */
    static final String TABLE = "os_index";
    /**
     * What the registry table is declared from: a row is read back by its id
     * and source alone, so no field of it gets a column. With one for every
     * path of every index's settings and mapping, the table would grow
     * hundreds wide, and each row written would rewrite their statistics.
     */
    static final String TABLE_MAPPING = "{\"dynamic\":false}";

    /**
     * Index settings the cluster assigns at creation and refuses on a create
     * request. Whether an index was free to take its table is among them: an
     * index brought back is stamped afresh against the indices then live.
     */
    private static final Set<String> CLUSTER_OWNED_SETTINGS = Set.of(
        IndexMetadata.SETTING_INDEX_UUID,
        IndexMetadata.SETTING_CREATION_DATE,
        IndexMetadata.SETTING_VERSION_CREATED,
        IndexMetadata.SETTING_VERSION_UPGRADED,
        IndexMetadata.SETTING_INDEX_PROVIDED_NAME,
        IndexMetadata.SETTING_HISTORY_UUID,
        InfinoPlugin.INFINO_TABLE_CLAIMED.getKey()
    );

    /** The key of a row that records the metadata version of its index as the cluster held it. */
    private static final String VERSION = "version";
    /** The version of a row that records none (a loader's may not). */
    private static final long UNVERSIONED = -1L;
    /**
     * The key of a row that records the UUID of the index it was written for
     * (a loader's may not). A restore matches it against the cluster's index
     * graveyard, so it never recreates that very index once it was deleted.
     */
    private static final String INDEX_UUID = "uuid";

    /** The metadata version of each index as last recorded, so a state that moved nothing writes nothing. */
    private static final Map<String, Long> recorded = new ConcurrentHashMap<>();
    /** Indices whose metadata moved and are not yet recorded, by name; the latest metadata wins. */
    private static final Map<String, IndexMetadata> pending = new ConcurrentHashMap<>();
    /** The indices the drain under way took from {@link #pending} and has not finished writing. */
    private static final Set<String> writing = ConcurrentHashMap.newKeySet();
    /** How many writes of each index's row have failed in a row, for how long to wait before the next. */
    private static final Map<String, Integer> failures = new ConcurrentHashMap<>();
    /** When each row whose write failed may be tried again ({@link System#nanoTime}); a drain before then leaves it pending. */
    private static final Map<String, Long> retryAt = new ConcurrentHashMap<>();
    /** The rows with a retry scheduled: one each, however often a row fails meanwhile. */
    private static final Set<String> scheduled = ConcurrentHashMap.newKeySet();
    /**
     * The indices whose row a delete has not removed yet, with how many
     * deletes of it have failed in a row. A delete the service turns away
     * (its request rate) or does not answer returns a code rather than
     * throwing; the row it leaves would bring the index back at the next
     * boot or change of manager, so it is tried again as a failed write is.
     */
    private static final Map<String, Integer> unremoved = new ConcurrentHashMap<>();
    /** The indices with a retry of their row's delete scheduled: one each. */
    private static final Set<String> removalScheduled = ConcurrentHashMap.newKeySet();
    /** The wait before a failed row is written again; each further failure doubles it. */
    static final TimeValue FIRST_RETRY_DELAY = TimeValue.timeValueSeconds(1);
    /** The longest wait between tries of a row that keeps failing. */
    static final TimeValue MAX_RETRY_DELAY = TimeValue.timeValueMinutes(1);
    /**
     * How long a drain waits after the metadata moves, so the indices that
     * move meanwhile are written with it, in one commit. A burst of index
     * creates moves the metadata a few times per index (created, a shard
     * started, a field mapped); drained at once, each move is a commit of its
     * own. A read of the registry drains first, so it never waits for this.
     */
    static final TimeValue DRAIN_DELAY = TimeValue.timeValueSeconds(1);
    /** The wait {@link #drainSoon} uses: {@link #DRAIN_DELAY}, shorter in tests. */
    private static volatile TimeValue drainDelay = DRAIN_DELAY;
    /**
     * The longest a node's stop waits for the registry write: a drain already
     * under way, then its own. The same 10 s OpenSearch gives its pools' tasks
     * when the node closes ({@code Node#close} calls
     * {@code ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS)}) before it
     * interrupts them. A write to a slow or unreachable service would
     * otherwise hold the stop for as long as it hangs.
     */
    static final TimeValue STOP_WAIT = TimeValue.timeValueSeconds(10);
    /** The wait {@link #drainOnStop} uses: {@link #STOP_WAIT}, shorter in tests. */
    private static volatile TimeValue stopWait = STOP_WAIT;
    /** Whether a drain is scheduled and has not started: one at a time, however often the metadata moves meanwhile. */
    private static final AtomicBoolean drainScheduled = new AtomicBoolean();
    /**
     * Failures in a row before one is logged as a warning: on the hosted
     * service the first tries after the registry table is created can miss
     * it for a moment, and the next try finds it.
     */
    private static final int WARN_AFTER_FAILURES = 3;
    /**
     * The most rows one registry write carries; a drain of more writes them in
     * runs of this many. Bounds the id list of the count that comes first and
     * of the replace.
     */
    static final int MAX_ROWS_PER_WRITE = 256;
    /** The rows one write carries: {@link #MAX_ROWS_PER_WRITE}, lower in tests. */
    private static volatile int rowsPerWrite = MAX_ROWS_PER_WRITE;
    /** Whether the registry table has been declared on the connection; set only once a declaration succeeds. */
    private static final AtomicBoolean declared = new AtomicBoolean();
    /** Whether a call that reads the registry back has waited out the read window since the table was declared. */
    private static final AtomicBoolean settled = new AtomicBoolean();
    /**
     * Whether this node's read of the registry to restore the indices is
     * under way, or failed and waits to be tried again. A node that stops
     * being the elected manager while its read waits lets it go, and reads
     * again when it is elected again ({@link #onClusterChanged}).
     */
    private static final AtomicBoolean reading = new AtomicBoolean();
    /**
     * Whether this node has read the registry to restore the indices it
     * names since it started. Until then, the elected manager cannot tell
     * which names a client must not create ({@link #admission}).
     */
    private static final AtomicBoolean restoreRead = new AtomicBoolean();
    /**
     * How many states this node has applied while it was not the elected
     * manager. Each one forgets what this node read of the registry
     * ({@link #restoreRead}, {@link #unrestored}), so that it reads the
     * registry again once it is elected again; a read begun before the latest
     * such state may be stale, and does not count as read nor note what it
     * could not restore. Changed, and checked against, under its own lock.
     */
    private static final AtomicLong notManagerStates = new AtomicLong();
    /**
     * The names a restore under way is about to create, each to its index:
     * the index's own name and every alias its row gives it. A client that
     * creates one of them first (a write auto-creating it, or an explicit
     * create) would put a fresh index, with a mapping of its own, over the
     * table the registry's index already fills.
     */
    private static final Map<String, String> restoring = new ConcurrentHashMap<>();
    /**
     * The indices this node's restore could not create while it is the
     * elected manager, each with why: their tables still hold their rows, so
     * a client must not create a fresh index of that name over one.
     */
    private static final Map<String, String> unrestored = new ConcurrentHashMap<>();
    /**
     * The cause a restore's create carries, which {@link #admission} lets
     * through: it travels with the request to the elected manager, whichever
     * node runs the restore, and names the restore in the manager's log.
     */
    static final String RESTORE_CAUSE = "infino registry restore";
    /** How a restore creates an index: {@link InfinoClient#createIndex}, but in a unit test. */
    private static volatile BiConsumer<CreateIndexRequest, ActionListener<Void>> creator = InfinoClient::createIndex;

    private InfinoRegistry() {}

    /**
     * Every state the elected manager applies: once the state is recovered,
     * rebuild what the registry names and the cluster lacks (until this node
     * has read the registry since it was last elected, and not while a read is
     * under way or waits to be tried again), then record every Infino-backed
     * index whose metadata moved, and remove the row of every one deleted
     * ({@link #forgetDeleted}).
     * The engine is written on the generic pool, never on the applier.
     */
    static void onClusterChanged(ClusterChangedEvent event) {
        ClusterState state = event.state();
        if (!state.nodes().isLocalNodeElectedClusterManager()) {
            // Only the elected manager judges creates. What this node read of the registry, and
            // failed to restore, while it was the manager may be stale by the time it is elected
            // again: it forgets both, and reads the registry again then, which refills them (the
            // restore skips the indices the cluster has).
            forgetRead();
            return;
        }
        if (state.blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK)) {
            return;
        }
        ThreadPool threadPool = InfinoServices.threadPool();
        if (threadPool == null) {
            return;
        }
        forgetDeleted(event, threadPool);
        // Not once per node life: a node elected again reads the registry again.
        boolean first = !restoreRead.get() && reading.compareAndSet(false, true);
        if (first) {
            // Taken here, on the applier: a state that elects another node is applied after this one.
            long term = notManagerStates.get();
            threadPool.generic().execute(() -> rebuild(state, 0, term));
        } else if (!event.metadataChanged()) {
            return;
        }
        queueMoved(state.metadata(), threadPool);
    }

    /**
     * Remove the row of every Infino-backed index the state deleted, on the
     * generic pool. The node that deletes a shard of the index removes the
     * row too, but only a shard that started has a store whose delete it
     * sees: an index whose shard never started (its engine failed, or it was
     * never allocated) is deleted with no such node, and its row would bring
     * it back at the next boot or change of manager. An index created again
     * under the name before the removal runs keeps its row.
     */
    static void forgetDeleted(ClusterChangedEvent event, ThreadPool threadPool) {
        Metadata before = event.previousState().metadata();
        for (Index index : event.indicesDeleted()) {
            IndexMetadata md = before.index(index);
            if (md == null || !md.getSettings().getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false)) {
                continue;
            }
            String name = index.getName();
            threadPool.generic().execute(() -> {
                ClusterService clusterService = InfinoServices.clusterService();
                if (clusterService == null || !clusterService.state().metadata().hasIndex(name)) {
                    forget(name);
                }
            });
        }
    }

    /**
     * Queue every Infino-backed index of {@code metadata} whose metadata moved
     * since it was last recorded, and drain them soon ({@link #drainSoon}).
     */
    static void queueMoved(Metadata metadata, ThreadPool threadPool) {
        boolean any = false;
        for (IndexMetadata md : metadata.indices().values()) {
            if (!md.getSettings().getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false)) {
                continue;
            }
            if (!InfinoPlugin.tables().owns(md, metadata)) {
                // Named onto a table another index backs (or the registry's own): it is
                // refused, and a fresh cluster must not bring it back over that table.
                continue;
            }
            Long last = recorded.get(md.getIndex().getName());
            if (last == null || last != md.getVersion()) {
                pending.put(md.getIndex().getName(), md);
                any = true;
            }
        }
        if (any) {
            drainSoon(threadPool);
        }
    }

    /**
     * Drain after {@link #DRAIN_DELAY}, on the generic pool, unless a drain is
     * already scheduled. A node that is stopping drops a delayed task, so a
     * stop drains on its own ({@link #drainOnStop}).
     */
    static void drainSoon(ThreadPool threadPool) {
        if (drainScheduled.compareAndSet(false, true)) {
            try {
                threadPool.schedule(() -> {
                    // Cleared first: what moves while this drain runs schedules the next.
                    drainScheduled.set(false);
                    drain();
                }, drainDelay, ThreadPool.Names.GENERIC);
            } catch (RuntimeException e) {
                // Not scheduled (the pool is shutting down, say): the next move, read or stop drains.
                drainScheduled.set(false);
                log.debug("[infino] the registry drain could not be scheduled", e);
            }
        }
    }

    /**
     * Write what is pending before the node stops, on the stopping thread: the
     * drain {@link #drainSoon} scheduled is dropped with the node's other
     * delayed tasks, and a single node that starts fresh from the registry
     * would come up without an index created, or with a mapping changed, just
     * before the stop. A row waiting out a failed write's delay is tried too,
     * once. A drain already running holds the drain's lock, so the stop waits
     * for it, and tries again what it failed to write; whether pending is
     * empty is asked only under that lock. Only the elected manager writes; a
     * failure is logged, not thrown, so the stop goes on.
     *
     * <p>Any node also tries once more to delete the row of each deleted
     * index whose delete failed: its retry is a delayed task too, and is
     * dropped with the others.
     *
     * <p>The stop waits at most {@link #STOP_WAIT} for all of this. What is not
     * written by then is logged and left to the drain, which goes on writing
     * after the stop returns; the next manager writes every index it holds
     * when it starts, but a cluster that comes up from the registry alone
     * comes up without those rows.
     */
    static void drainOnStop() {
        boolean manager = electedManager();
        if (!manager && unremoved.isEmpty()) {
            return;
        }
        if (!drainedWithin(stopWait, manager)) {
            return;
        }
        if (manager && !pending.isEmpty()) {
            log.warn("[infino] {} registry rows were not written before the node stopped: {}", pending.size(), pending.keySet());
        }
        if (!unremoved.isEmpty()) {
            log.warn(
                "[infino] {} deleted indices were not removed from the registry before the node stopped: {}",
                unremoved.size(),
                new TreeSet<>(unremoved.keySet())
            );
        }
    }

    /**
     * Run the stop's drain (the retried row deletes, then the writes, on the
     * elected {@code manager} only) and wait for it at most {@code wait};
     * whether it finished. If it did not, the rows not yet written are logged. With no
     * pool to run it on (no node, or a pool shutting down), it runs on this
     * thread, unbounded.
     */
    private static boolean drainedWithin(TimeValue wait, boolean manager) {
        Runnable stopDrain = () -> {
            for (String name : new ArrayList<>(unremoved.keySet())) {
                try {
                    removeAgain(name);
                } catch (RuntimeException e) {
                    log.warn("[infino] index {} could not be removed from the registry before the node stopped", name, e);
                }
            }
            if (!manager) {
                return;
            }
            try {
                drain(true);
            } catch (RuntimeException e) {
                log.warn("[infino] the registry could not be written before the node stopped", e);
            }
        };
        ThreadPool threadPool = InfinoServices.threadPool();
        Future<?> done = null;
        if (threadPool != null) {
            try {
                // On another thread, so the stop can give up waiting: a synchronized drain cannot time out,
                // and this bounds the stop's own write too, while every other drain keeps the lock as it is.
                done = threadPool.generic().submit(stopDrain);
            } catch (RejectedExecutionException e) {
                log.debug("[infino] the registry drain could not be handed to the generic pool; draining on the stopping thread", e);
            }
        }
        if (done == null) {
            stopDrain.run();
            return true;
        }
        try {
            done.get(wait.millis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException e) {
            Set<String> unwritten = unwritten();
            log.warn(
                "[infino] the registry write did not finish within {} of the node stopping; {} registry rows were not written: {}",
                wait,
                unwritten.size(),
                unwritten
            );
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            Set<String> unwritten = unwritten();
            log.warn(
                "[infino] the stop was interrupted while waiting for the registry write; {} registry rows were not written: {}",
                unwritten.size(),
                unwritten
            );
            return false;
        } catch (ExecutionException e) {
            log.warn("[infino] the registry could not be written before the node stopped", e.getCause());
            return true;
        }
    }

    /** The rows not yet written, in name order: those pending, and those the drain under way has yet to write. */
    private static Set<String> unwritten() {
        Set<String> unwritten = new TreeSet<>(pending.keySet());
        unwritten.addAll(writing);
        return unwritten;
    }

    /**
     * Write every index whose metadata moved since it was last recorded, as
     * the cluster holds it now; a row waiting out a failed write's delay
     * stays pending until then. Called from the generic pool after a state
     * applies, and by every read of the registry first, so a read on the
     * elected manager sees the state it has seen. A read on another node may
     * miss a row for up to {@link #DRAIN_DELAY}: only the manager writes.
     */
    private static void drain() {
        drain(false);
    }

    /** {@link #drain()}, also writing the rows waiting out a failed write's delay when {@code evenWaiting}. */
    private static synchronized void drain(boolean evenWaiting) {
        long now = System.nanoTime();
        List<IndexMetadata> due = new ArrayList<>();
        for (String name : new ArrayList<>(pending.keySet())) {
            Long at = retryAt.get(name);
            if (!evenWaiting && at != null && at - now > 0) {
                continue;
            }
            IndexMetadata md = pending.remove(name);
            if (md != null) {
                due.add(md);
                writing.add(name);
            }
        }
        try {
            writeDue(due);
        } finally {
            writing.clear();
        }
    }

    /** Write {@code due}, taken from {@link #pending} by {@link #drain(boolean)}, in groups of {@link #rowsPerWrite}. */
    private static void writeDue(List<IndexMetadata> due) {
        for (int from = 0; from < due.size(); from += rowsPerWrite) {
            if (!electedManager()) {
                // The elected manager records every index from its own state; what
                // this node queued while it was the manager may be older than that.
                // Asked before each write, as the node can lose the election mid-drain.
                pending.clear();
                failures.clear();
                retryAt.clear();
                return;
            }
            // Read as the cluster holds each index just before its group is written, so an
            // index deleted while an earlier group was written is not written back.
            List<IndexMetadata> slice = due.subList(from, Math.min(due.size(), from + rowsPerWrite));
            List<IndexMetadata> group = new ArrayList<>();
            for (IndexMetadata md : slice) {
                IndexMetadata current = current(md);
                if (current == null) {
                    String name = md.getIndex().getName();
                    failures.remove(name);
                    retryAt.remove(name);
                    log.debug("[infino] index {} is gone; its registry row is not written", name);
                    continue;
                }
                group.add(current);
            }
            if (!group.isEmpty()) {
                record(group);
            }
            // This group is done: written, gone, or pending again for a retry.
            for (IndexMetadata md : slice) {
                writing.remove(md.getIndex().getName());
            }
        }
    }

    /**
     * Write the index's row: its settings, mapping and aliases as the cluster
     * holds them, replacing the row it had. A write that fails is tried again
     * later ({@link #retryDelay}) for as long as the index lives: a node that
     * starts from the registry would otherwise come up without the index.
     */
    static void record(IndexMetadata md) {
        record(List.of(md));
    }

    /**
     * Write the rows of {@code indices} together, as {@link #record(IndexMetadata)}
     * writes one: one count of the rows they hold and one append for all of
     * them, rather than one of each per index ({@link #write(Map)} says what
     * else a write may take). Each table commit rewrites the
     * table's newest manifest part whole, so a burst of index creates written
     * one row at a time costs a commit, and a rewrite of that part, per index.
     * A row the write refuses is tried again on its own schedule; the rest are
     * recorded.
     */
    private static void record(List<IndexMetadata> indices) {
        Map<String, String> rows = new LinkedHashMap<>();
        Map<String, IndexMetadata> byName = new LinkedHashMap<>();
        for (IndexMetadata md : indices) {
            String name = md.getIndex().getName();
            try {
                rows.put(name, rowOf(md));
                byName.put(name, md);
            } catch (Exception e) {
                failed(md, e);
            }
        }
        if (rows.isEmpty()) {
            return;
        }
        Map<String, String> refused;
        try {
            refused = write(rows);
        } catch (Exception e) {
            for (IndexMetadata md : byName.values()) {
                failed(md, e);
            }
            return;
        }
        for (IndexMetadata md : byName.values()) {
            String name = md.getIndex().getName();
            String reason = refused.get(name);
            if (reason != null) {
                failed(md, new IllegalStateException(reason));
                continue;
            }
            recorded.put(name, md.getVersion());
            failures.remove(name);
            retryAt.remove(name);
        }
    }

    /** {@code md}'s row was not written: try it again after a delay that grows with each failure in a row. */
    private static void failed(IndexMetadata md, Exception e) {
        String name = md.getIndex().getName();
        int failed = failures.merge(name, 1, Integer::sum);
        TimeValue delay = retryDelay(failed);
        retryAt.put(name, System.nanoTime() + delay.nanos());
        // Metadata queued since this write began is newer, and wins.
        pending.putIfAbsent(name, md);
        if (failed < WARN_AFTER_FAILURES) {
            log.debug("[infino] index {} could not be recorded in the registry; trying again in {}", name, delay, e);
        } else {
            log.warn("[infino] index {} could not be recorded in the registry ({} tries); trying again in {}", name, failed, delay, e);
        }
        retryIn(name, delay);
    }

    /**
     * How long to wait before writing a row again after {@code failed}
     * failures in a row: {@link #FIRST_RETRY_DELAY}, doubled for each failure
     * after the first, at most {@link #MAX_RETRY_DELAY}.
     */
    static TimeValue retryDelay(int failed) {
        long first = FIRST_RETRY_DELAY.millis();
        long max = MAX_RETRY_DELAY.millis();
        int doublings = Math.min(Math.max(failed - 1, 0), 30);
        return TimeValue.timeValueMillis(Math.min(max, first << doublings));
    }

    /**
     * Try {@code name}'s row again after {@code delay}, on the generic pool,
     * unless a retry of it is already scheduled.
     */
    private static void retryIn(String name, TimeValue delay) {
        ThreadPool threadPool = InfinoServices.threadPool();
        if (threadPool == null) {
            return; // no node: the next state applied, or the next read of the registry, writes it
        }
        if (scheduled.add(name)) {
            threadPool.schedule(() -> retry(name), delay, ThreadPool.Names.GENERIC);
        }
    }

    /** A scheduled retry of {@code name}'s row: write what is due, and schedule the row again if it is still waiting. */
    private static void retry(String name) {
        scheduled.remove(name);
        drain();
        Long at = retryAt.get(name);
        if (at != null && pending.containsKey(name)) {
            retryIn(name, TimeValue.timeValueNanos(Math.max(0, at - System.nanoTime())));
        }
    }

    /** Whether this node is the elected cluster manager, the one node that writes the registry's rows; true with no node. */
    private static boolean electedManager() {
        ClusterService clusterService = InfinoServices.clusterService();
        return clusterService == null || clusterService.state().nodes().isLocalNodeElectedClusterManager();
    }

    /**
     * {@code md}'s index as the cluster holds it now, or null once it is gone
     * (or another index has since been created under its name).
     */
    private static IndexMetadata current(IndexMetadata md) {
        ClusterService clusterService = InfinoServices.clusterService();
        if (clusterService == null) {
            return md;
        }
        IndexMetadata now = clusterService.state().metadata().index(md.getIndex().getName());
        return now != null && now.getIndexUUID().equals(md.getIndexUUID()) ? now : null;
    }

    /**
     * Write the registry row {@code id} with {@code source}. A row the
     * registry holds under the id is replaced in the same mutation as the
     * append; a first row is appended. The engine's update replaces only what
     * it matches, one row for one, so the rows are counted first. Two writers
     * registering at once (a loader's parts) can leave two rows, which a
     * replace of one refuses: those rows go, and one is appended.
     */
    static void write(String id, String source) {
        String refused = write(Map.of(id, source)).get(id);
        if (refused != null) {
            throw new IllegalStateException(refused);
        }
    }

    /**
     * Write every row of {@code rows} (source by id), as {@link #write(String, String)}
     * writes one, in one count and one append: the rows that replace one
     * already held and those that are new go in one call. Returns why the
     * table refused each row it did not take, by id. A call that fails
     * throws, and may have written part of it: an id held twice is deleted
     * in a commit of its own before the append, and the bridge may replace
     * the held rows and append the new ones as two steps. Writing the same
     * rows again is safe, as each write counts the rows held first.
     */
    static Map<String, String> write(Map<String, String> rows) {
        declareToRead();
        List<String> ids = new ArrayList<>(rows.keySet());
        Map<String, Long> held = heldRows(ids);
        String[] doubled = ids.stream().filter(id -> held.getOrDefault(id, 0L) > 1).toArray(String[]::new);
        if (doubled.length > 0) {
            InfinoNative.deleteOsids(TABLE, doubled, doubled.length);
        }
        List<String> replaced = ids.stream().filter(id -> held.getOrDefault(id, 0L) == 1).toList();
        List<String> sources = ids.stream().map(rows::get).toList();
        Pointer prepared = InfinoNative.prepare(TABLE, ids, sources);
        // The registry's rows are the node's own bookkeeping: no client conditions a write on them.
        InfinoNative.PreparedResult result = InfinoNative.appendPrepared(TABLE, List.of(prepared), replaced, null);
        Map<String, String> refused = new LinkedHashMap<>();
        for (InfinoNative.PreparedFailure failure : result.failed()) {
            // One batch: each failure names its row by its place in it.
            refused.putIfAbsent(ids.get(failure.index()), failure.reason());
        }
        return refused;
    }

    /** How many rows the registry holds under each of {@code ids}; an id it holds none under is left out. */
    private static Map<String, Long> heldRows(List<String> ids) {
        StringBuilder in = new StringBuilder();
        for (String id : ids) {
            if (in.length() > 0) {
                in.append(", ");
            }
            in.append(InfinoQueryTranslator.literal(id));
        }
        List<Map<String, Object>> counted = InfinoNative.sqlRows(
            "SELECT "
                + InfinoQueryTranslator.OSID
                + ", count(*) AS held FROM "
                + InfinoQueryTranslator.quoteIdent(TABLE)
                + " WHERE "
                + InfinoQueryTranslator.OSID
                + " IN ("
                + in
                + ") GROUP BY "
                + InfinoQueryTranslator.OSID
        );
        Map<String, Long> held = new HashMap<>();
        for (Map<String, Object> row : counted) {
            if (row.get(InfinoQueryTranslator.OSID) instanceof String id && row.get("held") instanceof Number n) {
                held.put(id, n.longValue());
            }
        }
        return held;
    }

    /**
     * The index is gone: so is its row. Nothing of it is left to write; a
     * delete that fails is tried again later ({@link #retryDelay}).
     */
    static void forget(String name) {
        pending.remove(name);
        recorded.remove(name);
        failures.remove(name);
        retryAt.remove(name);
        remove(name);
    }

    /**
     * Delete {@code name}'s row. A delete that throws, or that the service
     * turns away or does not answer, is logged and tried again after a delay
     * that grows with each failure in a row; only a delete that succeeds
     * ends the retries.
     */
    private static void remove(String name) {
        Exception error;
        try {
            // A delete reads nothing back: no wait for the read window, which
            // would hold the cluster applier thread this runs on.
            declare();
            int rc = InfinoNative.deleteOsids(TABLE, new String[] { name }, 1);
            if (rc == 0) {
                unremoved.remove(name);
                return;
            }
            error = InfinoNative.deleteFailed(TABLE, 1, rc);
        } catch (Exception e) {
            error = e;
        }
        int failed = unremoved.merge(name, 1, Integer::sum);
        TimeValue delay = retryDelay(failed);
        log.warn("[infino] index {} could not be removed from the registry ({} tries); trying again in {}", name, failed, delay, error);
        removeIn(name, delay);
    }

    /**
     * Try the delete of {@code name}'s row again after {@code delay}, on the
     * generic pool, unless a retry of it is already scheduled.
     */
    private static void removeIn(String name, TimeValue delay) {
        ThreadPool threadPool = InfinoServices.threadPool();
        if (threadPool == null) {
            return; // no node: the next delete of the index's shard tries it again
        }
        if (removalScheduled.add(name)) {
            try {
                threadPool.schedule(() -> removeAgain(name), delay, ThreadPool.Names.GENERIC);
            } catch (Exception e) {
                // The pool is closing with the node: the next delete of the index's shard tries it again.
                removalScheduled.remove(name);
                log.debug("[infino] the removal of index {} from the registry could not be scheduled again", name, e);
            }
        }
    }

    /**
     * A scheduled retry of the delete of {@code name}'s row. An index created
     * again under the name meanwhile owns the row now: its row is not deleted.
     */
    private static void removeAgain(String name) {
        removalScheduled.remove(name);
        if (!unremoved.containsKey(name)) {
            return;
        }
        ClusterService clusterService = InfinoServices.clusterService();
        boolean taken = clusterService != null && clusterService.state().metadata().hasIndex(name);
        if (taken || recorded.containsKey(name) || pending.containsKey(name) || writing.contains(name)) {
            unremoved.remove(name);
            return;
        }
        remove(name);
    }

    /** The registry's rows: one object per recorded index, by name, after what moved is written. */
    static List<Map<String, Object>> rows() {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Map.Entry<String, String> row : sources().entrySet()) {
            // The cluster state a loader registered beside the indices is no index.
            if (!InfinoClusterState.isClusterRow(row.getKey())) {
                rows.add(InfinoNative.object(row.getValue()));
            }
        }
        return rows;
    }

    /**
     * The source of every row of the registry by its id, one per id, after
     * what moved is written. Two writers registering one id at once (a
     * loader's parts) can leave two rows under it until the next write of the
     * row makes them one; of two, every read takes the same one
     * ({@link #later}), whatever order the table returns them in.
     */
    static Map<String, String> sources() {
        Map<String, String> byId = new LinkedHashMap<>();
        for (Map<String, Object> row : rawRows()) {
            Object source = row.get(InfinoQueryTranslator.SOURCE);
            Object id = row.get(InfinoQueryTranslator.OSID);
            if (source != null && id != null) {
                byId.merge(id.toString(), source.toString(), InfinoRegistry::later);
            }
        }
        return byId;
    }

    /**
     * Of two rows under one id, the one recording the later metadata version
     * of its index, and of two recording the same (or none), the greater
     * source: a choice every read makes alike.
     */
    static String later(String a, String b) {
        long va = version(a);
        long vb = version(b);
        if (va != vb) {
            return va > vb ? a : b;
        }
        return a.compareTo(b) >= 0 ? a : b;
    }

    /** The metadata version a row records, or {@link #UNVERSIONED}. */
    private static long version(String source) {
        return InfinoNative.object(source).get(VERSION) instanceof Number n ? n.longValue() : UNVERSIONED;
    }

    /** Every row of the registry table, each its id and source, after what moved is written. */
    static List<Map<String, Object>> rawRows() {
        drain();
        declareToRead();
        return InfinoNative.sqlRows(
            "SELECT " + InfinoQueryTranslator.OSID + ", " + InfinoQueryTranslator.SOURCE + " FROM " + InfinoQueryTranslator.quoteIdent(TABLE)
        );
    }

    /** What became of a registered index when the registry was restored. */
    enum Outcome {
        /** The cluster lacked it, and it was created from its row. */
        CREATED,
        /** The cluster already has an index or an alias of that name. */
        PRESENT,
        /** Its row could not be read as a create request, or the create failed. */
        FAILED,
        /** The cluster deleted that very index after its row was written: the row is removed, and the index is not created. */
        DELETED
    }

    /** Why a restore leaves out an index the cluster deleted ({@link Outcome#DELETED}). */
    static final String DELETED_REASON = "this cluster deleted the index after its registry row was written";

    /** One registered index, what became of it, and why when it failed. */
    record Restored(String name, Outcome outcome, String reason) {}

    /**
     * Create every index the registry names that the cluster lacks, one after
     * another: at boot, and again each time this node is elected again. A
     * registry that cannot be read is read again later ({@link #retryDelay}),
     * as long as this node is the elected manager: until it is, the manager
     * holds back every index create of an Infino-backed index
     * ({@link #admission}), and the indices are not back. A node that is no
     * longer the manager when the read is due lets it go, and reads again once
     * it is elected again.
     */
    static void rebuild(ClusterState state) {
        reading.set(true);
        rebuild(state, 0, notManagerStates.get());
    }

    /** {@link #rebuild} after {@code failedBefore} failed reads, in the term {@code term} ({@link #notManagerStates}). */
    private static void rebuild(ClusterState state, int failedBefore, long term) {
        restore(state, null, term, ActionListener.wrap(restored -> {
            reading.set(false);
            long created = restored.stream().filter(r -> r.outcome() == Outcome.CREATED).count();
            if (created == 0 && restored.stream().noneMatch(r -> r.outcome() == Outcome.FAILED)) {
                log.info("[infino] the registry names {} indices, all present", restored.size());
            } else {
                log.info("[infino] rebuilt {} of the {} indices the registry names", created, restored.size());
            }
            // A read this node lost the election during counts for nothing: elected again meanwhile,
            // the state that elected it found this read under way and did not start one.
            readIfElected(0);
        }, e -> {
            int failed = failedBefore + 1;
            TimeValue delay = retryDelay(failed);
            log.warn(
                "[infino] the registry could not be read; the indices are not rebuilt and index creation {}; reading it again in {}",
                InfinoStorageIdentity.unshared() ? "goes on, as this node does not see the cluster's storage" : "waits",
                delay,
                e
            );
            ThreadPool threadPool = InfinoServices.threadPool();
            if (threadPool == null) {
                reading.set(false);
                return;
            }
            try {
                threadPool.schedule(() -> readAgain(failed), delay, ThreadPool.Names.GENERIC);
            } catch (RuntimeException notScheduled) {
                // Not scheduled (the node is stopping, say): the next state this node applies as manager reads again.
                reading.set(false);
                log.debug("[infino] the registry read could not be scheduled again", notScheduled);
            }
        }));
    }

    /**
     * Read the registry again after {@code failed} failed reads, if this node
     * is still the elected manager. Otherwise let the read go: the node that
     * is the manager reads it, and this node reads it again on its first
     * state as manager, should it be elected again ({@link #onClusterChanged}).
     */
    private static void readAgain(int failed) {
        reading.set(false);
        readIfElected(failed);
    }

    /**
     * Read the registry on the generic pool if this node is the elected
     * manager, has not read it in this term, and no read is under way.
     */
    private static void readIfElected(int failedBefore) {
        ThreadPool threadPool = InfinoServices.threadPool();
        ClusterService clusterService = InfinoServices.clusterService();
        if (threadPool == null || clusterService == null) {
            return;
        }
        // The term is taken before the state is looked at: a state that elects another node
        // and is applied in between then makes this read count for nothing, as it must.
        long term = notManagerStates.get();
        ClusterState state = clusterService.state();
        if (!state.nodes().isLocalNodeElectedClusterManager() || restoreRead.get() || !reading.compareAndSet(false, true)) {
            return;
        }
        try {
            threadPool.generic().execute(() -> rebuild(state, failedBefore, term));
        } catch (RuntimeException notRun) {
            reading.set(false);
            log.debug("[infino] the registry read could not be started", notRun);
        }
    }

    /**
     * This node applies a state in which it is not the elected manager: what
     * it read of the registry, and could not restore, is forgotten, and a read
     * begun before now counts for nothing ({@link #notManagerStates}).
     */
    private static void forgetRead() {
        synchronized (notManagerStates) {
            notManagerStates.incrementAndGet();
            restoreRead.set(false);
            unrestored.clear();
        }
    }

    /** What the elected manager does with a client's request to create an index, while the registry's indices come back. */
    enum Admission {
        /** Create it: the restore has nothing to say against it. */
        PASS,
        /**
         * Wait: this node has not read the registry yet, so it cannot tell whether the name is the registry's.
         * Never while this node does not see the cluster's storage, which it cannot read the registry from.
         * The filter lets a create of an index that is not Infino-backed go on all the same.
         */
        WAIT,
        /** Refuse it for now (503): the restore under way is about to create an index or alias of that name. */
        RESTORING,
        /** Refuse it (400): the registry names an index of that name that the restore could not create, over a table that holds its rows. */
        UNRESTORED
    }

    /**
     * Whether a client may create the index {@code name} (its date math
     * resolved) now, for a create of cause {@code cause}, as the registry's
     * restore sees it. Asked on the elected manager, which every create
     * reaches ({@link InfinoRestoreGateActionFilter}). A restore's own create
     * always passes.
     */
    static Admission admission(String name, String cause) {
        if (RESTORE_CAUSE.equals(cause)) {
            return Admission.PASS;
        }
        if (!restoreRead.get()) {
            // A manager that does not see the cluster's storage cannot read the registry until an
            // administrator fixes its storage: to hold creates until then would refuse every one. They go
            // on, and the storage checks answer them (an index's copies go only to nodes that see the
            // cluster's storage). Once the storage is fixed, creates wait for the read again.
            return InfinoStorageIdentity.unshared() ? Admission.PASS : Admission.WAIT;
        }
        if (restoring.containsKey(name)) {
            return Admission.RESTORING;
        }
        if (unrestored.containsKey(name)) {
            return Admission.UNRESTORED;
        }
        return Admission.PASS;
    }

    /** Why the restore could not create {@code name}, or null when it did or never tried. */
    static String unrestoredReason(String name) {
        return unrestored.get(name);
    }

    /**
     * Create every index the registry names that {@code state} lacks, now,
     * as {@link #rebuild} does at boot; with {@code only}, that one index
     * alone. What brings up an index whose table and row a loader wrote
     * beside the others while the cluster runs (a snapshot load into the
     * plugin's table), with no restart. The listener gets every registered
     * index considered, with what became of it; a row that fails is
     * reported and the rest still created. Reads the engine: never call it
     * on a transport or applier thread.
     */
    static void restore(ClusterState state, String only, ActionListener<List<Restored>> listener) {
        restore(state, only, notManagerStates.get(), listener);
    }

    /** {@link #restore}, by a read that counts only in this node's term as manager {@code term} ({@link #notManagerStates}). */
    private static void restore(ClusterState state, String only, long term, ActionListener<List<Restored>> listener) {
        List<Map<String, Object>> rows;
        try {
            rows = rows();
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        List<Restored> restored = Collections.synchronizedList(new ArrayList<>());
        List<Pending> missing = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            if (!(row.get("name") instanceof String name) || (only != null && !only.equals(name))) {
                continue;
            }
            if (state.metadata().hasIndex(name) || state.metadata().hasAlias(name)) {
                unrestored.remove(name);
                restored.add(new Restored(name, Outcome.PRESENT, null));
                continue;
            }
            if (deletedHere(state.metadata(), name, row)) {
                // Its row outlived the delete (the row's delete failed, or the node stopped first).
                log.info("[infino] index {} was deleted; its registry row is removed and the index is not recreated", name);
                unrestored.remove(name);
                forget(name);
                restored.add(new Restored(name, Outcome.DELETED, DELETED_REASON));
                continue;
            }
            try {
                List<String> leftOut = new ArrayList<>();
                missing.add(new Pending(requestOf(name, row, InfinoServices.indexScopedSettings(), leftOut), leftOut));
            } catch (Exception e) {
                log.warn("[infino] index {} could not be rebuilt from its registry row", name, e);
                String reason = "its registry row is not a create request: " + e.getMessage();
                unrestoredIfManager(name, reason, term);
                restored.add(new Restored(name, Outcome.FAILED, reason));
            }
        }
        // The names about to be created are held back from clients before this node counts the
        // registry as read: a create judged in between would otherwise pass.
        for (Pending p : missing) {
            restoring.put(p.request().index(), p.request().index());
            for (Alias alias : p.request().aliases()) {
                restoring.put(alias.name(), p.request().index());
            }
        }
        if (only == null) {
            synchronized (notManagerStates) {
                // A read begun before this node last lost the election counts for nothing.
                if (notManagerStates.get() == term) {
                    restoreRead.set(true);
                }
            }
        }
        createNext(missing, 0, restored, term, () -> listener.onResponse(List.copyOf(restored)));
    }

    /**
     * Note that {@code name} could not be restored, for {@link #admission}, if
     * this node is the elected manager that judges creates, and has been since
     * the read began ({@code term}, {@link #notManagerStates}).
     */
    private static void unrestoredIfManager(String name, String reason, long term) {
        synchronized (notManagerStates) {
            if (notManagerStates.get() == term && electedManager()) {
                unrestored.put(name, reason);
            }
        }
    }

    /**
     * Whether this cluster deleted the very index {@code row} was written
     * for: its index graveyard, which the cluster commits with the delete
     * before the delete is acknowledged, holds a tombstone of the row's
     * index UUID. A row with no UUID (a loader's, or one written before rows
     * carried one) is never taken as deleted.
     */
    private static boolean deletedHere(Metadata metadata, String name, Map<String, Object> row) {
        return row.get(INDEX_UUID) instanceof String uuid && metadata.indexGraveyard().containsIndex(new Index(name, uuid));
    }

    /** {@code request}'s index is created or failed: its names are no longer held back as about to be created. */
    private static void doneRestoring(CreateIndexRequest request) {
        String index = request.index();
        restoring.remove(index, index);
        for (Alias alias : request.aliases()) {
            restoring.remove(alias.name(), index);
        }
    }

    /** An index to create, and the settings of its row the cluster does not know, left out of its request. */
    private record Pending(CreateIndexRequest request, List<String> leftOut) {}

    /**
     * {@code given} without the settings {@code known} does not know or
     * finds invalid, each named onto {@code leftOut}, as the cluster sets
     * them aside when it restores an index; {@code given} as it is with no
     * {@code known} to hold it to.
     */
    static Settings knownSettings(Settings given, IndexScopedSettings known, List<String> leftOut) {
        if (known == null) {
            return given;
        }
        Settings archived = known.archiveUnknownOrInvalidSettings(
            given,
            unknown -> leftOut.add(unknown.getKey()),
            (invalid, why) -> leftOut.add(invalid.getKey())
        );
        return archived.filter(key -> !key.startsWith(AbstractScopedSettings.ARCHIVED_SETTINGS_PREFIX));
    }

    private static void createNext(List<Pending> pending, int at, List<Restored> restored, long term, Runnable done) {
        if (at == pending.size()) {
            done.run();
            return;
        }
        CreateIndexRequest request = pending.get(at).request();
        List<String> leftOut = pending.get(at).leftOut();
        ActionListener<Void> answered = ActionListener.wrap(created -> {
            unrestored.remove(request.index());
            doneRestoring(request);
            String note = leftOut.isEmpty() ? null : "created without the settings this cluster does not know: " + String.join(", ", leftOut);
            if (note != null) {
                log.warn("[infino] index {} was {}", request.index(), note);
            }
            restored.add(new Restored(request.index(), Outcome.CREATED, note));
            createNext(pending, at + 1, restored, term, done);
        }, e -> {
            log.warn("[infino] index {} could not be rebuilt", request.index(), e);
            // Noted before its names are let go, so a client's create never finds it neither restoring nor refused.
            unrestoredIfManager(request.index(), e.getMessage(), term);
            doneRestoring(request);
            restored.add(new Restored(request.index(), Outcome.FAILED, e.getMessage()));
            createNext(pending, at + 1, restored, term, done);
        });
        try {
            creator.accept(request, answered);
        } catch (RuntimeException e) {
            answered.onFailure(e);
        }
    }

    /**
     * Declare the registry table on the connection, unless it has been. A
     * declaration that fails leaves it undeclared, so the next call (a
     * write's retry, say) declares it again.
     */
    private static void declare() {
        if (declared.get()) {
            return;
        }
        synchronized (declared) {
            if (!declared.get()) {
                InfinoNative.ensureTable(TABLE, TABLE_MAPPING);
                declared.set(true);
            }
        }
    }

    /**
     * Declare the registry table for a call that reads it back. A write
     * reads it first (heldRows), and on the hosted service a read can miss a
     * table this new for a moment: the first such call waits out the read
     * window, once per node life. A write that still misses it is tried
     * again (record).
     */
    private static void declareToRead() {
        declare();
        if (settled.get()) {
            return;
        }
        // Every reader that comes meanwhile waits too: none reads before the window has passed.
        synchronized (settled) {
            if (!settled.get()) {
                InfinoNative.awaitVisible(TABLE);
                settled.set(true);
            }
        }
    }

    /** For tests: the most rows one write carries; {@link #MAX_ROWS_PER_WRITE} restores it. */
    static void rowsPerWrite(int rows) {
        rowsPerWrite = rows;
    }

    /** For tests: how long a drain waits after the metadata moves; {@link #DRAIN_DELAY} restores it. */
    static void drainDelay(TimeValue delay) {
        drainDelay = delay;
    }

    /** For tests: the longest a stop waits for the registry write; {@link #STOP_WAIT} restores it. */
    static void stopWait(TimeValue wait) {
        stopWait = wait;
    }

    /** For tests: how a restore creates an index; null restores {@link InfinoClient#createIndex}. */
    static void creator(BiConsumer<CreateIndexRequest, ActionListener<Void>> create) {
        creator = create == null ? InfinoClient::createIndex : create;
    }

    /** For tests: the restore's state as on a node that has just started, before it has read the registry. */
    static void unrestore() {
        reading.set(false);
        restoreRead.set(false);
        restoring.clear();
        unrestored.clear();
    }

    /** For tests: the next call declares the registry table again, as on a node that has just started. */
    static void undeclare() {
        declared.set(false);
        settled.set(false);
    }

    /** One row: the index as a create request would describe it, plus its table, its UUID and the metadata version it was recorded at. */
    static String rowOf(IndexMetadata md) {
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject();
            b.field("name", md.getIndex().getName());
            b.field("table", InfinoNative.tableFor(md.getIndex(), md.getSettings()));
            b.field(VERSION, md.getVersion());
            b.field(INDEX_UUID, md.getIndexUUID());
            Settings.Builder settings = Settings.builder().put(md.getSettings());
            for (String owned : CLUSTER_OWNED_SETTINGS) {
                settings.remove(owned);
            }
            b.startObject("settings");
            settings.build().toXContent(b, ToXContent.EMPTY_PARAMS);
            b.endObject();
            MappingMetadata mapping = md.mapping();
            b.field("mappings", mapping == null ? "{}" : mapping.source().string());
            b.startObject("aliases");
            for (Map.Entry<String, AliasMetadata> alias : md.getAliases().entrySet()) {
                AliasMetadata meta = alias.getValue();
                b.startObject(alias.getKey());
                if (meta.filter() != null) {
                    b.field("filter", meta.filter().string());
                }
                if (meta.indexRouting() != null) {
                    b.field("index_routing", meta.indexRouting());
                }
                if (meta.searchRouting() != null) {
                    b.field("search_routing", meta.searchRouting());
                }
                if (meta.writeIndex() != null) {
                    b.field("is_write_index", meta.writeIndex());
                }
                if (meta.isHidden() != null) {
                    b.field("is_hidden", meta.isHidden());
                }
                b.endObject();
            }
            b.endObject();
            b.endObject();
            return BytesReference.bytes(b).utf8ToString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The create request a row describes, without the settings
     * {@code known} (the cluster's index settings; null for none to hold
     * them to) does not know or cannot take as given, each named onto
     * {@code leftOut}: the cluster refuses a create request carrying such a
     * setting, where a restore sets it aside. A row a loader wrote from
     * another cluster's snapshot can carry one, from a plugin this cluster
     * does not run or from another engine altogether.
     */
    @SuppressWarnings("unchecked")
    static CreateIndexRequest requestOf(String name, Map<String, Object> row, IndexScopedSettings known, List<String> leftOut) {
        CreateIndexRequest request = new CreateIndexRequest(name).cause(RESTORE_CAUSE);
        Object settings = row.get("settings");
        if (settings instanceof Map<?, ?> s) {
            request.settings(knownSettings(Settings.builder().loadFromMap((Map<String, ?>) s).build(), known, leftOut));
        }
        if (request.settings().getAsBoolean(InfinoPlugin.INFINO_ENABLED.getKey(), false)
            && !request.settings().hasValue(InfinoPlugin.INFINO_MODE.getKey())) {
            // Only a loader outside the plugin writes a row without a mode (the plugin stamps one on
            // every index it backs), and it writes one table per index, proxy mode's layout. Named here,
            // the mode is the one the index is created in, and the check below reads it, whatever
            // mode the node gives new indices.
            request.settings(Settings.builder().put(request.settings()).put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY));
        }
        if (InfinoPlugin.inShardMode(request.settings())) {
            // Its new Lucene skeleton starts empty over a table that holds rows.
            request.settings(Settings.builder().put(request.settings()).put(InfinoPlugin.INFINO_REBUILT.getKey(), true));
        }
        Object mappings = row.get("mappings");
        if (mappings instanceof String m && !m.isEmpty() && !"{}".equals(m)) {
            request.mapping(m);
        }
        Object aliases = row.get("aliases");
        if (aliases instanceof Map<?, ?> all) {
            for (Map.Entry<?, ?> entry : all.entrySet()) {
                Alias alias = new Alias(entry.getKey().toString());
                if (entry.getValue() instanceof Map<?, ?> meta) {
                    Object filter = meta.get("filter");
                    if (filter instanceof String f) {
                        alias.filter(f);
                    }
                    Object indexRouting = meta.get("index_routing");
                    if (indexRouting instanceof String r) {
                        alias.indexRouting(r);
                    }
                    Object searchRouting = meta.get("search_routing");
                    if (searchRouting instanceof String r) {
                        alias.searchRouting(r);
                    }
                    Object write = meta.get("is_write_index");
                    if (write instanceof Boolean w) {
                        alias.writeIndex(w);
                    }
                    Object hidden = meta.get("is_hidden");
                    if (hidden instanceof Boolean h) {
                        alias.isHidden(h);
                    }
                }
                request.alias(alias);
            }
        }
        return request;
    }
}

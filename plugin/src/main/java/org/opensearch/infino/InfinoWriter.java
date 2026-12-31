/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Pointer;

import org.apache.logging.log4j.Logger;
import org.opensearch.ExceptionsHelper;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.UnavailableShardsException;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.delete.DeleteResponse;
import org.opensearch.action.index.IndexResponse;
import org.opensearch.action.support.replication.ReplicationResponse;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.action.update.UpdateResponse;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.block.ClusterBlockLevel;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.lucene.uid.Versions;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.IndexSettings;
import org.opensearch.index.engine.DocumentMissingException;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.mapper.MapperParsingException;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.ParsedDocument;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.threadpool.ThreadPool;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

/**
 * Writes to one table, batched across bulk requests.
 *
 * <p>Each engine append is a commit, and a bulk is acknowledged after the
 * append that carries its writes, so an acknowledged item is durable in the
 * table. Up to {@code infino.batch.concurrency} appends to one table run at
 * once (the engine builds concurrent appends in parallel): a bulk that
 * arrives while a slot is free starts an append at once; bulks that arrive
 * while every slot is taken accumulate and go to the table as the next
 * append the moment one finishes, bounded by a document and a byte
 * threshold. The appends run on the plugin's append pool
 * ({@link InfinoPlugin#APPEND_POOL}), never on the thread that took the
 * request nor on the write pool the bulks are staged on.
 *
 * <p>Two appends running at once never write the same id. A bulk that names
 * an id (an index with a client id, a delete, an update) waits while a
 * running append writes that id, and every bulk staged after it waits behind
 * it, so writes to one id reach the table in the order they arrived. A
 * document with a generated id names nothing, so a stream of them (the shape
 * of a log stream) never waits.
 *
 * <p>A bulk's documents are parsed, conformed and converted to Arrow on a
 * write-pool thread before they join the batch, so that work overlaps the
 * append that is running; the append itself then only
 * commits the prepared batches. When an id is written by more than one
 * bulk of a batch, or a delete targets an id a bulk of the batch writes,
 * the batch takes the slower path that folds the writes by id first. So
 * does a batch carrying an update: an update's document is made when its
 * batch is written, merged into the write before it in the batch or into
 * the table, on the one thread that writes the table, so two updates of
 * one document, or an index and an update of it in one bulk, apply one
 * after the other as stock applies them.
 *
 * <p>Before the append, one statement over the id column's term index
 * names the ids the table already holds; those are tombstoned in one
 * mutation, so an append of new documents (the shape of a log stream) pays
 * no lookup.
 *
 * <p>Each write is given the next sequence number of its table when its
 * batch is written, in the order the batch staged it, and the table stores
 * the number beside the row. The numbers are unique per table; appends that
 * run at once may commit out of the order of their numbers, which nothing
 * reads: a condition on a sequence number compares the number stored for its
 * id, and writes to one id never run at once. One node writes
 * a table, the one holding its index's primary shard (see
 * {@link InfinoBulkActionFilter#dispatch}); when that copy changes (the
 * primary moves, or another copy takes over) the next number is read from
 * the table again, so a number given elsewhere meanwhile is never given
 * twice. A write
 * conditioned on a sequence number is checked then, against the number the
 * table stores for its id or the one the write before it in the batch was
 * given (see {@link InfinoDocumentVersion}).
 *
 * <p>Each write is also given its document's next version: one past the
 * version the table stores for its id (read in the same probe as which ids
 * it holds) or the write before it in the batch left, as stock counts them.
 * A delete leaves no row to store a version in, so the batch remembers a
 * deleted id's version for the index's {@code index.gc_deletes}, as stock's
 * version map does, and a write in that time continues the count. Writes to
 * one id never run at once, so each reads the version the one before it
 * stored.
 */
public final class InfinoWriter {

    private static final Logger log = InfinoLog.getLogger(InfinoWriter.class);
    /** Documents a batch may hold while an append runs; past this, arriving bulks are refused with 429 until the append takes them. */
    private static final int MAX_BATCH_DOCS = Integer.getInteger("infino.batch.docs", 1_000_000);
    /** Source bytes the node's batches may hold together while appends run; an eighth of the heap by default. */
    private static final long MAX_BATCH_BYTES = Long.getLong("infino.batch.bytes", Runtime.getRuntime().maxMemory() / 8);
    /** The version of a row written without one. */
    private static final long VERSION = InfinoDocumentVersion.VERSION;
    /** Deleted ids a batch remembers before it forgets those past {@code index.gc_deletes} ({@link Batch#deletedVersions}). */
    private static final int DELETED_VERSIONS_SWEEP_AT = 10_000;
    /** Primary term reported for every write; the table has no primary to fail over. */
    private static final long PRIMARY_TERM = InfinoDocumentVersion.PRIMARY_TERM;
    /** Appends to one table that may run at once; 0 or less means {@link #defaultAppends}. */
    private static final int MAX_CONCURRENT_APPENDS = Integer.getInteger("infino.batch.concurrency", 0);
    /** A table's next sequence number before its first flush on this node has read the highest the table holds. */
    private static final long UNREAD = -1L;
    /**
     * How long an append waits before each read again of a table this node
     * declared that the backend answered it does not hold
     * ({@link #onceSeen}): about 9 s in all, over 9 reads.
     */
    static final long[] UNSEEN_TABLE_DELAYS_MS = { 100, 200, 400, 800, 1_600, 2_000, 2_000, 2_000 };

    /** A wait between reads, {@link Thread#sleep} but in tests. */
    @FunctionalInterface
    interface Pause {
        void pause(long millis) throws InterruptedException;
    }

    /**
     * One write a bulk item asks for: the source to append (null for a
     * delete or an update), whether the id may already exist (looked up at
     * flush), whether it must not ({@code op_type: create}, answered with a
     * conflict when it does), for an update the request whose document is
     * merged when its batch is written, the paths of the source's fields the
     * mapper ignored ({@link InfinoIgnored}), left out of its row, and the
     * values OpenSearch's mapper read from the source's date and integer
     * fields (null when the bridge reads the source alone; see
     * {@link InfinoMappedValues}).
     */
    record Write(
        String id,
        String source,
        boolean lookup,
        boolean create,
        UpdateRequest update,
        List<String> ignored,
        String values,
        RuntimeException compileFailure
    ) {
        Write(String id, String source, boolean lookup, boolean create, UpdateRequest update, List<String> ignored) {
            this(id, source, lookup, create, update, ignored, null, null);
        }

        Write(String id, String source, boolean lookup, boolean create, List<String> ignored) {
            this(id, source, lookup, create, null, ignored);
        }

        Write(String id, String source, boolean lookup, boolean create) {
            this(id, source, lookup, create, null, List.of());
        }

        Write(String id, String source, boolean lookup) {
            this(id, source, lookup, false, null, List.of());
        }

        /** This write with the values the mapper read from its source. */
        Write withValues(String values) {
            return new Write(id, source, lookup, create, update, ignored, values, compileFailure);
        }

        /** The source as it crosses to the bridge: with the mapper's values when it has them. */
        String forTable() {
            return InfinoMappedValues.framed(source, values);
        }

        /**
         * An update. Its document is merged into the one it replaces when its
         * batch is written, on the one thread that writes the table, so it
         * merges into every write taken before it: earlier in its own bulk,
         * earlier in its batch, or in an append that has committed since. Its
         * script is compiled here, as the update is staged, so the table's
         * lock is not held for the compile ({@link InfinoScriptedUpdate#compileAhead});
         * what a compile threw is kept as {@code compileFailure}.
         */
        static Write update(UpdateRequest update) {
            return new Write(update.id(), null, true, false, update, List.of(), null, InfinoScriptedUpdate.compileAhead(update));
        }

        /** Whether this write removes its id's document. */
        boolean deletes() {
            return source == null && update == null;
        }
    }

    /** What one item of a bulk became: answered up front (refused), or by its write when the batch flushes. */
    record Outcome(int slot, DocWriteRequest<?> item, Write write, BulkItemResponse answered) {}

    /** One bulk's share of a batch: its outcomes and the listener that gets its response. */
    record Waiter(ShardId shardId, String indexName, List<Outcome> outcomes, BulkItemResponse[] items, long startNanos, ActionListener<BulkResponse> listener) {}

    /**
     * A bulk in its batch: the waiter, its prepared batch (null when it writes
     * nothing), the ids of the prepared rows in order, the documents and source
     * bytes it counts toward the bound, the ids it names (see {@link #names}),
     * and the ticket its batch admitted it under ({@link Batch#tickets}).
     */
    private record Staged(Waiter waiter, Pointer prepared, List<String> preparedIds, int docs, long bytes, Set<String> named, long ticket) {}

    /** What runs once every bulk its batch admitted up to ticket {@code upTo} is answered ({@link #afterAdmitted}). */
    private record Settle(long upTo, Runnable then) {}

    /**
     * Whether a write names its id: a client chose it, so another write may
     * name it too. Only a generated id is known to be new, and it is never
     * looked up.
     */
    private static boolean names(Write w) {
        return w != null && w.lookup();
    }

    /**
     * What one write became when its batch was written: the sequence number
     * it was given, whether a document stood under its id just before it, and
     * what kept it out of the write (null when it was written): a conflict,
     * or for an update a missing document or a merged one the columns refuse.
     * An update whose script deleted its document is {@code deleted}; one
     * whose script wrote nothing carries the {@code noop} answer instead,
     * and took no sequence number. {@code version} is the version the write
     * took its document to. An update that wrote a document carries it as
     * {@code document}, for an answer that asks for its source.
     */
    private record Written(long seq, boolean existed, Exception rejection, boolean deleted, UpdateResponse noop, long version, String document) {
        Written(long seq, boolean existed, Exception rejection) {
            this(seq, existed, rejection, false, null, Versions.NOT_FOUND, null);
        }
    }

    /** The version a deleted id stood at, and when ({@link System#nanoTime}) it was deleted. */
    private record Deleted(long version, long atNanos) {}

    /**
     * What a flush did: the ids the engine refused with the reason, what each
     * write became, and the ids whose delete failed after the append had
     * committed, with why (empty and null when every delete landed).
     */
    private record Applied(Map<String, InfinoNative.PreparedFailure> refused, Map<Outcome, Written> written, Set<String> undeleted, Exception deleteFailure) {}

    /** Whether an outcome carries a row to append: its prepared batch holds these, in the bulk's order. */
    private static boolean carriesRow(Outcome o) {
        return o.write() != null && o.write().source() != null;
    }

    /** The pending writes of one table, and the appends running for it. */
    private static final class Batch {
        /** The table the batch writes: its reads go through the connection of the table's database. */
        final String table;
        final Lock lock = new ReentrantLock();
        final List<Staged> staged = new ArrayList<>();
        int docs = 0;
        /** Appends running for the table. */
        int running = 0;
        /** The UUID of the index the running appends write, while {@link #running} is above 0 ({@link InfinoWriter#take}). */
        String runningIndex;
        /** The ids the running appends name, with how many of them name each. */
        final Map<String, Integer> busy = new HashMap<>();
        /** The last ticket given to a bulk the batch admitted; each admitted bulk takes the next. Under {@link #lock}. */
        long tickets;
        /** The tickets of the bulks admitted and not answered yet. Under {@link #lock}. */
        final TreeSet<Long> unanswered = new TreeSet<>();
        /** What waits for the bulks admitted up to a ticket to be answered ({@link InfinoWriter#afterAdmitted}). Under {@link #lock}. */
        final List<Settle> settles = new ArrayList<>();
        /**
         * Set when the table was dropped while a write was staged or running
         * for it ({@link InfinoWriter#forget}): the batch goes once nothing
         * is ({@link InfinoWriter#removeIfForgotten}). A write staged since,
         * as to a table made again under the name, clears it. Under
         * {@link #lock}.
         */
        boolean forgotten;
        /** Guards {@link #nextSeq} and changes to {@link #reads}: appends running at once take numbers in turn. */
        final Object seqLock = new Object();
        /**
         * The sequence number the next write is given; {@link InfinoWriter#UNREAD}
         * until the first flush reads the table's highest. Read and advanced
         * under {@link #seqLock}.
         */
        long nextSeq = UNREAD;
        /**
         * The copy that wrote the table when {@link #nextSeq} was read, and
         * whether this node's reads of the table still read its latest commit
         * ({@link Reads}). Changed under {@link #seqLock}, each change a new
         * snapshot, so {@link InfinoWriter#caughtUp} reads it without the lock,
         * which an append holds through its base reads.
         */
        volatile Reads reads = Reads.NONE;
        /** How often {@link Reads#latest} was set, so an append clears only the setting it read under. Under {@link #seqLock}. */
        long readLatestSet;

        Batch(String table) {
            this.table = table;
        }

        /**
         * Set this node's reads of the table to read its latest commit, as an
         * append does before it reads the table's highest sequence number, and
         * hold the connection they go through open. Under {@link #seqLock}.
         */
        void readLatest() {
            if (!reads.latest()) {
                InfinoNative.holdLatest(table);
            }
            reads = new Reads(reads.allocation(), true);
            readLatestSet++;
        }
        /** The UUID of the index whose writes {@link #nextSeq} was read for. */
        String seqIndex;
        /**
         * The epoch this node took the table's writes over at as the copy
         * {@link Reads#allocation} ({@link InfinoFence}), or
         * {@link InfinoFence#NONE}. Under {@link #seqLock}.
         */
        long epoch = InfinoFence.NONE;
        /**
         * The copy this node last took the table's writes over as
         * ({@link #takeOverAs}), and the epoch it took them over at: a copy
         * takes the writes over once, whether at its first write or as soon
         * as the cluster state names it ({@link #onClusterChanged}). Under
         * {@link #seqLock}.
         */
        String takenFor;
        long takenAt = InfinoFence.NONE;
        /**
         * The copy this node wrote the table as when the table refused it
         * because another node took its writes over, and this node's cluster
         * state has not caught up. Its writes are refused without a call to
         * the table until the cluster state names another copy. Under
         * {@link #seqLock}.
         */
        String fencedOut;
        /**
         * The ids this node deleted, each to the version its delete took it
         * to: a write within {@code index.gc_deletes} continues from it, as
         * stock's version map keeps a delete's version that long. Forgotten
         * when the copy writing the table or the index changes, as a stock
         * shard's map starts empty. Under {@link #seqLock}.
         */
        final Map<String, Deleted> deletedVersions = new HashMap<>();

        /** The version {@code id} was deleted at, or null when it was not deleted within {@code gcNanos}. Under {@link #seqLock}. */
        Deleted deleted(String id, long now, long gcNanos) {
            Deleted d = deletedVersions.get(id);
            return d == null || now - d.atNanos() > gcNanos ? null : d;
        }
    }

    /**
     * How a node reads a table it writes, as one snapshot ({@link Batch#reads}).
     *
     * @param allocation the copy that wrote the table when the batch's next
     *     sequence number was read; another copy since means it is read again.
     *     Null before the first write and after the copy closes.
     * @param latest whether this node's reads of what the table holds, for the
     *     writes it stages, read the table's latest commit
     *     ({@link InfinoNative#latestRows}): set when the next sequence number is
     *     read, as a shard starts writing here or takes over from another copy,
     *     and cleared once an append started since commits. Until then this
     *     node's connection may answer from a commit before the last one the
     *     copy before it made, for up to the engine's staleness window; its own
     *     commit brings it to the latest. While set, the batch holds the
     *     connection those reads go through open ({@link InfinoNative#holdLatest}).
     */
    record Reads(String allocation, boolean latest) {
        static final Reads NONE = new Reads(null, false);
    }

    /**
     * What an append reads the table under once its batch's sequence number
     * is settled: whether its reads see the latest commit, and the setting
     * ({@link Batch#readLatestSet}) that says so.
     */
    private record ReadSetting(boolean latest, long set) {}

    /**
     * A table's next sequence number once the copy writing it, or the index
     * it backs, has changed: {@code read} is one past the highest the table
     * holds. Numbers this node gave to appends of the same index still
     * running are not in the table yet, so it never goes back below
     * {@code current} for that index; an index created again under the
     * table's name starts from the table, as stock starts a new index's shard
     * at 0.
     */
    static long nextSeq(long current, long read, boolean sameIndex) {
        return current == UNREAD || !sameIndex ? read : Math.max(read, current);
    }

    /**
     * Take {@code table}'s writes over as {@code writer}'s copy
     * ({@link InfinoNative#takeOver}), unless this node already took them
     * over as that copy. A takeover the table refuses because a later writer
     * holds it names the copy fenced out ({@link Batch#fencedOut}). Under
     * {@link Batch#seqLock}.
     */
    private static void takeOverAs(Batch batch, String table, Writer writer, ShardId shard) {
        String allocation = writer.allocation();
        if (allocation != null && allocation.equals(batch.takenFor)) {
            return;
        }
        try {
            InfinoNative.takeOver(table, InfinoFence.scope(shard.getIndex()), writer.epoch());
        } catch (InfinoNative.InfinoException e) {
            if (e.fenced()) {
                batch.fencedOut = allocation;
            }
            throw e;
        }
        batch.takenFor = allocation;
        batch.takenAt = writer.epoch();
    }

    /**
     * Take over the writes of each proxy-mode table whose writer copy this
     * node has just become, as the cluster state names it (a new primary, a
     * moved one, or this node starting as the writer), rather than at its
     * first write. Past the takeover the engine settles an update the
     * replaced writer published but did not finish, without waiting out that
     * writer's lease: after a node is killed mid-update and no write follows,
     * reads otherwise see both versions of each updated document until the
     * lease runs out, about a minute. The takeover runs on the append pool;
     * the first write takes the table over itself if it comes first or this
     * one failed.
     *
     * <p>Nothing is taken over, here or at a write, while a node of the
     * cluster runs a build from before fences, which could not read the table
     * after it ({@link InfinoFence#everyNodeFences}). Once the last such node
     * is gone, this node takes over every table it writes.
     */
    public void onClusterChanged(ClusterChangedEvent event) {
        onClusterChanged(event, md -> InfinoPlugin.tables().ensure(md));
    }

    /** {@link #onClusterChanged(ClusterChangedEvent)}, naming (and declaring) each index's table with {@code tableOf}. */
    void onClusterChanged(ClusterChangedEvent event, Function<IndexMetadata, String> tableOf) {
        ClusterState state = event.state();
        if (!InfinoFence.everyNodeFences(state.nodes())) {
            return;
        }
        boolean lastOldNodeGone = !InfinoFence.everyNodeFences(event.previousState().nodes());
        if (!event.routingTableChanged() && !lastOldNodeGone) {
            return;
        }
        String local = state.nodes().getLocalNodeId();
        for (IndexMetadata md : state.metadata().indices().values()) {
            if (md.getState() != IndexMetadata.State.OPEN || !InfinoPlugin.inProxyMode(md.getSettings())) {
                continue;
            }
            Index index = md.getIndex();
            Writer writer = writer(state, index);
            if (writer.allocation() == null
                || !Objects.equals(local, InfinoBulkActionFilter.writerNode(state, index))
                || (!lastOldNodeGone && writer.allocation().equals(InfinoBulkActionFilter.writerAllocation(event.previousState(), index)))) {
                continue;
            }
            try {
                flushes.get().execute(() -> takeOverOnceNamed(md, tableOf, writer));
            } catch (RuntimeException e) {
                // The pool is full or closing: the other indices go on, and this one's first write takes it over.
                log.warn("[infino] taking over the writes of {} as its new writer was not started; its first write takes them over", index, e);
            }
        }
    }

    /** {@link #onClusterChanged(ClusterChangedEvent)}'s takeover of {@code md}'s table as {@code writer}'s copy; a failure is logged, and the first write tries again. */
    private void takeOverOnceNamed(IndexMetadata md, Function<IndexMetadata, String> tableOf, Writer writer) {
        ShardId shard = new ShardId(md.getIndex(), 0);
        try {
            // It waited for a thread: the copy may have moved on since, or a node of a build from before fences joined again.
            Writer now = writer(InfinoServices.clusterService().state(), md.getIndex());
            if (now.takesOver() == false || Objects.equals(now.allocation(), writer.allocation()) == false) {
                return;
            }
            String table = tableOf.apply(md);
            Batch batch = batches.computeIfAbsent(table, Batch::new);
            synchronized (batch.seqLock) {
                takeOverAs(batch, table, writer, shard);
            }
        } catch (RuntimeException e) {
            log.warn("[infino] taking over the writes of {} as its new writer failed; its first write tries again", md.getIndex(), e);
        }
    }

    /**
     * Settle the batch's sequence number and the reads an append starts
     * under. When the copy writing the table or the index changed, this node
     * first takes the writes over ({@link InfinoNative#takeOver}), then the
     * table's highest sequence number is read under {@link Batch#seqLock}.
     * Past the takeover no commit of the node before it lands, so that read
     * sees all it committed, and its appends still running are refused. A
     * table this node has just declared may not be in the backend yet
     * ({@link #onceSeen}), and that wait runs after the lock is let go, so a
     * shard close or a drop, which takes the same lock, never waits behind
     * it.
     */
    private ReadSetting readSeq(Batch batch, String table, String index, Writer writer, ShardId shard) {
        String allocation = writer.allocation();
        boolean heldForRead = false;
        boolean tookOver = false;
        for (int tries = 1;; tries++) {
            InfinoNative.InfinoException failure = null;
            synchronized (batch.seqLock) {
                if (!writer.here()) {
                    // The copy that writes the table is on another node now, or none is active: a bulk
                    // staged here before the cluster state moved, as on a node that
                    // was paused, writes nothing here and takes nothing over.
                    throw movedAway(shard);
                }
                if (allocation != null && allocation.equals(batch.fencedOut)) {
                    throw fencedOut(table);
                }
                boolean newIndex = index != null && !index.equals(batch.seqIndex);
                // Settled without a takeover, while a node of a build from before fences was in the
                // cluster: settled again once this node may take the table over, as a commit of the
                // writer before it could still land until then. A table this node took over before
                // such a node joined has moved already, and refuses a writer that stays at its old
                // number: that one is taken over all the same.
                long epoch = writer.takesOver() || batch.takenAt != InfinoFence.NONE ? writer.epoch() : InfinoFence.NONE;
                boolean untaken = batch.epoch == InfinoFence.NONE && epoch != InfinoFence.NONE;
                if (batch.nextSeq == UNREAD || newIndex || untaken || !Objects.equals(allocation, batch.reads.allocation())) {
                    // Taken over once per settling: a try that reads again after
                    // the table was not found yet keeps the takeover it made.
                    if (!tookOver && epoch != InfinoFence.NONE) {
                        try {
                            takeOverAs(batch, table, writer, shard);
                            tookOver = true;
                        } catch (InfinoNative.InfinoException e) {
                            if (e.fenced()) {
                                throw e;
                            }
                            failure = e;
                        }
                    }
                    if (failure == null) {
                        batch.epoch = tookOver ? batch.takenAt : epoch;
                        batch.fencedOut = null;
                        // Held from here, so the read below and the batch's lookups go
                        // through one connection; and no realtime read takes this node
                        // as caught up while the allocation changes. Every try of one
                        // read shares the hold and its setting: take them again only if
                        // a commit or a close let the reads go between tries.
                        if (!heldForRead || !batch.reads.latest()) {
                            batch.readLatest();
                            heldForRead = true;
                        }
                        batch.deletedVersions.clear();
                        try {
                            batch.nextSeq = nextSeq(batch.nextSeq, InfinoNative.maxSeq(table) + 1, !newIndex);
                        } catch (InfinoNative.InfinoException e) {
                            failure = e;
                        }
                    }
                    if (failure == null) {
                        batch.reads = new Reads(allocation, true);
                        if (index != null) {
                            batch.seqIndex = index;
                        }
                    }
                }
                if (failure == null) {
                    return new ReadSetting(batch.reads.latest(), batch.readLatestSet);
                }
            }
            pauseBeforeReadingAgain(table, tries, UNSEEN_TABLE_DELAYS_MS, pause, failure);
        }
    }

    /**
     * {@code read} of {@code table}, the read an append makes before it
     * writes, read again after each of {@code delaysMs} while the backend
     * answers that it holds no such table although this node declared it
     * ({@link InfinoNative#declaredHere}). A node's first write to a table
     * it had just declared once failed so, its first read made a second
     * after the declaration; a bulk a client sends once at start, as the
     * security plugin sends its default users and roles, was then lost.
     * Nothing of the append is written before these reads, so reading again
     * writes nothing twice. Any other failure, or a table this node did not
     * declare, is thrown at once. When the table is still unseen after the
     * last delay, or the wait is interrupted, the append fails with 503, so
     * a client sends its writes again: none of them was written.
     */
    static <T> T onceSeen(String table, Supplier<T> read, long[] delaysMs, Pause pause) {
        for (int tries = 1;; tries++) {
            try {
                return read.get();
            } catch (InfinoNative.InfinoException e) {
                pauseBeforeReadingAgain(table, tries, delaysMs, pause, e);
            }
        }
    }

    /**
     * Wait before a read of {@code table} is made again after {@code failure},
     * or throw it: only a backend answer that a table this node declared is
     * not found is read again ({@link #onceSeen}), after each of
     * {@code delaysMs} in turn; once they are spent, or the wait is
     * interrupted, the append fails with 503. A caller that holds a lock
     * while reading calls this after letting the lock go.
     */
    private static void pauseBeforeReadingAgain(
        String table,
        int tries,
        long[] delaysMs,
        Pause pause,
        InfinoNative.InfinoException failure
    ) {
        if (!InfinoNative.tableNotFound(failure, table) || !InfinoNative.declaredHere(table)) {
            throw failure;
        }
        if (tries > delaysMs.length) {
            log.warn("[infino] table {} this node declared is still not found after {} reads; nothing was written", table, tries);
            throw unseen(table, tries, failure);
        }
        long delay = delaysMs[tries - 1];
        log.info("[infino] table {} this node declared is not found yet; reading it again in {} ms ({} of {} reads)", table, delay, tries, delaysMs.length + 1);
        try {
            pause.pause(delay);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw unseen(table, tries, failure);
        }
    }

    /** The failure of an append whose table this node declared but {@code tries} reads did not find ({@link #onceSeen}): 503, nothing written. */
    static InfinoNative.InfinoException unseen(String table, int tries, InfinoNative.InfinoException last) {
        return new InfinoNative.InfinoException(
            "table " + table + " was declared but " + tries + " reads did not find it; nothing was written: " + last.getMessage(),
            RestStatus.SERVICE_UNAVAILABLE,
            true
        );
    }

    /** Where a table's appends run: the plugin's append pool ({@link InfinoPlugin#APPEND_POOL}), never the {@code write} pool. */
    private final Supplier<Executor> flushes;
    private final int maxBatchDocs;
    private final long maxBatchBytes;
    private final IntSupplier maxAppends;
    /** Source bytes staged in every table's batch, held against {@link #maxBatchBytes}. */
    private final AtomicLong stagedBytes = new AtomicLong();
    /** The wait between reads of a table this node declared that the backend does not hold yet; {@link Thread#sleep} but in tests. */
    private final Pause pause;
    private final Map<String, Batch> batches = new ConcurrentHashMap<>();
    /** What is kept of index state management's writes while the account is full, by table; only its own tables have an entry. */
    private final Map<String, InfinoKeptWrites> kept = new ConcurrentHashMap<>();

    public InfinoWriter(ThreadPool threadPool) {
        this(
            () -> threadPool.executor(InfinoPlugin.APPEND_POOL),
            MAX_BATCH_DOCS,
            MAX_BATCH_BYTES,
            appendsOn(threadPool.info(InfinoPlugin.APPEND_POOL).getMax())
        );
    }

    /** The set appends per table, or the default read when an append starts, so an account set or forgotten later applies. */
    private static IntSupplier appendsOn(int appendPoolSize) {
        if (MAX_CONCURRENT_APPENDS > 0) {
            return () -> MAX_CONCURRENT_APPENDS;
        }
        return () -> defaultAppends(InfinoNative.hosted(), appendPoolSize);
    }

    /**
     * How many appends to one table run at once unless set: half the append
     * pool, and on the node's own storage at most two. Two let one batch
     * build while the other publishes; more split the bulks into smaller
     * commits, which load slower. A hosted append is a round trip to the
     * service, so there more appends overlap.
     */
    static int defaultAppends(boolean hosted, int appendPoolSize) {
        int half = Math.max(1, appendPoolSize / 2);
        return hosted ? half : Math.min(2, half);
    }

    InfinoWriter(Supplier<Executor> flushes, int maxBatchDocs, long maxBatchBytes) {
        this(flushes, maxBatchDocs, maxBatchBytes, 1);
    }

    /**
     * {@code maxAppends} appends to one table run at once. They run on the
     * append pool, apart from the write pool the bulks that feed them are
     * prepared on, and are kept under its size ({@link #defaultAppends}), so
     * one table's stalled appends leave threads for another's. That holds
     * for one stalled table only: two stalled tables fill the pool, and a
     * healthy table's appends then queue behind theirs (on a node with two
     * processors, one append per table fills it). A hosted service that
     * stalls usually stalls every table of the account, so expect that
     * case: what the pool keeps free is the {@code write} pool, not the
     * other tables' appends.
     */
    InfinoWriter(Supplier<Executor> flushes, int maxBatchDocs, long maxBatchBytes, int maxAppends) {
        this(flushes, maxBatchDocs, maxBatchBytes, () -> maxAppends, Thread::sleep);
    }

    InfinoWriter(Supplier<Executor> flushes, int maxBatchDocs, long maxBatchBytes, IntSupplier maxAppends) {
        this(flushes, maxBatchDocs, maxBatchBytes, maxAppends, Thread::sleep);
    }

    /**
     * As {@link #InfinoWriter(Supplier, int, long, int)}, with {@code pause}
     * between the reads of a table this node declared that the backend does
     * not hold yet ({@link #onceSeen}).
     */
    InfinoWriter(Supplier<Executor> flushes, int maxBatchDocs, long maxBatchBytes, int maxAppends, Pause pause) {
        this(flushes, maxBatchDocs, maxBatchBytes, () -> maxAppends, pause);
    }

    InfinoWriter(Supplier<Executor> flushes, int maxBatchDocs, long maxBatchBytes, IntSupplier maxAppends, Pause pause) {
        this.flushes = flushes;
        this.maxBatchDocs = maxBatchDocs;
        this.maxBatchBytes = maxBatchBytes;
        this.maxAppends = maxAppends;
        this.pause = pause;
    }

    /** Appends to one table that may run at once now. */
    int maxAppends() {
        return Math.max(1, maxAppends.getAsInt());
    }

    /** The rows of one bulk's writes, prepared in its order; null when it carries none, or the table is unknown. */
    private static Pointer prepareRows(String table, Waiter waiter) {
        List<String> ids = new ArrayList<>();
        List<String> sources = new ArrayList<>();
        List<List<String>> ignored = new ArrayList<>();
        for (Outcome o : waiter.outcomes()) {
            if (carriesRow(o)) {
                ids.add(o.write().id());
                sources.add(o.write().forTable());
                ignored.add(o.write().ignored());
            }
        }
        return ids.isEmpty() ? null : InfinoNative.prepare(table, ids, sources, ignored);
    }

    /**
     * Give each write whose row the bridge refuses the values OpenSearch's
     * mapper reads from its source, as the shard would read them: a date in
     * a format of the field's own mapping, or a fractional number an integer
     * field coerces. A write the mapper refuses too is answered with what the
     * mapper throws, as stock answers it (a fractional number in an integer
     * field with {@code coerce: false}). Only refused rows pay for the parse;
     * a write with an ignored field that needs them got them as it was staged,
     * from the parse that found the field ignored
     * ({@link InfinoMappedValues#ofIgnored}). Whether any write changed, so
     * the bulk must be prepared again.
     */
    private static boolean withMapperValues(Waiter waiter, Pointer prepared) {
        List<InfinoNative.Failure> failed = InfinoNative.preparedFailed(prepared);
        if (failed.isEmpty()) {
            return false;
        }
        MapperService mappers = InfinoMappedValues.mappers(waiter.shardId().getIndex());
        if (mappers == null) {
            return false;
        }
        List<Outcome> outcomes = waiter.outcomes();
        // Where each prepared row's write sits among the bulk's outcomes.
        List<Integer> rows = new ArrayList<>();
        for (int at = 0; at < outcomes.size(); at++) {
            if (carriesRow(outcomes.get(at))) {
                rows.add(at);
            }
        }
        boolean changed = false;
        for (InfinoNative.Failure f : failed) {
            if (InfinoNative.notMappedYet(f.reason())) {
                continue; // its field is not mapped yet: no value the mapper reads makes a column for it
            }
            int at = rows.get(f.index());
            Outcome o = outcomes.get(at);
            Write w = o.write();
            if (w.values() != null) {
                continue;
            }
            String values;
            try {
                values = InfinoMappedValues.parse(mappers, waiter.indexName(), w.id(), w.source(), o.item().routing());
            } catch (RuntimeException e) {
                BulkItemResponse.Failure refused = new BulkItemResponse.Failure(waiter.indexName(), o.item().id(), e);
                outcomes.set(at, new Outcome(o.slot(), o.item(), null, new BulkItemResponse(o.slot(), o.item().opType(), refused)));
                changed = true;
                continue;
            }
            if (values != null) {
                outcomes.set(at, new Outcome(o.slot(), o.item(), w.withValues(values), null));
                changed = true;
            }
        }
        return changed;
    }

    /**
     * Stage one bulk's writes to a table: its documents are prepared here,
     * on the caller's thread, then join the batch. Items answered up front
     * carry their response; the rest are answered when their append
     * commits, and the listener gets the whole bulk's response then.
     */
    void submit(String table, Waiter waiter) {
        Pointer prepared;
        try {
            prepared = prepareRows(table, waiter);
            if (prepared != null) {
                boolean changed;
                try {
                    changed = withMapperValues(waiter, prepared);
                } catch (RuntimeException e) {
                    InfinoNative.freePrepared(prepared);
                    throw e;
                }
                if (changed) {
                    InfinoNative.freePrepared(prepared);
                    prepared = prepareRows(table, waiter);
                }
            }
        } catch (InfinoNative.InfinoException e) {
            // With its status: a 503 when the hosted service could not be reached or did not answer in
            // time, a 429 when it limited the account's request rate, each on the items a client retries.
            RestStatus retry = e.retryStatus();
            if (retry == null) {
                waiter.listener().onFailure(e);
            } else {
                failWrites(waiter, e, retry);
            }
            return;
        }
        List<String> ids = new ArrayList<>();
        long bytes = 0;
        // An update's document is made when its batch is written; it counts toward the bound as a document.
        int updates = 0;
        Set<String> named = new HashSet<>();
        for (Outcome o : waiter.outcomes()) {
            if (names(o.write())) {
                named.add(o.write().id());
            }
            if (carriesRow(o)) {
                ids.add(o.write().id());
                bytes += o.write().source().length();
            } else if (o.write() != null && o.write().update() != null) {
                updates++;
            }
        }
        int docs = ids.size() + updates;

        Batch batch = lockedBatch(table);
        boolean admitted;
        List<List<Staged>> starts = new ArrayList<>();
        int pending;
        long held;
        try {
            // A batch past its bound refuses more until a running append
            // takes it. It never waits here: this is a write-pool thread, and
            // an append can wait on the hosted service for minutes; threads
            // waiting on it would hold the pool every write on the node needs.
            pending = batch.docs;
            held = stagedBytes.get();
            admitted = !refuse(batch.running > 0, batch.docs, held);
            if (admitted) {
                batch.forgotten = false;
                Staged staged = new Staged(waiter, prepared, ids, docs, bytes, named, ++batch.tickets);
                batch.unanswered.add(staged.ticket());
                batch.staged.add(staged);
                batch.docs += staged.docs();
                stagedBytes.addAndGet(bytes);
                while (batch.running < maxAppends()) {
                    List<Staged> next = take(batch);
                    if (next.isEmpty()) {
                        break;
                    }
                    batch.running++;
                    starts.add(next);
                }
            }
        } finally {
            batch.lock.unlock();
        }
        if (!admitted) {
            if (prepared != null) {
                InfinoNative.freePrepared(prepared);
            }
            waiter.listener()
                .onFailure(
                    new OpenSearchRejectedExecutionException(
                        pending >= maxBatchDocs
                            ? "[infino] "
                                + pending
                                + " writes to table "
                                + table
                                + " are waiting for the running appends; the bulk is refused until an append takes them"
                            : "[infino] the node's batches hold "
                                + held
                                + " bytes waiting for running appends; the bulk to table "
                                + table
                                + " is refused until an append takes them"
                    )
                );
            return;
        }
        start(table, batch, starts);
    }

    /**
     * {@code table}'s batch, made if it has none, with its lock held. A batch
     * a drop removed ({@link #forget}) between finding it and taking its lock
     * is not used: what is staged in it would run beside the table's new
     * batch, without the exclusion of the ids the other's appends write.
     */
    private Batch lockedBatch(String table) {
        while (true) {
            Batch batch = batches.computeIfAbsent(table, Batch::new);
            batch.lock.lock();
            if (batches.get(table) == batch) {
                return batch;
            }
            batch.lock.unlock();
        }
    }

    /**
     * Remove {@code batch} if its table was dropped ({@link Batch#forgotten})
     * and nothing is staged or running for it; under the batch's lock.
     * Returns whether it was removed.
     */
    private boolean removeIfForgotten(String table, Batch batch) {
        if (!batch.forgotten || batch.running > 0 || !batch.staged.isEmpty()) {
            return false;
        }
        batches.remove(table, batch);
        return true;
    }

    /**
     * Hand appends taken under the batch's lock to the append pool. An append
     * the pool refuses (its queue is full, or the node is closing) answers
     * its bulks with the refusal, a 429 for a full queue, and nothing of them
     * is written; it gives back its slot and the ids it named, and the bulks
     * it held back are taken as {@link #flush} takes them, so none is left
     * staged with no append to take it.
     */
    private void start(String table, Batch batch, List<List<Staged>> appends) {
        Deque<List<Staged>> pending = new ArrayDeque<>(appends);
        while (!pending.isEmpty()) {
            List<Staged> next = pending.poll();
            try {
                flushes.get().execute(() -> flush(table, batch, next));
                continue;
            } catch (RejectedExecutionException e) {
                log.warn("[infino] the append pool refused an append of {} bulks to {}", next.size(), table, e);
                for (Staged s : next) {
                    if (s.prepared() != null) {
                        InfinoNative.freePrepared(s.prepared());
                    }
                    s.waiter().listener().onFailure(e);
                }
            }
            boolean removed;
            List<Runnable> settled;
            batch.lock.lock();
            try {
                release(batch, next);
                settled = answered(batch, next);
                batch.running--;
                while (batch.running < maxAppends()) {
                    List<Staged> more = take(batch);
                    if (more.isEmpty()) {
                        break;
                    }
                    batch.running++;
                    pending.add(more);
                }
                removed = removeIfForgotten(table, batch);
            } finally {
                batch.lock.unlock();
            }
            runSettled(table, settled);
            if (removed) {
                releaseReads(batch);
            }
        }
    }

    /** Whether a bulk arriving now is refused: an append is running, and the batch behind it or the node's staged bytes are past their bound. */
    private boolean refuse(boolean running, int docs, long bytes) {
        return running && (docs >= maxBatchDocs || bytes >= maxBatchBytes);
    }

    /**
     * Take the next append's bulks, under the batch's lock: the staged bulks
     * in order up to the first that names an id a running append names (it
     * waits for that append, and every bulk after it waits behind it), or
     * the first of another index than the bulks before it or the appends
     * running. Marks the ids the taken bulks name as busy. Empty when
     * nothing can go now. {@link Batch#running} counts the other appends
     * running, not the caller's own, and goes up by one when this takes any.
     *
     * <p>The appends running at once write one index, which {@link #apply}
     * reads their sequence numbers for: the table is named after the index,
     * so writes to an index deleted and created again under that name can be
     * staged behind writes to the old one, and they wait until the old
     * one's appends end.
     */
    private List<Staged> take(Batch batch) {
        List<Staged> taken = new ArrayList<>();
        String index = batch.running > 0 ? batch.runningIndex : null;
        for (Staged s : batch.staged) {
            String uuid = s.waiter().shardId().getIndex().getUUID();
            if (index != null && !index.equals(uuid)) {
                break;
            }
            index = uuid;
            boolean blocked = false;
            for (String id : s.named()) {
                if (batch.busy.containsKey(id)) {
                    blocked = true;
                    break;
                }
            }
            if (blocked) {
                break;
            }
            taken.add(s);
        }
        if (taken.isEmpty()) {
            return taken;
        }
        batch.staged.subList(0, taken.size()).clear();
        batch.runningIndex = index;
        for (Staged s : taken) {
            batch.docs -= s.docs();
            stagedBytes.addAndGet(-s.bytes());
            for (String id : s.named()) {
                batch.busy.merge(id, 1, Integer::sum);
            }
        }
        return taken;
    }

    /** Releases the ids an append's bulks named, under the batch's lock. */
    private static void release(Batch batch, List<Staged> staged) {
        for (Staged s : staged) {
            for (String id : s.named()) {
                batch.busy.computeIfPresent(id, (k, n) -> n == 1 ? null : n - 1);
            }
        }
    }

    /**
     * Marks an append's bulks answered, under the batch's lock, and takes what
     * waited for them ({@link #afterAdmitted}): each settle whose bulks are
     * all answered now. The caller runs them once it lets go of the lock.
     */
    private static List<Runnable> answered(Batch batch, List<Staged> staged) {
        for (Staged s : staged) {
            batch.unanswered.remove(s.ticket());
        }
        if (batch.settles.isEmpty()) {
            return List.of();
        }
        long firstUnanswered = batch.unanswered.isEmpty() ? Long.MAX_VALUE : batch.unanswered.first();
        List<Runnable> ready = new ArrayList<>();
        batch.settles.removeIf(settle -> {
            if (settle.upTo() < firstUnanswered) {
                ready.add(settle.then());
                return true;
            }
            return false;
        });
        return ready;
    }

    /**
     * Run the callbacks of the settles whose bulks are all answered, under no
     * lock. A callback that throws is logged and stops neither the other
     * callbacks nor the appends counted in {@link Batch#running}, whose bulks
     * still start and are answered.
     */
    private static void runSettled(String table, List<Runnable> settled) {
        for (Runnable then : settled) {
            try {
                then.run();
            } catch (Exception e) {
                log.warn("[infino] a callback after the writes admitted to {} failed", table, e);
            }
        }
    }

    /**
     * Run {@code then} once every bulk this node admitted to {@code table}
     * before the call has been answered: written and acknowledged, or failed.
     * A bulk admitted after the call does not hold it back. Runs it on the
     * calling thread when none is pending, and otherwise on the thread that
     * answers the last of them (an append thread).
     *
     * <p>A refresh waits on this ({@link InfinoRefreshActionFilter}): a stock
     * shard acknowledges a write before a refresh that follows it, and the
     * refresh then shows it; here a write is acknowledged when its append
     * commits, so a refresh that did not wait could return while a write
     * accepted before it is still committing, and a search after it would
     * read the document as it stood before that write.
     */
    void afterAdmitted(String table, Runnable then) {
        Batch batch = batches.get(table);
        if (batch == null) {
            then.run();
            return;
        }
        boolean now;
        batch.lock.lock();
        try {
            now = batch.unanswered.isEmpty();
            if (!now) {
                batch.settles.add(new Settle(batch.tickets, then));
            }
        } finally {
            batch.lock.unlock();
        }
        if (now) {
            then.run();
        }
    }

    /**
     * Append the bulks taken for this append and answer them; then, while
     * more can go, take the next ones and append them on this thread, and
     * start appends for any further free slots.
     */
    private void flush(String table, Batch batch, List<Staged> first) {
        List<Staged> staged = first;
        while (true) {
            // The prepared handles are owned by apply(): it hands them to the
            // engine, which releases them whatever the outcome, or releases
            // them itself when it fails before that.
            try {
                Applied applied = applyKeeping(table, batch, staged);
                for (Staged s : staged) {
                    answer(s.waiter(), applied);
                }
            } catch (Exception e) {
                RestStatus retry = e instanceof InfinoNative.InfinoException ie ? ie.retryStatus() : null;
                if (e instanceof UnavailableShardsException) {
                    // Nothing of these bulks was written here: each write is answered 503,
                    // for the client to send again, to the node that writes the table now.
                    log.debug("[infino] {} bulks to {} were not written: the primary is no longer on this node", staged.size(), table);
                    retry = RestStatus.SERVICE_UNAVAILABLE;
                } else if (noteFenced(batch, e)) {
                    // Another node writes the table now: each write is answered 503
                    // for the client to send again, to the node that writes the table
                    // now. Nothing of these bulks was stored: an append fenced partway
                    // answers what landed as written instead ({@link #apply}).
                    log.warn("[infino] {} bulks to {} were refused: another node has taken over the table's writes", staged.size(), table, e);
                    retry = RestStatus.SERVICE_UNAVAILABLE;
                } else {
                    log.warn("[infino] append of {} bulks to {} failed", staged.size(), table, e);
                }
                for (Staged s : staged) {
                    if (retry == null) {
                        s.waiter().listener().onFailure(e);
                    } else {
                        failWrites(s.waiter(), e, retry);
                    }
                }
            }
            List<List<Staged>> more = new ArrayList<>();
            boolean removed;
            List<Runnable> settled;
            batch.lock.lock();
            try {
                release(batch, staged);
                settled = answered(batch, staged);
                batch.running--;
                staged = take(batch);
                if (!staged.isEmpty()) {
                    batch.running++;
                }
                // Releasing these ids may have unblocked bulks for slots another append left free.
                while (batch.running < maxAppends()) {
                    List<Staged> next = take(batch);
                    if (next.isEmpty()) {
                        break;
                    }
                    batch.running++;
                    more.add(next);
                }
                removed = removeIfForgotten(table, batch);
            } finally {
                batch.lock.unlock();
            }
            runSettled(table, settled);
            if (removed) {
                releaseReads(batch);
            }
            start(table, batch, more);
            if (staged.isEmpty()) {
                return;
            }
        }
    }

    /**
     * The documents a batch's updates merge into ({@link #updateBases}): the
     * ids the batch read, each to its source (null for an id the read no
     * longer finds), or the failure of that read.
     */
    record UpdateBases(Set<String> ids, Map<String, String> sources, InfinoNative.InfinoException failure) {
        /** Whether the batch read this id's base, so its update takes it from here rather than reading it alone. */
        boolean read(String id) {
            return ids.contains(id);
        }

        /**
         * The source this id stands at, null for an id the read no longer
         * finds. Throws the read's failure, so a failed read fails only the
         * updates that needed it, as each update's own read did; the rest of
         * the batch is written.
         */
        String base(String id) {
            if (failure != null) {
                throw failure;
            }
            return sources.get(id);
        }
    }

    /**
     * The documents the updates among {@code writes} merge into: each update's
     * id the table holds ({@code existed}) to its source, read by {@code read}
     * in one call for them all. An update whose id is not among them reads its
     * base on its own. One call for the batch rather than one an update: on a
     * hosted account each call is a request the service counts against the
     * account's rate, and a bulk of a thousand updates read one at a time was
     * refused with 429. On a local table the bridge still looks each id up
     * through the id column's index, side by side, so there the one call
     * saves nothing but is no slower. A read that fails is kept, not thrown
     * ({@link UpdateBases#base}), and is not tried again id by id, which
     * would only add requests to an account already refused.
     */
    static UpdateBases updateBases(Collection<Write> writes, Set<String> existed, Function<Set<String>, Map<String, InfinoNative.Doc>> read) {
        Set<String> ids = new HashSet<>();
        for (Write w : writes) {
            if (w.update() != null && existed.contains(w.id())) {
                ids.add(w.id());
            }
        }
        Map<String, String> sources = new HashMap<>();
        if (ids.isEmpty()) {
            return new UpdateBases(ids, sources, null);
        }
        Map<String, InfinoNative.Doc> docs;
        try {
            docs = read.apply(ids);
        } catch (InfinoNative.InfinoException e) {
            return new UpdateBases(ids, sources, e);
        }
        for (String id : ids) {
            InfinoNative.Doc doc = docs.get(id);
            sources.put(id, doc == null ? null : doc.source());
        }
        return new UpdateBases(ids, sources, null);
    }

    /**
     * {@link #apply}, for a table of index state management one at a time and
     * beside what is kept of its writes ({@link InfinoKeptWrites}): the kept
     * rows are sent to the service first when they are due, or when the batch
     * holds a write that is never kept: a person's request is answered by
     * whether the account is full now, not by whether it was some seconds ago.
     */
    private Applied applyKeeping(String table, Batch batch, List<Staged> staged) {
        ShardId shard = staged.isEmpty() ? null : staged.get(0).waiter().shardId();
        if (shard == null || !InfinoKeptWrites.keepsFor(shard.getIndexName())) {
            return apply(table, batch, staged, null);
        }
        InfinoKeptWrites keeping = kept.computeIfAbsent(table, InfinoKeptWrites::new);
        keeping.turn.lock();
        try {
            try {
                writeBack(keeping, shard, keeping.due() || staged.stream().anyMatch(InfinoWriter::holdsUnkeepable));
            } catch (RuntimeException e) {
                // They stay kept, and the batch is judged on its own; its prepared rows are released by apply.
                log.debug("[infino] the kept writes to {} could not be written back", table, e);
            }
            try {
                return apply(table, batch, staged, keeping);
            } catch (InfinoNative.InfinoException e) {
                if (e.fenced()) {
                    keeping.drop("another node writes the table now");
                }
                throw e;
            }
        } finally {
            writeBackLater(table, keeping, shard);
            keeping.turn.unlock();
        }
    }

    /** Whether a bulk holds an index write that is never kept, as its source alone tells: an update is judged once its document is made. */
    private static boolean holdsUnkeepable(Staged staged) {
        String index = staged.waiter().indexName();
        return staged.waiter()
            .outcomes()
            .stream()
            .map(Outcome::write)
            .anyMatch(w -> w != null && w.source() != null && !InfinoKeptWrites.keeps(index, w.id(), w.source(), true));
    }

    /**
     * Write {@code keeping}'s rows back when {@code due}, on the copy that kept
     * them: once another copy writes the table, or the index was made again,
     * they are dropped, since that writer started from the table. Nothing is
     * sent while the cluster blocks writes, when this node may have been
     * replaced without knowing. Under {@link InfinoKeptWrites#turn}.
     */
    private static void writeBack(InfinoKeptWrites keeping, ShardId shard, boolean due) {
        if (!keeping.holds()) {
            return;
        }
        ClusterService clusters = InfinoServices.clusterService();
        Writer writer = clusters == null ? Writer.UNKNOWN : writer(clusters.state(), shard.getIndex());
        if (!writer.here() || !keeping.keptAs(writer.allocation(), shard.getIndex().getUUID())) {
            keeping.drop("this copy of the index no longer writes it");
        } else if (due && (clusters == null || clusters.state().blocks().globalBlockedException(ClusterBlockLevel.WRITE) == null)) {
            keeping.writeBack();
        }
    }

    /** Try {@link #writeBack} again after {@link InfinoKeptWrites#RETRY_NANOS} while rows are kept, so they reach the table though no write follows. */
    private void writeBackLater(String table, InfinoKeptWrites keeping, ShardId shard) {
        if (!keeping.holds() || keeping.scheduled || InfinoServices.threadPool() == null) {
            return;
        }
        keeping.scheduled = true;
        InfinoServices.forkAfter(
            InfinoPlugin.APPEND_POOL,
            InfinoKeptWrites.RETRY_NANOS,
            e -> keeping.scheduled = false, // the append pool is full: the next write tries again
            () -> {
                keeping.turn.lock();
                try {
                    keeping.scheduled = false;
                    writeBack(keeping, shard, true);
                } catch (RuntimeException e) {
                    log.debug("[infino] the kept writes to {} could not be written back", table, e);
                } finally {
                    writeBackLater(table, keeping, shard);
                    keeping.turn.unlock();
                }
            }
        );
    }

    /**
     * The documents among {@code ids} kept for {@code index}'s table by this
     * node as the copy {@code allocation} that writes it
     * ({@link InfinoKeptWrites#docs}); none on any other node.
     */
    Map<String, InfinoNative.Doc> keptDocs(String table, Index index, String allocation, Collection<String> ids) {
        InfinoKeptWrites keeping = kept.get(table);
        return keeping == null || !keeping.keptAs(allocation, index.getUUID()) ? Map.of() : keeping.docs(ids);
    }

    /**
     * Keep the last writes of a batch the full account refused, those that
     * may be kept and fit, and take them out of {@code refused}, so they are
     * answered as written. {@code stored} is what the table itself holds of
     * the batch's ids. A document the table could not take is not kept.
     */
    private static void keepRefused(
        InfinoKeptWrites keeping,
        ShardId shard,
        String allocation,
        String table,
        Collection<Outcome> last,
        Map<Outcome, String> merged,
        Map<Outcome, List<String>> mergedIgnored,
        Map<Outcome, String> mapped,
        Map<Outcome, Written> written,
        Map<String, InfinoNative.Stored> stored,
        Map<String, InfinoNative.PreparedFailure> refused
    ) {
        for (Outcome o : last) {
            String id = o.write().id();
            InfinoNative.PreparedFailure failure = refused.get(id);
            if (failure == null || !failure.accountFull()) {
                continue;
            }
            Written w = written.get(o);
            boolean update = merged.containsKey(o);
            String source = update ? merged.get(o) : o.write().source();
            String forTable = update ? InfinoMappedValues.framed(source, mapped.get(o)) : o.write().forTable();
            List<String> ignored = update ? mergedIgnored.get(o) : o.write().ignored();
            if (!InfinoKeptWrites.keeps(shard.getIndexName(), id, source, w.existed()) || InfinoNative.checkDoc(table, forTable, ignored) != null) {
                continue;
            }
            Long replaces = stored.containsKey(id) ? stored.get(id).seq() : null;
            if (keeping.keep(id, new InfinoKeptWrites.Row(source, forTable, ignored, w.seq(), w.version(), replaces), allocation, shard.getIndex().getUUID())) {
                refused.remove(id);
            }
        }
    }

    /** What an append answers while rows are kept, without asking the service: every row refused as on a full account ({@link #keepRefused} takes those it may). */
    private static Appended notAsked(List<Staged> staged, Collection<Outcome> last, Map<Outcome, Written> written) {
        for (Staged s : staged) {
            InfinoNative.freePrepared(s.prepared());
        }
        Map<String, InfinoNative.PreparedFailure> refused = new HashMap<>();
        for (Outcome o : last) {
            if (!o.write().deletes() && !written.get(o).deleted()) {
                refused.put(
                    o.write().id(),
                    new InfinoNative.PreparedFailure(0, refused.size(), InfinoNative.ACCOUNT_FULL, false, RestStatus.TOO_MANY_REQUESTS, false, false, false)
                );
            }
        }
        return new Appended(refused, false, false);
    }

    /**
     * Write the batch: the rows of ids the table already holds replace
     * those rows in the same mutation as the append (so a failed write
     * leaves the old rows), ids whose last write is a delete are tombstoned
     * in a mutation after it (the engine replaces rows one for one, so a
     * delete with no row in its place is a mutation of its own), and a write
     * that meets a conflict (a create over a document, or a sequence-number
     * condition the document does not meet) is left out.
     *
     * <p>Owns the prepared handles. The engine releases every handle it is
     * handed, on success and on failure alike, and the folded path releases
     * them before it prepares afresh; so a handle is released here only when
     * this fails before either, on the reads of the table that come first.
     * Releasing one twice corrupts the native heap.
     */
    private Applied apply(String table, Batch batch, List<Staged> staged, InfinoKeptWrites keeping) {
        Set<String> lookups = new HashSet<>();
        for (Staged s : staged) {
            for (Outcome o : s.waiter().outcomes()) {
                if (o.write() != null && o.write().lookup()) {
                    lookups.add(o.write().id());
                }
            }
        }
        Set<String> existed;
        Map<String, InfinoNative.Stored> stored;
        // As the table holds them, without what is kept over it.
        Map<String, InfinoNative.Stored> inTable;
        String allocation;
        // The document each update's id stands at in the table, read for all the batch's updates at once.
        UpdateBases bases;
        boolean latest;
        long latestSet;
        try {
            Writer writer = writer(staged);
            allocation = writer.allocation();
            // The appends running at once write one index ({@link #take}).
            String index = staged.isEmpty() ? null : staged.get(0).waiter().shardId().getIndex().getUUID();
            ShardId shard = staged.isEmpty() ? null : staged.get(0).waiter().shardId();
            ReadSetting read = readSeq(batch, table, index, writer, shard);
            latest = read.latest();
            latestSet = read.set();
            // Which ids the table holds, with the sequence number (a conditioned write
            // is checked against it) and version (each write counts on from it) of
            // each, in one probe.
            final boolean readLatest = latest;
            inTable = onceSeen(table, () -> InfinoNative.stored(table, lookups, readLatest), UNSEEN_TABLE_DELAYS_MS, pause);
            stored = keeping == null ? inTable : keeping.over(lookups, inTable);
            existed = stored.keySet();
            List<Write> writes = new ArrayList<>();
            for (Staged s : staged) {
                for (Outcome o : s.waiter().outcomes()) {
                    if (o.write() != null) {
                        writes.add(o.write());
                    }
                }
            }
            bases = updateBases(writes, existed, ids -> {
                Map<String, InfinoNative.Doc> docs = onceSeen(table, () -> InfinoNative.docsOf(table, ids, readLatest), UNSEEN_TABLE_DELAYS_MS, pause);
                if (keeping != null) {
                    docs.putAll(keeping.docs(ids));
                }
                return docs;
            });
        } catch (RuntimeException e) {
            // The handles never reached the engine: released here, once.
            for (Staged s : staged) {
                InfinoNative.freePrepared(s.prepared());
            }
            throw e;
        }
        // Each write in the order the batch staged it, against its document as
        // the writes before it left it: a conflict is left out of the write, and
        // every other write is given the next sequence number.
        Map<Outcome, Written> written = new IdentityHashMap<>();
        // The sequence number each id's document stands at after the writes so far; null once deleted.
        Map<String, Long> standing = new HashMap<>();
        // The version each id stands at after the writes so far, a deleted one's included.
        Map<String, Long> versions = new HashMap<>();
        long now = System.nanoTime();
        long gcNanos = staged.isEmpty() ? 0L : gcDeletesNanos(staged.get(0).waiter().shardId());
        // The document each id stands at after the writes so far, for an update to merge into; null once deleted.
        Map<String, String> documents = new HashMap<>();
        // The document each update became, and the values the mapper read from it when the bridge refuses it alone.
        Map<Outcome, String> merged = new IdentityHashMap<>();
        Map<Outcome, String> mapped = new IdentityHashMap<>();
        // The paths of the fields the mapper ignored in each update's document.
        Map<Outcome, List<String>> mergedIgnored = new IdentityHashMap<>();
        // The mapper of the index when its documents may have a field it ignores; parsed against once, at the first update.
        Map<ShardId, Optional<MapperService>> ignoring = new HashMap<>();
        // The last write of each id that goes to the table.
        Map<String, Outcome> last = new LinkedHashMap<>();
        // The ids of each bulk a write was refused for as not mapped yet: the bulk's
        // later writes of such an id are refused with it, so the bulk sends them
        // again together and they land in the order the bulk gave them.
        Map<Waiter, Set<String>> heldBack = new IdentityHashMap<>();
        boolean folded = false;
        // Numbers are taken in turn with the other appends running for the table.
        // An update reads its base here too, under the lock; the ids it reads no
        // running append writes.
        synchronized (batch.seqLock) {
            try {
                for (Staged s : staged) {
                    ShardId shardId = s.waiter().shardId();
                    for (Outcome o : s.waiter().outcomes()) {
                        Write w = o.write();
                        if (w == null) {
                            continue;
                        }
                        Long current = standing.containsKey(w.id())
                            ? standing.get(w.id())
                            : existed.contains(w.id()) ? stored.get(w.id()).seq() : null;
                        // The version the id stands at, and whether it stands deleted (or was never written).
                        long version;
                        if (versions.containsKey(w.id())) {
                            version = versions.get(w.id());
                        } else if (existed.contains(w.id())) {
                            version = stored.get(w.id()).version();
                        } else {
                            Deleted d = batch.deleted(w.id(), now, gcNanos);
                            version = d == null ? Versions.NOT_FOUND : d.version();
                        }
                        Set<String> behind = heldBack.get(s.waiter());
                        Exception rejection = behind != null && behind.contains(w.id())
                            ? new InfinoDynamicMapping.NotMappedYet(heldBack(w.id()), null)
                            : rejection(shardId, o, current);
                        if (rejection == null) {
                            rejection = InfinoDocumentVersion.versionConflict(shardId, o.item(), version, current == null);
                        }
                        // Whether this is an update whose script deleted its document.
                        boolean deletes = false;
                        if (rejection == null && w.update() != null) {
                            // The base is the write before it in this batch, else the table,
                            // which holds every append of its id before this one: no running
                            // append writes its id.
                            try {
                                String base = documents.containsKey(w.id()) ? documents.get(w.id()) : current == null ? null
                                    : bases.read(w.id()) ? bases.base(w.id())
                                    : latest ? InfinoNative.getSourceLatest(table, w.id())
                                    : InfinoNative.getSourceFresh(table, w.id());
                                String document = null;
                                if (w.update().script() == null) {
                                    document = InfinoBulkActionFilter.merge(base, w.update());
                                } else {
                                    InfinoScriptedUpdate.Change change = null;
                                    try {
                                        // A script that did not compile as the update was staged fails where stock compiles it.
                                        if (w.compileFailure() != null && InfinoScriptedUpdate.compiles(w.update(), base != null && !base.isEmpty())) {
                                            throw w.compileFailure();
                                        }
                                        change = InfinoScriptedUpdate.run(
                                            shardId,
                                            w.update(),
                                            base,
                                            current == null ? SequenceNumbers.UNASSIGNED_SEQ_NO : current,
                                            PRIMARY_TERM,
                                            current == null ? VERSION : version
                                        );
                                    } catch (RuntimeException e) {
                                        // The script failed, or found no document and nothing to upsert: this update alone fails, as stock fails it.
                                        rejection = e;
                                    }
                                    if (change != null && change.op() == InfinoScriptedUpdate.Op.NOOP) {
                                        // The script writes nothing: the document stays as the writes before it left it.
                                        written.put(o, new Written(SequenceNumbers.UNASSIGNED_SEQ_NO, current != null, null, false, change.noop(), version, null));
                                        continue;
                                    }
                                    deletes = change != null && change.op() == InfinoScriptedUpdate.Op.DELETE;
                                    document = change == null ? null : change.document();
                                }
                                if (rejection == null && !deletes && document == null) {
                                    rejection = new DocumentMissingException(shardId, w.id());
                                } else if (rejection == null && !deletes) {
                                    MapperService mappers = ignoring.computeIfAbsent(
                                        shardId,
                                        id -> Optional.ofNullable(InfinoIgnored.ignoring(id.getIndex()))
                                    ).orElse(null);
                                    List<String> ignored = null;
                                    String values = null;
                                    try {
                                        ParsedDocument parsed = InfinoIgnored.parsed(mappers, shardId.getIndexName(), w.id(), document, w.update().routing());
                                        ignored = InfinoIgnored.of(parsed);
                                        // An ignored field that keeps some of its values keeps those the mapper read, as an index write does.
                                        values = InfinoMappedValues.ofIgnored(parsed, mappers, ignored);
                                    } catch (RuntimeException e) {
                                        // The mapper refuses the merged document, as a shard's would: this update alone fails.
                                        rejection = e;
                                    }
                                    String why = ignored == null ? null : InfinoNative.checkDoc(table, InfinoMappedValues.framed(document, values), ignored);
                                    if (why != null && values != null) {
                                        // Refused with them: the values never cost a document the columns take alone.
                                        values = null;
                                        why = InfinoNative.checkDoc(table, document, ignored);
                                    } else if (why != null) {
                                        try {
                                            MapperService reading = InfinoMappedValues.mappers(shardId.getIndex());
                                            values = InfinoMappedValues.parse(reading, s.waiter().indexName(), w.id(), document, w.update().routing());
                                            if (values != null) {
                                                why = InfinoNative.checkDoc(table, InfinoMappedValues.framed(document, values), ignored);
                                            }
                                        } catch (InfinoNative.InfinoException e) {
                                            throw e;
                                        } catch (RuntimeException e) {
                                            // The mapper refuses the merged document: the update fails as stock fails it.
                                            rejection = e;
                                        }
                                    }
                                    if (rejection == null && InfinoNative.notMappedYet(why)) {
                                        // The document the update made adds a field the table's mapping does
                                        // not hold yet: sent again, with that document's fields mapped first.
                                        rejection = new InfinoDynamicMapping.NotMappedYet(why, document);
                                    } else if (rejection == null && why != null) {
                                        rejection = refused(why);
                                    } else if (rejection == null) {
                                        merged.put(o, document);
                                        mergedIgnored.put(o, ignored);
                                        if (values != null) {
                                            mapped.put(o, values);
                                        }
                                    }
                                }
                            } catch (InfinoNative.InfinoException e) {
                                // Not read or not checked: this update alone fails, with a status that says it may be tried again.
                                rejection = e;
                            } catch (MapperParsingException e) {
                                // An upsert document that is no JSON document: this update alone fails, as stock fails it.
                                rejection = e;
                            }
                        }
                        if (rejection != null) {
                            if (rejection instanceof InfinoDynamicMapping.NotMappedYet) {
                                heldBack.computeIfAbsent(s.waiter(), k -> new HashSet<>()).add(w.id());
                            }
                            written.put(o, new Written(SequenceNumbers.UNASSIGNED_SEQ_NO, current != null, rejection));
                            folded |= carriesRow(o); // the prepared batches carry its row; only the folded path leaves it out
                            continue;
                        }
                        String document = merged.containsKey(o) ? merged.get(o) : w.source();
                        long seq = batch.nextSeq++;
                        long next = InfinoDocumentVersion.next(o.item(), version);
                        written.put(o, new Written(seq, current != null, null, deletes, null, next, merged.get(o)));
                        standing.put(w.id(), document == null ? null : seq);
                        versions.put(w.id(), next);
                        documents.put(w.id(), document);
                        if (last.put(w.id(), o) != null) {
                            folded = true; // the same id twice in one batch: written twice, or written and deleted
                        }
                        folded |= w.update() != null; // its document was made here: only the folded path prepares it
                    }
                }
            } catch (RuntimeException e) {
                // An update's read of the table failed: the handles never reached the engine.
                for (Staged s : staged) {
                    InfinoNative.freePrepared(s.prepared());
                }
                throw e;
            }
        }
        List<String> replaced = new ArrayList<>();
        List<String> tombstones = new ArrayList<>();
        for (Outcome o : last.values()) {
            Write w = o.write();
            if (!existed.contains(w.id())) {
                continue; // a new id: its row is appended, and there is nothing to replace
            }
            if (w.deletes() || written.get(o).deleted()) {
                tombstones.add(w.id());
            } else {
                replaced.add(w.id());
            }
        }
        Appended appended;
        try {
            // Both paths release every handle: the engine does on the prepared
            // path, the folded path up front. Nothing after this may release one.
            appended = keeping != null && keeping.holds() ? notAsked(staged, last.values(), written)
                : folded ? appendFolded(table, staged, last.values(), merged, mergedIgnored, mapped, written, replaced)
                : appendPrepared(table, staged, written, replaced);
        } finally {
            // A read after the write must see the table, not a prefetched copy.
            InfinoNative.forgetSources(table, last.keySet());
            // And on the hosted service, not a snapshot from before the append.
            InfinoReadWindow.committed(table, new HashSet<>(last.keySet()));
        }
        Map<String, InfinoNative.PreparedFailure> refused = appended.refused();
        if (keeping != null && !appended.fenced()) {
            keepRefused(keeping, staged.get(0).waiter().shardId(), allocation, table, last.values(), merged, mergedIgnored, mapped, written, inTable, refused);
        }
        if (appended.fenced()) {
            // Another node took the table over partway through the append. What landed is
            // answered as written, so a client does not store an auto-id document twice;
            // the rest is answered 503, and so are the deletes, which are not sent.
            markFenced(batch);
            log.warn("[infino] {} documents to {} were refused partway through a write: another node has taken over the table's writes", refused.size(), table);
            remember(batch, last.values(), written, refused, now, gcNanos);
            return new Applied(refused, written, Set.copyOf(tombstones), tombstones.isEmpty() ? null : fencedOut(table));
        }
        if (latest && appended.committed()) {
            readsCaughtUp(batch, latestSet);
        }
        try {
            // The deletes are a mutation of their own after the append, which has
            // committed by now: when they fail, the appended writes are answered as
            // written and only the writes of the ids the deletes name as failed, so a
            // client retries just those, and a delete retried removes what it names.
            // An id here appended no row: its last write deletes it, and its writes
            // before that were folded into the delete ({@link #answer}).
            RestStatus ended = endedBy(refused);
            if (!tombstones.isEmpty() && ended != null) {
                // The hosted service ended the append (a rate limit, or no answer): the
                // deletes would meet the same service, so they are not sent, and are
                // answered with the append's status for the client to send again.
                boolean unanswered = ended == RestStatus.SERVICE_UNAVAILABLE;
                RuntimeException notSent = new InfinoNative.InfinoException(
                    "[infino] delete of " + tombstones.size() + " ids from " + table + " was not sent: the hosted service "
                        + (unanswered ? "did not answer the append before it" : "turned the append before it away for the account's request rate")
                        + "; try again later",
                    ended,
                    unanswered
                );
                return new Applied(refused, written, Set.copyOf(tombstones), notSent);
            }
            if (!tombstones.isEmpty()) {
                int rc;
                try {
                    rc = InfinoNative.deleteOsids(table, tombstones.toArray(new String[0]), tombstones.size());
                } finally {
                    InfinoReadWindow.committed(table, new HashSet<>(tombstones));
                }
                if (rc != 0) {
                    RuntimeException failed = InfinoNative.deleteFailed(table, tombstones.size(), rc);
                    noteFenced(batch, failed);
                    log.warn("[infino] the batch's writes to {} committed, its deletes did not", table, failed);
                    return new Applied(refused, written, Set.copyOf(tombstones), failed);
                }
                if (keeping != null) {
                    keeping.remove(tombstones);
                }
                if (latest) {
                    readsCaughtUp(batch, latestSet);
                }
            } else if (!appended.committed()) {
                checkWriter(table, batch, written);
            }
            return new Applied(refused, written, Set.of(), null);
        } finally {
            // Whether or not the deletes landed: a remembered version is read only for an
            // id the table holds no row for, so a delete that did not land leaves its row,
            // whose stored version is read instead.
            remember(batch, last.values(), written, refused, now, gcNanos);
        }
    }

    /**
     * After an append: remember the version each id the batch deleted stands
     * at ({@link Batch#deletedVersions}), and forget it for an id the batch
     * wrote again, whose row now holds its version. A write the bridge
     * refused ({@code refused}) changed nothing. Sweeps the deletes past
     * {@code gcNanos} once the batch remembers many.
     */
    private static void remember(
        Batch batch,
        Collection<Outcome> last,
        Map<Outcome, Written> written,
        Map<String, InfinoNative.PreparedFailure> refused,
        long now,
        long gcNanos
    ) {
        synchronized (batch.seqLock) {
            for (Outcome o : last) {
                String id = o.write().id();
                Written done = written.get(o);
                if (refused.containsKey(id)) {
                    continue;
                }
                if (o.write().deletes() || done.deleted()) {
                    batch.deletedVersions.put(id, new Deleted(done.version(), now));
                } else {
                    batch.deletedVersions.remove(id);
                }
            }
            if (batch.deletedVersions.size() > DELETED_VERSIONS_SWEEP_AT) {
                batch.deletedVersions.values().removeIf(d -> now - d.atNanos() > gcNanos);
            }
        }
    }

    /** How long a deleted id's version is remembered: its index's {@code index.gc_deletes}, as stock keeps it. */
    private static long gcDeletesNanos(ShardId shardId) {
        ClusterService clusters = InfinoServices.clusterService();
        IndexMetadata md = clusters == null ? null : clusters.state().metadata().index(shardId.getIndex());
        TimeValue gc = md == null
            ? IndexSettings.INDEX_GC_DELETES_SETTING.getDefault(Settings.EMPTY)
            : IndexSettings.INDEX_GC_DELETES_SETTING.get(md.getSettings());
        return gc.nanos();
    }

    /**
     * Stop {@code table}'s batch reading the latest commit ({@link Reads#latest})
     * and let go of the connection it holds for it: this node's copy of the
     * shard is closing. A write here after it reads the table's latest
     * commit again, as a copy that starts writing does.
     */
    void stopReadingLatest(String table) {
        stopReadingLatestOf(table);
    }

    /**
     * Forget {@code table}, which was dropped: its batch goes now, or once no
     * write is staged or running for it ({@link Batch#forgotten}), so a node
     * that creates and drops indices all day does not keep one for every
     * table it wrote. A table made again under the name reads its highest
     * sequence number afresh.
     */
    void forget(String table) {
        kept.remove(table);
        stopReadingLatestOf(table);
        Batch batch = batches.get(table);
        if (batch == null) {
            return;
        }
        batch.lock.lock();
        try {
            batch.forgotten = true;
            removeIfForgotten(table, batch);
        } finally {
            batch.lock.unlock();
        }
    }

    /** Whether a batch is kept for {@code table}; for tests. */
    boolean keeps(String table) {
        return batches.containsKey(table);
    }

    /** For tests: whether the calling thread holds {@code table}'s sequence lock. */
    boolean holdsSeqLock(String table) {
        Batch batch = batches.get(table);
        return batch != null && Thread.holdsLock(batch.seqLock);
    }

    private void stopReadingLatestOf(String table) {
        Batch batch = batches.get(table);
        if (batch != null) {
            releaseReads(batch);
        }
    }

    /**
     * Stop {@code batch}'s reads reading the latest commit, and let go of the
     * connection they hold for it. Not under the batch's lock: an append holds
     * {@link Batch#seqLock} through its base reads.
     */
    private static void releaseReads(Batch batch) {
        synchronized (batch.seqLock) {
            boolean held = batch.reads.latest();
            batch.reads = Reads.NONE;
            if (!held) {
                return;
            }
            batch.readLatestSet++;
        }
        InfinoNative.releaseLatest(batch.table);
    }

    /**
     * Whether this node's own connection has read {@code table}'s latest
     * commit: it started writing the table as the copy {@code allocation}
     * and an append it started since has committed ({@link Reads#latest}
     * cleared), so the last commit is its own. Until then, another copy may
     * have committed last. Takes no lock: a realtime read asks this, and an
     * append holds the batch's lock through its base reads.
     */
    boolean caughtUp(String table, String allocation) {
        Batch batch = batches.get(table);
        if (batch == null || allocation == null) {
            return false;
        }
        Reads reads = batch.reads;
        return !reads.latest() && allocation.equals(reads.allocation());
    }

    /**
     * For tests: {@code table}'s reads as an append that starts writing it as
     * the copy {@code allocation} leaves them, without reading the table's
     * highest sequence number; the setting it returns is what
     * {@link #committedUnder} takes.
     */
    long readingLatestAs(String table, String allocation) {
        Batch batch = batches.computeIfAbsent(table, Batch::new);
        synchronized (batch.seqLock) {
            batch.readLatest();
            batch.reads = new Reads(allocation, true);
            return batch.readLatestSet;
        }
    }

    /** For tests: an append begun under the reads' setting {@code set} ({@link #readingLatestAs}) has committed to {@code table}. */
    void committedUnder(String table, long set) {
        readsCaughtUp(batches.get(table), set);
    }

    /**
     * This node has committed to the batch's table since its reads were set
     * to read the latest commit ({@link Reads#latest}), as the setting
     * {@code set} counts: its connection now reads from that commit on, so
     * the reads go back to it. A setting made since is left as it is.
     */
    private static void readsCaughtUp(Batch batch, long set) {
        synchronized (batch.seqLock) {
            if (!batch.reads.latest() || batch.readLatestSet != set) {
                return;
            }
            batch.reads = new Reads(batch.reads.allocation(), false);
        }
        // Outside the lock: the release waits for a latest read opening the
        // connection, which this table's appends need not wait for.
        InfinoNative.releaseLatest(batch.table);
    }

    /** What an append did: the documents the bridge did not take, by id, whether it committed any row, and whether another node took the table over partway. */
    private record Appended(Map<String, InfinoNative.PreparedFailure> refused, boolean committed, boolean fenced) {}

    /**
     * The copy of an index that writes its table, as a node's cluster state
     * names it, the epoch this node takes the writes over at when it starts
     * writing as that copy ({@link InfinoFence}), and whether the copy is on
     * this node: null, {@link InfinoFence#NONE} and true on a node with no
     * cluster state (a test). While the state names no active copy, none is
     * here: a node writes only as the copy the cluster names, under the
     * token of the takeover it made as that copy. {@code takesOver} is false
     * while a node of the cluster runs a build from before fences
     * ({@link InfinoFence#everyNodeFences}): a table not taken over yet is
     * then left so.
     */
    record Writer(String allocation, long epoch, boolean here, boolean takesOver) {
        static final Writer UNKNOWN = new Writer(null, InfinoFence.NONE, true, false);
    }

    /** The copy of the batch's index that writes its table, as this node's cluster state names it. */
    private static Writer writer(List<Staged> staged) {
        ClusterService clusters = InfinoServices.clusterService();
        if (clusters == null || staged.isEmpty()) {
            return Writer.UNKNOWN;
        }
        return writer(clusters.state(), staged.get(0).waiter().shardId().getIndex());
    }

    /**
     * The copy of {@code index} that writes its table in {@code state}, and
     * its epoch: the version of {@code state}, the first in which this node
     * found the copy writing (a node asks only when the copy changed). A
     * later cluster state names a later writer, so the writer that took over
     * last holds the highest epoch; a node that wakes with an old cluster
     * state holds an old one.
     */
    static Writer writer(ClusterState state, Index index) {
        String allocation = InfinoBulkActionFilter.writerAllocation(state, index);
        String node = InfinoBulkActionFilter.writerNode(state, index);
        boolean here = node != null && node.equals(state.nodes().getLocalNodeId());
        return new Writer(allocation, allocation == null ? InfinoFence.NONE : state.version(), here, InfinoFence.everyNodeFences(state.nodes()));
    }

    /** What a bulk staged on this node is refused with once the copy that writes its table is on another node, or the state names none: a client retries it. */
    static UnavailableShardsException movedAway(ShardId shard) {
        return new UnavailableShardsException(shard, "the primary is no longer on this node, so the bulk was not written here");
    }

    /**
     * Whether {@code e} is the table refusing this node because another node
     * took its writes over. Then the copy this node wrote it as is
     * fenced out, and its writes are refused without a call to the table
     * until the cluster state names another ({@link Batch#fencedOut}).
     */
    private static boolean noteFenced(Batch batch, Exception e) {
        if (!(e instanceof InfinoNative.InfinoException ie) || !ie.fenced()) {
            return false;
        }
        markFenced(batch);
        return true;
    }

    /** Name the copy this node wrote the table as fenced out ({@link Batch#fencedOut}). */
    private static void markFenced(Batch batch) {
        synchronized (batch.seqLock) {
            // A takeover the table refused has named the copy it tried already.
            if (batch.fencedOut == null) {
                batch.fencedOut = batch.reads.allocation();
            }
        }
    }

    /** What this node's writes to {@code table} are refused with once another node has fenced it out. */
    static InfinoNative.InfinoException fencedOut(String table) {
        return InfinoNative.InfinoException.fenced("[infino] this node no longer writes table " + table + ": another node has taken over its writes");
    }

    /**
     * Before writes a batch did not commit are answered (deletes of absent
     * documents, conflicts, refusals), make sure no other node has taken
     * over the table: a node that was paused or cut off answers from what it
     * read of the table, which a newer writer may have changed since, and a
     * commit that would have told it so was never tried
     * ({@link InfinoNative#checkWriter}). A batch with no write, or a node
     * that took nothing over, checks nothing. A check that fails for another
     * reason (the storage did not answer) leaves the answers unconfirmed, so
     * the writes are answered 503 for the client to send again.
     */
    private static void checkWriter(String table, Batch batch, Map<Outcome, Written> written) {
        long epoch;
        synchronized (batch.seqLock) {
            epoch = batch.epoch;
        }
        if (epoch == InfinoFence.NONE || written.isEmpty()) {
            return;
        }
        try {
            InfinoNative.checkWriter(table);
        } catch (RuntimeException e) {
            if (noteFenced(batch, e) || (e instanceof InfinoNative.InfinoException ie && ie.retryStatus() != null)) {
                throw e;
            }
            InfinoNative.InfinoException unconfirmed = new InfinoNative.InfinoException(
                "[infino] whether this node still writes " + table + " could not be read, so nothing of the batch is confirmed: " + e.getMessage(),
                RestStatus.SERVICE_UNAVAILABLE,
                true
            );
            unconfirmed.addSuppressed(e);
            throw unconfirmed;
        }
    }

    /**
     * Why a write is left out before its document is made, or null when it
     * goes on: {@code current} is the sequence number of its document as the
     * writes before it left it, null when there is none. A create over a
     * document conflicts. An update of no document is missing (404) whatever
     * its sequence-number condition, as stock reads the document before it
     * checks one; an index or a delete of no document conflicts (409) when it
     * carries one.
     */
    static Exception rejection(ShardId shardId, Outcome o, Long current) {
        Write w = o.write();
        if (w.create() && current != null) {
            return new VersionConflictEngineException(shardId, w.id(), "document already exists");
        }
        if (w.update() != null && current == null && InfinoDocumentVersion.seqConditioned(o.item())) {
            return new DocumentMissingException(shardId, w.id());
        }
        return InfinoDocumentVersion.conflict(shardId, o.item(), current);
    }

    /** How the bridge's reason starts when a data stream's document lacks one timestamp. */
    static final String NO_TIMESTAMP = "documents must contain a single-valued timestamp field";

    /**
     * How the bridge's reasons start when a keyword value is too long for one term, in an indexed
     * keyword or in one with doc values only: Lucene's own refusals, word for word, which stock
     * answers as an {@code illegal_argument_exception}.
     */
    private static final List<String> TOO_LONG_FOR_ONE_TERM = List.of(
        "Document contains at least one immense term in field=",
        "DocValuesField \""
    );

    /** Whether the bridge's reason is Lucene's refusal of a keyword value too long for one term. */
    static boolean tooLongForOneTerm(String why) {
        return TOO_LONG_FOR_ONE_TERM.stream().anyMatch(why::startsWith);
    }

    /**
     * A document the table's columns refused at a shard's write (shard mode), answered as stock
     * answers it: a keyword value too long for one term fails with Lucene's reason as it stands, any
     * other refusal as a document the mapper could not parse.
     */
    static Exception refusedAtWrite(String why) {
        return tooLongForOneTerm(why) ? new IllegalArgumentException(why) : new MapperParsingException("[infino] " + why);
    }

    /**
     * A document the bridge refused, answered as stock answers it: a data stream's document without
     * one timestamp fails the parse, and a keyword value too long for one term fails with Lucene's
     * reason as it stands.
     */
    static Exception refused(String why) {
        if (why.startsWith(NO_TIMESTAMP)) {
            return new MapperParsingException("failed to parse", new IllegalArgumentException(why));
        }
        if (tooLongForOneTerm(why)) {
            return new IllegalArgumentException(why);
        }
        return new IllegalArgumentException("[infino] " + why);
    }

    /**
     * Why a write is refused, unwritten, when an earlier write of {@code id}
     * in its bulk was refused for a field its table's mapping does not hold
     * yet: sent again with it, after it, so neither lands out of the bulk's
     * order ({@link InfinoDynamicMapping.NotMappedYet}).
     */
    static String heldBack(String id) {
        return InfinoNative.NOT_MAPPED_YET + "an earlier write of [" + id + "] in this bulk waits for its fields to be mapped; this one is written after it";
    }

    /**
     * The failure of a write the bridge did not take: a refusal of its
     * document is a 400 ({@link #refused}), which a client does not send
     * again, and so is a document larger than the node's memory budget lets
     * one write hold ({@link InfinoNative.PreparedFailure#neverFits}), as no
     * try of it passes until the setting is raised; a document the hosted service turned away for the account's
     * request rate, or the engine had no room for in the node's memory
     * budget, or refused because the account is full
     * ({@link InfinoNative#accountFull}), is a 429, as a stock shard answers a write it has no room for,
     * which a client sends again. Nothing of it was written, so the write
     * sent again is stored once. A document whose call the service did not
     * answer is a 503, which a client sends again too, and so is one the
     * bridge appended but whose id's old rows it could not delete: sent
     * again, it finds several rows and replaces them with one, unless it is
     * sent with a version or sequence number to match, which several rows
     * answer with a conflict, keeping them.
     */
    static BulkItemResponse.Failure notTaken(String index, String id, InfinoNative.PreparedFailure f) {
        if (InfinoNative.notMappedYet(f.reason())) {
            // Refused before the append, for a field its table's mapping does not hold yet: sent again once it does.
            InfinoDynamicMapping.NotMappedYet cause = new InfinoDynamicMapping.NotMappedYet(f.reason(), null);
            return new BulkItemResponse.Failure(index, id, cause, cause.status());
        }
        if (f.status() == null || f.neverFits()) {
            // Refused for what it carries, or too large for the node's memory budget however long it waits: a 400.
            return new BulkItemResponse.Failure(index, id, refused(f.reason()), RestStatus.BAD_REQUEST);
        }
        if (f.status() == RestStatus.TOO_MANY_REQUESTS && InfinoKeptWrites.keepsFor(index)) {
            // Index state management sends a write answered with a rejected execution again
            // for ever, without a pause once its few retries are used up. It gives up at
            // once on any other 429, and comes back at the job's next run.
            return new BulkItemResponse.Failure(index, id, new InfinoNative.InfinoException("[infino] " + f.reason(), f.status()), f.status());
        }
        Exception cause = f.overBudget()
            ? new OpenSearchRejectedExecutionException("[infino] the node's memory budget (infino.connection.memory_budget) had no room for the write; send it again: " + f.reason())
            : f.accountFull()
            ? new OpenSearchRejectedExecutionException("[infino] " + f.reason())
            : f.status() == RestStatus.TOO_MANY_REQUESTS
            ? new OpenSearchRejectedExecutionException("[infino] the hosted service limited the account's request rate; send the write again: " + f.reason())
            : new InfinoNative.InfinoException("[infino] " + f.reason(), f.status(), f.status() == RestStatus.SERVICE_UNAVAILABLE);
        return new BulkItemResponse.Failure(index, id, cause, f.status());
    }

    /**
     * The status under which the hosted service ended an append, when it
     * did ({@link InfinoNative.PreparedFailure#status}): 429 or 503, the
     * first a document of it carries; null when the append ran to its end.
     * A document refused for a column its batch was typed without carries a
     * 503 for a later try ({@link InfinoNative.PreparedFailure#staleSchema}),
     * one the engine had no room for in the node's memory budget a 429
     * ({@link InfinoNative.PreparedFailure#overBudget}), and one whose row
     * landed but whose id's old rows could not be deleted a 503
     * ({@link InfinoNative.PreparedFailure#landed}), but none of them ended
     * the append: the rest of it went on. A full account
     * ({@link InfinoNative.PreparedFailure#accountFull}) ends the append but
     * not what follows it: the service still takes the batch's deletes, which
     * free the space the writes wait for.
     */
    static RestStatus endedBy(Map<String, InfinoNative.PreparedFailure> notTaken) {
        for (InfinoNative.PreparedFailure f : notTaken.values()) {
            if (f.status() != null && !f.staleSchema() && !f.overBudget() && !f.landed() && !f.accountFull()) {
                return f.status();
            }
        }
        return null;
    }

    /**
     * Answer {@code w} with each of its writes failed by {@code e} under
     * {@code status} and each item answered up front as it was: the append
     * that carried them met a hosted service that did not answer or limited
     * the account's request rate ({@link InfinoNative.InfinoException#retryStatus}).
     * A client sends such items again, as it does a stock shard's writes it
     * had no room for; failing the bulk whole would also lose the answers of
     * the items refused up front, which it must not send again.
     */
    static void failWrites(Waiter w, Exception e, RestStatus status) {
        for (Outcome o : w.outcomes()) {
            if (o.answered() != null) {
                w.items()[o.slot()] = o.answered();
                continue;
            }
            String id = o.write() == null ? o.item().id() : o.write().id();
            w.items()[o.slot()] = new BulkItemResponse(o.slot(), o.item().opType(), new BulkItemResponse.Failure(w.indexName(), id, e, status));
        }
        w.listener().onResponse(new BulkResponse(w.items(), (System.nanoTime() - w.startNanos()) / 1_000_000L));
    }

    /** The prepared batches as one commit, each row under the sequence number its write was given; a refused document is reported under its id. */
    private static Appended appendPrepared(String table, List<Staged> staged, Map<Outcome, Written> written, List<String> replaced) {
        List<Pointer> handles = new ArrayList<>();
        List<Staged> withRows = new ArrayList<>();
        int docs = 0;
        for (Staged s : staged) {
            if (s.prepared() != null) {
                handles.add(s.prepared());
                withRows.add(s);
                docs += s.preparedIds().size();
            }
        }
        Map<String, InfinoNative.PreparedFailure> refused = new HashMap<>();
        if (handles.isEmpty()) {
            return new Appended(refused, false, false);
        }
        long[] seqs = new long[docs];
        long[] versions = new long[docs];
        int at = 0;
        for (Staged s : withRows) {
            for (Outcome o : s.waiter().outcomes()) {
                if (carriesRow(o)) {
                    seqs[at] = written.get(o).seq();
                    versions[at++] = written.get(o).version();
                }
            }
        }
        long start = System.nanoTime();
        InfinoNative.PreparedResult result = InfinoNative.appendPrepared(table, handles, replaced, seqs, versions);
        long millis = (System.nanoTime() - start) / 1_000_000L;
        for (InfinoNative.PreparedFailure f : result.failed()) {
            refused.put(withRows.get(f.batch()).preparedIds().get(f.index()), f);
        }
        log.debug("[infino] appended {} of {} documents to {} in {} ms ({} bulks)", result.ok(), docs, table, millis, handles.size());
        return new Appended(refused, result.ok() > 0, result.fenced());
    }

    /**
     * The batch's last write of each id, prepared afresh and written as one
     * mutation under the sequence number it was given (a delete writes no
     * row; an update writes the document {@code merged} holds for it,
     * without the fields {@code mergedIgnored} lists and with the values
     * {@code mapped} holds for it): the
     * path for a batch in which one id appears twice, a write meets a
     * conflict and is left out, or an update was merged.
     */
    private static Appended appendFolded(
        String table,
        List<Staged> staged,
        Collection<Outcome> last,
        Map<Outcome, String> merged,
        Map<Outcome, List<String>> mergedIgnored,
        Map<Outcome, String> mapped,
        Map<Outcome, Written> written,
        List<String> replaced
    ) {
        for (Staged s : staged) {
            InfinoNative.freePrepared(s.prepared());
        }
        List<String> ids = new ArrayList<>();
        List<String> sources = new ArrayList<>();
        List<List<String>> ignored = new ArrayList<>();
        List<Long> seqs = new ArrayList<>();
        List<Long> versions = new ArrayList<>();
        for (Outcome o : last) {
            String document = merged.containsKey(o) ? InfinoMappedValues.framed(merged.get(o), mapped.get(o)) : o.write().forTable();
            if (document != null) {
                ids.add(o.write().id());
                sources.add(document);
                ignored.add(merged.containsKey(o) ? mergedIgnored.get(o) : o.write().ignored());
                seqs.add(written.get(o).seq());
                versions.add(written.get(o).version());
            }
        }
        Map<String, InfinoNative.PreparedFailure> refused = new HashMap<>();
        if (ids.isEmpty()) {
            return new Appended(refused, false, false);
        }
        Pointer prepared = InfinoNative.prepare(table, ids, sources, ignored);
        long[] numbers = seqs.stream().mapToLong(Long::longValue).toArray();
        long[] counted = versions.stream().mapToLong(Long::longValue).toArray();
        InfinoNative.PreparedResult result = InfinoNative.appendPrepared(table, List.of(prepared), replaced, numbers, counted);
        for (InfinoNative.PreparedFailure f : result.failed()) {
            refused.put(ids.get(f.index()), f);
        }
        log.debug("[infino] appended {} of {} documents to {} (folded: an id appeared twice in the batch, or a write met a conflict)", result.ok(), ids.size(), table);
        return new Appended(refused, result.ok() > 0, result.fenced());
    }

    /** One bulk's response from what its batch did. */
    private static void answer(Waiter w, Applied applied) {
        for (Outcome o : w.outcomes()) {
            if (o.answered() != null) {
                w.items()[o.slot()] = o.answered();
                continue;
            }
            Write write = o.write();
            Written done = applied.written().get(o);
            if (applied.undeleted().contains(write.id())) {
                // The id's delete failed after the append: a 429 or 503 when the hosted
                // service turned it away or did not answer, a 503 when another node took
                // the table over, else a 500. Every write of the id in the batch fails
                // with it, not only the delete: the writes before the delete were folded
                // into it and appended no row, so the table still holds the id as it
                // stood before the batch. Answering such a write as written acknowledged
                // a write that was lost, and a conflict or a missing document reported
                // from the batch's own view of the id may no longer hold.
                w.items()[o.slot()] = new BulkItemResponse(
                    o.slot(),
                    o.item().opType(),
                    new BulkItemResponse.Failure(w.indexName(), write.id(), applied.deleteFailure(), ExceptionsHelper.status(applied.deleteFailure()))
                );
                continue;
            }
            if (done.rejection() != null) {
                // A create over a document, a condition the document does not meet, or an
                // update of a missing document or into one the columns refuse: the failure
                // stock reports (409, 404 or 400), and no row written.
                w.items()[o.slot()] = new BulkItemResponse(
                    o.slot(),
                    o.item().opType(),
                    new BulkItemResponse.Failure(w.indexName(), write.id(), done.rejection(), ExceptionsHelper.status(done.rejection()))
                );
                continue;
            }
            if (done.noop() != null) {
                // An update whose script wrote nothing: stock's no-op answer.
                w.items()[o.slot()] = new BulkItemResponse(o.slot(), o.item().opType(), done.noop());
                continue;
            }
            InfinoNative.PreparedFailure notTaken = applied.refused().get(write.id());
            if (notTaken != null) {
                w.items()[o.slot()] = new BulkItemResponse(o.slot(), o.item().opType(), notTaken(w.indexName(), write.id(), notTaken));
                continue;
            }
            DocWriteResponse r;
            if (o.item() instanceof UpdateRequest update && !write.deletes()) {
                DocWriteResponse.Result result = done.deleted() ? DocWriteResponse.Result.DELETED
                    : done.existed() ? DocWriteResponse.Result.UPDATED
                    : DocWriteResponse.Result.CREATED;
                UpdateResponse updated = new UpdateResponse(w.shardId(), write.id(), done.seq(), PRIMARY_TERM, done.version(), result);
                // As stock: the document written, when the update asks for its source; none for one its script deleted.
                updated.setGetResult(
                    InfinoScriptedUpdate.writtenGetResult(
                        update,
                        w.indexName(),
                        done.seq(),
                        PRIMARY_TERM,
                        done.version(),
                        done.deleted() ? null : done.document()
                    )
                );
                r = updated;
            } else if (write.deletes()) {
                r = new DeleteResponse(w.shardId(), write.id(), done.seq(), PRIMARY_TERM, done.version(), done.existed());
            } else {
                r = new IndexResponse(w.shardId(), write.id(), done.seq(), PRIMARY_TERM, done.version(), !done.existed());
            }
            r.setShardInfo(new ReplicationResponse.ShardInfo(1, 1));
            w.items()[o.slot()] = new BulkItemResponse(o.slot(), o.item().opType(), r);
        }
        w.listener().onResponse(new BulkResponse(w.items(), (System.nanoTime() - w.startNanos()) / 1_000_000L));
    }
}

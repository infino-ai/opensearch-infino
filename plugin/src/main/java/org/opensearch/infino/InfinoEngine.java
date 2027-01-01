/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Pointer;

import org.apache.logging.log4j.Logger;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.ReferenceManager;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.ThreadInterruptedException;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.routing.RecoverySource;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.common.Randomness;
import org.opensearch.common.lucene.Lucene;
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.gateway.WriteStateException;
import org.opensearch.index.engine.DocumentIndexWriter;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineCreationFailureException;
import org.opensearch.index.engine.EngineException;
import org.opensearch.index.engine.FlushFailedEngineException;
import org.opensearch.index.engine.InternalEngine;
import org.opensearch.index.mapper.IdFieldMapper;
import org.opensearch.index.mapper.MapperParsingException;
import org.opensearch.index.mapper.MapperService;
import org.opensearch.index.mapper.ParseContext.Document;
import org.opensearch.index.mapper.SourceFieldMapper;
import org.opensearch.index.mapper.Uid;
import org.opensearch.index.seqno.ReplicationTracker;
import org.opensearch.index.seqno.RetentionLease;
import org.opensearch.index.seqno.RetentionLeases;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.shard.RefreshListeners;
import org.opensearch.index.shard.ShardPath;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;
import java.util.function.Predicate;

/**
 * The engine of an index in shard mode ({@code index.infino.mode: shard}):
 * OpenSearch's own write path (sequence numbers, translog, acknowledgement,
 * the refresh and flush cycle) over a Lucene index that holds only each
 * document's identity, with every document's content in the index's table.
 *
 * <p>Each write is parsed by the index's mapper as on any index, so the
 * mapping grows and a document the mapping cannot hold is refused the usual
 * way; the user fields and the stored source are then dropped from the
 * Lucene document, which keeps {@code _id}, the sequence number and the
 * version, what the engine contract and the fetch phase need.
 *
 * <p>Writes reach the table in batches, a group commit. A write reaches the
 * table only once every in-sync copy of the shard holds it: a commit takes
 * the writes at or below the shard's global checkpoint, and leaves the rest
 * waiting. A write the copies do not all hold may yet be undone, when a copy
 * that lacks it becomes primary, so it never reaches the table ahead of
 * them; a primary cut off from its copies, still taking writes it cannot
 * replicate, therefore never puts them in the table either. Each commit's
 * newest row records the operation that wrote it, so the table says how far
 * into the shard's history it holds every write.
 *
 * <p>A batch commits when the shard syncs its translog for a write, on
 * refresh, on flush, and past its document or byte bound. The first three
 * wait, for a bounded time, until the copies hold every operation applied
 * so far: a write's acknowledgement waits for the commit that carries it,
 * as it waits for the copies anyway; a search after a refresh finds what
 * its reader covers; and a flush commits the writes before the translog
 * that holds them is trimmed. Each commit first
 * syncs the translog, so the table never holds a write the translog could
 * lose: a crash between the two leaves writes the translog's replay looks up
 * in the table. A commit that fails keeps its batch for the next one and
 * fails what asked for it: the write's sync, or the flush, so the translog
 * keeps the writes the table lacks. A hosted service that could not be
 * reached, did not answer, or turned the commit away for the account's
 * request rate fails neither: the batch is kept for the next commit, as a
 * write the table did not take is, so the write is acknowledged and the
 * table's hold on the shard's history stays below it (see
 * {@link #commitBeforeSync} and {@link #holdHistoryThrough}). After a
 * rate limit, commits make no call until a backoff ends ({@link RateLimit}).
 * A hosted account that is full is met the same way, but it stays full until
 * someone frees space: new writes are refused meanwhile
 * ({@link #accountFull}), and the ones that wait are tried again whether or
 * not anything asks for a commit ({@link #retryAfterPause}).
 * Writes wait rather than pile up past a bound while commits fail.
 *
 * <p>A search sees what the skeleton's reader sees, as on a stock index: a
 * write is visible after the refresh that follows it. A row a write creates
 * carries the write's sequence number, each refresh records the sequence
 * number its reader covers, and a search over a reader that does not cover
 * every row the table holds leaves the newer rows out (see
 * {@link #visibleSeqNo}), so its hits, total and aggregations agree. A get
 * sees a write as soon as it is acknowledged, as a stock get does.
 *
 * <p>The engine knows which writes replace an existing document (the version
 * map says so), so those rows replace their old ones in the same commit
 * without a lookup; a write replayed from the translog, which may or may not
 * have reached the table before a restart, is looked up. A write's record in
 * the batch is made under the same per-id lock as its skeleton write, so the
 * batch holds each id's writes in the order the shard applied them, and a
 * commit that takes the writes up to the checkpoint takes each id's writes
 * up to it, leaving its later ones for the next.
 *
 * <p>Only the primary writes the table: one table has one writer. A
 * replica's documents, the operations a recovering copy receives, and a
 * replica's own translog replay were all written by the primary that took
 * them, so on a replica the skeleton alone is written. Every copy keeps each
 * write's source as the recovery source, as stock does for a filtered
 * source, so a copy can recover from another's history; Lucene drops it
 * from merged segments once no copy can need it. A copy that becomes primary
 * (a promotion, or a restart of the primary) writes into the table the
 * operations of its history the table may not hold (see
 * {@link #fillSeqNoGaps}): the writes its old primary had not committed,
 * which are now the shard's. A primary that hands the shard to another node
 * has committed every acknowledged write by then, commits what it still
 * holds where the release lets it see the hand-off coming, and commits
 * nothing after it. Each
 * shard has its own table (see {@link InfinoTables}), so an index of several
 * shards has one writer per table too.
 *
 * <p>A primary that starts from an empty store over a table that holds
 * rows (an index the registry recreated on a fresh cluster, {@link
 * InfinoPlugin#INFINO_REBUILT}, or a primary allocated empty after its copies
 * were lost) starts with an empty skeleton; {@link InfinoSkeletonAdopter}
 * creates a document for each row, through the write path, with writes that
 * leave the table alone, under a retention lease every copy is given
 * ({@link #REBUILD_LEASE}), which the primary takes before the shard starts.
 * Until the rebuild has walked the whole table, a search of the shard that
 * returns hits answers 503 on every copy ({@link #answersSearches}): its hits
 * name skeleton documents, so its page would leave out rows its total
 * counts. A count or an aggregation reads the table alone, which holds every
 * row, and is answered. A row written with a routing value keeps it, so the
 * rebuilt document is routed as it was.
 *
 * <p>While the skeleton may lack a document for a row of the table, it
 * cannot say which ids exist, so the shard's writes look ids up in the table
 * ({@link #looksUpIds}): a write the skeleton takes as new is looked up in
 * the table, and a delete the skeleton does not find deletes the table's row
 * and reports it found; a replica that takes over does the same. That holds
 * during the rebuild, and after it while any row was left out (a source the
 * mapping now refuses, say), under a second lease every copy is given
 * ({@link #LEFT_OUT_LEASE}): a client's write of a left-out id then replaces
 * its row rather than adding a second one. Only a later walk of the table
 * that leaves nothing out ends it.
 *
 * <p>The table holds a retention lease on the shard's history from the first
 * operation it may not hold, which the primary moves forward as commits
 * land and which every copy is given as it is given every lease: a copy
 * keeps the history a new primary writes the table from however long
 * commits fail, and a promotion whose history is not whole from there fails
 * rather than serving without acknowledged writes.
 *
 * <p>A document the table does not take after Lucene has acknowledged it is
 * checked against the table's columns again. One they refuse (the mapper
 * refuses what the mapping cannot hold first, so a document the columns
 * refuse beyond the mapping) is refused on every try: it is logged as an
 * error and is not in the table. Any other is put back for the next commit,
 * and the lease stays below it until a commit takes it.
 *
 * <p>Not covered: a primary cut off from its copies may still commit, late,
 * writes at or below the global checkpoint it last knew, which its copies
 * held and which the new primary took over. If the new primary has written
 * a document since, such a late commit undoes that write: an index or
 * update brings back the older version, or a document the new primary
 * deleted; a delete removes a document the new primary wrote. Closing it
 * needs the table to refuse a stale primary's commit.
 */
public class InfinoEngine extends InternalEngine {
    private static final Logger log = InfinoLog.getLogger(InfinoEngine.class);
    /** Documents a batch holds before it commits on its own, between refreshes. */
    private static final int MAX_BATCH_DOCS = Integer.getInteger("infino.engine.batch.docs", 50_000);
    /** Source bytes a batch holds before it commits on its own, between refreshes. */
    private static final long MAX_BATCH_BYTES = Long.getLong("infino.engine.batch.bytes", 64L << 20);
    /**
     * Batches' worth of writes that may wait for a commit before a write is
     * refused: past this the commits are failing, and a write waits for the
     * table rather than piling up in memory. A replay is held at the same
     * bound while its commits stall (see {@link Stalls#hold}).
     */
    private static final int MAX_PENDING_BATCHES = 4;
    /**
     * Commits in a row that took no write before a replay past
     * {@link #MAX_PENDING_BATCHES} batches' worth is held: it waits while
     * the hosted service does not answer, and stops on any other failure.
     */
    private static final int STALLS_BEFORE_REPLAY_HOLDS = 2;
    /** The first and the longest wait before a full batch commits again while commits take nothing. */
    private static final long STALL_BACKOFF_MIN_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long STALL_BACKOFF_MAX_NANOS = TimeUnit.SECONDS.toNanos(30);
    /** The longest reason a stalled commit is remembered by. */
    private static final int STALL_REASON_MAX = 512;
    /** How often, at most, a shard warns that it holds documents set aside for the memory budget ({@link #warnParked}). */
    private static final long PARKED_WARN_EVERY_NANOS = TimeUnit.MINUTES.toNanos(10);
    /** What precedes the status of a hosted service's refusal in an error's text: {@code server returned 429: ...}. */
    private static final String SERVICE_STATUS_MARKER = "server returned ";
    /** The longest a held replay sleeps before it looks again whether the engine is closing. */
    private static final long HOLD_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    /**
     * Source bytes of the commits a shard keeps in memory for the hosted
     * service's read window ({@link #recent}). A commit that would take the
     * kept total past this is not kept: it stays the one committing, which
     * reads see, until every read of the table sees it.
     */
    private static final long MAX_RECENT_BYTES = Long.getLong("infino.engine.read_window.bytes", MAX_BATCH_BYTES);
    /** {@link #MAX_RECENT_BYTES}, which a test may lower. */
    private static volatile long maxRecentBytes = MAX_RECENT_BYTES;
    /** The writes that may wait for a commit before a write is refused, {@link #MAX_PENDING_BATCHES} batches' worth, which a test may lower. */
    private static volatile long maxPendingWrites = (long) MAX_PENDING_BATCHES * MAX_BATCH_DOCS;
    /** The writes that make a batch full ({@link #batchFull}), {@link #MAX_BATCH_DOCS}, which a test may lower. */
    private static volatile int fullBatchDocs = MAX_BATCH_DOCS;
    /** Locks over ids that order each id's skeleton write with its record in the batch. */
    private static final int ID_LOCK_STRIPES = 1024;
    /** Skeleton readers whose covered sequence number is remembered; a search on an older one sees no stamped row. */
    private static final int READERS_REMEMBERED = 1024;
    /** The sequence number of a row that every reader may show: no stamp. */
    private static final long UNSTAMPED = -1L;
    /**
     * Created ids awaiting a reader past which the engine refreshes on its
     * own, so that with refresh off their record stays bounded.
     */
    private static final int MAX_UNREFRESHED = 1_000_000;
    /** The refresh source of that refresh. */
    private static final String UNREFRESHED_REFRESH = "infino_unrefreshed";
    /** The seed and multiplier of the 64-bit polynomial hash an index UUID becomes a generation by. */
    private static final long GENERATION_SEED = 1125899906842597L;
    private static final long GENERATION_MULTIPLIER = 31L;
    /**
     * How long a refresh, a flush or a hand-off waits for the shard's copies
     * to hold the operations it covers before it goes on with what they hold:
     * as long as a write waits for its copies by default.
     */
    private static final long COPIES_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(
        Long.getLong("infino.engine.copies.wait.ms", TimeUnit.MINUTES.toMillis(1))
    );
    /** The first and the longest pause between looks at what the copies hold while waiting for them. */
    private static final long COPIES_POLL_MIN_NANOS = TimeUnit.MICROSECONDS.toNanos(50);
    private static final long COPIES_POLL_MAX_NANOS = TimeUnit.MILLISECONDS.toNanos(5);
    /**
     * The first and the longest pause before a commit calls the hosted service
     * again after it turned commits away for the account's request rate (see
     * {@link RateLimit}): doubled for each commit turned away in a row.
     */
    static final long RATE_LIMIT_PAUSE_MIN_NANOS = TimeUnit.SECONDS.toNanos(1);
    static final long RATE_LIMIT_PAUSE_MAX_NANOS = TimeUnit.SECONDS.toNanos(30);
    /**
     * The longest a history fill held back by a full backlog parks before it
     * looks again whether the engine is closing (see {@link #commitHeldBack}).
     */
    static final long FILL_CLOSE_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    /**
     * The longest a fill ({@link #fillTable}) is held back in all, by the
     * clock, while as many writes wait as new writes may: the time it waits
     * and the time its commits take, from the start of the commit that left
     * them waiting. A bulk request's default timeout. A commit is not cut
     * short, so the call in flight when it runs out can add up to the hosted
     * request's deadline to it. Past it the fill fails rather than reading
     * more of the history into memory or blocking the shard longer: on a
     * promotion OpenSearch then fails the shard, and the master picks another
     * copy or, with none, leaves the shard unassigned until its store is
     * recovered; after a move the engine fails, and with it the copy that
     * just became primary.
     */
    static final long FILL_WAIT_MAX_NANOS = TimeUnit.MINUTES.toNanos(1);
    /** The changes-snapshot source of the history a new primary writes into the table. */
    private static final String FILL_SOURCE = "infino_fill";
    /** A sequence number below every operation's: what a primary that handed its shard off may commit through. */
    private static final long NOTHING = Long.MIN_VALUE;
    /**
     * The retention lease the table holds on its shard's history (see
     * {@link #holdHistoryThrough}): from the first operation the table may
     * not hold, which is where a new primary writes the table from.
     */
    static final String TABLE_LEASE = "infino_table";
    /** What the lease names as the one holding it. */
    private static final String TABLE_LEASE_SOURCE = "infino table";
    /** Shortest wait between renewals of the table's lease where it is (see {@link #refreshTableLease}). */
    private static final long LEASE_REFRESH_MIN_MILLIS = 1_000;
    /**
     * The retention lease a shard holds while its skeleton is rebuilt (see
     * {@link InfinoSkeletonAdopter}): the primary adds it before the rebuild
     * reads the table and removes it once the rebuild has walked the whole
     * table. A lease is part of the shard's state that every copy is given
     * (a replica as it recovers and as the primary changes its leases), that
     * each copy keeps on disk, and that a copy taking over as primary keeps,
     * so every copy knows a rebuild is under way ({@link #rebuilding()}).
     */
    static final String REBUILD_LEASE = "infino_skeleton_rebuild";
    /** What the rebuild's lease names as the one holding it. */
    static final String REBUILD_LEASE_SOURCE = "infino skeleton rebuild";
    /**
     * The retention lease a shard holds once its rebuild has walked the whole
     * table but left rows out (see {@link InfinoSkeletonAdopter}): searches
     * answer, but the skeleton still lacks a document for those rows, so the
     * shard's writes go on looking ids up in the table ({@link #looksUpIds}).
     * Every copy is given it, as it is the rebuild's lease, so a copy that
     * takes over keeps looking them up; a later walk that leaves nothing out
     * removes it.
     */
    static final String LEFT_OUT_LEASE = "infino_skeleton_left_out";
    /** What the left-out lease names as the one holding it. */
    static final String LEFT_OUT_LEASE_SOURCE = "infino skeleton rows left out";
    /**
     * Where the rebuild's lease and the left-out lease hold the shard's
     * history from: past every operation, so they keep none. A shard keeps
     * its history from the lowest of its leases, and these only mark a state.
     */
    static final long REBUILD_LEASE_RETAINING = Long.MAX_VALUE;
    /** How many times a primary starting empty counts its table's rows before its start fails. */
    private static final int ROW_COUNT_TRIES = 3;
    /** The wait before the first retry of that count; it doubles for each one after. */
    private static final long ROW_COUNT_RETRY_MILLIS = 500;
    /** No skeleton reader yet: what {@link #wholeFrom} holds until one is known to hold a document for every row. */
    private static final long NO_READER = -1L;

    /**
     * One write of an id waiting for its commit: its source (null for a
     * delete), routing value and stamp, the operation that made it, and the
     * paths of the source's fields the mapper ignored ({@link InfinoIgnored}),
     * left out of its row. A write the copies need not hold first (a replay
     * of the shard's own history) is not gated. {@code mapped} holds the
     * values OpenSearch's mapper read from the source's date and integer
     * fields, for a document the table's columns refuse without them, or one
     * with an ignored field that keeps some of its values
     * ({@link InfinoMappedValues}); null for any other.
     */
    record Version(long seq, boolean gated, String source, String routing, long stamp, List<String> ignored, String mapped) {
        Version(long seq, boolean gated, String source, String routing, long stamp, List<String> ignored) {
            this(seq, gated, source, routing, stamp, ignored, null);
        }

        /** The source as the bridge takes it, with the mapper's values when it has them. */
        String forTable() {
            return InfinoMappedValues.framed(source, mapped);
        }

        /** Whether the table may take this write once the copies hold every operation up to {@code through}. */
        boolean takenBy(long through) {
            return !gated || seq <= through;
        }
    }

    /** What the table holds under an id before the first of its waiting writes. */
    enum Base {
        /** No row: the id is new, or was deleted. */
        ABSENT,
        /** A row, which a write replaces. */
        PRESENT,
        /** Unknown: a write looks the row up at commit. */
        UNKNOWN
    }

    /** The writes of one id waiting for a commit, oldest first. */
    static final class Entry {
        Base base;
        final List<Version> versions = new ArrayList<>(1);

        Entry(Base base) {
            this.base = base;
        }

        Version latest() {
            return versions.get(versions.size() - 1);
        }
    }

    /** The writes waiting for a commit, by id in the arrival order of each id's first. */
    static final class Batch {
        final Map<String, Entry> entries = new LinkedHashMap<>();
        int versions = 0;
        long bytes = 0;
        /** The lowest and the highest sequence number among the gated writes. */
        long lowestGated = Long.MAX_VALUE;
        long highestGated = Long.MIN_VALUE;
        /** Writes that are not gated. */
        int ungated = 0;

        boolean isEmpty() {
            return entries.isEmpty();
        }

        int size() {
            return versions;
        }

        /** Whether a commit through {@code through} takes any of these writes. */
        boolean anyTakenBy(long through) {
            if (ungated == 0 && lowestGated > through) {
                return false;
            }
            // A take carries an id's writes oldest first and stops at the first one
            // it may not take yet, so a write it may take but that waits behind
            // such a one is not taken. Answering from the counts alone would call
            // that batch takeable while every take of it comes back empty, and the
            // commit loop would take it again for good, holding the commit lock.
            for (Entry e : entries.values()) {
                if (e.versions.get(0).takenBy(through)) {
                    return true;
                }
            }
            return false;
        }

        /** Whether a commit through {@code through} takes every one of these writes. */
        boolean allTakenBy(long through) {
            return highestGated <= through;
        }

        /** Record a write of {@code id}; {@code base} is what the table holds when the batch has no write of it yet. */
        void add(String id, Base base, Version v) {
            Entry e = entries.computeIfAbsent(id, k -> new Entry(base));
            List<Version> versions = e.versions;
            // An id's writes stay in operation order, whatever order they arrive in:
            // a recovery replays operations a newer live write of the id may have
            // overtaken, and the newest operation is the one the table must hold.
            int at = versions.size();
            while (at > 0 && versions.get(at - 1).seq() > v.seq()) {
                at--;
            }
            if (at == 0 && !versions.isEmpty()) {
                // It goes ahead of the id's waiting writes, and the entry's base was read
                // for a later one of them: what the table holds before this write is not
                // known, so the commit looks the row up rather than trust either base.
                e.base = Base.UNKNOWN;
            }
            versions.add(at, v);
            count(v);
        }

        /** The lowest sequence number among these writes; {@code Long.MAX_VALUE} when there are none. */
        long lowestSeq() {
            long lowest = Long.MAX_VALUE;
            for (Entry e : entries.values()) {
                for (Version v : e.versions) {
                    lowest = Math.min(lowest, v.seq());
                }
            }
            return lowest;
        }

        /** The newest write of {@code id}, or null when the batch has none. */
        Version latest(String id) {
            Entry e = entries.get(id);
            return e == null ? null : e.latest();
        }

        private void count(Version v) {
            versions++;
            if (v.source() != null) {
                bytes += v.source().length();
            }
            if (v.gated()) {
                lowestGated = Math.min(lowestGated, v.seq());
                highestGated = Math.max(highestGated, v.seq());
            } else {
                ungated++;
            }
        }

        private void recount() {
            versions = 0;
            bytes = 0;
            lowestGated = Long.MAX_VALUE;
            highestGated = Long.MIN_VALUE;
            ungated = 0;
            for (Entry e : entries.values()) {
                for (Version v : e.versions) {
                    count(v);
                }
            }
        }

        /**
         * Take the writes a commit through {@code through} carries: each id's
         * writes up to it, oldest first. The writes left stand on what the
         * taken ones leave in the table.
         */
        Batch take(long through) {
            return take(through, Long.MAX_VALUE);
        }

        /**
         * {@link #take(long)}, of the oldest of those writes alone: every one
         * up to the newest operation at which they hold at most
         * {@code maxIds} ids and about {@code maxBytes} source bytes (one
         * write at least). The writes taken hold every operation of the batch
         * up to the newest of them, and those left are all newer, so a commit
         * of them holds every operation up to its newest row's (see
         * {@link InfinoEngine#commit}), and the batch's lowest operation after it is
         * where the table's hold on the history moves to. A write of an id
         * may be taken while a newer one of the id stays for the next take.
         */
        Batch take(long through, int maxIds, long maxBytes) {
            return take(through, newestTaken(through, maxIds, maxBytes));
        }

        /**
         * The newest operation a take through {@code through} of at most
         * {@code maxIds} ids and about {@code maxBytes} source bytes carries,
         * taking the writes oldest operation first.
         */
        private long newestTaken(long through, int maxIds, long maxBytes) {
            List<Map.Entry<String, Version>> takeable = new ArrayList<>(versions);
            for (Map.Entry<String, Entry> me : entries.entrySet()) {
                for (Version v : me.getValue().versions) {
                    if (!v.takenBy(through)) {
                        break; // the id's newer writes wait behind it
                    }
                    takeable.add(Map.entry(me.getKey(), v));
                }
            }
            takeable.sort(Comparator.comparingLong(w -> w.getValue().seq()));
            Set<String> ids = new HashSet<>();
            long bytes = 0;
            long newest = Long.MIN_VALUE;
            for (Map.Entry<String, Version> w : takeable) {
                boolean full = (ids.size() >= maxIds && !ids.contains(w.getKey())) || bytes >= maxBytes;
                if (full && !ids.isEmpty()) {
                    break;
                }
                ids.add(w.getKey());
                bytes += w.getValue().source() == null ? 0 : w.getValue().source().length();
                newest = w.getValue().seq();
            }
            return newest;
        }

        /** Each id's writes a commit through {@code through} carries, up to operation {@code newest}. */
        private Batch take(long through, long newest) {
            Batch out = new Batch();
            Iterator<Map.Entry<String, Entry>> it = entries.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<String, Entry> me = it.next();
                Entry e = me.getValue();
                int k = 0;
                while (k < e.versions.size() && e.versions.get(k).takenBy(through) && e.versions.get(k).seq() <= newest) {
                    k++;
                }
                if (k == 0) {
                    continue;
                }
                Entry taken = new Entry(e.base);
                taken.versions.addAll(e.versions.subList(0, k));
                out.entries.put(me.getKey(), taken);
                if (k == e.versions.size()) {
                    it.remove();
                } else {
                    e.base = taken.latest().source() == null ? Base.ABSENT : Base.PRESENT;
                    e.versions.subList(0, k).clear();
                }
            }
            out.recount();
            recount();
            return out;
        }

        /**
         * Put back, ahead of the writes recorded since, the writes of a commit
         * that failed. Their rows are looked up at the next commit, since a
         * failed commit may have reached the table in part.
         */
        void putBack(Batch failed) {
            putBack(failed, true);
        }

        /**
         * Put back, ahead of the writes recorded since, the writes of a commit
         * that did not take them: with {@code lookUp}, each id's row is looked
         * up at the next commit; without, each keeps the base it carries,
         * which the commit that returned it to retry set (see {@link #write}).
         */
        void putBack(Batch failed, boolean lookUp) {
            Map<String, Entry> merged = new LinkedHashMap<>();
            for (Map.Entry<String, Entry> me : failed.entries.entrySet()) {
                Entry older = me.getValue();
                if (lookUp) {
                    older.base = Base.UNKNOWN;
                }
                Entry newer = entries.get(me.getKey());
                if (newer != null) {
                    Version first = older.versions.get(0);
                    older.versions.addAll(newer.versions);
                    older.versions.sort(Comparator.comparingLong(Version::seq)); // operation order, as add keeps it
                    if (older.versions.get(0) != first) {
                        older.base = Base.UNKNOWN; // a newer-arriving write went first: see add
                    }
                }
                merged.put(me.getKey(), older);
            }
            for (Map.Entry<String, Entry> me : entries.entrySet()) {
                merged.putIfAbsent(me.getKey(), me.getValue());
            }
            entries.clear();
            entries.putAll(merged);
            recount();
        }
    }

    /** A replay of the shard's history into the table, as {@link Stalls#hold} holds it. */
    interface Replay {
        /** What the replay is, for its log lines and its failure. */
        String name();

        /**
         * How many writes and source bytes wait for the table, the batch a
         * commit carries included, when they are past the bound a client's
         * write is refused at ({@link InfinoEngine#pastBound}); null within it.
         */
        String backlog();

        /** Commit the writes waiting; a commit that takes none of them is noted as a stall, and a failure is thrown. */
        void commit();

        /** Whether the engine is closing or closed. */
        boolean closing();
    }

    /**
     * The commits in a row that took no write of their batch (each threw, or
     * put every write back), why the last did not, whether the hosted service
     * did not answer it ({@link InfinoEngine#unanswered}), and when a full batch may
     * commit again: a second after the first, twice as long after each
     * further one, up to thirty seconds ({@link InfinoEngine#stallBackoffNanos}).
     *
     * <p>A replay (a translog recovery, or a peer recovery's operations) is
     * not refused write by write as a client's write is (see
     * {@link InfinoEngine#refusalWhileBacklogged}); this holds it instead. The
     * history a copy writes into the table on becoming primary is not held
     * here: its commits back off, and it waits on its own, for a bounded
     * time, while the writes waiting are past the bound, and stops as
     * {@link #hold} does on a failure that does not pass (see
     * {@link InfinoEngine#fillTable}).
     * While commits stall, a full batch past the bound a client's write is
     * refused at commits at once until {@link InfinoEngine#STALLS_BEFORE_REPLAY_HOLDS}
     * commits have stalled, and from then {@link #hold} holds the replay
     * there. So the writes a replay holds while its commits stall stay at
     * that bound, {@link InfinoEngine#MAX_PENDING_BATCHES} batches' worth with the batch
     * a commit carries, and one operation past it.
     */
    static final class Stalls {
        private final LongSupplier clock;
        private final LongConsumer park;
        private volatile int count = 0;
        private volatile String last = "";
        private volatile boolean unanswered = false;
        private volatile long dueNanos = 0;

        /** Stalls timed by {@code clock} (nanoseconds); a held replay sleeps with {@code park}. */
        Stalls(LongSupplier clock, LongConsumer park) {
            this.clock = clock;
            this.park = park;
        }

        /** The commits in a row that took no write. */
        int count() {
            return count;
        }

        /**
         * A commit took no write: count it, remember why (cut to
         * {@link InfinoEngine#STALL_REASON_MAX}) and whether the hosted service did not
         * answer it, and hold the next commit a full batch asks for back.
         */
        synchronized void noteStall(boolean unanswered, String why) {
            int stalls = count + 1;
            last = why == null ? "" : why.length() > STALL_REASON_MAX ? why.substring(0, STALL_REASON_MAX) + "..." : why;
            this.unanswered = unanswered;
            dueNanos = clock.getAsLong() + stallBackoffNanos(stalls);
            count = stalls;
        }

        /**
         * How long after {@code now} a commit a full batch asks for is held
         * back by the stalls before it ({@link #fullBatchMayCommit}); 0 when
         * it is not.
         */
        synchronized long remaining(long now) {
            return count == 0 || now - dueNanos >= 0 ? 0 : dueNanos - now;
        }

        /**
         * Why the last commit took no write when that will not pass on its
         * own: the hosted service answered it (the table refused what the
         * writes carry, a request too large), as {@link #hold} stops on.
         * Null when no commit stalled, or the service did not answer the
         * last one.
         */
        synchronized String lasting() {
            return count > 0 && !unanswered ? last : null;
        }

        /** A commit took a write: commits are no longer held back. */
        synchronized void noteProgress() {
            count = 0;
            unanswered = false;
            dueNanos = 0;
        }

        /**
         * Whether a commit a full batch asks for may run now: always while
         * commits take writes; once the wait after the last stall is over
         * while they take none; and at once while the writes waiting are
         * past the bound ({@code pastBound}) and too few commits have stalled
         * for {@link #hold} to hold a replay, so a replay is held at the
         * bound rather than a backoff later. A refresh, a flush or a sync
         * commits regardless.
         */
        boolean fullBatchMayCommit(boolean pastBound) {
            int stalls = count;
            return stalls == 0 || (pastBound && stalls < STALLS_BEFORE_REPLAY_HOLDS) || clock.getAsLong() - dueNanos >= 0;
        }

        /**
         * Hold {@code replay} while {@link InfinoEngine#STALLS_BEFORE_REPLAY_HOLDS}
         * commits in a row have taken none of its writes and more than the
         * bound wait ({@link Replay#backlog}), so it does not hold every
         * operation of the history in memory until the node runs out.
         *
         * <p>When the last commit was turned away for now or not answered
         * (an outage, the request rate, no room in the memory budget, which
         * pass on their own), the replay waits on its own thread for the
         * next try, tries the commit then, and goes on once a commit takes a
         * write: the shard recovers by itself once that passes. It stops
         * when the engine closes.
         *
         * <p>Any other failure (the table refusing what the writes carry, a
         * request too large) recurs on every try, so the replay stops with
         * its reason: the shard's recovery fails, and the history stays in
         * the translog for the next try. A document that alone needs more
         * than the memory budget allows is no stall: it is set aside
         * ({@link InfinoEngine#park}), and the replay goes on.
         */
        void hold(Replay replay) {
            boolean waited = false;
            while (count >= STALLS_BEFORE_REPLAY_HOLDS) {
                String backlog = replay.backlog();
                if (backlog == null) {
                    break;
                }
                if (!unanswered) {
                    throw new IllegalStateException(
                        "[infino] " + replay.name() + " stopped: the last " + count + " commits took none of its writes (" + last + "), and " + backlog + " wait in memory"
                    );
                }
                if (replay.closing()) {
                    throw new IllegalStateException(
                        "[infino] " + replay.name() + " stopped: the engine is closing while the last " + count + " commits were turned away for now or not answered (" + last + "), and " + backlog + " wait in memory"
                    );
                }
                if (!waited) {
                    log.warn("[infino] {} waits: the last {} commits were turned away for now or not answered ({}); {} wait in memory", replay.name(), count, last, backlog);
                    waited = true;
                }
                long left = dueNanos - clock.getAsLong();
                if (left > 0) {
                    park.accept(Math.min(left, HOLD_POLL_NANOS));
                    continue;
                }
                int before = count;
                try {
                    replay.commit();
                } catch (RuntimeException e) {
                    if (count == before) {
                        // It failed before it reached the table, so it was not counted: it waits all the same.
                        noteStall(unanswered(e), "the commit failed: " + e.getMessage());
                    }
                    log.debug("[infino] a commit {} waits for failed", replay.name(), e);
                }
                if (count == before) {
                    // Held back by a pause, it made no call: wait before the next try.
                    park.accept(HOLD_POLL_NANOS);
                }
            }
            if (waited) {
                log.info("[infino] {} goes on: the table takes its commits again", replay.name());
            }
        }
    }

    /**
     * When a table's next commit may call, after the hosted service turned
     * commits away for the account's request rate or because the account is
     * full (or, in
     * {@link #budgetPause}, the memory budget had no room for a commit that
     * then took none of its writes): each
     * commit turned away in a row doubles the pause, from
     * {@link #RATE_LIMIT_PAUSE_MIN_NANOS} up to
     * {@link #RATE_LIMIT_PAUSE_MAX_NANOS}, and the pause taken is a random
     * part of it, between half and all, so the shards a limit stopped
     * together do not all call again at once. A commit the service takes
     * clears it. Until the pause ends, a commit makes no call: the writes
     * wait in the batch, which the translog and the table's hold on the
     * shard's history keep, and new writes are refused once too many wait
     * (see {@link #refusalWhileBacklogged}). The engine's hosted client does
     * not pass the service's {@code Retry-After} on, so the pause is this
     * backoff alone.
     */
    static final class RateLimit {
        /** Given a pause, the part of it taken. */
        private final LongUnaryOperator jitter;
        /** The current pause; 0 when the last commit was not turned away. */
        private long pause = 0;
        /** When the pause ends ({@link System#nanoTime}). */
        private long notBefore = 0;

        RateLimit() {
            this(pause -> pause / 2 + Randomness.get().nextLong(pause / 2 + 1));
        }

        RateLimit(LongUnaryOperator jitter) {
            this.jitter = jitter;
        }

        /**
         * {@code wait} and a random part of it, up to half again, as a pause
         * is spread: so the fills of shards promoted together that back off
         * do not all call again at once, and none calls before {@code wait}
         * ends.
         */
        long spread(long wait) {
            return wait + (wait - jitter.applyAsLong(wait));
        }

        /** Whether a commit at {@code now} waits, making no call. */
        synchronized boolean waits(long now) {
            return remaining(now) > 0;
        }

        /** How long a commit at {@code now} still waits before it may call the service; 0 when it need not. */
        synchronized long remaining(long now) {
            return pause > 0 && now - notBefore < 0 ? notBefore - now : 0;
        }

        /** Record a commit made at {@code now}: whether it was turned away. */
        synchronized void after(boolean turnedAway, long now) {
            if (!turnedAway) {
                pause = 0;
                return;
            }
            pause = pause == 0 ? RATE_LIMIT_PAUSE_MIN_NANOS : Math.min(RATE_LIMIT_PAUSE_MAX_NANOS, pause * 2);
            notBefore = now + jitter.applyAsLong(pause);
        }
    }

    /**
     * Which copy of a shard this node holds: whether it is the primary, its
     * allocation, whether it is recovering as the target of the primary's
     * move to this node, and whether it is a primary starting from an empty
     * store (a new index, or a primary allocated empty after its copies were
     * lost).
     */
    record Copy(boolean primary, String allocationId, boolean relocationTarget, boolean emptyStore) {}

    private final String table;
    private final ShardId shardId;
    /** The index's generation, which this engine's stamped rows name (see {@link #generation}). */
    private final long generation;
    /**
     * Whether this copy is a primary whose skeleton started empty over a
     * table holding rows (see the class comment): an index the registry
     * recreated, or a primary allocated empty over a table that kept its
     * rows. Its rebuild is under way from the start: it takes the rebuild's
     * lease before the shard starts ({@link #leaseRebuildBeforeStart}).
     */
    private final boolean rebuilt;
    /**
     * Whether this copy's skeleton has been rebuilt while this engine was
     * open: its readers from before the rebuild ended lack documents for
     * rows of the table, so a search over one of them is refused
     * ({@link #answersSearches}).
     */
    private volatile boolean sawRebuild;
    /**
     * The version of the first skeleton reader opened once this copy knew
     * its rebuild had ended, or {@link #NO_READER}: that reader and every
     * later one hold a document for every row the rebuild walked. Set by the
     * refresh that opens it ({@link #wholeReaders}).
     */
    private volatile long wholeFrom = NO_READER;
    private final Object batchLock = new Object();
    /** Serializes commits, so one batch reaches the table before the next. */
    private final Object commitLock = new Object();
    /**
     * The commits in a row that took no write of their batch: while there
     * are any, a commit a full batch asks for waits, so a replay does not
     * commit the whole failing batch again for each operation it adds, and a
     * replay past the bound is held (see {@link Stalls}).
     */
    private final Stalls stalls = new Stalls(System::nanoTime, LockSupport::parkNanos);
    /** This engine's replay, as {@link Stalls#hold} holds it. */
    private final Replay replay = new Replay() {
        @Override
        public String name() {
            return "replaying the history of " + shardId + " into table " + table;
        }

        @Override
        public String backlog() {
            return InfinoEngine.this.backlog();
        }

        @Override
        public void commit() {
            commitBatch();
        }

        @Override
        public boolean closing() {
            // An interrupt is how a cancelled recovery's thread is told to stop.
            return closeStarted || isClosed.get() || failedEngine.get() != null || Thread.currentThread().isInterrupted();
        }
    };
    /** Whether the engine has been asked to close: a replay held for the table stops waiting. */
    private volatile boolean closeStarted = false;
    /** Waits for hosted reads after a refresh, outside Lucene's lock, and then releases its wait_for requests. */
    private final RefreshRelease refreshRelease;
    /** How many of this engine's commits have written or deleted rows of the table. */
    private final AtomicLong commitsMade = new AtomicLong();
    /** {@link #commitsMade} as the other copies' nodes were last asked to read the table's latest commit ({@link #tellCopies}). */
    private final AtomicLong commitsTold = new AtomicLong();
    /**
     * Held shared from a write's apply to its record in the batch, and
     * exclusively while a commit takes its writes: a commit through a
     * sequence number then finds every operation at or below it, all of
     * which are applied, in the batch.
     */
    private final ReentrantReadWriteLock recordLock = new ReentrantReadWriteLock();
    /** Held exclusively from persisting the leases to the end of a Lucene commit (see {@link #commitIndexWriter}). */
    private final ReentrantReadWriteLock leaseLock = new ReentrantReadWriteLock();
    /** The next renewal of the table's lease where it is, until the engine closes. */
    private volatile Scheduler.ScheduledCancellable leaseRefresh;
    private volatile boolean leaseRefreshStopped;

    /**
     * The database ({@link InfinoNative#databaseOf}) whose latest connection
     * this engine holds open, null for none: the connection the latest reads
     * of its table go through ({@link InfinoNative#holdLatestOf}). While a
     * rebuilt index's skeleton is rebuilt, each commit with a write the skeleton took as new,
     * and each delete it did not find, reads the table's latest commit, as
     * each commit of a replay does; without a hold, each would open the table
     * again. Under {@link #latestHoldLock}.
     */
    private String heldLatestOf;

    /**
     * Whether an update's merge on this primary reads the table's latest
     * commit ({@link #sourceForMerge}): set as the engine opens and as a
     * replica takes over, and cleared once this engine's own commit has
     * appended or deleted. Until then this node's connection may answer from
     * a commit before the last one the copy before it made, for up to the
     * table's staleness window; its own commit brings it to the latest.
     * While set, a primary holds the latest connection open
     * ({@link #holdLatestWhileLookingUp}).
     */
    private volatile boolean readsLatest = true;

    /**
     * Whether the table holds this copy's history, so an update may merge
     * into what it reads there: true for a copy that opens as primary, for
     * a replica once its takeover has written into the table the writes its
     * old primary had not committed ({@link #fillSeqNoGaps}), and for the
     * target of a move once it has done the same after the hand-off
     * ({@link #fillAfterHandOff}).
     */
    private volatile boolean filled;

    /**
     * Whether this copy opened as the target of the primary's move to this
     * node. The primary it takes over from commits its writes as it hands
     * the shard off, and a commit that fails then leaves them to this copy,
     * so it writes its history into the table ({@link #fillAfterHandOff})
     * before its first commit as primary and before an update merges here.
     */
    private final boolean movedHere;

    /**
     * Whether this copy has taken the table's writes over as the shard's
     * primary ({@link #takeOverTable}). Until it has, {@link #commitBatch}
     * takes it over before it commits anything: a primary opened from its
     * store replays its translog into the table before
     * {@link #fillSeqNoGaps} runs, and with no takeover first a commit of the
     * primary before it, still in flight, could land on top of what the
     * replay wrote. This node may also still hold the number the shard wrote
     * under before, which the table refuses once another copy took it over.
     */
    private volatile boolean tookTable;

    /** Whether this copy writes the table without having taken it over, as a node of a build from before fences is in the cluster ({@link InfinoFence#HELD_OFF}). */
    private volatile boolean heldOff;

    /** The tables this node has taken over for a shard it held, which have moved to the format a takeover leaves ({@link InfinoFence#HELD_OFF}). */
    private static final Set<String> MOVED_TABLES = ConcurrentHashMap.newKeySet();

    /** Whether the hand-off of a shard this copy never took the table over for is logged: every commit meanwhile finds the same. */
    private final AtomicBoolean handingOnLogged = new AtomicBoolean();

    /** Whether {@link #fillAfterHandOff} runs on this thread, under {@link #commitLock}. */
    private boolean fillingAfterHandOff;

    /** Whether a fill after the hand-off is queued for an update waiting on it ({@link #mergesHere}). */
    private final AtomicBoolean handOffFillQueued = new AtomicBoolean();

    /** Whether an update was refused a merge here while the table did not yet hold this copy's history, already logged. */
    private final AtomicBoolean unfilledLogged = new AtomicBoolean();

    private final Object latestHoldLock = new Object();
    private final Object[] idLocks = new Object[ID_LOCK_STRIPES];
    private Batch batch = new Batch();
    /** The batch being committed, until the table has it; a read still sees its writes meanwhile. */
    private Batch committing = null;
    /**
     * Documents OpenSearch acknowledged that alone need more than the node's
     * memory budget allows, set aside so they do not hold the shard's other
     * writes back ({@link #park}). Each waits until the engine opens again,
     * when the shard's history writes it into the table, or until a newer
     * write of its id replaces it ({@link #unpark}); a read by id still finds
     * it. Under {@link #batchLock}.
     */
    final Batch parked = new Batch();
    /**
     * Documents set aside that a newer write of their id replaced
     * ({@link #unpark}), kept until a commit of that id lands: until then
     * the newer write may not reach the shard's copies, and a new primary
     * writes its history into the table from below them
     * ({@link #covered}). Read by nothing else. Under {@link #batchLock}.
     */
    final Batch superseded = new Batch();
    /** When this shard last warned that it holds documents set aside ({@link #warnParked}), and whether it has. */
    private long parkedWarnedAt;
    private boolean parkedWarned;
    /**
     * The batches committed within the hosted service's read window, which a
     * read may not see in the table yet: a realtime read, an update's merge
     * and a terms lookup read their writes from here instead
     * ({@link #latestUnseen}). Kept only while the read window applies
     * ({@link InfinoReadWindow#active}), up to {@link #MAX_RECENT_BYTES}, and
     * dropped once the window has passed by a scheduled task
     * ({@link #dropRecent}), whether or not anything reads the shard again.
     */
    private final InfinoReadWindow.Recent<Batch> recent = new InfinoReadWindow.Recent<>(b -> b.bytes);
    /** Whether a task to drop {@link #recent}'s expired batches is scheduled. */
    private final AtomicBoolean recentDropQueued = new AtomicBoolean();
    /**
     * The ids this primary created that the latest skeleton reader may not
     * hold yet, with their creation's sequence number: a later write of one
     * stamps its row with it, so the row stays out of searches until a
     * reader holds the id. Guarded by {@link #batchLock}.
     */
    private final Map<String, Long> unrefreshed = new HashMap<>();
    /** The sequence number each recent skeleton reader covers, by the reader's version. */
    private final Map<Long, Long> coveredByReader = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, Long> eldest) {
            return size() > READERS_REMEMBERED;
        }
    };
    /** The sequence number the latest skeleton reader covers. */
    private volatile long latestCovered = UNSTAMPED;
    /** Whether a refresh for {@link #MAX_UNREFRESHED} is queued. */
    private final AtomicBoolean unrefreshedRefreshQueued = new AtomicBoolean();
    /** Whether the engine is closing: its final flush commits what the copies hold without waiting for more. */
    private volatile boolean closing = false;
    /** When the next commit may call the hosted service, after a rate limit or a refusal of a full account. */
    private final RateLimit rateLimit = new RateLimit();
    /** Whether a commit for when {@link #rateLimit}'s pause ends is scheduled ({@link #retryAfterPause}). */
    private final AtomicBoolean retryQueued = new AtomicBoolean();
    /**
     * The hosted service's refusal of this shard's last call that adds rows
     * or columns, when it was refused because the account is full; null when
     * it was not. While it is set a new write is refused
     * ({@link #refusalWhileFull}) and a retry is scheduled, which clears it
     * once the table has taken every write that waits.
     */
    private volatile String accountFull;
    /**
     * Commits held back, as {@link #rateLimit} does, after a commit the
     * node's memory budget had no room for took none of its writes
     * ({@link #pausesForRoom}): each try would convert its rows and be
     * refused again while the budget is full.
     */
    private final RateLimit budgetPause = new RateLimit();
    /** Whether the shard's checkpoints could not be read, already logged. */
    private final AtomicBoolean untrackedLogged = new AtomicBoolean();

    /**
     * A write waiting for its commit, as a read sees it before the table
     * does: the document's source, or null when the write deleted it.
     */
    record Pending(String source) {}

    /** The live engines by table, so a read sees what a shard has acknowledged and not yet committed. */
    private static final Map<String, InfinoEngine> BY_TABLE = new ConcurrentHashMap<>();

    /**
     * Which copy of each shard this node holds, as its routing said when it
     * began recovering and as it changes since (a promotion): a copy
     * replaying its own translog writes the table only as primary.
     */
    private static final Map<ShardId, Copy> COPIES = new ConcurrentHashMap<>();

    /**
     * The shards whose skeleton rebuild has walked the whole table on this
     * node (see {@link InfinoSkeletonAdopter}), whatever rows it left out.
     */
    private static final Set<ShardId> REBUILD_WALKED = ConcurrentHashMap.newKeySet();

    /**
     * When this node's copy of each shard last changed ({@link System#nanoTime}):
     * for a primary, from when it writes the table, so a commit another
     * copy made before it is at most this old.
     */
    private static final Map<ShardId, Long> COPY_SINCE = new ConcurrentHashMap<>();

    /** Record which copy of {@code shard} this node holds, as {@code routing} says. */
    static void copyOf(ShardId shard, ShardRouting routing) {
        RecoverySource source = routing.recoverySource();
        Copy copy = new Copy(
            routing.primary(),
            routing.allocationId() == null ? null : routing.allocationId().getId(),
            routing.isRelocationTarget(),
            routing.primary() && source != null && source.getType() == RecoverySource.Type.EMPTY_STORE
        );
        if (!copy.equals(COPIES.put(shard, copy))) {
            COPY_SINCE.put(shard, System.nanoTime());
        }
    }

    /**
     * Nanoseconds from {@code now} until a read of {@code shard}'s table on
     * this node sees every commit another node made to it, for a read that
     * arrived at {@code arrival}; zero or less when it does already, or the
     * read window does not apply. A primary that is no relocation target
     * writes the table alone since it became that copy, so another node's
     * commit came before then; any other copy (a read that reached a node
     * the primary has just left, or no primary at all) cannot know when the
     * writer last committed, and sees every commit acknowledged before the
     * read arrived once a whole window has passed since.
     */
    static long untilOthersVisible(ShardId shard, long arrival, long now) {
        if (!InfinoReadWindow.active()) {
            return 0;
        }
        return untilOthersVisible(COPIES.get(shard), COPY_SINCE.get(shard), arrival, now, InfinoReadWindow.window());
    }

    /** For tests: when this node's copy of {@code shard} last changed ({@link #COPY_SINCE}); null when none is recorded. */
    static Long copySince(ShardId shard) {
        return COPY_SINCE.get(shard);
    }

    /** {@link #untilOthersVisible(ShardId, long, long)} for this node's {@code copy} (null for none), held {@code since}, under a read {@code window}. */
    static long untilOthersVisible(Copy copy, Long since, long arrival, long now, long window) {
        boolean writes = copy != null && copy.primary() && !copy.relocationTarget() && since != null;
        return (writes ? since : arrival) + window - now;
    }

    /**
     * The shards whose copy on this node has written its history into the
     * table as primary ({@link #fillSeqNoGaps}): from then on, and not
     * before, the table holds every write its skeleton reader holds.
     */
    private static final Set<ShardId> TOOK_OVER = ConcurrentHashMap.newKeySet();

    /**
     * Whether this node's copy of {@code shard} may fill the shard request
     * cache: a primary that has written its history into the table. A
     * replica becoming primary keeps its skeleton reader while it fills the
     * table, so a count it kept before the fill would be served after it
     * for that reader's life.
     */
    static boolean fillsRequestCache(ShardId shard) {
        Copy copy = COPIES.get(shard);
        return copy != null && copy.primary() && TOOK_OVER.contains(shard);
    }

    /**
     * {@code shard}'s skeleton rebuild has walked the whole table: its
     * searches answer. Its writes stop looking ids up in the table unless
     * the shard holds the left-out lease ({@link #looksUpIds}).
     */
    static void rebuildWalked(ShardId shard) {
        REBUILD_WALKED.add(shard);
        for (InfinoEngine engine : BY_TABLE.values()) {
            if (engine.shardId.equals(shard)) {
                engine.holdLatestWhileLookingUp(false);
            }
        }
    }

    /** {@code table} is gone: a later table under its name has moved nowhere ({@link #MOVED_TABLES}). */
    static void forgetMoved(String table) {
        MOVED_TABLES.remove(table);
    }

    /** This node no longer holds a copy of {@code shard}. */
    static void forgetCopy(ShardId shard) {
        COPIES.remove(shard);
        COPY_SINCE.remove(shard);
        TOOK_OVER.remove(shard);
        REBUILD_WALKED.remove(shard);
    }

    /** Whether the last commit of the shard's store, its skeleton's, holds a document. */
    private static boolean holdsDocuments(Store store) throws IOException {
        return Lucene.getNumDocs(store.readLastCommittedSegmentsInfo()) > 0;
    }

    /**
     * Whether {@code table} holds a row. A count that fails is tried again a
     * few times, and then fails the shard's start, so the cluster allocates
     * it again: a primary taken as empty over a table that holds rows would
     * answer searches short and add a second row for each id it is sent.
     */
    private static boolean holdsRows(String table) {
        long wait = ROW_COUNT_RETRY_MILLIS;
        for (int tries = 1;; tries++) {
            try {
                return InfinoSkeletonAdopter.tableRows(table) > 0;
            } catch (RuntimeException e) {
                if (tries >= ROW_COUNT_TRIES) {
                    throw e;
                }
                log.warn("[infino] could not count the rows of {} under a primary starting empty; trying again", table, e);
            }
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("[infino] interrupted while counting the rows of " + table, e);
            }
            wait *= 2;
        }
    }

    /** This node's engine for {@code shard}, or null when there is none. */
    private static InfinoEngine engineOf(ShardId shard) {
        for (InfinoEngine engine : BY_TABLE.values()) {
            if (engine.shardId.equals(shard)) {
                return engine;
            }
        }
        return null;
    }

    /** Whether the skeleton of this node's copy of {@code shard} is being rebuilt ({@link #rebuilding()}). */
    static boolean rebuilding(ShardId shard) {
        InfinoEngine engine = engineOf(shard);
        return engine != null && engine.rebuilding();
    }

    /**
     * Whether the rebuild of this node's copy of {@code shard} walked the
     * whole table but left rows out, so its writes still look ids up in the
     * table ({@link #LEFT_OUT_LEASE}): its next primary walks the table again.
     */
    static boolean leavesRowsOut(ShardId shard) {
        InfinoEngine engine = engineOf(shard);
        return engine != null && engine.holdsLease(LEFT_OUT_LEASE);
    }

    /**
     * Whether this copy's skeleton is being rebuilt: the shard holds the
     * rebuild's lease ({@link #REBUILD_LEASE}), which every copy is given,
     * or this is a primary that started empty over a table holding rows and
     * its rebuild has not walked the table ({@link #rebuildWalked}), though
     * it holds no lease (its tracker would not take one).
     */
    private boolean rebuilding() {
        boolean under = (rebuilt && !REBUILD_WALKED.contains(shardId)) || holdsLease(REBUILD_LEASE);
        if (under) {
            sawRebuild = true;
        }
        return under;
    }

    /** Whether this copy holds the lease {@code id}, as it was last given the shard's leases. */
    private boolean holdsLease(String id) {
        return config().getGlobalCheckpointSupplier() instanceof ReplicationTracker tracker && tracker.getRetentionLeases().contains(id);
    }

    /**
     * Give this copy the rebuild's lease ({@link #REBUILD_LEASE}) and keep it
     * on disk, while the primary is still recovering, before the shard
     * starts: a crash before the rebuild could add it would otherwise leave
     * a copy that starts again from this store, or a replica that recovers
     * from this one and takes over, not knowing a rebuild is due, answering
     * short pages and adding a second row for each id it is sent. Until the
     * shard starts, its tracker takes leases as a replica's does; it keeps
     * them once the primary takes charge of them, and a replica recovering
     * from this copy is given them.
     */
    private void leaseRebuildBeforeStart(ShardPath path) throws WriteStateException {
        if (!(config().getGlobalCheckpointSupplier() instanceof ReplicationTracker tracker) || tracker.isPrimaryMode()) {
            return;
        }
        RetentionLeases held = tracker.getRetentionLeases();
        if (held.contains(REBUILD_LEASE)) {
            return;
        }
        List<RetentionLease> leases = new ArrayList<>(held.leases());
        leases.add(new RetentionLease(REBUILD_LEASE, REBUILD_LEASE_RETAINING, config().getThreadPool().absoluteTimeInMillis(), REBUILD_LEASE_SOURCE));
        tracker.updateRetentionLeasesOnReplica(new RetentionLeases(held.primaryTerm(), held.version() + 1, leases));
        if (path != null) {
            tracker.persistRetentionLeases(path.getShardStatePath());
        }
    }

    /**
     * Whether a search that returns hits may be answered from this node's
     * copy of {@code shard} over the skeleton reader of version
     * {@code readerVersion}. A hit names a document of the skeleton, so a
     * skeleton being rebuilt (see the class comment) would answer a page
     * that leaves out the rows it has no document for yet, beside a total
     * and aggregations read from the table, which hold them. Such a copy
     * answers once its rebuild has ended, over a reader opened after this
     * copy knew it had ({@link #wholeFrom}): the rebuild's last documents
     * reach searches only with the refresh after it, which the rebuild
     * sends to every copy, and a reader a scroll or a point in time opened
     * earlier keeps lacking them. A search that returns no hits (a count, an
     * aggregation) reads the table alone and is not asked.
     */
    static boolean answersSearches(ShardId shard, String table, long readerVersion) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null || !engine.shardId.equals(shard)) {
            return true;
        }
        if (engine.rebuilding()) {
            return false;
        }
        if (!engine.sawRebuild) {
            return true;
        }
        long whole = engine.wholeFrom;
        return whole != NO_READER && readerVersion >= whole;
    }

    /**
     * The listener for the internal reader manager that records the first
     * reader opened once this copy knows its rebuild has ended
     * ({@link #wholeFrom}). The rebuild's documents are on this copy before
     * the rebuild removes its lease, so a reader opened after this copy
     * knows the lease is gone holds them; a refresh that opens none, because
     * nothing changed, leaves the current reader, which holds every change.
     * Reader versions only grow, so every later reader holds them too.
     */
    private ReferenceManager.RefreshListener wholeReaders() {
        return new ReferenceManager.RefreshListener() {
            /** Whether the rebuild was over when the refresh began; guarded by the manager's refresh lock. */
            private boolean over;

            @Override
            public void beforeRefresh() {
                over = !rebuilding();
                if (!over) {
                    wholeFrom = NO_READER;
                }
            }

            @Override
            public void afterRefresh(boolean didRefresh) throws IOException {
                if (over && sawRebuild && wholeFrom == NO_READER) {
                    OpenSearchDirectoryReader reader = getReferenceManager(SearcherScope.INTERNAL).acquire();
                    try {
                        wholeFrom = reader.getVersion();
                    } finally {
                        getReferenceManager(SearcherScope.INTERNAL).release(reader);
                    }
                }
            }
        };
    }

    /** Whether this node's copy of the shard is its primary. */
    private boolean primaryCopy() {
        Copy copy = COPIES.get(shardId);
        return copy != null && copy.primary();
    }

    /**
     * Whether the skeleton holds a document for every row its rebuild could
     * create one for: not while it is rebuilt ({@link #rebuilding()}). A row
     * the rebuild left out has no document, and is no search's hit.
     */
    private boolean skeletonKnowsIds() {
        return !rebuilding();
    }

    /**
     * Whether this copy's writes look ids up in the table, because its
     * skeleton may lack a document for a row the table holds: while it is
     * rebuilt, and after while the rebuild left rows out
     * ({@link #LEFT_OUT_LEASE}), so a client's write of a left-out id
     * replaces its row rather than being taken as new.
     */
    private boolean looksUpIds() {
        return !skeletonKnowsIds() || holdsLease(LEFT_OUT_LEASE);
    }

    /**
     * Hold the latest connection open ({@link #heldLatestOf}) while the
     * skeleton cannot say which ids the table holds, while a primary's
     * update merges read the latest commit ({@link #readsLatest}) or, as
     * {@code lookingUp} says, the commits look ids up; let it go once none
     * holds or the engine closes.
     */
    private void holdLatestWhileLookingUp(boolean lookingUp) {
        synchronized (latestHoldLock) {
            boolean wanted = (lookingUp || looksUpIds() || (readsLatest && primaryCopy())) && !leaseRefreshStopped;
            if (wanted == (heldLatestOf != null)) {
                return;
            }
            if (wanted) {
                // The latest connection of the table's database, let go of where it was taken.
                heldLatestOf = InfinoNative.databaseOf(table);
                InfinoNative.holdLatestOf(heldLatestOf);
            } else {
                InfinoNative.releaseLatestOf(heldLatestOf);
                heldLatestOf = null;
            }
        }
    }

    public InfinoEngine(EngineConfig config) {
        super(config);
        this.shardId = config.getShardId();
        this.generation = generation(config.getIndexSettings().getUUID());
        for (int i = 0; i < idLocks.length; i++) {
            idLocks[i] = new Object();
        }
        try {
            // A shard starts without what the account's row limit refuses its table: it holds no document
            // that needs it, its first write once rows are deleted declares the table whole, and a start
            // that failed instead would leave the shard unassigned after the space is freed.
            this.table = InfinoPlugin.tables().forRead(config.getIndexSettings().getIndexMetadata(), config.getShardId().id());
            if (InfinoNative.absent(table) && holdsDocuments(config.getStore())) {
                throw new IllegalStateException("[infino] the shard holds documents, and its table " + table + " does not exist and cannot be created");
            }
            // A primary starting from an empty store over a table that holds rows
            // has a skeleton that knows none of them: an index the registry
            // recreated, or a primary allocated empty after every copy was lost.
            // A primary starting from its own store, or a replica, learns of a
            // rebuild under way from the rebuild's lease (see rebuilding()), which
            // this primary takes now, before the shard starts.
            Copy starting = COPIES.get(shardId);
            this.rebuilt = starting != null && starting.emptyStore() && holdsRows(table);
            if (rebuilt) {
                leaseRebuildBeforeStart(config.getStore().shardPath());
            }
        } catch (Throwable t) {
            // A bridge that cannot load or a table that cannot be declared fails
            // this shard; as an Error it would take the node down.
            EngineCreationFailureException failure = new EngineCreationFailureException(
                config.getShardId(),
                "[infino] cannot declare the table of " + config.getShardId().getIndexName(),
                t instanceof Exception e ? e : new RuntimeException(t)
            );
            closeAfterFailedStart(failure);
            throw failure;
        }
        // A reader's cover is recorded as the internal manager opens it, before
        // the external manager can hand it to a search (see CoverRecorder).
        CoverRecorder<?> covers = new CoverRecorder<>(getReferenceManager(SearcherScope.INTERNAL), this::getProcessedLocalCheckpoint, coveredByReader);
        getReferenceManager(SearcherScope.INTERNAL).addListener(covers.opening());
        getReferenceManager(SearcherScope.EXTERNAL).addListener(covers.publishing());
        // The shard's wait_for listeners are released by refreshRelease once a
        // refresh has returned and every read sees what it covers, so the wait
        // for hosted reads runs outside Lucene's refresh lock.
        ReferenceManager<OpenSearchDirectoryReader> readers = getReferenceManager(SearcherScope.EXTERNAL);
        RefreshListeners waiting = null;
        for (ReferenceManager.RefreshListener l : config.getExternalRefreshListener()) {
            if (l instanceof RefreshListeners r) {
                waiting = r;
                readers.removeListener(r);
            }
        }
        this.refreshRelease = new RefreshRelease(table, waiting, () -> {
            try {
                return translogManager().getTranslogLastWriteLocation();
            } catch (AlreadyClosedException e) {
                return null; // a closing shard releases its listeners as it closes
            }
        }, () -> {
            if (InfinoNative.hosted()) {
                commitBeforeLucene("refresh", appliedSoFar());
            } else {
                tellCopies();
            }
        }, then -> {
            if (InfinoNative.hosted()) {
                commitBeforeLucene("refresh", appliedSoFar());
                then.run();
            } else {
                tellCopies(then);
            }
        });
        readers.addListener(refreshRelease);
        getReferenceManager(SearcherScope.INTERNAL).addListener(wholeReaders());
        Copy copy = COPIES.get(shardId);
        this.movedHere = copy != null && copy.relocationTarget();
        this.filled = primaryCopy() && !movedHere;
        BY_TABLE.put(table, this);
        scheduleLeaseRefresh();
        log.info("[infino] engine attached to table {} for {}", table, config.getShardId());
    }

    /**
     * Close what the Lucene engine this one extends opened before this
     * engine's own start failed: its index writer, its translog and its
     * reference to the shard's store. Nothing else closes them, since the
     * shard never gets the engine, and that store reference keeps the shard
     * locked: every later start of the shard on this node then waits for the
     * lock and fails, so the shard stays unassigned even once the cause of
     * the failure clears. The Lucene engine closes the same things when its
     * own start fails. Only the parent's close runs here, since this
     * engine's own state (its table, its lease refresh) was never set up. A
     * failure to close is kept on {@code failure}, which the caller throws.
     */
    private void closeAfterFailedStart(EngineCreationFailureException failure) {
        try {
            super.close();
        } catch (IOException | RuntimeException e) {
            failure.addSuppressed(e);
        }
    }

    /**
     * Records what each skeleton reader searches use covers before they can
     * use it. The external reader manager publishes a reader the internal
     * one opened, so the cover is taken when the internal one opens it: the
     * operations processed when its refresh began. Recording it after the
     * external refresh returns would leave a window where a search finds
     * the reader with no cover, hides every stamped row, and the shard
     * request cache keeps that short count for the reader's life.
     *
     * <p>Only readers an external refresh may publish are recorded, so
     * refreshes no search sees (a flush's, a realtime get's) do not push
     * the readers searches use out of the bounded map: one opened while an
     * external refresh runs, and the latest one opened before it, which
     * the external refresh publishes when the internal manager has nothing
     * newer. Each external refresh records at most these two, and the
     * reader it publishes is the newest, so it stays in the map until
     * {@code READERS_REMEMBERED} newer readers have been published.
     */
    static final class CoverRecorder<R extends DirectoryReader> {
        private final ReferenceManager<R> internal;
        private final LongSupplier processed;
        private final Map<Long, Long> coveredByReader;
        /** The operations processed when the internal refresh under way began; guarded by its refresh lock. */
        private long covering = UNSTAMPED;
        /** The latest reader the internal manager opened and its cover, or -1 when there is none yet; guarded by this. */
        private long latestVersion = -1;
        private long latestCover = UNSTAMPED;
        /** Whether an external refresh is under way; guarded by this. */
        private boolean publishing = false;

        CoverRecorder(ReferenceManager<R> internal, LongSupplier processed, Map<Long, Long> coveredByReader) {
            this.internal = internal;
            this.processed = processed;
            this.coveredByReader = coveredByReader;
        }

        /** The listener for the internal manager: what each reader it opens covers. */
        ReferenceManager.RefreshListener opening() {
            return new ReferenceManager.RefreshListener() {
                @Override
                public void beforeRefresh() {
                    covering = processed.getAsLong();
                }

                @Override
                public void afterRefresh(boolean didRefresh) throws IOException {
                    // The reader a shard opens with was never opened by a refresh;
                    // the first refresh that finds it still current covers it, or
                    // a shard with no new writes would hide every stamped row.
                    if (didRefresh || openedNone()) {
                        opened(version(), covering);
                    } else {
                        stillCurrent(covering);
                    }
                }
            };
        }

        /** The listener for the external manager: the readers it may publish are recorded before it does. */
        ReferenceManager.RefreshListener publishing() {
            return new ReferenceManager.RefreshListener() {
                @Override
                public void beforeRefresh() {
                    synchronized (CoverRecorder.this) {
                        publishing = true;
                        if (latestVersion >= 0) {
                            record(latestVersion, latestCover);
                        }
                    }
                }

                @Override
                public void afterRefresh(boolean didRefresh) {
                    synchronized (CoverRecorder.this) {
                        publishing = false;
                    }
                }
            };
        }

        private synchronized boolean openedNone() {
            return latestVersion < 0;
        }

        private synchronized void opened(long version, long cover) {
            latestVersion = version;
            latestCover = cover;
            if (publishing) {
                record(version, cover);
            }
        }

        /**
         * A refresh found the latest reader still current: it holds every
         * operation processed when the refresh began, so its cover rises to
         * that. Without it, an operation a refresh read into Lucene while it
         * was being applied, before it counted as processed, stays out of
         * that reader's cover, and so out of every search over it, until a
         * later write opens a newer reader: a refresh after it finds nothing
         * new to open. A reader already recorded is recorded again.
         */
        private synchronized void stillCurrent(long cover) {
            if (latestVersion < 0 || cover <= latestCover) {
                return;
            }
            latestCover = cover;
            boolean recorded;
            synchronized (coveredByReader) {
                recorded = coveredByReader.containsKey(latestVersion);
            }
            if (publishing || recorded) {
                record(latestVersion, cover);
            }
        }

        private void record(long version, long cover) {
            synchronized (coveredByReader) {
                coveredByReader.merge(version, cover, Math::max);
            }
        }

        private long version() throws IOException {
            R reader = internal.acquire();
            try {
                return reader.getVersion();
            } finally {
                internal.release(reader);
            }
        }
    }

    /**
     * The sequence number past which {@code table}'s rows are out of a search
     * over the skeleton reader of version {@code readerVersion}, or null when
     * the search needs no such cut: every row the table may hold was written
     * by an operation that reader holds. A reader too old to be remembered
     * shows no stamped row, which keeps its hits, total and aggregations in
     * agreement at the cost of leaving rows out; so does the reader the engine
     * opened with, which was never refreshed and holds no stamped row.
     */
    static Long visibleSeqNo(String table, long readerVersion) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null) {
            return null;
        }
        Long covered;
        synchronized (engine.coveredByReader) {
            covered = engine.coveredByReader.get(readerVersion);
        }
        return engine.cutAt(covered == null ? UNSTAMPED : covered);
    }

    /**
     * The generation of the index with UUID {@code indexUuid}: what its
     * stamped rows name, so a table an index outlives (a rebuilt index, or a
     * new one naming the same table) keeps the old index's rows out of the
     * new one's cut, whose sequence numbers start again.
     */
    static long generation(String indexUuid) {
        long h = GENERATION_SEED;
        for (int i = 0; i < indexUuid.length(); i++) {
            h = h * GENERATION_MULTIPLIER + indexUuid.charAt(i);
        }
        return h;
    }

    /**
     * Whether the skeleton reader of version {@code readerVersion} holds a
     * write {@code table} does not yet: one a refresh published while commits
     * did not take it. True for a reader too old to be remembered.
     */
    static boolean aheadOfTable(String table, long readerVersion) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null) {
            return false;
        }
        Long covered;
        synchronized (engine.coveredByReader) {
            covered = engine.coveredByReader.get(readerVersion);
        }
        synchronized (engine.batchLock) {
            for (Batch b : new Batch[] { engine.batch, engine.committing }) {
                if (b != null && !b.isEmpty() && (covered == null || b.ungated > 0 || b.lowestGated <= covered)) {
                    return true;
                }
            }
            return false;
        }
    }

    /** The cut for a reader covering {@code covered}: none while no operation past it has been applied. */
    private Long cutAt(long covered) {
        long max = getSeqNoStats(SequenceNumbers.UNASSIGNED_SEQ_NO).getMaxSeqNo();
        return max <= covered ? null : covered;
    }

    /**
     * Record that the current external skeleton reader holds every operation
     * up to {@code covered}, and stop stamping the ids it holds. What the
     * reader covers for searches was recorded before it was published (see
     * {@link CoverRecorder}).
     */
    private void rememberCovered(long covered) {
        if (covered > latestCovered) {
            latestCovered = covered;
        }
        synchronized (batchLock) {
            unrefreshed.values().removeIf(seq -> seq <= covered);
        }
    }

    /**
     * The write to {@code id} a shard holds for {@code table} and has not
     * committed yet, or null when it holds none: what a realtime read or an
     * update's merge sees before the table does, as a stock shard serves
     * them from its translog.
     */
    static Pending pending(String table, String id) {
        Version v = latestPending(table, id);
        return v == null ? null : new Pending(v.source());
    }

    /** The newest write to {@code id} a shard holds for {@code table} and has not committed: the open batch's, else the one committing. */
    private static Version latestPending(String table, String id) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null) {
            return null;
        }
        synchronized (engine.batchLock) {
            for (Batch b : new Batch[] { engine.batch, engine.committing, engine.parked }) {
                Version v = b == null ? null : b.latest(id);
                if (v != null) {
                    return v;
                }
            }
            return null;
        }
    }

    /**
     * The newest write to {@code id} a read of {@code table} may not find in
     * the table: a pending one ({@link #latestPending}), else one committed
     * within the hosted service's read window ({@link #recent}), which a
     * read of the table may still answer from before; null when there is
     * neither, and the table answers with the latest write.
     */
    private static Version latestUnseen(String table, String id) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null) {
            return null;
        }
        synchronized (engine.batchLock) {
            return unseen(engine.batch, engine.committing, engine.parked, engine.recent, id, System.nanoTime(), InfinoReadWindow.window());
        }
    }

    /**
     * {@link #latestUnseen} over the {@code open} batch, the one
     * {@code committing} (null for none), the documents set aside for the
     * memory budget ({@code parked}, null for none) and the batches committed
     * within the read {@code window} at {@code now}, newest first.
     */
    static Version unseen(Batch open, Batch committing, Batch parked, InfinoReadWindow.Recent<Batch> recent, String id, long now, long window) {
        for (Batch b : new Batch[] { open, committing, parked }) {
            Version v = b == null ? null : b.latest(id);
            if (v != null) {
                return v;
            }
        }
        return recent.newest(now, window, (at, b) -> b.latest(id));
    }

    /**
     * Nanoseconds from now until a read of {@code table} through a document
     * rule, which only the table can answer, sees the latest commit of any
     * of {@code ids} by this node ({@link #recent}) and every commit another
     * node made ({@link #untilOthersVisible}), for a read that arrived at
     * {@code arrival}; zero or less when it does already.
     */
    static long untilVisible(String table, Collection<String> ids, long arrival) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null || !InfinoReadWindow.active()) {
            return 0;
        }
        long now = System.nanoTime();
        return Math.max(untilCommittedVisible(engine.recent, ids, now, InfinoReadWindow.window()), untilOthersVisible(engine.shardId, arrival, now));
    }

    /**
     * Nanoseconds from {@code now} until the newest of the {@code recent}
     * batches that wrote any of {@code ids} is visible to every read, under a
     * read {@code window}; zero or less when none did within the window.
     */
    static long untilCommittedVisible(InfinoReadWindow.Recent<Batch> recent, Collection<String> ids, long now, long window) {
        Long at = recent.newest(now, window, (when, b) -> ids.stream().anyMatch(b.entries::containsKey) ? when : null);
        return at == null ? 0 : at + window - now;
    }

    /**
     * Whether an update to {@code table} merges here: this node holds the
     * shard's primary, which has not handed the shard off, and the table
     * holds its history ({@link #filled}). Only that copy's pending writes
     * and its reads of the table are as new as the sequence numbers its
     * shard gives. A primary that moved here and has not yet written its
     * history into the table starts doing so ({@link #fillAfterHandOff}),
     * and the update waits for it.
     */
    static boolean mergesHere(String table) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null || !engine.primaryCopy()) {
            return false;
        }
        ReplicationTracker tracker = engine.config().getGlobalCheckpointSupplier() instanceof ReplicationTracker t ? t : null;
        if (tracker != null && tracker.isRelocated()) {
            return false;
        }
        if (engine.filled) {
            return true;
        }
        if (engine.unfilledLogged.compareAndSet(false, true)) {
            log.info("[infino] updates to {} wait until its table holds the history of {}, which this node now holds as primary", table, engine.shardId);
        }
        if (engine.movedHere && tracker != null && tracker.isPrimaryMode() && engine.handOffFillQueued.compareAndSet(false, true)) {
            engine.config().getThreadPool().executor(ThreadPool.Names.GENERIC).execute(() -> {
                try {
                    synchronized (engine.commitLock) {
                        engine.fillAfterHandOff();
                    }
                } catch (RuntimeException e) {
                    // Loud: until the history is written, every update and realtime read of the shard here waits or answers 503.
                    log.warn("[infino] the history of {} was not written into {} for a waiting update", engine.shardId, table, e);
                } finally {
                    engine.handOffFillQueued.set(false);
                }
            });
        }
        return false;
    }

    /**
     * {@code id}'s source for an update to merge into, on the primary that
     * writes {@code table} ({@link #mergesHere}); null when it is deleted or
     * missing. Read after the caller has read the document's sequence
     * number, it is at least as new as that number: a write holds the id's
     * lock from its apply to its record in the batch, so once that lock is
     * taken here, a write the number counts is in the batch, the batch
     * committing, or the table. A write the shard has not committed is read
     * from its batch; otherwise the table is read, from its latest commit
     * while another copy may have written it last ({@link #readsLatest}).
     * {@code shardHoldsId} is whether the shard found the id: when it did
     * not and the skeleton knows every id, the table holds none either.
     */
    static String sourceForMerge(String table, String id, boolean shardHoldsId) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null) {
            throw notOpen(table);
        }
        Version pending;
        synchronized (engine.idLock(id)) {
            pending = latestUnseen(table, id);
        }
        if (pending != null) {
            return pending.source();
        }
        if (!shardHoldsId && !engine.looksUpIds()) {
            return null;
        }
        if (engine.readsLatest) {
            engine.holdLatestWhileLookingUp(false);
            return InfinoNative.getSourceLatest(table, id);
        }
        return InfinoNative.getSourceFresh(table, id);
    }

    /**
     * {@code id}'s source as a read sees it now: a pending write's or one
     * the table may not show yet ({@link #latestUnseen}), else the table's;
     * null when it is deleted or missing.
     */
    static String currentSource(String table, String id) {
        Version v = latestUnseen(table, id);
        return v != null ? v.source() : InfinoNative.getSourceFresh(table, id);
    }

    /**
     * {@code id}'s document as a realtime read sees it now ({@link #currentDocs});
     * null when it is deleted or missing.
     */
    static InfinoNative.Doc currentDoc(String table, String id) {
        return currentDocs(table, List.of(id), System.nanoTime()).get(id);
    }

    /**
     * The documents of {@code ids} as a realtime read that arrived at
     * {@code arrival} sees them now, by id, each with the sequence number
     * and routing it was written with: a pending write's, else the table's;
     * an id deleted or missing is absent. On the hosted service a write
     * commits as it is synced, before any refresh, and for the read window
     * after a commit a read of the table may be answered from before it,
     * which would pair the row of an older write with the numbers of the
     * latest; so a write committed within the window is read from memory
     * too ({@link #latestUnseen}). The other ids are read from the table in
     * one call, through this node's own connection when it has read every
     * commit ({@link #readsEveryCommit(String)}), else from the table's
     * latest commit. Only while a commit another node made may still be
     * inside its window ({@link #untilOthersVisible}: just after this copy
     * took over as primary) does that read wait, by throwing
     * {@link InfinoReadWindow.NotYetVisible} for the caller to run it again.
     */
    static Map<String, InfinoNative.Doc> currentDocs(String table, Collection<String> ids, long arrival) {
        Map<String, InfinoNative.Doc> out = new HashMap<>();
        List<String> committed = new ArrayList<>();
        for (String id : ids) {
            Version v = latestUnseen(table, id);
            if (v == null) {
                committed.add(id);
            } else if (v.source() != null) {
                out.put(id, new InfinoNative.Doc(v.source(), v.seq(), v.routing()));
            }
        }
        InfinoEngine engine = BY_TABLE.get(table);
        if (!committed.isEmpty() && engine != null) {
            InfinoReadWindow.require(untilOthersVisible(engine.shardId, arrival, System.nanoTime()));
        }
        out.putAll(committedDocs(table, committed, readsEveryCommit(table)));
        return out;
    }

    /**
     * The documents of {@code ids} as {@code table}'s commits hold them, by
     * id, for a realtime read: through this node's own connection when it
     * {@code readsEveryCommit}, else from the table's latest commit, holding
     * that connection open for the realtime reads that follow. An id the
     * table does not hold is absent.
     */
    static Map<String, InfinoNative.Doc> committedDocs(String table, Collection<String> ids, boolean readsEveryCommit) {
        if (ids.isEmpty()) {
            return new HashMap<>();
        }
        if (readsEveryCommit == false) {
            holdLatestForRealtime(table);
        }
        return InfinoNative.docsOf(table, ids, readsEveryCommit == false);
    }

    /**
     * How long the latest connection stays held after this node's last
     * realtime read through it, and how long it keeps a table's handle that
     * no realtime read has read. Unheld, each such read opens the connection
     * and the table again (a catalog read and the manifest); held, it costs
     * one pointer read.
     */
    private static final TimeValue REALTIME_LATEST_LINGER = TimeValue.timeValueSeconds(30);
    private static final Object REALTIME_HOLD_LOCK = new Object();
    /**
     * The databases ({@link InfinoNative#databaseOf}) whose latest connection
     * realtime reads hold open, each database's reads through its own; under
     * {@link #REALTIME_HOLD_LOCK}.
     */
    private static final Set<String> REALTIME_HELD = new HashSet<>();
    /**
     * When a realtime read last read each table through the latest connection
     * ({@link System#nanoTime}), while realtime reads hold it. The connection
     * keeps a handle (and the manifest) of each table it has read; once a
     * table goes {@link #REALTIME_LATEST_LINGER} unread, the connection is
     * opened afresh, so it holds only the tables read within about twice
     * that, not every table the node has served a realtime read for.
     */
    private static final Map<String, Long> REALTIME_TABLES = new ConcurrentHashMap<>();

    /**
     * Hold the latest connection of {@code table}'s database open for
     * realtime reads of it until {@link #REALTIME_LATEST_LINGER} passes with
     * none of that database's tables read. Without a thread pool to time the
     * release (a unit test), each read opens it alone.
     */
    private static void holdLatestForRealtime(String table) {
        ThreadPool pool = InfinoServices.threadPool();
        if (pool == null) {
            return;
        }
        String database = InfinoNative.databaseOf(table);
        REALTIME_TABLES.put(table, System.nanoTime());
        synchronized (REALTIME_HOLD_LOCK) {
            if (REALTIME_HELD.contains(database)) {
                return;
            }
            boolean first = REALTIME_HELD.isEmpty();
            InfinoNative.holdLatestOf(database);
            REALTIME_HELD.add(database);
            if (first == false) {
                // The release already scheduled lets go of this one too.
                return;
            }
        }
        releaseWhenIdle(pool);
    }

    /**
     * Each {@link #REALTIME_LATEST_LINGER}: forget the tables no realtime read
     * has read for that long, opening their database's latest connection
     * afresh so it lets go of their handles when realtime reads still hold
     * it, and letting go of the hold of each database none of whose tables is
     * left.
     */
    private static void releaseWhenIdle(ThreadPool pool) {
        try {
            pool.schedule(() -> {
                Set<String> release = new HashSet<>();
                Set<String> forget = new HashSet<>();
                synchronized (REALTIME_HOLD_LOCK) {
                    long now = System.nanoTime();
                    Set<String> stale = new HashSet<>();
                    // Removed only when still that old: a read since keeps its table.
                    REALTIME_TABLES.entrySet().removeIf(read -> {
                        boolean old = now - read.getValue() >= REALTIME_LATEST_LINGER.nanos();
                        if (old) {
                            stale.add(read.getKey());
                        }
                        return old;
                    });
                    Set<String> reading = new HashSet<>();
                    for (String table : REALTIME_TABLES.keySet()) {
                        reading.add(InfinoNative.databaseOf(table));
                    }
                    for (String held : REALTIME_HELD) {
                        if (reading.contains(held) == false) {
                            release.add(held);
                        }
                    }
                    REALTIME_HELD.removeAll(release);
                    for (String table : stale) {
                        String database = InfinoNative.databaseOf(table);
                        if (REALTIME_HELD.contains(database)) {
                            forget.add(database);
                        }
                    }
                    if (REALTIME_HELD.isEmpty() == false) {
                        releaseWhenIdle(pool);
                    }
                }
                release.forEach(InfinoNative::releaseLatestOf);
                forget.forEach(InfinoNative::forgetLatestOf);
            }, REALTIME_LATEST_LINGER, ThreadPool.Names.GENERIC);
        } catch (Exception e) {
            // The pool is shutting down: let go now.
            Set<String> release;
            synchronized (REALTIME_HOLD_LOCK) {
                release = new HashSet<>(REALTIME_HELD);
                REALTIME_HELD.clear();
                REALTIME_TABLES.clear();
            }
            release.forEach(InfinoNative::releaseLatestOf);
        }
    }

    /**
     * Whether this node's own connection has read every commit to
     * {@code table}, so a realtime read may go through it. That connection
     * reads under the engine's staleness bound: for up to its window after
     * another node commits, it may answer from the commit before. Only the
     * shard's primary, once it has committed since it began writing here,
     * knows the last commit is its own, and only until it hands the shard
     * off: the new primary commits from then on, while this copy still
     * answers reads until it closes. Every other node (a replica, a node
     * holding no copy, a primary that has just taken over or has handed off)
     * may be behind, so its realtime reads read the table's latest commit.
     * Searches are not realtime and keep the bound.
     */
    static boolean readsEveryCommit(String table) {
        InfinoEngine engine = BY_TABLE.get(table);
        InfinoWriter writer = InfinoServices.writer();
        return engine != null
            && writer != null
            && readsEveryCommit(
                COPIES.get(engine.shardId),
                handedOff(engine.config().getGlobalCheckpointSupplier()),
                allocation -> writer.caughtUp(table, allocation)
            );
    }

    /**
     * {@link #readsEveryCommit(String)} for this node's {@code copy} of the
     * shard (null for none), {@code handedOff} when that copy has handed the
     * shard off to another node ({@link #handedOff(LongSupplier)}), where
     * {@code caughtUp} says whether this node has committed to the table
     * since it began writing it as a copy ({@link InfinoWriter#caughtUp}).
     */
    static boolean readsEveryCommit(Copy copy, boolean handedOff, Predicate<String> caughtUp) {
        return copy != null && copy.primary() && handedOff == false && caughtUp.test(copy.allocationId());
    }

    /**
     * Whether the copy whose shard's checkpoints {@code checkpoints} reads
     * has handed the shard off to another node (a relocation), after which
     * the new primary writes the table. A copy whose checkpoints cannot be
     * read is taken as not handed off.
     */
    static boolean handedOff(LongSupplier checkpoints) {
        return checkpoints instanceof ReplicationTracker tracker && tracker.isRelocated();
    }

    /**
     * {@code id}'s document as the latest refresh left it, which a get with
     * {@code realtime=false} sees: the table's, unless the id was created
     * since that refresh. A pending write is not seen.
     */
    static InfinoNative.Doc refreshedDoc(String table, String id) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine != null) {
            synchronized (engine.batchLock) {
                if (engine.unrefreshed.containsKey(id)) {
                    return null;
                }
            }
        }
        return InfinoNative.getDoc(table, id);
    }

    /** Refresh the copy of {@code table}'s shard this node holds, as a get with {@code refresh=true} does; none, nothing to do. */
    static void refreshFor(String table, String source) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine != null) {
            engine.refresh(source);
        }
    }

    /**
     * The paths of the fields the mapper ignored in {@code id}'s document, as
     * a read sees it now: a pending write's or one the table may not show
     * yet ({@link #latestUnseen}), else the table's.
     */
    static List<String> currentIgnored(String table, String id) {
        Version v = latestUnseen(table, id);
        if (v != null && v.source() != null) {
            return v.ignored();
        }
        return InfinoNative.ignoredOf(table, id);
    }

    @Override
    public void close() throws IOException {
        closeStarted = true;
        leaseRefreshStopped = true;
        holdLatestWhileLookingUp(false);
        InfinoWriter writer = InfinoServices.writer();
        if (writer != null) {
            writer.stopReadingLatest(table);
        }
        Scheduler.ScheduledCancellable next = leaseRefresh;
        if (next != null) {
            next.cancel();
        }
        BY_TABLE.remove(table, this);
        recent.clear();
        super.close();
    }

    /**
     * Whether an operation of this origin is this copy's to write to the
     * table: the primary's own writes, and its replay of its own translog
     * after a restart. A replica's operations, a recovering copy's, and a
     * replica's replay or reset all carry writes the primary that took them
     * has written.
     */
    private boolean writesTable(Operation.Origin origin) {
        return writesTable(origin, replaysToTable());
    }

    /**
     * Whether a replay of this copy's own translog writes the table: on the
     * primary, but not on a copy the primary is moving to, which replays what
     * it holds before the hand-off. The primary it moves from has written
     * those operations, and still writes: committing them here would take the
     * table over from it. This copy writes what the table lacks once the
     * shard is its own ({@link #fillAfterHandOff}).
     */
    private boolean replaysToTable() {
        return primaryCopy() && !(movedHere && !filled);
    }

    /** {@link #writesTable(Operation.Origin)} for a copy that is the shard's primary or not ({@code primary}). */
    static boolean writesTable(Operation.Origin origin, boolean primary) {
        return switch (origin) {
            case PRIMARY -> true;
            case LOCAL_TRANSLOG_RECOVERY -> primary;
            default -> false;
        };
    }

    /**
     * Whether an index operation of this origin, which
     * {@link InfinoSkeletonAdopter#kind} takes for {@code kind}, is written to
     * the table by a copy that is the shard's primary or not
     * ({@code primary}). A skeleton rebuild's create never is, whether the
     * primary applies it or replays it from its translog after a restart:
     * the table holds its row already.
     */
    static boolean writesRow(Operation.Origin origin, boolean primary, InfinoSkeletonAdopter.Kind kind) {
        return writesTable(origin, primary) && kind != InfinoSkeletonAdopter.Kind.REBUILD;
    }

    /** The lock that orders the writes of {@code id}. */
    private Object idLock(String id) {
        return idLocks[Math.floorMod(id.hashCode(), ID_LOCK_STRIPES)];
    }

    /**
     * The version, sequence number and primary term of a document's latest
     * write, as its shard's skeleton holds them and a stock get reports them.
     */
    record WrittenNumbers(long version, long seqNo, long primaryTerm) {}

    /**
     * What a shard-mode get reads of the shard behind a table on this
     * node's copy of it ({@link #shardReads}).
     */
    interface ShardReads {
        /**
         * {@code id}'s {@link WrittenNumbers}, as a stock get reads them:
         * realtime, from the shard's live version map and translog, or from
         * what the latest refresh made visible; null when the shard holds no
         * such document.
         */
        WrittenNumbers written(String id, boolean realtime);

        /**
         * Wait until every write of {@code id} the shard has applied on this
         * node is recorded for the table: a read of the document after this
         * sees every write a {@link #written} before it found.
         */
        void awaitRecorded(String id);

        /**
         * Whether a document the shard does not hold is one the table does
         * not hold either: not while a rebuilt index's skeleton is rebuilt.
         */
        boolean knowsIds();
    }

    /** The answer to a read of a shard this node does not hold open (yet, or any more), which the client tries again. */
    static InfinoNative.InfinoException notOpen(String table) {
        return new InfinoNative.InfinoException("the shard of " + table + " is not open on this node", RestStatus.SERVICE_UNAVAILABLE);
    }

    /**
     * The answer to a read of a shard whose copy here is not yet, or no
     * longer, the primary whose table holds its history, which the client
     * tries again.
     */
    static InfinoNative.InfinoException notServingReads(String table) {
        return new InfinoNative.InfinoException(
            "the primary of " + table + " on this node is taking over or handing off, and its table may not hold every write yet; try again shortly",
            RestStatus.SERVICE_UNAVAILABLE
        );
    }

    /**
     * The {@link ShardReads} of {@code table}'s shard on this node, or a 503
     * when its engine is not open here (the cluster state may name this
     * node as the primary's while the engine is still opening, closing or
     * being reset), or when its copy here does not take updates
     * ({@link #mergesHere}): a promoted replica's skeleton holds writes its
     * old primary never committed until the promotion writes them into the
     * table, so a read before then would pair an older row with newer
     * numbers; and a copy that has handed the shard off sees no new writes.
     */
    static ShardReads shardReads(String table) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null) {
            throw notOpen(table);
        }
        if (!mergesHere(table)) {
            throw notServingReads(table);
        }
        return new ShardReads() {
            @Override
            public WrittenNumbers written(String id, boolean realtime) {
                return engine.writtenNumbers(id, realtime);
            }

            @Override
            public void awaitRecorded(String id) {
                synchronized (engine.idLock(id)) {
                    // Taken and let go: a write holds the id's lock from its apply to
                    // its record, so one that held it has recorded itself by now.
                    assert Thread.holdsLock(engine.idLock(id));
                }
            }

            @Override
            public boolean knowsIds() {
                return engine.skeletonKnowsIds();
            }
        };
    }

    /**
     * {@link ShardReads#written}, read through the engine's own searcher, not
     * the shard's: the security plugin wraps the shard's searcher with the
     * user's document rule, which the skeleton cannot answer (it holds no
     * user field); the plugin applies that rule to the table's row instead.
     * An engine that closes meanwhile answers 503, as one not open does.
     */
    private WrittenNumbers writtenNumbers(String id, boolean realtime) {
        Get get = new Get(realtime, true, id, new Term(IdFieldMapper.NAME, Uid.encodeId(id)));
        try (GetResult got = get(get, this::acquireSearcher)) {
            return got.exists() ? new WrittenNumbers(got.version(), got.docIdAndVersion().seqNo, got.docIdAndVersion().primaryTerm) : null;
        } catch (AlreadyClosedException e) {
            throw notOpen(table);
        }
    }

    /** Whether {@code id}'s newest write is a document set aside for the memory budget ({@link #park}). */
    private boolean isParked(String id) {
        synchronized (batchLock) {
            return parked.entries.containsKey(id) && batch.latest(id) == null && (committing == null || committing.latest(id) == null);
        }
    }

    /**
     * Commit {@code table}'s pending writes of {@code ids} on this node's
     * copy, without refreshing its skeleton: for a read that only the table
     * can answer (one through a document rule), which must not find a row
     * older than the numbers it reports. On the hosted service that read
     * then waits for the commit to become visible ({@link #untilVisible}).
     * A write that still waits for the shard's copies after the commit
     * answers 503, which the client tries again, rather than an older row.
     */
    static void commitForRead(String table, Collection<String> ids) {
        InfinoEngine engine = BY_TABLE.get(table);
        if (engine == null) {
            throw notOpen(table);
        }
        engine.commitThrough(engine.getProcessedLocalCheckpoint());
        for (String id : ids) {
            if (engine.isParked(id)) {
                throw new InfinoNative.InfinoException(
                    "a write of [" + id + "] to " + table + " needs more than [" + InfinoPlugin.MEMORY_BUDGET_KEY + "] allows and is not in the table until the shard opens on a node with a larger setting",
                    RestStatus.SERVICE_UNAVAILABLE
                );
            }
            if (latestPending(table, id) != null) {
                throw new InfinoNative.InfinoException(
                    "a write of [" + id + "] to " + table + " is not in the table yet; try again shortly",
                    RestStatus.SERVICE_UNAVAILABLE
                );
            }
        }
    }

    /**
     * The refusal of a new write while more than {@link #MAX_PENDING_BATCHES}
     * batches' worth wait for a commit, else null: the commits are failing,
     * and the writes would otherwise pile up in memory. A replay is not
     * refused; it restores writes the shard acknowledged.
     * <p>
     * The caller returns the refusal as the operation's failed result, before
     * the operation is given a sequence number or reaches Lucene, the
     * translog or the batch, and never throws it. A bulk answers a failed
     * result on its own item alone. A thrown exception fails the whole
     * shard-level bulk request instead: every item of it is answered with
     * the 429, while the items applied before the refused one stay in the
     * skeleton, the translog and the batch, and the next commit writes them
     * to the table. A client that sends the refused items again then stores
     * them twice, and the copies never receive them.
     */
    private OpenSearchRejectedExecutionException refusalWhileBacklogged(Operation.Origin origin) {
        if (origin.isRecovery()) {
            return null;
        }
        String backlog = backlog();
        if (backlog == null) {
            return null;
        }
        return new OpenSearchRejectedExecutionException(
            "[infino] " + backlog + " to table " + table + " are waiting for a commit; the write is refused until the table takes them"
        );
    }

    /**
     * The refusal of a new write while the hosted account is full
     * ({@link #accountFull}), else null: the table would not take it until
     * someone frees space, so it is not acknowledged into that wait. A 429,
     * as stock answers a write to a disk past its flood stage, which a client
     * sends again. A delete is not refused, as the service takes it and it
     * frees space; nor is a replay, which restores writes the shard
     * acknowledged. The caller returns it as {@link #refusalWhileBacklogged}'s.
     */
    private OpenSearchRejectedExecutionException refusalWhileFull(Operation.Origin origin) {
        String full = accountFull;
        return full == null || origin.isRecovery()
            ? null
            : new OpenSearchRejectedExecutionException("[infino] table " + table + " takes no new write: " + full);
    }

    /**
     * How many writes and source bytes wait for a commit, the batch being
     * committed included, when they are past the bound ({@link #pastBound});
     * null within it. The bytes kept for the read window ({@link #recent})
     * count too: they are held in memory as well. The documents set aside
     * for the memory budget ({@link #park}) do not: no commit takes them
     * before the engine opens again, so counting them would refuse every
     * write until then, the one that replaces or deletes them included.
     * {@link #warnParked} names their bytes instead.
     */
    String backlog() {
        synchronized (batchLock) {
            long waiting = batch.size() + (committing == null ? 0 : committing.size());
            long bytes = batch.bytes + (committing == null ? 0 : committing.bytes) + recent.weight();
            return pastBound(waiting, bytes) ? waiting + " writes (" + bytes + " bytes)" : null;
        }
    }

    /** Whether the open batch is past its bounds with writes a commit would take now. */
    private boolean batchFull() {
        Batch b = batch;
        return (b.size() >= fullBatchDocs || b.bytes >= MAX_BATCH_BYTES)
            && b.anyTakenBy(config().getGlobalCheckpointSupplier().getAsLong());
    }

    @Override
    public IndexResult index(Index index) throws IOException {
        // A skeleton rebuild's create, whose row the table holds already, is
        // written to Lucene alone. The primary knows it by content: this node's
        // rebuild of the shard has it in flight. It carries a mark in its source
        // that the translog and the shard's history keep (the primary puts it
        // back when a plugin wrote the source anew), so a replay after a restart
        // and a copy taking over leave the table alone for it too (see
        // fillTable). A primary write that carries the mark but is no rebuild's
        // is refused, so a client cannot keep a write out of the table with it.
        InfinoSkeletonAdopter.Kind kind = InfinoSkeletonAdopter.kind(shardId, index);
        if (kind == InfinoSkeletonAdopter.Kind.FORGED) {
            return new IndexResult(
                new MapperParsingException(
                    "[infino] a document may not open with " + InfinoSkeletonAdopter.MARK + ": it marks the documents a rebuild creates"
                ),
                index.version()
            );
        }
        boolean toTable = writesRow(index.origin(), replaysToTable(), kind);
        if (toTable) {
            OpenSearchRejectedExecutionException refused = refusalWhileFull(index.origin());
            if (refused == null) {
                refused = refusalWhileBacklogged(index.origin());
            }
            if (refused != null) {
                return new IndexResult(refused, index.version());
            }
        }
        String source = !toTable || index.source() == null
            ? null
            : InfinoBulkActionFilter.sourceAsJson(index.source(), index.parsedDoc() == null ? null : index.parsedDoc().getMediaType());
        // The fields the mapper ignored for a malformed value: the row leaves them out, as the shard's document does.
        List<String> ignored = source == null ? List.of() : InfinoIgnored.of(index.parsedDoc());
        // The table's columns refuse here, before the write is applied and
        // acknowledged, a document the commit would refuse: one the mapper takes
        // but a column cannot hold (an unsigned_long past the largest signed
        // 64-bit integer, a fractional number for an integer field, an edge's
        // end that is no row id). A replay carries writes already acknowledged.
        // The table is declared from the current mapping first, as the commit
        // declares it: a field mapped since (dynamically, by this very document,
        // or by a put-mapping) has its column, so the check reads the document
        // as the commit will. A failure to declare or check is no verdict on the
        // document: this write alone fails, and the bridge's failures answer 503,
        // so it may be tried again. A document the columns refuse is checked
        // again with the values the mapper read from its date and integer
        // fields (a date in a format of the field's own, a fraction an integer
        // field coerces), which its row then holds. A document with an ignored
        // field that keeps some of its values (its own malformed one beside one
        // a copy_to added) is given them first, a replay too: its row keeps the
        // values the mapper read of that field, which the columns alone may
        // not read in the field's format (see InfinoMappedValues#ofIgnored).
        String mapped = null;
        if (source != null && !ignored.isEmpty()) {
            try {
                mapped = InfinoMappedValues.ofIgnored(index.parsedDoc(), config().getMapperService(), ignored);
            } catch (RuntimeException e) {
                // Values the mapper's document does not yield are no values: the row reads the source alone.
                mapped = null;
            }
        }
        if (source != null && !index.origin().isRecovery()) {
            String why;
            try {
                InfinoPlugin.tables().ensure(config().getIndexSettings().getIndexMetadata(), config().getShardId().id());
                why = InfinoNative.checkDocFits(table, InfinoMappedValues.framed(source, mapped), ignored);
                if (why != null && mapped != null) {
                    // Refused with them: the values never cost a document the columns take alone.
                    mapped = null;
                    why = InfinoNative.checkDocFits(table, source, ignored);
                } else if (why != null) {
                    try {
                        mapped = InfinoMappedValues.of(index.parsedDoc(), config().getMapperService());
                    } catch (RuntimeException e) {
                        // Values the mapper's document does not yield are no values: the bridge's refusal stands.
                        mapped = null;
                    }
                    if (mapped != null) {
                        why = InfinoNative.checkDocFits(table, InfinoMappedValues.framed(source, mapped), ignored);
                    }
                }
            } catch (InfinoNative.InfinoException e) {
                if (InfinoNative.accountFull(e.getMessage())) {
                    // The columns of a field mapped since were refused: the writes after this one wait out the pause too.
                    rateLimit.after(true, System.nanoTime());
                    noteAccountFull(e.getMessage());
                }
                return new IndexResult(
                    e.status() == RestStatus.INTERNAL_SERVER_ERROR ? new InfinoNative.InfinoException(e.getMessage(), RestStatus.SERVICE_UNAVAILABLE) : e,
                    index.version()
                );
            } catch (RuntimeException e) {
                return new IndexResult(e, index.version());
            }
            if (why != null) {
                return new IndexResult(InfinoWriter.refusedAtWrite(why), index.version());
            }
        }
        // Lucene keeps the document's identity only: the metadata fields the
        // engine and the fetch phase read, not the user fields or the source.
        for (Document d : index.docs()) {
            d.getFields().removeIf(f -> !f.name().startsWith("_") || SourceFieldMapper.NAME.equals(f.name()));
        }
        keepRecoverySource(index);
        if (!toTable) {
            return super.index(index);
        }
        String id = index.id();
        IndexResult result;
        boolean full = false;
        recordLock.readLock().lock();
        try {
            synchronized (idLock(id)) {
                result = super.index(index);
                if (result.getResultType() != Result.Type.SUCCESS || source == null) {
                    return result;
                }
                // Read before the batch lock: it reads the shard's leases, under their own lock.
                boolean lookUp = looksUpIds();
                synchronized (batchLock) {
                    boolean recovery = index.origin().isRecovery();
                    // A row a reader may not hold the id of yet carries the sequence number that
                    // created it; a replay restores rows the readers since recovery hold.
                    long stamp = UNSTAMPED;
                    if (!recovery) {
                        if (result.isCreated()) {
                            stamp = result.getSeqNo();
                            unrefreshed.put(id, stamp);
                            if (unrefreshed.size() > MAX_UNREFRESHED && unrefreshedRefreshQueued.compareAndSet(false, true)) {
                                config().getThreadPool().executor(ThreadPool.Names.REFRESH).execute(() -> {
                                    try {
                                        maybeRefresh(UNREFRESHED_REFRESH);
                                    } finally {
                                        unrefreshedRefreshQueued.set(false);
                                    }
                                });
                            }
                        } else {
                            stamp = unrefreshed.getOrDefault(id, UNSTAMPED);
                        }
                    }
                    // What the table holds for the id, when the batch has no write of it: a
                    // replay, or a write a rebuilt skeleton takes as new, may find a row there.
                    Base base = recovery || (lookUp && result.isCreated())
                        ? Base.UNKNOWN
                        : result.isCreated() ? Base.ABSENT : Base.PRESENT;
                    base = unpark(parked, superseded, batch, id, base);
                    batch.add(id, base, new Version(result.getSeqNo(), !recovery, source, index.routing(), stamp, ignored, mapped));
                    full = batchFull();
                }
            }
        } finally {
            recordLock.readLock().unlock();
        }
        if (index.origin().isRecovery()) {
            holdReplay();
        }
        if (full && fullBatchMayCommit()) {
            // The write is applied: a failure of this commit is not its own,
            // and thrown it would fail the whole bulk request, every item of
            // it answered with the failure though applied (see
            // refusalWhileBacklogged). The commit put its writes back; the
            // request's sync commits them again.
            try {
                commitBatch();
            } catch (RuntimeException e) {
                log.debug("[infino] a commit to {} at a full batch failed; the writes wait for the next one", table, e);
            }
        }
        return result;
    }

    /**
     * Keep the write's source in the skeleton as its recovery source, as the
     * mapper does when an index filters its stored source: what a copy
     * recovering from this one replays its operations from.
     */
    private static void keepRecoverySource(Index index) {
        if (index.source() == null || index.parsedDoc() == null) {
            return;
        }
        Document root = index.parsedDoc().rootDoc();
        if (root.getField(SourceFieldMapper.RECOVERY_SOURCE_NAME) != null) {
            return; // the mapper kept it already
        }
        BytesRef ref = index.source().toBytesRef();
        root.add(new StoredField(SourceFieldMapper.RECOVERY_SOURCE_NAME, ref.bytes, ref.offset, ref.length));
        root.add(new NumericDocValuesField(SourceFieldMapper.RECOVERY_SOURCE_NAME, 1));
    }

    @Override
    public DeleteResult delete(Delete delete) throws IOException {
        if (!writesTable(delete.origin())) {
            return super.delete(delete);
        }
        OpenSearchRejectedExecutionException refused = refusalWhileBacklogged(delete.origin());
        if (refused != null) {
            return new DeleteResult(refused, delete.version(), SequenceNumbers.UNASSIGNED_PRIMARY_TERM);
        }
        String id = delete.id();
        boolean recovery = delete.origin().isRecovery();
        DeleteResult result;
        recordLock.readLock().lock();
        try {
            synchronized (idLock(id)) {
                result = super.delete(delete);
                if (result.getResultType() != Result.Type.SUCCESS) {
                    return result;
                }
                if (result.isFound()) {
                    synchronized (batchLock) {
                        unrefreshed.remove(id);
                        Base base = unpark(parked, superseded, batch, id, recovery ? Base.UNKNOWN : Base.PRESENT);
                        batch.add(id, base, new Version(result.getSeqNo(), !recovery, null, null, UNSTAMPED, List.of()));
                    }
                } else if (!looksUpIds() || !deleteTableOnly(id, result.getSeqNo())) {
                    return result;
                } else {
                    result = new FoundInTable(result);
                }
            }
        } finally {
            recordLock.readLock().unlock();
        }
        if (recovery) {
            holdReplay(); // outside the locks: a held replay commits, which takes the record lock exclusively
        }
        return result;
    }

    /**
     * A delete the skeleton did not find and the table did, reported found:
     * at the translog location and with the time of the skeleton's delete, so
     * the request syncs the translog (and so commits the table) through it
     * before it is acknowledged, as for any other delete. A bulk requires a
     * location of every write it applied. The result's setters are
     * package-private in OpenSearch 2.19 and 3.0, hence the overrides.
     */
    private static final class FoundInTable extends DeleteResult {
        private final DeleteResult skeleton;

        FoundInTable(DeleteResult skeleton) {
            super(skeleton.getVersion(), skeleton.getTerm(), skeleton.getSeqNo(), true);
            this.skeleton = skeleton;
        }

        @Override
        public Translog.Location getTranslogLocation() {
            return skeleton.getTranslogLocation();
        }

        @Override
        public long getTook() {
            return skeleton.getTook();
        }
    }

    /**
     * A delete, by operation {@code seq}, the skeleton of a rebuilt index did
     * not find: the table may hold the row from before the rebuild. When it
     * does, the row is deleted and the delete reports it found, as it would
     * have before the rebuild.
     */
    private boolean deleteTableOnly(String id, long seq) {
        holdLatestWhileLookingUp(false);
        if (InfinoNative.existingOsidsLatest(table, List.of(id)).isEmpty()) {
            return false;
        }
        synchronized (batchLock) {
            unpark(parked, superseded, batch, id, Base.PRESENT); // the table holds a row for it, whatever was set aside
            batch.add(id, Base.PRESENT, new Version(seq, true, null, null, UNSTAMPED, List.of()));
        }
        return true;
    }

    /**
     * Commit every write applied so far before the shard syncs its translog
     * for a write, waiting for the copies to hold them, so a write is in the
     * table before it is acknowledged (see the class comment). A failure
     * fails the sync, and so the write; a wait that runs out, or a commit
     * that leaves writes the table did not take, acknowledges the write all
     * the same, as its copies hold it, and leaves it to a later commit or to
     * the primary that takes over. A hosted service that could not be
     * reached or did not answer is such a commit, not a failure (see
     * {@link #write}): failing the sync with 503 would have a client retry a
     * write the next commit takes anyway, and an auto-id write retried is
     * stored twice.
     */
    protected void commitBeforeSync() {
        if (commitLock == null) {
            return; // a sync from within the base engine's constructor: nothing is pending yet
        }
        long through = getProcessedLocalCheckpoint();
        if (!commitThrough(through)) {
            log.debug("[infino] {} holds operations through {} that {} does not yet at a write's sync", shardId, through, table);
        }
    }

    /**
     * Commit every write before the shard is handed to another node, waiting
     * for the copies to hold them: no write runs while the shard drains its
     * syncs for the hand-off, and the new primary writes the table after it.
     */
    protected void commitBeforeHandoff() {
        if (commitLock == null) {
            return;
        }
        long through = getProcessedLocalCheckpoint();
        if (!commitThrough(through)) {
            log.warn("[infino] {} handed off with writes through {} that are not in {}; the new primary writes them", shardId, through, table);
        }
    }

    /**
     * The sequence number through which the shard's copies hold every
     * operation, which is how far the table may take writes: the shard's
     * global checkpoint, with this copy's own share of it brought up to what
     * it has synced, since OpenSearch records that share only after a write's
     * sync and refresh, which may be the ones asking. A primary that handed
     * its shard off commits nothing more; the new primary writes the table.
     */
    private long copiesHold() {
        LongSupplier checkpoint = config().getGlobalCheckpointSupplier();
        if (!(checkpoint instanceof ReplicationTracker tracker)) {
            if (untrackedLogged.compareAndSet(false, true)) {
                log.warn("[infino] the copies of {} cannot be read; commits to {} take what this copy has synced", shardId, table);
            }
            return getPersistedLocalCheckpoint();
        }
        if (handedOff(tracker)) {
            return NOTHING;
        }
        Copy copy = COPIES.get(shardId);
        long synced = getPersistedLocalCheckpoint();
        if (tracker.isPrimaryMode() && copy != null && copy.allocationId() != null && tracker.getGlobalCheckpoint() < synced) {
            try {
                tracker.updateLocalCheckpoint(copy.allocationId(), synced);
            } catch (AssertionError e) {
                // A hand-off in progress refuses the update where assertions run; it
                // waits for no write, so the checkpoint as recorded serves.
                log.debug("[infino] the checkpoint of {} was not brought up to {}", shardId, synced, e);
            }
        }
        return tracker.getGlobalCheckpoint();
    }

    /**
     * Commit the writes the copies hold to the table; batches reach it in the
     * order they were taken. The translog is synced first (see the class
     * comment). A failure keeps the writes for the next commit and is thrown;
     * false when the table took the commit but not every write of it, which
     * waits for the next commit (see {@link #notTaken}), or when a pause
     * holds commits back (the hosted service's rate, {@link #rateLimit}, or
     * the memory budget, {@link #budgetPause}): then no call is made, and the
     * writes wait, but at a close, which tries once.
     */
    private boolean commitBatch() {
        return commitBatch(false);
    }

    /**
     * {@link #commitBatch()}, past the memory budget's pause when
     * {@code pastPause}: a refresh asked for ({@link #refresh}) tries once,
     * so a search after it finds the writes when the table takes them. The
     * engine refuses such a try before it builds anything. The hosted
     * service's rate pause holds even then: a client that refreshes each
     * write would otherwise call at its own rate.
     */
    private boolean commitBatch(boolean pastPause) {
        synchronized (commitLock) {
            if (movedHere && !filled && !fillingAfterHandOff && takesPrimaryWrites() && (closing || !fillAfterHandOff())) {
                // Handing the shard off, or closing, before it ever took the table over: the next primary writes these.
                return false;
            }
            synchronized (batchLock) {
                if (batch.isEmpty()) {
                    return true;
                }
            }
            if (!mayCommit()) {
                return false;
            }
            long now = System.nanoTime();
            if (!closing && (rateLimit.waits(now) || (!pastPause && budgetPause.waits(now)))) {
                return false;
            }
            try {
                translogManager().syncTranslog();
            } catch (IOException e) {
                throw new UncheckedIOException("[infino] syncing the translog of " + shardId + " before a commit to " + table + " failed", e);
            }
            long through = copiesHold();
            // One batch's worth at a time: however many writes wait (a replay
            // whose commits failed for a while holds many), one commit
            // carries no more, so neither its request nor the report of its
            // failure grows with them.
            while (true) {
                if (!commitOneBatch(through)) {
                    return false;
                }
                synchronized (batchLock) {
                    if (!batch.anyTakenBy(through)) {
                        return true;
                    }
                }
            }
        }
    }

    /**
     * Commit one batch's worth ({@link #MAX_BATCH_DOCS} ids,
     * {@link #MAX_BATCH_BYTES} source bytes) of the writes through
     * {@code through}, under {@link #commitLock}; true when the table took
     * every one of them, or there were none.
     */
    private boolean commitOneBatch(long through) {
        {
            Batch b;
            recordLock.writeLock().lock();
            try {
                synchronized (batchLock) {
                    if (batch.allTakenBy(through) && batch.size() <= MAX_BATCH_DOCS && batch.bytes <= MAX_BATCH_BYTES) {
                        b = batch;
                        batch = new Batch();
                    } else if (batch.anyTakenBy(through)) {
                        b = batch.take(through, MAX_BATCH_DOCS, MAX_BATCH_BYTES);
                    } else {
                        return true;
                    }
                    committing = b;
                }
            } finally {
                recordLock.writeLock().unlock();
            }
            Batch retry = null;
            String unavailable = null;
            Set<String> neverFit = Set.of();
            int setAside = 0;
            long covered;
            try {
                Written w = commit(b);
                retry = w.retry();
                unavailable = w.unavailable();
                neverFit = w.neverFit();
            } catch (RuntimeException e) {
                stalls.noteStall(unanswered(e), "the commit failed: " + e.getMessage());
                if (fenced(e)) {
                    // A later primary took the table over: this copy was replaced
                    // (it was paused, or cut off) and must not write the table again.
                    // Its writes stay in its translog; the new primary holds those it
                    // acknowledged and writes them itself.
                    failEngine("another copy of " + shardId + " took over the writes of " + table, e);
                }
                throw e;
            } finally {
                synchronized (batchLock) {
                    committing = null;
                    if (retry == null) {
                        batch.putBack(b);
                    } else {
                        setAside = park(retry, neverFit, batch, parked, superseded);
                        landed(b, retry, neverFit, superseded);
                        if (!retry.isEmpty()) {
                            batch.putBack(retry, false); // each write to retry carries its base (see write)
                        }
                    }
                }
            }
            noteCommit(stalls, b, retry, unavailable, setAside);
            covered = historyThrough(through, retry);
            holdHistoryThrough(covered);
            warnParked(System.nanoTime());
            return retry.isEmpty();
        }
    }

    /**
     * The operation the shard's history is kept through after a commit
     * through {@code through} that put {@code retry} back ({@link #covered}):
     * below the open batch's writes, the ones put back, the documents set
     * aside and the ones replaced but not yet landed.
     */
    long historyThrough(long through, Batch retry) {
        synchronized (batchLock) {
            return covered(through, batch, retry, parked, superseded);
        }
    }

    /** Whether a document was turned away for the hosted service's request rate, or a full account, which backs the next commits off ({@link RateLimit}). */
    static boolean forTheRate(InfinoNative.PreparedFailure f) {
        return f.overBudget() == false && f.status() == RestStatus.TOO_MANY_REQUESTS;
    }

    /**
     * Whether the node's memory budget had no room for a document beside
     * what else the engine held, which pauses the next commits when the
     * commit took none of its writes ({@link #pausesForRoom}); not one that
     * can never fit, which no pause lets in.
     */
    static boolean forRoom(InfinoNative.PreparedFailure f) {
        return f.overBudget() && f.neverFits() == false;
    }

    /**
     * Whether a commit of {@code sent} pauses the next ones for room: only
     * when the budget had no room and it took none of its writes, which is
     * then a stall a replay is held for ({@link Stalls#hold}) once enough
     * come in a row. One that took some goes on committing. A replay is not
     * held during the first pause, since a paused commit makes no call and
     * notes no stall, as with the hosted service's rate pause.
     */
    static boolean pausesForRoom(Batch sent, Written w) {
        return w.noRoom() && tookNone(sent, w.retry());
    }

    /**
     * Note what a commit of {@code sent} did in {@code stalls}: a stall when
     * it took none of the writes it did not set aside ({@code setAside} ids,
     * see {@link #park}) and put some back ({@code retry}), one that passes
     * when it was turned away for now or not answered ({@code unavailable},
     * the reason {@link #write} gives, else null), and progress otherwise. A
     * document set aside is no stall: no later commit tries it, so it holds
     * neither the shard's other writes nor a replay back.
     */
    static void noteCommit(Stalls stalls, Batch sent, Batch retry, String unavailable, int setAside) {
        if (retry.isEmpty() || retry.entries.size() + setAside < sent.entries.size()) {
            stalls.noteProgress();
        } else if (unavailable != null) {
            stalls.noteStall(true, "it was turned away for now or not answered: " + unavailable);
        } else {
            stalls.noteStall(false, "the table took none of the " + sent.entries.size() + " ids it was sent");
        }
    }

    /**
     * Set aside in {@code parked} the documents of {@code retry} that alone
     * need more than the node's memory budget allows ({@code neverFit}, by
     * id), so later commits do not try them: none passes until the budget is
     * raised, which takes the node's restart, and the engine's opening then
     * writes the shard's history, them included, into the table again. A
     * document whose id has a newer write in the {@code open} batch goes to
     * {@code superseded} instead, and that write takes the base it carried,
     * what the table holds for the id. How many left {@code retry}.
     */
    static int park(Batch retry, Set<String> neverFit, Batch open, Batch parked, Batch superseded) {
        int setAside = 0;
        for (String id : neverFit) {
            Entry e = retry.entries.remove(id);
            if (e == null) {
                continue;
            }
            setAside++;
            Entry newer = open.entries.get(id);
            if (newer != null) {
                newer.base = e.base;
                superseded.entries.putIfAbsent(id, e);
                continue;
            }
            parked.entries.put(id, e);
        }
        retry.recount();
        parked.recount();
        superseded.recount();
        return setAside;
    }

    /**
     * Drop from {@code superseded} each id a commit of {@code sent} wrote:
     * one it did not put back ({@code retry}) nor set aside
     * ({@code neverFit}). A commit carries only writes the shard's copies
     * hold, so the newer write stands wherever the shard goes, and the
     * history below it need not be kept for the one it replaced.
     */
    static void landed(Batch sent, Batch retry, Set<String> neverFit, Batch superseded) {
        if (superseded.isEmpty()) {
            return;
        }
        for (String id : sent.entries.keySet()) {
            if (!retry.entries.containsKey(id) && !neverFit.contains(id)) {
                superseded.entries.remove(id);
            }
        }
        superseded.recount();
    }

    /**
     * Move from {@code parked} to {@code superseded} a document of {@code id}
     * set aside for the memory budget ({@link #park}), which a newer write of
     * the id replaces, and the base that write is recorded with: what the
     * table holds for the id, as the one set aside carried it, when the
     * {@code open} batch has no write of the id; {@code base} otherwise. The
     * one replaced keeps the shard's history from it until a commit of the
     * id lands ({@link #landed}).
     */
    static Base unpark(Batch parked, Batch superseded, Batch open, String id, Base base) {
        Entry e = parked.entries.remove(id);
        if (e == null) {
            return base;
        }
        superseded.entries.putIfAbsent(id, e);
        parked.recount();
        superseded.recount();
        return open.entries.containsKey(id) ? base : e.base;
    }

    /**
     * The newest operation through which the table holds every write after
     * a commit through {@code through}: below the lowest write still waiting
     * in the {@code open} batch for a commit through it, put back to
     * {@code retry}, set aside for the memory budget ({@code parked}), or set
     * aside and replaced by a write not yet committed ({@code superseded}),
     * whose history the shard keeps until it lands.
     */
    static long covered(long through, Batch open, Batch retry, Batch parked, Batch superseded) {
        long covered = through;
        if (open.anyTakenBy(through)) {
            covered = Math.min(covered, open.lowestSeq() - 1);
        }
        if (!retry.isEmpty()) {
            covered = Math.min(covered, retry.lowestSeq() - 1);
        }
        if (!parked.isEmpty()) {
            covered = Math.min(covered, parked.lowestSeq() - 1);
        }
        if (!superseded.isEmpty()) {
            covered = Math.min(covered, superseded.lowestSeq() - 1);
        }
        return covered;
    }

    /**
     * The operation the shard keeps its history from for the documents set
     * aside, the ones replaced but not yet landed included, as
     * {@link #covered} keeps it; {@code parked} holds at least one.
     */
    static long keptFrom(Batch parked, Batch superseded) {
        return superseded.isEmpty() ? parked.lowestSeq() : Math.min(parked.lowestSeq(), superseded.lowestSeq());
    }

    /** How many operations through {@code checkpoint} the history kept from operation {@code from} holds. */
    static long heldSince(long checkpoint, long from) {
        return Math.max(0, checkpoint - from + 1);
    }

    /**
     * Warn, at most every {@link #PARKED_WARN_EVERY_NANOS} and only as a
     * commit ends, that this shard holds documents set aside for the memory
     * budget ({@link #park}), with the operation its history is kept from
     * for them and how many operations it holds since: every primary move,
     * promotion or restart of the primary writes them all to the table again.
     */
    private void warnParked(long now) {
        int count;
        long bytes;
        long oldest;
        synchronized (batchLock) {
            if (parked.isEmpty() || (parkedWarned && now - parkedWarnedAt < PARKED_WARN_EVERY_NANOS)) {
                return;
            }
            parkedWarned = true;
            parkedWarnedAt = now;
            count = parked.entries.size();
            bytes = parked.bytes + superseded.bytes;
            oldest = keptFrom(parked, superseded);
        }
        long since = heldSince(getProcessedLocalCheckpoint(), oldest);
        log.warn(
            "[infino] {} holds {} documents ({} chars of source) OpenSearch acknowledged that alone need more than [{}] allows; they are not written to {} until the shard opens on a node with a larger setting. The shard keeps its history from operation {} for them, {} operations so far, and every primary move, promotion or restart of the primary writes those operations to the table again until [{}] is raised on the nodes that hold the shard's copies and they restart",
            shardId,
            count,
            bytes,
            InfinoPlugin.MEMORY_BUDGET_KEY,
            table,
            oldest,
            since,
            InfinoPlugin.MEMORY_BUDGET_KEY
        );
    }

    /**
     * The status a document an append did not take was turned away with,
     * when it tells the client to send it again: 429 when the hosted service
     * turned it away for the account's request rate or because the account is
     * full, or the engine had no
     * room for it in the node's memory budget, 503 when the service or a
     * gateway could not serve it (502, 503, 504). Null for a refusal of the
     * document itself. The bridge marks a budget refusal
     * ({@link InfinoNative.PreparedFailure#overBudget}) and names a full
     * account ({@link InfinoNative.PreparedFailure#accountFull}); the service's
     * statuses are read off the reason.
     */
    static RestStatus retryStatus(InfinoNative.PreparedFailure f) {
        if (f.permanent()) {
            return null;
        }
        if (f.overBudget() || f.accountFull()) {
            return RestStatus.TOO_MANY_REQUESTS;
        }
        if (f.reason() == null) {
            return null;
        }
        int at = f.reason().indexOf(SERVICE_STATUS_MARKER);
        if (at < 0 || f.reason().length() < at + SERVICE_STATUS_MARKER.length() + 3) {
            return null;
        }
        String code = f.reason().substring(at + SERVICE_STATUS_MARKER.length(), at + SERVICE_STATUS_MARKER.length() + 3);
        return switch (code) {
            case "429" -> RestStatus.TOO_MANY_REQUESTS;
            case "502", "503", "504" -> RestStatus.SERVICE_UNAVAILABLE;
            default -> null;
        };
    }

    /**
     * Whether a commit of {@code sent} took none of its writes, given the
     * writes it put back ({@code retry}). Counted by id: the table takes or
     * refuses an id's newest write, and one write is put back for each id it
     * did not take however many writes of the id the batch held. A commit
     * whose deletes landed took something, since a deleted id is not put
     * back.
     */
    static boolean tookNone(Batch sent, Batch retry) {
        return !retry.isEmpty() && retry.entries.size() >= sent.entries.size();
    }

    /**
     * Whether a commit's failure is the hosted service not answering: the
     * bridge marks it {@link InfinoNative.InfinoException#unavailable}, for
     * a refused or broken connection, a request past its deadline, or a 502,
     * 503 or 504, whatever status it carries; or the service turned the
     * call away for the account's request rate (429). Both pass on their own,
     * so a replay waits them out rather than stopping (see {@link Stalls#hold}).
     */
    static boolean unanswered(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            // The same test InfinoException.retryStatus() makes in #301: the mark, or a 429.
            if (t instanceof InfinoNative.InfinoException ie && (ie.unavailable() || ie.status() == RestStatus.TOO_MANY_REQUESTS)) {
                return true;
            }
        }
        return false;
    }

    /** How long a full batch waits to commit after {@code stalls} commits in a row took nothing. */
    static long stallBackoffNanos(int stalls) {
        long wait = STALL_BACKOFF_MIN_NANOS << Math.min(Math.max(stalls, 1) - 1, 5);
        return Math.min(wait, STALL_BACKOFF_MAX_NANOS);
    }

    /**
     * Whether {@code waiting} writes of {@code bytes} source bytes are past
     * the bound a client's write is refused at: {@link #MAX_PENDING_BATCHES}
     * batches' worth.
     */
    static boolean pastBound(long waiting, long bytes) {
        return waiting >= maxPendingWrites || bytes >= MAX_PENDING_BATCHES * MAX_BATCH_BYTES;
    }

    /** For tests: commit a batch once it holds {@code docs} writes ({@link #batchFull}); a negative value restores the default. */
    static void fullBatchDocs(int docs) {
        fullBatchDocs = docs < 0 ? MAX_BATCH_DOCS : docs;
    }

    /** For tests: refuse a write once {@code writes} wait for a commit ({@link #pastBound}); a negative value restores the default. */
    static void maxPendingWrites(long writes) {
        maxPendingWrites = writes < 0 ? (long) MAX_PENDING_BATCHES * MAX_BATCH_DOCS : writes;
    }

    /**
     * Whether a commit a full batch asks for may run now (see
     * {@link Stalls#fullBatchMayCommit}).
     */
    private boolean fullBatchMayCommit() {
        return stalls.count() == 0 || stalls.fullBatchMayCommit(backlog() != null);
    }

    /**
     * Hold this engine's translog or peer recovery while its commits stall
     * past the bound ({@link Stalls#hold}). The fill of a copy becoming
     * primary is not held here: it waits on its own, for
     * {@link #FILL_WAIT_MAX_NANOS} at most (see {@link #fillTable}).
     */
    private void holdReplay() {
        assert !Thread.holdsLock(commitLock) : "a held replay commits, which needs the commit lock free";
        stalls.hold(replay);
    }

    /** The table's lease on this shard's history as this copy was last given it, or null when it has none. */
    private RetentionLease tableLease() {
        if (!(config().getGlobalCheckpointSupplier() instanceof ReplicationTracker tracker)) {
            return null;
        }
        return tracker.getRetentionLeases().get(TABLE_LEASE);
    }

    /**
     * Hold the shard's history from the first operation the table may not
     * hold, {@code covered + 1}: a retention lease ({@link #TABLE_LEASE}) the
     * primary keeps and its copies are given, as they are given every lease.
     * The history a copy keeps is what a new primary writes into the table
     * from ({@link #fillTable}), so it is never trimmed past what the table
     * holds, however long commits fail. Only the primary moves the lease,
     * and only forward.
     */
    private void holdHistoryThrough(long covered) {
        if (covered == NOTHING || !(config().getGlobalCheckpointSupplier() instanceof ReplicationTracker tracker)) {
            return;
        }
        long retaining = covered + 1;
        // A Lucene commit in progress records its history from the leases it persisted; the next commit moves this one.
        if (leaseLock.isWriteLockedByCurrentThread() || !leaseLock.readLock().tryLock()) {
            return;
        }
        try {
            if (!tracker.isPrimaryMode()) {
                return;
            }
            RetentionLease held = tracker.getRetentionLeases().get(TABLE_LEASE);
            if (held == null) {
                tracker.addRetentionLease(
                    TABLE_LEASE,
                    retaining,
                    TABLE_LEASE_SOURCE,
                    ActionListener.wrap(r -> {}, e -> log.debug("[infino] the copies of {} were not given its table's lease yet", shardId, e))
                );
            } else if (held.retainingSequenceNumber() < retaining) {
                tracker.renewRetentionLease(TABLE_LEASE, retaining, TABLE_LEASE_SOURCE);
            }
        } catch (RuntimeException | AssertionError e) {
            // A hand-off in progress refuses lease changes; the new primary holds its own.
            log.debug("[infino] the lease on the history of {} was not moved to {}", shardId, retaining, e);
        } finally {
            leaseLock.readLock().unlock();
        }
    }

    /** Renew the table's lease where it is after a quarter of the lease period, read again each time. */
    private void scheduleLeaseRefresh() {
        if (leaseRefreshStopped) {
            return;
        }
        long delay = Math.max(LEASE_REFRESH_MIN_MILLIS, config().getIndexSettings().getRetentionLeaseMillis() / 4);
        try {
            Scheduler.ScheduledCancellable next = config().getThreadPool()
                .schedule(this::refreshTableLease, TimeValue.timeValueMillis(delay), ThreadPool.Names.GENERIC);
            leaseRefresh = next;
            if (leaseRefreshStopped) {
                next.cancel(); // close() ran between the check above and this schedule, and cancelled the one before
            }
        } catch (OpenSearchRejectedExecutionException e) {
            log.debug("[infino] the renewal of the table lease of {} was not scheduled", shardId, e);
        }
    }

    /**
     * Renew the table's lease where it is: OpenSearch expires a lease not
     * renewed within {@code index.soft_deletes.retention_lease.period}, and
     * {@link #holdHistoryThrough} renews only when it moves, so an idle
     * shard, or one whose commits fail, would lose the history it holds.
     * The rebuild's and the left-out leases ({@link #REBUILD_LEASE},
     * {@link #LEFT_OUT_LEASE}) are renewed with it.
     */
    private void refreshTableLease() {
        try {
            if (config().getGlobalCheckpointSupplier() instanceof ReplicationTracker tracker && leaseLock.readLock().tryLock()) {
                try {
                    RetentionLease held = tracker.isPrimaryMode() ? tracker.getRetentionLeases().get(TABLE_LEASE) : null;
                    if (held != null) {
                        tracker.renewRetentionLease(TABLE_LEASE, held.retainingSequenceNumber(), TABLE_LEASE_SOURCE);
                    }
                    // A rebuild held for longer than the lease period keeps its lease, and
                    // a shard whose rebuild left rows out keeps looking ids up.
                    if (tracker.isPrimaryMode() && tracker.getRetentionLeases().contains(REBUILD_LEASE)) {
                        tracker.renewRetentionLease(REBUILD_LEASE, REBUILD_LEASE_RETAINING, REBUILD_LEASE_SOURCE);
                    }
                    if (tracker.isPrimaryMode() && tracker.getRetentionLeases().contains(LEFT_OUT_LEASE)) {
                        tracker.renewRetentionLease(LEFT_OUT_LEASE, REBUILD_LEASE_RETAINING, LEFT_OUT_LEASE_SOURCE);
                    }
                } finally {
                    leaseLock.readLock().unlock();
                }
            }
        } catch (RuntimeException | AssertionError e) {
            // A commit moved the lease meanwhile, or a hand-off refuses lease changes.
            log.debug("[infino] the table lease of {} was not renewed", shardId, e);
        } finally {
            scheduleLeaseRefresh();
        }
    }

    /**
     * Persist the leases before the commit records the history it keeps from
     * them, and let none move until it has: a renewal changes only the leases
     * in memory, so otherwise a restart can load the table's lease behind
     * that history and {@link #fillTable} refuses the shard (#137).
     */
    @Override
    protected void commitIndexWriter(DocumentIndexWriter writer, String translogUUID) throws IOException {
        if (leaseLock == null) {
            super.commitIndexWriter(writer, translogUUID); // a commit from within the base engine's constructor
            return;
        }
        leaseLock.writeLock().lock();
        try {
            if (config().getGlobalCheckpointSupplier() instanceof ReplicationTracker tracker) {
                tracker.persistRetentionLeases(config().getStore().shardPath().getShardStatePath());
            }
            super.commitIndexWriter(writer, translogUUID);
        } finally {
            leaseLock.writeLock().unlock();
        }
    }

    /**
     * Commit the writes through operation {@code through}, waiting up to
     * {@link #COPIES_WAIT_NANOS} for the copies to hold them; true when the
     * table took every one, false when the wait ran out first or a commit
     * left writes the table did not take for the next one: committing again
     * at once meets the same table, and the writes put back would otherwise
     * hold every sync and refresh for the whole wait.
     */
    private boolean commitThrough(long through) {
        return commitThrough(through, false);
    }

    /** {@link #commitThrough(long)}, its first commit past the memory budget's pause when {@code pastPause} ({@link #commitBatch(boolean)}). */
    private boolean commitThrough(long through, boolean pastPause) {
        long deadline = System.nanoTime() + COPIES_WAIT_NANOS;
        long pause = COPIES_POLL_MIN_NANOS;
        boolean first = pastPause;
        while (waiting(through)) {
            boolean took = commitBatch(first);
            first = false;
            if (!took) {
                return false;
            }
            if (!waiting(through)) {
                return true;
            }
            if (System.nanoTime() - deadline >= 0) {
                return false;
            }
            LockSupport.parkNanos(pause);
            pause = Math.min(pause * 2, COPIES_POLL_MAX_NANOS);
        }
        return true;
    }

    /**
     * Whether a write through operation {@code through} still waits for the
     * table: in the open batch, or in the one committing. Every operation
     * applied by then is recorded first (see {@link #recordLock}).
     */
    private boolean waiting(long through) {
        recordLock.writeLock().lock();
        try {
            synchronized (batchLock) {
                for (Batch b : new Batch[] { batch, committing }) {
                    if (b != null && (b.ungated > 0 || b.lowestGated <= through)) {
                        return true;
                    }
                }
                return false;
            }
        } finally {
            recordLock.writeLock().unlock();
        }
    }

    /**
     * Commit {@code b}'s writes to the table; the writes the table did not
     * take and may take on a later try, to be retried (see
     * {@link #notTaken} and {@link #write}), with why the hosted service did
     * not answer when it did not. A failure that takes nothing is thrown.
     */
    private Written commit(Batch b) {
        long start = System.nanoTime();
        Written w;
        try {
            w = write(
                table,
                generation,
                b,
                this::holdLatestWhileLookingUp,
                () -> InfinoPlugin.tables().ensure(config().getIndexSettings().getIndexMetadata(), config().getShardId().id()),
                this::withMapped
            );
        } catch (RuntimeException e) {
            accountFull = null; // refused for something else: a new write meets that as its own commit does
            throw e;
        }
        long now = System.nanoTime();
        rateLimit.after(w.rateLimited(), now);
        if (w.accountFull() != null) {
            noteAccountFull(w.accountFull());
        } else {
            accountFull = null;
        }
        budgetPause.after(pausesForRoom(b, w), now);
        if (!w.touched().isEmpty() && w.retry() != b && InfinoReadWindow.active()) {
            // Kept before the batch stops being the one committing, so a read never
            // misses its writes. A batch returned whole goes back to wait, as it is.
            keepForReadWindow(b, InfinoReadWindow.window());
        }
        InfinoNative.forgetSources(table, w.touched());
        if (!w.touched().isEmpty()) {
            commitsMade.incrementAndGet();
        }
        if (!w.touched().isEmpty() && readsLatest) {
            // This node's connection has read the table at its own commit, the latest.
            readsLatest = false;
            holdLatestWhileLookingUp(false);
        }
        log.debug("[infino] engine committed {} writes and {} deletes to {} in {} ms", w.writes(), w.deletes(), table, (System.nanoTime() - start) / 1_000_000L);
        return w;
    }

    /** Refuse new writes, for {@code reason}, until a retry finds the hosted account takes rows again ({@link #accountFull}). */
    private void noteAccountFull(String reason) {
        if (accountFull == null) {
            log.warn("[infino] table {} takes no new writes until the hosted account has space: {}", table, reason);
        }
        accountFull = reason;
        retryAfterPause();
    }

    /**
     * Commit once {@link #rateLimit}'s pause ends, and go on trying until the
     * table has taken every write that waits. Nothing else may ask: a shard
     * that is not searched stops refreshing, and while the account is full it
     * takes no new write whose sync would commit. A try that something else
     * held back is made again after the longest pause.
     */
    private void retryAfterPause() {
        if (closeStarted || !retryQueued.compareAndSet(false, true)) {
            return;
        }
        long left = rateLimit.remaining(System.nanoTime());
        long delay = TimeUnit.NANOSECONDS.toMillis(left == 0 ? RATE_LIMIT_PAUSE_MAX_NANOS : left) + 1;
        try {
            config().getThreadPool().schedule(this::retryNow, TimeValue.timeValueMillis(delay), ThreadPool.Names.GENERIC);
        } catch (OpenSearchRejectedExecutionException e) {
            retryQueued.set(false); // the node is closing
            log.debug("[infino] a commit to {} after a pause was not scheduled", table, e);
        }
    }

    /** The commit {@link #retryAfterPause} schedules. */
    private void retryNow() {
        retryQueued.set(false);
        if (closeStarted || isClosed.get() || failedEngine.get() != null) {
            return;
        }
        try {
            // The refusal is cleared under the lock commits run in, so it is never a later commit's.
            synchronized (commitLock) {
                if (commitBatch()) {
                    accountFull = null; // nothing waits: the next write finds out whether there is space
                    return;
                }
            }
        } catch (RuntimeException e) {
            log.debug("[infino] a commit to {} after a pause failed", table, e);
        }
        retryAfterPause();
    }

    /**
     * Keep committed batch {@code b} in memory for the read {@code window}
     * ({@link #recent}), and have it dropped once the window has passed.
     * When the batches kept would then hold more than
     * {@link #MAX_RECENT_BYTES}, {@code b} is not kept: the commit waits out
     * the window instead, with {@code b} still the batch committing, which
     * reads see, so a burst of large commits slows to one window each rather
     * than holding their sources on the heap.
     */
    private void keepForReadWindow(Batch b, long window) {
        if (recent.addNow(b, window, maxRecentBytes)) {
            dropRecentAfter(window);
            return;
        }
        log.debug("[infino] a commit of {} bytes to {} waits out the read window rather than staying in memory", b.bytes, table);
        long until = System.nanoTime() + window;
        long left;
        while ((left = until - System.nanoTime()) > 0) {
            LockSupport.parkNanos(left);
        }
    }

    /** Drop {@link #recent}'s expired batches after {@code delayNanos}, unless a drop is scheduled already. */
    private void dropRecentAfter(long delayNanos) {
        if (recentDropQueued.compareAndSet(false, true) == false) {
            return;
        }
        try {
            config().getThreadPool()
                .schedule(this::dropRecent, TimeValue.timeValueMillis(TimeUnit.NANOSECONDS.toMillis(delayNanos) + 1), ThreadPool.Names.GENERIC);
        } catch (OpenSearchRejectedExecutionException e) {
            recentDropQueued.set(false); // the node is closing; close() clears the batches
            log.debug("[infino] dropping the read window's batches of {} was not scheduled", shardId, e);
        }
    }

    /**
     * Drop {@link #recent}'s batches whose read window has passed, and
     * schedule the next drop while any is left: a shard that is only
     * searched after a load would otherwise keep its last window's batches
     * until its next commit or read by id.
     */
    private void dropRecent() {
        recentDropQueued.set(false);
        long next = recent.dropExpired(System.nanoTime(), InfinoReadWindow.window());
        if (next > 0 && leaseRefreshStopped == false) {
            dropRecentAfter(next);
        }
    }

    /** For tests: the source bytes of the batches kept for the read window ({@link #recent}). */
    long keptForReadWindow() {
        return recent.weight();
    }

    /** For tests: keep at most {@code bytes} of source for the read window; a negative value restores the default. */
    static void maxRecentBytes(long bytes) {
        maxRecentBytes = bytes < 0 ? MAX_RECENT_BYTES : bytes;
    }

    /**
     * What {@link #write} did: the writes to retry, the ids it wrote or
     * deleted, how many of each, whether the hosted service turned any call
     * away for the account's request rate or because the account is full
     * (then with the refusal, null otherwise), and whether the node's memory
     * budget had no room for any; when the commit was turned away for now
     * or not answered, why (null otherwise); and the ids of the documents
     * put back that alone need more than the budget allows.
     */
    record Written(Batch retry, Set<String> touched, int writes, int deletes, boolean rateLimited, String accountFull, boolean noRoom, String unavailable, Set<String> neverFit) {}

    /**
     * Write {@code b} to {@code table}: its deletes, then its rows in one
     * append. {@code holdLatest} is told, before the rows are looked up,
     * whether any is; {@code declare} runs before the rows are prepared, so
     * a field mapped since the table was declared gets its index.
     * {@code withMapped} gives a write the values OpenSearch's mapper reads
     * from its source, or null when there are none (see {@link #notTaken}).
     *
     * <p>When the hosted service could not be reached or did not answer the
     * lookup, the delete, the prepare or the append (the bridge marks the
     * error {@link InfinoNative.InfinoException#unavailable}, whether its
     * status is 502, 503 or 504), or turned one away for the account's
     * request rate or because the account is full (429), the whole batch is returned to retry rather than
     * the failure thrown ({@link InfinoNative.InfinoException#retryStatus}):
     * the write's sync is acknowledged and the next commit writes the batch,
     * looking each row up first since the service may have committed the
     * append and only its answer was lost, so a retried row replaces the one
     * already there rather than being added again; turned away for the
     * rate, the batch wrote nothing, so each write keeps the base it had, or
     * the one the lookup found when it ran. An append the service ended
     * partway reports the documents it did not write one by one instead, as
     * not taken ({@link #notTaken}), and only those are retried. Every write to retry carries the base the next
     * commit starts from.
     */
    static Written write(
        String table,
        long generation,
        Batch b,
        Consumer<Boolean> holdLatest,
        Runnable declare,
        BiFunction<String, Version, Version> withMapped
    ) {
        List<String> ids = new ArrayList<>();
        List<Version> written = new ArrayList<>();
        List<String> sources = new ArrayList<>();
        List<String> routings = new ArrayList<>();
        List<List<String>> ignored = new ArrayList<>();
        List<Long> stamps = new ArrayList<>();
        List<Long> ops = new ArrayList<>();
        Set<String> replaced = new HashSet<>();
        Set<String> lookedUp = new HashSet<>();
        Set<String> deleted = new LinkedHashSet<>();
        for (Map.Entry<String, Entry> me : b.entries.entrySet()) {
            String id = me.getKey();
            Entry e = me.getValue();
            Version last = e.latest();
            if (last.source() == null) {
                if (e.base != Base.ABSENT) {
                    deleted.add(id); // the table may hold a row for it
                }
                continue;
            }
            ids.add(id);
            written.add(last);
            sources.add(last.forTable());
            routings.add(last.routing());
            ignored.add(last.ignored());
            stamps.add(last.stamp());
            ops.add(last.seq());
            if (e.base == Base.PRESENT) {
                replaced.add(id);
            } else if (e.base == Base.UNKNOWN) {
                lookedUp.add(id);
            }
        }
        Batch retry = new Batch();
        boolean rateLimited = false;
        String accountFull = null;
        boolean noRoom = false;
        Set<String> neverFit = new HashSet<>();
        // Whether the lookup answered: then `replaced` says which looked-up ids hold a row.
        boolean lookedUpAnswered = lookedUp.isEmpty();
        String unavailable = null;
        try {
            if (!ids.isEmpty() && InfinoNative.absent(table)) {
                // Nothing says a table that did not exist when it was last asked for still does not:
                // declared now, so the lookup below reads the table itself.
                declare.run();
            }
            // An id this node has no record of may be a row another node wrote:
            // a replayed operation, after a takeover, of a write that node
            // committed. The table's latest commit says, so the write replaces
            // the row rather than appending it again.
            holdLatest.accept(!lookedUp.isEmpty());
            if (!lookedUp.isEmpty()) {
                replaced.addAll(InfinoNative.existingOsidsLatest(table, lookedUp));
                lookedUpAnswered = true;
            }
            // Deletes go first: until a commit's rows are in, the highest operation the
            // table records is an earlier commit's, from which a new primary writes on.
            if (!deleted.isEmpty()) {
                int rc = InfinoNative.deleteOsids(table, deleted.toArray(new String[0]), deleted.size());
                if (rc != 0) {
                    throw InfinoNative.deleteFailed(table, deleted.size(), rc);
                }
            }
            if (!ids.isEmpty()) {
                // The newest write's row alone records its operation: the commit holds every
                // operation of the batch up to it (a commit of part of the batch carries its
                // oldest writes, see Batch#take), so the highest any row records is how far the
                // table holds every write. A later delete of that row lowers it, which only
                // widens what a new primary writes again.
                long[] seqs = new long[ids.size()];
                long[] opSeqs = new long[ids.size()];
                int newest = 0;
                for (int i = 0; i < ids.size(); i++) {
                    seqs[i] = stamps.get(i);
                    opSeqs[i] = UNSTAMPED;
                    if (ops.get(i) > ops.get(newest)) {
                        newest = i;
                    }
                }
                opSeqs[newest] = ops.get(newest);
                // The mapping may have grown since the table was declared (a dynamic field
                // is mapped before its document is applied): declared first, a new text
                // field gets its text index, where the append would add a plain column.
                declare.run();
                Pointer prepared = InfinoNative.prepare(table, ids, sources, routings, seqs, opSeqs, generation, ignored);
                // The batch carries each row's sequence number from prepare, so the append names none.
                InfinoNative.PreparedResult result = InfinoNative.appendPrepared(table, List.of(prepared), replaced, null);
                if (result.fenced()) {
                    // Another copy took the table over partway: this one fails, whatever landed. The
                    // new primary holds these writes and looks each up, so writing one again leaves one row.
                    throw InfinoNative.InfinoException.fenced("[infino] another copy took over the writes of " + table + " partway through a commit");
                }
                retry = notTaken(table, result.failed(), ids, written, replaced, withMapped);
                for (InfinoNative.PreparedFailure f : result.failed()) {
                    rateLimited |= forTheRate(f);
                    if (f.accountFull()) {
                        accountFull = f.reason();
                    }
                    noRoom |= forRoom(f);
                    if (f.neverFits()) {
                        neverFit.add(ids.get(f.index()));
                    }
                }
                // Every document it did not take, but those set aside for the memory budget,
                // was turned away for the moment (a 429 for the account's request rate, say):
                // the service did not take the commit, as when it does not answer, so a replay
                // waits it out rather than stopping.
                List<InfinoNative.PreparedFailure> turnedAway = result.failed().stream().filter(f -> f.neverFits() == false).toList();
                if (!turnedAway.isEmpty() && turnedAway.stream().allMatch(f -> retryStatus(f) != null)) {
                    unavailable = "it turned every document away for now: " + turnedAway.get(0).reason();
                }
            }
        } catch (InfinoNative.InfinoException e) {
            if (e.retryStatus() == null) {
                throw e;
            }
            boolean turnedAway = e.retryStatus() == RestStatus.TOO_MANY_REQUESTS;
            rateLimited = turnedAway && e.overBudget() == false;
            if (InfinoNative.accountFull(e.getMessage())) {
                accountFull = e.getMessage();
            }
            noRoom = turnedAway && e.overBudget();
            // The hosted service could not be reached or did not answer (a 502, 503
            // or 504, or no answer at all: the bridge marks each alike), or turned a
            // call away for the account's request rate (429). The whole batch is kept
            // for the next commit, which looks each row up, since the service may
            // have committed the append and only its answer was lost.
            // The write's sync is not failed for it (see commitBeforeSync): a
            // client that retried an auto-id bulk would get its documents twice.
            // A call turned away (a 429, for the rate or the node's memory
            // budget) wrote nothing, so each write keeps its base, and one
            // this commit looked up takes what the lookup found, so the next
            // commit does not look it up again; one that was not answered may
            // have landed, so each is looked up. The rate backs the next
            // commits off, and no room in the budget pauses them.
            log.warn("[infino] table {} did not take a commit of {} writes and {} deletes; the next commit tries again: {}", table, ids.size(), deleted.size(), e.getMessage());
            if (!turnedAway) {
                for (Entry entry : b.entries.values()) {
                    entry.base = Base.UNKNOWN;
                }
            } else if (lookedUpAnswered) {
                for (String id : lookedUp) {
                    b.entries.get(id).base = replaced.contains(id) ? Base.PRESENT : Base.ABSENT;
                }
            }
            retry = b;
            unavailable = e.getMessage();
        }
        Set<String> touched = new HashSet<>(ids);
        touched.addAll(deleted);
        return new Written(retry, touched, ids.size(), deleted.size(), rateLimited, accountFull, noRoom, unavailable, neverFit);
    }

    /**
     * Of the documents a commit's append did not take ({@code failed}, by
     * position in {@code ids} and {@code written}), the ones a later commit
     * may. One the table refuses for what it carries is refused the same way
     * on every try, so it is logged as lost and not retried: the engine
     * says so of its own refusal ({@link InfinoNative.PreparedFailure#permanent}),
     * and the table's columns are checked again for any other. Retrying it
     * would hold every later write to the shard behind it. Any other failed
     * for a reason of the moment (the engine's schema moved under the write,
     * storage failed), as does one the table could not be checked against
     * (once a check fails, the rest are not tried); it is put back for the
     * next commit, and the table's
     * hold on the shard's history stays below it until a commit takes it
     * (see {@link #holdHistoryThrough}), so a new primary writes it too.
     *
     * <p>A document the write did not reach because the hosted service ended
     * it carries a status ({@link InfinoNative.PreparedFailure#status}) and is
     * not checked: the service refused nothing it carries. Turned away for
     * the account's request rate (429), or refused for a column its batch was
     * typed without ({@link InfinoNative.PreparedFailure#staleSchema}), it was
     * not written, so the table holds under its id what this commit found
     * ({@code replaced} names the ids that hold a row), and the next commit
     * writes it without looking it up. Any other is looked up, since a call
     * the service did not answer may have written it. The documents put back are logged in one line.
     */
    private static Batch notTaken(
        String table,
        List<InfinoNative.PreparedFailure> failed,
        List<String> ids,
        List<Version> written,
        Set<String> replaced,
        BiFunction<String, Version, Version> withMapped
    ) {
        Batch retry = new Batch();
        boolean checkable = true;
        // The documents put back for the next commit, logged once: how many, how
        // many of them the service turned away for the rate, and one reason.
        int again = 0;
        int limited = 0;
        String why = null;
        for (InfinoNative.PreparedFailure f : failed) {
            String id = ids.get(f.index());
            Version v = written.get(f.index());
            String refused = f.permanent() ? f.reason() : null;
            // A document turned away for the account's request rate carries a status: nothing to check.
            if (refused == null && checkable && f.status() == null) {
                try {
                    refused = InfinoNative.checkDoc(table, v.forTable(), v.ignored());
                } catch (InfinoNative.InfinoException e) {
                    // No verdict on this document or the ones after it: each is tried again.
                    checkable = false;
                }
            }
            if (refused != null && checkable && v.mapped() == null) {
                // A write that reached the commit unchecked (a replay of the shard's history) may
                // need the values the mapper reads: with them, the next commit takes it.
                try {
                    Version withValues = withMapped.apply(id, v);
                    if (withValues != null && InfinoNative.checkDoc(table, withValues.forTable(), withValues.ignored()) == null) {
                        log.debug("[infino] table {} takes document {} (operation {}) at the next commit, with the values the mapper read", table, id, v.seq());
                        retry.add(id, Base.UNKNOWN, withValues);
                        continue;
                    }
                } catch (InfinoNative.InfinoException e) {
                    retry.add(id, Base.UNKNOWN, v);
                    again++;
                    why = why == null ? e.getMessage() : why;
                    continue;
                } catch (RuntimeException e) {
                    log.debug("[infino] the mapper refuses document {} of table {} on replay: {}", id, table, e.getMessage());
                }
            }
            if (refused != null) {
                log.error(
                    "[infino] table {} refuses document {} (operation {}) after OpenSearch acknowledged it; the table does not hold this version, keeps any version it held before, and no commit tries it again: {}",
                    table,
                    id,
                    v.seq(),
                    refused
                );
                continue;
            }
            if (f.neverFits()) {
                // OpenSearch acknowledged it, so it is kept, never dropped: set aside until the
                // node starts with a larger budget (see park), it holds no other write back.
                log.error(
                    "[infino] table {} cannot take document {} (operation {}) until [{}] is raised and the node restarted; it is set aside until then, a get by id still finds it, and a search does not: {}",
                    table,
                    id,
                    v.seq(),
                    InfinoPlugin.MEMORY_BUDGET_KEY,
                    f.reason()
                );
                retry.add(id, replaced.contains(id) ? Base.PRESENT : Base.ABSENT, v);
                continue;
            }
            if (f.status() == RestStatus.TOO_MANY_REQUESTS || f.staleSchema()) {
                retry.add(id, replaced.contains(id) ? Base.PRESENT : Base.ABSENT, v);
                limited += f.staleSchema() ? 0 : 1;
            } else {
                retry.add(id, Base.UNKNOWN, v);
            }
            again++;
            why = why == null ? f.reason() : why;
        }
        if (again > 0) {
            log.warn(
                "[infino] table {} did not take {} documents of a commit ({} turned away for now, for the account's request rate or limits, or the node's memory budget); the next commit tries again: {}",
                table,
                again,
                limited,
                why
            );
        }
        return retry;
    }

    /**
     * {@code v} with the values the index's mapper reads from its source
     * ({@link InfinoMappedValues}); null when it has none. Throws what the
     * mapper throws for a source it refuses.
     */
    private Version withMapped(String id, Version v) {
        if (v.source() == null) {
            return null;
        }
        String mapped = InfinoMappedValues.parse(config().getMapperService(), shardId.getIndexName(), id, v.source(), v.routing());
        return mapped == null ? null : new Version(v.seq(), v.gated(), v.source(), v.routing(), v.stamp(), v.ignored(), mapped);
    }

    /**
     * Commit pending writes through {@code through} before Lucene's refresh
     * or force merge. A failure is logged and Lucene's step still runs:
     * failing it would fail the shard for writes the translog holds and a
     * later commit takes.
     */
    private void commitBeforeLucene(String why, long through) {
        commitBeforeLucene(why, through, false);
    }

    /** {@link #commitBeforeLucene(String, long)}, its first commit past the memory budget's pause when {@code pastPause} ({@link #commitBatch(boolean)}). */
    private void commitBeforeLucene(String why, long through, boolean pastPause) {
        try {
            if (!commitThrough(through, pastPause)) {
                log.debug("[infino] {} holds operations through {} that {} does not yet at its {}", shardId, through, table, why);
            }
        } catch (RuntimeException e) {
            log.warn("[infino] committing to {} on {} failed", table, why, e);
        }
    }

    /**
     * Commit the writes through every operation applied so far, then refresh
     * the skeleton's reader and record what it covers: every operation
     * applied before the refresh began. Once Lucene's refresh lock is
     * released, and before the refresh is acknowledged, it waits until every
     * read sees the commit ({@link RefreshRelease#release}), so a search after
     * {@code refresh=true}, or one that {@code wait_for} released, finds the
     * writes.
     */
    @Override
    public void refresh(String source) throws EngineException {
        if (commitLock == null) {
            super.refresh(source); // from within the base engine's constructor: nothing is pending or recorded yet
            return;
        }
        // Asked for (refresh=true, _refresh), it tries once while the memory budget
        // pauses commits; a scheduled refresh (maybeRefresh) keeps to the pause.
        commitBeforeLucene("refresh", getProcessedLocalCheckpoint(), true);
        long covered = getProcessedLocalCheckpoint();
        super.refresh(source);
        rememberCovered(covered);
        refreshRelease.release();
    }

    /**
     * On the primary, after a refresh and before it is acknowledged: have the
     * nodes holding the shard's other copies read the table's latest commit,
     * so a search on a replica after {@code refresh=true}, {@code wait_for}
     * or {@code _refresh} finds the writes ({@link InfinoViewRefresh}). Each
     * node reads another node's commit up to the engine's staleness window
     * after it lands, and only the primary's own view moves with its commits.
     *
     * <p>It runs here, on the primary, rather than in each replica's own
     * refresh: a replica refreshes for {@code refresh=true} before it answers
     * the write, and the primary commits a write only once every copy has
     * answered for it, so a replica that read the pointer in its own refresh
     * would read it before the commit. The writes applied so far are
     * committed first, so the copies read a commit that holds every write
     * this refresh covers. Nothing is sent when no commit has changed the
     * table since the copies were last asked, as on a refresh with no new
     * writes, or when no other node holds a copy.
     */
    private void tellCopies() {
        if (!primaryCopy()) {
            return;
        }
        List<DiscoveryNode> copies = InfinoViewRefresh.copyNodes(shardId);
        if (copies.isEmpty()) {
            return;
        }
        commitBeforeLucene("refresh", appliedSoFar());
        long made = commitsMade.get();
        if (made == commitsTold.get()) {
            return;
        }
        InfinoViewRefresh.await(copies, List.of(table));
        commitsTold.accumulateAndGet(made, Math::max);
    }

    /**
     * {@link #tellCopies()} without waiting: {@code then} runs once every
     * copy's node has answered, failed or timed out, on the thread that
     * learns it, or here at once when there is no copy to tell.
     */
    private void tellCopies(Runnable then) {
        if (!primaryCopy()) {
            then.run();
            return;
        }
        List<DiscoveryNode> copies = InfinoViewRefresh.copyNodes(shardId);
        if (copies.isEmpty()) {
            then.run();
            return;
        }
        commitBeforeLucene("refresh", appliedSoFar());
        long made = commitsMade.get();
        if (made == commitsTold.get()) {
            then.run();
            return;
        }
        InfinoViewRefresh.on(copies, List.of(table), false, () -> {
            commitsTold.accumulateAndGet(made, Math::max);
            then.run();
        });
    }

    /**
     * The local checkpoint once every write under way is recorded: it
     * reaches each operation applied before the call, as a write holds
     * {@link #recordLock} from its apply to its record.
     */
    private long appliedSoFar() {
        recordLock.writeLock().lock();
        try {
            return getProcessedLocalCheckpoint();
        } finally {
            recordLock.writeLock().unlock();
        }
    }

    @Override
    public boolean maybeRefresh(String source) throws EngineException {
        if (commitLock == null) {
            return super.maybeRefresh(source);
        }
        commitBeforeLucene("refresh", getProcessedLocalCheckpoint());
        long covered = getProcessedLocalCheckpoint();
        boolean refreshed = super.maybeRefresh(source);
        rememberCovered(covered);
        if (refreshed) {
            // Nobody waits on a scheduled refresh but its wait_for requests: they are
            // released from the copies' answers, and no refresh thread waits for them.
            // A refresh that did not run is released by the one that did.
            refreshRelease.releaseLater();
        }
        return refreshed;
    }

    /**
     * A flush trims the translog, so the writes it holds should be in the
     * table first: a commit that fails fails the flush, and the translog
     * keeps them for the next. A write the copies do not yet hold stays out;
     * the shard's history keeps it for the primary that writes it.
     */
    @Override
    public void flush(boolean force, boolean waitIfOngoing) throws EngineException {
        try {
            if (closing) {
                commitBatch(); // a closing copy does not wait on the others; the history keeps the rest
            } else if (!commitThrough(getProcessedLocalCheckpoint())) {
                log.debug("[infino] {} flushes with writes {} does not hold yet", shardId, table);
            }
        } catch (RuntimeException e) {
            throw new FlushFailedEngineException(shardId, e);
        }
        super.flush(force, waitIfOngoing);
    }

    @Override
    public void forceMerge(
        boolean flush,
        int maxNumSegments,
        boolean onlyExpungeDeletes,
        boolean upgrade,
        boolean upgradeOnlyAncientSegments,
        String forceMergeUUID
    ) throws EngineException, IOException {
        // A force-merge is the operator asking for fewer, larger files: compact the table too.
        commitBeforeLucene("force merge", getProcessedLocalCheckpoint());
        int rc = InfinoNative.optimize(table, config().getIndexSettings().getSettings());
        if (rc != 0) {
            log.warn("[infino] optimize of {} returned {}", table, rc);
        }
        super.forceMerge(flush, maxNumSegments, onlyExpungeDeletes, upgrade, upgradeOnlyAncientSegments, forceMergeUUID);
    }

    /**
     * The final flush trims the translog too: when the final commit fails,
     * the shard closes without it, so its translog keeps the writes the
     * table lacks and the next start replays them into the table.
     */
    @Override
    public void flushAndClose() throws IOException {
        closeStarted = true;
        closing = true;
        try {
            commitBatch();
        } catch (RuntimeException e) {
            log.warn("[infino] committing to {} on close failed; closing without the final flush, so the translog keeps the writes", table, e);
            close();
            return;
        }
        super.flushAndClose();
    }

    /**
     * Take the table's writes over as this shard's primary
     * ({@link InfinoFence}), at the version of a cluster state that names
     * this copy the shard's writer ({@link InfinoFence#shardEpoch}): the
     * table records a fence number above every number of the primaries
     * before this one, and from then on refuses their commits and their
     * compaction, whatever they had in flight, a copy this one moved from
     * included. Every later write of this copy carries the next number. It
     * runs before this copy reads the table or writes its history into it,
     * so no commit of a replaced primary lands after what this copy reads
     * and writes. False, with nothing taken over, when this copy is a
     * primary handing the shard off to another node. True with nothing taken
     * over while a node of the cluster runs a build from before fences
     * ({@link InfinoFence#HELD_OFF}): this copy then writes without a token,
     * and tries again at its next commit. Throws when a later primary took
     * the table over already, or no cluster state names this copy in time: it
     * is not the shard's primary any more. {@code becoming} is whether this
     * copy is only now becoming the primary: it then takes the table over
     * though the same cluster state already moves the shard on.
     * {@code primaryTerm} is the epoch only on a node without a cluster (an
     * engine test).
     */
    private boolean takeOverTable(long primaryTerm, boolean becoming) {
        Copy copy = COPIES.get(shardId);
        long epoch = InfinoFence.shardEpoch(
            shardId,
            copy == null ? null : copy.allocationId(),
            primaryTerm,
            becoming,
            MOVED_TABLES.contains(table),
            () -> closing || isClosed.get()
        );
        if (epoch == InfinoFence.NONE) {
            return false;
        }
        heldOff = epoch == InfinoFence.HELD_OFF;
        if (heldOff == false) {
            InfinoNative.takeOver(table, InfinoFence.scope(shardId), epoch);
            MOVED_TABLES.add(table);
            tookTable = true;
        }
        return true;
    }

    /**
     * Once the last node of a build from before fences has left, have each
     * primary here that held its takeover off ({@link #heldOff}) take its
     * table over, rather than at its next commit: a shard nobody writes to
     * would stay unfenced. It runs off the thread that applies the state,
     * which commits may hold up; one that fails is tried again at the next
     * commit.
     */
    static void onClusterChanged(ClusterChangedEvent event) {
        if (event.nodesChanged() == false
            || InfinoFence.everyNodeFences(event.previousState().nodes())
            || InfinoFence.everyNodeFences(event.state().nodes()) == false) {
            return;
        }
        for (InfinoEngine engine : BY_TABLE.values()) {
            if (engine.heldOff) {
                try {
                    engine.config().getThreadPool().executor(ThreadPool.Names.GENERIC).execute(engine::takeOverHeldOff);
                } catch (RuntimeException e) {
                    log.warn("[infino] taking {} over for {} was not started; its next commit takes it over", engine.table, engine.shardId, e);
                }
            }
        }
    }

    /** Take the table over now if this copy still owes the takeover ({@link #onClusterChanged}). */
    private void takeOverHeldOff() {
        synchronized (commitLock) {
            if (heldOff && !tookTable && !closing && primaryCopy()) {
                try {
                    takeOverTable(config().getPrimaryTermSupplier().getAsLong(), false);
                } catch (RuntimeException e) {
                    log.warn("[infino] taking {} over for {} failed; its next commit tries again", table, shardId, e);
                }
            }
        }
    }

    /**
     * Whether a commit may write the table now, taking its writes over first
     * when this primary has not ({@link #tookTable}). A closing copy takes
     * nothing over: its close may run on the thread that applies cluster
     * states, where the state may not be read, and the next primary writes
     * what it leaves. One held off ({@link #heldOff}) writes on without a
     * token, as it closes and as it hands the shard off too.
     */
    private boolean mayCommit() {
        if (tookTable || fillingAfterHandOff || !primaryCopy()) {
            return true;
        }
        if (movedHere && !filled) {
            return false; // the primary it moves from still writes the table
        }
        return closing || !takeOverTable(config().getPrimaryTermSupplier().getAsLong(), false) ? heldOff : true;
    }

    /** Whether {@code e}, or a cause of it, is the table refusing this copy because a later primary took its writes over. */
    static boolean fenced(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof InfinoNative.InfinoException ie && ie.fenced()) {
                return true;
            }
        }
        return false;
    }

    /**
     * A copy becoming primary (a promotion, or the primary's restart) fills
     * the gaps in its history, takes the table's writes over at the version
     * of a cluster state that names it the primary ({@link #takeOverTable}),
     * unless a commit of its translog's replay did already, then writes into the table the operations of
     * its history the table may not hold (see {@link #fillTable}): the writes
     * its old primary had not committed, which are now the shard's. The table
     * may hold some of them already; a write is looked up, so writing it
     * again leaves one row. Every operation on the shard is blocked while
     * this runs, so it waits for the table only while as many writes wait as
     * may, and for {@link #FILL_WAIT_MAX_NANOS} at most in all. Past that, or
     * on a failure that does not pass, it throws, and OpenSearch fails the
     * shard: a rate limit that lasts longer than that fails the promotion. A
     * commit the table does not take otherwise leaves its writes in the batch
     * for a later commit.
     */
    @Override
    public int fillSeqNoGaps(long primaryTerm) throws IOException {
        int gaps = super.fillSeqNoGaps(primaryTerm);
        if (commitLock != null) {
            Copy copy = COPIES.get(shardId);
            COPIES.put(shardId, new Copy(true, copy == null ? null : copy.allocationId(), false, false));
            readsLatest = true;
            takeOverTable(primaryTerm, true);
            fillTable(getSeqNoStats(SequenceNumbers.UNASSIGNED_SEQ_NO).getMaxSeqNo());
            filled = true;
            TOOK_OVER.add(shardId);
        }
        return gaps;
    }

    /**
     * Whether this copy takes the shard's writes as its primary: it is in
     * primary mode and has not handed the shard off.
     */
    private boolean takesPrimaryWrites() {
        return config().getGlobalCheckpointSupplier() instanceof ReplicationTracker tracker && tracker.isPrimaryMode() && !tracker.isRelocated();
    }

    /**
     * On a copy that moved here ({@link #movedHere}) and now takes the
     * shard's writes, write into the table the operations of its history
     * the table may not hold ({@link #fillTable}), as a promotion does: the
     * primary it took over from commits its writes as it hands the shard
     * off, but a commit that fails then leaves them out of the table. It
     * runs under {@link #commitLock} before this copy's first commit, so no
     * write of the old primary's reaches the table after a newer one of
     * this copy's. Writes arrive meanwhile, so it reads the history through
     * what this copy has processed; those after it are its own, in the
     * batch. A history that cannot be written, or that waits past
     * {@link #FILL_WAIT_MAX_NANOS}, fails the engine, as it fails a
     * promotion: the move has completed, so the copy that just became
     * primary fails, and the master picks another. Meanwhile every commit on
     * the shard waits behind it, and so every sync, refresh and flush. One a
     * close or an interrupt stops does not fail the engine. A copy already
     * handing the shard off to another node takes nothing over and writes
     * nothing: the copy it moves to writes the history; false then.
     */
    private boolean fillAfterHandOff() {
        assert Thread.holdsLock(commitLock);
        if (filled || fillingAfterHandOff) {
            return filled;
        }
        fillingAfterHandOff = true;
        try {
            readsLatest = true;
            if (!takeOverTable(config().getPrimaryTermSupplier().getAsLong(), false)) {
                if (handingOnLogged.compareAndSet(false, true)) {
                    log.info("[infino] {} hands the shard off before it took {} over; the copy it moves to writes its history", shardId, table);
                }
                return false;
            }
            fillTable(getProcessedLocalCheckpoint());
            filled = true;
            log.info("[infino] {} holds the history of {} after its move here; updates merge here", table, shardId);
            return true;
        } catch (AlreadyClosedException | ThreadInterruptedException e) {
            throw e; // a close or an interrupt stopped the fill; the translog and the table's lease keep what the table lacks
        } catch (IOException | RuntimeException e) {
            failEngine("writing the history of " + shardId + " into " + table + " after its move failed", e);
            throw new IllegalStateException("[infino] writing the history of " + shardId + " into " + table + " after its move failed", e);
        } finally {
            fillingAfterHandOff = false;
        }
    }

    /**
     * The paths the mapper ignores in a source of the shard's history
     * ({@link InfinoIgnored#parse}); none when {@code mappers} is null. The
     * shard took the document once, so a mapper that refuses it on replay (its
     * mapping moved since) leaves the row to the table's own check.
     */
    private List<String> fillIgnored(MapperService mappers, String id, String source, String routing) {
        try {
            return InfinoIgnored.parse(mappers, shardId.getIndexName(), id, source, routing);
        } catch (RuntimeException e) {
            log.warn("[infino] {} could not parse document {} from its history again for its ignored fields: {}", shardId, id, e.getMessage());
            return List.of();
        }
    }

    /** What writing an operation of the history into the batch did ({@link #writeHistory}). */
    enum Added {
        /** Nothing: the operation writes no row, or the batch holds a write of its id at least as new. */
        SKIPPED,
        ADDED,
        /** Added, and the batch is full: a commit would take it now. */
        FULL
    }

    /**
     * Write {@code history} into the batch, an operation at a time
     * ({@code add}), and commit each full batch: the history
     * {@link #fillTable} writes. A commit the rate limit holds back, or one
     * that fails, leaves the writes in the batch; the fill then waits, while
     * as many writes wait as new writes may ({@code backlogged}), and commits
     * again (see {@link #commitHeldBack}), so it never reads more of the
     * history into memory than that. It is held back {@code maxWaitNanos} at
     * most in all, by the clock, then fails; it fails at once on a commit
     * that failed for a reason that does not pass ({@code stalls}). A closing
     * engine or an interrupt stops it: its history keeps what the table
     * lacks. Returns how many operations it wrote.
     */
    static int writeHistory(
        Translog.Snapshot history,
        Function<Translog.Operation, Added> add,
        BooleanSupplier commit,
        BooleanSupplier backlogged,
        RateLimit limit,
        Stalls stalls,
        BooleanSupplier stopped,
        LongSupplier clock,
        LongConsumer park,
        long maxWaitNanos,
        ShardId shard,
        String table
    ) throws IOException {
        int written = 0;
        FillWait wait = new FillWait(maxWaitNanos);
        Translog.Operation op;
        while ((op = history.next()) != null) {
            Added added = add.apply(op);
            if (added == Added.SKIPPED) {
                continue;
            }
            written++;
            if (added == Added.FULL && !commitHeldBack(commit, backlogged, limit, stalls, stopped, clock, park, wait)) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new ThreadInterruptedException(
                        new InterruptedException("[infino] " + shard + " interrupted while writing its history into " + table + "; the history keeps the rest")
                    );
                }
                if (stopped.getAsBoolean()) {
                    // Looked at before the cap: a close that stops a fill past its cap is a close, not a failure of the fill.
                    throw new AlreadyClosedException("[infino] " + shard + " closed while writing its history into " + table + "; the history keeps the rest");
                }
                if (wait.lasting != null) {
                    throw new IllegalStateException(
                        "[infino] "
                            + shard
                            + " stopped writing its history into "
                            + table
                            + " on becoming primary: its last commit took none of its writes ("
                            + wait.lasting
                            + "), and as many writes as may wait are waiting; the history keeps the rest"
                    );
                }
                if (wait.heldNanos >= maxWaitNanos) {
                    throw new IllegalStateException(
                        "[infino] "
                            + shard
                            + " waited "
                            + TimeUnit.NANOSECONDS.toSeconds(wait.heldNanos)
                            + " s for "
                            + table
                            + " to take the history it writes on becoming primary, and as many writes as may wait are still waiting;"
                            + " it stops, and the history keeps the rest"
                    );
                }
                throw new AlreadyClosedException("[infino] " + shard + " closed while writing its history into " + table + "; the history keeps the rest");
            }
        }
        return written;
    }

    /** Commit part of the history {@link #fillTable} writes ({@link #fillCommit}): false when the writes stay in the batch. */
    private boolean commitPartOfFill() {
        return fillCommit(
            stalls,
            () -> backlog() != null,
            this::commitBatch,
            e -> log.warn("[infino] committing part of the history {} took over to {} failed", shardId, table, e)
        );
    }

    /** Write {@code op} of this copy's history into the batch, for {@link #fillTable}. */
    Added addFromHistory(Translog.Operation op, MapperService ignoring) {
        Version v;
        String id;
        switch (op.opType()) {
            case INDEX, CREATE -> {
                Translog.Index index = (Translog.Index) op;
                if (InfinoSkeletonAdopter.isMarked(index.source())) {
                    return Added.SKIPPED; // a skeleton rebuild's create: the table holds its row
                }
                id = index.id();
                String source = InfinoBulkActionFilter.sourceAsJson(
                    index.source(),
                    index.source() == null ? null : MediaTypeRegistry.xContentType(index.source())
                );
                v = new Version(op.seqNo(), false, source, index.routing(), UNSTAMPED, fillIgnored(ignoring, id, source, index.routing()));
            }
            case DELETE -> {
                id = ((Translog.Delete) op).id();
                v = new Version(op.seqNo(), false, null, null, UNSTAMPED, List.of());
            }
            default -> {
                return Added.SKIPPED;
            }
        }
        synchronized (idLock(id)) {
            synchronized (batchLock) {
                // A newer write of the id waits in the batch already, or is set aside for
                // the memory budget: this copy took it.
                Version newer = batch.latest(id);
                if (newer == null) {
                    newer = parked.latest(id);
                }
                if (newer != null && newer.seq() >= op.seqNo()) {
                    return Added.SKIPPED;
                }
                batch.add(id, unpark(parked, superseded, batch, id, Base.UNKNOWN), v);
                return batchFull() ? Added.FULL : Added.ADDED;
            }
        }
    }

    /**
     * How long a fill has been held back ({@link #commitHeldBack}), by the
     * clock, out of the most it may be ({@code maxNanos}), and why it stopped
     * when a failure that does not pass stopped it.
     */
    static final class FillWait {
        final long maxNanos;
        long heldNanos;
        String lasting;

        FillWait(long maxNanos) {
            this.maxNanos = maxNanos;
        }
    }

    /**
     * Commit ({@code commit}, false when it left writes behind), and while it
     * leaves them behind and {@code backlogged} holds, wait and commit again:
     * until the rate limit's pause ({@link RateLimit#remaining}) and the
     * backoff after the stalls before it ({@link Stalls#remaining}) have both
     * ended, the backoff spread ({@link RateLimit#spread}) when no pause is
     * pending, so the commit then calls the service. When neither holds it (the table did
     * not take every write) it backs off on its own, from
     * {@link #RATE_LIMIT_PAUSE_MIN_NANOS} doubling up to
     * {@link #RATE_LIMIT_PAUSE_MAX_NANOS}, spread too, so a service that
     * keeps failing is not called in a loop. It parks at most
     * {@link #FILL_CLOSE_CHECK_NANOS} at a time to look at {@code stopped};
     * false when that stopped it, or when the thread is interrupted, whose
     * flag it leaves set (a park returns at once while the flag is set, so
     * waiting on would spin).
     *
     * <p>It adds to {@code wait} the time it was held back by the clock, its
     * commits' time with its parks', from the start of its first commit, and
     * is false once that reaches {@link FillWait#maxNanos}: it looks before
     * each park and each commit, its first included while
     * {@code backlogged} holds, so only a commit already in flight runs past
     * it, and a fill whose last commit ran past it and took its writes makes
     * no further call while held back. It is false at once, with the reason in
     * {@link FillWait#lasting}, when the last commit failed for a reason that
     * does not pass ({@link Stalls#lasting}) and no rate-limit pause is
     * pending. No write is dropped: the writes wait in the batch until a
     * commit takes them.
     */
    static boolean commitHeldBack(
        BooleanSupplier commit,
        BooleanSupplier backlogged,
        RateLimit limit,
        Stalls stalls,
        BooleanSupplier stopped,
        LongSupplier clock,
        LongConsumer park,
        FillWait wait
    ) {
        long start = clock.getAsLong();
        long allowed = wait.maxNanos - wait.heldNanos; // compared with the time held, so a cap of Long.MAX_VALUE does not overflow
        if (allowed <= 0 && backlogged.getAsBoolean()) {
            return false; // held back its cap already: a commit that ran past it took its writes, and the fill is held back again
        }
        if (commit.getAsBoolean() || !backlogged.getAsBoolean()) {
            return true;
        }
        try {
            long backoff = 0;
            while (true) {
                long now = clock.getAsLong();
                long pause = limit.remaining(now);
                if (pause == 0) {
                    String lasting = stalls.lasting();
                    if (lasting != null) {
                        wait.lasting = lasting;
                        return false;
                    }
                    long held = stalls.remaining(now);
                    if (held == 0) {
                        backoff = backoff == 0 ? RATE_LIMIT_PAUSE_MIN_NANOS : Math.min(RATE_LIMIT_PAUSE_MAX_NANOS, backoff * 2);
                        held = backoff;
                    }
                    pause = limit.spread(held);
                } else {
                    // The pause is jittered short of the stalls' backoff: a commit before that backoff ends makes no call (see fillCommit).
                    pause = Math.max(pause, stalls.remaining(now));
                }
                long until = now + pause;
                for (long left = pause; left > 0; left = until - clock.getAsLong()) {
                    long budget = allowed - (clock.getAsLong() - start);
                    if (stopped.getAsBoolean() || Thread.currentThread().isInterrupted() || budget <= 0) {
                        return false;
                    }
                    park.accept(Math.min(Math.min(left, FILL_CLOSE_CHECK_NANOS), budget));
                }
                if (stopped.getAsBoolean() || Thread.currentThread().isInterrupted() || clock.getAsLong() - start >= allowed) {
                    return false;
                }
                if (commit.getAsBoolean() || !backlogged.getAsBoolean()) {
                    return true;
                }
            }
        } finally {
            wait.heldNanos += clock.getAsLong() - start;
        }
    }

    /**
     * Write into the table the operations of this copy's history it may not
     * hold: from where the table's lease holds the history
     * ({@link #holdHistoryThrough}), which the copy kept for exactly this.
     * That history must be whole: when it is not, writes acknowledged to
     * clients would be missing from the table that serves them, so the
     * promotion fails rather than serving without them. A shard with no
     * lease (its table has not committed under this engine since it was
     * given one) starts past the highest operation a row records, as far as
     * its history reaches. It writes through operation {@code to}, skipping
     * an operation whose id the batch holds a write of at least as new.
     *
     * <p>A promotion runs it while every operation on the shard is blocked
     * ({@link #fillSeqNoGaps}, inside {@code IndexShard#bumpPrimaryTerm}),
     * and a fill after a move runs it under {@link #commitLock}, so it is
     * not held as a recovery is ({@link Stalls#hold}). Its commits back off
     * as a full batch's do while the table takes nothing
     * ({@link #fillCommit}), and a commit that fails, that the rate limit
     * holds back, or that the hosted service does not answer, leaves its
     * writes in the batch. While as many writes wait as a client's write is
     * refused at ({@link #backlog}), it waits for the table to take them
     * before it reads more of the history ({@link #writeHistory}), so the
     * history it holds in memory stays at that bound. It is held back
     * {@link #FILL_WAIT_MAX_NANOS} at most in all, by the clock, its commits
     * included; past that, or at once when a commit fails for a reason that
     * does not pass, it fails, and the shard with it (see
     * {@link #fillSeqNoGaps} and {@link #fillAfterHandOff}). A commit it
     * tries waits for its answer, up to the hosted request's deadline, so
     * the call in flight at the cap can run past it by that much.
     */
    private void fillTable(long to) throws IOException {
        if (InfinoNative.absent(table)) {
            // The primary this copy takes over from may have created the table since this engine opened.
            InfinoPlugin.tables().forRead(config().getIndexSettings().getIndexMetadata(), config().getShardId().id());
        }
        long retained = getMinRetainedSeqNo();
        RetentionLease lease = tableLease();
        long from;
        if (lease != null) {
            from = lease.retainingSequenceNumber();
            if (from <= to && from < retained) {
                throw new IllegalStateException(
                    "[infino] "
                        + shardId
                        + " keeps its history from "
                        + retained
                        + " only, past where its table's lease holds it ("
                        + from
                        + "): acknowledged writes would be missing from "
                        + table
                );
            }
        } else {
            Long highest = InfinoNative.highestOp(table, generation);
            from = highest == null ? retained : highest + 1;
            if (from < retained) {
                log.warn("[infino] {} keeps its history from {} only; the writes from {} before it may be missing from {}", shardId, retained, from, table);
                from = retained;
            }
        }
        if (from > to) {
            return;
        }
        long start = System.nanoTime();
        int written;
        // The history keeps sources, not parsed documents: an index that may ignore a malformed value parses each again.
        MapperService ignoring = InfinoIgnored.mayIgnore(config().getMapperService()) ? config().getMapperService() : null;
        try (Translog.Snapshot history = newChangesSnapshot(FILL_SOURCE, from, to, lease != null, false)) {
            written = writeHistory(
                history,
                op -> addFromHistory(op, ignoring),
                this::commitPartOfFill,
                () -> backlog() != null,
                rateLimit,
                stalls,
                () -> closing || isClosed.get(),
                System::nanoTime,
                LockSupport::parkNanos,
                FILL_WAIT_MAX_NANOS,
                shardId,
                table
            );
        }
        // The shard takes over whether or not this commit runs or lands.
        fillCommit(
            stalls,
            () -> backlog() != null,
            this::commitBatch,
            e -> log.warn("[infino] committing the history {} took over to {} failed", shardId, table, e)
        );
        log.info(
            "[infino] {} wrote {} operations of its history from {} to {} into {} on becoming primary in {} ms",
            shardId,
            written,
            from,
            to,
            table,
            (System.nanoTime() - start) / 1_000_000L
        );
    }

    /**
     * A commit of a fill ({@link #fillTable}): {@code commit} runs when a
     * full batch may commit ({@link Stalls#fullBatchMayCommit}, with
     * {@code pastBound} saying whether the writes waiting are past the
     * bound), so it backs off while the table takes nothing. A failure goes
     * to {@code failed}, and the writes stay in the batch. It is not held as
     * a recovery is ({@link Stalls#hold}) and never throws for the table;
     * the fill decides whether to wait ({@link #commitHeldBack}). True when
     * the commit ran and left no write behind; false when it did not run,
     * failed, or left writes in the batch (the rate limit held it back, or
     * the table did not take every write).
     */
    static boolean fillCommit(Stalls stalls, BooleanSupplier pastBound, BooleanSupplier commit, Consumer<RuntimeException> failed) {
        if (stalls.count() != 0 && !stalls.fullBatchMayCommit(pastBound.getAsBoolean())) {
            return false;
        }
        try {
            return commit.getAsBoolean();
        } catch (RuntimeException e) {
            failed.accept(e);
            return false;
        }
    }
}

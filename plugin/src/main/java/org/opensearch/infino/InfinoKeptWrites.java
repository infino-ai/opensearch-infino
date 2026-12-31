/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Pointer;

import org.apache.logging.log4j.Logger;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.json.JsonXContent;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The writes index state management makes for its own use to one table, kept
 * in this node's memory while the hosted service refuses them because the
 * account is full ({@link InfinoNative#accountFull}).
 *
 * <p>Index state management takes a lock and saves its progress before each
 * step of a policy, so on a full account it would stop, and with it the
 * deletes that free the account's space. Only writes it makes again by
 * itself are kept ({@link #keeps}): a lost lock is taken again, and a lost
 * step is done again and finds itself done. Every other write to these
 * indices, such as a policy a person saves, is refused with 429 as before,
 * since an acknowledged one would be lost with the node.
 *
 * <p>One node writes a table ({@link InfinoBulkActionFilter#writerNode}), and
 * on a hosted account every get and multi-get goes to it too, so what it
 * keeps is what every node reads. A search reads the table alone and finds a
 * kept document as it stood before the account filled. A delete is never
 * kept: the service takes it on a full account.
 *
 * <p>While anything is kept, every write of these kinds is kept, in order,
 * and the kept rows are written to the table again every
 * {@link #RETRY_NANOS}, under the sequence numbers and versions they were
 * answered with, until the service takes them ({@link #writeBack}). They are
 * dropped when the copy that writes the table changes, as when the node
 * restarts: the next writer starts from the table.
 */
final class InfinoKeptWrites {

    private static final Logger log = InfinoLog.getLogger(InfinoKeptWrites.class);
    /** The index the job scheduler keeps the lock of each running job in. */
    static final String LOCK_INDEX = ".opendistro-job-scheduler-lock";
    /** The index of index state management's policies, managed indices and their progress. */
    static final String CONFIG_INDEX = ".opendistro-ism-config";
    /** How the id of the document that holds a managed index's progress ends. */
    private static final String PROGRESS_ID = "#metadata";
    /** The field of a config document that says it is a managed index's job. */
    private static final String JOB = "managed_index";
    /** The field of a job that holds a change of policy a person asked for and that is not made yet. */
    private static final String CHANGE_POLICY = "change_policy";
    /** The most documents kept for one table; a write of another is refused with 429. */
    static final int MAX_ROWS = 10_000;
    /** The most characters of documents kept for one table; a write past it is refused with 429. */
    static final long MAX_CHARS = 16L * 1024 * 1024;
    /** How long after the service last refused the kept rows they are sent again. */
    static final long RETRY_NANOS = TimeUnit.SECONDS.toNanos(10);
    /** How many kept rows one call writes back, so a call that is refused carries little. */
    static final int WRITE_BACK_ROWS = 100;

    /**
     * A kept document: its source as a read gives it, the source as it
     * crosses to the bridge ({@link InfinoWriter.Write#forTable}), the paths
     * its mapper ignored, the sequence number and version it was answered
     * with, and the sequence number the table's own row of the id had when
     * the id was first kept, null for none.
     */
    record Row(String source, String forTable, List<String> ignored, long seq, long version, Long replaces) {
        private long chars() {
            return source.length();
        }
    }

    /** Held through each append to the table and each write back, which so never overlap. */
    final ReentrantLock turn = new ReentrantLock();
    private final String table;
    /** Read without {@link #turn}; changed under it. */
    private final Map<String, Row> rows = new ConcurrentHashMap<>();
    /** The copy of the index the rows were kept as, and the index. */
    private volatile String allocation;
    private volatile String indexUuid;
    /** The characters {@link #rows} hold. Under {@link #turn}. */
    private long chars;
    /** When the service last refused the kept rows ({@link System#nanoTime}). Under {@link #turn}. */
    private long refusedAt;
    /** Whether a write back is scheduled. */
    volatile boolean scheduled;

    InfinoKeptWrites(String table) {
        this.table = table;
    }

    /** Whether writes to {@code index} may be kept at all. */
    static boolean keepsFor(String index) {
        return LOCK_INDEX.equals(index) || CONFIG_INDEX.equals(index);
    }

    /**
     * Whether index state management makes the write of {@code document} as
     * {@code id} to {@code index} again by itself when it is lost: a lock,
     * the progress of a managed index, or a change to the job of an index
     * already managed ({@code existed}) that carries no change of policy. A
     * person's own requests are the rest: a policy, a new managed index, and
     * a change of its policy.
     */
    static boolean keeps(String index, String id, String document, boolean existed) {
        if (LOCK_INDEX.equals(index)) {
            return true;
        }
        if (!CONFIG_INDEX.equals(index)) {
            return false;
        }
        if (id.endsWith(PROGRESS_ID)) {
            return true;
        }
        return existed
            && XContentHelper.convertToMap(JsonXContent.jsonXContent, document, false).get(JOB) instanceof Map<?, ?> job
            && job.get(CHANGE_POLICY) == null;
    }

    /** Whether any row is kept. */
    boolean holds() {
        return !rows.isEmpty();
    }

    /** Whether the rows were kept as the copy {@code writer} of the index {@code uuid}. */
    boolean keptAs(String writer, String uuid) {
        return Objects.equals(allocation, writer) && Objects.equals(indexUuid, uuid);
    }

    /** Whether the kept rows are due to be sent to the service again. Under {@link #turn}. */
    boolean due() {
        return System.nanoTime() - refusedAt >= RETRY_NANOS;
    }

    /** {@code stored} with the numbers of the kept rows of {@code ids} in place of the table's. */
    Map<String, InfinoNative.Stored> over(Collection<String> ids, Map<String, InfinoNative.Stored> stored) {
        if (rows.isEmpty()) {
            return stored;
        }
        Map<String, InfinoNative.Stored> out = new HashMap<>(stored);
        for (String id : ids) {
            Row row = rows.get(id);
            if (row != null) {
                out.put(id, new InfinoNative.Stored(row.seq(), row.version()));
            }
        }
        return out;
    }

    /**
     * The kept documents among {@code ids}. A reader takes them before it
     * reads the table and puts them over what the table answers: a row written
     * back in between is then still seen.
     */
    Map<String, InfinoNative.Doc> docs(Collection<String> ids) {
        Map<String, InfinoNative.Doc> out = new HashMap<>();
        for (String id : ids) {
            Row row = rows.get(id);
            if (row != null) {
                out.put(id, new InfinoNative.Doc(row.source(), row.seq(), null, row.version()));
            }
        }
        return out;
    }

    /**
     * Keep {@code row} as {@code id} for the copy {@code writer} of the index
     * {@code uuid}; false, and nothing changed, when it is past the bound.
     * {@code row}'s own {@code replaces} counts only when the id is not kept
     * yet. Under {@link #turn}.
     */
    boolean keep(String id, Row row, String writer, String uuid) {
        Row before = rows.get(id);
        long after = chars + row.chars() - (before == null ? 0 : before.chars());
        if (after > MAX_CHARS || before == null && rows.size() >= MAX_ROWS) {
            return false;
        }
        if (rows.isEmpty()) {
            allocation = writer;
            indexUuid = uuid;
            refusedAt = System.nanoTime();
            log.warn(
                "[infino] the account is full: the locks and progress of index state management for table {} are kept in this node's memory until the service takes writes",
                table
            );
        }
        rows.put(id, before == null ? row : new Row(row.source(), row.forTable(), row.ignored(), row.seq(), row.version(), before.replaces()));
        chars = after;
        return true;
    }

    /** Let go of the kept rows of {@code ids}. Under {@link #turn}. */
    void remove(Collection<String> ids) {
        for (String id : ids) {
            Row row = rows.remove(id);
            if (row != null) {
                chars -= row.chars();
            }
        }
    }

    /** Drop every kept row, unwritten, for {@code why}. Under {@link #turn}. */
    void drop(String why) {
        if (!rows.isEmpty()) {
            log.warn("[infino] {} kept writes of index state management to table {} are dropped: {}; it makes them again", rows.size(), table, why);
        }
        rows.clear();
        chars = 0;
    }

    /**
     * Write the kept rows to the table, {@link #WRITE_BACK_ROWS} a call, each
     * under the numbers it was answered with. A row leaves memory once the
     * table holds it; the first call the service does not take ends the write
     * back, and the rest stay kept. An id whose row in the table is no longer
     * the one the kept row replaces was written by another writer since, and
     * is left as it is. Under {@link #turn}, on the node that writes the table.
     */
    void writeBack() {
        refusedAt = System.nanoTime();
        List<String> all = new ArrayList<>(rows.keySet());
        for (int from = 0; from < all.size(); from += WRITE_BACK_ROWS) {
            if (!writeBack(all.subList(from, Math.min(all.size(), from + WRITE_BACK_ROWS)))) {
                return;
            }
        }
        if (!all.isEmpty()) {
            log.info("[infino] the account takes writes again: {} kept writes of index state management are in table {}", all.size(), table);
        }
    }

    /** Write back the rows of {@code candidates}; whether the service took the call. */
    private boolean writeBack(List<String> candidates) {
        Map<String, InfinoNative.Stored> stored = InfinoNative.stored(table, candidates, true);
        List<String> ids = new ArrayList<>();
        List<String> done = new ArrayList<>();
        for (String id : candidates) {
            Row row = rows.get(id);
            InfinoNative.Stored now = stored.get(id);
            if (Objects.equals(now == null ? null : now.seq(), row.replaces())) {
                ids.add(id);
            } else {
                // Either this row, landed by a call that was answered as failed, or a later writer's.
                done.add(id);
            }
        }
        remove(done);
        if (ids.isEmpty()) {
            return true;
        }
        List<Row> sent = ids.stream().map(rows::get).toList();
        Pointer prepared = InfinoNative.prepare(table, ids, sent.stream().map(Row::forTable).toList(), sent.stream().map(Row::ignored).toList());
        InfinoNative.PreparedResult result;
        try {
            result = InfinoNative.appendPrepared(
                table,
                List.of(prepared),
                ids.stream().filter(stored::containsKey).toList(),
                sent.stream().mapToLong(Row::seq).toArray(),
                sent.stream().mapToLong(Row::version).toArray()
            );
        } finally {
            InfinoNative.forgetSources(table, ids);
            // Before the rows leave memory: a read from then on waits until the table shows them.
            InfinoReadWindow.committed(table, new HashSet<>(ids));
        }
        Set<String> landed = new HashSet<>(ids);
        boolean taken = !result.fenced();
        for (InfinoNative.PreparedFailure f : result.failed()) {
            String id = ids.get(f.index());
            if (f.permanent() && !f.accountFull()) {
                log.warn("[infino] the kept write of [{}] to table {} is dropped, as the table refuses it: {}", id, table, f.reason());
                continue;
            }
            landed.remove(id);
            taken = false;
        }
        if (result.fenced()) {
            drop("another node writes the table now");
        } else {
            remove(landed);
        }
        return taken;
    }
}

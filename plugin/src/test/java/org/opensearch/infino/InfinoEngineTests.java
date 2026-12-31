/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.ReaderManager;
import org.apache.lucene.search.ReferenceManager;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.ThreadInterruptedException;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.seqno.ReplicationTracker;
import org.opensearch.index.translog.Translog;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** What a skeleton reader covers is known before a search can use it, and refreshes no search sees do not push it out. */
public class InfinoEngineTests extends OpenSearchTestCase {

    /** A wait cap no test reaches: the fill waits as long as it has to. */
    private static final long NO_WAIT_CAP = Long.MAX_VALUE;
    /** The bridge's answer to the lookup ahead of a write when the table holds none of the ids. */
    private static final String NONE_STORED = "{\"stored\":{}}";
    /** The bridge's answer to the lookup ahead of a write when the table holds a row under "old", none under any other id. */
    private static final String OLD_STORED = "{\"stored\":{\"old\":{\"seq\":null,\"version\":null}}}";

    /** The ids a batch holds before it commits, as the engine reads it. */
    private static final int BATCH_DOCS = Integer.getInteger("infino.engine.batch.docs", 50_000);
    /** The source bytes a batch holds before it commits, as the engine reads it. */
    private static final long BATCH_BYTES = Long.getLong("infino.engine.batch.bytes", 64L << 20);
    /** The batches' worth of writes past which a client's write is refused. */
    private static final int PENDING_BATCHES = 4;
    /** The writes past which a client's write is refused, and a replay whose commits stall is held. */
    private static final long BOUND = (long) PENDING_BATCHES * BATCH_DOCS;
    /** Commits the hosted service leaves unanswered before it is back, in the replay tests. */
    private static final int UNANSWERED_COMMITS = 5;

    /**
     * The external reader manager as the engine's: it refreshes the internal
     * one, then publishes the internal reader it finds. {@code published}
     * holds, for each reader it publishes, the cover recorded for it then.
     */
    private static final class External extends ReferenceManager<DirectoryReader> {
        private final ReferenceManager<DirectoryReader> internal;
        private final Map<Long, Long> coveredByReader;
        private final Map<Long, Long> published = new HashMap<>();

        External(ReferenceManager<DirectoryReader> internal, Map<Long, Long> coveredByReader) throws IOException {
            this.internal = internal;
            this.coveredByReader = coveredByReader;
            current = internal.acquire();
        }

        @Override
        protected DirectoryReader refreshIfNeeded(DirectoryReader referenceToRefresh) throws IOException {
            internal.maybeRefreshBlocking();
            DirectoryReader reader = internal.acquire();
            if (reader == referenceToRefresh) {
                internal.release(reader);
                return null;
            }
            synchronized (coveredByReader) {
                published.put(reader.getVersion(), coveredByReader.get(reader.getVersion()));
            }
            return reader;
        }

        @Override
        protected void decRef(DirectoryReader reference) throws IOException {
            internal.release(reference);
        }

        @Override
        protected boolean tryIncRef(DirectoryReader reference) {
            return reference.tryIncRef();
        }

        @Override
        protected int getRefCount(DirectoryReader reference) {
            return reference.getRefCount();
        }
    }

    private static long version(ReferenceManager<DirectoryReader> readers) throws IOException {
        DirectoryReader reader = readers.acquire();
        try {
            return reader.getVersion();
        } finally {
            readers.release(reader);
        }
    }

    private static void record(ReaderManager internal, External external, AtomicLong processed, Map<Long, Long> coveredByReader) {
        InfinoEngine.CoverRecorder<DirectoryReader> covers = new InfinoEngine.CoverRecorder<>(internal, processed::get, coveredByReader);
        internal.addListener(covers.opening());
        external.addListener(covers.publishing());
    }

    public void testAReaderIsCoveredBeforeItIsPublished() throws Exception {
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
            Map<Long, Long> coveredByReader = new HashMap<>();
            AtomicLong processed = new AtomicLong(-1);
            try (ReaderManager internal = new ReaderManager(writer); External external = new External(internal, coveredByReader)) {
                record(internal, external, processed, coveredByReader);
                for (long seq = 0; seq < 3; seq++) {
                    writer.addDocument(new Document());
                    processed.set(seq);
                    external.maybeRefreshBlocking();
                    assertEquals(Long.valueOf(seq), external.published.get(version(external)));
                }
            }
        }
    }

    public void testTheReaderAShardOpensWithIsCoveredByARefreshWithNoWrites() throws Exception {
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
            // Rows written before a restart: the shard opens a reader that already holds them.
            for (int i = 0; i < 3; i++) {
                writer.addDocument(new Document());
            }
            writer.commit();
            Map<Long, Long> coveredByReader = new HashMap<>();
            AtomicLong processed = new AtomicLong(2);
            try (ReaderManager internal = new ReaderManager(writer); External external = new External(internal, coveredByReader)) {
                record(internal, external, processed, coveredByReader);
                long opened = version(external);
                external.maybeRefreshBlocking();
                assertEquals(opened, version(external));
                assertEquals(Long.valueOf(2), coveredByReader.get(opened));
            }
        }
    }

    /**
     * An operation a refresh reads into Lucene while it is being applied,
     * before it counts as processed, is covered by the next refresh, though
     * that refresh finds no newer reader to open: the reader holds every
     * operation processed when it began. Before, the operation stayed out
     * of the reader's cover, hidden from every search over the reader,
     * until a later write opened a newer one.
     */
    public void testARefreshThatFindsTheReaderCurrentRaisesItsCover() throws Exception {
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
            Map<Long, Long> coveredByReader = new HashMap<>();
            AtomicLong processed = new AtomicLong(-1);
            try (ReaderManager internal = new ReaderManager(writer); External external = new External(internal, coveredByReader)) {
                record(internal, external, processed, coveredByReader);
                writer.addDocument(new Document());
                // A refresh no search sees (a scheduled one's internal step, a realtime get's) reads the
                // operation into a reader while it is still being applied.
                internal.maybeRefreshBlocking();
                processed.set(0);
                // The refresh the write asked for finds that reader current, and publishes it.
                external.maybeRefreshBlocking();
                assertEquals(Long.valueOf(0), external.published.get(version(external)));
            }
        }
    }

    public void testASearchDuringARefreshNeverMeetsAnUncoveredReader() throws Exception {
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
            Map<Long, Long> coveredByReader = new HashMap<>();
            AtomicLong processed = new AtomicLong(-1);
            try (ReaderManager internal = new ReaderManager(writer); External external = new External(internal, coveredByReader)) {
                record(internal, external, processed, coveredByReader);
                writer.addDocument(new Document());
                processed.set(0);
                external.maybeRefreshBlocking();
                AtomicBoolean done = new AtomicBoolean();
                AtomicReference<String> uncovered = new AtomicReference<>();
                CountDownLatch started = new CountDownLatch(1);
                Thread searcher = new Thread(() -> {
                    started.countDown();
                    while (!done.get() && uncovered.get() == null) {
                        try {
                            long v = version(external);
                            synchronized (coveredByReader) {
                                if (!coveredByReader.containsKey(v)) {
                                    uncovered.set("reader " + v + " was searched before its cover was known");
                                }
                            }
                        } catch (IOException e) {
                            uncovered.set(e.toString());
                        }
                    }
                });
                searcher.start();
                started.await();
                for (long seq = 1; seq <= 200; seq++) {
                    writer.addDocument(new Document());
                    processed.set(seq);
                    external.maybeRefreshBlocking();
                }
                done.set(true);
                searcher.join();
                assertNull(uncovered.get(), uncovered.get());
            }
        }
    }

    public void testRefreshesNoSearchSeesKeepThePublishedReadersCover() throws Exception {
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, new IndexWriterConfig())) {
            // As bounded as the engine's map, at a size a test reaches.
            Map<Long, Long> coveredByReader = new LinkedHashMap<>(16, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<Long, Long> eldest) {
                    return size() > 4;
                }
            };
            AtomicLong processed = new AtomicLong(-1);
            try (ReaderManager internal = new ReaderManager(writer); External external = new External(internal, coveredByReader)) {
                record(internal, external, processed, coveredByReader);
                writer.addDocument(new Document());
                processed.set(0);
                external.maybeRefreshBlocking();
                long searched = version(external);
                // Refreshes of the internal manager alone (a flush's, a realtime get's) open readers no search sees.
                for (long seq = 1; seq <= 20; seq++) {
                    writer.addDocument(new Document());
                    processed.set(seq);
                    internal.maybeRefreshBlocking();
                }
                assertEquals(Long.valueOf(0), coveredByReader.get(searched));
                // The next external refresh publishes the latest of them, with its own cover.
                external.maybeRefreshBlocking();
                assertEquals(Long.valueOf(20), external.published.get(version(external)));
            }
        }
    }

    /**
     * In shard mode a commit the hosted service did not answer is not a
     * failure: the batch comes back to retry, so the write's sync is
     * acknowledged as before (a 503 there would have a client retry a write
     * the next commit takes anyway, storing an auto-id write twice). Here the
     * service committed the first append and only its answer was lost: the
     * next commit looks the ids up, finds them, and replaces their rows
     * rather than adding them again. A gateway's 502 or 504 is the same case
     * as a 503: the bridge marks each {@code unavailable}.
     */
    public void testAShardModeCommitTheServiceDidNotAnswerIsRetriedAndLandsOnceWithTheNext() {
        for (int status : new int[] { 502, 503, 504 }) {
            retriedAndLandsOnceWithTheNext(status);
        }
    }

    /** {@link #testAShardModeCommitTheServiceDidNotAnswerIsRetriedAndLandsOnceWithTheNext} for an unanswered append marked with {@code status}. */
    private void retriedAndLandsOnceWithTheNext(int status) {
        List<String> ids = List.of("a", "b");
        Set<String> inTable = new TreeSet<>();
        List<Set<String>> replacedByAppend = new ArrayList<>();
        AtomicInteger appends = new AtomicInteger();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_stored" -> string(
                "{\"stored\":{" + String.join(",", inTable.stream().map(id -> "\"" + id + "\":{\"seq\":null,\"version\":null}").toList()) + "}}"
            );
            case "infino_append_prepared" -> {
                replacedByAppend.add(new TreeSet<>(Arrays.asList((String[]) args[4])));
                if (appends.incrementAndGet() == 1) {
                    inTable.addAll(ids); // committed, but the answer never came back
                    yield string(
                        "{\"error\":\"the hosted service could not be reached or did not answer in time; try again later\",\"unavailable\":true,\"status\":"
                            + status
                            + "}"
                    );
                }
                yield string("{\"ok\":" + ids.size() + ",\"failed\":[]}");
            }
            case "infino_check_doc" -> throw new AssertionError("a document was checked against a service that did not answer");
            default -> null; // the latest hold and its release, and the frees
        }));
        try {
            InfinoEngine.Batch batch = new InfinoEngine.Batch();
            for (int i = 0; i < ids.size(); i++) {
                batch.add(ids.get(i), InfinoEngine.Base.ABSENT, new InfinoEngine.Version(i, true, "{\"n\":" + i + "}", null, -1, null));
            }

            InfinoEngine.Written first = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);

            assertEquals(1, appends.get());
            assertEquals("every write comes back to retry after a " + status, Set.copyOf(ids), first.retry().entries.keySet());
            assertNotNull("the commit says the service did not answer, so a replay waits", first.unavailable());

            InfinoEngine.Batch open = new InfinoEngine.Batch();
            open.putBack(first.retry()); // as the commit puts back what it did not take
            InfinoEngine.Written second = InfinoEngine.write("t", 1, open, held -> {}, () -> {}, (id, v) -> null);

            assertTrue("the next commit takes every write", second.retry().isEmpty());
            assertNull(second.unavailable());
            assertEquals(2, appends.get());
            assertEquals("the retried rows replace the ones the first append landed", Set.copyOf(ids), replacedByAppend.get(1));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * A realtime get reads through the node's own connection only on the
     * shard's primary, once it has committed since it began writing as that
     * copy and until it hands the shard off: then the table's last commit is
     * its own. A replica, a node with no copy, a primary that has not
     * committed since it took over, and a primary that has handed off (whose
     * new primary commits from then on) may be behind another node's commit,
     * so each reads the latest commit.
     */
    public void testARealtimeGetReadsTheLatestCommitUnlessTheLastCommitIsThisNodes() {
        String allocation = "alloc-1";
        InfinoEngine.Copy primary = new InfinoEngine.Copy(true, allocation, false, false);
        assertFalse("no copy here", InfinoEngine.readsEveryCommit(null, false, a -> true));
        assertFalse("no engine here", InfinoEngine.readsEveryCommit("no_such_table"));
        assertFalse("a replica", InfinoEngine.readsEveryCommit(new InfinoEngine.Copy(false, allocation, false, false), false, a -> true));
        assertFalse("a primary that has not committed since it took over", InfinoEngine.readsEveryCommit(primary, false, a -> false));
        assertFalse("a primary whose last commit was as another copy", InfinoEngine.readsEveryCommit(primary, false, "alloc-0"::equals));
        assertTrue("a primary that has committed as this copy", InfinoEngine.readsEveryCommit(primary, false, allocation::equals));
        assertFalse(
            "a primary that has handed the shard off, until it closes",
            InfinoEngine.readsEveryCommit(primary, true, allocation::equals)
        );
    }

    /**
     * A copy has handed its shard off once its checkpoints say it is
     * relocated: from the hand-off, not from when the copy closes. Checkpoints
     * that cannot be read say nothing of a hand-off.
     */
    public void testACopyHasHandedOffOnceItsTrackerIsRelocated() {
        ReplicationTracker tracker = mock(ReplicationTracker.class);
        when(tracker.isRelocated()).thenReturn(false);
        assertFalse(InfinoEngine.handedOff(tracker));
        when(tracker.isRelocated()).thenReturn(true);
        assertTrue(InfinoEngine.handedOff(tracker));
        assertTrue(
            "a relocated primary reads the latest commit",
            InfinoEngine.readsEveryCommit(new InfinoEngine.Copy(true, "a", false, false), InfinoEngine.handedOff(tracker), "a"::equals) == false
        );
        assertFalse(InfinoEngine.handedOff(() -> 0L));
    }

    /**
     * A realtime get on a node that may be behind the table's last commit (here
     * one holding no copy of its shard) reads the latest commit, in one call
     * for every id, with each document's routing; never the node's own view.
     */
    public void testARealtimeGetOnANodeThatMayBeBehindReadsTheLatestCommit() {
        List<String> calls = new CopyOnWriteArrayList<>();
        InfinoLib bridge = (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> {
            switch (method.getName()) {
                case "infino_open_with":
                    return new Memory(1);
                case "infino_get_doc":
                case "infino_get_docs":
                    calls.add(method.getName());
                    return string("{\"docs\":{}}");
                case "infino_get_docs_latest":
                    calls.add(method.getName() + " " + List.of((String[]) args[2]));
                    return string("{\"docs\":{\"d1\":{\"source\":\"{}\",\"seq\":3,\"routing\":\"r\"}}}");
                default:
                    return null;
            }
        });
        InfinoNative.useLib(bridge);
        try {
            InfinoNative.Doc doc = InfinoEngine.currentDoc("not_held_here", "d1");
            assertEquals(new InfinoNative.Doc("{}", 3, "r"), doc);
            assertEquals(List.of("infino_get_docs_latest [d1]"), calls);
            calls.clear();
            Map<String, InfinoNative.Doc> docs = InfinoEngine.currentDocs("not_held_here", List.of("d1", "d2"), System.nanoTime());
            assertEquals(Map.of("d1", new InfinoNative.Doc("{}", 3, "r")), docs);
            assertEquals("one call for both ids", List.of("infino_get_docs_latest [d1, d2]"), calls);
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /** The read window of the hosted-like tables below. */
    private static final long HOSTED_READ_WINDOW = TimeUnit.SECONDS.toNanos(1);
    private static final long MS = TimeUnit.MILLISECONDS.toNanos(1);

    /** A batch holding one write of each of {@code ids}, with source {@code {"n":n}} and sequence number {@code n}. */
    private static InfinoEngine.Batch batchOf(long n, String... ids) {
        InfinoEngine.Batch b = new InfinoEngine.Batch();
        for (String id : ids) {
            b.add(id, InfinoEngine.Base.PRESENT, new InfinoEngine.Version(n, true, "{\"n\":" + n + "}", null, -1, null));
        }
        return b;
    }

    /**
     * On the hosted service a read inside the read window after a commit may
     * be answered from before it. A write commits as it is synced, before any
     * refresh, so once it has left the batch a get would read its row from
     * the table while its numbers come from the skeleton, pairing the row of
     * the write before with the numbers of this one. So a write committed
     * within the window is read from memory, the newest commit's first, and
     * with no wait; a pending write comes before both; once the window has
     * passed, the table is read. A document written over and over is read
     * from memory each time, never from the table, however often it is.
     */
    public void testAWriteCommittedWithinTheReadWindowIsReadFromMemory() {
        InfinoReadWindow.Recent<InfinoEngine.Batch> recent = new InfinoReadWindow.Recent<>();
        long at = System.nanoTime();
        for (int n = 1; n <= 5; n++) {
            recent.add(at + n * 200 * MS, batchOf(n, "hot"), HOSTED_READ_WINDOW);
        }
        recent.add(at + 1100 * MS, batchOf(9, "other"), HOSTED_READ_WINDOW);
        InfinoEngine.Batch open = new InfinoEngine.Batch();
        long now = at + 1150 * MS;
        assertEquals("{\"n\":5}", InfinoEngine.unseen(open, null, null, recent, "hot", now, HOSTED_READ_WINDOW).source());
        assertEquals("{\"n\":9}", InfinoEngine.unseen(open, null, null, recent, "other", now, HOSTED_READ_WINDOW).source());
        assertNull("committed before the window: the table has it", InfinoEngine.unseen(open, null, null, recent, "cold", now, HOSTED_READ_WINDOW));
        assertEquals("the one committing", "{\"n\":6}", InfinoEngine.unseen(open, batchOf(6, "hot"), null, recent, "hot", now, HOSTED_READ_WINDOW).source());
        assertEquals("a pending write", "{\"n\":7}", InfinoEngine.unseen(batchOf(7, "hot"), batchOf(6, "hot"), null, recent, "hot", now, HOSTED_READ_WINDOW).source());
        assertNull("the window has passed", InfinoEngine.unseen(open, null, null, recent, "hot", at + 2001 * MS, HOSTED_READ_WINDOW));
        assertEquals(
            "one set aside for the memory budget, as a get by id finds it",
            "{\"n\":4}",
            InfinoEngine.unseen(open, null, batchOf(4, "big"), recent, "big", now, HOSTED_READ_WINDOW).source()
        );
    }

    /**
     * A get through a document rule reads only the table, so it waits for
     * the latest commit of the ids it reads to become visible, and only for
     * that: a commit of another document keeps it from nothing.
     */
    public void testARuleReadWaitsForTheLatestCommitOfItsIdsOnly() {
        InfinoReadWindow.Recent<InfinoEngine.Batch> recent = new InfinoReadWindow.Recent<>();
        long now = System.nanoTime();
        recent.add(now - 700 * MS, batchOf(1, "d1"), HOSTED_READ_WINDOW);
        recent.add(now - 100 * MS, batchOf(2, "d2"), HOSTED_READ_WINDOW);
        assertEquals(300 * MS, InfinoEngine.untilCommittedVisible(recent, List.of("d1"), now, HOSTED_READ_WINDOW));
        assertEquals(900 * MS, InfinoEngine.untilCommittedVisible(recent, List.of("d1", "d2"), now, HOSTED_READ_WINDOW));
        assertTrue(InfinoEngine.untilCommittedVisible(recent, List.of("d3"), now, HOSTED_READ_WINDOW) <= 0);
    }

    /**
     * In shard mode a commit the hosted service turned away for the
     * account's request rate is not a failure either: turned away whole (a
     * lookup or a prepare answered 429), the batch comes back to retry; with
     * its documents turned away one by one, those come back, unchecked,
     * since the service refused nothing they carry. The next commit takes
     * them, once.
     */
    public void testAShardModeCommitTheServiceRateLimitsIsRetried() {
        String whole = "{\"error\":\"backend: append: server returned 429: rate limit exceeded\",\"status\":429}";
        String each = "{\"ok\":0,\"failed\":["
            + "{\"b\":0,\"i\":0,\"reason\":\"backend: append: server returned 429: rate limit exceeded\",\"permanent\":false,\"status\":429},"
            + "{\"b\":0,\"i\":1,\"reason\":\"backend: append: server returned 429: rate limit exceeded\",\"permanent\":false,\"status\":429}]}";
        for (String first : new String[] { whole, each }) {
            List<String> ids = List.of("a", "b");
            AtomicInteger appends = new AtomicInteger();
            InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
                case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
                case "infino_stored" -> string(NONE_STORED);
                case "infino_append_prepared" -> string(appends.incrementAndGet() == 1 ? first : "{\"ok\":2,\"failed\":[]}");
                case "infino_check_doc" -> throw new AssertionError("a document turned away for the rate was checked");
                default -> null; // the latest hold and its release, and the frees
            }));
            try {
                InfinoEngine.Batch batch = new InfinoEngine.Batch();
                for (int i = 0; i < ids.size(); i++) {
                    batch.add(ids.get(i), InfinoEngine.Base.ABSENT, new InfinoEngine.Version(i, true, "{\"n\":" + i + "}", null, -1, null));
                }

                InfinoEngine.Written written = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);
                assertEquals(first, Set.copyOf(ids), written.retry().entries.keySet());

                InfinoEngine.Batch open = new InfinoEngine.Batch();
                open.putBack(written.retry());
                assertTrue(first, InfinoEngine.write("t", 1, open, held -> {}, () -> {}, (id, v) -> null).retry().isEmpty());
                assertEquals(first, 2, appends.get());
            } finally {
                InfinoNative.useLib(null);
            }
        }
    }

    /**
     * In shard mode a document the hosted service turned away for the
     * account's request rate was not written, so it comes back with what the
     * commit found under its id, and the next commit writes it without
     * looking its row up again: one lookup across both commits. One whose
     * call the service did not answer (503) may have landed, so it is looked
     * up again. The commit says whether the service rate limited it, and
     * until the pause that follows ends, a commit makes no call at all.
     */
    public void testAShardModeRateLimitKeepsEachBaseAndPausesTheNextCall() {
        String limited = "backend: append: server returned 429: rate limit exceeded";
        String unanswered = "the hosted service could not be reached or did not answer in time; try again later: unavailable: append: timeout";
        for (int status : new int[] { 429, 503 }) {
            String reason = status == 429 ? limited : unanswered;
            String each = "{\"ok\":0,\"failed\":["
                + "{\"b\":0,\"i\":0,\"reason\":\"" + reason + "\",\"permanent\":false,\"status\":" + status + "},"
                + "{\"b\":0,\"i\":1,\"reason\":\"" + reason + "\",\"permanent\":false,\"status\":" + status + "}]}";
            AtomicInteger appends = new AtomicInteger();
            AtomicInteger lookups = new AtomicInteger();
            InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
                case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
                case "infino_stored" -> {
                    lookups.incrementAndGet();
                    yield string(OLD_STORED); // "old" holds a row, "new" none
                }
                case "infino_append_prepared" -> string(appends.incrementAndGet() == 1 ? each : "{\"ok\":2,\"failed\":[]}");
                case "infino_check_doc" -> throw new AssertionError("a document the service ended the write for was checked");
                default -> null; // the latest hold and its release, and the frees
            }));
            try {
                InfinoEngine.Batch batch = new InfinoEngine.Batch();
                batch.add("new", InfinoEngine.Base.UNKNOWN, new InfinoEngine.Version(0, true, "{\"n\":0}", null, -1, null));
                batch.add("old", InfinoEngine.Base.UNKNOWN, new InfinoEngine.Version(1, true, "{\"n\":1}", null, -1, null));

                InfinoEngine.Written written = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);
                assertEquals(status == 429, written.rateLimited());
                assertEquals(Set.of("new", "old"), written.retry().entries.keySet());
                InfinoEngine.Base absent = status == 429 ? InfinoEngine.Base.ABSENT : InfinoEngine.Base.UNKNOWN;
                InfinoEngine.Base present = status == 429 ? InfinoEngine.Base.PRESENT : InfinoEngine.Base.UNKNOWN;
                assertEquals(absent, written.retry().entries.get("new").base);
                assertEquals(present, written.retry().entries.get("old").base);
                assertEquals(1, lookups.get());

                InfinoEngine.Batch open = new InfinoEngine.Batch();
                open.putBack(written.retry(), false);
                InfinoEngine.Written again = InfinoEngine.write("t", 1, open, held -> {}, () -> {}, (id, v) -> null);
                assertTrue(again.retry().isEmpty());
                assertFalse(again.rateLimited());
                assertEquals(2, appends.get());
                assertEquals("a rate limited document is not looked up again", status == 429 ? 1 : 2, lookups.get());
            } finally {
                InfinoNative.useLib(null);
            }
        }
    }

    /**
     * A commit the engine turns away whole for the node's memory budget wrote
     * nothing: each write keeps its base, and the commit counts as one with
     * no room, not as the hosted service's rate.
     */
    public void testAShardModeBudgetRefusalKeepsEachBaseAndIsNotTheRate() {
        String refused = "{\"error\":\"over connection memory budget: requested 900 B with 200 B in use of a 1000 B limit\",\"status\":429,\"over_budget\":true}";
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_stored" -> throw new AssertionError("a write whose base is known was looked up");
            case "infino_append_prepared" -> string(refused);
            case "infino_check_doc" -> throw new AssertionError("a document turned away for room was checked");
            default -> null;
        }));
        try {
            InfinoEngine.Batch batch = new InfinoEngine.Batch();
            batch.add("new", InfinoEngine.Base.ABSENT, new InfinoEngine.Version(0, true, "{\"n\":0}", null, -1, null));
            batch.add("old", InfinoEngine.Base.PRESENT, new InfinoEngine.Version(1, true, "{\"n\":1}", null, -1, null));
            InfinoEngine.Written written = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);
            assertTrue(written.noRoom());
            assertTrue("it took none, so the next commits pause", InfinoEngine.pausesForRoom(batch, written));
            assertFalse(written.rateLimited());
            assertNotNull(written.unavailable());
            assertEquals(Set.of("new", "old"), written.retry().entries.keySet());
            assertEquals(InfinoEngine.Base.ABSENT, written.retry().entries.get("new").base);
            assertEquals(InfinoEngine.Base.PRESENT, written.retry().entries.get("old").base);
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * A commit that took some of its writes while the budget had no room for
     * others does not pause the next ones: a replay is held only for
     * commits that take none, so a paused one would leave it unheld.
     */
    public void testACommitThatTookSomeDoesNotPauseForRoom() {
        String each = "{\"ok\":1,\"failed\":[{\"b\":0,\"i\":1,\"reason\":\"over budget\",\"permanent\":false,\"status\":429,\"over_budget\":true}]}";
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_stored" -> throw new AssertionError("a write whose base is known was looked up");
            case "infino_append_prepared" -> string(each);
            case "infino_check_doc" -> throw new AssertionError("a document turned away for room was checked");
            default -> null;
        }));
        try {
            InfinoEngine.Batch batch = new InfinoEngine.Batch();
            batch.add("a", InfinoEngine.Base.ABSENT, new InfinoEngine.Version(0, true, "{\"n\":0}", null, -1, null));
            batch.add("b", InfinoEngine.Base.ABSENT, new InfinoEngine.Version(1, true, "{\"n\":1}", null, -1, null));
            InfinoEngine.Written written = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);
            assertTrue(written.noRoom());
            assertEquals(Set.of("b"), written.retry().entries.keySet());
            assertFalse(InfinoEngine.pausesForRoom(batch, written));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * A commit whose only write put back is a document set aside for the
     * memory budget is no stall, so a replay past the bound is not held
     * for it; one that also put back others, all turned away for now, is a
     * stall that passes, and with none turned away for now one that does not.
     */
    public void testADocumentSetAsideIsNoStall() {
        InfinoEngine.Batch sent = new InfinoEngine.Batch();
        sent.add("big", InfinoEngine.Base.ABSENT, write(0, "{}"));
        sent.add("a", InfinoEngine.Base.ABSENT, write(1, "{}"));
        InfinoEngine.Batch retry = new InfinoEngine.Batch();
        retry.add("a", InfinoEngine.Base.ABSENT, write(1, "{}"));
        InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(() -> 0L, nanos -> {});
        InfinoEngine.Batch alone = new InfinoEngine.Batch();
        alone.add("big", InfinoEngine.Base.ABSENT, write(0, "{}"));
        InfinoEngine.noteCommit(stalls, alone, new InfinoEngine.Batch(), null, 1);
        assertEquals("the one set aside alone: no stall", 0, stalls.count());
        InfinoEngine.noteCommit(stalls, sent, new InfinoEngine.Batch(), null, 1);
        assertEquals("only the one set aside: progress", 0, stalls.count());
        InfinoEngine.noteCommit(stalls, sent, retry, "over budget", 1);
        assertEquals(1, stalls.count());
        assertNull("turned away for now, so it passes", stalls.lasting());
        InfinoEngine.noteCommit(stalls, sent, retry, null, 1);
        assertNotNull("the rest refused for what they carry", stalls.lasting());
        InfinoEngine.noteCommit(stalls, sent, retry, null, 0);
        assertEquals("none set aside, one of two put back: it took one", 0, stalls.count());
    }

    /**
     * A document set aside is put back nowhere: the next commits do not
     * carry it. When the open batch already holds a newer write of its id,
     * it is dropped instead, and that write takes the base it carried: what
     * the table holds for the id.
     */
    public void testADocumentThatCanNeverFitIsSetAsideOrGivesWayToANewerWrite() {
        InfinoEngine.Batch retry = new InfinoEngine.Batch();
        retry.add("big", InfinoEngine.Base.ABSENT, write(3, "{\"n\":3}"));
        retry.add("held", InfinoEngine.Base.PRESENT, write(4, "{\"n\":4}"));
        retry.add("small", InfinoEngine.Base.ABSENT, write(5, "{}"));
        InfinoEngine.Batch open = new InfinoEngine.Batch();
        open.add("held", InfinoEngine.Base.ABSENT, write(9, "{\"n\":9}"));
        InfinoEngine.Batch parked = new InfinoEngine.Batch();
        InfinoEngine.Batch superseded = new InfinoEngine.Batch();
        assertEquals(2, InfinoEngine.park(retry, Set.of("big", "held"), open, parked, superseded));
        assertEquals(Set.of("small"), retry.entries.keySet());
        assertEquals(1, retry.size());
        assertEquals(Set.of("big"), parked.entries.keySet());
        assertEquals(3, parked.lowestSeq());
        assertEquals("the newer write stands on the table's row", InfinoEngine.Base.PRESENT, open.entries.get("held").base);
        assertEquals("kept until the newer write lands", Set.of("held"), superseded.entries.keySet());
    }

    /**
     * A document set aside and replaced keeps the shard's history from it
     * until a commit of its id lands, since the newer write may not reach
     * the shard's copies before then; a commit that puts the id back, or
     * sets it aside, keeps it.
     */
    public void testAReplacedDocumentKeepsTheHistoryUntilTheNewerWriteLands() {
        InfinoEngine.Batch parked = new InfinoEngine.Batch();
        parked.add("big", InfinoEngine.Base.ABSENT, write(3, "{}"));
        InfinoEngine.Batch superseded = new InfinoEngine.Batch();
        InfinoEngine.Batch open = new InfinoEngine.Batch();
        InfinoEngine.unpark(parked, superseded, open, "big", InfinoEngine.Base.PRESENT);
        open.add("big", InfinoEngine.Base.ABSENT, write(8, "{}"));
        InfinoEngine.Batch none = new InfinoEngine.Batch();
        assertEquals("the newer write is past what the copies hold", 2, InfinoEngine.covered(5, open, none, parked, superseded));
        InfinoEngine.Batch sent = new InfinoEngine.Batch();
        sent.add("big", InfinoEngine.Base.ABSENT, write(8, "{}"));
        InfinoEngine.landed(sent, sent, Set.of(), superseded);
        assertFalse("put back", superseded.isEmpty());
        InfinoEngine.landed(sent, none, Set.of("big"), superseded);
        assertFalse("set aside in turn", superseded.isEmpty());
        InfinoEngine.landed(sent, none, Set.of(), superseded);
        assertTrue("it landed", superseded.isEmpty());
        assertEquals(10, InfinoEngine.covered(10, none, none, parked, superseded));
    }

    /**
     * The warning names the operation the history is kept from, the one a
     * document replaced and not yet landed holds it from included: replaced
     * by a write that is set aside in turn, it is the older of the two, and
     * the count runs from it.
     */
    public void testTheWarningNamesTheOldestOperationTheHistoryIsKeptFor() {
        InfinoEngine.Batch parked = new InfinoEngine.Batch();
        parked.add("big", InfinoEngine.Base.ABSENT, write(3, "{}"));
        InfinoEngine.Batch superseded = new InfinoEngine.Batch();
        InfinoEngine.Batch open = new InfinoEngine.Batch();
        assertEquals(3, InfinoEngine.keptFrom(parked, superseded));
        InfinoEngine.unpark(parked, superseded, open, "big", InfinoEngine.Base.PRESENT);
        InfinoEngine.Batch retry = new InfinoEngine.Batch();
        retry.add("big", InfinoEngine.Base.ABSENT, write(8, "{}"));
        assertEquals(1, InfinoEngine.park(retry, Set.of("big"), open, parked, superseded));
        InfinoEngine.Batch none = new InfinoEngine.Batch();
        InfinoEngine.Batch sent = new InfinoEngine.Batch();
        sent.add("big", InfinoEngine.Base.ABSENT, write(8, "{}"));
        InfinoEngine.landed(sent, none, Set.of("big"), superseded);
        assertEquals("set aside in turn", 8, parked.lowestSeq());
        assertEquals(Set.of("big"), superseded.entries.keySet());
        assertEquals(3, InfinoEngine.keptFrom(parked, superseded));
        assertEquals(InfinoEngine.covered(10, none, none, parked, superseded) + 1, InfinoEngine.keptFrom(parked, superseded));
        assertEquals("operations 3 through 10", 8, InfinoEngine.heldSince(10, InfinoEngine.keptFrom(parked, superseded)));
        assertEquals(0, InfinoEngine.heldSince(2, 3));
    }

    /**
     * A newer write of an id set aside replaces it: it leaves the parked
     * set, and the write is recorded on what the table holds for the id,
     * unless the open batch already has a write of it.
     */
    public void testANewerWriteReplacesADocumentSetAside() {
        InfinoEngine.Batch parked = new InfinoEngine.Batch();
        parked.add("big", InfinoEngine.Base.ABSENT, write(3, "{}"));
        InfinoEngine.Batch superseded = new InfinoEngine.Batch();
        InfinoEngine.Batch open = new InfinoEngine.Batch();
        assertEquals(InfinoEngine.Base.PRESENT, InfinoEngine.unpark(parked, superseded, open, "other", InfinoEngine.Base.PRESENT));
        assertEquals(InfinoEngine.Base.ABSENT, InfinoEngine.unpark(parked, superseded, open, "big", InfinoEngine.Base.PRESENT));
        assertTrue(parked.isEmpty());
        assertEquals(0, parked.size());
        assertEquals(Set.of("big"), superseded.entries.keySet());
        parked.add("big", InfinoEngine.Base.ABSENT, write(3, "{}"));
        open.add("big", InfinoEngine.Base.PRESENT, write(7, "{}"));
        assertEquals(InfinoEngine.Base.UNKNOWN, InfinoEngine.unpark(parked, superseded, open, "big", InfinoEngine.Base.UNKNOWN));
        assertTrue(parked.isEmpty());
    }

    /**
     * The shard keeps its history from a document set aside on: what the
     * table holds every write through stays below it, however far later
     * commits reach, until it lands or a newer write replaces it.
     */
    public void testTheHistoryIsKeptFromADocumentSetAside() {
        InfinoEngine.Batch none = new InfinoEngine.Batch();
        InfinoEngine.Batch parked = new InfinoEngine.Batch();
        assertEquals(10, InfinoEngine.covered(10, none, none, parked, none));
        parked.add("big", InfinoEngine.Base.ABSENT, write(4, "{}"));
        assertEquals(3, InfinoEngine.covered(10, none, none, parked, none));
        InfinoEngine.Batch retry = new InfinoEngine.Batch();
        retry.add("a", InfinoEngine.Base.ABSENT, write(2, "{}"));
        assertEquals(1, InfinoEngine.covered(10, none, retry, parked, none));
    }

    /**
     * A replay past the bound whose history holds a document that can never
     * fit the memory budget goes on: the document is set aside, the next
     * commits carry the rest, and none is a stall. After a restart the
     * replay meets it again and sets it aside again, rather than stopping.
     */
    public void testAReplayGoesOnPastADocumentThatCanNeverFitAndSetsItAsideAgainAfterARestart() {
        // The first document of every append is the big one while it is in the batch.
        String big = "{\"ok\":1,\"failed\":[{\"b\":0,\"i\":0,\"reason\":\"alone over budget\",\"permanent\":false,\"status\":429,\"over_budget\":true,\"never_fits\":true}]}";
        AtomicInteger appends = new AtomicInteger();
        AtomicBoolean bigSent = new AtomicBoolean();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_stored" -> string(NONE_STORED);
            case "infino_append_prepared" -> {
                appends.incrementAndGet();
                yield bigSent.getAndSet(false) ? string(big) : string("{\"ok\":2,\"failed\":[]}");
            }
            case "infino_check_doc" -> throw new AssertionError("a document refused for the budget was checked");
            default -> null;
        }));
        try {
            for (int open = 0; open < 2; open++) {
                InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(() -> 0L, nanos -> fail("a replay waited"));
                InfinoEngine.Batch batch = new InfinoEngine.Batch();
                InfinoEngine.Batch parked = new InfinoEngine.Batch();
                InfinoEngine.Batch superseded = new InfinoEngine.Batch();
                batch.add("big", InfinoEngine.Base.ABSENT, write(0, "{\"n\":0}"));
                batch.add("a", InfinoEngine.Base.ABSENT, write(1, "{}"));
                InfinoEngine.Replay replay = new InfinoEngine.Replay() {
                    @Override
                    public String name() {
                        return "replaying a test history";
                    }

                    @Override
                    public String backlog() {
                        return "many writes";
                    }

                    @Override
                    public void commit() {
                        InfinoEngine.Batch sent = batch.take(Long.MAX_VALUE);
                        bigSent.set(sent.entries.containsKey("big"));
                        InfinoEngine.Written w = InfinoEngine.write("t", 1, sent, held -> {}, () -> {}, (id, v) -> null);
                        int setAside = InfinoEngine.park(w.retry(), w.neverFit(), batch, parked, superseded);
                        batch.putBack(w.retry(), false);
                        InfinoEngine.noteCommit(stalls, sent, w.retry(), w.unavailable(), setAside);
                    }

                    @Override
                    public boolean closing() {
                        return false;
                    }
                };
                for (long op = 2; op < 12; op++) {
                    replay.commit();
                    stalls.hold(replay);
                    batch.add("w" + op, InfinoEngine.Base.ABSENT, write(op, "{}"));
                    batch.add("v" + op, InfinoEngine.Base.ABSENT, write(op, "{}"));
                }
                assertEquals("open " + open + ": no commit stalled", 0, stalls.count());
                assertEquals("open " + open + ": set aside, once", Set.of("big"), parked.entries.keySet());
                assertFalse("open " + open + ": no later commit carries it", batch.entries.containsKey("big"));
            }
            assertEquals("ten commits for each opening, the big one in the first alone", 20, appends.get());
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * A document that can never fit the node's memory budget is put back
     * and named to be set aside ({@link InfinoEngine#park}), and the commit
     * is not one turned away for now: it pauses nothing.
     */
    public void testADocumentThatCanNeverFitIsNotTurnedAwayForNow() {
        String each = "{\"ok\":0,\"failed\":[{\"b\":0,\"i\":0,\"reason\":\"alone over budget\",\"permanent\":false,\"status\":429,\"over_budget\":true,\"never_fits\":true}]}";
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_stored" -> string(NONE_STORED);
            case "infino_append_prepared" -> string(each);
            case "infino_check_doc" -> throw new AssertionError("a document refused for the budget was checked");
            default -> null;
        }));
        try {
            InfinoEngine.Batch batch = new InfinoEngine.Batch();
            batch.add("big", InfinoEngine.Base.UNKNOWN, new InfinoEngine.Version(0, true, "{\"n\":0}", null, -1, null));
            InfinoEngine.Written written = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);
            assertEquals(Set.of("big"), written.retry().entries.keySet());
            assertFalse(written.noRoom());
            assertFalse(written.rateLimited());
            assertNull(written.unavailable());
            assertEquals("named to be set aside", Set.of("big"), written.neverFit());
            assertEquals("on what the table holds, as the lookup found", InfinoEngine.Base.ABSENT, written.retry().entries.get("big").base);
            assertEquals("put back once", 1, written.retry().size());
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * After a commit the hosted service rate limited, the next commit waits:
     * the pause doubles for each commit turned away in a row, from a second
     * up to its cap, and a random part of it is taken, between half and
     * all. Until it ends a commit makes no call (the counted calls stay put);
     * a commit the service takes clears it.
     */
    public void testARateLimitPausesTheNextCommitDoublingUpToItsCap() {
        long min = InfinoEngine.RATE_LIMIT_PAUSE_MIN_NANOS;
        long max = InfinoEngine.RATE_LIMIT_PAUSE_MAX_NANOS;
        InfinoEngine.RateLimit whole = new InfinoEngine.RateLimit(pause -> pause);
        assertFalse("no limit yet", whole.waits(0));
        long now = 0;
        long expected = min;
        for (int turnedAway = 0; turnedAway < 8; turnedAway++) {
            whole.after(true, now);
            assertTrue(whole.waits(now));
            assertTrue(whole.waits(now + expected - 1));
            assertFalse(whole.waits(now + expected));
            now += expected;
            expected = Math.min(max, expected * 2);
        }
        assertEquals("capped", max, expected);
        whole.after(false, now);
        assertFalse("cleared by a commit the service takes", whole.waits(now));

        // A commit loop as the engine's: it calls the service only when the pause allows.
        InfinoEngine.RateLimit limit = new InfinoEngine.RateLimit(pause -> pause);
        AtomicInteger calls = new AtomicInteger();
        LongConsumer commitAt = at -> {
            if (!limit.waits(at)) {
                calls.incrementAndGet();
                limit.after(true, at); // turned away again
            }
        };
        commitAt.accept(0);
        commitAt.accept(1);
        commitAt.accept(min - 1);
        assertEquals("no call before the pause ends", 1, calls.get());
        commitAt.accept(min);
        assertEquals("one call once it has", 2, calls.get());
        // With the random part, the pause is at least half and at most all of it.
        for (int i = 0; i < 100; i++) {
            InfinoEngine.RateLimit random = new InfinoEngine.RateLimit();
            random.after(true, 0);
            assertTrue(random.waits(min / 2 - 1));
            assertFalse(random.waits(min));
        }
    }

    /**
     * A whole commit the hosted service turns away for the account's request
     * rate after the commit looked its rows up comes back with what the
     * lookup found under each id, so the next commit writes them without a
     * second lookup. When the lookup itself is turned away, nothing was
     * found, and the rows are still looked up.
     */
    public void testAWholeCommitRateLimitedAfterItsLookupKeepsWhatTheLookupFound() {
        String limited = "{\"error\":\"backend: append: server returned 429: rate limit exceeded\",\"status\":429}";
        for (boolean lookupLimited : new boolean[] { false, true }) {
            AtomicInteger appends = new AtomicInteger();
            AtomicInteger lookups = new AtomicInteger();
            InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
                case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
                case "infino_stored" -> string(
                    lookups.incrementAndGet() == 1 && lookupLimited ? limited : OLD_STORED // "old" holds a row, "new" none
                );
                // The first commit is turned away once: at its lookup, or else at its append.
                case "infino_append_prepared" -> string(
                    appends.incrementAndGet() == 1 && !lookupLimited ? limited : "{\"ok\":2,\"failed\":[]}"
                );
                case "infino_check_doc" -> throw new AssertionError("a document turned away for the rate was checked");
                default -> null; // the latest hold and its release, and the frees
            }));
            try {
                InfinoEngine.Batch batch = new InfinoEngine.Batch();
                batch.add("new", InfinoEngine.Base.UNKNOWN, new InfinoEngine.Version(0, true, "{\"n\":0}", null, -1, null));
                batch.add("old", InfinoEngine.Base.UNKNOWN, new InfinoEngine.Version(1, true, "{\"n\":1}", null, -1, null));

                InfinoEngine.Written written = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);
                assertTrue(written.rateLimited());
                assertEquals(lookupLimited ? 0 : 1, appends.get());
                InfinoEngine.Base absent = lookupLimited ? InfinoEngine.Base.UNKNOWN : InfinoEngine.Base.ABSENT;
                InfinoEngine.Base present = lookupLimited ? InfinoEngine.Base.UNKNOWN : InfinoEngine.Base.PRESENT;
                assertEquals(absent, written.retry().entries.get("new").base);
                assertEquals(present, written.retry().entries.get("old").base);

                InfinoEngine.Batch open = new InfinoEngine.Batch();
                open.putBack(written.retry(), false);
                InfinoEngine.Written again = InfinoEngine.write("t", 1, open, held -> {}, () -> {}, (id, v) -> null);
                assertTrue(again.retry().isEmpty());
                assertEquals("one lookup across both commits unless the first was turned away", lookupLimited ? 2 : 1, lookups.get());
            } finally {
                InfinoNative.useLib(null);
            }
        }
    }

    /**
     * A new primary writing its history into the table under a rate limit
     * ({@link InfinoEngine#writeHistory}): each commit of a full batch is
     * held back until the pause ends, and once as many writes wait as may,
     * the fill waits for the pause rather than reading more of the history
     * into memory. It makes no call before a pause ends, holds no more than
     * the backlog, and every operation reaches the table: none is dropped.
     * An operation that writes no row is not counted.
     */
    public void testAHistoryFillHeldBackByARateLimitWaitsWithItsBacklogBounded() throws IOException {
        int perBatch = 10;
        int backlog = 4 * perBatch;
        int history = 50 * perBatch;
        int turnedAway = 5;
        AtomicLong clock = new AtomicLong();
        InfinoEngine.RateLimit limit = new InfinoEngine.RateLimit(pause -> pause);
        AtomicInteger pending = new AtomicInteger();
        AtomicInteger committed = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        List<Long> callTimes = new ArrayList<>();
        AtomicInteger most = new AtomicInteger();
        // As commitBatch: no call while the pause holds; the first calls are turned away.
        BooleanSupplier commit = () -> {
            if (limit.waits(clock.get())) {
                return false;
            }
            callTimes.add(clock.get());
            if (calls.incrementAndGet() <= turnedAway) {
                limit.after(true, clock.get());
                return false;
            }
            limit.after(false, clock.get());
            committed.addAndGet(pending.getAndSet(0));
            return true;
        };
        // As the engine's batch: an operation that writes no row adds nothing; a full batch asks for a commit.
        Function<Translog.Operation, InfinoEngine.Added> add = op -> {
            if (op.opType() == Translog.Operation.Type.NO_OP) {
                return InfinoEngine.Added.SKIPPED;
            }
            most.accumulateAndGet(pending.incrementAndGet(), Math::max);
            return pending.get() % perBatch == 0 ? InfinoEngine.Added.FULL : InfinoEngine.Added.ADDED;
        };
        AtomicInteger read = new AtomicInteger();
        int written = InfinoEngine.writeHistory(
            history(history, read),
            add,
            commit,
            () -> pending.get() >= backlog,
            limit,
            idle(clock),
            () -> false,
            clock::get,
            clock::addAndGet,
            NO_WAIT_CAP,
            new ShardId("i", "_na_", 0),
            "t"
        );
        assertEquals("every operation that writes a row is written", history, written);
        assertTrue(commit.getAsBoolean());
        assertEquals("every operation of the history reaches the table", history, committed.get());
        assertTrue("the fill holds no more than the backlog: " + most.get(), most.get() <= backlog);
        // The calls turned away, the one that takes the backlog, one per batch after it, and the last commit.
        assertEquals(turnedAway + 1 + (history - backlog) / perBatch + 1, calls.get());
        // Each call after one turned away waits out the doubled pause.
        long pause = InfinoEngine.RATE_LIMIT_PAUSE_MIN_NANOS;
        for (int i = 1; i <= turnedAway; i++) {
            assertTrue("call " + i + " waited", callTimes.get(i) - callTimes.get(i - 1) >= pause);
            pause = Math.min(InfinoEngine.RATE_LIMIT_PAUSE_MAX_NANOS, pause * 2);
        }
    }

    /**
     * A history fill whose commits keep failing stops when the engine closes
     * or the thread is interrupted, as a close or an interrupt it passes on
     * (the interrupt left set), and reads no further operation of the
     * history: the history keeps what the table lacks.
     */
    public void testAHistoryFillStopsOnACloseOrAnInterruptAndReadsNoFurther() {
        for (boolean interrupt : new boolean[] { false, true }) {
            AtomicLong clock = new AtomicLong();
            AtomicBoolean closing = new AtomicBoolean();
            AtomicInteger calls = new AtomicInteger();
            AtomicInteger read = new AtomicInteger();
            BooleanSupplier failing = () -> {
                if (calls.incrementAndGet() == 3) {
                    if (interrupt) {
                        Thread.currentThread().interrupt();
                    } else {
                        closing.set(true);
                    }
                }
                return false;
            };
            Class<? extends RuntimeException> stop = interrupt ? ThreadInterruptedException.class : AlreadyClosedException.class;
            try {
                expectThrows(
                    stop,
                    () -> InfinoEngine.writeHistory(
                        history(100, read),
                        op -> InfinoEngine.Added.FULL,
                        failing,
                        () -> true,
                        new InfinoEngine.RateLimit(pause -> pause),
                        idle(clock),
                        closing::get,
                        clock::get,
                        clock::addAndGet,
                        NO_WAIT_CAP,
                        new ShardId("i", "_na_", 0),
                        "t"
                    )
                );
            } finally {
                assertEquals("the interrupt stays set", interrupt, Thread.interrupted());
            }
            assertEquals("no commit after it stopped", 3, calls.get());
            assertEquals("no operation read after the batch it stopped on", 1, read.get());
        }
    }

    /**
     * A history fill the rate limit keeps holding back, with as many writes
     * waiting as may, waits {@link InfinoEngine#FILL_WAIT_MAX_NANOS} at most
     * in all, then fails with the reason, so the promotion is tried again:
     * it reads no further operation of the history, and makes no call after.
     */
    public void testAHistoryFillHeldBackPastItsWaitCapFails() {
        AtomicLong clock = new AtomicLong();
        InfinoEngine.RateLimit limit = new InfinoEngine.RateLimit(pause -> pause);
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger read = new AtomicInteger();
        // Every commit is turned away for the rate, so the pause keeps doubling.
        BooleanSupplier turnedAway = () -> {
            if (limit.waits(clock.get())) {
                return false;
            }
            calls.incrementAndGet();
            limit.after(true, clock.get());
            return false;
        };
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> InfinoEngine.writeHistory(
                history(100, read),
                op -> InfinoEngine.Added.FULL,
                turnedAway,
                () -> true,
                limit,
                idle(clock),
                () -> false,
                clock::get,
                clock::addAndGet,
                InfinoEngine.FILL_WAIT_MAX_NANOS,
                new ShardId("i", "_na_", 0),
                "t"
            )
        );
        assertTrue(e.getMessage(), e.getMessage().contains("waited 60 s for t to take the history"));
        assertEquals("it waited the cap, no more", InfinoEngine.FILL_WAIT_MAX_NANOS, clock.get());
        assertEquals("no operation read after the batch it waited on", 1, read.get());
        int made = calls.get();
        assertTrue("it called again as each pause ended: " + made, made > 1);
    }

    /** Stalls on {@code clock} with no commit stalled, which a fill never parks on. */
    private static InfinoEngine.Stalls idle(AtomicLong clock) {
        return new InfinoEngine.Stalls(clock::get, n -> fail("a fill was held as a replay"));
    }

    /** A fill's wait with no cap. */
    private static InfinoEngine.FillWait noCap() {
        return new InfinoEngine.FillWait(NO_WAIT_CAP);
    }

    /**
     * A fill as {@code InfinoEngine#fillTable} wires it, with the real
     * stalls, rate limit and {@link InfinoEngine#fillCommit}, on a fake
     * clock: each commit that reaches the hosted service takes
     * {@code callNanos} (here a call nobody answers, up to the hosted
     * request's deadline) and fails as {@code commitBatch} notes it.
     * {@code unanswered} says whether the service did not answer it.
     * {@code calls} counts the calls made, {@code attempts} the commits the
     * fill asked for.
     */
    private static IllegalStateException fillThatFails(
        AtomicLong clock,
        long callNanos,
        boolean unanswered,
        AtomicInteger calls,
        AtomicInteger attempts
    ) {
        InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(clock::get, n -> fail("a fill was held as a replay"));
        InfinoEngine.RateLimit limit = new InfinoEngine.RateLimit(pause -> pause);
        BooleanSupplier commitBatch = () -> {
            calls.incrementAndGet();
            clock.addAndGet(callNanos);
            String why = unanswered ? "the hosted service did not answer" : "the table refused them";
            stalls.noteStall(unanswered, "the commit failed: " + why);
            throw new IllegalStateException(why);
        };
        BooleanSupplier commitPartOfFill = () -> {
            attempts.incrementAndGet();
            return InfinoEngine.fillCommit(stalls, () -> true, commitBatch, e -> {});
        };
        return expectThrows(
            IllegalStateException.class,
            () -> InfinoEngine.writeHistory(
                history(100, new AtomicInteger()),
                op -> InfinoEngine.Added.FULL,
                commitPartOfFill,
                () -> true,
                limit,
                stalls,
                () -> false,
                clock::get,
                clock::addAndGet,
                InfinoEngine.FILL_WAIT_MAX_NANOS,
                new ShardId("i", "_na_", 0),
                "t"
            )
        );
    }

    /**
     * A fill whose commits each take long and fail, because the hosted
     * service takes connections but does not answer, stops once it has been
     * held back {@link InfinoEngine#FILL_WAIT_MAX_NANOS} by the clock, its
     * commits' time included: past the cap by no more than the one call in
     * flight. Each commit the fill asks for calls the service; none is
     * skipped by the commits' own backoff after the fill waited.
     */
    public void testAHistoryFillsCapCountsTheTimeItsCommitsTake() {
        long cap = InfinoEngine.FILL_WAIT_MAX_NANOS;
        // A call as long as the hosted request's deadline, and one well inside the cap.
        for (long callNanos : new long[] { TimeUnit.SECONDS.toNanos(620), TimeUnit.SECONDS.toNanos(20) }) {
            AtomicLong clock = new AtomicLong();
            AtomicInteger calls = new AtomicInteger();
            AtomicInteger attempts = new AtomicInteger();
            IllegalStateException e = fillThatFails(clock, callNanos, true, calls, attempts);
            assertTrue(e.getMessage(), e.getMessage().contains("to take the history"));
            assertTrue("held back " + clock.get() + " ns with calls of " + callNanos, clock.get() < cap + callNanos);
            assertEquals("every commit the fill asked for called the service", attempts.get(), calls.get());
            if (callNanos > cap) {
                assertEquals("no second call once the first ran past the cap", 1, calls.get());
            } else {
                assertTrue("it called again while under the cap: " + calls.get(), calls.get() > 1);
            }
        }
    }

    /**
     * A fill whose commit the table refuses (the hosted service answered, so
     * it will refuse it again) stops at once with the reason, as a held
     * replay does, rather than waiting out the cap with every operation on
     * the shard blocked.
     */
    public void testAHistoryFillStopsAtOnceOnAFailureThatDoesNotPass() {
        AtomicLong clock = new AtomicLong();
        AtomicInteger calls = new AtomicInteger();
        IllegalStateException e = fillThatFails(clock, 0, false, calls, new AtomicInteger());
        assertTrue(e.getMessage(), e.getMessage().contains("its last commit took none of its writes (the commit failed: the table refused them)"));
        assertEquals("one call", 1, calls.get());
        assertEquals("no wait", 0, clock.get());
    }

    /**
     * A fill whose commit runs past the cap and takes its writes makes no
     * further call once the next batch holds it back again: it stops, past
     * the cap by no more than that one call. Its commits fail at once (the
     * hosted service does not answer) for the first 31 s, then one hangs
     * for the hosted request's deadline and is taken, and every later one
     * would hang as long and fail.
     */
    public void testAHistoryFillPastItsCapMakesNoFurtherCallWhenHeldBackAgain() {
        long fastUntil = TimeUnit.SECONDS.toNanos(31);
        long hang = TimeUnit.SECONDS.toNanos(620);
        AtomicLong clock = new AtomicLong();
        InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(clock::get, n -> fail("a fill was held as a replay"));
        AtomicInteger hung = new AtomicInteger();
        BooleanSupplier commitBatch = () -> {
            if (clock.get() >= fastUntil) {
                clock.addAndGet(hang);
                if (hung.incrementAndGet() == 1) {
                    stalls.noteProgress();
                    return true;
                }
            }
            stalls.noteStall(true, "the commit failed: the hosted service did not answer");
            throw new IllegalStateException("the hosted service did not answer");
        };
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> InfinoEngine.writeHistory(
                history(100, new AtomicInteger()),
                op -> InfinoEngine.Added.FULL,
                () -> InfinoEngine.fillCommit(stalls, () -> true, commitBatch, failed -> {}),
                () -> true,
                new InfinoEngine.RateLimit(pause -> pause),
                stalls,
                () -> false,
                clock::get,
                clock::addAndGet,
                InfinoEngine.FILL_WAIT_MAX_NANOS,
                new ShardId("i", "_na_", 0),
                "t"
            )
        );
        assertTrue(e.getMessage(), e.getMessage().contains("waited " + TimeUnit.NANOSECONDS.toSeconds(fastUntil + hang) + " s for t"));
        assertEquals("no call after the one that ran past the cap", 1, hung.get());
        assertTrue("held back " + clock.get() + " ns", clock.get() <= InfinoEngine.FILL_WAIT_MAX_NANOS + hang);
    }

    /**
     * A fill under a rate limit that lasts waits for the later of the
     * limit's pause and the stalls' backoff, so each commit it asks for
     * calls the hosted service: the pause is jittered short of the backoff,
     * and a commit before the backoff ends would make no call
     * ({@link InfinoEngine#fillCommit}).
     */
    public void testAHistoryFillUnderALastingRateLimitCallsOnEachCommitItAsksFor() {
        AtomicLong clock = new AtomicLong();
        InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(clock::get, n -> fail("a fill was held as a replay"));
        // The shortest pause the jitter takes: half, so it ends before the stalls' backoff.
        InfinoEngine.RateLimit limit = new InfinoEngine.RateLimit(pause -> pause / 2);
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger attempts = new AtomicInteger();
        // As commitBatch: no call while the pause holds; each call is turned away with a 429, noted as a stall.
        BooleanSupplier commitBatch = () -> {
            if (limit.waits(clock.get())) {
                return false;
            }
            calls.incrementAndGet();
            limit.after(true, clock.get());
            stalls.noteStall(true, "the hosted service did not take it: 429");
            return false;
        };
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> InfinoEngine.writeHistory(
                history(100, new AtomicInteger()),
                op -> InfinoEngine.Added.FULL,
                () -> {
                    attempts.incrementAndGet();
                    return InfinoEngine.fillCommit(stalls, () -> true, commitBatch, failed -> {});
                },
                () -> true,
                limit,
                stalls,
                () -> false,
                clock::get,
                clock::addAndGet,
                InfinoEngine.FILL_WAIT_MAX_NANOS,
                new ShardId("i", "_na_", 0),
                "t"
            )
        );
        assertTrue(e.getMessage(), e.getMessage().contains("to take the history"));
        assertEquals("every commit the fill asked for called the service", attempts.get(), calls.get());
        assertTrue("it called again as each wait ended: " + calls.get(), calls.get() > 2);
    }

    /**
     * A fill the engine's close stops after it was held back past its cap
     * stops as a close does ({@link AlreadyClosedException}), not as a fill
     * that waited too long: on the hand-off path that would fail an engine
     * that is closing.
     */
    public void testAHistoryFillClosedPastItsCapStopsAsAClose() {
        AtomicLong clock = new AtomicLong();
        AtomicBoolean closing = new AtomicBoolean();
        // The commit hangs past the cap and fails, and the engine closes meanwhile.
        BooleanSupplier commit = () -> {
            clock.addAndGet(TimeUnit.SECONDS.toNanos(620));
            closing.set(true);
            return false;
        };
        expectThrows(
            AlreadyClosedException.class,
            () -> InfinoEngine.writeHistory(
                history(100, new AtomicInteger()),
                op -> InfinoEngine.Added.FULL,
                commit,
                () -> true,
                new InfinoEngine.RateLimit(pause -> pause),
                idle(clock),
                closing::get,
                clock::get,
                clock::addAndGet,
                InfinoEngine.FILL_WAIT_MAX_NANOS,
                new ShardId("i", "_na_", 0),
                "t"
            )
        );
    }

    /**
     * A fill backing off on its own spreads each wait by a random part of it,
     * up to half again, as the rate limit spreads its pause, so the fills of
     * shards promoted together do not call again in step; it never calls
     * before the backoff ends.
     */
    public void testAHistoryFillsOwnBackoffIsSpread() {
        AtomicLong clock = new AtomicLong();
        List<Long> callTimes = new ArrayList<>();
        AtomicBoolean closing = new AtomicBoolean();
        // The most a pause is spread: the jitter takes half of it.
        InfinoEngine.RateLimit limit = new InfinoEngine.RateLimit(pause -> pause / 2);
        BooleanSupplier failing = () -> {
            callTimes.add(clock.get());
            if (callTimes.size() == 3) {
                closing.set(true);
            }
            return false;
        };
        assertFalse(InfinoEngine.commitHeldBack(failing, () -> true, limit, idle(clock), closing::get, clock::get, clock::addAndGet, noCap()));
        long min = InfinoEngine.RATE_LIMIT_PAUSE_MIN_NANOS;
        assertEquals(min + min / 2, callTimes.get(1) - callTimes.get(0));
        assertEquals(2 * min + min, callTimes.get(2) - callTimes.get(1));
        assertEquals(min, new InfinoEngine.RateLimit(pause -> pause).spread(min));
    }

    /**
     * A history of {@code rows} operations that each write a row, one that
     * writes none after every fourth of them; {@code read} counts what was read.
     */
    private static Translog.Snapshot history(int rows, AtomicInteger read) {
        int ops = rows + rows / 4;
        return new Translog.Snapshot() {
            @Override
            public int totalOperations() {
                return ops;
            }

            @Override
            public Translog.Operation next() {
                int seq = read.get();
                if (seq >= ops) {
                    return null;
                }
                read.incrementAndGet();
                return seq % 5 == 4 ? new Translog.NoOp(seq, 1, "gap") : new Translog.Delete("d" + seq, seq, 1);
            }

            @Override
            public void close() {}
        };
    }

    /**
     * A fill whose commits fail with no rate limit to wait for backs off on
     * its own, doubling up to the cap, rather than calling the service in a
     * loop; a close stops it, and it then makes no further call.
     */
    public void testAHistoryFillWhoseCommitsFailBacksOffAndStopsOnClose() {
        AtomicLong clock = new AtomicLong();
        InfinoEngine.RateLimit limit = new InfinoEngine.RateLimit(pause -> pause);
        List<Long> callTimes = new ArrayList<>();
        AtomicBoolean closing = new AtomicBoolean();
        int failures = 8;
        BooleanSupplier failing = () -> {
            callTimes.add(clock.get());
            if (callTimes.size() == failures) {
                closing.set(true);
            }
            return false; // the commit threw, and the writes stay in the batch
        };
        assertFalse(InfinoEngine.commitHeldBack(failing, () -> true, limit, idle(clock), closing::get, clock::get, clock::addAndGet, noCap()));
        assertEquals("no call after the close", failures, callTimes.size());
        long backoff = InfinoEngine.RATE_LIMIT_PAUSE_MIN_NANOS;
        for (int i = 1; i < failures; i++) {
            assertEquals(backoff, callTimes.get(i) - callTimes.get(i - 1));
            backoff = Math.min(InfinoEngine.RATE_LIMIT_PAUSE_MAX_NANOS, backoff * 2);
        }
        // A fill that is not past its backlog goes on at once, with no wait.
        AtomicLong parked = new AtomicLong();
        assertTrue(InfinoEngine.commitHeldBack(() -> false, () -> false, limit, idle(clock), () -> false, clock::get, parked::addAndGet, noCap()));
        assertEquals(0, parked.get());
    }

    /**
     * A fill waiting out its backoff on a real thread, with the real clock
     * and park, stops when the thread is interrupted, before it waits or
     * while it waits, and leaves the interrupt flag set: a park returns at
     * once while the flag is set, so waiting on would spin through the
     * backoff. A fill nobody interrupts keeps waiting, a park at a time.
     */
    public void testAnInterruptedHistoryFillStopsWaitingAndKeepsTheInterrupt() throws Exception {
        for (String when : new String[] { "before", "while", "never" }) {
            AtomicBoolean stopped = new AtomicBoolean();
            AtomicLong parks = new AtomicLong();
            AtomicReference<Boolean> committed = new AtomicReference<>();
            AtomicBoolean interruptedAfter = new AtomicBoolean();
            CountDownLatch parked = new CountDownLatch(1);
            Thread fill = new Thread(() -> {
                if (when.equals("before")) {
                    Thread.currentThread().interrupt();
                }
                committed.set(
                    InfinoEngine.commitHeldBack(
                        () -> false, // every commit fails: the fill backs off for a second, then two, ...
                        () -> true,
                        new InfinoEngine.RateLimit(pause -> pause),
                        new InfinoEngine.Stalls(System::nanoTime, n -> fail("a fill was held as a replay")),
                        stopped::get,
                        System::nanoTime,
                        nanos -> {
                            parks.incrementAndGet();
                            parked.countDown();
                            LockSupport.parkNanos(nanos);
                        },
                        noCap()
                    )
                );
                interruptedAfter.set(Thread.currentThread().isInterrupted());
            }, "infino-fill-test");
            fill.start();
            try {
                if (when.equals("while")) {
                    assertTrue(parked.await(10, TimeUnit.SECONDS));
                    fill.interrupt();
                }
                fill.join(500);
                if (when.equals("never")) {
                    assertTrue("a fill nobody interrupts keeps waiting", fill.isAlive());
                    assertTrue("it parks, at most every " + InfinoEngine.FILL_CLOSE_CHECK_NANOS + " ns: " + parks.get(), parks.get() <= 20);
                } else {
                    assertFalse("an interrupted fill (" + when + " its wait) stops", fill.isAlive());
                    assertEquals(Boolean.FALSE, committed.get());
                    assertTrue("the interrupt stays set", interruptedAfter.get());
                    assertTrue("no spin: " + parks.get() + " parks", parks.get() <= (when.equals("before") ? 0 : 2));
                }
            } finally {
                stopped.set(true);
                fill.join(TimeUnit.SECONDS.toMillis(10));
            }
            assertFalse(fill.isAlive());
        }
    }

    /**
     * A commit that fails for any other reason than an unanswered hosted
     * service still fails, a 503 the bridge did not mark {@code unavailable}
     * included.
     */
    public void testAShardModeCommitThatFailsOtherwiseIsThrown() {
        for (String error : new String[] { "{\"error\":\"append: storage failed\"}", "{\"error\":\"append: storage failed\",\"status\":503}" }) {
            thrown(error);
        }
    }

    /** {@link #testAShardModeCommitThatFailsOtherwiseIsThrown} for an append answered {@code error}. */
    private void thrown(String error) {
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_append_prepared" -> string(error);
            default -> null;
        }));
        try {
            InfinoEngine.Batch batch = new InfinoEngine.Batch();
            batch.add("a", InfinoEngine.Base.ABSENT, new InfinoEngine.Version(0, true, "{}", null, -1, null));
            InfinoNative.InfinoException e = expectThrows(
                InfinoNative.InfinoException.class,
                () -> InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null)
            );
            assertTrue(e.getMessage(), e.getMessage().contains("storage failed"));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    private static Pointer string(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Memory m = new Memory(bytes.length + 1);
        m.write(0, bytes, 0, bytes.length);
        m.setByte(bytes.length, (byte) 0);
        return m;
    }

    /**
     * While commits take nothing, a full batch waits before it commits
     * again: a second, doubling, and never more than thirty seconds.
     */
    public void testAFullBatchWaitsLongerAfterEachStalledCommit() {
        long second = TimeUnit.SECONDS.toNanos(1);
        assertEquals(second, InfinoEngine.stallBackoffNanos(1));
        assertEquals(2 * second, InfinoEngine.stallBackoffNanos(2));
        assertEquals(16 * second, InfinoEngine.stallBackoffNanos(5));
        assertEquals(30 * second, InfinoEngine.stallBackoffNanos(6));
        assertEquals(30 * second, InfinoEngine.stallBackoffNanos(1_000));
        assertEquals(second, InfinoEngine.stallBackoffNanos(0));
    }

    /** A replay is held at the bound a client's write is refused at: four batches' worth, in writes or in bytes. */
    public void testTheReplayBoundIsTheOneAClientWriteIsRefusedAt() {
        assertFalse(InfinoEngine.pastBound(BOUND - 1, 0));
        assertTrue(InfinoEngine.pastBound(BOUND, 0));
        assertFalse(InfinoEngine.pastBound(1, PENDING_BATCHES * BATCH_BYTES - 1));
        assertTrue(InfinoEngine.pastBound(1, PENDING_BATCHES * BATCH_BYTES));
    }

    /**
     * A commit the table took none of is a stall counted by id, not by write:
     * the table puts back one write of each id it did not take, so a batch
     * that holds two writes of an id and is refused whole is a stall. A
     * commit whose deletes landed took something.
     */
    public void testAStallIsCountedByIdSoAnIdWrittenTwiceStillStalls() {
        InfinoEngine.Batch sent = new InfinoEngine.Batch();
        sent.add("a", InfinoEngine.Base.ABSENT, write(1, "{\"v\":1}"));
        sent.add("a", InfinoEngine.Base.ABSENT, write(2, "{\"v\":2}"));
        sent.add("b", InfinoEngine.Base.ABSENT, write(3, "{\"v\":3}"));
        InfinoEngine.Batch retry = new InfinoEngine.Batch();
        retry.add("a", InfinoEngine.Base.UNKNOWN, write(2, "{\"v\":2}"));
        retry.add("b", InfinoEngine.Base.UNKNOWN, write(3, "{\"v\":3}"));
        assertTrue("three writes of two ids, both put back", InfinoEngine.tookNone(sent, retry));

        InfinoEngine.Batch tookOne = new InfinoEngine.Batch();
        tookOne.add("a", InfinoEngine.Base.UNKNOWN, write(2, "{\"v\":2}"));
        assertFalse(InfinoEngine.tookNone(sent, tookOne));
        assertFalse(InfinoEngine.tookNone(sent, new InfinoEngine.Batch()));

        InfinoEngine.Batch withDelete = new InfinoEngine.Batch();
        withDelete.add("a", InfinoEngine.Base.ABSENT, write(1, "{\"v\":1}"));
        withDelete.add("a", InfinoEngine.Base.ABSENT, write(2, "{\"v\":2}"));
        withDelete.add("d", InfinoEngine.Base.PRESENT, write(3, null));
        InfinoEngine.Batch writesBack = new InfinoEngine.Batch();
        writesBack.add("a", InfinoEngine.Base.UNKNOWN, write(2, "{\"v\":2}"));
        assertFalse("the delete landed", InfinoEngine.tookNone(withDelete, writesBack));
    }

    /**
     * A take capped at a number of ids carries the oldest writes, by
     * operation and not by the order each id was first written, and leaves
     * only newer ones: the batch's lowest operation after it, where the
     * table's hold on the history moves to, is past every write it took.
     */
    public void testATakeCappedAtItsIdsCarriesTheOldestWrites() {
        InfinoEngine.Batch batch = new InfinoEngine.Batch();
        batch.add("a", InfinoEngine.Base.ABSENT, write(1, "{}"));
        batch.add("b", InfinoEngine.Base.ABSENT, write(2, "{}"));
        batch.add("c", InfinoEngine.Base.ABSENT, write(3, "{}"));
        batch.add("a", InfinoEngine.Base.ABSENT, write(9, "{}"));
        batch.add("d", InfinoEngine.Base.ABSENT, write(4, "{}"));

        InfinoEngine.Batch first = batch.take(Long.MAX_VALUE, 2, Long.MAX_VALUE);
        assertEquals(List.of("a", "b"), List.copyOf(first.entries.keySet()));
        assertEquals("a's newer write stays", 1, first.entries.get("a").versions.size());
        assertEquals(2L, highestSeq(first));
        assertEquals(3L, batch.lowestSeq());
        assertEquals(InfinoEngine.Base.PRESENT, batch.entries.get("a").base);

        InfinoEngine.Batch second = batch.take(Long.MAX_VALUE, 2, Long.MAX_VALUE);
        assertEquals(List.of("c", "d"), List.copyOf(second.entries.keySet()));
        assertEquals(9L, batch.lowestSeq());

        InfinoEngine.Batch last = batch.take(Long.MAX_VALUE, 2, Long.MAX_VALUE);
        assertEquals(List.of("a"), List.copyOf(last.entries.keySet()));
        assertTrue(batch.isEmpty());
    }

    /** An id's writes in one take go together, oldest first, and count once against the cap. */
    public void testATakeCountsAnIdWrittenSeveralTimesOnce() {
        InfinoEngine.Batch batch = new InfinoEngine.Batch();
        batch.add("a", InfinoEngine.Base.ABSENT, write(1, "{}"));
        batch.add("a", InfinoEngine.Base.ABSENT, write(2, "{}"));
        batch.add("a", InfinoEngine.Base.ABSENT, write(3, null));
        batch.add("b", InfinoEngine.Base.ABSENT, write(4, "{}"));
        batch.add("c", InfinoEngine.Base.ABSENT, write(5, "{}"));

        InfinoEngine.Batch taken = batch.take(Long.MAX_VALUE, 2, Long.MAX_VALUE);
        assertEquals(List.of("a", "b"), List.copyOf(taken.entries.keySet()));
        assertEquals(List.of(1L, 2L, 3L), taken.entries.get("a").versions.stream().map(InfinoEngine.Version::seq).toList());
        assertEquals(4, taken.size());
        assertEquals(List.of("c"), List.copyOf(batch.entries.keySet()));
        assertEquals(1, batch.size());
    }

    /**
     * A take leaves an id's writes past {@code through}, and the writes of the
     * id it left stand on what the taken ones leave in the table; the cap
     * counts only what a commit through it carries.
     */
    public void testATakeLeavesAnIdsWritesPastThrough() {
        InfinoEngine.Batch batch = new InfinoEngine.Batch();
        batch.add("a", InfinoEngine.Base.ABSENT, gated(3, null));
        batch.add("a", InfinoEngine.Base.ABSENT, gated(8, "{}"));
        batch.add("b", InfinoEngine.Base.ABSENT, gated(4, "{}"));
        batch.add("c", InfinoEngine.Base.ABSENT, gated(7, "{}"));

        InfinoEngine.Batch taken = batch.take(5, 2, Long.MAX_VALUE);
        assertEquals(List.of("a", "b"), List.copyOf(taken.entries.keySet()));
        assertEquals(List.of(3L), taken.entries.get("a").versions.stream().map(InfinoEngine.Version::seq).toList());
        assertEquals(List.of("a", "c"), List.copyOf(batch.entries.keySet()));
        assertEquals("a delete was taken", InfinoEngine.Base.ABSENT, batch.entries.get("a").base);
        assertFalse(batch.anyTakenBy(5));
        assertTrue(batch.anyTakenBy(7));
    }

    /**
     * A write a take may carry, but that waits behind an older write of its
     * id the take may not carry yet, is not taken: the batch has nothing a
     * commit through {@code through} takes, and says so. When it said
     * otherwise, the commit loop took the same empty batch again and again
     * while holding the commit lock, and a shard's new primary after a move
     * never committed again.
     */
    public void testAWriteWaitingBehindOneNotYetTakenLeavesNothingToTake() {
        InfinoEngine.Batch batch = new InfinoEngine.Batch();
        batch.add("a", InfinoEngine.Base.ABSENT, gated(8, "{}"));
        batch.add("a", InfinoEngine.Base.ABSENT, write(9, "{}"));

        assertTrue(batch.take(5, 2, Long.MAX_VALUE).isEmpty());
        assertFalse("nothing a commit through 5 takes", batch.anyTakenBy(5));
        assertTrue(batch.anyTakenBy(8));
        assertEquals(List.of(8L, 9L), batch.take(8, 2, Long.MAX_VALUE).entries.get("a").versions.stream().map(InfinoEngine.Version::seq).toList());
        assertTrue(batch.isEmpty());
    }

    /**
     * An older write of an id that arrives after a newer one (a recovery
     * replaying an operation a live write overtook) does not become the
     * id's latest: a commit writes the newest operation, and a replayed
     * delete does not remove a document a later write put back.
     */
    public void testAnOlderWriteArrivingLateDoesNotBecomeTheLatest() {
        InfinoEngine.Batch batch = new InfinoEngine.Batch();
        batch.add("a", InfinoEngine.Base.PRESENT, gated(8, "{\"v\":8}"));
        batch.add("a", InfinoEngine.Base.PRESENT, write(3, null));

        assertEquals(8L, batch.latest("a").seq());
        assertEquals("{\"v\":8}", batch.latest("a").source());
        assertTrue("the replay may go first", batch.anyTakenBy(5));
        InfinoEngine.Batch first = batch.take(5, 2, Long.MAX_VALUE);
        assertEquals(List.of(3L), first.entries.get("a").versions.stream().map(InfinoEngine.Version::seq).toList());
        assertEquals(8L, batch.latest("a").seq());

        InfinoEngine.Batch failed = new InfinoEngine.Batch();
        failed.add("a", InfinoEngine.Base.PRESENT, write(3, null));
        batch.putBack(failed);
        assertEquals(List.of(3L, 8L), batch.entries.get("a").versions.stream().map(InfinoEngine.Version::seq).toList());
    }

    /**
     * A write that goes ahead of an id's waiting writes leaves what the table
     * holds before it unknown: the entry's base was read for a later write,
     * and trusting it (an absent row, say) would append a second row where
     * the table already holds one. The commit looks the row up instead. A
     * write that goes after them keeps the base.
     */
    public void testAWriteGoingAheadOfAnIdsWritesLeavesItsBaseUnknown() {
        InfinoEngine.Batch batch = new InfinoEngine.Batch();
        batch.add("a", InfinoEngine.Base.ABSENT, gated(8, "{}"));
        batch.add("a", InfinoEngine.Base.PRESENT, write(3, "{}"));
        assertEquals(InfinoEngine.Base.UNKNOWN, batch.entries.get("a").base);

        batch.add("b", InfinoEngine.Base.ABSENT, gated(4, "{}"));
        batch.add("b", InfinoEngine.Base.PRESENT, gated(9, "{}"));
        assertEquals(InfinoEngine.Base.ABSENT, batch.entries.get("b").base);

        InfinoEngine.Batch open = new InfinoEngine.Batch();
        open.add("c", InfinoEngine.Base.PRESENT, gated(5, "{}"));
        InfinoEngine.Batch failed = new InfinoEngine.Batch();
        failed.add("c", InfinoEngine.Base.ABSENT, gated(7, "{}"));
        open.putBack(failed, false);
        assertEquals(List.of(5L, 7L), open.entries.get("c").versions.stream().map(InfinoEngine.Version::seq).toList());
        assertEquals(InfinoEngine.Base.UNKNOWN, open.entries.get("c").base);
    }

    /** A take stops once it carries about the bytes asked for, with one write at least. */
    public void testATakeIsCappedAtItsBytes() {
        InfinoEngine.Batch batch = new InfinoEngine.Batch();
        batch.add("a", InfinoEngine.Base.ABSENT, write(1, "0123456789"));
        batch.add("b", InfinoEngine.Base.ABSENT, write(2, "0123456789"));
        batch.add("c", InfinoEngine.Base.ABSENT, write(3, "0123456789"));

        assertEquals(List.of("a"), List.copyOf(batch.take(Long.MAX_VALUE, Integer.MAX_VALUE, 1).entries.keySet()));
        InfinoEngine.Batch taken = batch.take(Long.MAX_VALUE, Integer.MAX_VALUE, 15);
        assertEquals(List.of("b", "c"), List.copyOf(taken.entries.keySet()));
        assertEquals(20L, taken.bytes);
        assertTrue(batch.isEmpty());
    }

    /**
     * A failure is the hosted service not answering when the bridge marks it
     * so, whatever status it carries: a refused or broken connection and a
     * request past its deadline as well as a 502, 503 or 504. Wrapped, too.
     * A failure without the mark is not, a 503 included.
     */
    public void testAServiceIsUnansweredByTheBridgesMarkNotByStatus() {
        for (RestStatus status : List.of(
            RestStatus.INTERNAL_SERVER_ERROR,
            RestStatus.BAD_GATEWAY,
            RestStatus.SERVICE_UNAVAILABLE,
            RestStatus.GATEWAY_TIMEOUT
        )) {
            assertTrue(status.name(), InfinoEngine.unanswered(new InfinoNative.InfinoException("no answer", status, true)));
            assertFalse(status.name(), InfinoEngine.unanswered(new InfinoNative.InfinoException("refused", status)));
        }
        assertTrue(InfinoEngine.unanswered(new IllegalStateException("wrapped", new InfinoNative.InfinoException("x", RestStatus.SERVICE_UNAVAILABLE, true))));
        assertTrue("a 429 for the account's request rate", InfinoEngine.unanswered(new InfinoNative.InfinoException("rate", RestStatus.TOO_MANY_REQUESTS)));
        assertFalse(InfinoEngine.unanswered(new IllegalStateException("the bridge could not prepare a batch")));
    }

    /**
     * A refused connection reaches the engine as the bridge reports it, an
     * error marked {@code unavailable}: the commit keeps its batch and says
     * the service did not answer, so a replay waits rather than stops. Any
     * other failure of the append is thrown, and is no outage.
     */
    public void testARefusedConnectionIsAnUnansweredCommitNotARefusal() {
        String refused = "{\"error\":\"the hosted service could not be reached or did not answer in time; try again later: "
            + "append: transport error: Connection Failed: Connect error: Connection refused (os error 111)\",\"unavailable\":true,\"status\":503}";
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_append_prepared" -> string(refused);
            default -> null;
        }));
        try {
            InfinoEngine.Batch batch = new InfinoEngine.Batch();
            batch.add("a", InfinoEngine.Base.ABSENT, write(0, "{}"));
            InfinoEngine.Written w = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);
            assertEquals(Set.of("a"), w.retry().entries.keySet());
            assertTrue(w.unavailable(), w.unavailable().contains("Connection refused"));
        } finally {
            InfinoNative.useLib(null);
        }
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_append_prepared" -> string("{\"error\":\"append: server returned 413: too large\",\"status\":413}");
            default -> null;
        }));
        try {
            InfinoEngine.Batch batch = new InfinoEngine.Batch();
            batch.add("a", InfinoEngine.Base.ABSENT, write(0, "{}"));
            InfinoNative.InfinoException e = expectThrows(
                InfinoNative.InfinoException.class,
                () -> InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null)
            );
            assertFalse(InfinoEngine.unanswered(e));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * The lookup ahead of a commit (a replay's writes, whose rows the table
     * may hold already) is the first call a commit makes. When the hosted
     * service does not answer it, the bridge marks the read
     * {@code unavailable} as it marks a write, so the commit keeps its batch
     * and says why rather than throwing: a recovery that throws there fails
     * the shard. Nothing is prepared or appended.
     */
    public void testALookupTheServiceDidNotAnswerKeepsTheBatch() {
        String refused = "{\"error\":\"the hosted service could not be reached or did not answer in time; try again later: "
            + "query_sql: transport error: Connection Failed: Connect error: Connection refused (os error 111)\",\"unavailable\":true,\"status\":503}";
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with" -> new Memory(1);
            case "infino_stored" -> string(refused);
            case "infino_prepare_batch_meta", "infino_append_prepared" -> throw new AssertionError("a write after a lookup that was not answered");
            default -> null;
        }));
        try {
            InfinoEngine.Batch batch = new InfinoEngine.Batch();
            batch.add("a", InfinoEngine.Base.UNKNOWN, write(0, "{}"));
            batch.add("b", InfinoEngine.Base.UNKNOWN, write(1, "{}"));
            InfinoEngine.Written w = InfinoEngine.write("t", 1, batch, held -> {}, () -> {}, (id, v) -> null);
            assertEquals(Set.of("a", "b"), w.retry().entries.keySet());
            assertTrue(w.unavailable(), w.unavailable().contains("Connection refused"));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * While commits stall, a full batch commits after each wait; past the
     * bound it commits at once until the replay is held there.
     */
    public void testAFullBatchPastTheBoundCommitsAtOnceUntilTheReplayIsHeld() {
        AtomicLong clock = new AtomicLong();
        InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(clock::get, clock::addAndGet);
        assertTrue(stalls.fullBatchMayCommit(false));
        stalls.noteStall(true, "no answer");
        assertFalse(stalls.fullBatchMayCommit(false));
        assertTrue("past the bound after one stall", stalls.fullBatchMayCommit(true));
        stalls.noteStall(true, "no answer");
        assertFalse("held from the second stall", stalls.fullBatchMayCommit(true));
        clock.addAndGet(InfinoEngine.stallBackoffNanos(2));
        assertTrue(stalls.fullBatchMayCommit(false));
        stalls.noteProgress();
        assertEquals(0, stalls.count());
        assertTrue(stalls.fullBatchMayCommit(false));
    }

    /**
     * A replay whose commits the hosted service does not answer waits at the
     * bound, tries again after each wait, and once the service answers goes
     * on to the end: the shard recovers by itself. Its writes never pass the
     * bound by more than one operation.
     */
    public void testAReplayWaitsOutAServiceThatDoesNotAnswerAndGoesOn() {
        FakeReplay replay = new FakeReplay(UNANSWERED_COMMITS, false);
        long ops = 3 * BOUND;
        replay.run(ops);
        assertEquals(ops, replay.added);
        assertEquals("every commit the service did not answer, then the one it took, then the rest", 0, replay.unansweredLeft);
        assertTrue("it waited on its own thread", replay.parks > 0);
        assertTrue("the backoff passed between tries", replay.clock.get() >= InfinoEngine.stallBackoffNanos(1));
        assertTrue("held at the bound: " + replay.most, replay.most <= BOUND + 1);
    }

    /**
     * The same when a commit throws a failure the bridge marks
     * {@code unavailable}, whatever its status (a refused connection carries
     * none of 502, 503 or 504): it is noted as unanswered, and the replay
     * waits and goes on.
     */
    public void testAReplayWaitsWhenACommitFailsMarkedUnavailable() {
        FakeReplay replay = new FakeReplay(UNANSWERED_COMMITS, false);
        replay.throwsUnanswered = true;
        long ops = 3 * BOUND;
        replay.run(ops);
        assertEquals(ops, replay.added);
        assertEquals(0, replay.unansweredLeft);
        assertTrue("it waited on its own thread", replay.parks > 0);
        assertTrue("held at the bound: " + replay.most, replay.most <= BOUND + 1);
    }

    /**
     * A document an append did not take tells the client to send it again
     * when the hosted service turned it away for the rate (429) or could not
     * serve it (502, 503, 504), or the engine had no room for it in the
     * node's memory budget (429); a refusal of the document does not.
     */
    public void testADocumentTurnedAwayForNowHasARetryStatus() {
        assertEquals(RestStatus.TOO_MANY_REQUESTS, InfinoEngine.retryStatus(failure(RATE_LIMITED, false)));
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, InfinoEngine.retryStatus(failure("append: server returned 504: gateway timeout", false)));
        assertNull(InfinoEngine.retryStatus(failure("append: server returned 400: update error: bad value", false)));
        assertNull("refused for what it carries", InfinoEngine.retryStatus(failure(RATE_LIMITED, true)));
        assertNull(InfinoEngine.retryStatus(failure("the table refused it", false)));
        // The hosted service answers a full account 403, but takes the write once there is space.
        assertEquals(
            RestStatus.TOO_MANY_REQUESTS,
            InfinoEngine.retryStatus(failure(InfinoNative.ACCOUNT_FULL + ": append: server returned 403: account row limit reached", false))
        );
        // The status the bridge sets wins over the reason's text: a memory-budget refusal carries no service status in its reason.
        InfinoNative.PreparedFailure overBudget = new InfinoNative.PreparedFailure(
            0,
            0,
            "during ingest, over connection memory budget: requested 900 B with 200 B in use of a 1000 B limit",
            false,
            RestStatus.TOO_MANY_REQUESTS,
            false,
            true,
            false
        );
        assertEquals(RestStatus.TOO_MANY_REQUESTS, InfinoEngine.retryStatus(overBudget));
        // A document the hosted service could not re-type has a status from the bridge, but is not turned away for now.
        InfinoNative.PreparedFailure stale = new InfinoNative.PreparedFailure(0, 0, "stale schema", false, RestStatus.SERVICE_UNAVAILABLE, true, false, false);
        assertNull(InfinoEngine.retryStatus(stale));
    }

    /**
     * Only the hosted service's request rate backs commits off as a rate; a
     * budget refusal pauses them for room, unless the document can never fit,
     * which no pause lets in.
     */
    public void testABudgetRefusalPausesForRoomAndNotForTheRate() {
        InfinoNative.PreparedFailure rate = new InfinoNative.PreparedFailure(0, 0, RATE_LIMITED, false, RestStatus.TOO_MANY_REQUESTS, false, false, false);
        InfinoNative.PreparedFailure room = new InfinoNative.PreparedFailure(0, 0, "over budget", false, RestStatus.TOO_MANY_REQUESTS, false, true, false);
        InfinoNative.PreparedFailure never = new InfinoNative.PreparedFailure(0, 0, "alone over budget", false, RestStatus.TOO_MANY_REQUESTS, false, true, true);
        assertTrue(InfinoEngine.forTheRate(rate));
        assertFalse(InfinoEngine.forRoom(rate));
        assertFalse(InfinoEngine.forTheRate(room));
        assertTrue(InfinoEngine.forRoom(room));
        assertFalse(InfinoEngine.forTheRate(never));
        assertFalse(InfinoEngine.forRoom(never));
    }

    /**
     * A held replay whose commits are held back by a pause, making no call,
     * waits between tries instead of calling them in a loop.
     */
    public void testAHeldReplayWaitsWhileItsCommitsArePaused() {
        AtomicLong clock = new AtomicLong();
        AtomicInteger parks = new AtomicInteger();
        InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(clock::get, nanos -> {
            parks.incrementAndGet();
            clock.addAndGet(nanos);
        });
        stalls.noteStall(true, "no room");
        stalls.noteStall(true, "no room");
        AtomicInteger tries = new AtomicInteger();
        List<Integer> parksAtTry = new ArrayList<>();
        InfinoEngine.Replay replay = new InfinoEngine.Replay() {
            @Override
            public String name() {
                return "a paused replay";
            }

            @Override
            public String backlog() {
                return "many writes";
            }

            @Override
            public void commit() {
                // Paused for the first ten tries: no call, nothing noted.
                parksAtTry.add(parks.get());
                if (tries.incrementAndGet() > 10) {
                    stalls.noteProgress();
                }
            }

            @Override
            public boolean closing() {
                return false;
            }
        };
        stalls.hold(replay);
        assertEquals(11, tries.get());
        for (int i = 1; i < parksAtTry.size(); i++) {
            assertTrue("it waited between paused tries: " + parksAtTry, parksAtTry.get(i) > parksAtTry.get(i - 1));
        }
    }

    /**
     * A replay whose appends the hosted service turns away document by
     * document for the account's request rate (every document a 429, none
     * written) waits at the bound as it waits out an outage, and goes on once
     * appends land, rather than stopping: the commit counts as one the
     * service did not take ({@link InfinoEngine#noteCommit}), not as a table
     * that refuses the writes.
     */
    public void testAReplayWhoseAppendsAre429PerDocumentWaitsAndGoesOn() {
        AtomicInteger appends = new AtomicInteger();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch_meta" -> new Memory(1);
            case "infino_append_prepared" -> appends.incrementAndGet() <= UNANSWERED_COMMITS
                ? string(
                    "{\"ok\":0,\"failed\":[{\"b\":0,\"i\":0,\"reason\":\"" + RATE_LIMITED_JSON + "\",\"permanent\":false},"
                        + "{\"b\":0,\"i\":1,\"reason\":\"" + RATE_LIMITED_JSON + "\",\"permanent\":false}]}"
                )
                : string("{\"ok\":2,\"failed\":[]}");
            default -> null;
        }));
        try {
            AtomicLong clock = new AtomicLong();
            AtomicInteger parks = new AtomicInteger();
            InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(clock::get, nanos -> {
                parks.incrementAndGet();
                clock.addAndGet(nanos);
            });
            AtomicLong waiting = new AtomicLong();
            InfinoEngine.Replay replay = new InfinoEngine.Replay() {
                @Override
                public String name() {
                    return "replaying a test history";
                }

                @Override
                public String backlog() {
                    return InfinoEngine.pastBound(waiting.get(), 0) ? waiting.get() + " writes" : null;
                }

                @Override
                public void commit() {
                    // Two documents stand for the batch a commit carries.
                    InfinoEngine.Batch sent = new InfinoEngine.Batch();
                    sent.add("a", InfinoEngine.Base.ABSENT, write(0, "{}"));
                    sent.add("b", InfinoEngine.Base.ABSENT, write(1, "{}"));
                    InfinoEngine.Written w = InfinoEngine.write("t", 1, sent, held -> {}, () -> {}, (id, v) -> null);
                    InfinoEngine.noteCommit(stalls, sent, w.retry(), w.unavailable(), 0);
                    if (w.retry().isEmpty()) {
                        waiting.addAndGet(-Math.min(waiting.get(), BATCH_DOCS));
                    }
                }

                @Override
                public boolean closing() {
                    return false;
                }
            };
            long most = 0;
            for (long op = 0; op < 3 * BOUND; op++) {
                most = Math.max(most, waiting.incrementAndGet());
                stalls.hold(replay);
                if (waiting.get() >= BATCH_DOCS && stalls.fullBatchMayCommit(InfinoEngine.pastBound(waiting.get(), 0))) {
                    replay.commit();
                }
            }
            assertTrue("every turned-away commit, then those that landed: " + appends.get(), appends.get() > UNANSWERED_COMMITS);
            assertTrue("it waited on its own thread", parks.get() > 0);
            assertTrue("held at the bound: " + most, most <= BOUND + 1);
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /** The reason a document turned away for the account's request rate carries. */
    private static final String RATE_LIMITED = "append: server returned 429: {\"error\":\"rate limit exceeded\"}";
    /** {@link #RATE_LIMITED} inside a JSON string. */
    private static final String RATE_LIMITED_JSON = RATE_LIMITED.replace("\"", "\\\"");

    /** A document an append did not take, with {@code reason}. */
    private static InfinoNative.PreparedFailure failure(String reason, boolean permanent) {
        return new InfinoNative.PreparedFailure(0, 0, reason, permanent, null, false, false, false);
    }

    /** A replay waiting for the hosted service stops once the engine closes. */
    public void testAReplayWaitingForTheServiceStopsWhenTheEngineCloses() {
        FakeReplay replay = new FakeReplay(Integer.MAX_VALUE, false);
        replay.closeAfterParks = 3;
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> replay.run(3 * BOUND));
        assertTrue(e.getMessage(), e.getMessage().contains("the engine is closing"));
        assertEquals(3, replay.parks);
        assertTrue(replay.most <= BOUND + 1);
    }

    /**
     * A replay whose writes the table refuses stops at the bound with the
     * table's reason, in the first backoff window too: it does not go on
     * adding until a second commit after the wait.
     */
    public void testAReplayTheTableRefusesStopsAtTheBound() {
        FakeReplay replay = new FakeReplay(0, true);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> replay.run(3 * BOUND));
        assertTrue(e.getMessage(), e.getMessage().contains("took none of its writes (the table refused them)"));
        assertTrue("stopped at the bound: " + replay.most, replay.most <= BOUND + 1);
        assertEquals("it never waited", 0, replay.parks);
    }

    /**
     * A commit of a fill ({@link InfinoEngine#fillCommit}) alone: whether the
     * hosted service does not answer or the table refuses the writes, it
     * neither sleeps nor throws, and it backs off: once two commits have
     * stalled (here the clock does not move), it commits no more, and the
     * writes stay in the batch. Whether the fill then waits or stops is
     * {@link InfinoEngine#writeHistory}'s (see
     * {@link #testAHistoryFillsCapCountsTheTimeItsCommitsTake} and
     * {@link #testAHistoryFillStopsAtOnceOnAFailureThatDoesNotPass}). A
     * recovery held in the same state stops.
     */
    public void testAFillCommitBacksOffWithoutSleepingOrThrowingWhileTheTableTakesNothing() {
        for (boolean refuses : new boolean[] { false, true }) {
            AtomicLong clock = new AtomicLong();
            InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(clock::get, n -> fail("a fill slept"));
            AtomicLong waiting = new AtomicLong();
            AtomicLong commits = new AtomicLong();
            List<RuntimeException> failures = new ArrayList<>();
            BooleanSupplier commit = () -> {
                commits.incrementAndGet();
                if (refuses) {
                    stalls.noteStall(false, "the table refused them");
                    throw new IllegalStateException("the table refused them");
                }
                stalls.noteStall(true, "the hosted service did not answer");
                return false;
            };
            long ops = 3 * BOUND;
            for (long op = 0; op < ops; op++) {
                if (waiting.incrementAndGet() % BATCH_DOCS == 0) {
                    InfinoEngine.fillCommit(stalls, () -> InfinoEngine.pastBound(waiting.get(), 0), commit, failures::add);
                }
            }
            InfinoEngine.fillCommit(stalls, () -> InfinoEngine.pastBound(waiting.get(), 0), commit, failures::add);
            assertEquals("every write is added to the batch", ops, waiting.get());
            assertEquals("backed off after two stalls", 2, commits.get());
            assertEquals(refuses ? 2 : 0, failures.size());

            FakeReplay recovery = new FakeReplay(0, true);
            expectThrows(IllegalStateException.class, () -> recovery.run(3 * BOUND));
        }
    }

    /** A fill commits as often as full batches ask while the table takes its commits. */
    public void testAFillCommitsEachFullBatchWhileTheTableTakesThem() {
        InfinoEngine.Stalls stalls = new InfinoEngine.Stalls(System::nanoTime, n -> fail("a fill slept"));
        AtomicLong commits = new AtomicLong();
        for (int i = 0; i < 5; i++) {
            InfinoEngine.fillCommit(stalls, () -> false, () -> {
                commits.incrementAndGet();
                stalls.noteProgress();
                return true;
            }, e -> fail(e.getMessage()));
        }
        assertEquals(5, commits.get());
    }

    /** A write of operation {@code seq} that is not gated: a replay's; {@code source} null for a delete. */
    private static InfinoEngine.Version write(long seq, String source) {
        return new InfinoEngine.Version(seq, false, source, null, -1L, List.of());
    }

    /** A primary's write of operation {@code seq}, which waits for the copies to hold it. */
    private static InfinoEngine.Version gated(long seq, String source) {
        return new InfinoEngine.Version(seq, true, source, null, -1L, List.of());
    }

    private static long highestSeq(InfinoEngine.Batch batch) {
        return batch.entries.values().stream().flatMap(e -> e.versions.stream()).mapToLong(InfinoEngine.Version::seq).max().orElseThrow();
    }

    /**
     * A replay that adds one write per operation and commits as the engine's
     * does: it is held after each write, and a full batch commits when the
     * stalls let it. A commit carries one batch's worth. The hosted service
     * leaves the first {@code unansweredLeft} commits unanswered; a table
     * that {@code refuses} takes none of them. The clock moves only while it
     * sleeps.
     */
    private static final class FakeReplay implements InfinoEngine.Replay {
        final AtomicLong clock = new AtomicLong();
        final InfinoEngine.Stalls stalls;
        final boolean refuses;
        boolean throwsUnanswered = false;
        int unansweredLeft;
        int closeAfterParks = Integer.MAX_VALUE;
        int parks = 0;
        long waiting = 0;
        long added = 0;
        long most = 0;

        FakeReplay(int unanswered, boolean refuses) {
            this.unansweredLeft = unanswered;
            this.refuses = refuses;
            this.stalls = new InfinoEngine.Stalls(clock::get, nanos -> {
                parks++;
                clock.addAndGet(nanos);
            });
        }

        void run(long ops) {
            for (long op = 0; op < ops; op++) {
                waiting++;
                added++;
                most = Math.max(most, waiting);
                stalls.hold(this);
                if (waiting >= BATCH_DOCS && stalls.fullBatchMayCommit(InfinoEngine.pastBound(waiting, 0))) {
                    try {
                        commit();
                    } catch (RuntimeException e) {
                        // kept for the next commit, as the engine keeps its batch
                    }
                }
            }
        }

        @Override
        public String name() {
            return "replaying a test history";
        }

        @Override
        public String backlog() {
            return InfinoEngine.pastBound(waiting, 0) ? waiting + " writes" : null;
        }

        @Override
        public void commit() {
            if (refuses) {
                stalls.noteStall(false, "the table refused them");
                return;
            }
            if (unansweredLeft > 0) {
                unansweredLeft--;
                if (throwsUnanswered) {
                    // As the engine's commit notes a failure it throws: by the bridge's mark.
                    InfinoNative.InfinoException e = new InfinoNative.InfinoException(
                        "transport error: Connection refused",
                        RestStatus.INTERNAL_SERVER_ERROR,
                        true
                    );
                    stalls.noteStall(InfinoEngine.unanswered(e), e.getMessage());
                    throw e;
                }
                // As the engine's commit does: the batch comes back, and the stall is noted as unanswered.
                stalls.noteStall(true, "the hosted service did not answer: transport error: Connection refused");
                return;
            }
            waiting -= Math.min(waiting, BATCH_DOCS);
            stalls.noteProgress();
        }

        @Override
        public boolean closing() {
            return parks >= closeAfterParks;
        }
    }
}

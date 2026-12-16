/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.lucene.index.NoMergePolicy;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.index.engine.EngineConfig;
import org.opensearch.index.engine.EngineTestCase;
import org.opensearch.index.mapper.ParsedDocument;
import org.opensearch.index.seqno.SequenceNumbers;
import org.opensearch.index.store.Store;
import org.opensearch.index.translog.Translog;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A shard-mode engine on the node's own storage, with a document that
 * alone needs more than the memory budget allows after OpenSearch
 * acknowledged it, as when the budget is lowered: the other writes land,
 * later commits do not send it again, and when the engine opens again its
 * replay sets it aside again rather than stopping.
 *
 * <p>The budget's smallest bound is far more than a test document needs, so
 * the bridge's answer for such a document is played by a stand-in for the
 * library: every other row of an append reaches the real one.
 */
public class InfinoEngineSetAsideTests extends EngineTestCase {

    /** The id of the document that never fits. */
    private static final String BIG = "big";

    private NeverFits lib;
    private Store store;
    private Path translog;
    private InfinoEngine infino;
    private String table;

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
        // The test framework's random term may not fit the epoch the engine takes its table over at.
        primaryTerm.set(InfinoEngineFenceTests.FIRST_TERM);
        lib = new NeverFits(InfinoNative.lib());
        InfinoNative.useLib(lib.lib());
        // On disk: a replay replaces the rows a commit wrote before, which takes durable storage.
        String data = "file://" + createTempDir().toAbsolutePath();
        InfinoNative.configure(new InfinoNative.Target(data, null, false, data));
        InfinoEngine.copyOf(shardId, TestShardRouting.newShardRouting(shardId, "node", true, ShardRoutingState.STARTED));
        store = createStore();
        translog = createTempDir();
        store.createEmpty(defaultSettings.getIndexVersionCreated().luceneVersion);
        String translogUuid = Translog.createEmptyTranslog(translog, SequenceNumbers.NO_OPS_PERFORMED, shardId, primaryTerm.get());
        store.associateIndexWithNewTranslog(translogUuid);
        infino = open();
        table = InfinoPlugin.tables().ensure(defaultSettings.getIndexMetadata(), shardId.id());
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
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
            super.tearDown();
        }
    }

    /** An engine on the shard's store and translog, its translog replayed. */
    private InfinoEngine open() throws Exception {
        // Not the shard's replication tracker: a commit takes what this copy has synced.
        EngineConfig config = config(defaultSettings, store, translog, NoMergePolicy.INSTANCE, null, null, () -> Long.MAX_VALUE);
        InfinoEngine engine = new InfinoEngine(config);
        engine.translogManager().recoverFromTranslog(createTranslogHandler(defaultSettings, engine), engine.getProcessedLocalCheckpoint(), Long.MAX_VALUE);
        return engine;
    }

    /** Index {@code id} as the primary, acknowledged once its sync commits. */
    private void write(String id) throws Exception {
        ParsedDocument doc = testParsedDocument(id, null, testDocumentWithTextField(), new BytesArray("{\"n\":1}"), null);
        infino.index(indexForDoc(doc));
        infino.commitBeforeSync();
    }

    /**
     * Make the documents the engine holds set aside, and those replaced but
     * not yet landed, count {@code bytes} each, as many large ones would. A
     * commit that sets one aside counts them again, so set it before each write.
     */
    private void setAsideBytes(long bytes) {
        infino.parked.bytes = bytes;
        infino.superseded.bytes = bytes;
    }

    /** What the engine reports waiting for a commit past its bound, null within it: what refuses writes and holds a replay or fill. */
    private String backlog() {
        return infino.backlog();
    }

    /**
     * The shard keeps its history from a document set aside, then, once a
     * newer write replaces it, from the one replaced until that write lands;
     * a fill from the history skips the document's operation while it is
     * set aside.
     */
    public void testTheHistoryIsKeptFromADocumentSetAsideUntilItsReplacementLands() throws Exception {
        write(BIG);
        long big = infino.parked.lowestSeq();
        write("a");
        InfinoEngine.Batch none = new InfinoEngine.Batch();
        long through = infino.getProcessedLocalCheckpoint();
        assertTrue(through > big);
        assertEquals("kept from the document set aside", big - 1, infino.historyThrough(through, none));

        Translog.Index again = new Translog.Index(BIG, big, primaryTerm.get(), "{\"n\":1}".getBytes(StandardCharsets.UTF_8));
        assertEquals("the fill skips it while it is set aside", InfinoEngine.Added.SKIPPED, infino.addFromHistory(again, null));
        assertEquals(big, infino.parked.lowestSeq());

        lib.neverFits = false; // the new version fits
        ParsedDocument replacing = testParsedDocument(BIG, null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null);
        infino.index(indexForDoc(replacing));
        assertTrue(infino.parked.isEmpty());
        assertEquals(Set.of(BIG), infino.superseded.entries.keySet());
        assertEquals("kept from the one replaced until its replacement lands", big - 1, infino.historyThrough(infino.getProcessedLocalCheckpoint(), none));

        infino.commitBeforeSync();
        assertTrue("the replacement landed", infino.superseded.isEmpty());
        through = infino.getProcessedLocalCheckpoint();
        assertEquals("nothing holds the history back", through, infino.historyThrough(through, none));
    }

    /**
     * Documents set aside are held until the engine opens again, so however
     * many bytes they hold they refuse no write: another id's, the one that
     * replaces a document set aside, or the one that deletes it.
     */
    public void testDocumentsSetAsideRefuseNoWriteHoweverLarge() throws Exception {
        write(BIG);
        assertNotNull(InfinoEngine.pending(table, BIG));
        setAsideBytes(1L << 40);
        assertNull("set-aside bytes are no backlog", backlog());

        write("a");
        assertEquals(Set.of("a"), InfinoNative.existingOsidsLatest(table, List.of("a")));

        lib.neverFits = false; // the new version fits
        setAsideBytes(1L << 40);
        write(BIG);
        assertEquals("the replacing write lands", Set.of(BIG), InfinoNative.existingOsidsLatest(table, List.of(BIG)));
        assertNull("nothing is set aside any more", InfinoEngine.pending(table, BIG));

        lib.neverFits = true;
        ParsedDocument again = testParsedDocument(BIG, null, testDocumentWithTextField(), new BytesArray("{\"n\":2}"), null);
        infino.index(indexForDoc(again));
        infino.commitBeforeSync();
        assertNotNull("set aside again", InfinoEngine.pending(table, BIG));
        setAsideBytes(1L << 40);
        infino.delete(new org.opensearch.index.engine.Engine.Delete(BIG, newUid(BIG), primaryTerm.get()));
        infino.commitBeforeSync();
        assertTrue("the delete lands", InfinoNative.existingOsidsLatest(table, List.of(BIG)).isEmpty());
        assertNull(InfinoEngine.pending(table, BIG));
    }

    public void testADocumentThatNeverFitsIsSetAsideAndSetAsideAgainOnReopen() throws Exception {
        write(BIG);
        assertEquals("tried once", 1, lib.sends.get());
        assertNotNull("set aside, a get by id still finds it", InfinoEngine.pending(table, BIG));
        assertTrue("not in the table", InfinoNative.existingOsidsLatest(table, List.of(BIG)).isEmpty());

        write("a");
        write("b");
        infino.refresh("test");
        infino.refresh("test");
        assertEquals("the other writes land", Set.of("a", "b"), InfinoNative.existingOsidsLatest(table, List.of("a", "b", BIG)));
        assertEquals("no later commit or refresh sends it again", 1, lib.sends.get());
        assertNotNull(InfinoEngine.pending(table, BIG));

        // A restart: the translog, never flushed, is replayed into a new engine.
        infino.close();
        infino = open();
        infino.refresh("test");
        assertEquals("the reopen's replay tried it once more", 2, lib.sends.get());
        assertNotNull("set aside again", InfinoEngine.pending(table, BIG));
        assertEquals(Set.of("a", "b"), InfinoNative.existingOsidsLatest(table, List.of("a", "b", BIG)));
        write("c");
        assertEquals("the shard goes on", Set.of("c"), InfinoNative.existingOsidsLatest(table, List.of("c")));
        assertEquals(2, lib.sends.get());
    }

    /**
     * The library, but an append's row of {@link #BIG} is answered as the
     * bridge answers a document that alone needs more than the budget
     * allows, and the other rows of that append reach the real library.
     */
    static final class NeverFits implements InvocationHandler {
        private final InfinoLib real;
        /** The arguments each prepared batch was made with, by its address. */
        private final Map<Long, Object[]> prepared = new ConcurrentHashMap<>();
        /** How many appends carried {@link #BIG}. */
        final AtomicInteger sends = new AtomicInteger();
        /** Whether a row of {@link #BIG} never fits; a larger setting lets it in. */
        volatile boolean neverFits = true;

        NeverFits(InfinoLib real) {
            this.real = real;
        }

        InfinoLib lib() {
            return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            switch (method.getName()) {
                case "infino_free_string":
                    if (args[0] instanceof Memory) {
                        return null; // an answer of this stand-in's own
                    }
                    break;
                case "infino_prepare_batch_meta": {
                    Pointer p = (Pointer) call(method, args);
                    if (p != null) {
                        prepared.put(Pointer.nativeValue(p), args.clone());
                    }
                    return p;
                }
                case "infino_append_prepared":
                    return append(method, args);
                default:
                    break;
            }
            return call(method, args);
        }

        private Object append(Method method, Object[] args) throws Throwable {
            Pointer[] batches = (Pointer[]) args[2];
            assertEquals("the engine appends one prepared batch", 1, batches.length);
            Object[] made = prepared.remove(Pointer.nativeValue(batches[0]));
            int row = made == null ? -1 : ids(made).indexOf(BIG);
            if (row < 0 || neverFits == false) {
                return call(method, args);
            }
            sends.incrementAndGet();
            int count = (int) made[11];
            real.infino_free_prepared(batches[0]);
            int ok = 0;
            if (count > 1) {
                Object[] rest = without(made, row);
                Pointer p = real.infino_prepare_batch_meta(
                    (Pointer) rest[0],
                    (String) rest[1],
                    (byte[]) rest[2],
                    (long) rest[3],
                    (int[]) rest[4],
                    (int[]) rest[5],
                    (int[]) rest[6],
                    (long[]) rest[7],
                    (long[]) rest[8],
                    (long) rest[9],
                    (int[]) rest[10],
                    (int) rest[11]
                );
                Object[] appendArgs = args.clone();
                appendArgs[2] = new Pointer[] { p };
                Pointer answer = (Pointer) call(method, appendArgs);
                String text = answer.getString(0, StandardCharsets.UTF_8.name());
                real.infino_free_string(answer);
                assertTrue("the other rows land: " + text, text.contains("\"failed\":[]"));
                ok = count - 1;
            }
            return cString(
                "{\"ok\":"
                    + ok
                    + ",\"failed\":[{\"b\":0,\"i\":"
                    + row
                    + ",\"reason\":\"alone over the memory budget\",\"permanent\":false,\"status\":429,\"over_budget\":true,\"never_fits\":true}]}"
            );
        }

        /** The ids of a prepared batch's rows, from its packed buffer. */
        private static List<String> ids(Object[] made) {
            byte[] buf = (byte[]) made[2];
            int[] idEnds = (int[]) made[4];
            List<String> ids = new ArrayList<>(idEnds.length);
            int start = 0;
            for (int i = 0; i < idEnds.length; i++) {
                ids.add(new String(buf, start, idEnds[i] - start, StandardCharsets.UTF_8));
                start = rowEnd(made, i);
            }
            return ids;
        }

        /** Where row {@code i} of a packed buffer ends: after its id, source, routing and ignored paths. */
        private static int rowEnd(Object[] made, int i) {
            int end = ((int[]) made[5])[i];
            for (int k : new int[] { 6, 10 }) {
                int[] ends = (int[]) made[k];
                if (ends != null) {
                    end = Math.max(end, ends[i]);
                }
            }
            return end;
        }

        /** The arguments of a prepare of the same rows but {@code row}. */
        private static Object[] without(Object[] made, int row) {
            Object[] out = made.clone();
            byte[] buf = (byte[]) made[2];
            int start = row == 0 ? 0 : rowEnd(made, row - 1);
            int end = rowEnd(made, row);
            int len = end - start;
            byte[] rest = new byte[buf.length - len];
            System.arraycopy(buf, 0, rest, 0, start);
            System.arraycopy(buf, end, rest, start, buf.length - end);
            out[2] = rest;
            out[3] = (long) rest.length;
            for (int k : new int[] { 4, 5, 6, 10 }) {
                int[] ends = (int[]) made[k];
                if (ends == null) {
                    continue;
                }
                int[] kept = new int[ends.length - 1];
                for (int i = 0, j = 0; i < ends.length; i++) {
                    if (i != row) {
                        kept[j++] = i > row ? ends[i] - len : ends[i];
                    }
                }
                out[k] = kept;
            }
            for (int k : new int[] { 7, 8 }) {
                long[] values = (long[]) made[k];
                if (values == null) {
                    continue;
                }
                long[] kept = new long[values.length - 1];
                for (int i = 0, j = 0; i < values.length; i++) {
                    if (i != row) {
                        kept[j++] = values[i];
                    }
                }
                out[k] = kept;
            }
            out[11] = (int) made[11] - 1;
            return out;
        }

        private Object call(Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(real, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }

        private static Pointer cString(String s) {
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            Memory m = new Memory(bytes.length + 1);
            m.write(0, bytes, 0, bytes.length);
            m.setByte(bytes.length, (byte) 0);
            return m;
        }
    }
}

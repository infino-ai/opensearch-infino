/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.ExceptionsHelper;
import org.opensearch.Version;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodeRole;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.action.DocWriteRequest;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.concurrency.OpenSearchRejectedExecutionException;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.engine.DocumentMissingException;
import org.opensearch.index.engine.VersionConflictEngineException;
import org.opensearch.index.mapper.MapperParsingException;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** How the writer admits a bulk while appends for its table are running. */
public class InfinoWriterTests extends OpenSearchTestCase {

    /** How long a test waits for a step that should take moments. */
    private static final long WAIT_SECONDS = 5;
    /** The bridge's answer to the lookup ahead of an append when the table holds none of the ids. */
    private static final String NONE_STORED = "{\"stored\":{}}";
    /** The bridge's answer to the lookup ahead of an append when the table holds a row under "old", none under any other id. */
    private static final String OLD_STORED = "{\"stored\":{\"old\":{\"seq\":null,\"version\":null}}}";
    /** How many times a test runs a narrow race between two threads. */
    private static final int RACE_ROUNDS = 2_000;

    /** A bulk with no rows to append: it stages without the native bridge. */
    private static InfinoWriter.Waiter emptyBulk(ActionListener<BulkResponse> listener) {
        return new InfinoWriter.Waiter(new ShardId("i", "_na_", 0), "i", List.of(), new BulkItemResponse[0], System.nanoTime(), listener);
    }

    /** A bulk that deletes these ids: it names them, and stages without the native bridge (a delete carries no row). */
    private static InfinoWriter.Waiter deletes(ActionListener<BulkResponse> listener, String... ids) {
        return deletesFrom("_na_", listener, ids);
    }

    /** {@link #deletes} from the index of this UUID, under the same name as every other. */
    private static InfinoWriter.Waiter deletesFrom(String uuid, ActionListener<BulkResponse> listener, String... ids) {
        List<InfinoWriter.Outcome> outcomes = new ArrayList<>();
        for (int slot = 0; slot < ids.length; slot++) {
            InfinoWriter.Write delete = new InfinoWriter.Write(ids[slot], null, true);
            outcomes.add(new InfinoWriter.Outcome(slot, new DeleteRequest("i", ids[slot]), delete, null));
        }
        return new InfinoWriter.Waiter(
            new ShardId("i", uuid, 0),
            "i",
            outcomes,
            new BulkItemResponse[ids.length],
            System.nanoTime(),
            listener
        );
    }

    private static ActionListener<BulkResponse> pending() {
        return ActionListener.wrap(r -> fail("a stalled append answered"), e -> fail(e.toString()));
    }

    /**
     * A dropped table's batch goes at once when nothing is staged or running
     * for it, and one whose append still runs goes when that append ends,
     * unless a write was staged for the table since.
     */
    public void testADroppedTableKeepsNoBatch() {
        List<Runnable> appends = new ArrayList<>();
        InfinoWriter writer = new InfinoWriter(() -> appends::add, 10, Long.MAX_VALUE);
        writer.readingLatestAs("idle", "a1");
        assertTrue(writer.keeps("idle"));
        writer.forget("idle");
        assertFalse(writer.keeps("idle"));

        InfinoNative.useLib(noRowsBridge());
        try {
            writer.submit("busy", emptyBulk(ActionListener.wrap(r -> {}, e -> {})));
            assertEquals(1, appends.size());
            writer.forget("busy");
            assertTrue("an append still running keeps its batch", writer.keeps("busy"));
            appends.remove(0).run();
            assertFalse("the batch goes once its append ends", writer.keeps("busy"));

            writer.submit("again", emptyBulk(ActionListener.wrap(r -> {}, e -> {})));
            writer.forget("again");
            writer.submit("again", emptyBulk(ActionListener.wrap(r -> {}, e -> {})));
            assertEquals(1, appends.size());
            appends.remove(0).run();
            assertTrue("a write staged since the drop keeps the batch", writer.keeps("again"));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * A bulk submitted while its table is dropped stages into the one batch
     * the table has: never into a batch the drop just removed, beside which
     * the next bulk would make a second batch and start a second append, past
     * the limit of one. The race is narrow, so it is run many times.
     */
    public void testABulkRacingADropStagesIntoTheTablesOneBatch() throws Exception {
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            for (int round = 0; round < RACE_ROUNDS; round++) {
                AtomicInteger appendsStarted = new AtomicInteger();
                InfinoWriter writer = new InfinoWriter(() -> task -> appendsStarted.incrementAndGet(), 10, Long.MAX_VALUE, 1);
                writer.readingLatestAs("t", "a1");
                AtomicInteger ready = new AtomicInteger();
                Future<?> racing = caller.submit(() -> {
                    awaitBoth(ready);
                    writer.submit("t", emptyBulk(pending()));
                });
                awaitBoth(ready);
                writer.forget("t");
                racing.get(WAIT_SECONDS, TimeUnit.SECONDS);
                writer.submit("t", emptyBulk(pending()));
                assertEquals("round " + round + ": appends started", 1, appendsStarted.get());
            }
        } finally {
            caller.shutdownNow();
        }
    }

    /** Count this thread in and wait, spinning, until both racing threads are, so they go on together. */
    private static void awaitBoth(AtomicInteger ready) {
        ready.incrementAndGet();
        while (ready.get() < 2) {
            Thread.onSpinWait();
        }
    }

    /** A bridge that opens and answers nothing else, for appends with no rows to write. */
    private static InfinoLib noRowsBridge() {
        return (InfinoLib) Proxy.newProxyInstance(
            InfinoLib.class.getClassLoader(),
            new Class<?>[] { InfinoLib.class },
            (proxy, method, args) -> "infino_open_with".equals(method.getName()) ? new Memory(1) : null
        );
    }

    /**
     * A bulk that arrives while an append is running and the batch behind it
     * is past its bound is refused with 429 at once. Before, the calling
     * thread (a transport worker) waited for the append, without a timeout, so
     * an append that never returned left the node reading no requests at all.
     */
    public void testABulkPastTheBoundWhileAnAppendRunsIsRefusedWith429() throws Exception {
        // Appends are handed to an executor that never runs them: the first
        // bulk's append stays running for the rest of the test, as a stalled
        // one would.
        AtomicInteger appendsStarted = new AtomicInteger();
        InfinoWriter writer = new InfinoWriter(() -> task -> appendsStarted.incrementAndGet(), 0, Long.MAX_VALUE);

        writer.submit("t", emptyBulk(ActionListener.wrap(r -> fail("the stalled append answered"), e -> fail(e.toString()))));
        assertEquals("the first bulk starts an append", 1, appendsStarted.get());

        AtomicReference<Exception> refused = new AtomicReference<>();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<?> second = caller.submit(
                () -> writer.submit("t", emptyBulk(ActionListener.wrap(r -> fail("a refused bulk answered"), refused::set)))
            );
            second.get(5, TimeUnit.SECONDS);
        } finally {
            caller.shutdownNow();
        }

        Exception e = refused.get();
        assertNotNull("the second bulk was neither staged nor refused", e);
        assertTrue(e.toString(), e instanceof OpenSearchRejectedExecutionException);
        assertEquals("the REST layer answers it with 429", RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
        assertTrue(e.getMessage(), e.getMessage().contains("table t"));
        assertEquals("a refused bulk starts no append", 1, appendsStarted.get());
    }

    /**
     * A table's appends run on the plugin's append pool, not the write pool.
     * An append to the hosted service can wait for minutes, and appends held
     * on the write pool took every thread of it, so a write to any index on
     * the node, a stock one included, waited behind them.
     */
    public void testAnAppendRunsOnTheAppendPoolNotTheWritePool() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName(), InfinoPlugin.appendPool(Settings.EMPTY));
        // The append has no rows to write.
        InfinoNative.useLib(noRowsBridge());
        try {
            InfinoWriter writer = new InfinoWriter(threadPool);
            CompletableFuture<String> answeredOn = new CompletableFuture<>();
            writer.submit(
                "t",
                emptyBulk(
                    ActionListener.wrap(
                        r -> answeredOn.complete(Thread.currentThread().getName()),
                        e -> answeredOn.complete(Thread.currentThread().getName())
                    )
                )
            );
            String thread = answeredOn.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertTrue(thread, thread.contains("[" + InfinoPlugin.APPEND_POOL + "]"));
        } finally {
            InfinoNative.useLib(null);
            terminate(threadPool);
        }
    }

    /** On the node's own storage at most two appends run per table; with the hosted service, half the append pool. */
    public void testAppendsRunTwoAtATimeUnlessHosted() {
        assertEquals(2, InfinoWriter.defaultAppends(false, 32));
        assertEquals("a two-thread pool keeps a thread for another table", 1, InfinoWriter.defaultAppends(false, 2));
        assertEquals(16, InfinoWriter.defaultAppends(true, 32));
        assertEquals("a one-thread pool still runs an append", 1, InfinoWriter.defaultAppends(true, 1));
    }

    /** A node's writer reads the account when an append starts: one set or forgotten after boot changes how many run. */
    public void testTheAppendLimitFollowsTheAccount() {
        // A stand-in bridge, so switching the account opens nothing: a
        // connection another test left open would otherwise make the switch
        // reach for the made-up hosted address below.
        InfinoNative.useLib(noRowsBridge());
        ThreadPool threadPool = new TestThreadPool(getTestName(), InfinoPlugin.appendPool(Settings.EMPTY));
        try {
            int pool = threadPool.info(InfinoPlugin.APPEND_POOL).getMax();
            InfinoWriter writer = new InfinoWriter(threadPool);
            assertEquals(InfinoWriter.defaultAppends(false, pool), writer.maxAppends());
            InfinoNative.configure(InfinoNative.Target.hosted("https://service.example", "logs", "ik_x"));
            assertEquals(InfinoWriter.defaultAppends(true, pool), writer.maxAppends());
            InfinoNative.configure(InfinoNative.Target.node());
            assertEquals(InfinoWriter.defaultAppends(false, pool), writer.maxAppends());
        } finally {
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
            terminate(threadPool);
        }
    }

    /**
     * The byte bound holds for the node's batches together: a table whose own
     * batch is empty is refused while another table's staged bytes fill it,
     * so tables loading at once cannot stage a bound each.
     */
    public void testTheByteBoundIsSharedByEveryTable() {
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
            case "infino_prepared_failed" -> nativeString("[]");
            default -> null;
        }));
        try {
            AtomicInteger appendsStarted = new AtomicInteger();
            long oneRow = "{\"a\":1}".length();
            InfinoWriter writer = new InfinoWriter(() -> task -> appendsStarted.incrementAndGet(), 100, oneRow, 1);
            writer.submit("t", rows(pending(), "a"));
            writer.submit("u", rows(pending(), "b"));
            assertEquals("each table's first bulk starts its append", 2, appendsStarted.get());

            writer.submit("t", rows(ActionListener.wrap(r -> {}, e -> fail(e.toString())), "c"));
            AtomicReference<Exception> refused = new AtomicReference<>();
            writer.submit("u", rows(ActionListener.wrap(r -> fail("a refused bulk answered"), refused::set), "d"));

            Exception e = refused.get();
            assertNotNull("table u staged past the node's bound", e);
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
            assertTrue(e.getMessage(), e.getMessage().contains("node's batches hold " + oneRow + " bytes"));
            assertEquals(2, appendsStarted.get());
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /** With nothing admitted to a table, what waits for its admitted writes runs at once. */
    public void testAfterAdmittedRunsAtOnceWhenNothingIsPending() {
        InfinoWriter writer = new InfinoWriter(() -> task -> fail("nothing should append"), 10, Long.MAX_VALUE);
        AtomicInteger ran = new AtomicInteger();
        writer.afterAdmitted("t", ran::incrementAndGet);
        assertEquals(1, ran.get());
    }

    /**
     * What waits for a table's admitted writes runs only once each bulk
     * admitted before it is answered, and a bulk admitted after it does not
     * hold it back. A refresh waits on this, so a search after it sees every
     * write accepted before the refresh.
     */
    public void testAfterAdmittedWaitsForTheBulksAdmittedBeforeIt() {
        // A bridge that opens and answers nothing else: the appends have no rows to write.
        InfinoNative.useLib(
            (InfinoLib) Proxy.newProxyInstance(
                InfinoLib.class.getClassLoader(),
                new Class<?>[] { InfinoLib.class },
                (proxy, method, args) -> "infino_open_with".equals(method.getName()) ? new Memory(1) : null
            )
        );
        try {
            List<Runnable> appends = new ArrayList<>();
            InfinoWriter writer = new InfinoWriter(() -> appends::add, 10, Long.MAX_VALUE, 2);
            AtomicInteger firstAnswered = new AtomicInteger();
            AtomicInteger secondAnswered = new AtomicInteger();
            writer.submit("t", emptyBulk(ActionListener.wrap(r -> firstAnswered.incrementAndGet(), e -> firstAnswered.incrementAndGet())));
            writer.submit("t", emptyBulk(ActionListener.wrap(r -> secondAnswered.incrementAndGet(), e -> secondAnswered.incrementAndGet())));
            assertEquals("two appends started", 2, appends.size());

            AtomicInteger ran = new AtomicInteger();
            writer.afterAdmitted("t", () -> {
                assertEquals("it ran before the first bulk was answered", 1, firstAnswered.get());
                assertEquals("it ran before the second bulk was answered", 1, secondAnswered.get());
                ran.incrementAndGet();
            });
            // Admitted after the wait began: it must not hold the wait back.
            writer.submit("t", emptyBulk(ActionListener.wrap(r -> {}, e -> {})));

            appends.get(1).run();
            assertEquals("one of two bulks answered: it still waits", 0, ran.get());
            appends.get(0).run();
            assertEquals("both answered: it ran", 1, ran.get());
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /** A bulk that indexes these ids, one small row each. */
    private static InfinoWriter.Waiter rows(ActionListener<BulkResponse> listener, String... ids) {
        List<InfinoWriter.Outcome> outcomes = new ArrayList<>();
        for (int slot = 0; slot < ids.length; slot++) {
            outcomes.add(new InfinoWriter.Outcome(slot, new IndexRequest("i").id(ids[slot]), new InfinoWriter.Write(ids[slot], "{\"a\":1}", true, false), null));
        }
        return new InfinoWriter.Waiter(new ShardId("i", "_na_", 0), "i", outcomes, new BulkItemResponse[ids.length], System.nanoTime(), listener);
    }

    /**
     * A callback run once its bulks are answered may throw (a refresh whose
     * index was deleted). It must not strand the appends already counted in
     * the batch: the next bulk still starts and is answered, and the
     * callbacks behind it still run.
     */
    public void testAThrowingSettleDoesNotStopTheAppendsBehindIt() {
        InfinoNative.useLib(
            (InfinoLib) Proxy.newProxyInstance(
                InfinoLib.class.getClassLoader(),
                new Class<?>[] { InfinoLib.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
                    case "infino_sql", "infino_sql_latest" -> nativeString("[]"); // the table is empty
                    case "infino_stored" -> nativeString(NONE_STORED);
                    default -> null;
                }
            )
        );
        try {
            List<Runnable> appends = new ArrayList<>();
            InfinoWriter writer = new InfinoWriter(() -> appends::add, 10, Long.MAX_VALUE, 1);
            AtomicInteger answered = new AtomicInteger();
            AtomicInteger ran = new AtomicInteger();
            writer.submit("t", emptyBulk(ActionListener.wrap(r -> answered.incrementAndGet(), e -> answered.incrementAndGet())));
            writer.afterAdmitted("t", () -> {
                throw new IllegalStateException("the index was deleted");
            });
            writer.afterAdmitted("t", ran::incrementAndGet);
            writer.submit("t", emptyBulk(ActionListener.wrap(r -> answered.incrementAndGet(), e -> answered.incrementAndGet())));
            assertEquals("the second bulk waits for the running append", 1, appends.size());

            appends.remove(0).run();

            assertEquals("the callback behind the throwing one ran", 1, ran.get());
            assertEquals("both bulks were answered", 2, answered.get());
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /** Under its bound, a bulk joins the batch behind a running append, and starts no second one. */
    public void testABulkUnderTheBoundJoinsTheRunningAppendsBatch() {
        AtomicInteger appendsStarted = new AtomicInteger();
        InfinoWriter writer = new InfinoWriter(() -> task -> appendsStarted.incrementAndGet(), 10, Long.MAX_VALUE);
        CompletableFuture<Exception> failure = new CompletableFuture<>();

        writer.submit("t", emptyBulk(ActionListener.wrap(r -> {}, failure::complete)));
        writer.submit("t", emptyBulk(ActionListener.wrap(r -> {}, failure::complete)));

        assertFalse("a bulk under the bound was refused", failure.isDone());
        assertEquals(1, appendsStarted.get());
    }

    /** Bulks that name no ids each start an append of their own, up to the limit; past it they wait for a slot. */
    public void testAppendsToOneTableRunConcurrentlyUpToTheLimit() {
        AtomicInteger appendsStarted = new AtomicInteger();
        InfinoWriter writer = new InfinoWriter(() -> task -> appendsStarted.incrementAndGet(), 10, Long.MAX_VALUE, 2);

        writer.submit("t", emptyBulk(pending()));
        writer.submit("t", emptyBulk(pending()));
        assertEquals("two bulks run as two appends at once", 2, appendsStarted.get());

        writer.submit("t", emptyBulk(pending()));
        assertEquals("a third waits for a slot, staged", 2, appendsStarted.get());
    }

    /** Appends of different ids run at once. */
    public void testBulksNamingDifferentIdsAppendConcurrently() {
        AtomicInteger appendsStarted = new AtomicInteger();
        InfinoWriter writer = new InfinoWriter(() -> task -> appendsStarted.incrementAndGet(), 10, Long.MAX_VALUE, 4);

        writer.submit("t", deletes(pending(), "x"));
        writer.submit("t", deletes(pending(), "y"));

        assertEquals(2, appendsStarted.get());
    }

    /**
     * Appends running at once write one index. A bulk to an index created
     * again under the table's name waits while appends of the old index run,
     * and a bulk staged behind it waits too, even one to the old index: the
     * sequence numbers of the appends running are read for one index.
     */
    public void testABulkToAnotherIndexOfTheTableWaitsForTheRunningAppendsOfTheOld() {
        AtomicInteger appendsStarted = new AtomicInteger();
        InfinoWriter writer = new InfinoWriter(() -> task -> appendsStarted.incrementAndGet(), 10, Long.MAX_VALUE, 4);

        writer.submit("t", deletesFrom("old", pending(), "x"));
        writer.submit("t", deletesFrom("old", pending(), "y"));
        assertEquals("two appends of one index run at once", 2, appendsStarted.get());

        writer.submit("t", deletesFrom("new", pending(), "z"));
        assertEquals("a bulk of the index created again waits for the old one's appends", 2, appendsStarted.get());

        writer.submit("t", deletesFrom("old", pending(), "w"));
        assertEquals("a bulk staged behind it waits behind it", 2, appendsStarted.get());

        writer.submit("u", deletesFrom("new", pending(), "z"));
        assertEquals("another table's appends are its own", 3, appendsStarted.get());
    }

    /**
     * A bulk that names an id a running append writes waits for that append,
     * and a bulk staged after it waits behind it even when it names nothing,
     * so writes to one id reach the table in the order they arrived.
     */
    public void testABulkNamingABusyIdWaitsAndBulksAfterItWaitBehindIt() {
        AtomicInteger appendsStarted = new AtomicInteger();
        InfinoWriter writer = new InfinoWriter(() -> task -> appendsStarted.incrementAndGet(), 10, Long.MAX_VALUE, 4);

        writer.submit("t", deletes(pending(), "x"));
        writer.submit("t", deletes(pending(), "y", "x"));
        assertEquals("the second names x, which the first is writing", 1, appendsStarted.get());

        writer.submit("t", emptyBulk(pending()));
        assertEquals("a bulk after a waiting one waits behind it", 1, appendsStarted.get());

        writer.submit("u", deletes(pending(), "x"));
        assertEquals("another table's ids are its own", 2, appendsStarted.get());
    }

    /**
     * An append the write pool refuses answers its bulk with the refusal (a
     * 429) and gives back its slot and the ids it named, so a later bulk
     * naming them starts its own append. Before, the bulk was never answered,
     * and its ids and slot stayed taken for good.
     */
    public void testAnAppendThePoolRefusesAnswersItsBulkAndFreesItsIdsAndSlot() {
        AtomicInteger refusals = new AtomicInteger(1);
        AtomicInteger appendsStarted = new AtomicInteger();
        Executor pool = task -> {
            if (refusals.getAndDecrement() > 0) {
                throw new OpenSearchRejectedExecutionException("the write queue is full");
            }
            appendsStarted.incrementAndGet();
        };
        InfinoWriter writer = new InfinoWriter(() -> pool, 10, Long.MAX_VALUE, 1);

        AtomicReference<Exception> refused = new AtomicReference<>();
        writer.submit("t", deletes(ActionListener.wrap(r -> fail("a refused append answered as written"), refused::set), "x"));
        Exception e = refused.get();
        assertNotNull("the bulk whose append the pool refused was never answered", e);
        assertEquals("the REST layer answers it with 429", RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));

        writer.submit("t", deletes(pending(), "x"));
        assertEquals("x and the table's only slot are free again", 1, appendsStarted.get());
    }

    /** A table's next number is read afresh for a new index of its name, and never goes back for the same index. */
    public void testTheNextSequenceNumberStartsAgainForANewIndexOnly() {
        assertEquals(0L, InfinoWriter.nextSeq(-1L, 0L, false));
        assertEquals(0L, InfinoWriter.nextSeq(-1L, 0L, true));
        // The copy writing the same index moved: numbers given to running appends stay taken.
        assertEquals(7L, InfinoWriter.nextSeq(7L, 3L, true));
        assertEquals(9L, InfinoWriter.nextSeq(7L, 9L, true));
        // The index was deleted and created again under the table's name: its first write is 0.
        assertEquals(0L, InfinoWriter.nextSeq(7L, 0L, false));
    }

    /** A node that has not written a table, or whose copy closed, has not caught up with its latest commit. */
    public void testANodeThatHasNotCommittedToATableIsNotCaughtUp() {
        InfinoWriter writer = new InfinoWriter(() -> task -> {}, 10, Long.MAX_VALUE);
        assertFalse(writer.caughtUp("t", "alloc-1"));
        assertFalse(writer.caughtUp("t", null));
        writer.stopReadingLatest("t");
        assertFalse(writer.caughtUp("t", "alloc-1"));
    }

    /**
     * A node catches up with a table once an append it began as a copy has
     * committed, and only as that copy: a promotion, which starts writing the
     * table as another, reads the latest commit again until its own first
     * commit, and so does a copy that closed. An append begun before the
     * setting changed does not clear it.
     */
    public void testANodeIsCaughtUpOnlyAfterItsOwnCommitAsTheSameCopy() {
        InfinoWriter writer = new InfinoWriter(() -> task -> {}, 10, Long.MAX_VALUE);
        long first = writer.readingLatestAs("t", "alloc-1");
        assertFalse("before its first commit", writer.caughtUp("t", "alloc-1"));
        writer.committedUnder("t", first);
        assertTrue("after its first commit", writer.caughtUp("t", "alloc-1"));
        assertFalse("as another copy", writer.caughtUp("t", "alloc-2"));

        long promoted = writer.readingLatestAs("t", "alloc-2");
        assertFalse("the old copy after a promotion", writer.caughtUp("t", "alloc-1"));
        assertFalse("the new copy before its first commit", writer.caughtUp("t", "alloc-2"));
        writer.committedUnder("t", first);
        assertFalse("an append begun before the promotion commits", writer.caughtUp("t", "alloc-2"));
        writer.committedUnder("t", promoted);
        assertTrue("the new copy after its first commit", writer.caughtUp("t", "alloc-2"));

        writer.stopReadingLatest("t");
        assertFalse("once the copy closes", writer.caughtUp("t", "alloc-2"));
    }

    private static final ShardId SHARD = new ShardId("i", "_na_", 0);

    private static InfinoWriter.Outcome update(String id, long ifSeqNo) {
        UpdateRequest request = new UpdateRequest("i", id).doc("{\"a\":1}", MediaTypeRegistry.JSON);
        if (ifSeqNo >= 0) {
            request.setIfSeqNo(ifSeqNo).setIfPrimaryTerm(1);
        }
        return new InfinoWriter.Outcome(0, request, InfinoWriter.Write.update(request), null);
    }

    private static InfinoWriter.Outcome index(String id, long ifSeqNo, boolean create) {
        IndexRequest request = new IndexRequest("i").id(id).source("{\"a\":1}", MediaTypeRegistry.JSON).create(create);
        if (ifSeqNo >= 0) {
            request.setIfSeqNo(ifSeqNo).setIfPrimaryTerm(1);
        }
        return new InfinoWriter.Outcome(0, request, new InfinoWriter.Write(id, "{\"a\":1}", true, create), null);
    }

    private static InfinoWriter.Outcome delete(String id, long ifSeqNo) {
        DeleteRequest request = new DeleteRequest("i", id);
        if (ifSeqNo >= 0) {
            request.setIfSeqNo(ifSeqNo).setIfPrimaryTerm(1);
        }
        return new InfinoWriter.Outcome(0, request, new InfinoWriter.Write(id, null, true), null);
    }

    /** A conditioned update of no document is missing (404), as stock reads the document before it checks the condition. */
    public void testAConditionedUpdateOfNoDocumentIsMissingNotAConflict() {
        Exception e = InfinoWriter.rejection(SHARD, update("1", 1), null);
        assertTrue(e.toString(), e instanceof DocumentMissingException);
        assertEquals(RestStatus.NOT_FOUND, ExceptionsHelper.status(e));
    }

    /** An index or a delete of no document conditioned on a sequence number conflicts (409), as stock answers them. */
    public void testAConditionedIndexOrDeleteOfNoDocumentConflicts() {
        for (InfinoWriter.Outcome o : List.of(index("1", 1, false), delete("1", 1))) {
            Exception e = InfinoWriter.rejection(SHARD, o, null);
            assertTrue(e.toString(), e instanceof VersionConflictEngineException);
            assertEquals(RestStatus.CONFLICT, ExceptionsHelper.status(e));
        }
    }

    /** A document at sequence number 0 meets a condition on 0 and conflicts with one on any other number. */
    public void testADocumentAtSequenceNumberZeroIsCheckedAsAnyOther() {
        assertNull(InfinoWriter.rejection(SHARD, update("1", 0), 0L));
        assertNull(InfinoWriter.rejection(SHARD, index("1", 0, false), 0L));
        assertNull(InfinoWriter.rejection(SHARD, delete("1", 0), 0L));
        Exception e = InfinoWriter.rejection(SHARD, update("1", 234), 0L);
        assertTrue(e.toString(), e instanceof VersionConflictEngineException);
    }

    /** Without a condition an update of no document is left to its merge (an upsert makes one), and a create over a document conflicts. */
    public void testAnUnconditionedUpdateGoesOnAndACreateOverADocumentConflicts() {
        assertNull(InfinoWriter.rejection(SHARD, update("1", -1), null));
        Exception e = InfinoWriter.rejection(SHARD, index("1", -1, true), 0L);
        assertTrue(e.toString(), e instanceof VersionConflictEngineException);
        assertNull(InfinoWriter.rejection(SHARD, index("1", -1, true), null));
    }

    /**
     * A batch's updates read the documents they merge into in one call: the
     * updates of ids the table holds, and nothing else. An id the read no
     * longer finds stands at no document, so its update meets no base.
     */
    public void testABatchReadsItsUpdatesBasesInOneCall() {
        UpdateRequest update = new UpdateRequest("i", "u").doc("{\"a\":1}", MediaTypeRegistry.JSON);
        List<InfinoWriter.Write> writes = List.of(
            new InfinoWriter.Write("u1", null, true, false, update, List.of()),
            new InfinoWriter.Write("u2", null, true, false, update, List.of()),
            new InfinoWriter.Write("gone", null, true, false, update, List.of()),
            new InfinoWriter.Write("new", null, true, false, update, List.of()),
            new InfinoWriter.Write("replaced", "{}", true, false)
        );
        List<Set<String>> reads = new ArrayList<>();
        InfinoWriter.UpdateBases bases = InfinoWriter.updateBases(writes, Set.of("u1", "u2", "gone", "replaced"), ids -> {
            reads.add(Set.copyOf(ids));
            return Map.of("u1", new InfinoNative.Doc("{\"b\":1}", 1, null), "u2", new InfinoNative.Doc("{\"b\":2}", 2, null));
        });
        assertEquals(List.of(Set.of("u1", "u2", "gone")), reads);
        assertEquals("{\"b\":1}", bases.base("u1"));
        assertEquals("{\"b\":2}", bases.base("u2"));
        assertTrue(bases.read("gone"));
        assertNull(bases.base("gone"));
        assertFalse(bases.read("new"));
        assertFalse(bases.read("replaced"));
    }

    /**
     * A batch whose read of its updates' bases fails fails only those
     * updates, each with the read's failure, as each failed alone when it
     * read its own base; the read is not tried again id by id. The rest of
     * the batch is written.
     */
    public void testAFailedReadOfTheBasesFailsOnlyTheUpdates() {
        UpdateRequest update = new UpdateRequest("i", "u").doc("{\"a\":1}", MediaTypeRegistry.JSON);
        List<InfinoWriter.Write> writes = List.of(
            new InfinoWriter.Write("u1", null, true, false, update, List.of()),
            new InfinoWriter.Write("u2", null, true, false, update, List.of()),
            new InfinoWriter.Write("replaced", "{}", true, false)
        );
        InfinoNative.InfinoException refused = new InfinoNative.InfinoException("rate limit exceeded", RestStatus.TOO_MANY_REQUESTS);
        List<Set<String>> reads = new ArrayList<>();
        InfinoWriter.UpdateBases bases = InfinoWriter.updateBases(writes, Set.of("u1", "u2", "replaced"), ids -> {
            reads.add(Set.copyOf(ids));
            throw refused;
        });
        assertEquals(List.of(Set.of("u1", "u2")), reads);
        for (String id : List.of("u1", "u2")) {
            assertTrue(bases.read(id));
            assertSame(refused, expectThrows(InfinoNative.InfinoException.class, () -> bases.base(id)));
        }
        assertFalse(bases.read("replaced"));
    }

    /** A batch with no update of a document the table holds reads no base at all. */
    public void testABatchWithoutUpdatesReadsNoBases() {
        List<InfinoWriter.Write> writes = List.of(new InfinoWriter.Write("d", "{}", true, false));
        InfinoWriter.UpdateBases bases = InfinoWriter.updateBases(writes, Set.of("d"), ids -> {
            throw new AssertionError("read " + ids);
        });
        assertTrue(bases.ids().isEmpty());
        assertNull(bases.failure());
    }

    /**
     * A bulk whose batch cannot be prepared because the hosted service could
     * not be reached or did not answer in time has each write answered with
     * 503 and the bridge's reason, which a client retries; before, it was a
     * 500 that named no cause.
     */
    public void testABulkTheUnreachableServiceCannotPrepareIsAnswered503WithTheCause() {
        String reason = "the hosted service could not be reached or did not answer in time; try again later: "
            + "unavailable: schema(t): schema: transport error: timeout: per read";
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with" -> new Memory(1);
            case "infino_prepare_error" -> nativeString("{\"error\":\"" + reason + "\",\"unavailable\":true,\"status\":503}");
            default -> null; // the prepare itself returns null, and the frees
        }));
        try {
            InfinoWriter writer = new InfinoWriter(() -> task -> fail("an unprepared bulk started an append"), 10, Long.MAX_VALUE);
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            InfinoWriter.Write index = new InfinoWriter.Write("d1", "{\"n\":1}", false, false);
            InfinoWriter.Waiter bulk = new InfinoWriter.Waiter(
                new ShardId("i", "_na_", 0),
                "i",
                List.of(new InfinoWriter.Outcome(0, new IndexRequest("i").id("d1"), index, null)),
                new BulkItemResponse[1],
                System.nanoTime(),
                ActionListener.wrap(answered::set, e -> fail("the bulk failed whole: " + e))
            );

            writer.submit("t", bulk);

            assertNotNull("the bulk was not answered", answered.get());
            BulkItemResponse item = answered.get().getItems()[0];
            assertTrue(item.isFailed());
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, item.status());
            assertTrue(item.getFailureMessage(), item.getFailureMessage().contains("the batch for t could not be prepared"));
            assertTrue(item.getFailureMessage(), item.getFailureMessage().contains("did not answer in time"));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * An append the hosted service did not answer fails as a whole with 503,
     * which a client retries, and not as documents refused with 400. (That
     * the bridge stops at the first such write, without splitting the batch,
     * is checked by the bridge's own tests.)
     */
    public void testAnAppendTheServiceDidNotAnswerFailsWhole503() {
        String reason = "the hosted service could not be reached or did not answer in time; try again later: "
            + "unavailable: append(t): transport error: timeout: per read";
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with" -> new Memory(1);
            case "infino_append_prepared" -> nativeString("{\"error\":\"" + reason + "\",\"status\":503}");
            default -> null; // the frees
        }));
        try {
            InfinoNative.InfinoException e = expectThrows(
                InfinoNative.InfinoException.class,
                () -> InfinoNative.appendPrepared("t", List.of(new Memory(1)), List.of(), null)
            );
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(e));
            assertTrue(e.getMessage(), e.getMessage().contains("did not answer in time"));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /** The bridge's reason for a document the hosted service turned away for the account's request rate. */
    private static final String RATE_LIMITED = "backend: append: server returned 429: rate limit exceeded";

    /** A generated-id document written to slot {@code slot} of a bulk: it names no id, so nothing is looked up. */
    private static InfinoWriter.Outcome generated(int slot, String id) {
        IndexRequest request = new IndexRequest("i").id(id).source("{\"n\":1}", MediaTypeRegistry.JSON);
        return new InfinoWriter.Outcome(slot, request, new InfinoWriter.Write(id, "{\"n\":1}", false, false), null);
    }

    /**
     * A bulk of three generated-id documents (slots 0, 1 and 3) and an item
     * refused up front with 400 (slot 2), written through the writer by an
     * append the bridge answers with {@code append}: the bulk's response, or
     * null when it failed whole, with the failure in {@code failed}.
     */
    private static BulkResponse bulkAnswered(String append, AtomicReference<Exception> failed) {
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
            case "infino_prepared_failed", "infino_sql_latest" -> nativeString("[]"); // every row converts; the table is empty
            case "infino_stored" -> nativeString(NONE_STORED);
            case "infino_append_prepared" -> nativeString(append);
            default -> null; // the latest hold and its release, and the frees
        }));
        try {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            BulkItemResponse refusedUpFront = new BulkItemResponse(
                2,
                DocWriteRequest.OpType.INDEX,
                new BulkItemResponse.Failure("i", "bad", new IllegalArgumentException("[infino] scripted updates are not served"), RestStatus.BAD_REQUEST)
            );
            List<InfinoWriter.Outcome> outcomes = List.of(
                generated(0, "g1"),
                generated(1, "g2"),
                new InfinoWriter.Outcome(2, new IndexRequest("i").id("bad"), null, refusedUpFront),
                generated(3, "g3")
            );
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            writer.submit("t", new InfinoWriter.Waiter(SHARD, "i", outcomes, new BulkItemResponse[4], System.nanoTime(), ActionListener.wrap(answered::set, failed::set)));
            assertTrue("the bulk was not answered", answered.get() != null || failed.get() != null);
            return answered.get();
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * A document of a bulk the hosted service turned away for the account's
     * request rate is answered 429, which Logstash, Beats, Fluent Bit and
     * Data Prepper send again, and not 400, which they drop as a bad
     * document. A document the table refuses is still a 400, the bulk says
     * {@code errors: true}, the documents written are 201 and the item
     * refused up front keeps its answer.
     */
    public void testADocumentTheServiceRateLimitsIs429AndARefusedOneStays400() {
        AtomicReference<Exception> failed = new AtomicReference<>();
        BulkResponse response = bulkAnswered(
            "{\"ok\":1,\"failed\":["
                + "{\"b\":0,\"i\":1,\"reason\":\"" + RATE_LIMITED + "\",\"permanent\":false,\"status\":429},"
                + "{\"b\":0,\"i\":2,\"reason\":\"field [n] takes no string\",\"permanent\":true,\"status\":null}]}",
            failed
        );
        assertNull(String.valueOf(failed.get()), failed.get());
        assertTrue("errors: true", response.hasFailures());
        BulkItemResponse[] items = response.getItems();
        assertFalse(items[0].getFailureMessage(), items[0].isFailed());
        assertEquals(RestStatus.CREATED, items[0].status());
        assertEquals(RestStatus.TOO_MANY_REQUESTS, items[1].status());
        assertTrue(items[1].getFailure().getCause() instanceof OpenSearchRejectedExecutionException);
        assertTrue(items[1].getFailureMessage(), items[1].getFailureMessage().contains("rate limit exceeded"));
        assertEquals("the item refused up front keeps its answer", "bad", items[2].getId());
        assertEquals(RestStatus.BAD_REQUEST, items[2].status());
        assertEquals(RestStatus.BAD_REQUEST, items[3].status());
        assertTrue(items[3].getFailure().getCause() instanceof IllegalArgumentException);
        assertTrue(items[3].getFailureMessage(), items[3].getFailureMessage().contains("takes no string"));
    }

    /**
     * An append the hosted service did not answer (no answer at all, or a
     * 502, 503 or 504, which the bridge marks {@code unavailable}) has each
     * of its writes answered 503, and one it turned away whole for the
     * account's request rate each answered 429: item by item, so the bulk
     * says {@code errors: true}, the item refused up front keeps its 400 and
     * a client sends again only the writes. Any other failure still fails
     * the bulk whole.
     */
    public void testAnAppendTheServiceDidNotTakeAnswersEachWrite503Or429() {
        String unavailable = "{\"error\":\"the hosted service could not be reached or did not answer in time; try again later: "
            + "unavailable: append(t): transport error: timeout\",\"unavailable\":true}";
        Map<String, RestStatus> cases = new LinkedHashMap<>();
        cases.put(unavailable, RestStatus.SERVICE_UNAVAILABLE);
        for (int status : new int[] { 502, 503, 504 }) {
            cases.put(
                "{\"error\":\"the hosted service could not be reached or did not answer in time; try again later: "
                    + "unavailable: append: server returned " + status + ": x\",\"unavailable\":true,\"status\":" + status + "}",
                RestStatus.SERVICE_UNAVAILABLE
            );
        }
        cases.put("{\"error\":\"" + RATE_LIMITED + "\",\"status\":429}", RestStatus.TOO_MANY_REQUESTS);
        for (Map.Entry<String, RestStatus> c : cases.entrySet()) {
            AtomicReference<Exception> failed = new AtomicReference<>();
            BulkResponse response = bulkAnswered(c.getKey(), failed);
            assertNull(c.getKey() + ": " + failed.get(), failed.get());
            assertTrue(c.getKey(), response.hasFailures());
            BulkItemResponse[] items = response.getItems();
            for (int slot : new int[] { 0, 1, 3 }) {
                assertEquals(c.getKey(), c.getValue(), items[slot].status());
            }
            assertEquals(c.getKey(), RestStatus.BAD_REQUEST, items[2].status());
        }

        AtomicReference<Exception> failed = new AtomicReference<>();
        assertNull(bulkAnswered("{\"error\":\"append: storage failed\"}", failed));
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, ExceptionsHelper.status(failed.get()));
    }

    /**
     * A document refused for a column its batch was typed without is
     * answered 503 for a later try, but the service answered that append:
     * it ended nothing, so the bulk's deletes are still sent. Only a status
     * the service ended the append with, a rate limit or no answer, holds
     * them back.
     */
    public void testAStaleSchemaRefusalDoesNotEndTheAppend() {
        InfinoNative.PreparedFailure stale = new InfinoNative.PreparedFailure(
            0,
            0,
            "column `@timestamp` was added since the batch was typed",
            false,
            RestStatus.SERVICE_UNAVAILABLE,
            true,
            false,
            false
        );
        InfinoNative.PreparedFailure limited = new InfinoNative.PreparedFailure(
            0,
            1,
            RATE_LIMITED,
            false,
            RestStatus.TOO_MANY_REQUESTS,
            false,
            false,
            false
        );
        assertNull(InfinoWriter.endedBy(Map.of("a", stale)));
        Map<String, InfinoNative.PreparedFailure> both = new LinkedHashMap<>();
        both.put("a", stale);
        both.put("b", limited);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, InfinoWriter.endedBy(both));
    }

    /**
     * A document whose row landed but whose id's old rows the bridge could
     * not delete is a 503 the client sends again, and it ends nothing: the
     * bulk's deletes are still sent, and no hosted service is blamed. A 503
     * for a call the hosted service did not answer still ends the append.
     */
    public void testADocumentWhoseOldRowsWereNotDeletedDoesNotEndTheAppend() {
        InfinoNative.PreparedFailure landed = new InfinoNative.PreparedFailure(
            0,
            0,
            "replace: appended, but the old rows were not deleted: conflict",
            false,
            RestStatus.SERVICE_UNAVAILABLE,
            false,
            false,
            false,
            true
        );
        assertNull(InfinoWriter.endedBy(Map.of("a", landed)));
        BulkItemResponse.Failure answered = InfinoWriter.notTaken("i", "a", landed);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, answered.getStatus());
        InfinoNative.PreparedFailure unanswered = new InfinoNative.PreparedFailure(
            0,
            1,
            "append: server returned 503",
            false,
            RestStatus.SERVICE_UNAVAILABLE,
            false,
            false,
            false
        );
        Map<String, InfinoNative.PreparedFailure> both = new LinkedHashMap<>();
        both.put("a", landed);
        both.put("b", unanswered);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, InfinoWriter.endedBy(both));
    }

    /**
     * A document the engine had no room for in the node's memory budget is
     * a 429 the client sends again, named for the budget's setting and not
     * for the hosted service's rate limit, and it ends nothing: the rest of
     * the append went on, so the bulk's deletes are still sent.
     */
    public void testAMemoryBudgetRefusalIs429AndDoesNotEndTheAppend() {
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
        assertNull(InfinoWriter.endedBy(Map.of("a", overBudget)));
        BulkItemResponse.Failure answered = InfinoWriter.notTaken("i", "a", overBudget);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, answered.getStatus());
        assertTrue(answered.getMessage(), answered.getMessage().contains("infino.connection.memory_budget"));
        assertFalse(answered.getMessage(), answered.getMessage().contains("request rate"));
        // One that asks more than the budget's whole limit never passes: a 400, which the client does not send again.
        InfinoNative.PreparedFailure tooBig = new InfinoNative.PreparedFailure(
            0,
            0,
            "this document alone needs more memory than infino.connection.memory_budget allows; raise the setting to index it",
            false,
            RestStatus.TOO_MANY_REQUESTS,
            false,
            true,
            true
        );
        assertEquals(RestStatus.BAD_REQUEST, InfinoWriter.notTaken("i", "a", tooBig).getStatus());
    }

    /**
     * An append the hosted service ended partway, by not answering a call
     * (503) or turning one away for the account's request rate (429),
     * answers only the documents it did not write with that status: the one
     * an earlier call wrote is 201, so a client that sends the failed items
     * again does not store it twice. The bulk's delete is not sent to the
     * same service after it; it is answered with the same status, for the
     * client to send again.
     */
    public void testAnAppendTheServiceEndedPartwayAnswersOnlyWhatItDidNotWrite() {
        String unanswered = "the hosted service could not be reached or did not answer in time; try again later: unavailable: append: timeout";
        for (RestStatus status : new RestStatus[] { RestStatus.SERVICE_UNAVAILABLE, RestStatus.TOO_MANY_REQUESTS }) {
            String reason = status == RestStatus.SERVICE_UNAVAILABLE ? unanswered : RATE_LIMITED;
            String append = "{\"ok\":1,\"failed\":[{\"b\":0,\"i\":1,\"reason\":\"" + reason + "\",\"permanent\":false,\"status\":"
                + status.getStatus() + "}]}";
            AtomicInteger deletes = new AtomicInteger();
            InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
                case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
                case "infino_prepared_failed" -> nativeString("[]");
                case "infino_sql", "infino_sql_latest" -> nativeString("[{\"osid\":\"old\"}]"); // the deleted id holds a row
                case "infino_stored" -> nativeString(OLD_STORED);
                case "infino_append_prepared" -> nativeString(append);
                case "infino_delete_osids" -> {
                    deletes.incrementAndGet();
                    yield 0;
                }
                default -> null; // the latest hold and its release, and the frees
            }));
            try {
                InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
                List<InfinoWriter.Outcome> outcomes = List.of(
                    generated(0, "g1"),
                    generated(1, "g2"),
                    new InfinoWriter.Outcome(2, new DeleteRequest("i", "old"), new InfinoWriter.Write("old", null, true), null)
                );
                AtomicReference<BulkResponse> answered = new AtomicReference<>();
                AtomicReference<Exception> failed = new AtomicReference<>();
                writer.submit("t", new InfinoWriter.Waiter(SHARD, "i", outcomes, new BulkItemResponse[3], System.nanoTime(), ActionListener.wrap(answered::set, failed::set)));
                assertNull(String.valueOf(failed.get()), failed.get());
                BulkItemResponse[] items = answered.get().getItems();
                assertEquals(status + ": written by an earlier call", RestStatus.CREATED, items[0].status());
                assertEquals(status, items[1].status());
                assertTrue(items[1].getFailureMessage(), items[1].getFailureMessage().contains(status == RestStatus.SERVICE_UNAVAILABLE ? "did not answer" : "rate limit exceeded"));
                assertEquals(status + ": the delete is answered with the append's status", status, items[2].status());
                assertEquals(status + ": the delete is not sent", 0, deletes.get());
            } finally {
                InfinoNative.useLib(null);
            }
        }
    }

    /**
     * A 429 to the indices of index state management carries no rejected
     * execution, which it would send again for ever; any other index's does.
     */
    public void testIndexStateManagementIsNotToldToSendAgainForEver() {
        InfinoNative.PreparedFailure full = new InfinoNative.PreparedFailure(
            0,
            0,
            InfinoNative.ACCOUNT_FULL,
            false,
            RestStatus.TOO_MANY_REQUESTS,
            false,
            false,
            false
        );
        for (String index : List.of(".opendistro-job-scheduler-lock", ".opendistro-ism-config", "logs")) {
            BulkItemResponse.Failure failure = InfinoWriter.notTaken(index, "a", full);
            assertEquals(RestStatus.TOO_MANY_REQUESTS, failure.getStatus());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(failure.getCause()));
            assertTrue(failure.getMessage(), failure.getMessage().contains(InfinoNative.ACCOUNT_FULL));
            assertEquals(index, "logs".equals(index), failure.getCause() instanceof OpenSearchRejectedExecutionException);
        }
    }

    /**
     * A bulk to a full hosted account: each document is answered 429, which a
     * client sends again, with the service's reason and no word of a request
     * rate, and the bulk's delete is sent all the same, since the service
     * takes it and it frees space.
     */
    public void testABulkToAFullAccountIs429AndItsDeleteIsSent() {
        String reason = InfinoNative.ACCOUNT_FULL + ": backend: append: server returned 403: account row limit reached: 10 of 10 rows stored";
        AtomicInteger deletes = new AtomicInteger();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
            case "infino_prepared_failed" -> nativeString("[]");
            case "infino_sql", "infino_sql_latest" -> nativeString("[{\"osid\":\"old\"}]"); // the deleted id holds a row
            case "infino_stored" -> nativeString(OLD_STORED);
            case "infino_append_prepared" -> nativeString(
                "{\"ok\":0,\"failed\":[{\"b\":0,\"i\":0,\"reason\":\"" + reason + "\",\"permanent\":false,\"status\":429}]}"
            );
            case "infino_delete_osids" -> {
                deletes.incrementAndGet();
                yield 0;
            }
            default -> null; // the latest hold and its release, and the frees
        }));
        try {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            List<InfinoWriter.Outcome> outcomes = List.of(
                generated(0, "g1"),
                new InfinoWriter.Outcome(1, new DeleteRequest("i", "old"), new InfinoWriter.Write("old", null, true), null)
            );
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            AtomicReference<Exception> failed = new AtomicReference<>();
            writer.submit("t", new InfinoWriter.Waiter(SHARD, "i", outcomes, new BulkItemResponse[2], System.nanoTime(), ActionListener.wrap(answered::set, failed::set)));
            assertNull(String.valueOf(failed.get()), failed.get());
            BulkItemResponse[] items = answered.get().getItems();
            assertEquals(RestStatus.TOO_MANY_REQUESTS, items[0].status());
            assertTrue(items[0].getFailure().getCause() instanceof OpenSearchRejectedExecutionException);
            assertTrue(items[0].getFailureMessage(), items[0].getFailureMessage().contains("account row limit reached"));
            assertFalse(items[0].getFailureMessage(), items[0].getFailureMessage().contains("request rate"));
            assertEquals("the delete is sent", 1, deletes.get());
            assertEquals(RestStatus.OK, items[1].status());
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * On the hosted service, a proxy-mode append and its deletes record the
     * ids they wrote for the read window, before the bulk is answered: a get
     * of one of them waits out the window, and a get of any other id of the
     * table does not.
     */
    public void testACommitOnTheHostedServiceRecordsTheIdsItWrote() {
        String table = "writer_window_ids";
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
            case "infino_prepared_failed" -> nativeString("[]");
            case "infino_sql", "infino_sql_latest" -> nativeString("[{\"osid\":\"old\"}]"); // the deleted id holds a row
            case "infino_stored" -> nativeString(OLD_STORED);
            case "infino_append_prepared" -> nativeString("{\"ok\":1,\"failed\":[]}");
            case "infino_delete_osids" -> 0;
            default -> null; // the latest hold and its release, and the frees
        }));
        InfinoNative.configure(InfinoNative.Target.hosted("https://service.example", "logs", "ik_x"));
        InfinoNative.readWindow(TimeValue.timeValueSeconds(1));
        try {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            List<InfinoWriter.Outcome> outcomes = List.of(
                generated(0, "g1"),
                new InfinoWriter.Outcome(1, new DeleteRequest("i", "old"), new InfinoWriter.Write("old", null, true), null)
            );
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            AtomicReference<Exception> failed = new AtomicReference<>();
            writer.submit(table, new InfinoWriter.Waiter(SHARD, "i", outcomes, new BulkItemResponse[2], System.nanoTime(), ActionListener.wrap(answered::set, failed::set)));
            assertNull(String.valueOf(failed.get()), failed.get());
            assertFalse(answered.get().buildFailureMessage(), answered.get().hasFailures());
            long now = System.nanoTime();
            assertTrue("the appended id", InfinoReadWindow.untilVisible(table, Set.of("g1"), now, now) > 0);
            assertTrue("the deleted id", InfinoReadWindow.untilVisible(table, Set.of("old"), now, now) > 0);
            assertTrue("an id the bulk did not write", InfinoReadWindow.untilVisible(table, Set.of("other"), now, now) <= 0);
        } finally {
            InfinoReadWindow.dropped(table);
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
            InfinoNative.configure(InfinoNative.Target.node());
            InfinoNative.useLib(null);
        }
    }

    /**
     * A delete the hosted service turned away for the account's request
     * rate is a 429, one it did not answer a 503, and any other failure a
     * 500, as each delete of the bulk is answered.
     */
    public void testADeleteTheServiceDidNotTakeIs429Or503() {
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(InfinoNative.deleteFailed("t", 2, InfinoNative.DELETE_RATE_LIMITED)));
        RuntimeException unavailable = InfinoNative.deleteFailed("t", 2, InfinoNative.DELETE_UNAVAILABLE);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(unavailable));
        assertTrue(((InfinoNative.InfinoException) unavailable).unavailable());
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, ExceptionsHelper.status(InfinoNative.deleteFailed("t", 2, -2)));
        RuntimeException overBudget = InfinoNative.deleteFailed("t", 2, InfinoNative.DELETE_OVER_BUDGET);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(overBudget));
        assertTrue(overBudget.getMessage(), overBudget.getMessage().contains("infino.connection.memory_budget"));
    }

    /** The bridge's reason for a document with a field its table's mapping does not hold yet. */
    private static final String NOT_MAPPED = InfinoNative.NOT_MAPPED_YET + "field [note] is not in the mapping its table was declared from";

    /**
     * Once an update of an id is refused as not mapped yet, the bulk's later
     * writes of that id are refused the same way, unwritten, so the bulk
     * sends them again with it and they land after it, in the bulk's order:
     * a later index and a later delete of the id are held back, an earlier
     * write of it is written, and a write of another id is not held back.
     */
    public void testLaterWritesOfAnIdAreHeldBackBehindAnUpdateNotMappedYet() {
        List<String> checked = new ArrayList<>();
        AtomicInteger appends = new AtomicInteger();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
            case "infino_prepared_failed", "infino_sql", "infino_sql_latest" -> nativeString("[]"); // every row converts; the table is empty
            case "infino_stored" -> nativeString(NONE_STORED);
            case "infino_check_doc" -> {
                String document = (String) args[2];
                checked.add(document);
                yield nativeString(document.contains("note") ? NOT_MAPPED : "");
            }
            case "infino_append_prepared" -> {
                appends.incrementAndGet();
                yield nativeString("{\"ok\":2,\"failed\":[]}");
            }
            default -> null; // the latest hold and its release, and the frees
        }));
        try {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            UpdateRequest update = new UpdateRequest("i", "x").doc("{\"note\":\"wool\"}", MediaTypeRegistry.JSON);
            IndexRequest before = new IndexRequest("i").id("x").source("{\"n\":1}", MediaTypeRegistry.JSON);
            IndexRequest after = new IndexRequest("i").id("x").source("{\"n\":2}", MediaTypeRegistry.JSON);
            IndexRequest other = new IndexRequest("i").id("y").source("{\"n\":3}", MediaTypeRegistry.JSON);
            List<InfinoWriter.Outcome> outcomes = List.of(
                new InfinoWriter.Outcome(0, before, new InfinoWriter.Write("x", "{\"n\":1}", true, false), null),
                new InfinoWriter.Outcome(1, update, InfinoWriter.Write.update(update), null),
                new InfinoWriter.Outcome(2, after, new InfinoWriter.Write("x", "{\"n\":2}", true, false), null),
                new InfinoWriter.Outcome(3, new DeleteRequest("i", "x"), new InfinoWriter.Write("x", null, true), null),
                new InfinoWriter.Outcome(4, other, new InfinoWriter.Write("y", "{\"n\":3}", true, false), null)
            );
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            AtomicReference<Exception> failed = new AtomicReference<>();
            writer.submit("t", new InfinoWriter.Waiter(SHARD, "i", outcomes, new BulkItemResponse[5], System.nanoTime(), ActionListener.wrap(answered::set, failed::set)));
            assertNull(String.valueOf(failed.get()), failed.get());
            BulkItemResponse[] items = answered.get().getItems();

            assertEquals("the update merged into the earlier write of x", List.of("{\"n\":1,\"note\":\"wool\"}"), checked);
            assertEquals(1, appends.get());
            assertEquals("the earlier write of x is written", RestStatus.CREATED, items[0].status());
            assertEquals("the write of another id is not held back", RestStatus.CREATED, items[4].status());
            Throwable refused = ExceptionsHelper.unwrapCause(items[1].getFailure().getCause());
            assertTrue(refused.toString(), refused instanceof InfinoDynamicMapping.NotMappedYet);
            assertEquals("the update hands on the document it made", "{\"n\":1,\"note\":\"wool\"}", ((InfinoDynamicMapping.NotMappedYet) refused).document());
            assertEquals(RestStatus.TOO_MANY_REQUESTS, items[1].status());
            for (int slot : new int[] { 2, 3 }) {
                assertTrue("slot " + slot, items[slot].isFailed());
                Throwable held = ExceptionsHelper.unwrapCause(items[slot].getFailure().getCause());
                assertTrue(held.toString(), held instanceof InfinoDynamicMapping.NotMappedYet);
                assertNull(((InfinoDynamicMapping.NotMappedYet) held).document());
                assertEquals("[infino] " + InfinoWriter.heldBack("x"), held.getMessage());
                assertEquals(RestStatus.TOO_MANY_REQUESTS, items[slot].status());
            }
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /** The hosted service's answer to a read of a table its planner does not know, as the bridge gives it. */
    private static String notFound(String table) {
        return "{\"error\":\"backend: query_sql: server returned 400: query error: Error during planning: table 'datafusion.public."
            + table
            + "' not found\",\"status\":400}";
    }

    /** {@link #notFound} as the exception the bridge's answer is thrown as. */
    private static InfinoNative.InfinoException notFoundError(String table) {
        return new InfinoNative.InfinoException(
            "backend: query_sql: server returned 400: query error: Error during planning: table 'datafusion.public." + table + "' not found",
            RestStatus.BAD_REQUEST
        );
    }

    /** A mapping for a table the tests declare ({@link InfinoNative#keepMapping}), as a declaration keeps it. */
    private static final String DECLARED_MAPPING = "{\"properties\":{\"n\":{\"type\":\"long\"}}}";

    /** The planner's "not found" names the table, qualified or not; another table's, or another error, is not it. */
    public void testTableNotFoundNamesTheTable() {
        assertTrue(InfinoNative.tableNotFound(notFoundError("os__opendistro_security"), "os__opendistro_security"));
        assertTrue(InfinoNative.tableNotFound(new InfinoNative.InfinoException("table 't1' not found"), "t1"));
        assertFalse("another table", InfinoNative.tableNotFound(notFoundError("os__other"), "os__opendistro_security"));
        assertFalse("a table whose name ends with it", InfinoNative.tableNotFound(notFoundError("xt1"), "t1"));
        assertFalse("another error", InfinoNative.tableNotFound(new InfinoNative.InfinoException("server returned 500: t1"), "t1"));
    }

    /**
     * A read of a table this node declared that the backend answers it does
     * not hold is read again after each delay until it is found: the read's
     * answer is returned, after one pause per "not found".
     */
    public void testAReadOfADeclaredTableNotFoundYetIsReadAgain() {
        String table = "declared_found_on_third_read";
        InfinoNative.keepMapping(table, DECLARED_MAPPING, true);
        AtomicInteger reads = new AtomicInteger();
        List<Long> pauses = new ArrayList<>();
        long answer = InfinoWriter.onceSeen(table, () -> {
            if (reads.incrementAndGet() < 3) {
                throw notFoundError(table);
            }
            return 41L;
        }, new long[] { 10, 20, 40 }, pauses::add);
        assertEquals(41L, answer);
        assertEquals(3, reads.get());
        assertEquals(List.of(10L, 20L), pauses);
    }

    /**
     * A declared table still not found after the last delay fails the append
     * with 503, so a client sends its writes again, after one read more than
     * there are delays; an interrupted wait fails it the same way and keeps
     * the interrupt.
     */
    public void testADeclaredTableNeverFoundFailsWith503() throws Exception {
        String table = "declared_never_found";
        InfinoNative.keepMapping(table, DECLARED_MAPPING, true);
        AtomicInteger reads = new AtomicInteger();
        List<Long> pauses = new ArrayList<>();
        InfinoNative.InfinoException e;
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(InfinoWriter.class))) {
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "the last failed read warns",
                    InfinoWriter.class.getName(),
                    Level.WARN,
                    "*table " + table + " this node declared is still not found after 3 reads; nothing was written*"
                )
            );
            e = expectThrows(InfinoNative.InfinoException.class, () -> InfinoWriter.onceSeen(table, () -> {
                reads.incrementAndGet();
                throw notFoundError(table);
            }, new long[] { 10, 20 }, pauses::add));
            appender.assertAllExpectationsMatched();
        }
        assertEquals(3, reads.get());
        assertEquals(List.of(10L, 20L), pauses);
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, e.retryStatus());
        assertTrue(e.getMessage(), e.getMessage().contains("nothing was written"));
        assertTrue(e.getMessage(), e.getMessage().contains("not found"));

        reads.set(0);
        try {
            InfinoNative.InfinoException cut = expectThrows(InfinoNative.InfinoException.class, () -> InfinoWriter.onceSeen(table, () -> {
                reads.incrementAndGet();
                throw notFoundError(table);
            }, new long[] { 10, 20 }, millis -> { throw new InterruptedException(); }));
            assertEquals(1, reads.get());
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, cut.retryStatus());
            assertTrue("the interrupt is kept", Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    /**
     * A "not found" of a table this node did not declare, and any other
     * failure of a declared one, is thrown at once, unread again.
     */
    public void testOnlyANotFoundOfADeclaredTableIsReadAgain() {
        String declared = "declared_other_failure";
        InfinoNative.keepMapping(declared, DECLARED_MAPPING, true);
        String undeclared = "never_declared_here";
        assertFalse(InfinoNative.declaredHere(undeclared));
        List<Long> pauses = new ArrayList<>();
        long[] delays = { 10, 20 };

        InfinoNative.InfinoException notOurs = notFoundError(undeclared);
        assertSame(notOurs, expectThrows(InfinoNative.InfinoException.class, () -> InfinoWriter.onceSeen(undeclared, () -> {
            throw notOurs;
        }, delays, pauses::add)));

        InfinoNative.InfinoException other = new InfinoNative.InfinoException("server returned 500: boom");
        assertSame(other, expectThrows(InfinoNative.InfinoException.class, () -> InfinoWriter.onceSeen(declared, () -> {
            throw other;
        }, delays, pauses::add)));

        InfinoNative.InfinoException anotherTable = notFoundError("some_other_table");
        assertSame(anotherTable, expectThrows(InfinoNative.InfinoException.class, () -> InfinoWriter.onceSeen(declared, () -> {
            throw anotherTable;
        }, delays, pauses::add)));
        assertEquals("nothing was read again", List.of(), pauses);
    }

    /**
     * The first append to a table this node just declared, whose first reads
     * the backend answers with "table not found", reads the table again and
     * writes the bulk: each document is answered 201, in one append. Before,
     * the bulk failed whole, and a client that sends it once, as the
     * security plugin sends its default users and roles, never wrote it.
     */
    public void testTheFirstAppendToADeclaredTableNotFoundYetIsWritten() {
        String table = "declared_then_unseen";
        InfinoNative.keepMapping(table, DECLARED_MAPPING, true);
        AtomicInteger latestReads = new AtomicInteger();
        AtomicInteger appends = new AtomicInteger();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
            case "infino_prepared_failed" -> nativeString("[]"); // every row converts
            // The first two reads of the table's highest sequence number find no table; the third finds it empty.
            case "infino_sql_latest" -> nativeString(latestReads.incrementAndGet() <= 2 ? notFound(table) : "[]");
            case "infino_append_prepared" -> {
                appends.incrementAndGet();
                yield nativeString("{\"ok\":2,\"failed\":[]}");
            }
            default -> null; // the latest hold and its release, and the frees
        }));
        try {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            List<InfinoWriter.Outcome> outcomes = List.of(generated(0, "g1"), generated(1, "g2"));
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            AtomicReference<Exception> failed = new AtomicReference<>();
            writer.submit(table, new InfinoWriter.Waiter(SHARD, "i", outcomes, new BulkItemResponse[2], System.nanoTime(), ActionListener.wrap(answered::set, failed::set)));
            assertNull(String.valueOf(failed.get()), failed.get());
            assertFalse(answered.get().buildFailureMessage(), answered.get().hasFailures());
            for (BulkItemResponse item : answered.get().getItems()) {
                assertEquals(RestStatus.CREATED, item.status());
            }
            assertEquals("one append, after the table was found", 1, appends.get());
            assertTrue("the table was read again until found: " + latestReads.get(), latestReads.get() >= 3);
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * An append waits for a table this node has just declared without
     * holding its batch's sequence lock: a shard close, which takes that
     * lock, is not held up by the wait.
     */
    public void testTheWaitForAJustDeclaredTableIsNotUnderTheSequenceLock() {
        String table = "declared_wait_outside_seq_lock";
        InfinoNative.keepMapping(table, DECLARED_MAPPING, true);
        AtomicInteger latestReads = new AtomicInteger();
        List<Boolean> heldDuringWait = new ArrayList<>();
        AtomicReference<InfinoWriter> writer = new AtomicReference<>();
        InfinoWriter w = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE, 1, millis -> {
            assertTrue("the table's batch exists while it waits", writer.get().keeps(table));
            heldDuringWait.add(writer.get().holdsSeqLock(table));
        });
        writer.set(w);
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
            case "infino_prepared_failed" -> nativeString("[]"); // every row converts
            // The first read of the table's highest sequence number finds no table; the next finds it empty.
            case "infino_sql_latest" -> nativeString(latestReads.incrementAndGet() == 1 ? notFound(table) : "[]");
            case "infino_append_prepared" -> nativeString("{\"ok\":2,\"failed\":[]}");
            default -> null; // the latest hold and its release, and the frees
        }));
        try {
            List<InfinoWriter.Outcome> outcomes = List.of(generated(0, "g1"), generated(1, "g2"));
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            AtomicReference<Exception> failed = new AtomicReference<>();
            w.submit(table, new InfinoWriter.Waiter(SHARD, "i", outcomes, new BulkItemResponse[2], System.nanoTime(), ActionListener.wrap(answered::set, failed::set)));
            assertNull(String.valueOf(failed.get()), failed.get());
            assertFalse(answered.get().buildFailureMessage(), answered.get().hasFailures());
            assertTrue("the table was read again until found: " + latestReads.get(), latestReads.get() >= 3);
            assertEquals("one wait, between the reads", 1, heldDuringWait.size());
            assertFalse("the wait ran with the batch's sequence lock let go", heldDuringWait.get(0));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * An append that reads a just-declared table again holds the latest-read
     * connection once for all its reads, not once per try.
     */
    public void testARetryOfAJustDeclaredTableHoldsLatestOnce() {
        String table = "declared_one_latest_hold";
        InfinoNative.keepMapping(table, DECLARED_MAPPING, true);
        AtomicInteger latestReads = new AtomicInteger();
        AtomicInteger holds = new AtomicInteger();
        InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE, 1, millis -> {});
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with", "infino_prepare_batch" -> new Memory(1);
            case "infino_prepared_failed" -> nativeString("[]"); // every row converts
            case "infino_hold_latest" -> {
                holds.incrementAndGet();
                yield null;
            }
            // The first two reads of the table's highest sequence number find no table; the third finds it empty.
            case "infino_sql_latest" -> nativeString(latestReads.incrementAndGet() <= 2 ? notFound(table) : "[]");
            case "infino_append_prepared" -> nativeString("{\"ok\":2,\"failed\":[]}");
            default -> null; // the latest release and the frees
        }));
        try {
            List<InfinoWriter.Outcome> outcomes = List.of(generated(0, "g1"), generated(1, "g2"));
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            AtomicReference<Exception> failed = new AtomicReference<>();
            writer.submit(table, new InfinoWriter.Waiter(SHARD, "i", outcomes, new BulkItemResponse[2], System.nanoTime(), ActionListener.wrap(answered::set, failed::set)));
            assertNull(String.valueOf(failed.get()), failed.get());
            assertFalse(answered.get().buildFailureMessage(), answered.get().hasFailures());
            assertTrue("the table was read again until found: " + latestReads.get(), latestReads.get() >= 3);
            assertEquals("one latest-read hold across the retries", 1, holds.get());
            // readingLatestAs makes one more setting; the append's retries must have made one, not one each.
            assertEquals("one latest-read setting across the retries", 2, writer.readingLatestAs(table, "after"));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    private static Pointer nativeString(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Memory m = new Memory(bytes.length + 1);
        m.write(0, bytes, 0, bytes.length);
        m.setByte(bytes.length, (byte) 0);
        return m;
    }

    /** Lucene's refusal of a keyword value past one term, as the bridge gives it. */
    private static final String IMMENSE =
        "Document contains at least one immense term in field=\"w\" (whose UTF8 encoding is longer than the max length 32766), all of which were skipped.";
    /** Lucene's refusal of a value past one term in a keyword with doc values only. */
    private static final String DOC_VALUES = "DocValuesField \"v\" is too large, must be <= 32766";

    /**
     * A keyword value too long for one term fails as stock fails it, an illegal argument with Lucene's
     * reason as it stands, in both modes; any other refusal keeps its own answer.
     */
    public void testAValueTooLongForOneTermIsRefusedWithLucenesReasonInBothModes() {
        for (String why : List.of(IMMENSE, DOC_VALUES)) {
            assertTrue(why, InfinoWriter.tooLongForOneTerm(why));
            for (Exception e : List.of(InfinoWriter.refused(why), InfinoWriter.refusedAtWrite(why))) {
                assertEquals(IllegalArgumentException.class, e.getClass());
                assertEquals(why, e.getMessage());
                assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
            }
        }
        String other = "field [n]: not a number";
        assertFalse(InfinoWriter.tooLongForOneTerm(other));
        assertEquals("[infino] " + other, InfinoWriter.refused(other).getMessage());
        assertEquals(IllegalArgumentException.class, InfinoWriter.refused(other).getClass());
        Exception atWrite = InfinoWriter.refusedAtWrite(other);
        assertEquals(MapperParsingException.class, atWrite.getClass());
        assertEquals("[infino] " + other, atWrite.getMessage());
        // A reason that only mentions the words further in is not Lucene's refusal.
        assertFalse(InfinoWriter.tooLongForOneTerm("field [w]: " + IMMENSE));
    }

    /** The UUID of the index the takeover tests write: the scope its writers commit under. */
    private static final String TAKEN_UUID = "uuid-taken";
    /** What the bridge answers a write the table refused because another node took its writes over. */
    private static final String FENCED = "{\"error\":\"fenced: the table holds a later commit under this scope\",\"fenced\":true,\"status\":503}";

    /** An index of one shard whose primary is on this node, as the takeover tests write it. */
    private static IndexMetadata takenIndex() {
        return IndexMetadata.builder("taken")
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, TAKEN_UUID))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
    }

    /**
     * Run {@code test} on a node that holds {@code md}'s primary, with the bridge answering
     * each call by its name from {@code answers} (null for one not named) and
     * every call it gets recorded, in order, in {@code calls}.
     */
    private void asTheWriter(IndexMetadata md, Map<String, Object> answers, List<String> calls, Runnable test) {
        withPrimaryOn("node", md, answers, calls, test);
    }

    /** A node whose build fences its writes. */
    private static DiscoveryNode fencing(String id) {
        return new DiscoveryNode(
            id,
            buildNewFakeTransportAddress(),
            Map.of(InfinoFence.NODE_ATTRIBUTE, InfinoFence.NODE_ATTRIBUTE_VALUE),
            DiscoveryNodeRole.BUILT_IN_ROLES,
            Version.CURRENT
        );
    }

    /** {@link #asTheWriter}, with {@code md}'s primary on node {@code primaryNode} of a cluster of this node and {@code other}. */
    private void withPrimaryOn(String primaryNode, IndexMetadata md, Map<String, Object> answers, List<String> calls, Runnable test) {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        DiscoveryNode local = fencing("node");
        DiscoveryNode other = fencing("other");
        ShardId shard = new ShardId(md.getIndex(), 0);
        ClusterState state = ClusterState.builder(new ClusterName("test"))
            .nodes(DiscoveryNodes.builder().add(local).add(other).localNodeId("node").clusterManagerNodeId("node"))
            .metadata(Metadata.builder().put(md, false))
            .routingTable(
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(md.getIndex()).addShard(TestShardRouting.newShardRouting(shard, primaryNode, true, ShardRoutingState.STARTED)))
                    .build()
            )
            .build();
        ClusterService clusters = ClusterServiceUtils.createClusterService(threadPool, local);
        ClusterServiceUtils.setState(clusters, state);
        InfinoServices.bind(clusters, threadPool);
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> {
            String name = method.getName();
            if ("infino_take_over".equals(name)) {
                calls.add(name + " " + args[2] + " " + args[3]);
            } else {
                calls.add(name);
            }
            Object answer = answers.get(name);
            return answer instanceof String json ? nativeString(json) : answer;
        }));
        try {
            test.run();
        } finally {
            InfinoNative.useLib(null);
            InfinoServices.bind(null, null);
            clusters.close();
            terminate(threadPool);
        }
    }

    /** The bridge's answers to a writer whose table is empty and takes every write; {@code overrides} replace some. */
    private static Map<String, Object> takesEverything(Map<String, Object> overrides) {
        Map<String, Object> answers = new HashMap<>();
        answers.put("infino_open_with", new Memory(1));
        answers.put("infino_prepare_batch", new Memory(1));
        answers.put("infino_prepared_failed", "[]");
        answers.put("infino_sql_latest", "[]");
        answers.put("infino_columns", "[]");
        answers.put("infino_take_over", "{\"seq\":180388626432}");
        answers.put("infino_check_writer", "{\"writes\":true}");
        answers.put("infino_append_prepared", "{\"ok\":1,\"failed\":[]}");
        answers.put("infino_stored", NONE_STORED);
        answers.putAll(overrides);
        return answers;
    }

    /** One bulk to {@code md}: {@code write} under {@code request}, answered into {@code answered}. */
    private static InfinoWriter.Waiter oneWrite(IndexMetadata md, DocWriteRequest<?> request, InfinoWriter.Write write, AtomicReference<BulkResponse> answered) {
        return bulkOf(md, answered, new InfinoWriter.Outcome(0, request, write, null));
    }

    /** One bulk to {@code md} of {@code outcomes}, answered into {@code answered}. */
    private static InfinoWriter.Waiter bulkOf(IndexMetadata md, AtomicReference<BulkResponse> answered, InfinoWriter.Outcome... outcomes) {
        return new InfinoWriter.Waiter(
            new ShardId(md.getIndex(), 0),
            md.getIndex().getName(),
            List.of(outcomes),
            new BulkItemResponse[outcomes.length],
            System.nanoTime(),
            ActionListener.wrap(answered::set, e -> fail("the bulk failed whole: " + e))
        );
    }

    /** {@link #takenIndex()}, Infino-backed in proxy mode, which a node takes over as soon as it is named the writer. */
    private static IndexMetadata takenProxyIndex() {
        return IndexMetadata.builder(takenIndex())
            .settings(
                Settings.builder()
                    .put(takenIndex().getSettings())
                    .put(InfinoPlugin.INFINO_ENABLED.getKey(), true)
                    .put(InfinoPlugin.INFINO_MODE.getKey(), InfinoPlugin.MODE_PROXY)
            )
            .build();
    }

    /** {@code state} with {@code md}'s primary started on node {@code primaryNode}, as a new copy, one version on. */
    private static ClusterState primaryMovedTo(ClusterState state, IndexMetadata md, String primaryNode) {
        ShardId shard = new ShardId(md.getIndex(), 0);
        return ClusterState.builder(state)
            .incrementVersion()
            .routingTable(
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(md.getIndex()).addShard(TestShardRouting.newShardRouting(shard, primaryNode, true, ShardRoutingState.STARTED)))
                    .build()
            )
            .build();
    }

    /** The takeovers among the bridge calls, each as its call, scope and epoch. */
    private static List<String> takeOvers(List<String> calls) {
        return calls.stream().filter(c -> c.startsWith("infino_take_over")).toList();
    }

    /**
     * A node the cluster state names a proxy-mode table's writer takes its
     * writes over at once, at that state's version, not at its first write:
     * the takeover is what settles an update the writer before it published
     * and did not finish, so with no write to follow (a full-cluster restart
     * after a kill), reads would otherwise see both versions of each updated
     * document until that writer's lease ran out. Its first write then takes
     * nothing over again.
     */
    public void testANodeNamedTheWriterTakesTheTableOverBeforeItsFirstWrite() {
        IndexMetadata md = takenProxyIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of()), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            ClusterState named = InfinoServices.clusterService().state();
            ClusterState before = ClusterState.builder(named).routingTable(RoutingTable.builder().build()).build();
            writer.onClusterChanged(new ClusterChangedEvent("test", named, before), m -> "t");
            String takeOver = "infino_take_over " + TAKEN_UUID + " " + named.version();
            assertEquals(List.of(takeOver), takeOvers(calls));
            // A state that leaves the writer where it was takes nothing over.
            writer.onClusterChanged(new ClusterChangedEvent("test", named, named), m -> "t");
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            writer.submit("t", oneWrite(md, new IndexRequest("taken").id("g"), new InfinoWriter.Write("g", "{\"n\":1}", false, false), answered));
            assertNotNull("the bulk was not answered", answered.get());
            assertFalse(answered.get().buildFailureMessage(), answered.get().hasFailures());
            assertEquals("the first write took the table over again: " + calls, List.of(takeOver), takeOvers(calls));
        });
    }

    /**
     * A node named the writer in a later cluster state than the writer before
     * it, as after a full-cluster restart, takes the writes over at that
     * later state's version, which is above the epoch the writer before it
     * took them over at: the cluster state version is persisted and only
     * grows, so the table fences the writer before it out and settles its
     * unfinished update. A node that is not the writer takes nothing over.
     */
    public void testANodeNamedTheWriterLaterTakesOverAboveTheWriterBeforeIt() {
        IndexMetadata md = takenProxyIndex();
        List<String> calls = new ArrayList<>();
        withPrimaryOn("other", md, takesEverything(Map.of()), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            ClusterState elsewhere = InfinoServices.clusterService().state();
            ClusterState none = ClusterState.builder(elsewhere).routingTable(RoutingTable.builder().build()).build();
            writer.onClusterChanged(new ClusterChangedEvent("test", elsewhere, none), m -> "t");
            assertEquals("took over as another node's copy: " + calls, List.of(), takeOvers(calls));
            ClusterServiceUtils.setState(InfinoServices.clusterService(), primaryMovedTo(elsewhere, md, "node"));
            ClusterState here = InfinoServices.clusterService().state();
            writer.onClusterChanged(new ClusterChangedEvent("test", here, elsewhere), m -> "t");
            assertTrue(here.version() > elsewhere.version());
            assertEquals(List.of("infino_take_over " + TAKEN_UUID + " " + here.version()), takeOvers(calls));
        });
    }

    /**
     * A node that starts writing a table takes its writes over before it
     * reads anything of it: past the takeover no commit of the node before
     * it lands, so what it reads (the highest sequence number, the ids the
     * table holds) is all the node before it committed. It takes over under
     * the index's UUID, at the version of the cluster state in which it
     * found itself the writer, and once only while the writer stays.
     */
    public void testANodeTakesTheTableOverBeforeItReadsIt() {
        IndexMetadata md = takenIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of()), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            for (int bulk = 0; bulk < 2; bulk++) {
                AtomicReference<BulkResponse> answered = new AtomicReference<>();
                String id = "g" + bulk;
                writer.submit("t", oneWrite(md, new IndexRequest("taken").id(id), new InfinoWriter.Write(id, "{\"n\":1}", false, false), answered));
                assertNotNull("the bulk was not answered", answered.get());
                assertFalse(answered.get().buildFailureMessage(), answered.get().hasFailures());
            }
            String takeOver = "infino_take_over " + TAKEN_UUID + " " + InfinoServices.clusterService().state().version();
            assertEquals(calls.toString(), 1, calls.stream().filter(c -> c.startsWith("infino_take_over")).count());
            int took = calls.indexOf(takeOver);
            assertTrue(calls.toString(), took >= 0);
            assertTrue("read before the takeover: " + calls, took < calls.indexOf("infino_sql_latest"));
            assertTrue("appended before the takeover: " + calls, took < calls.indexOf("infino_append_prepared"));
        });
    }

    /**
     * A node whose append the table refuses because another node took the
     * table over answers the bulk's writes 503, for the client to send
     * again, and acknowledges none. Its next bulks are answered the same
     * without a call to the table, until its cluster state names another
     * writer: before, a paused or cut-off writer went on committing and
     * acknowledging writes over the new writer's.
     */
    public void testAWriterAnotherNodeTookOverFromAnswers503AndStopsWriting() {
        IndexMetadata md = takenIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of("infino_append_prepared", FENCED)), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            for (int bulk = 0; bulk < 2; bulk++) {
                AtomicReference<BulkResponse> answered = new AtomicReference<>();
                String id = "g" + bulk;
                writer.submit("t", oneWrite(md, new IndexRequest("taken").id(id), new InfinoWriter.Write(id, "{\"n\":1}", false, false), answered));
                assertNotNull("the bulk was not answered", answered.get());
                BulkItemResponse item = answered.get().getItems()[0];
                assertTrue("a write the table refused was acknowledged", item.isFailed());
                assertEquals(RestStatus.SERVICE_UNAVAILABLE, item.status());
            }
            assertEquals("the second bulk made no call to the table: " + calls, 1, calls.stream().filter("infino_append_prepared"::equals).count());
            assertEquals(calls.toString(), 1, calls.stream().filter(c -> c.startsWith("infino_take_over")).count());
        });
    }

    /**
     * A node whose takeover the table refuses (another node took the writes
     * over at a later epoch) answers the bulk 503 and appends nothing. Its
     * next bulks are answered the same with no call to the table while its
     * cluster state names the same writer copy. Once the copy changes (a
     * new allocation of the primary on this node), the node takes the
     * writes over again, at the new state's version, and writes.
     */
    public void testARefusedTakeoverStopsWritesUntilTheWriterCopyChanges() {
        IndexMetadata md = takenIndex();
        List<String> calls = new ArrayList<>();
        Map<String, Object> answers = takesEverything(Map.of("infino_take_over", FENCED));
        asTheWriter(md, answers, calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            for (int bulk = 0; bulk < 2; bulk++) {
                AtomicReference<BulkResponse> answered = new AtomicReference<>();
                String id = "g" + bulk;
                writer.submit("t", oneWrite(md, new IndexRequest("taken").id(id), new InfinoWriter.Write(id, "{\"n\":1}", false, false), answered));
                assertNotNull("the bulk was not answered", answered.get());
                BulkItemResponse item = answered.get().getItems()[0];
                assertTrue("a write of a node whose takeover was refused was acknowledged", item.isFailed());
                assertEquals(RestStatus.SERVICE_UNAVAILABLE, item.status());
            }
            assertEquals("the second bulk asked the table again: " + calls, 1, calls.stream().filter(c -> c.startsWith("infino_take_over")).count());
            assertFalse("appended: " + calls, calls.contains("infino_append_prepared"));

            // The primary is allocated again on this node: a new writer copy, in a later cluster state.
            answers.put("infino_take_over", "{\"seq\":180388626432}");
            ClusterService clusters = InfinoServices.clusterService();
            ShardId shard = new ShardId(md.getIndex(), 0);
            ClusterState moved = ClusterState.builder(clusters.state())
                .incrementVersion()
                .routingTable(
                    RoutingTable.builder()
                        .add(IndexRoutingTable.builder(md.getIndex()).addShard(TestShardRouting.newShardRouting(shard, "node", true, ShardRoutingState.STARTED)))
                        .build()
                )
                .build();
            ClusterServiceUtils.setState(clusters, moved);
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            writer.submit("t", oneWrite(md, new IndexRequest("taken").id("g2"), new InfinoWriter.Write("g2", "{\"n\":1}", false, false), answered));
            assertNotNull("the bulk was not answered", answered.get());
            assertFalse(answered.get().buildFailureMessage(), answered.get().hasFailures());
            assertTrue("took over at the new copy's epoch: " + calls, calls.contains("infino_take_over " + TAKEN_UUID + " " + clusters.state().version()));
            assertTrue("appended: " + calls, calls.contains("infino_append_prepared"));
        });
    }

    /** The table's answer to a lookup of the ids a bulk names: it holds {@code x}, written under sequence number 5. */
    private static final String HOLDS_X = "[{\"osid\":\"x\",\"osseq\":5}]";
    /** What the table answers a lookup of the stored numbers of {@code x}: it holds the row, at sequence number 5. */
    private static final String STORES_X = "{\"stored\":{\"x\":{\"seq\":5,\"version\":1}}}";
    /** What the bridge returns for a delete that failed for a reason it has no code of its own for. */
    private static final int DELETE_FAILED = -2;

    /**
     * A bulk that writes an id the table holds and then deletes it is
     * written as the delete alone: the write's row is never appended, and
     * the delete removes the old row. When that delete fails, nothing of the
     * id changed, so the write is answered with the delete's failure too.
     * Before, it was answered as written while the table kept the old row:
     * an acknowledged write lost, and an older version visible again. A
     * delete refused because another node took the table over answers both
     * 503, for the client to send them again to the node that writes it now.
     */
    public void testAWriteFoldedIntoADeleteThatFailedIsNotAcknowledged() {
        IndexMetadata md = takenIndex();
        for (int rc : new int[] { InfinoNative.DELETE_FENCED, DELETE_FAILED }) {
            List<String> calls = new ArrayList<>();
            Map<String, Object> answers = takesEverything(Map.of("infino_sql_latest", HOLDS_X, "infino_stored", STORES_X, "infino_delete_osids", rc));
            asTheWriter(md, answers, calls, () -> {
                InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
                AtomicReference<BulkResponse> answered = new AtomicReference<>();
                writer.submit(
                    "t",
                    bulkOf(
                        md,
                        answered,
                        new InfinoWriter.Outcome(0, new IndexRequest("taken").id("x"), new InfinoWriter.Write("x", "{\"n\":2}", true), null),
                        new InfinoWriter.Outcome(1, new DeleteRequest("taken").id("x"), new InfinoWriter.Write("x", null, true), null)
                    )
                );
                assertNotNull("the bulk was not answered", answered.get());
                assertTrue("the delete was not sent: " + calls, calls.contains("infino_delete_osids"));
                RestStatus expected = rc == InfinoNative.DELETE_FENCED ? RestStatus.SERVICE_UNAVAILABLE : RestStatus.INTERNAL_SERVER_ERROR;
                for (BulkItemResponse item : answered.get().getItems()) {
                    assertTrue("rc " + rc + ": the " + item.getOpType() + " of an id whose delete failed was acknowledged", item.isFailed());
                    assertEquals("rc " + rc + ": " + item.getOpType(), expected, item.status());
                }
            });
        }
    }

    /**
     * A delete of a document the table does not hold commits nothing, so
     * nothing tells a node that another node took the table over since it
     * last read it. It asks before it answers: a node that woke from a pause
     * with an old cluster state answered such deletes 404 from its old view
     * while the new writer held the documents, and the deletes were lost.
     */
    public void testADeleteThatCommitsNothingAsksWhetherTheNodeStillWritesTheTable() {
        IndexMetadata md = takenIndex();
        for (boolean stillWrites : new boolean[] { true, false }) {
            List<String> calls = new ArrayList<>();
            Map<String, Object> answers = takesEverything(stillWrites ? Map.of() : Map.of("infino_check_writer", FENCED));
            asTheWriter(md, answers, calls, () -> {
                InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
                AtomicReference<BulkResponse> answered = new AtomicReference<>();
                writer.submit("t", oneWrite(md, new DeleteRequest("taken").id("x"), new InfinoWriter.Write("x", null, true, false), answered));
                assertNotNull("the bulk was not answered", answered.get());
                BulkItemResponse item = answered.get().getItems()[0];
                assertTrue(calls.toString(), calls.contains("infino_check_writer"));
                if (stillWrites) {
                    assertFalse(item.getFailureMessage(), item.isFailed());
                    assertEquals(DocWriteResponse.Result.NOT_FOUND, item.getResponse().getResult());
                } else {
                    assertTrue("answered not found from an old view", item.isFailed());
                    assertEquals(RestStatus.SERVICE_UNAVAILABLE, item.status());
                }
            });
        }
    }

    /**
     * A bulk staged on a node whose cluster state, by the time its append
     * runs, puts the table's writer on another node (a node that woke from a
     * pause with bulks staged) writes nothing and takes nothing over: its
     * writes are answered 503 for the client to send again. Before, the node
     * took the writes over as the other node's copy, at the newer cluster
     * state's version, and so cut off the node that writes the table.
     */
    public void testABulkStagedBeforeThePrimaryMovedAwayWritesNothingHere() {
        IndexMetadata md = takenIndex();
        List<String> calls = new ArrayList<>();
        withPrimaryOn("other", md, takesEverything(Map.of()), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            writer.submit("t", oneWrite(md, new IndexRequest("taken").id("g"), new InfinoWriter.Write("g", "{\"n\":1}", false, false), answered));
            assertNotNull("the bulk was not answered", answered.get());
            BulkItemResponse item = answered.get().getItems()[0];
            assertTrue("a write staged before the primary moved was written here", item.isFailed());
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, item.status());
            assertFalse("took the table over as another node's copy: " + calls, calls.stream().anyMatch(c -> c.startsWith("infino_take_over")));
            assertFalse("appended: " + calls, calls.contains("infino_append_prepared"));
        });
    }

    /**
     * While a node of an earlier build is in the cluster, a table's writer
     * takes nothing over, as it is named and at its writes alike: the
     * takeover moves the table to a format that node cannot read. Its writes
     * land without one. Once that node is gone, the writer takes the table
     * over and, at its next write, reads the table's numbers again before it
     * writes: a commit of the writer before it could land until then.
     */
    public void testNothingIsTakenOverWhileANodeOfAnEarlierBuildIsHere() {
        IndexMetadata md = takenProxyIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of()), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            ClusterState mixed = withAnEarlierNode(InfinoServices.clusterService().state());
            ClusterState before = ClusterState.builder(mixed).routingTable(RoutingTable.builder().build()).build();
            writer.onClusterChanged(new ClusterChangedEvent("test", mixed, before), m -> "t");
            assertEquals("took over a table an earlier build still reads: " + calls, List.of(), takeOvers(calls));
            ClusterServiceUtils.setState(InfinoServices.clusterService(), mixed);
            for (String id : List.of("g", "h")) {
                assertFalse(wrote(writer, md, id).hasFailures());
            }
            assertEquals("a write took over a table an earlier build still reads: " + calls, List.of(), takeOvers(calls));
            assertEquals(calls.toString(), 2, calls.stream().filter("infino_append_prepared"::equals).count());
            long settled = calls.stream().filter("infino_sql_latest"::equals).count();

            ClusterState upgraded = ClusterState.builder(mixed)
                .incrementVersion()
                .nodes(DiscoveryNodes.builder(mixed.nodes()).remove("earlier"))
                .build();
            ClusterServiceUtils.setState(InfinoServices.clusterService(), upgraded);
            writer.onClusterChanged(new ClusterChangedEvent("test", upgraded, mixed), m -> "t");
            assertEquals(List.of("infino_take_over " + TAKEN_UUID + " " + upgraded.version()), takeOvers(calls));
            assertFalse(wrote(writer, md, "i").hasFailures());
            assertTrue("the numbers were not read again past the takeover: " + calls, calls.stream().filter("infino_sql_latest"::equals).count() > settled);
            assertFalse(wrote(writer, md, "j").hasFailures());
            assertEquals("taken over once: " + calls, 1, takeOvers(calls).size());
        });
    }

    /**
     * A node of an earlier build that joins after the tables moved holds no
     * takeover back on a table this node took over before: the table refuses
     * a writer at its old number once another node has taken it over, so this
     * node, named its writer again, takes it over at the new state's version.
     */
    public void testATableTakenOverBeforeANodeOfAnEarlierBuildJoinedIsTakenOverAgain() {
        IndexMetadata md = takenProxyIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of()), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            ClusterState fencing = InfinoServices.clusterService().state();
            assertFalse(wrote(writer, md, "g").hasFailures());
            ClusterServiceUtils.setState(InfinoServices.clusterService(), primaryMovedTo(withAnEarlierNode(fencing), md, "node"));
            ClusterState again = InfinoServices.clusterService().state(); // publishing it raised its version
            assertFalse(wrote(writer, md, "h").hasFailures());
            assertEquals(
                List.of("infino_take_over " + TAKEN_UUID + " " + fencing.version(), "infino_take_over " + TAKEN_UUID + " " + again.version()),
                takeOvers(calls)
            );
        });
    }

    /** The answer of {@code writer} to a bulk that writes document {@code id} to table {@code t}. */
    private static BulkResponse wrote(InfinoWriter writer, IndexMetadata md, String id) {
        AtomicReference<BulkResponse> answered = new AtomicReference<>();
        writer.submit("t", oneWrite(md, new IndexRequest("taken").id(id), new InfinoWriter.Write(id, "{\"n\":1}", false, false), answered));
        assertNotNull("the bulk was not answered", answered.get());
        return answered.get();
    }

    /** When the last node of an earlier build leaves, a writer named before takes its table over at once, though no shard moved. */
    public void testTheLastNodeOfAnEarlierBuildLeavingLetsTheWriterTakeOver() {
        IndexMetadata md = takenProxyIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of()), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            ClusterState upgraded = InfinoServices.clusterService().state();
            writer.onClusterChanged(new ClusterChangedEvent("test", upgraded, withAnEarlierNode(upgraded)), m -> "t");
            assertEquals(List.of("infino_take_over " + TAKEN_UUID + " " + upgraded.version()), takeOvers(calls));
        });
    }

    /** A takeover that waited for a thread is not made when a node of an earlier build joined again meanwhile, or the copy moved on. */
    public void testAQueuedTakeoverIsCheckedAgainBeforeItRuns() {
        IndexMetadata md = takenProxyIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of()), calls, () -> {
            List<Runnable> queued = new ArrayList<>();
            InfinoWriter writer = new InfinoWriter(() -> queued::add, 100, Long.MAX_VALUE);
            ClusterState named = InfinoServices.clusterService().state();
            ClusterState before = ClusterState.builder(named).routingTable(RoutingTable.builder().build()).build();
            for (ClusterState meanwhile : List.of(withAnEarlierNode(named), primaryMovedTo(named, md, "other"))) {
                queued.clear();
                writer.onClusterChanged(new ClusterChangedEvent("test", named, before), m -> "t");
                assertEquals(1, queued.size());
                ClusterServiceUtils.setState(InfinoServices.clusterService(), ClusterState.builder(meanwhile).incrementVersion().build());
                queued.get(0).run();
                assertEquals(List.of(), takeOvers(calls));
            }
        });
    }

    /** {@code state} with one more node, whose build is from before fences. */
    private static ClusterState withAnEarlierNode(ClusterState state) {
        DiscoveryNode earlier = new DiscoveryNode("earlier", buildNewFakeTransportAddress(), Version.CURRENT);
        return ClusterState.builder(state).nodes(DiscoveryNodes.builder(state.nodes()).add(earlier)).build();
    }

    /** An append pool that takes no more work holds back no other index's takeover, and fails nothing on the cluster state's thread. */
    public void testATakeoverThePoolRefusesLeavesTheOthersGoingOn() {
        IndexMetadata md = takenProxyIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of()), calls, () -> {
            AtomicInteger asked = new AtomicInteger();
            InfinoWriter writer = new InfinoWriter(() -> task -> {
                if (asked.getAndIncrement() == 0) {
                    throw new OpenSearchRejectedExecutionException("full");
                }
                task.run();
            }, 100, Long.MAX_VALUE);
            ClusterState one = InfinoServices.clusterService().state();
            IndexMetadata second = IndexMetadata.builder(md)
                .index("second")
                .settings(Settings.builder().put(md.getSettings()).put(IndexMetadata.SETTING_INDEX_UUID, "second-uuid"))
                .build();
            ShardId shard = new ShardId(second.getIndex(), 0);
            ClusterServiceUtils.setState(InfinoServices.clusterService(), ClusterState.builder(one)
                .metadata(Metadata.builder(one.metadata()).put(second, false))
                .routingTable(
                    RoutingTable.builder(one.routingTable())
                        .add(IndexRoutingTable.builder(second.getIndex()).addShard(TestShardRouting.newShardRouting(shard, "node", true, ShardRoutingState.STARTED)))
                        .build()
                )
                .build());
            ClusterState both = InfinoServices.clusterService().state();
            ClusterState before = ClusterState.builder(both).routingTable(RoutingTable.builder().build()).build();
            writer.onClusterChanged(new ClusterChangedEvent("test", both, before), m -> m.getIndex().getName());
            assertEquals("both indices were tried", 2, asked.get());
            assertEquals("the other index was taken over: " + calls, 1, takeOvers(calls).size());
        });
    }

    /**
     * A bulk whose append runs while the cluster state names no active
     * primary writes nothing: this node may be one a new writer is about to
     * replace, and with no copy to write as it would commit without a token,
     * which the table takes even after that writer's takeover.
     */
    public void testABulkWithNoActivePrimaryWritesNothingHere() {
        IndexMetadata md = takenIndex();
        List<String> calls = new ArrayList<>();
        asTheWriter(md, takesEverything(Map.of()), calls, () -> {
            ClusterState state = InfinoServices.clusterService().state();
            ClusterServiceUtils.setState(
                InfinoServices.clusterService(),
                ClusterState.builder(state).incrementVersion().routingTable(RoutingTable.builder().build()).build()
            );
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            writer.submit("t", oneWrite(md, new IndexRequest("taken").id("g"), new InfinoWriter.Write("g", "{\"n\":1}", false, false), answered));
            BulkItemResponse item = answered.get().getItems()[0];
            assertTrue("a write was taken with no copy to write as", item.isFailed());
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, item.status());
            assertFalse("appended: " + calls, calls.contains("infino_append_prepared"));
        });
    }

    /**
     * Another node takes the table over partway through an append: the
     * document that landed is answered as written, so a client does not send
     * it again (an auto-id document would be stored twice), the other is
     * answered 503, and the node writes the table no more.
     */
    public void testAnAppendFencedPartwayAnswersWhatLandedAsWritten() {
        IndexMetadata md = takenIndex();
        List<String> calls = new ArrayList<>();
        String partway = "{\"ok\":1,\"failed\":[{\"b\":0,\"i\":1,\"reason\":\"fenced: taken over\",\"permanent\":false,\"status\":503,\"fenced\":true}],\"fenced\":true}";
        asTheWriter(md, takesEverything(Map.of("infino_append_prepared", partway)), calls, () -> {
            InfinoWriter writer = new InfinoWriter(() -> Runnable::run, 100, Long.MAX_VALUE);
            AtomicReference<BulkResponse> answered = new AtomicReference<>();
            writer.submit(
                "t",
                bulkOf(
                    md,
                    answered,
                    new InfinoWriter.Outcome(0, new IndexRequest("taken").id("landed"), new InfinoWriter.Write("landed", "{\"n\":1}", false, false), null),
                    new InfinoWriter.Outcome(1, new IndexRequest("taken").id("refused"), new InfinoWriter.Write("refused", "{\"n\":2}", false, false), null)
                )
            );
            BulkItemResponse[] items = answered.get().getItems();
            assertFalse("a stored document was answered as failed: " + items[0].getFailureMessage(), items[0].isFailed());
            assertTrue(items[1].isFailed());
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, items[1].status());
            AtomicReference<BulkResponse> next = new AtomicReference<>();
            writer.submit("t", oneWrite(md, new IndexRequest("taken").id("n"), new InfinoWriter.Write("n", "{\"n\":3}", false, false), next));
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, next.get().getItems()[0].status());
            assertEquals("the next bulk reached the table: " + calls, 1, calls.stream().filter("infino_append_prepared"::equals).count());
        });
    }
}

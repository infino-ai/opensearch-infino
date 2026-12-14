/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.Index;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The hosted service's read window as reads by id see it: which commits a
 * read waits for, for how long, and that the wait holds no thread.
 */
public class InfinoReadWindowTests extends OpenSearchTestCase {

    /** The read window these tests run under. */
    private static final long WINDOW = TimeUnit.SECONDS.toNanos(1);
    private static final long MS = TimeUnit.MILLISECONDS.toNanos(1);
    /**
     * How long the scheduled read in {@link #testAWaitHoldsNoGetThread} waits:
     * not a whole number of milliseconds, which the scheduler would round down.
     */
    private static final long DELAY = 300 * MS + MS / 2;
    /** How long a scheduling call may take and still have held no thread through the wait. */
    private static final long RETURNS_WITHIN = 100 * MS;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        InfinoNative.readWindow(TimeValue.timeValueNanos(WINDOW));
    }

    @Override
    public void tearDown() throws Exception {
        InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
        super.tearDown();
    }

    /**
     * A get waits only for a commit of the id it reads: another document of
     * the same table written moments before keeps no read waiting, however
     * busy the table is.
     */
    public void testAReadWaitsOnlyForACommitOfAnIdItReads() {
        String table = "window_ids";
        long now = System.nanoTime();
        try {
            InfinoReadWindow.committed(table, Set.of("b"), now - 100 * MS);
            assertTrue("a read of another id", InfinoReadWindow.untilVisible(table, List.of("a"), now, now) <= 0);
            assertEquals("a read of the id", WINDOW - 100 * MS, InfinoReadWindow.untilVisible(table, List.of("b"), now, now));
            assertEquals("an mget naming it", WINDOW - 100 * MS, InfinoReadWindow.untilVisible(table, List.of("a", "b"), now, now));
        } finally {
            InfinoReadWindow.dropped(table);
        }
    }

    /**
     * A document rewritten more often than once a window: a get waits once,
     * for the last commit made before it arrived, and never for one made
     * after (its write was acknowledged after the get arrived, so the get
     * need not see it). Run again after that wait, it reads at once, however
     * many commits came meanwhile.
     */
    public void testADocumentWrittenContinuouslyIsWaitedForOnce() {
        String table = "window_continuous";
        long start = System.nanoTime() - 3 * WINDOW;
        long arrival = start + WINDOW + 50 * MS; // just after the commit at start + 1000 ms
        long t = 0;
        try {
            for (; start + t - arrival <= 0; t += 100 * MS) {
                InfinoReadWindow.committed(table, Set.of("hot"), start + t);
            }
            long waited = InfinoReadWindow.untilVisible(table, List.of("hot"), arrival, arrival);
            assertEquals(WINDOW - 50 * MS, waited);
            long rerun = arrival + waited;
            for (; start + t - rerun <= 0; t += 100 * MS) {
                InfinoReadWindow.committed(table, Set.of("hot"), start + t); // the writes go on meanwhile
            }
            assertTrue("run again after its wait", InfinoReadWindow.untilVisible(table, List.of("hot"), arrival, rerun) <= 0);
            assertTrue("a get arriving later waits for the later commits", InfinoReadWindow.untilVisible(table, List.of("hot"), rerun, rerun) > 0);
        } finally {
            InfinoReadWindow.dropped(table);
        }
    }

    /** Once its window has passed, a commit keeps no read waiting and is dropped. */
    public void testACommitIsForgottenOnceItsWindowHasPassed() {
        InfinoReadWindow.Recent<String> recent = new InfinoReadWindow.Recent<>();
        long at = System.nanoTime();
        recent.add(at, "first", WINDOW);
        recent.add(at + 10 * MS, "second", WINDOW);
        assertEquals("newest first", "second", recent.newest(at + 20 * MS, WINDOW, (when, c) -> c));
        assertEquals("first", recent.newest(at + 20 * MS, WINDOW, (when, c) -> c.equals("first") ? c : null));
        assertEquals("second", recent.newest(at + WINDOW + 5 * MS, WINDOW, (when, c) -> c));
        assertNull(recent.newest(at + WINDOW + 5 * MS, WINDOW, (when, c) -> c.equals("first") ? c : null));
        assertNull(recent.newest(at + WINDOW + 10 * MS, WINDOW, (when, c) -> c));
    }

    /**
     * With the node's own storage every read sees every commit: nothing is
     * recorded, and neither a commit of this node nor one of another keeps a
     * read waiting.
     */
    public void testNothingWaitsOnTheNodesOwnStorage() {
        assertFalse(InfinoNative.hosted());
        assertFalse(InfinoReadWindow.active());
        String table = "window_own_storage";
        InfinoReadWindow.committed(table, Set.of("a"));
        long now = System.nanoTime();
        assertTrue(InfinoReadWindow.untilVisible(table, List.of("a"), now, now) <= 0);
        assertTrue(InfinoEngine.untilOthersVisible(new ShardId(new Index("i", "u"), 0), now, now) <= 0);
    }

    /**
     * A commit another node made is at most as old as this node's primary:
     * a read on a primary that has written the table alone for a whole
     * window waits for nothing, one just after it took over waits for the
     * rest of the window since, and a copy that does not write the table (a
     * replica, a relocation target, no copy at all) waits a whole window from
     * the read's arrival, as it cannot know when the writer last committed.
     */
    public void testACommitOfAnotherNodeIsWaitedForJustAfterATakeover() {
        long now = System.nanoTime();
        long arrival = now - 10 * MS;
        InfinoEngine.Copy primary = new InfinoEngine.Copy(true, "a", false, false);
        assertTrue("a primary for longer than the window", InfinoEngine.untilOthersVisible(primary, now - 2 * WINDOW, arrival, now, WINDOW) <= 0);
        assertEquals("a primary that took over 300 ms ago", WINDOW - 300 * MS, InfinoEngine.untilOthersVisible(primary, now - 300 * MS, arrival, now, WINDOW));
        for (InfinoEngine.Copy other : new InfinoEngine.Copy[] { null, new InfinoEngine.Copy(false, "a", false, false), new InfinoEngine.Copy(true, "b", true, false) }) {
            assertEquals(String.valueOf(other), WINDOW - 10 * MS, InfinoEngine.untilOthersVisible(other, now - 2 * WINDOW, arrival, now, WINDOW));
        }
    }

    /**
     * When this node's copy of a shard becomes its primary (a promotion, or
     * the end of a move here), the time it took over is recorded; a change
     * that leaves the copy as it was keeps the time.
     */
    public void testATakeoverIsTimedWhenTheCopyChanges() throws InterruptedException {
        ShardId shard = new ShardId(new Index("window_takeover", "u"), 0);
        ShardRouting replica = TestShardRouting.newShardRouting(shard, "n1", false, ShardRoutingState.STARTED);
        InfinoEngine.copyOf(shard, replica);
        long asReplica = InfinoEngine.copySince(shard);
        Thread.sleep(2);
        InfinoEngine.copyOf(shard, replica);
        assertEquals("the same copy", asReplica, (long) InfinoEngine.copySince(shard));
        long before = System.nanoTime();
        InfinoEngine.copyOf(shard, replica.moveActiveReplicaToPrimary());
        assertTrue("promoted", InfinoEngine.copySince(shard) - before >= 0);
    }

    /**
     * A read that must wait for a commit is run again on the {@code get}
     * pool once the wait is over; the caller returns at once, and no thread
     * of that pool sleeps meanwhile, so gets of other indices are not queued
     * behind it.
     */
    public void testAWaitHoldsNoGetThread() throws InterruptedException {
        ThreadPool pool = new TestThreadPool(getTestName(), InfinoPlugin.searchPool(Settings.EMPTY));
        try {
            InfinoServices.bind(null, pool);
            CountDownLatch ran = new CountDownLatch(1);
            AtomicReference<String> thread = new AtomicReference<>();
            AtomicLong ranAt = new AtomicLong();
            long start = System.nanoTime();
            InfinoServices.forkAfter(ThreadPool.Names.GET, DELAY, e -> fail(e.toString()), () -> {
                ranAt.set(System.nanoTime());
                thread.set(Thread.currentThread().getName());
                ran.countDown();
            });
            assertTrue("returned at once", System.nanoTime() - start < RETURNS_WITHIN);
            assertTrue(ran.await(10, TimeUnit.SECONDS));
            assertTrue("ran after the wait", ranAt.get() - start >= DELAY);
            assertTrue(thread.get(), thread.get().contains("[" + ThreadPool.Names.GET + "]"));
        } finally {
            InfinoServices.bind(null, null);
            terminate(pool);
        }
    }
}

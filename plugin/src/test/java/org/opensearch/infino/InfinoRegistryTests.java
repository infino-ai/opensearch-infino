/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.opensearch.Version;
import org.opensearch.action.admin.indices.create.CreateIndexRequest;
import org.opensearch.cluster.ClusterChangedEvent;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.IndexScopedSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.set.Sets;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class InfinoRegistryTests extends OpenSearchTestCase {

    /** The index settings a node with no plugin knows. */
    private static final IndexScopedSettings KNOWN = new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS);
    /** How long a stop waits for the registry write in these tests, short so a hung write does not slow them. */
    private static final TimeValue STOP_WAIT_IN_TESTS = TimeValue.timeValueMillis(500);
    /** How much longer than its wait a stop may take, for a slow test machine. */
    private static final long STOP_SLACK_MILLIS = 5_000;
    /** How long a hung write in these tests waits to be released before it ends on its own. */
    private static final long HUNG_WRITE_LIMIT_SECONDS = 30;
    /** Which of a drain's writes hangs, counting from one, in the test of a drain whose last group hangs. */
    private static final int HUNG_GROUP = 3;
    /** How long a test lets a removal it expects not to happen have its chance to run. */
    private static final long NO_REMOVAL_WAIT_MILLIS = 500;

    public void testSettingsTheClusterDoesNotKnowOrCannotTakeAreLeftOutAndNamed() {
        Settings given = Settings.builder()
            .put("index.number_of_shards", "1")
            .put("index.refresh_interval", "5s")
            // Another engine's lifecycle settings, which this cluster has no setting for.
            .put("index.lifecycle.name", "logs")
            .put("index.lifecycle.rollover_alias", "logs-write")
            // A setting this cluster knows, with a value it cannot take.
            .put("index.max_result_window", "many")
            .build();
        List<String> leftOut = new ArrayList<>();
        Settings kept = InfinoRegistry.knownSettings(given, KNOWN, leftOut);
        assertEquals("1", kept.get("index.number_of_shards"));
        assertEquals("5s", kept.get("index.refresh_interval"));
        assertNull(kept.get("index.lifecycle.name"));
        assertNull(kept.get("index.max_result_window"));
        assertTrue("nothing is archived into the request", kept.keySet().stream().noneMatch(key -> key.startsWith("archived.")));
        leftOut.sort(String::compareTo);
        assertEquals(List.of("index.lifecycle.name", "index.lifecycle.rollover_alias", "index.max_result_window"), leftOut);
    }

    public void testAKnownRowKeepsEverySettingAndNamesNone() {
        Map<String, Object> row = Map.of("settings", Map.of("index.number_of_shards", "1", "index.default_pipeline", "tag_logs"));
        List<String> leftOut = new ArrayList<>();
        CreateIndexRequest request = InfinoRegistry.requestOf("logs", row, KNOWN, leftOut);
        assertEquals("tag_logs", request.settings().get("index.default_pipeline"));
        assertEquals("1", request.settings().get("index.number_of_shards"));
        assertTrue(leftOut.isEmpty());
    }

    /**
     * A row recorded before shard mode was called shard mode names it by its
     * former name, {@code default}. The cluster takes that value as given, so
     * the index comes back in shard mode, marked rebuilt, rather than left
     * without a mode and created in whatever mode new indices get now.
     */
    public void testARowNamingShardModeByItsFormerNameComesBackInShardMode() {
        IndexScopedSettings known = new IndexScopedSettings(
            Settings.EMPTY,
            Sets.union(IndexScopedSettings.BUILT_IN_INDEX_SETTINGS, Set.of(InfinoPlugin.INFINO_ENABLED, InfinoPlugin.INFINO_MODE, InfinoPlugin.INFINO_REBUILT))
        );
        Map<String, Object> row = Map.of(
            "settings",
            Map.of("index.number_of_shards", "2", "index.infino.enabled", "true", "index.infino.mode", "default")
        );
        List<String> leftOut = new ArrayList<>();
        CreateIndexRequest request = InfinoRegistry.requestOf("logs", row, known, leftOut);
        assertTrue(leftOut.isEmpty());
        assertEquals("default", request.settings().get(InfinoPlugin.INFINO_MODE.getKey()));
        assertTrue(InfinoPlugin.inShardMode(request.settings()));
        assertTrue(InfinoPlugin.INFINO_REBUILT.get(request.settings()));
    }

    /**
     * A row that names no mode, which only a loader outside the plugin
     * writes, comes back in proxy mode, its layout of one table per index,
     * on any node, and is not marked rebuilt: proxy mode keeps no Lucene
     * skeleton to rebuild.
     */
    public void testARowNamingNoModeComesBackInProxyModeNotRebuilt() {
        IndexScopedSettings known = new IndexScopedSettings(
            Settings.EMPTY,
            Sets.union(IndexScopedSettings.BUILT_IN_INDEX_SETTINGS, Set.of(InfinoPlugin.INFINO_ENABLED, InfinoPlugin.INFINO_MODE, InfinoPlugin.INFINO_REBUILT))
        );
        Map<String, Object> row = Map.of("settings", Map.of("index.number_of_shards", "1", "index.infino.enabled", "true"));
        CreateIndexRequest request = InfinoRegistry.requestOf("logs", row, known, new ArrayList<>());
        assertEquals(InfinoPlugin.MODE_PROXY, request.settings().get(InfinoPlugin.INFINO_MODE.getKey()));
        assertTrue(InfinoPlugin.inProxyMode(request.settings()));
        assertFalse(InfinoPlugin.INFINO_REBUILT.get(request.settings()));
        // A row of an index Infino does not back gets no mode.
        Map<String, Object> stock = Map.of("settings", Map.of("index.number_of_shards", "1"));
        assertNull(InfinoRegistry.requestOf("stock", stock, known, new ArrayList<>()).settings().get(InfinoPlugin.INFINO_MODE.getKey()));
    }

    public void testOfTwoRowsUnderOneIdEveryReadTakesTheSameOne() {
        String older = "{\"name\":\"logs\",\"version\":3}";
        String newer = "{\"name\":\"logs\",\"version\":5}";
        String unversioned = "{\"name\":\"logs\"}";
        // The row recording the later metadata version, whichever the table returns first.
        assertEquals(newer, InfinoRegistry.later(older, newer));
        assertEquals(newer, InfinoRegistry.later(newer, older));
        // A row a loader wrote records no version: one the cluster recorded is later.
        assertEquals(older, InfinoRegistry.later(unversioned, older));
        // Two alike in version: still the same one either way round.
        String a = "{\"name\":\"logs\",\"table\":\"a\"}";
        String b = "{\"name\":\"logs\",\"table\":\"b\"}";
        assertEquals(InfinoRegistry.later(a, b), InfinoRegistry.later(b, a));
    }

    public void testAFailedRowIsTriedAgainSoonThenLessOftenUpToAMinute() {
        assertEquals(TimeValue.timeValueSeconds(1), InfinoRegistry.retryDelay(1));
        assertEquals(TimeValue.timeValueSeconds(2), InfinoRegistry.retryDelay(2));
        assertEquals(TimeValue.timeValueSeconds(4), InfinoRegistry.retryDelay(3));
        assertEquals(TimeValue.timeValueSeconds(32), InfinoRegistry.retryDelay(6));
        assertEquals(InfinoRegistry.MAX_RETRY_DELAY, InfinoRegistry.retryDelay(7));
        // However long it keeps failing, the wait stays at the most, never overflowing.
        assertEquals(InfinoRegistry.MAX_RETRY_DELAY, InfinoRegistry.retryDelay(1_000));
        assertEquals(InfinoRegistry.MAX_RETRY_DELAY, InfinoRegistry.retryDelay(Integer.MAX_VALUE));
    }

    public void testAFailedRowIsWrittenByItsScheduledRetryAsTheClusterHoldsItThen() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            bind(clusterService, threadPool, bridge);
            IndexMetadata first = index("retried", "retried-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), first));
            bridge.failing = true;
            InfinoRegistry.record(first);
            assertTrue(bridge.appended.isEmpty());
            // The service comes back, and the index moves on while its row waits.
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), index("retried", "retried-uuid", 2)));
            bridge.failing = false;
            assertBusy(() -> assertEquals(1, bridge.appended.size()), 10, TimeUnit.SECONDS);
            assertEquals(2L, ((Number) InfinoNative.object(bridge.appended.get(0)).get("version")).longValue());
        } finally {
            unbind(clusterService, threadPool);
        }
    }

    public void testAScheduledRetryOfADeletedIndexWritesNothing() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            bind(clusterService, threadPool, bridge);
            IndexMetadata deleted = index("deleted", "deleted-uuid", 1);
            IndexMetadata live = index("live", "live-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), deleted, live));
            bridge.failing = true;
            // The deleted index's row fails first, so it is due by the time the live one is.
            InfinoRegistry.record(deleted);
            InfinoRegistry.record(live);
            ClusterServiceUtils.setState(
                clusterService,
                ClusterState.builder(clusterService.state()).metadata(Metadata.builder(clusterService.state().metadata()).remove("deleted"))
            );
            bridge.failing = false;
            assertBusy(() -> assertEquals(1, bridge.appended.size()), 10, TimeUnit.SECONDS);
            // A read drains what is due, after any drain under way.
            InfinoRegistry.rows();
            assertEquals(1, bridge.appended.size());
            assertEquals("live", InfinoNative.object(bridge.appended.get(0)).get("name"));
        } finally {
            unbind(clusterService, threadPool);
        }
    }

    /**
     * An Infino-backed index the cluster deleted loses its row on the
     * manager, whether or not a shard of it ever started on a node (a shard
     * that never started has no store whose delete a node sees). One created
     * again under the name before the removal runs keeps its row, and an
     * index not backed by Infino has none to remove.
     */
    public void testTheManagerRemovesTheRowOfEveryDeletedIndex() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            bind(clusterService, threadPool, bridge);
            ClusterState before = withIndices(
                clusterService.state(),
                enabled("never_started", "never-uuid", 1),
                enabled("again", "again-old-uuid", 1),
                index("plain", "plain-uuid", 1)
            );
            Metadata.Builder remaining = Metadata.builder(before.metadata()).remove("never_started").remove("again").remove("plain");
            ClusterState after = ClusterState.builder(before).metadata(remaining).build();
            // "again" is created anew under its name before the removal runs.
            ClusterServiceUtils.setState(clusterService, withIndices(after, enabled("again", "again-new-uuid", 1)));
            InfinoRegistry.forgetDeleted(new ClusterChangedEvent("test", after, before), threadPool);
            assertBusy(() -> assertTrue(bridge.deletedIds.toString(), bridge.deletedIds.contains(List.of("never_started"))), 10, TimeUnit.SECONDS);
            Thread.sleep(NO_REMOVAL_WAIT_MILLIS);
            assertEquals(List.of(List.of("never_started")), bridge.deletedIds);
        } finally {
            unbind(clusterService, threadPool);
        }
    }

    /**
     * A delete of a deleted index's row that the service turns away (its
     * request rate) returns a code rather than throwing. It is logged and
     * tried again until the row is gone: a row left behind would bring the
     * index back at the next boot or change of manager.
     */
    public void testARemovalTheServiceTurnsAwayIsLoggedAndTriedAgain() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(InfinoRegistry.class))) {
            bind(clusterService, threadPool, bridge);
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "the turned-away removal",
                    InfinoRegistry.class.getName(),
                    Level.WARN,
                    "[infino] index turned_away could not be removed from the registry (1 tries); trying again in *"
                )
            );
            bridge.deleteRc = InfinoNative.DELETE_RATE_LIMITED;
            InfinoRegistry.forget("turned_away");
            appender.assertAllExpectationsMatched();
            bridge.deleteRc = 0;
            assertBusy(() -> assertEquals(2, bridge.deletedIds.size()), 10, TimeUnit.SECONDS);
            // Removed: no further try.
            Thread.sleep(NO_REMOVAL_WAIT_MILLIS);
            assertEquals(List.of(List.of("turned_away"), List.of("turned_away")), bridge.deletedIds);
        } finally {
            unbind(clusterService, threadPool);
        }
    }

    /** A retry of a failed removal leaves the row of an index created again under the name meanwhile. */
    public void testARetriedRemovalLeavesTheRowOfAnIndexCreatedAgainUnderTheName() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            bind(clusterService, threadPool, bridge);
            bridge.deleteRc = InfinoNative.DELETE_UNAVAILABLE;
            InfinoRegistry.forget("reborn");
            bridge.deleteRc = 0;
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), index("reborn", "reborn-new-uuid", 1)));
            Thread.sleep(InfinoRegistry.retryDelay(1).millis() + NO_REMOVAL_WAIT_MILLIS);
            assertEquals(List.of(List.of("reborn")), bridge.deletedIds);
        } finally {
            unbind(clusterService, threadPool);
        }
    }

    public void testANodeThatLosesTheElectionMidDrainWritesNoFurtherRow() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            // No pool for the registry: nothing retries on its own, the read below drains.
            bind(clusterService, null, bridge);
            // One row a write, so the drain writes twice and the election is lost between.
            InfinoRegistry.rowsPerWrite(1);
            IndexMetadata a = index("first_row", "first-uuid", 1);
            IndexMetadata b = index("second_row", "second-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), a, b));
            bridge.failing = true;
            InfinoRegistry.record(a);
            InfinoRegistry.record(b);
            bridge.failing = false;
            // Another node is elected as soon as this one writes a row.
            DiscoveryNode other = new DiscoveryNode("other", buildNewFakeTransportAddress(), Version.CURRENT);
            bridge.onAppend = () -> ClusterServiceUtils.setState(
                clusterService,
                ClusterState.builder(clusterService.state())
                    .nodes(DiscoveryNodes.builder(clusterService.state().nodes()).add(other).clusterManagerNodeId(other.getId()))
            );
            // Both rows wait out their first delay, then one read drains them together.
            Thread.sleep(InfinoRegistry.retryDelay(1).millis() + 100);
            InfinoRegistry.rows();
            assertEquals(1, bridge.appended.size());
            assertFalse(clusterService.state().nodes().isLocalNodeElectedClusterManager());
        } finally {
            InfinoRegistry.rowsPerWrite(InfinoRegistry.MAX_ROWS_PER_WRITE);
            unbind(clusterService, threadPool);
        }
    }

    public void testADrainWritesEveryDueRowInOneCountAndOneAppend() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            // No pool for the registry: nothing retries on its own, the read below drains.
            bind(clusterService, null, bridge);
            List<IndexMetadata> indices = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                indices.add(index("burst_" + i, "burst-uuid-" + i, 1));
            }
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), indices.toArray(new IndexMetadata[0])));
            bridge.failing = true;
            for (IndexMetadata md : indices) {
                InfinoRegistry.record(md);
            }
            assertTrue(bridge.appended.isEmpty());
            bridge.failing = false;
            int countsBefore = bridge.counts.get();
            // Every row waits out its first delay, then one read drains them together.
            Thread.sleep(InfinoRegistry.retryDelay(1).millis() + 100);
            InfinoRegistry.rows();
            assertEquals(5, bridge.appended.size());
            assertEquals("one commit carries every row", 1, bridge.appends.get());
            assertEquals("one count asks for every row", 1, bridge.counts.get() - countsBefore);
        } finally {
            for (int i = 0; i < 5; i++) {
                InfinoRegistry.forget("burst_" + i);
            }
            unbind(clusterService, threadPool);
        }
    }

    public void testMovesWithinTheDrainDelayAreWrittenByOneDrainInOneCommit() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            // No pool for the registry's retries: only the drains asked for below write.
            bind(clusterService, null, bridge);
            IndexMetadata a = index("moved_a", "moved-a-uuid", 1);
            IndexMetadata b = index("moved_b", "moved-b-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), a, b));
            bridge.failing = true;
            InfinoRegistry.record(a);
            InfinoRegistry.record(b);
            bridge.failing = false;
            // Two moves in a row: one drain, after the delay.
            InfinoRegistry.drainSoon(threadPool);
            InfinoRegistry.drainSoon(threadPool);
            assertTrue("a drain waits out its delay", bridge.appended.isEmpty());
            assertBusy(() -> assertEquals(2, bridge.appended.size()), 10, TimeUnit.SECONDS);
            assertEquals(1, bridge.appends.get());
        } finally {
            InfinoRegistry.forget("moved_a");
            InfinoRegistry.forget("moved_b");
            unbind(clusterService, threadPool);
        }
    }

    public void testAStopWritesWhatIsPendingEvenARowWaitingOutItsDelay() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            // No pool for the registry: no drain or retry runs on its own, as on a node stopping.
            bind(clusterService, null, bridge);
            IndexMetadata md = index("stopped", "stopped-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), md));
            bridge.failing = true;
            InfinoRegistry.record(md);
            bridge.failing = false;
            assertTrue(bridge.appended.isEmpty());
            // The row still waits out its first delay; the stop writes it anyway.
            InfinoRegistry.drainOnStop();
            assertEquals(1, bridge.appended.size());
            assertEquals("stopped", InfinoNative.object(bridge.appended.get(0)).get("name"));
            // Nothing is left: a second stop writes nothing.
            InfinoRegistry.drainOnStop();
            assertEquals(1, bridge.appends.get());
        } finally {
            InfinoRegistry.forget("stopped");
            unbind(clusterService, threadPool);
        }
    }

    /**
     * The delete of a deleted index's row is turned away (the node's memory
     * budget, say), and its retry is a delayed task the stop drops: the stop
     * tries the delete once more, so the row does not bring the index back
     * at the next boot.
     */
    public void testAStopRemovesTheRowOfADeletedIndexWhoseRemovalFailed() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            // No pool for the registry: no retry runs on its own, as on a node stopping.
            bind(clusterService, null, bridge);
            bridge.deleteRc = InfinoNative.DELETE_RATE_LIMITED;
            InfinoRegistry.forget("cut_short");
            bridge.deleteRc = 0;
            InfinoRegistry.drainOnStop();
            assertEquals(List.of(List.of("cut_short"), List.of("cut_short")), bridge.deletedIds);
            // Removed: a second stop deletes nothing.
            InfinoRegistry.drainOnStop();
            assertEquals(2, bridge.deletedIds.size());
        } finally {
            unbind(clusterService, threadPool);
        }
    }

    public void testAStopWaitsForADrainAlreadyWriting() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread drainer = null;
        Thread stopper = null;
        try {
            bind(clusterService, null, bridge);
            IndexMetadata md = index("in_flight", "in-flight-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), md));
            bridge.failing = true;
            InfinoRegistry.record(md);
            bridge.failing = false;
            // A drain takes the pending row and holds its write open: pending is empty meanwhile.
            bridge.onAppend = () -> {
                writing.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };
            drainer = new Thread(InfinoRegistry::drainOnStop);
            drainer.start();
            assertTrue(writing.await(10, TimeUnit.SECONDS));
            bridge.onAppend = () -> {};
            // The stop comes while that drain writes: it waits for it rather than finding nothing pending.
            AtomicBoolean stopped = new AtomicBoolean();
            stopper = new Thread(() -> {
                InfinoRegistry.drainOnStop();
                stopped.set(true);
            });
            stopper.start();
            Thread.sleep(200);
            assertFalse("the stop waits for the drain under way", stopped.get());
            release.countDown();
            stopper.join(10_000);
            assertTrue(stopped.get());
            assertEquals(1, bridge.appended.size());
        } finally {
            release.countDown();
            if (drainer != null) {
                drainer.join(10_000);
            }
            if (stopper != null) {
                stopper.join(10_000);
            }
            InfinoRegistry.forget("in_flight");
            unbind(clusterService, threadPool);
        }
    }

    public void testAStopWaitsABoundedTimeForADrainThatHangs() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread drainer = null;
        InfinoRegistry.stopWait(STOP_WAIT_IN_TESTS);
        try {
            // No pool while the rows are queued: no retry runs on its own.
            bind(clusterService, null, bridge);
            IndexMetadata held = index("held", "held-uuid", 1);
            IndexMetadata queued = index("queued", "queued-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), held, queued));
            bridge.failing = true;
            InfinoRegistry.record(held);
            bridge.failing = false;
            // A drain takes the held row and its write hangs, as on a service that does not answer.
            bridge.onAppend = () -> {
                writing.countDown();
                try {
                    release.await(HUNG_WRITE_LIMIT_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };
            drainer = new Thread(InfinoRegistry::drainOnStop);
            drainer.start();
            assertTrue(writing.await(10, TimeUnit.SECONDS));
            // Another row is queued meanwhile, and waits behind that drain.
            bridge.failing = true;
            InfinoRegistry.record(queued);
            bridge.failing = false;
            bridge.onAppend = () -> {};
            // The node stops with its pool still up, as OpenSearch stops a node before it closes the pools.
            InfinoServices.bind(clusterService, threadPool);
            long started = System.nanoTime();
            InfinoRegistry.drainOnStop();
            long tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertTrue("the stop returned after " + tookMillis + " ms", tookMillis < STOP_WAIT_IN_TESTS.millis() + STOP_SLACK_MILLIS);
            assertFalse("the queued row is not written yet", bridge.appended.stream().anyMatch(s -> "queued".equals(InfinoNative.object(s).get("name"))));
            // Once the write frees, the rows are written after all: the stop left them pending.
            release.countDown();
            assertBusy(() -> {
                assertTrue(bridge.appended.stream().anyMatch(s -> "held".equals(InfinoNative.object(s).get("name"))));
                assertTrue(bridge.appended.stream().anyMatch(s -> "queued".equals(InfinoNative.object(s).get("name"))));
            }, 10, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            if (drainer != null) {
                drainer.join(10_000);
            }
            InfinoRegistry.stopWait(InfinoRegistry.STOP_WAIT);
            InfinoRegistry.forget("held");
            InfinoRegistry.forget("queued");
            unbind(clusterService, threadPool);
        }
    }

    public void testAStopThatGivesUpNamesOnlyTheRowsNotWritten() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread drainer = null;
        InfinoRegistry.stopWait(STOP_WAIT_IN_TESTS);
        // One row per write: three rows are three groups.
        InfinoRegistry.rowsPerWrite(1);
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(InfinoRegistry.class))) {
            bind(clusterService, null, bridge);
            List<IndexMetadata> indices = List.of(
                index("group_a", "group-a-uuid", 1),
                index("group_b", "group-b-uuid", 1),
                index("group_c", "group-c-uuid", 1)
            );
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), indices.toArray(new IndexMetadata[0])));
            bridge.failing = true;
            for (IndexMetadata md : indices) {
                InfinoRegistry.record(md);
            }
            bridge.failing = false;
            // The first two groups commit; the third one's write hangs.
            bridge.onAppend = () -> {
                if (bridge.appends.get() < HUNG_GROUP) {
                    return;
                }
                writing.countDown();
                try {
                    release.await(HUNG_WRITE_LIMIT_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };
            drainer = new Thread(InfinoRegistry::drainOnStop);
            drainer.start();
            assertTrue(writing.await(10, TimeUnit.SECONDS));
            String hung = (String) InfinoNative.object(bridge.appended.get(HUNG_GROUP - 1)).get("name");
            appender.addExpectation(
                new MockLogAppender.SeenEventExpectation(
                    "only the hung group's row",
                    InfinoRegistry.class.getName(),
                    Level.WARN,
                    "*did not finish within*; 1 registry rows were not written: [" + hung + "]"
                )
            );
            InfinoServices.bind(clusterService, threadPool);
            InfinoRegistry.drainOnStop();
            appender.assertAllExpectationsMatched();
        } finally {
            release.countDown();
            if (drainer != null) {
                drainer.join(10_000);
            }
            InfinoRegistry.stopWait(InfinoRegistry.STOP_WAIT);
            InfinoRegistry.rowsPerWrite(InfinoRegistry.MAX_ROWS_PER_WRITE);
            InfinoRegistry.forget("group_a");
            InfinoRegistry.forget("group_b");
            InfinoRegistry.forget("group_c");
            unbind(clusterService, threadPool);
        }
    }

    public void testAStopOnANodeWithItsPoolWritesEveryPendingRowBeforeItReturns() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            bind(clusterService, null, bridge);
            IndexMetadata a = index("stop_a", "stop-a-uuid", 1);
            IndexMetadata b = index("stop_b", "stop-b-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), a, b));
            bridge.failing = true;
            InfinoRegistry.record(a);
            InfinoRegistry.record(b);
            bridge.failing = false;
            // The stop drains on the generic pool, and waits for it.
            InfinoServices.bind(clusterService, threadPool);
            InfinoRegistry.drainOnStop();
            assertEquals(2, bridge.appended.size());
            assertEquals(1, bridge.appends.get());
        } finally {
            InfinoRegistry.forget("stop_a");
            InfinoRegistry.forget("stop_b");
            unbind(clusterService, threadPool);
        }
    }

    public void testAMoveWhileADrainRunsIsWrittenByADrainOfItsOwn() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        InfinoRegistry.drainDelay(TimeValue.timeValueMillis(10));
        try {
            bind(clusterService, threadPool, bridge);
            IndexMetadata first = enabled("during_a", "during-a-uuid", 1);
            IndexMetadata later = enabled("during_b", "during-b-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), first));
            // While the first drain writes, the metadata moves again, as a state applied then would.
            AtomicBoolean moved = new AtomicBoolean();
            bridge.onAppend = () -> {
                if (moved.compareAndSet(false, true)) {
                    ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), later));
                    InfinoRegistry.queueMoved(clusterService.state().metadata(), threadPool);
                }
            };
            InfinoRegistry.queueMoved(clusterService.state().metadata(), threadPool);
            assertBusy(() -> {
                assertEquals(2, bridge.appends.get());
                assertTrue(
                    bridge.appended.stream().anyMatch(source -> "during_b".equals(InfinoNative.object(source).get("name")))
                );
            }, 10, TimeUnit.SECONDS);
        } finally {
            InfinoRegistry.drainDelay(InfinoRegistry.DRAIN_DELAY);
            InfinoRegistry.forget("during_a");
            InfinoRegistry.forget("during_b");
            unbind(clusterService, threadPool);
        }
    }

    public void testADrainThatCouldNotBeScheduledLeavesTheNextFreeToBe() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ThreadPool stopped = new TestThreadPool(getTestName() + "_stopped");
        terminate(stopped);
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        InfinoRegistry.drainDelay(TimeValue.timeValueMillis(10));
        try {
            bind(clusterService, null, bridge);
            IndexMetadata md = index("unscheduled", "unscheduled-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), md));
            bridge.failing = true;
            InfinoRegistry.record(md);
            bridge.failing = false;
            // A pool that has shut down refuses the drain; that is not thrown at the caller.
            InfinoRegistry.drainSoon(stopped);
            // Once the row's delay has passed, the next move's drain runs.
            Thread.sleep(InfinoRegistry.retryDelay(1).millis() + 100);
            InfinoRegistry.drainSoon(threadPool);
            assertBusy(() -> assertEquals(1, bridge.appended.size()), 10, TimeUnit.SECONDS);
        } finally {
            InfinoRegistry.drainDelay(InfinoRegistry.DRAIN_DELAY);
            InfinoRegistry.forget("unscheduled");
            unbind(clusterService, threadPool);
        }
    }

    public void testAWriteReplacesTheRowsHeldOnceAndDeletesThoseHeldTwiceFirst() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            bind(clusterService, null, bridge);
            bridge.held.put("once", 1L);
            bridge.held.put("twice", 2L);
            Map<String, String> rows = new java.util.LinkedHashMap<>();
            rows.put("once", "{\"name\":\"once\"}");
            rows.put("twice", "{\"name\":\"twice\"}");
            rows.put("new", "{\"name\":\"new\"}");
            assertTrue(InfinoRegistry.write(rows).isEmpty());
            assertEquals(List.of(List.of("twice")), bridge.deletedIds);
            // The row held twice is gone, so its new row is appended rather than replacing.
            assertEquals(List.of(List.of("once")), bridge.replacedIds);
            assertEquals(1, bridge.appends.get());
            assertEquals(3, bridge.appended.size());
        } finally {
            unbind(clusterService, threadPool);
        }
    }

    public void testARowTheTableRefusesIsTriedAgainWhileTheRestAreRecorded() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            bind(clusterService, null, bridge);
            IndexMetadata taken = index("taken", "taken-uuid", 1);
            IndexMetadata refused = index("refused", "refused-uuid", 1);
            ClusterServiceUtils.setState(clusterService, withIndices(clusterService.state(), taken, refused));
            bridge.failing = true;
            InfinoRegistry.record(taken);
            InfinoRegistry.record(refused);
            bridge.failing = false;
            bridge.refused.add("refused");
            Thread.sleep(InfinoRegistry.retryDelay(1).millis() + 100);
            InfinoRegistry.rows();
            assertEquals(1, bridge.appends.get());
            assertEquals(List.of("taken"), bridge.appended.stream().map(row -> InfinoNative.object(row).get("name")).toList());
            // The refused row waits out its next delay, alone: the taken one is recorded.
            bridge.refused.clear();
            InfinoRegistry.rows();
            assertEquals(1, bridge.appends.get());
            Thread.sleep(InfinoRegistry.retryDelay(2).millis() + 100);
            InfinoRegistry.rows();
            assertEquals(2, bridge.appends.get());
            assertEquals(List.of("taken", "refused"), bridge.appended.stream().map(row -> InfinoNative.object(row).get("name")).toList());
        } finally {
            InfinoRegistry.forget("taken");
            InfinoRegistry.forget("refused");
            unbind(clusterService, threadPool);
        }
    }

    public void testARegistryTableWhoseDeclarationFailedIsDeclaredAgainByTheNextWrite() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        try {
            // No pool for the registry: nothing retries on its own, the calls below write.
            bind(clusterService, null, bridge);
            IndexMetadata md = index("declared_late", "declared-late-uuid", 1);
            bridge.declareFailing = true;
            InfinoRegistry.record(md);
            assertTrue(bridge.appended.isEmpty());
            // The service takes the declaration now; the next write makes it again before writing.
            bridge.declareFailing = false;
            InfinoRegistry.record(md);
            assertEquals(1, bridge.appended.size());
            assertEquals(2, bridge.declarations.get());
            assertEquals(InfinoRegistry.TABLE_MAPPING, bridge.declaredFrom);
        } finally {
            InfinoRegistry.forget("declared_late");
            unbind(clusterService, threadPool);
        }
    }

    public void testForgettingAnIndexDoesNotWaitOutTheReadWindowButTheNextWriteDoes() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        TimeValue window = TimeValue.timeValueSeconds(1);
        InfinoNative.readWindow(window);
        try {
            bind(clusterService, null, bridge);
            // The registry table, written on the hosted service a moment ago.
            long start = System.nanoTime();
            InfinoNative.wrote(InfinoRegistry.TABLE, start);
            // A delete reads nothing back; it runs on the cluster applier thread.
            InfinoRegistry.forget("gone");
            assertTrue(System.nanoTime() - start < window.nanos());
            // A write reads the table back first (its rows under the id), so it waits.
            InfinoRegistry.record(index("kept", "kept-uuid", 1));
            assertEquals(1, bridge.appended.size());
            assertTrue(System.nanoTime() - start >= window.nanos());
        } finally {
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
            InfinoRegistry.forget("kept");
            unbind(clusterService, threadPool);
        }
    }

    public void testReadersThatComeWhileTheFirstWaitsOutTheReadWindowWaitToo() throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        StubBridge bridge = new StubBridge();
        TimeValue window = TimeValue.timeValueMillis(800);
        InfinoNative.readWindow(window);
        try {
            bind(clusterService, null, bridge);
            long start = System.nanoTime();
            InfinoNative.wrote(InfinoRegistry.TABLE, start);
            List<Long> returned = new CopyOnWriteArrayList<>();
            List<Thread> readers = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                Thread reader = new Thread(() -> {
                    InfinoRegistry.rawRows();
                    returned.add(System.nanoTime());
                });
                reader.start();
                readers.add(reader);
            }
            for (Thread reader : readers) {
                reader.join();
            }
            assertEquals(2, returned.size());
            for (long at : returned) {
                assertTrue("a reader returned before the read window passed", at - start >= window.nanos());
            }
            // Once settled, a read no longer waits.
            InfinoNative.wrote(InfinoRegistry.TABLE, System.nanoTime());
            long again = System.nanoTime();
            InfinoRegistry.rawRows();
            assertTrue(System.nanoTime() - again < window.nanos());
        } finally {
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
            InfinoNative.awaitVisible(InfinoRegistry.TABLE);
            unbind(clusterService, threadPool);
        }
    }

    /** Stand {@code bridge} in for the library, on a node that has not declared the registry table yet. */
    private static void bind(ClusterService clusterService, ThreadPool threadPool, StubBridge bridge) {
        InfinoServices.bind(clusterService, threadPool);
        InfinoNative.useLib(bridge.lib());
        InfinoRegistry.undeclare();
    }

    private static void unbind(ClusterService clusterService, ThreadPool threadPool) {
        InfinoServices.bind(null, null);
        InfinoNative.useLib(null);
        clusterService.close();
        terminate(threadPool);
    }

    private static IndexMetadata index(String name, String uuid, long version) {
        return IndexMetadata.builder(name)
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, uuid))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .version(version)
            .build();
    }

    /** {@link #index}, Infino-backed: one the registry records as the cluster moves. */
    private static IndexMetadata enabled(String name, String uuid, long version) {
        return IndexMetadata.builder(name)
            .settings(settings(Version.CURRENT).put(IndexMetadata.SETTING_INDEX_UUID, uuid).put(InfinoPlugin.INFINO_ENABLED.getKey(), true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .version(version)
            .build();
    }

    private static ClusterState withIndices(ClusterState state, IndexMetadata... indices) {
        Metadata.Builder metadata = Metadata.builder(state.metadata());
        for (IndexMetadata md : indices) {
            metadata.put(md, false);
        }
        return ClusterState.builder(state).metadata(metadata).build();
    }

    /**
     * A bridge that answers the registry's calls, failing each write while
     * {@link #failing}, and keeps the source of every row it appends. Its
     * table is read only once a declaration of it has succeeded; each
     * declaration fails while {@link #declareFailing}. Each delete returns
     * {@link #deleteRc}. It counts as held the
     * rows {@link #held} names, and refuses a row whose id {@link #refused} names.
     */
    private static final class StubBridge implements InvocationHandler {
        volatile boolean failing;
        volatile boolean declareFailing;
        /** What each delete returns: 0 for done, else the bridge's code for why not. */
        volatile int deleteRc;
        final AtomicInteger declarations = new AtomicInteger();
        private volatile boolean declared;
        /** The mapping the last declaration gave. */
        volatile Object declaredFrom;
        volatile Runnable onAppend = () -> {};
        /** The source of every row appended, in order. */
        final List<String> appended = new CopyOnWriteArrayList<>();
        /** How many appends were made: one per commit. */
        final AtomicInteger appends = new AtomicInteger();
        /** How many counts of held rows were asked for. */
        final AtomicInteger counts = new AtomicInteger();
        /** The ids each append named as replaced. */
        final List<List<String>> replacedIds = new CopyOnWriteArrayList<>();
        /** The ids each delete named. */
        final List<List<String>> deletedIds = new CopyOnWriteArrayList<>();
        final Map<String, Long> held = new ConcurrentHashMap<>();
        final Set<String> refused = ConcurrentHashMap.newKeySet();
        private volatile List<String> preparedIds = List.of();
        private volatile List<String> preparedSources = List.of();

        InfinoLib lib() {
            return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, this);
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            switch (method.getName()) {
                case "infino_open_with":
                    return new Memory(1);
                case "infino_ensure_table":
                    declarations.incrementAndGet();
                    declaredFrom = args[2];
                    if (declareFailing) {
                        return string("{\"error\":\"the service is down\"}");
                    }
                    declared = true;
                    return string("{}");
                case "infino_sql": {
                    // The registry counts the rows it holds under the ids before every write.
                    if (declared == false) {
                        return string("{\"error\":\"table os_index not found\"}");
                    }
                    if (failing) {
                        return string("{\"error\":\"the service is down\"}");
                    }
                    String sql = (String) args[1];
                    if (sql.contains("count(*)") == false) {
                        return string("[]");
                    }
                    counts.incrementAndGet();
                    StringBuilder rows = new StringBuilder("[");
                    for (Map.Entry<String, Long> row : held.entrySet()) {
                        if (sql.contains("'" + row.getKey() + "'")) {
                            rows.append(rows.length() > 1 ? "," : "")
                                .append("{\"osid\":\"")
                                .append(row.getKey())
                                .append("\",\"held\":")
                                .append(row.getValue())
                                .append('}');
                        }
                    }
                    return string(rows.append(']').toString());
                }
                case "infino_prepare_batch": {
                    byte[] buf = (byte[]) args[2];
                    int[] idEnds = (int[]) args[4];
                    int[] srcEnds = (int[]) args[5];
                    int n = (int) args[7];
                    List<String> ids = new ArrayList<>();
                    List<String> sources = new ArrayList<>();
                    for (int i = 0; i < n; i++) {
                        int start = i == 0 ? 0 : srcEnds[i - 1];
                        ids.add(new String(buf, start, idEnds[i] - start, StandardCharsets.UTF_8));
                        sources.add(new String(buf, idEnds[i], srcEnds[i] - idEnds[i], StandardCharsets.UTF_8));
                    }
                    preparedIds = ids;
                    preparedSources = sources;
                    return new Memory(1);
                }
                case "infino_append_prepared": {
                    appends.incrementAndGet();
                    String[] replaced = (String[]) args[4];
                    replacedIds.add(replaced == null ? List.of() : List.of(replaced).subList(0, (int) args[5]));
                    StringBuilder failed = new StringBuilder();
                    for (int i = 0; i < preparedIds.size(); i++) {
                        if (refused.contains(preparedIds.get(i))) {
                            failed.append(failed.length() > 0 ? "," : "")
                                .append("{\"b\":0,\"i\":")
                                .append(i)
                                .append(",\"reason\":\"refused\"}");
                        } else {
                            appended.add(preparedSources.get(i));
                        }
                    }
                    onAppend.run();
                    return string("{\"ok\":" + (preparedIds.size() - refused.size()) + ",\"failed\":[" + failed + "]}");
                }
                case "infino_delete_osids":
                    deletedIds.add(List.of((String[]) args[2]).subList(0, (int) args[3]));
                    return deleteRc;
                default:
                    return null; // the frees
            }
        }

        private static Pointer string(String s) {
            byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
            Memory m = new Memory(bytes.length + 1);
            m.write(0, bytes, 0, bytes.length);
            m.setByte(bytes.length, (byte) 0);
            return m;
        }
    }

    public void testAWriteIsVisibleOnceTheReadWindowHasPassed() {
        long window = TimeValue.timeValueSeconds(1).nanos();
        long written = 5_000_000_000L;
        assertEquals(window, InfinoNative.untilVisible(written, window, written));
        assertEquals(window / 4, InfinoNative.untilVisible(written, window, written + window * 3 / 4));
        assertTrue(InfinoNative.untilVisible(written, window, written + window) <= 0);
        assertTrue(InfinoNative.untilVisible(written, 0, written) <= 0);
    }

    public void testARefreshOverATableThisNodeNeverWroteDoesNotWait() {
        long start = System.nanoTime();
        InfinoNative.awaitVisible("never_written");
        assertTrue(System.nanoTime() - start < TimeValue.timeValueMillis(500).nanos());
    }

    public void testARefreshAfterAHostedWriteWaitsOutTheReadWindow() {
        TimeValue window = TimeValue.timeValueMillis(300);
        InfinoNative.readWindow(window);
        try {
            long start = System.nanoTime();
            InfinoNative.wrote("written_here", start);
            InfinoNative.awaitVisible("written_here");
            assertTrue(System.nanoTime() - start >= window.nanos());
            // Once seen, the write no longer holds a refresh back.
            long again = System.nanoTime();
            InfinoNative.awaitVisible("written_here");
            assertTrue(System.nanoTime() - again < window.nanos());
        } finally {
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
        }
    }

    public void testAnInterruptedRefreshStillWaitsOutTheReadWindowAndKeepsTheInterrupt() throws Exception {
        TimeValue window = TimeValue.timeValueMillis(600);
        InfinoNative.readWindow(window);
        try {
            long start = System.nanoTime();
            InfinoNative.wrote("written_interrupted", start);
            AtomicLong returned = new AtomicLong();
            AtomicBoolean keptInterrupt = new AtomicBoolean();
            Thread waiter = new Thread(() -> {
                InfinoNative.awaitVisible("written_interrupted");
                returned.set(System.nanoTime());
                keptInterrupt.set(Thread.currentThread().isInterrupted());
            });
            waiter.start();
            Thread.sleep(100);
            waiter.interrupt();
            waiter.join();
            assertTrue("the wait ended before the read window passed", returned.get() - start >= window.nanos());
            assertTrue(keptInterrupt.get());
        } finally {
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
        }
    }

    public void testAnOlderWriteNotedLastDoesNotCutTheWaitForANewerOne() {
        TimeValue window = TimeValue.timeValueMillis(300);
        InfinoNative.readWindow(window);
        try {
            long start = System.nanoTime();
            InfinoNative.wrote("written_twice", start);
            // A write that completed a window earlier, noted after the newer one.
            InfinoNative.wrote("written_twice", start - window.nanos());
            InfinoNative.awaitVisible("written_twice");
            assertTrue(System.nanoTime() - start >= window.nanos());
        } finally {
            InfinoNative.readWindow(InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
        }
    }

    public void testTheReadWindowDefaultsToASecond() {
        assertEquals(TimeValue.timeValueSeconds(1), InfinoPlugin.PLATFORM_READ_WINDOW.get(Settings.EMPTY));
    }

    public void testARowFromAnotherEngineIsCreatedWithoutWhatTheClusterDoesNotKnow() {
        Map<String, Object> row = Map.of("settings", Map.of("index.number_of_shards", "1", "index.lifecycle.name", "logs"));
        List<String> leftOut = new ArrayList<>();
        CreateIndexRequest request = InfinoRegistry.requestOf("logs", row, KNOWN, leftOut);
        assertNull(request.settings().get("index.lifecycle.name"));
        assertEquals(List.of("index.lifecycle.name"), leftOut);
    }
}

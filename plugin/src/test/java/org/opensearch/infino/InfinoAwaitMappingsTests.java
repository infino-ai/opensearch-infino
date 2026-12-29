/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.Version;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.core.action.ActionListener;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** How a proxy-mode write waits for this node to apply the mapping its new fields were sent as. */
public class InfinoAwaitMappingsTests extends OpenSearchTestCase {
    /** Long enough that a wait ended by its deadline fails the test's own shorter wait. */
    private static final long DEADLINE_SECONDS = 30;
    /** How long a wait that should end at once may take. */
    private static final long PROMPT_SECONDS = 5;

    private ThreadPool pool;
    private ClusterService clusters;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        pool = new TestThreadPool(getTestName());
        clusters = ClusterServiceUtils.createClusterService(pool);
        InfinoServices.bind(clusters, pool);
    }

    @Override
    public void tearDown() throws Exception {
        InfinoServices.bind(null, null);
        clusters.close();
        terminate(pool);
        super.tearDown();
    }

    /** {@code state} with index {@code logs} at mapping version {@code version}. */
    private static ClusterState withMapping(ClusterState state, long version) {
        IndexMetadata.Builder logs = IndexMetadata.builder("logs")
            .settings(settings(Version.CURRENT))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .mappingVersion(version);
        return ClusterState.builder(state).metadata(Metadata.builder(state.metadata()).put(logs)).incrementVersion().build();
    }

    /** Wait from {@code seen} for mapping version 2 of {@code logs}; counts {@code ran} down when the write goes on. */
    private void await(ClusterState seen, CountDownLatch ran, AtomicBoolean timedOut) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
        InfinoDynamicMapping.awaitMappings(
            seen,
            new HashMap<>(Map.of("logs", 2L)),
            deadline,
            clusters,
            Map.of(),
            ActionListener.wrap(current -> {
                timedOut.set(true);
                ran.countDown();
            }, e -> fail(e.toString())),
            ran::countDown
        );
    }

    public void testAMappingAppliedBetweenTheCheckAndTheWaitEndsItAtOnce() throws Exception {
        ClusterState before = withMapping(clusters.state(), 1);
        ClusterServiceUtils.setState(clusters, before);
        // The node applies the new mapping after the write checked, and before it starts waiting.
        ClusterServiceUtils.setState(clusters, withMapping(before, 2));
        CountDownLatch ran = new CountDownLatch(1);
        AtomicBoolean timedOut = new AtomicBoolean();
        await(before, ran, timedOut);
        assertTrue("the write waited past a mapping this node had already applied", ran.await(PROMPT_SECONDS, TimeUnit.SECONDS));
        assertFalse("the write went on by its deadline, not by the mapping", timedOut.get());
    }

    public void testAMappingAppliedDuringTheWaitEndsIt() throws Exception {
        ClusterState before = withMapping(clusters.state(), 1);
        ClusterServiceUtils.setState(clusters, before);
        CountDownLatch ran = new CountDownLatch(1);
        AtomicBoolean timedOut = new AtomicBoolean();
        await(before, ran, timedOut);
        assertEquals("the write went on before its mapping was applied", 1, ran.getCount());
        ClusterServiceUtils.setState(clusters, withMapping(before, 2));
        assertTrue("the write kept waiting once the mapping was applied", ran.await(PROMPT_SECONDS, TimeUnit.SECONDS));
        assertFalse("the write went on by its deadline, not by the mapping", timedOut.get());
    }
}

/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;

import org.opensearch.Version;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.NodeNotConnectedException;
import org.opensearch.transport.ReceiveTimeoutTransportException;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class InfinoViewRefreshTests extends OpenSearchTestCase {

    /** How long a test waits for a refresh's local part, which may run on another thread. */
    private static final long WAIT_SECONDS = 10;

    /** A request names its tables, in order, on the wire. */
    public void testARequestCarriesItsTables() throws IOException {
        InfinoViewRefresh.Request request = new InfinoViewRefresh.Request(List.of("os_a", "os_b"));
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            request.writeTo(out);
            InfinoViewRefresh.Request read = new InfinoViewRefresh.Request(out.bytes().streamInput());
            assertEquals(List.of("os_a", "os_b"), read.tables);
        }
    }

    /**
     * A node moves its view of the tables it has used, and drops what its
     * request cache kept for them; a table it has never used is left alone,
     * as its first read opens it at the latest commit anyway. Tables on one
     * connection are moved in one call to the bridge.
     */
    public void testANodeMovesItsViewOfTheTablesItHasUsedAlone() throws Exception {
        List<String> moved = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger calls = new AtomicInteger();
        InfinoNative.useLib((InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> switch (method.getName()) {
            case "infino_open_with" -> new Memory(1);
            case "infino_refresh_views" -> {
                calls.incrementAndGet();
                moved.addAll(List.of((String[]) args[1]));
                yield 0;
            }
            default -> null; // the budgets and the frees
        }));
        try {
            String used = "os_view_used_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
            String alsoUsed = "os_view_also_used_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
            String unused = "os_view_unused_" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT);
            InfinoPlugin.tables().noteUsed(used);
            InfinoPlugin.tables().noteUsed(alsoUsed);
            long before = InfinoRequestCache.generation(used);
            CountDownLatch done = new CountDownLatch(1);
            InfinoViewRefresh.on(List.of(), List.of(used, unused, alsoUsed), true, done::countDown);
            assertTrue("the refresh goes on once this node has moved its views", done.await(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(Set.of(used, alsoUsed), Set.copyOf(moved));
            assertEquals("the tables share a connection, so one call moves them all", 1, calls.get());
            assertNotEquals("the responses kept for the table are not served again", before, InfinoRequestCache.generation(used));
        } finally {
            InfinoNative.useLib(null);
        }
    }

    /**
     * A node whose answer timed out is left out until its skip has passed,
     * then asked again; the other nodes are asked throughout.
     */
    public void testANodeWhoseAnswerTimedOutIsLeftOutUntilItsSkipPasses() {
        DiscoveryNode slow = new DiscoveryNode("slow", buildNewFakeTransportAddress(), Version.CURRENT);
        DiscoveryNode quick = new DiscoveryNode("quick", buildNewFakeTransportAddress(), Version.CURRENT);
        long now = System.nanoTime();
        InfinoViewRefresh.timedOut(slow, now);
        assertEquals(List.of(quick), InfinoViewRefresh.answering(List.of(slow, quick), now));
        long skip = InfinoViewRefresh.SKIP_AFTER_TIMEOUT.nanos();
        assertEquals(List.of(quick), InfinoViewRefresh.answering(List.of(slow, quick), now + skip - 1));
        assertEquals(List.of(slow, quick), InfinoViewRefresh.answering(List.of(slow, quick), now + skip));
        assertEquals("asked again once its skip has passed", List.of(slow, quick), InfinoViewRefresh.answering(List.of(slow, quick), now));
    }

    /**
     * A node that hangs holds back one refresh, not the next: a timed-out
     * answer goes on with the refresh and leaves the node out of the next
     * ones; a node that answers, or fails another way, stays in.
     */
    public void testATimedOutAnswerLeavesTheNodeOutOfTheNextRefreshes() {
        DiscoveryNode hung = new DiscoveryNode("hung", buildNewFakeTransportAddress(), Version.CURRENT);
        DiscoveryNode gone = new DiscoveryNode("gone", buildNewFakeTransportAddress(), Version.CURRENT);
        DiscoveryNode quick = new DiscoveryNode("quick", buildNewFakeTransportAddress(), Version.CURRENT);
        AtomicInteger done = new AtomicInteger();
        List<String> tables = List.of("os_hung");

        long sent = System.nanoTime();
        InfinoViewRefresh.answer(hung, tables, done::incrementAndGet, sent)
            .handleException(new ReceiveTimeoutTransportException(hung, InfinoViewRefresh.ACTION, "timed out"));
        InfinoViewRefresh.answer(gone, tables, done::incrementAndGet, sent).handleException(new NodeNotConnectedException(gone, "left"));
        InfinoViewRefresh.answer(quick, tables, done::incrementAndGet, sent).handleResponse(TransportResponse.Empty.INSTANCE);

        assertEquals("each answer goes on with the refresh", 3, done.get());
        assertEquals(List.of(gone, quick), InfinoViewRefresh.answering(List.of(hung, gone, quick), System.nanoTime()));
    }

    /**
     * A node that answers, but later than {@link InfinoViewRefresh#SLOW_ANSWER},
     * is left out of the next refreshes as a timed-out one is, so a node that
     * crawls holds back one round, not each one; a prompt answer keeps it in.
     */
    public void testASlowAnswerLeavesTheNodeOutOfTheNextRefreshes() {
        DiscoveryNode slow = new DiscoveryNode("slow", buildNewFakeTransportAddress(), Version.CURRENT);
        DiscoveryNode prompt = new DiscoveryNode("prompt", buildNewFakeTransportAddress(), Version.CURRENT);
        AtomicInteger done = new AtomicInteger();
        long now = System.nanoTime();
        InfinoViewRefresh.answer(slow, List.of("os_slow"), done::incrementAndGet, now - InfinoViewRefresh.SLOW_ANSWER.nanos() - 1)
            .handleResponse(TransportResponse.Empty.INSTANCE);
        InfinoViewRefresh.answer(prompt, List.of("os_slow"), done::incrementAndGet, now).handleResponse(TransportResponse.Empty.INSTANCE);
        assertEquals(2, done.get());
        assertEquals(List.of(prompt), InfinoViewRefresh.answering(List.of(slow, prompt), System.nanoTime()));
    }

    /** With no node to ask and this one left out, the refresh goes on at once. */
    public void testWithNoNodeToAskTheRefreshGoesOnAtOnce() {
        AtomicBoolean ran = new AtomicBoolean();
        InfinoViewRefresh.on(List.of(), List.of("os_nobody"), false, () -> ran.set(true));
        assertTrue(ran.get());
    }
}

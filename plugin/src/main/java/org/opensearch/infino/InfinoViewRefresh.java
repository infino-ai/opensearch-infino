/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.ReceiveTimeoutTransportException;
import org.opensearch.transport.TransportException;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportRequestOptions;
import org.opensearch.transport.TransportResponseHandler;
import org.opensearch.transport.TransportService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Moves every node's view of a table to the table's latest commit when a
 * refresh asks for it, so a search after {@code refresh=true},
 * {@code refresh=wait_for} or {@code _refresh} finds the writes it covered on
 * whichever node answers it.
 *
 * <p>Each node reads a table through its own connection, under the engine's
 * read staleness bound: a node reads the table's pointer again at most once
 * per window (one second by default), so for up to that long after another
 * node commits, a search here can answer from the commit before. The node
 * that commits moves with its own commits. A refresh therefore asks every
 * other node that can answer searches of the table to read the pointer again
 * at once ({@link #ACTION}), and waits for their answers before it is
 * acknowledged: in proxy mode every node, as any node answers a search; in
 * default mode the nodes holding the shard's other copies, after the primary
 * commits the writes the refresh covers. Searches stay as they are; a refresh
 * pays one pointer read per node.
 *
 * <p>A node moves only the tables it has used ({@link InfinoTables#used}): a
 * table it has never read is opened at the latest commit by its first read
 * anyway, and opening one for a refresh would keep its manifest in memory on
 * a node that may never search it. A node also drops the responses its
 * request cache kept for the table, which may be from before the refresh.
 *
 * <p>A node that does not answer within {@link #TIMEOUT}, or has left, does
 * not hold the refresh back past it: the refresh is acknowledged, and that
 * node's searches may miss its writes for up to the staleness window, as
 * before this. A warning names the node the first time. A node whose answer
 * timed out, or came later than {@link #SLOW_ANSWER}, is not asked again for
 * {@link #SKIP_AFTER_TIMEOUT}: a refresh asked for ({@code refresh=true},
 * {@code _refresh}) waits for the answers on its own thread, so a node that
 * hangs or crawls while the cluster still lists it would otherwise hold every
 * such refresh of every table it holds a copy of. A scheduled refresh holds
 * no thread for them: its {@code wait_for} requests are released from the
 * answers ({@link RefreshRelease#releaseLater}).
 */
final class InfinoViewRefresh {

    private static final Logger log = InfinoLog.getLogger(InfinoViewRefresh.class);

    /** The transport action a node is asked to move its view of tables with. */
    static final String ACTION = "internal:infino/table/refresh_view";
    /**
     * How long a refresh waits for a node's answer: long enough for a node
     * under load to read a pointer from object storage, short enough that a
     * node that has hung does not hold every refresh for long.
     */
    static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(10);
    /** What the blocking wait adds to {@link #TIMEOUT}, for the answers' own timeouts to fire first. */
    private static final long AWAIT_SLACK_MILLIS = 1000;
    /**
     * How long a node whose answer timed out, or was slow, is not asked:
     * about as long as the cluster takes to remove a node that stopped
     * answering, so a node that hangs holds back one round of refreshes in
     * that time, not each one.
     */
    static final TimeValue SKIP_AFTER_TIMEOUT = TimeValue.timeValueSeconds(30);
    /**
     * An answer later than this skips its node as a timeout does: a node
     * reads one pointer from object storage to answer, in milliseconds when
     * it is well.
     */
    static final TimeValue SLOW_ANSWER = TimeValue.timeValueSeconds(2);

    /** The nodes, by ephemeral id, whose answer timed out, with the {@link System#nanoTime} they may be asked again from. */
    private static final Map<String, Long> SKIPPED = new ConcurrentHashMap<>();

    /** The nodes, by ephemeral id, a failed answer has been logged for as a warning; later ones are logged at debug. */
    private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

    private InfinoViewRefresh() {}

    /** Register the handler a node moves its views with. */
    static void register(TransportService transport) {
        transport.registerRequestHandler(ACTION, ThreadPool.Names.GENERIC, Request::new, (request, channel, task) -> {
            here(request.tables);
            channel.sendResponse(TransportResponse.Empty.INSTANCE);
        });
    }

    /**
     * Move this node's view of each of {@code tables} it has used to the
     * latest commit, and drop what its request cache kept for them. A
     * pointer that cannot be read leaves that view where it was (the bridge
     * logs why); the next read past the staleness window reads it again.
     */
    static void here(Collection<String> tables) {
        InfinoTables known = InfinoPlugin.tables();
        List<String> used = new ArrayList<>();
        for (String table : tables) {
            if (known.used(table)) {
                used.add(table);
            }
        }
        if (used.isEmpty()) {
            return;
        }
        try {
            int unread = InfinoNative.refreshViews(used);
            if (unread > 0) {
                log.debug("[infino] moving this node's view of {} of {} tables to their latest commit failed", unread, used.size());
            }
        } catch (Exception e) {
            log.debug("[infino] moving this node's view of {} tables to their latest commit failed", used.size(), e);
        }
        for (String table : used) {
            InfinoRequestCache.changed(table);
        }
    }

    /**
     * Proxy mode: have every node of the cluster move its view of
     * {@code tables}, this one too when {@code withLocal}, then run
     * {@code then} in the caller's thread context.
     */
    static void everywhere(Collection<String> tables, boolean withLocal, Runnable then) {
        ClusterService clusters = InfinoServices.clusterService();
        if (clusters == null) {
            if (withLocal) {
                here(tables);
            }
            then.run();
            return;
        }
        ClusterState state = clusters.state();
        String local = state.nodes().getLocalNodeId();
        List<DiscoveryNode> others = new ArrayList<>();
        for (DiscoveryNode node : state.nodes()) {
            if (!node.getId().equals(local)) {
                others.add(node);
            }
        }
        on(others, tables, withLocal, then);
    }

    /**
     * Default mode: the nodes other than this one holding a copy of
     * {@code shard}, a copy being recovered or one a relocation moves to
     * included, as this node's last applied cluster state lists them.
     */
    static List<DiscoveryNode> copyNodes(ShardId shard) {
        ClusterService clusters = InfinoServices.clusterService();
        if (clusters == null) {
            return List.of();
        }
        ClusterState state = clusters.state();
        IndexRoutingTable index = state.routingTable().index(shard.getIndex());
        IndexShardRoutingTable copies = index == null ? null : index.shard(shard.id());
        if (copies == null) {
            return List.of();
        }
        String local = state.nodes().getLocalNodeId();
        Set<String> ids = new LinkedHashSet<>();
        for (ShardRouting copy : copies) {
            if (copy.assignedToNode()) {
                ids.add(copy.currentNodeId());
            }
            if (copy.relocatingNodeId() != null) {
                ids.add(copy.relocatingNodeId());
            }
        }
        ids.remove(local);
        List<DiscoveryNode> nodes = new ArrayList<>(ids.size());
        for (String id : ids) {
            DiscoveryNode node = state.nodes().get(id);
            if (node != null) {
                nodes.add(node);
            }
        }
        return nodes;
    }

    /**
     * Have {@code nodes} move their views of {@code tables}, and block until
     * each has answered, failed or timed out: for an engine's refresh, which
     * releases its {@code wait_for} requests only after.
     */
    static void await(Collection<DiscoveryNode> nodes, Collection<String> tables) {
        CountDownLatch done = new CountDownLatch(1);
        on(nodes, tables, false, done::countDown);
        boolean interrupted = false;
        long deadline = System.nanoTime() + TIMEOUT.nanos() + TimeUnit.MILLISECONDS.toNanos(AWAIT_SLACK_MILLIS);
        while (true) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                break;
            }
            try {
                if (done.await(left, TimeUnit.NANOSECONDS)) {
                    break;
                }
            } catch (InterruptedException e) {
                interrupted = true; // the refresh's writes would be released unseen: kept for the caller
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Have {@code nodes}, and this node when {@code withLocal}, move their
     * views of {@code tables}; run {@code then} in the caller's thread
     * context once every one has answered, failed or timed out.
     */
    static void on(Collection<DiscoveryNode> nodes, Collection<String> tables, boolean withLocal, Runnable then) {
        TransportService transport = InfinoServices.transportService();
        ThreadContext context = InfinoServices.threadContext();
        List<String> named = List.copyOf(tables);
        List<DiscoveryNode> to = transport == null || context == null || named.isEmpty() ? List.of() : answering(nodes, System.nanoTime());
        Runnable resume = context == null ? then : context.preserveContext(then);
        AtomicInteger pending = new AtomicInteger(to.size() + (withLocal ? 1 : 0));
        Runnable oneDone = () -> {
            if (pending.decrementAndGet() == 0) {
                resume.run();
            }
        };
        if (pending.get() == 0) {
            resume.run();
            return;
        }
        if (withLocal) {
            // A pointer read may wait on object storage: not on the caller's thread.
            InfinoServices.fork(ThreadPool.Names.GENERIC, e -> oneDone.run(), () -> {
                try {
                    here(named);
                } finally {
                    oneDone.run();
                }
            });
        }
        if (to.isEmpty()) {
            return;
        }
        Request request = new Request(named);
        TransportRequestOptions options = TransportRequestOptions.builder().withTimeout(TIMEOUT).build();
        // Sent as the node itself, whatever request this thread serves.
        try (ThreadContext.StoredContext ignored = context.stashContext()) {
            for (DiscoveryNode node : to) {
                transport.sendRequest(node, ACTION, request, options, answer(node, named, oneDone, System.nanoTime()));
            }
        }
    }

    /**
     * What handles {@code node}'s answer to a request to move its views of
     * {@code named}, sent at {@code sent} ({@link System#nanoTime}):
     * {@code oneDone} runs whether it answered or failed, and an answer that
     * timed out, or came later than {@link #SLOW_ANSWER}, leaves the node out
     * of the next refreshes ({@link #timedOut}).
     */
    static TransportResponseHandler<TransportResponse.Empty> answer(DiscoveryNode node, List<String> named, Runnable oneDone, long sent) {
        return new TransportResponseHandler<>() {
            @Override
            public TransportResponse.Empty read(StreamInput in) {
                return TransportResponse.Empty.INSTANCE;
            }

            @Override
            public void handleResponse(TransportResponse.Empty response) {
                long now = System.nanoTime();
                if (now - sent > SLOW_ANSWER.nanos()) {
                    timedOut(node, now);
                    log.debug("[infino] node {} took {} ms to move its view of {}", node.getName(), (now - sent) / 1_000_000, named);
                }
                oneDone.run();
            }

            @Override
            public void handleException(TransportException e) {
                if (e instanceof ReceiveTimeoutTransportException) {
                    timedOut(node, System.nanoTime());
                }
                if (WARNED.add(node.getEphemeralId())) {
                    log.warn(
                        "[infino] node {} did not move its view of {} to the latest commit; its searches may miss the refreshed writes for up to the read staleness window",
                        node.getName(),
                        named,
                        e
                    );
                } else {
                    log.debug("[infino] node {} did not move its view of {}", node.getName(), named, e);
                }
                oneDone.run();
            }

            @Override
            public String executor() {
                // What runs next may be a refresh or a write's answer: off the transport thread.
                return ThreadPool.Names.GENERIC;
            }
        };
    }

    /**
     * {@code nodes} less those whose answer timed out within
     * {@link #SKIP_AFTER_TIMEOUT} of {@code now} ({@link System#nanoTime}).
     */
    static List<DiscoveryNode> answering(Collection<DiscoveryNode> nodes, long now) {
        List<DiscoveryNode> out = new ArrayList<>(nodes.size());
        for (DiscoveryNode node : nodes) {
            Long from = SKIPPED.get(node.getEphemeralId());
            if (from != null) {
                if (now - from < 0) {
                    log.debug("[infino] not asking node {} to move its views: its last answer timed out", node.getName());
                    continue;
                }
                SKIPPED.remove(node.getEphemeralId(), from);
            }
            out.add(node);
        }
        return out;
    }

    /** Note that {@code node}'s answer timed out, or was slow, at {@code now} ({@link System#nanoTime}), forgetting nodes whose skip has passed. */
    static void timedOut(DiscoveryNode node, long now) {
        SKIPPED.values().removeIf(from -> now - from >= 0);
        SKIPPED.put(node.getEphemeralId(), now + SKIP_AFTER_TIMEOUT.nanos());
    }

    /** A request to move this node's view of some tables. */
    static final class Request extends TransportRequest {
        final List<String> tables;

        Request(List<String> tables) {
            this.tables = List.copyOf(tables);
        }

        Request(StreamInput in) throws IOException {
            super(in);
            this.tables = in.readStringList();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeStringCollection(tables);
        }
    }
}

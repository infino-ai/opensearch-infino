/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.action.ActionRequest;
import org.opensearch.action.UnavailableShardsException;
import org.opensearch.action.admin.indices.refresh.RefreshAction;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.broadcast.BroadcastResponse;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.tasks.Task;
import org.opensearch.transport.TransportService;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * A refresh of proxy-mode indices waits for the writes accepted before it.
 *
 * <p>A stock shard acknowledges a write as soon as it is in its translog, and
 * a refresh after that makes it visible to every search. In proxy mode a write
 * is acknowledged once its append commits to the table, which takes as long
 * as the storage takes to commit. A refresh used to go straight to the
 * shards, which hold no documents in proxy mode, and return at once, while a
 * write accepted before it could still be committing: a search after the
 * refresh then read the document as it stood before that write. A delete by
 * query after a refresh, for one, found a document at its old sequence number
 * and skipped it with a version conflict when the write landed first, so the
 * document outlived a delete of every document.
 *
 * <p>So before the refresh goes on, every node waits until every write it
 * accepted for each named proxy-mode index is answered
 * ({@link InfinoWriter#afterAdmitted}), including one it accepted before the
 * index's writer moved to another node. A refresh sent on to a writer that has
 * moved on is sent once more, marked forwarded again, so the new writer waits
 * for its writes too. A node that still is not the writer after two forwards
 * fails the refresh rather than return before writes it cannot wait for. A
 * refresh sent on that fails fails this one. The node the refresh came to then
 * has every node move its view of the tables to their latest commit
 * ({@link InfinoViewRefresh}): each node reads another node's commit up to the
 * engine's staleness window after it lands, so without it a search answered on
 * a node other than the writer could miss the writes. The refresh itself then
 * goes on to the shards as it came.
 */
public class InfinoRefreshActionFilter implements ActionFilter {

    private final Supplier<ClusterService> clusterService;
    private final Supplier<IndexNameExpressionResolver> resolver;
    private final Supplier<InfinoWriter> writer;

    public InfinoRefreshActionFilter(
        Supplier<ClusterService> clusterService,
        Supplier<IndexNameExpressionResolver> resolver,
        Supplier<InfinoWriter> writer
    ) {
        this.clusterService = clusterService;
        this.resolver = resolver;
        this.writer = writer;
    }

    @Override
    public int order() {
        // After the security plugin's checks, which run first.
        return Integer.MAX_VALUE;
    }

    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        ClusterService clusters = clusterService.get();
        IndexNameExpressionResolver names = resolver.get();
        InfinoWriter writes = writer.get();
        ThreadContext context = InfinoServices.threadContext();
        if (!RefreshAction.NAME.equals(action)
            || !(request instanceof RefreshRequest refresh)
            || clusters == null
            || names == null
            || writes == null
            || context == null) {
            chain.proceed(task, action, request, listener);
            return;
        }
        ClusterState state = clusters.state();
        String local = state.nodes().getLocalNodeId();
        boolean forwardedAgain = context.getHeader(InfinoBulkActionFilter.FORWARDED_AGAIN) != null;
        List<String> tables = new ArrayList<>();
        Map<String, List<String>> elsewhere = new LinkedHashMap<>();
        String[] concrete;
        try {
            concrete = names.concreteIndexNames(state, refresh);
        } catch (Exception e) {
            // The refresh on the shards resolves its indices again and answers as stock does.
            chain.proceed(task, action, request, listener);
            return;
        }
        for (String name : concrete) {
            IndexMetadata md = state.metadata().index(name);
            if (md == null || !InfinoPlugin.inProxyMode(md.getSettings())) {
                continue;
            }
            // This node may still be answering writes it admitted before the
            // writer moved, so every node waits for its own.
            tables.addAll(InfinoTables.tablesOf(md));
            String node = InfinoBulkActionFilter.writerNode(state, md.getIndex());
            if (node == null || node.equals(local)) {
                continue; // no active primary to send it to, or this node writes it
            }
            if (forwardedAgain) {
                listener.onFailure(
                    new UnavailableShardsException(
                        new ShardId(md.getIndex(), 0),
                        "the primary moved to another node while the refresh was sent on to this one"
                    )
                );
                return;
            }
            elsewhere.computeIfAbsent(node, n -> new ArrayList<>()).add(name);
        }
        if (tables.isEmpty() && elsewhere.isEmpty()) {
            chain.proceed(task, action, request, listener);
            return;
        }
        Runnable proceed = context.preserveContext(() -> chain.proceed(task, action, request, listener));
        AtomicInteger pending = new AtomicInteger(tables.size() + elsewhere.size());
        AtomicBoolean failed = new AtomicBoolean();
        Runnable goOn = () -> {
            try {
                proceed.run();
            } catch (Exception e) {
                if (failed.compareAndSet(false, true)) {
                    listener.onFailure(e);
                }
            }
        };
        // The node the refresh came to has every node read the tables' latest
        // commit once the writes are in; a refresh sent on to a writer leaves
        // that to the node that sent it. On the hosted service a node's view
        // moves by the read window alone, as for a refreshed bulk.
        boolean forwarded = context.getHeader(InfinoBulkActionFilter.FORWARDED) != null;
        List<String> refreshed = List.copyOf(tables);
        Runnable afterWrites = forwarded || InfinoNative.hosted() ? goOn : () -> InfinoViewRefresh.everywhere(refreshed, true, goOn);
        Runnable oneDone = () -> {
            if (pending.decrementAndGet() == 0 && !failed.get()) {
                afterWrites.run();
            }
        };
        for (String table : tables) {
            writes.afterAdmitted(table, oneDone);
        }
        for (Map.Entry<String, List<String>> node : elsewhere.entrySet()) {
            DiscoveryNode to = state.nodes().get(node.getKey());
            RefreshRequest part = new RefreshRequest(node.getValue().toArray(String[]::new)).indicesOptions(refresh.indicesOptions());
            forward(to, part, context, ActionListener.wrap(r -> oneDone.run(), e -> {
                if (failed.compareAndSet(false, true)) {
                    listener.onFailure(e);
                }
            }));
        }
    }

    /**
     * Send {@code part} to {@code node}, which writes its indices' tables,
     * marked forwarded (forwarded again when it arrived here forwarded), so it
     * waits for its own writes. It goes as the caller: the node authorizes it
     * again. The answer is read as the broadcast response a refresh's is: only
     * whether it succeeded matters here.
     */
    private static void forward(DiscoveryNode node, RefreshRequest part, ThreadContext context, ActionListener<BroadcastResponse> listener) {
        TransportService transport = InfinoServices.transportService();
        if (transport == null || node == null) {
            listener.onFailure(new IllegalStateException("[infino] the node that writes the table cannot be reached to refresh it"));
            return;
        }
        InfinoForwarding.send(
            transport,
            context,
            node,
            RefreshAction.NAME,
            part,
            BroadcastResponse::new,
            InfinoBulkActionFilter.FORWARDED,
            InfinoBulkActionFilter.FORWARDED_AGAIN,
            listener
        );
    }
}
